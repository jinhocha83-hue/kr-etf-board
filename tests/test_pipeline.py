import json
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

from fetch_daily_board import (
    PERIOD_SPECS,
    RETAIL_PERIOD_SPECS,
    build_retail_flow_rankings,
    build_etf_universe,
    build_retail_period_block,
    build_return_rankings,
    build_section_timestamps,
    collect_retail_periods,
    collect_retail_flow,
    same_day_retail_not_ready,
    compute_anchor_target,
    compute_simple_return_pct,
    detect_split_anomaly,
    double_check_price_sources,
    double_check_retail_aggregate,
    is_eligible_for_period,
    is_leveraged_or_inverse,
    retail_period_window,
    retail_status_label,
)
from fetch_new_listings import (
    classify_stage,
    extract_issuer,
    extract_product_name,
    is_within_recent_days,
    run_tracker,
    select_latest_krx_listing_batch,
)
from krx_client import KRXClient, KRXCredentials, normalize_investor_name, parse_investor_flow
from validate_data import validate_daily_board


class TestETFBoardV2(unittest.TestCase):
    def test_simple_return_precision(self):
        self.assertEqual(compute_simple_return_pct(10000, 11234), 12.34)
        self.assertEqual(compute_simple_return_pct(10000, 9500), -5.0)
        self.assertIsNone(compute_simple_return_pct(0, 10000))

    def test_anchor_dates(self):
        d = date(2026, 12, 2)
        self.assertEqual(compute_anchor_target(d, "1M"), date(2026, 11, 2))
        self.assertEqual(compute_anchor_target(d, "3M"), date(2026, 9, 2))
        self.assertEqual(compute_anchor_target(d, "6M"), date(2026, 6, 2))
        self.assertEqual(compute_anchor_target(d, "1Y"), date(2025, 12, 2))
        self.assertEqual(compute_anchor_target(d, "YTD"), date(2025, 12, 31))

    def test_listing_age_exclusion(self):
        self.assertTrue(is_eligible_for_period("20240101", "20251202"))
        self.assertFalse(is_eligible_for_period("20260501", "20251202"))

    def test_split_anomaly_detector(self):
        self.assertFalse(detect_split_anomaly(10000, 11000, 10000, 11020))
        self.assertTrue(detect_split_anomaly(20000, 10000, 20000, 20400))

    def test_market_wide_retail_total_and_core_1x(self):
        flows = [
            {"ticker": "069500", "name": "KODEX 200", "buy_value": 500_0000_0000, "sell_value": 200_0000_0000, "net_value": 300_0000_0000, "net_volume": 1000},
            {"ticker": "360750", "name": "TIGER 미국S&P500", "buy_value": 800_0000_0000, "sell_value": 100_0000_0000, "net_value": 700_0000_0000, "net_volume": 2000},
            {"ticker": "252670", "name": "KODEX 200선물인버스2X", "buy_value": 100_0000_0000, "sell_value": 600_0000_0000, "net_value": -500_0000_0000, "net_volume": -9000},
        ]
        prices = {
            "069500": {"name": "KODEX 200", "close": 35000, "change_pct": 1.2, "value": 900_0000_0000, "aum": 60000_0000_0000},
            "360750": {"name": "TIGER 미국S&P500", "close": 21000, "change_pct": 0.8, "value": 1200_0000_0000, "aum": 50000_0000_0000},
            "252670": {"name": "KODEX 200선물인버스2X", "close": 2200, "change_pct": -2.4, "value": 1500_0000_0000, "aum": 18000_0000_0000},
        }
        res = build_retail_flow_rankings(flows, prices, top_n=20)
        # Market total = +300 + 700 - 500 = +500억
        self.assertEqual(res["market_summary"]["total_net_value_eok"], 500.0)
        self.assertEqual(res["market_summary"]["core_1x_net_value_eok"], 1000.0)
        self.assertEqual(res["market_summary"]["net_buy_etf_count"], 2)
        self.assertEqual(res["market_summary"]["net_sell_etf_count"], 1)

    def test_price_double_check_pass_and_fail(self):
        p1 = {"069500": {"name": "KODEX 200", "change_pct": 1.25}}
        p2_ok = {"069500": {"name": "KODEX 200", "change_pct": 1.25}}
        p2_bad = {"069500": {"name": "KODEX 200", "change_pct": 2.10}}
        self.assertTrue(double_check_price_sources(p1, p2_ok)["passed"])
        self.assertFalse(double_check_price_sources(p1, p2_bad)["passed"])

    def test_retail_aggregate_double_check(self):
        self.assertTrue(double_check_retail_aggregate(500_0000_0000, 500_0000_0000)["passed"])
        self.assertFalse(double_check_retail_aggregate(500_0000_0000, 200_0000_0000)["passed"])
        # Failed per-ETF queries may explain a small gap against daily turnover.
        tolerated = double_check_retail_aggregate(
            500_0000_0000, 400_0000_0000, failed_count=2, total_trade_won=10_0000_0000_0000
        )
        self.assertFalse(tolerated["passed"])
        self.assertTrue(tolerated.get("tolerated"))

    def test_investor_row_parsing_and_ts_prefix(self):
        self.assertEqual(normalize_investor_name("TS 기관합계"), "기관합계")
        self.assertEqual(normalize_investor_name(" 개인 "), "개인")
        row = parse_investor_flow({
            "ASK_TRDVOL": "1,000", "BID_TRDVOL": "3,000", "NETBID_TRDVOL": "2,000",
            "ASK_TRDVAL": "10,000", "BID_TRDVAL": "16,000", "NETBID_TRDVAL": "6,000",
        })
        self.assertEqual(row["net_volume"], 2000)
        self.assertEqual(row["net_value"], 6000)
        self.assertTrue(row["net_value_identity_ok"])
        odd = parse_investor_flow({"ASK_TRDVAL": "10", "BID_TRDVAL": "16", "NETBID_TRDVAL": "9"})
        self.assertEqual(odd["net_value"], 6)
        self.assertFalse(odd["net_value_identity_ok"])

    def test_market_summary_prefers_official_aggregate(self):
        flows = [
            {"ticker": "069500", "name": "KODEX 200", "buy_value": 500_0000_0000, "sell_value": 200_0000_0000, "net_value": 300_0000_0000, "net_volume": 1000},
            {"ticker": "252670", "name": "KODEX 200선물인버스2X", "buy_value": 100_0000_0000, "sell_value": 600_0000_0000, "net_value": -500_0000_0000, "net_volume": -9000},
        ]
        prices = {
            "069500": {"name": "KODEX 200", "change_pct": 1.2, "value": 900_0000_0000, "aum": 60000_0000_0000},
            "252670": {"name": "KODEX 200선물인버스2X", "change_pct": -2.4, "value": 1500_0000_0000, "aum": 18000_0000_0000},
        }
        market_flow = {"retail": {"buy_value": 600_0000_0000, "sell_value": 800_0000_0000, "net_value": -200_0000_0000}}
        res = build_retail_flow_rankings(flows, prices, top_n=20, market_flow=market_flow, fetch_stats={"failed": 1})
        ms = res["market_summary"]
        self.assertEqual(ms["retail_source"], "MDCSTAT04801")
        self.assertEqual(ms["total_net_value_eok"], -200.0)
        self.assertEqual(ms["summed_net_value_eok"], -200.0)
        self.assertEqual(ms["official_net_value_eok"], -200.0)
        self.assertEqual(res["completeness"], "PARTIAL")

    def test_retail_flow_fetch_batch_skips_nothing_and_reports_stats(self):
        client = KRXClient(KRXCredentials(login_id="id", login_pw="pw"))
        client._probe_shape = lambda d, items: (  # type: ignore[assignment]
            {"label": "minimal_single_isin", "code": "KR7069500007", "minimal": True,
             "strt": "20261201", "end": "20261201"},
            {"chosen": "minimal_single_isin"},
        )

        def fake_item(yyyymmdd: str, code: str, minimal: bool = True, strt=None, end=None):
            if code == "KR7000000009":
                raise RuntimeError("never used")
            return {"retail": {"buy_value": 300, "sell_value": 100, "net_value": 200,
                               "buy_volume": 3, "sell_volume": 1, "net_volume": 2,
                               "net_volume_identity_ok": True, "net_value_identity_ok": True},
                    "total": {"buy_value": 400, "sell_value": 100}}

        client.fetch_etf_retail_item = fake_item  # type: ignore[assignment]
        items = [
            {"ticker": "069500", "isin": "KR7069500007", "name": "KODEX 200"},
            {"ticker": "360750", "isin": "KR7360750002", "name": "TIGER 미국S&P500"},
        ]
        out = client.fetch_etf_retail_flows("20261201", items, max_workers=2)
        self.assertEqual(out["stats"]["succeeded"], 2)
        self.assertEqual(out["stats"]["failed"], 0)
        self.assertEqual(out["stats"]["id_mode"], "minimal_single_isin")
        self.assertEqual(out["rows"][0]["net_value"], 200)

    def test_04901_uses_invst_tp_nm_field(self):
        """KRX returns the investor label as INVST_TP_NM for MDCSTAT04901 (INVST_NM for 04801)."""
        client = KRXClient(KRXCredentials(login_id="id", login_pw="pw"))
        client._post_bld = lambda bld, params, session=None, attempts=3: {"output": [
            {"CONV_OBJ_TP_CD": "", "INVST_TP_NM": "금융투자", "ASK_TRDVOL": "63,502", "BID_TRDVOL": "121,248",
             "NETBID_TRDVOL": "57,746", "ASK_TRDVAL": "1,671,151,415", "BID_TRDVAL": "3,217,213,125",
             "NETBID_TRDVAL": "1,546,061,710"},
            {"CONV_OBJ_TP_CD": "", "INVST_TP_NM": "개인", "ASK_TRDVOL": "1,000", "BID_TRDVOL": "1,500",
             "NETBID_TRDVOL": "500", "ASK_TRDVAL": "100", "BID_TRDVAL": "300", "NETBID_TRDVAL": "200"},
            {"CONV_OBJ_TP_CD": "TS", "INVST_TP_NM": "전체", "ASK_TRDVAL": "300", "BID_TRDVAL": "300",
             "NETBID_TRDVAL": "0"},
        ]}  # type: ignore[assignment]
        got = client.fetch_etf_retail_item("20261201", "KR7451060008")
        self.assertIsNotNone(got)
        self.assertEqual(got["retail"]["net_value"], 200)
        self.assertEqual(got["retail"]["net_volume"], 500)
        self.assertEqual(got["total"]["buy_value"], 300)

    def test_probe_shape_prefers_minimal_single_day(self):
        client = KRXClient(KRXCredentials(login_id="id", login_pw="pw"))
        seen = []

        def fake(d, code, minimal=True, strt=None, end=None, return_raw=False):
            seen.append((code, minimal, strt, end))
            if code == "KR7069500007" and minimal and strt == end:
                return {"retail": {"buy_value": 1, "sell_value": 0, "net_value": 1,
                                   "buy_volume": 1, "sell_volume": 0, "net_volume": 1,
                                   "net_volume_identity_ok": True, "net_value_identity_ok": True},
                        "total": None}
            return None

        client.fetch_etf_retail_item = fake  # type: ignore[assignment]
        plan, evidence = client._probe_shape("20261201", [{"ticker": "069500", "isin": "KR7069500007"}])
        self.assertIsNotNone(plan)
        self.assertEqual(plan["label"], "minimal_single_isin")
        self.assertEqual(plan["strt"], "20261201")
        self.assertEqual(seen[0], ("KR7069500007", True, "20261201", "20261201"))
        self.assertTrue(evidence["tried"])

    def test_probe_failure_skips_the_whole_batch(self):
        client = KRXClient(KRXCredentials(login_id="id", login_pw="pw"))
        client._probe_shape = lambda d, items: (None, {"tried": []})  # type: ignore[assignment]
        calls = []
        client.fetch_etf_retail_item = lambda d, c, **k: calls.append(c) or None  # type: ignore[assignment]
        out = client.fetch_etf_retail_flows("20261201", [{"ticker": "069500", "isin": "KR7069500007"}])
        self.assertTrue(out["stats"]["probe_failed"])
        self.assertEqual(out["rows"], [])
        self.assertEqual(calls, [])  # no 1,000-request burst when the endpoint shape is wrong

    def test_range_only_answer_skips_the_whole_batch(self):
        client = KRXClient(KRXCredentials(login_id="id", login_pw="pw"))
        client._probe_shape = lambda d, items: (  # type: ignore[assignment]
            {"label": "minimal_range_isin", "code": "KR7069500007", "minimal": True,
             "strt": "20261125", "end": "20261201"},
            {"tried": []},
        )
        calls = []
        client.fetch_etf_retail_item = lambda d, c, **k: calls.append(c) or None  # type: ignore[assignment]
        out = client.fetch_etf_retail_flows("20261201", [{"ticker": "069500", "isin": "KR7069500007"}])
        self.assertTrue(out["stats"]["range_only"])
        self.assertEqual(out["rows"], [])
        self.assertEqual(calls, [])

    def test_validation_blocks_zero_retail_and_requires_reason(self):
        base = {
            "is_sample": False, "as_of_date": "2026-12-02", "total_etf_count": 900,
            "data_status": "PROVISIONAL_1540",
            "validation": {"double_check": {"overall_passed": True, "retail_aggregate": {"enabled": True, "passed": True}}},
            "returns": {},
        }
        zero = dict(base)
        zero["retail_flow"] = {
            "available": True,
            "market_summary": {"total_net_value_eok": 0.0, "total_buy_value_eok": 0.0,
                               "total_sell_value_eok": 0.0, "retail_source": "MDCSTAT04801"},
            "top_buy": [], "top_sell": [],
        }
        errs = validate_daily_board(zero)
        self.assertTrue(any("zero gross buy/sell" in e for e in errs))
        self.assertTrue(any("0 vs 0 fake pass" in e for e in errs))

        unavailable = dict(base)
        unavailable["retail_flow"] = {"available": False, "market_summary": {}, "top_buy": [], "top_sell": []}
        self.assertTrue(any("unavailable_reason" in e for e in validate_daily_board(unavailable)))

        explained = dict(base)
        explained["retail_flow"] = {
            "available": False, "completeness": "PENDING",
            "unavailable_reason": "MDCSTAT04801 not published yet", "top_buy": [], "top_sell": [],
        }
        retail_errs = [e for e in validate_daily_board(explained) if "retail" in e.lower()]
        self.assertEqual(retail_errs, [])

    def test_recent_7_day_window_and_product_name(self):
        ref = date(2026, 12, 2)
        self.assertTrue(is_within_recent_days("2026-11-26", ref, days=7))
        self.assertFalse(is_within_recent_days("2026-11-20", ref, days=7))
        self.assertEqual(
            extract_product_name("[표준코드 발급] KR7499000001 KODEX 글로벌AI전력인프라액티브"),
            "KODEX 글로벌AI전력인프라액티브",
        )

    def test_stage_and_issuer(self):
        self.assertEqual(classify_stage("[기재정정] 일괄신고서(집합투자증권)"), "DART_FILING")
        self.assertEqual(extract_issuer("TIGER 미국배당커버드콜타겟"), "미래에셋자산운용")

    def test_resolve_trading_day_skips_holiday_zero_price_rows(self):
        """KRX holiday responses (e.g. 12/31 year-end) come back as full-length rows
        with zero prices; they must not be accepted as a trading day."""
        holiday_rows = [{"ticker": f"{i:06d}", "name": "x", "close": 0} for i in range(1000)]
        real_rows = [{"ticker": f"{i:06d}", "name": "x", "close": 10000} for i in range(1000)]

        def fake_fetch(yyyymmdd: str):
            return holiday_rows if yyyymmdd == "20251231" else real_rows

        client = KRXClient(KRXCredentials())
        client.fetch_etf_daily_prices = fake_fetch  # type: ignore[assignment]
        day, rows = client.resolve_trading_day(date(2025, 12, 31))
        self.assertEqual(day, "20251230")
        self.assertEqual(len(rows), 1000)

    def test_openapi_non_json_falls_back_to_login(self):
        """HTTP 200 with an HTML/LOGOUT body must also trigger the MDC fallback, not crash."""

        class FakeResp:
            status_code = 200
            text = "<html>error</html>"

            def json(self):
                raise ValueError("Expecting value")

        client = KRXClient(KRXCredentials(api_key="k", login_id="id", login_pw="pw"))
        client._request_with_retry = lambda *a, **k: FakeResp()  # type: ignore[assignment]
        client.fetch_etf_daily_mdc = lambda d: [{"ticker": "069500", "source": "data_krx"}]  # type: ignore[assignment]
        self.assertEqual(client.fetch_etf_daily_prices("20261201")[0]["source"], "data_krx")

    def test_openapi_jsonp_is_parsed(self):
        """KRX sometimes wraps the Open API payload in callback(...)."""

        class FakeResp:
            status_code = 200
            text = 'callback({"OutBlock_1": [{"ISU_CD": "069500", "ISU_NM": "KODEX 200", "TDD_CLSPRC": "35,000", "FLUC_RT": "1.20"}]});'

        client = KRXClient(KRXCredentials(api_key="k"))
        client._request_with_retry = lambda *a, **k: FakeResp()  # type: ignore[assignment]
        rows = client.fetch_etf_daily_openapi("20261201")
        self.assertEqual(rows[0]["ticker"], "069500")
        self.assertEqual(rows[0]["close"], 35000)

    def test_validation_gate_blocks_failed_double_check(self):
        bad = {
            "is_sample": False, "as_of_date": "2026-12-02", "total_etf_count": 900,
            "validation": {"double_check": {"overall_passed": False}},
            "retail_flow": {
                "available": True,
                "market_summary": {"total_net_value_eok": 100.0, "total_buy_value_eok": 100.0,
                                   "total_sell_value_eok": 50.0, "retail_source": "MDCSTAT04801"},
                "top_buy": [], "top_sell": [],
            },
            "returns": {},
        }
        errs = validate_daily_board(bad, allow_sample=False)
        self.assertTrue(any("double-check FAILED" in e for e in errs))

    def test_naver_trend_parser(self):
        """Naver publishes 개인순매수 in shares; the value is close price × shares (estimate)."""
        rows = [
            {"bizdate": "20261202", "individualPureBuyQuant": "+100,000", "closePrice": "20,000"},
            {"bizdate": "20261201", "individualPureBuyQuant": "-5,000", "closePrice": "19,800"},
        ]
        parsed = KRXClient.parse_naver_trend_for_date(
            rows, "20261202", 20000, "360750", "TIGER 미국S&P500"
        )
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed["net_volume"], 100000)
        self.assertEqual(parsed["net_value"], 2_000_000_000)
        self.assertEqual(parsed["buy_value"], 0)
        self.assertEqual(parsed["sell_value"], 0)
        self.assertEqual(parsed["flow_source"], "naver_estimated_close_x_qty")
        self.assertIsNone(
            KRXClient.parse_naver_trend_for_date(rows, "20261128", 20000, "360750", "x")
        )

    def test_naver_retail_batch_defaults_are_throttle_friendly(self):
        """784-item bursts were being refused, so the default lane is slower."""
        import inspect

        sig = inspect.signature(KRXClient.fetch_etf_retail_flow_batch_naver)
        self.assertEqual(sig.parameters["max_workers"].default, 3)
        pace = sig.parameters["min_interval"].default
        self.assertGreaterEqual(pace, 0.04)
        self.assertLessEqual(pace + sig.parameters["jitter"].default, 0.12)

    def test_request_pacer_spaces_requests(self):
        from krx_client import RequestPacer

        clock = {"t": 0.0}
        slept: list = []

        def fake_sleep(sec):
            slept.append(round(sec, 3))
            clock["t"] += sec

        pacer = RequestPacer(0.05, 0.0, clock=lambda: clock["t"], sleep=fake_sleep)
        pacer.wait()          # first slot is free
        pacer.wait()          # waits one interval
        pacer.wait()          # waits another
        self.assertEqual(slept, [0.05, 0.05])

    def test_naver_batch_does_not_retry_when_the_day_is_not_published_yet(self):
        """HTTP 200 with no row for that date is 'not published', not a block."""
        class Resp:
            status_code = 200

            def json(self):
                # Naver still carries yesterday's row at 15:40 KST.
                return [{"bizdate": "20261201", "individualPureBuyQuant": "+1,000",
                         "closePrice": "20,000"}]

        calls = {"n": 0}

        class Session:
            def get(self, url, **kwargs):
                calls["n"] += 1
                return Resp()

        client = KRXClient(KRXCredentials())
        items = [{"ticker": f"{i:06d}", "name": "x", "close": 20000} for i in range(4)]
        with patch.object(KRXClient, "_thread_session", lambda self: Session()):
            res = client.fetch_etf_retail_flow_batch_naver(
                "20261202", items, min_interval=0.01, jitter=0.0, cooldown_sec=0
            )
        self.assertEqual(res["rows"], [])
        self.assertEqual(res["stats"]["no_data"], 4)
        self.assertEqual(res["stats"]["failed"], 0)
        self.assertNotIn("retried", res["stats"])
        self.assertEqual(calls["n"], 4)  # one request per ETF, no retry pass

    def test_naver_batch_paces_then_retries_failures_once(self):
        """A refused batch is retried single-file instead of staying at 0 rows."""
        class Resp:
            def __init__(self, status, payload=None):
                self.status_code = status
                self._payload = payload or []

            def json(self):
                return self._payload

        calls = {"n": 0}

        class Session:
            def get(self, url, **kwargs):
                calls["n"] += 1
                if calls["n"] <= 2:  # whole first pass is throttled
                    return Resp(429)
                return Resp(200, [{"bizdate": "20261202", "individualPureBuyQuant": "+1,000",
                                   "closePrice": "20,000"}])

        client = KRXClient(KRXCredentials())
        items = [{"ticker": "360750", "name": "TIGER 미국S&P500", "close": 20000},
                 {"ticker": "069500", "name": "KODEX 200", "close": 20000}]
        with patch.object(KRXClient, "_thread_session", lambda self: Session()):
            res = client.fetch_etf_retail_flow_batch_naver(
                "20261202", items, min_interval=0.01, jitter=0.0, cooldown_sec=0
            )
        self.assertEqual(res["stats"]["requested"], 2)
        self.assertEqual(res["stats"]["succeeded"], 2)
        self.assertEqual(res["stats"]["failed"], 0)
        self.assertEqual(res["stats"]["retried"], 2)
        self.assertEqual([r["ticker"] for r in res["rows"]], ["069500", "360750"])

    def test_naver_batch_calm_retry_aborts_on_a_hard_block(self):
        class Resp:
            status_code = 429

            def json(self):
                return []

        calls = {"n": 0}

        class Session:
            def get(self, url, **kwargs):
                calls["n"] += 1
                return Resp()

        client = KRXClient(KRXCredentials())
        items = [{"ticker": f"{i:06d}", "name": "x", "close": 10000} for i in range(10)]
        with patch.object(KRXClient, "_thread_session", lambda self: Session()):
            res = client.fetch_etf_retail_flow_batch_naver(
                "20261202", items, min_interval=0.01, jitter=0.0, cooldown_sec=0
            )
        self.assertEqual(res["stats"]["succeeded"], 0)
        self.assertEqual(res["stats"]["failed"], 10)
        # 10 first-pass calls + at most 6 retry calls before the block is called off
        self.assertLessEqual(calls["n"], 16)
        self.assertTrue(res["stats"].get("retry_aborted"))

    def test_retail_rows_carry_fluct_rate(self):
        flows = [
            {"ticker": "069500", "name": "KODEX 200", "buy_value": 300, "sell_value": 100,
             "net_value": 200, "net_volume": 10, "flow_source": "krx_mdcstat04901"},
            {"ticker": "360750", "name": "TIGER 미국S&P500", "buy_value": 100, "sell_value": 500,
             "net_value": -400, "net_volume": -20, "flow_source": "krx_mdcstat04901"},
        ]
        prices = {
            "069500": {"name": "KODEX 200", "change_pct": 2.46, "value": 100, "aum": 100},
            "360750": {"name": "TIGER 미국S&P500", "value": 90, "aum": 80},
        }
        res = build_retail_flow_rankings(flows, prices, top_n=20)
        self.assertEqual(res["top_buy"][0]["fluct_rate"], 2.46)
        self.assertEqual(res["top_sell"][0]["fluct_rate"], None)

        block = build_retail_period_block(
            flows, prices, "당일", "20261202", "20261202", None,
            {"official": 2, "estimated": 0, "universe": 2},
        )
        self.assertEqual(block["top_buy"][0]["fluct_rate"], 2.46)
        self.assertIsNone(block["top_sell"][0]["fluct_rate"])

    def test_period_block_uses_period_return_not_day_change(self):
        """기간 개인 순매수 표의 수익률은 그 기간 수익률이어야 한다(당일 등락률 재사용 금지)."""
        flows = [
            {"ticker": "069500", "name": "KODEX 200", "buy_value": 300, "sell_value": 100,
             "net_value": 200, "net_volume": 10, "flow_source": "krx_mdcstat04901"},
            {"ticker": "360750", "name": "TIGER 미국S&P500", "buy_value": 100, "sell_value": 500,
             "net_value": -400, "net_volume": -20, "flow_source": "krx_mdcstat04901"},
        ]
        prices = {
            "069500": {"name": "KODEX 200", "change_pct": 2.46, "value": 100, "aum": 100},
            "360750": {"name": "TIGER 미국S&P500", "change_pct": -1.11, "value": 90, "aum": 80},
        }
        block = build_retail_period_block(
            flows, prices, "한달", "20261103", "20261203", None,
            {"official": 2, "estimated": 0, "universe": 2},
            period_returns={"069500": 12.34},
            return_meta={
                "label": "1개월", "start_date": "2026-11-03", "end_date": "2026-12-03",
                "method": "KRX Official MDCSTAT04401 (Exchange-Adjusted)",
            },
        )
        buy = block["top_buy"][0]
        self.assertEqual(buy["return_pct"], 12.34)      # 기간 수익률
        self.assertEqual(buy["change_pct"], 2.46)      # 당일 등락률은 그대로 남긴다
        sell = block["top_sell"][0]
        self.assertIsNone(sell["return_pct"])          # 기간 수익률 없음 → 당일 값을 대신 쓰지 않는다
        basis = block["return_basis"]
        self.assertEqual(basis["kind"], "period")
        self.assertTrue(basis["matches_returns_tab"])
        self.assertEqual(basis["missing_count"], 1)
        self.assertEqual(basis["label"], "1개월")
        self.assertEqual(basis["start_date"], "2026-11-03")

    def test_validation_requires_period_return_in_period_rows(self):
        def row(ticker, nv):
            return {"ticker": ticker, "name": "x", "net_value": nv, "net_value_eok": nv / 1e8,
                    "buy_value": 0, "sell_value": 0, "flow_source": "krx_mdcstat04901"}

        periods = {}
        for pkey in ("1D", "1W", "1M", "1Y", "YTD"):
            periods[pkey] = {
                "start_date": "2026-12-01", "end_date": "2026-12-03",
                "market_summary": {"total_net_value_eok": 10.0},
                "coverage": {"official": 1, "estimated": 0},
                "top_buy": [row("069500", 100_0000_0000)],
                "top_sell": [row("360750", -100_0000_0000)],
                "core_1x_top_buy": [], "core_1x_top_sell": [],
            }
        data = {
            "schema_version": "2.4.0", "is_sample": False, "as_of_date": "2026-12-03",
            "total_etf_count": 900,
            "validation": {"double_check": {
                "overall_passed": True,
                "retail_aggregate": {"enabled": True, "passed": True},
            }},
            "retail_flow": {
                "available": True,
                "market_summary": {"total_net_value_eok": 10.0, "total_buy_value_eok": 5.0,
                                   "total_sell_value_eok": 1.0, "retail_source": "MDCSTAT04801"},
                "top_buy": [row("069500", 100_0000_0000)],
                "top_sell": [row("360750", -100_0000_0000)],
                "periods": periods,
            },
            "returns": {},
        }
        errs = validate_daily_board(data, allow_sample=False)
        self.assertTrue(any("return_pct" in e for e in errs))
        self.assertTrue(any("return_basis missing" in e for e in errs))

        for pkey, block in periods.items():
            block["return_basis"] = {
                "kind": "day" if pkey == "1D" else "period", "label": "1개월",
                "matches_returns_tab": True, "missing_count": 0,
            }
            for key in ("top_buy", "top_sell"):
                for r in block[key]:
                    r["return_pct"] = 5.5
        errs_fixed = validate_daily_board(data, allow_sample=False)
        self.assertFalse(any("return_pct" in e or "return_basis" in e for e in errs_fixed))

    def test_estimated_rows_are_tagged_and_not_gated(self):
        flows = [
            {"ticker": "069500", "name": "KODEX 200", "buy_value": 300, "sell_value": 100,
             "net_value": 200, "net_volume": 10, "flow_source": "krx_mdcstat04901"},
            {"ticker": "360750", "name": "TIGER 미국S&P500", "buy_value": 0, "sell_value": 0,
             "net_value": 500, "net_volume": 20, "flow_source": "naver_estimated_close_x_qty"},
        ]
        prices = {
            "069500": {"name": "KODEX 200", "change_pct": 1.0, "value": 100, "aum": 100},
            "360750": {"name": "TIGER 미국S&P500", "change_pct": 0.5, "value": 90, "aum": 80},
        }
        res = build_retail_flow_rankings(flows, prices, top_n=20)
        ms = res["market_summary"]
        self.assertEqual(ms["official_row_count"], 1)
        self.assertEqual(ms["estimated_row_count"], 1)
        self.assertEqual(res["completeness"], "ESTIMATED_PARTIAL")
        self.assertIn("네이버", res["source"])
        self.assertEqual(res["top_buy"][0]["ticker"], "360750")
        self.assertEqual(res["top_buy"][0]["flow_source"], "naver_estimated_close_x_qty")

        dc = double_check_retail_aggregate(50_0000_0000, 90_0000_0000, estimate_row_count=1)
        self.assertFalse(dc["passed"])
        self.assertFalse(dc["enforced"])  # estimated rows keep the check advisory

    def test_validation_accepts_tagged_estimates(self):
        row_est = {"ticker": "360750", "name": "x", "net_value": 500_0000_0000,
                   "net_value_eok": 50.0, "buy_value": 0, "sell_value": 0,
                   "flow_source": "naver_estimated_close_x_qty"}
        row_off = {"ticker": "069500", "name": "y", "net_value": -100_0000_0000,
                   "net_value_eok": -10.0, "buy_value": 10_0000_0000, "sell_value": 110_0000_0000,
                   "flow_source": "krx_mdcstat04901"}
        buys = [dict(row_est, ticker=f"{i:06d}", net_value=(600 - i) * 1_0000_0000) for i in range(20)]
        sells = [dict(row_off, ticker=f"9{i:05d}", net_value=-(1000 - i) * 1_0000_0000,
                      buy_value=10_0000_0000, sell_value=(1010 - i) * 1_0000_0000) for i in range(20)]
        data = {
            "is_sample": False, "as_of_date": "2026-12-02", "total_etf_count": 900,
            "data_status": "PROVISIONAL_1540_ESTIMATED",
            "validation": {"double_check": {
                "overall_passed": True,
                "retail_aggregate": {"enabled": True, "passed": False, "enforced": False},
            }},
            "retail_flow": {
                "available": True,
                "market_summary": {
                    "total_net_value_eok": 100.0, "total_buy_value_eok": 500.0,
                    "total_sell_value_eok": 400.0, "retail_source": "MDCSTAT04801",
                    "official_row_count": 400, "estimated_row_count": 700,
                    "covered_etf_count": 1100, "net_buy_etf_count": 60, "net_sell_etf_count": 55,
                },
                "top_buy": buys, "top_sell": sells,
                "fetch_stats": {"failed_ratio": 0.0, "failed": 0, "requested": 1100},
            },
            "returns": {},
        }
        retail_errs = [e for e in validate_daily_board(data) if "retail" in e.lower()]
        self.assertEqual(retail_errs, [])

    def test_validation_rejects_untagged_estimate_values(self):
        data = {
            "is_sample": False, "as_of_date": "2026-12-02", "total_etf_count": 900,
            "validation": {"double_check": {"overall_passed": True}},
            "retail_flow": {
                "available": True,
                "market_summary": {
                    "total_net_value_eok": 100.0, "total_buy_value_eok": 500.0,
                    "total_sell_value_eok": 400.0, "retail_source": "MDCSTAT04801",
                    "official_row_count": 1, "estimated_row_count": 0,
                    "covered_etf_count": 1, "net_buy_etf_count": 60, "net_sell_etf_count": 55,
                },
                "top_buy": [{"ticker": "360750", "net_value": 100, "net_value_eok": 1.0,
                             "buy_value": 0, "sell_value": 0}],
                "top_sell": [],
                "fetch_stats": {"failed_ratio": 0.0},
            },
            "returns": {},
        }
        errs = validate_daily_board(data)
        self.assertTrue(any("accounting identity failed" in e for e in errs))

    # --- merged from Gemini ZIP v3: KRX Friday batch carry-over + section stamps ---

    def test_krx_listing_prev_week_carryover(self):
        items = [
            {"id": "k1", "stage": "KRX_LISTING", "date": "2026-11-27", "product_name": "TIGER 미국AI"},
            {"id": "k2", "stage": "KRX_LISTING", "date": "2026-11-20", "product_name": "KODEX 구버전"},
        ]
        # Wednesday 2026-12-09 (12 days after Nov 27): latest Friday batch is 11/27, a previous week
        batch, dt, is_prev = select_latest_krx_listing_batch(items, date(2026, 12, 9))
        self.assertEqual(dt, "2026-11-27")
        self.assertTrue(is_prev)
        self.assertEqual(len(batch), 1)

    def test_krx_listing_current_week_is_not_carryover(self):
        items = [{"id": "k1", "stage": "KRX_LISTING", "date": "2026-12-04", "product_name": "TIGER 신규"}]
        # Friday itself and the weekend belong to the same week as the announcement
        for ref in (date(2026, 12, 4), date(2026, 12, 5), date(2026, 12, 6)):
            _, dt, is_prev = select_latest_krx_listing_batch(items, ref)
            self.assertEqual(dt, "2026-12-04")
            self.assertFalse(is_prev, ref)
        # Monday after that Friday is already a new week -> carried over
        _, dt, is_prev = select_latest_krx_listing_batch(items, date(2026, 12, 7))
        self.assertTrue(is_prev)

    def test_run_tracker_keeps_last_krx_batch_when_fetch_finds_none(self):
        kst = timezone(timedelta(hours=9))
        today = datetime.now(kst).strftime("%Y-%m-%d")
        fresh_isin = {
            "id": "tg:1", "stage": "ISIN_ISSUED", "date": today, "product_name": "KODEX 예시ETF",
            "title": "표준코드 발급", "summary": "", "isin": "KR7000000001", "issuer": "삼성자산운용",
            "is_amended": False, "source": "Telegram @NewETFKR", "url": "https://t.me/NewETFKR",
        }
        previous = {
            "schema_version": "2.0.0", "is_sample": False, "window_days": 7,
            "generated_at_kst": "2026-11-28T09:00:00+09:00",
            "counts": {"ISIN_ISSUED": 0, "DART_FILING": 0, "KRX_LISTING": 1, "total": 1},
            "stages": {
                "ISIN_ISSUED": [], "DART_FILING": [],
                "KRX_LISTING": [{
                    "id": "krx_press:1", "stage": "KRX_LISTING", "date": "2026-11-27",
                    "product_name": "TIGER 미국AI소프트웨어TOP10", "title": "KRX 신규상장", "summary": "",
                    "isin": "", "issuer": "미래에셋자산운용", "is_amended": False,
                    "source": "KRX 보도자료", "url": "https://open.krx.co.kr/",
                }],
            },
            "items": [],
        }
        with tempfile.TemporaryDirectory() as td:
            out_path = Path(td) / "new_listings.json"
            out_path.write_text(json.dumps(previous, ensure_ascii=False), encoding="utf-8")
            with patch("fetch_new_listings.fetch_krx_press_etf_listings", return_value=[]), \
                 patch("fetch_new_listings.fetch_dart_etf_filings", return_value=[]), \
                 patch("fetch_new_listings.fetch_telegram_newetfkr", return_value=[fresh_isin]):
                out = run_tracker(out_path)
            written = json.loads(out_path.read_text(encoding="utf-8"))

        self.assertEqual(out["counts"]["KRX_LISTING"], 1)
        self.assertEqual(out["stages"]["KRX_LISTING"][0]["product_name"], "TIGER 미국AI소프트웨어TOP10")
        ts = out["section_timestamps"]["KRX_LISTING"]
        self.assertTrue(ts["is_prev_week_carryover"])
        self.assertIn("지난 금요일(11/27)", ts["label"])
        self.assertTrue(str(ts["carryover_source"]).startswith("previous_file"))
        self.assertEqual(out["counts"]["total"], 2)
        self.assertEqual(out["schema_version"], "2.1.0")
        # The file on disk is the new payload, not the old one
        self.assertEqual(written["schema_version"], "2.1.0")

    def test_daily_section_timestamps_follow_actual_state(self):
        now = datetime(2026, 12, 2, 18, 20, tzinfo=timezone(timedelta(hours=9)))
        final = build_section_timestamps(now, "20261202", {"available": True}, "FINAL_1815")
        self.assertEqual(final["retail_flow"]["as_of_date"], "2026-12-02")
        self.assertEqual(final["retail_flow"]["status_label"], "18:15 KRX 확정")
        self.assertIn("종가", final["returns"]["basis_label"])

        partial = build_section_timestamps(now, "20261202", {"available": True}, "PROVISIONAL_1540_ESTIMATED")
        self.assertIn("환산", partial["retail_flow"]["status_label"])
        self.assertNotIn("추정", partial["retail_flow"]["status_label"])
        self.assertTrue(partial["retail_flow"]["status_label"].startswith("15:40"))

        stale = build_section_timestamps(
            now, "20261202", {"available": True, "stale": True, "carried_from_as_of": "2026-12-01"}, "RETAIL_PENDING"
        )
        self.assertEqual(stale["retail_flow"]["as_of_date"], "2026-12-01")
        self.assertIn("전일", stale["retail_flow"]["status_label"])

        unavailable = retail_status_label({"available": False}, "RETAIL_UNAVAILABLE")
        self.assertIn("미제공", unavailable)

    # --- 1주일 수익률 + 개인수급 기간별(당일/1주일/한달/1년/YTD) ---

    def test_returns_1w_anchor_and_specs(self):
        self.assertIn(("1W", "1주일"), PERIOD_SPECS)
        self.assertEqual(compute_anchor_target(date(2026, 12, 2), "1W"), date(2026, 11, 25))

    def test_retail_period_windows(self):
        as_of = date(2026, 12, 2)
        self.assertEqual(retail_period_window(as_of, "1D"), as_of)
        self.assertEqual(retail_period_window(as_of, "1W"), date(2026, 11, 25))
        self.assertEqual(retail_period_window(as_of, "1M"), date(2026, 11, 2))
        self.assertEqual(retail_period_window(as_of, "1Y"), date(2025, 12, 2))
        self.assertEqual(retail_period_window(as_of, "YTD"), date(2026, 1, 1))
        self.assertEqual([k for k, _ in RETAIL_PERIOD_SPECS], ["1D", "1W", "1M", "1Y", "YTD"])

    def test_build_retail_period_block_ranks_and_filters(self):
        rows = [
            {"ticker": "360750", "name": "TIGER 미국S&P500", "net_value": 500, "buy_value": 900, "sell_value": 400,
             "net_volume": 10, "flow_source": "krx_mdcstat04901"},
            {"ticker": "122630", "name": "KODEX 레버리지", "net_value": 900, "buy_value": 1900, "sell_value": 1000,
             "net_volume": 30, "flow_source": "krx_mdcstat04901"},
            {"ticker": "252670", "name": "KODEX 200선물인버스2X", "net_value": -800, "buy_value": 100,
             "sell_value": 900, "net_volume": -40, "flow_source": "krx_mdcstat04901"},
            {"ticker": "069500", "name": "KODEX 200", "net_value": -300, "buy_value": 200, "sell_value": 500,
             "net_volume": -5, "flow_source": "naver_period_estimate"},
        ]
        price_map = {
            "360750": {"name": "TIGER 미국S&P500", "value": 1000, "aum": 2_000, "change_pct": 0.5},
            "122630": {"name": "KODEX 레버리지", "value": 900, "aum": 1_000, "change_pct": 1.2},
            "252670": {"name": "KODEX 200선물인버스2X", "value": 800, "aum": 900, "change_pct": -1.0},
            "069500": {"name": "KODEX 200", "value": 700, "aum": 5_000, "change_pct": -0.3},
        }
        market_flow = {"retail": {"net_value": 300, "buy_value": 3100, "sell_value": 2800}}
        block = build_retail_period_block(
            rows, price_map, "1주일", "20261125", "20261202", market_flow,
            {"official": 3, "estimated": 1, "universe": 10},
        )
        self.assertEqual(block["label"], "1주일")
        self.assertEqual(block["start_date"], "2026-11-25")
        self.assertEqual([r["ticker"] for r in block["top_buy"]], ["122630", "360750"])
        self.assertEqual([r["ticker"] for r in block["core_1x_top_buy"]], ["360750"])
        self.assertEqual([r["ticker"] for r in block["top_sell"]], ["252670", "069500"])
        self.assertEqual([r["ticker"] for r in block["core_1x_top_sell"]], ["069500"])
        self.assertEqual(block["market_summary"]["retail_source"], "MDCSTAT04801_PERIOD")
        self.assertEqual(block["market_summary"]["total_net_value_eok"], 0.0)
        self.assertTrue(block["estimated"])
        self.assertEqual(block["coverage"]["estimated"], 1)

    def test_parse_naver_trend_period_sums_daily_close_values(self):
        trend = [
            {"bizdate": "20261202", "individualPureBuyQuant": "+10", "closePrice": "1,000"},
            {"bizdate": "20261201", "individualPureBuyQuant": "-4", "closePrice": "500"},
            {"bizdate": "20261120", "individualPureBuyQuant": "+100", "closePrice": "9,999"},  # outside 1W window
        ]
        rec = KRXClient.parse_naver_trend_period(trend, "20261125", "20261202", "069500", "KODEX 200")
        self.assertIsNotNone(rec)
        self.assertEqual(rec["net_value"], 10 * 1000 - 4 * 500)
        self.assertEqual(rec["net_volume"], 6)
        self.assertEqual(rec["days"], 2)
        self.assertEqual(rec["flow_source"], "naver_period_estimate")
        self.assertEqual(rec["first_date"], "2026-12-01")
        self.assertEqual(rec["last_date"], "2026-12-02")

    def test_parse_naver_trend_period_never_double_counts_a_day(self):
        """예전 버그: page 파라미터가 무시돼 같은 50영업일을 7번 더했다(정확히 7배)."""
        day = {"bizdate": "20261202", "individualPureBuyQuant": "+10", "closePrice": "1,000"}
        rec = KRXClient.parse_naver_trend_period([day] * 7, "20261125", "20261202", "069500", "KODEX 200")
        self.assertEqual(rec["net_value"], 10 * 1000)
        self.assertEqual(rec["days"], 1)

    def test_naver_history_walks_bizdate_cursor_without_duplicates(self):
        """Naver ignores `page`; history must be walked with the bizdate cursor."""
        from datetime import date, timedelta

        def page_of(end: date, count: int = 50):
            out = []
            cur = end
            while len(out) < count:
                out.append({"bizdate": cur.strftime("%Y%m%d"),
                            "individualPureBuyQuant": "+1", "closePrice": "1,000"})
                cur -= timedelta(days=1)
            return out

        pages = {
            None: page_of(date(2026, 12, 3)),
            "20261015": page_of(date(2026, 10, 14)),
            "20260826": page_of(date(2026, 8, 25)),
        }
        seen: list = []

        class Resp:
            status_code = 200

            def __init__(self, payload):
                self._payload = payload

            def json(self):
                return self._payload

        class Session:
            def get(self, url, params=None, **kwargs):
                biz = (params or {}).get("bizdate")
                seen.append(biz)
                return Resp(pages.get(biz, []))

        client = KRXClient(KRXCredentials())
        client.min_request_interval = 0
        with patch.object(KRXClient, "_thread_session", lambda self: Session()):
            rows = client._fetch_naver_trend_rows("069500", "20260801") 
        dates = [r["bizdate"] for r in rows]
        self.assertEqual(len(dates), len(set(dates)))       # 중복 없음
        self.assertEqual(len(dates), 150)                   # 3페이지 = 150영업일
        self.assertEqual(seen[0], None)
        self.assertEqual(seen[1], "20261015")               # 1페이지 최고 오래된 날짜로 커서 이동
        # 캐시 재사용: 같은 구간 재요청은 네트워크를 타지 않는다
        client._fetch_naver_trend_rows("069500", "20261001")
        self.assertEqual(len(seen), 3)

    def _period_payload(self):
        def block(key, label, start, buy_tickers, sell_tickers):
            return {
                "label": label, "start_date": start, "end_date": "2026-12-02",
                "market_summary": {"total_net_value_eok": 10.0},
                "coverage": {"official": 3, "estimated": 0},
                "top_buy": [{"ticker": t, "net_value": 100 - i * 10, "is_leveraged_inverse": False}
                            for i, t in enumerate(buy_tickers)],
                "top_sell": [{"ticker": t, "net_value": -100 + i * 10, "is_leveraged_inverse": False}
                             for i, t in enumerate(sell_tickers)],
                "core_1x_top_buy": [], "core_1x_top_sell": [],
            }
        return {
            "schema_version": "2.3.0", "is_sample": False, "as_of_date": "2026-12-02",
            "total_etf_count": 900,
            "validation": {"double_check": {"overall_passed": True}},
            "retail_flow": {
                "available": True,
                "market_summary": {
                    "total_net_value_eok": 100.0, "total_buy_value_eok": 500.0, "total_sell_value_eok": 400.0,
                    "retail_source": "MDCSTAT04801", "official_row_count": 1, "estimated_row_count": 0,
                    "covered_etf_count": 1, "net_buy_etf_count": 60, "net_sell_etf_count": 55,
                },
                "top_buy": [{"ticker": "360750", "net_value": 100, "net_value_eok": 1.0,
                             "buy_value": 200, "sell_value": 100}],
                "top_sell": [],
                "fetch_stats": {"failed_ratio": 0.0},
                "periods": {
                    "1D": block("1D", "당일", "2026-12-02", ["a"], ["b"]),
                    "1W": block("1W", "1주일", "2026-11-25", ["a"], ["b"]),
                    "1M": block("1M", "한달", "2026-11-02", ["a"], ["b"]),
                    "1Y": block("1Y", "1년", "2025-12-02", ["a"], ["b"]),
                    "YTD": block("YTD", "YTD", "2026-01-01", ["a"], ["b"]),
                },
            },
            "returns": {},
        }

    def test_validation_accepts_period_blocks(self):
        errs = [e for e in validate_daily_board(self._period_payload()) if "periods" in e]
        self.assertEqual(errs, [])

    def test_validation_flags_missing_or_unsorted_period_block(self):
        payload = self._period_payload()
        del payload["retail_flow"]["periods"]["1W"]
        payload["retail_flow"]["periods"]["1M"]["top_buy"] = [
            {"ticker": "x", "net_value": 10, "is_leveraged_inverse": False},
            {"ticker": "y", "net_value": 99, "is_leveraged_inverse": False},
        ]
        errs = validate_daily_board(payload)
        self.assertTrue(any("periods.1W missing" in e for e in errs))
        self.assertTrue(any("periods.1M.top_buy sorting violated" in e for e in errs))

    def _period_payload_v25(self):
        payload = self._period_payload()
        payload["schema_version"] = "2.5.0"
        days = {"1D": 1, "1W": 6, "1M": 22, "1Y": 245, "YTD": 230}
        for key, block in payload["retail_flow"]["periods"].items():
            block["coverage"].update({
                "universe": 900, "ranked": 300, "scope": "거래대금 상위 300 + 설정액 상위 150 후보",
                "full_market": False, "trading_days": days[key],
            })
            block["market_summary"].update({
                "retail_source": "NAVER_PERIOD_SUM", "period_trading_days": days[key],
            })
            block["return_basis"] = {
                "label": block["label"], "start_date": block["start_date"],
                "end_date": block["end_date"], "matches_returns_tab": True,
            }
            for row in block["top_buy"] + block["top_sell"]:
                row["return_pct"] = 1.0
        return payload

    def test_validation_accepts_period_basis_metadata(self):
        errs = [e for e in validate_daily_board(self._period_payload_v25()) if "periods" in e]
        self.assertEqual(errs, [])

    def test_validation_flags_missing_or_short_period_history(self):
        payload = self._period_payload_v25()
        del payload["retail_flow"]["periods"]["1M"]["market_summary"]["period_trading_days"]
        payload["retail_flow"]["periods"]["1Y"]["coverage"]["trading_days"] = 50  # 50영업일 상한 재발
        payload["retail_flow"]["periods"]["1Y"]["market_summary"]["period_trading_days"] = 50
        payload["retail_flow"]["periods"]["YTD"]["market_summary"]["period_trading_days"] = 50
        errs = validate_daily_board(payload)
        self.assertTrue(any("periods.1M.market_summary missing period_trading_days" in e for e in errs))
        self.assertTrue(any("periods.1Y 기간 영업일 부족" in e for e in errs))
        self.assertTrue(any("periods.YTD 기간 영업일 부족" in e for e in errs))

    def test_validation_accepts_the_daily_block_reused_for_the_1d_period(self):
        """1D 기간 블록은 당일 retail_flow.market_summary를 그대로 쓴다(KRX 04801)."""
        from validate_data import _validate_period_basis

        block = {
            "market_summary": {"retail_source": "MDCSTAT04801", "official_row_count": 226},
            "coverage": {"scope": "당일 거래 전종목", "ranked": 1186, "universe": 1186,
                         "official": 226, "estimated": 960},
            "start_date": "2026-12-03", "end_date": "2026-12-03",
        }
        self.assertEqual(_validate_period_basis("1D", block), [])

    def test_validation_requires_1w_returns(self):
        payload = self._period_payload()
        payload["returns"] = {k: {"label": k, "all": {"top": [], "bottom": []},
                                 "core_1x": {"top": [], "bottom": []}}
                              for k in ("1D", "1M", "3M", "6M", "1Y", "YTD")}
        errs = validate_daily_board(payload)
        self.assertTrue(any("Missing return period: 1W" in e for e in errs))

    def test_periods_fall_back_to_naver_when_krx_is_blocked(self):
        calls = {"range": 0, "naver": 0}

        class FakeClient:
            def fetch_etf_retail_flows_range(self, start, end, items, max_workers=8):
                calls["range"] += 1
                return {"rows": [], "stats": {"probe_failed": True, "elapsed_sec": 0.1}}

            def fetch_etf_period_flows_naver_multi(self, periods, items, max_workers=6):
                calls["naver"] += 1
                rows = {k: [{"ticker": it["ticker"], "name": it["name"], "isin": "", "buy_value": 0,
                             "sell_value": 0, "net_value": 5000, "buy_volume": 0, "sell_volume": 0,
                             "net_volume": 1, "flow_source": "naver_period_estimate", "total_trade_value": 0}
                            for it in items] for k in periods}
                return {"periods": rows, "stats": {"elapsed_sec": 1.0}}

            def fetch_etf_retail_market_flow(self, start, end=None):
                return {"retail": {"net_value": 900, "buy_value": 1500, "sell_value": 600}}

        items = [{"ticker": f"{i:06d}", "isin": f"KR7{i:09d}", "name": f"ETF{i}",
                  "trade_value": 1000 - i, "close": 10000, "aum": i * 1000} for i in range(20)]
        price_map = {it["ticker"]: {"name": it["name"], "value": it["trade_value"],
                                     "aum": it["aum"], "change_pct": 0.0} for it in items}
        rf = {"source": "x", "market_summary": {"official_row_count": 1, "estimated_row_count": 0},
              "top_buy": [], "top_sell": [], "core_1x_top_buy": [], "core_1x_top_sell": []}
        blocks = collect_retail_periods(FakeClient(), "20261202", date(2026, 12, 2), items, price_map, rf)

        # KRX was probed once, then abandoned instead of hammered 4 more times
        self.assertEqual(calls["range"], 1)
        # 네이버는 전종목 얕은 패스(1W·1M) + 심층 후보 패스(1Y·YTD) 두 번
        self.assertEqual(calls["naver"], 2)
        for key in ("1W", "1M", "1Y", "YTD"):
            self.assertEqual(blocks[key]["coverage"]["official"], 0)
            self.assertEqual(blocks[key]["coverage"]["estimated"], len(items))
            self.assertTrue(blocks[key]["top_buy"])
            self.assertEqual(blocks[key]["market_summary"]["retail_source"], "MDCSTAT04801_PERIOD")
            self.assertTrue(blocks[key]["coverage"]["scope"])
            self.assertEqual(blocks[key]["coverage"]["universe"], len(items))


class TestEtfUniverse(unittest.TestCase):
    """전종목 조회 블록: 이미 계산된 값만 축약해 담고, 검증 게이트를 통과해야 한다."""

    def _universe(self):
        price_map = {
            "360750": {"name": "TIGER 미국S&P500", "value": 791_650_000_000, "close": 18500},
            "233740": {"name": "KODEX 코스닥150레버리지", "value": 1_094_003_000_000, "close": 6000},
        }
        basic_info = {
            "360750": {"issuer": "미래에셋자산운용", "list_date": "20160804", "isin": "KR7360750005"},
            "233740": {"issuer": "삼성자산운용", "list_date": "20161117", "isin": "KR7233740008"},
        }
        period_returns = {"1D": {"360750": -1.034, "233740": -14.401}}
        for key in ("1W", "1M", "3M", "6M", "1Y", "YTD"):
            period_returns[key] = {"360750": 1.234}
        retail_flow = {"top_buy": [{"ticker": "360750", "net_value_eok": 186.97}], "top_sell": []}
        return build_etf_universe(price_map, basic_info, period_returns, retail_flow, "2026-12-04")

    def test_universe_items_round_and_flag(self):
        universe = self._universe()
        self.assertEqual(universe["count"], 2)
        by_ticker = {it["t"]: it for it in universe["items"]}
        self.assertEqual(by_ticker["360750"]["r"]["1D"], -1.03)
        self.assertEqual(by_ticker["360750"]["f"], 186.97)
        self.assertNotIn("f", by_ticker["233740"])
        self.assertEqual(by_ticker["233740"]["x"], 1)
        self.assertEqual(by_ticker["360750"]["x"], 0)
        self.assertEqual(by_ticker["360750"]["v"], 7916.5)
        self.assertEqual(by_ticker["360750"]["i"], "미래에셋자산운용")
        self.assertEqual(by_ticker["360750"]["l"], "2016-08-04")
        # 없는 기간은 비워 둔다(추정으로 채우지 않는다).
        self.assertNotIn("1M", by_ticker["233740"]["r"])

    def test_universe_passes_validation_and_flags_mismatch(self):
        universe = self._universe()
        payload = {
            "schema_version": "2.6.0",
            "as_of_date": "2026-12-04",
            "total_etf_count": 2,
            "retail_flow": {"available": False, "unavailable_reason": "test", "top_buy": [], "top_sell": []},
            "returns": {},
            "etf_universe": universe,
        }
        errs = [e for e in validate_daily_board(payload, allow_sample=True) if "etf_universe" in e]
        self.assertEqual(errs, [])

        payload["etf_universe"]["as_of_date"] = "2026-12-03"
        errs = validate_daily_board(payload, allow_sample=True)
        self.assertTrue(any("etf_universe.as_of_date" in e for e in errs))

    # ---- 장 마감 직후 회차: 당일 수급 미공표는 실패가 아니라 '전일 확정 수급' 폴백 ----

    def _intraday_client(self, official_count: int, universe: int, naver_no_data: int):
        """KRX가 일부만 응답하고 네이버 당일치가 없는 장 마감 직후 상황."""
        items = [
            {"ticker": f"{i:06d}", "isin": f"KR7{i:09d}", "name": f"ETF{i}",
             "trade_value": 10_000 - i, "close": 10_000, "aum": 1_000}
            for i in range(universe)
        ]
        for it in items:
            it["isin"] = f"KR7{int(it['ticker']):09d}"
        price_map = {it["ticker"]: {"name": it["name"], "change_pct": 1.23,
                                     "value": it["trade_value"], "aum": it["aum"]}
                     for it in items}
        basic_info = {it["ticker"]: {"isin": it["isin"]} for it in items}
        rows = [
            {"ticker": it["ticker"], "name": it["name"], "isin": it["isin"],
             "buy_value": 3_000_000, "sell_value": 1_000_000, "net_value": 2_000_000,
             "buy_volume": 30, "sell_volume": 10, "net_volume": 20,
             "flow_source": "krx_mdcstat04901"}
            for it in items[:official_count]
        ]

        class FakeClient:
            def fetch_etf_retail_market_flow(self, yyyymmdd):
                return {
                    "retail": {"buy_value": 9_000_000_000_000, "sell_value": 7_000_000_000_000,
                               "net_value": 2_000_000_000_000},
                    "investors": {},
                }

            def fetch_etf_retail_flows(self, yyyymmdd, batch, max_workers=8):
                return {
                    "rows": rows[: len(batch)],
                    "stats": {"requested": len(batch), "succeeded": len(rows[: len(batch)]),
                              "failed": 0, "failed_ratio": 0.0, "elapsed_sec": 1.0,
                              "id_mode": "minimal_single_isin", "errors": []},
                }

            def fetch_etf_retail_flow_batch_naver(self, yyyymmdd, batch,
                                                 max_workers=3, min_interval=0.05):
                return {"rows": [], "stats": {"no_data": naver_no_data, "errors": [],
                                              "workers": 3, "elapsed_sec": 1.0,
                                              "succeeded": 0, "failed": 0}}

        return FakeClient(), price_map, basic_info

    def test_same_day_partial_retail_falls_back_to_previous_day(self):
        """12/7·12/8 15:40 실패 재현: 공식 166/400 + 네이버 미공표 → 발행 대신 PENDING."""
        now = datetime(2026, 12, 9, 16, 58, tzinfo=timezone(timedelta(hours=9)))
        client, price_map, basic_info = self._intraday_client(166, 1188, 1022)
        out = collect_retail_flow(client, "20261209", price_map, basic_info, now)
        self.assertFalse(out["available"])
        self.assertEqual(out["completeness"], "PENDING")
        self.assertEqual(out["unavailable_kind"], "PENDING")
        self.assertIn("집계 전", out["unavailable_reason"])
        self.assertIn("166/400", out["unavailable_reason"])

    def test_same_day_full_official_coverage_still_publishes(self):
        """18:15 회차(공식 400/400·네이버 미공표)는 기존대로 일부 누락 표기로 발행한다."""
        now = datetime(2026, 12, 9, 19, 25, tzinfo=timezone(timedelta(hours=9)))
        client, price_map, basic_info = self._intraday_client(400, 1188, 788)
        with patch("fetch_daily_board.collect_retail_periods", return_value={}):
            out = collect_retail_flow(client, "20261209", price_map, basic_info, now)
        self.assertTrue(out["available"])
        self.assertEqual(out["retail_flow"]["completeness"], "PARTIAL")

    def test_backfill_day_keeps_the_strict_gate(self):
        """익일 07:00 백필은 전일 확정치가 이미 나온 뒤라 폴백 없이 실패해야 한다."""
        now = datetime(2026, 12, 9, 7, 55, tzinfo=timezone(timedelta(hours=9)))
        self.assertFalse(
            same_day_retail_not_ready("20261208", now, official_rows=166, failed_ratio=0.86)
        )
        self.assertTrue(
            same_day_retail_not_ready("20261209", now, official_rows=166, failed_ratio=0.86)
        )
        # 엔드포인트 자체가 막힌 경우(probe 실패)는 '집계 전'이 아니다.
        self.assertFalse(
            same_day_retail_not_ready("20261209", now, official_rows=0, failed_ratio=1.0,
                                      structural_failure=True)
        )

    def test_validation_accepts_stale_carryover_and_still_blocks_raw_partial(self):
        """전일 확정 수급 이월(stale)은 통과, 같은 숫자의 미공표 부분 수급은 계속 막는다."""
        top_buy = [
            {"ticker": f"{i:06d}", "name": f"ETF{i}", "net_value": 1_000_000 - i,
             "buy_value": 1_000_000 - i, "sell_value": 0, "flow_source": "krx_mdcstat04901"}
            for i in range(20)
        ]
        top_sell = [
            {"ticker": f"{i:06d}", "name": f"ETF{i}", "net_value": -1_000_000 + i,
             "buy_value": 0, "sell_value": 1_000_000 - i, "flow_source": "krx_mdcstat04901"}
            for i in range(20)
        ]
        market_summary = {
            "total_net_value": 146_680_000_000, "total_net_value_eok": 1466.8,
            "total_buy_value_eok": 9_000.0, "total_sell_value_eok": 7_533.2,
            "retail_source": "MDCSTAT04801", "official_row_count": 166,
            "estimated_row_count": 0, "net_buy_etf_count": 600, "net_sell_etf_count": 500,
            "covered_etf_count": 1188,
        }
        retail = {
            "available": True, "completeness": "PARTIAL", "market_summary": market_summary,
            "top_buy": top_buy, "top_sell": top_sell,
            "fetch_stats": {"requested": 1188, "failed": 1022, "failed_ratio": 0.8603},
        }
        base = {
            "schema_version": "2.7.0", "is_sample": False, "as_of_date": "2026-12-09",
            "total_etf_count": 1188, "data_status": "PROVISIONAL_1540_PARTIAL",
            "validation": {"double_check": {"overall_passed": True,
                                             "retail_aggregate": {"enabled": True, "passed": True}}},
            "returns": {
                pkey: {"all": {"top": [], "bottom": []}, "core_1x": {"top": [], "bottom": []}}
                for pkey in ("1D", "1W", "1M", "3M", "6M", "1Y", "YTD")
            },
            "retail_flow": retail,
        }
        raw_errors = validate_daily_board(base, allow_sample=True)
        self.assertTrue(any("retail uncovered ETF ratio too high" in e for e in raw_errors))

        carried = dict(base)
        carried["data_status"] = "RETAIL_PENDING"
        carried["retail_flow"] = dict(
            retail,
            completeness="STALE",
            stale=True,
            stale_reason="당일 개인순매수 집계 전 — KRX 개별종목 응답 166/400종목",
            carried_from_as_of="2026-12-08",
        )
        carried["validation"] = {"double_check": {"overall_passed": True,
                                                   "retail_aggregate": {"enabled": False, "passed": False}}}
        self.assertEqual(validate_daily_board(carried, allow_sample=True), [])

    def test_repeated_carryover_keeps_the_original_confirmed_date(self):
        """이틀 연속 이월이어도 기준일은 실제 공표일을 가리켜야 한다."""
        import tempfile
        from pathlib import Path as _Path

        import fetch_daily_board as fdb

        prior = {
            "as_of_date": "2026-12-08",
            "retail_flow": {
                "available": True, "completeness": "STALE", "stale": True,
                "stale_reason": "당일 개인순매수 집계 전", "carried_from_as_of": "2026-12-05",
                "market_summary": {"total_net_value_eok": 1466.8, "retail_source": "MDCSTAT04801"},
                "top_buy": [{"ticker": "069500", "net_value": 1}], "top_sell": [],
            },
        }
        with tempfile.TemporaryDirectory() as td:
            out = _Path(td) / "daily_board.json"
            out.write_text(json.dumps(prior, ensure_ascii=False), encoding="utf-8")
            got = fdb.load_previous_retail(out)
        self.assertTrue(got["stale"])
        self.assertEqual(got["carried_from_as_of"], "2026-12-05")

    def test_pipeline_carries_over_retail_when_same_day_stats_are_pending(self):
        """15:40 회차 전체 흐름: 시세는 당일, 수급은 전일 확정치 이월 → 종료코드 0."""
        import tempfile
        from pathlib import Path as _Path
        from unittest.mock import MagicMock

        import fetch_daily_board as fdb

        today_yyyymmdd = fdb.datetime.now(fdb.KST).strftime("%Y%m%d")
        universe = [
            {"ticker": f"{i:06d}", "isin": f"KR7{i:09d}", "name": f"ETF{i}",
             "close": 10_000 + i, "change_pct": 0.5, "value": 50_000_000_000 - i, "aum": 10_000_000_000}
            for i in range(1188)
        ]
        prev = {
            "as_of_date": "2026-12-08",
            "retail_flow": {
                "available": True, "completeness": "ESTIMATED_PARTIAL",
                "source": "KRX",
                "market_summary": {
                    "total_net_value": 146_680_000_000, "total_net_value_eok": 1466.8,
                    "total_buy_value_eok": 9_000.0, "total_sell_value_eok": 7_533.2,
                    "retail_source": "MDCSTAT04801", "official_row_count": 400,
                    "estimated_row_count": 788, "net_buy_etf_count": 600,
                    "net_sell_etf_count": 500, "covered_etf_count": 1188,
                    "total_etf_trade_value_eok": 60_000.0,
                },
                "investor_breakdown": {},
                "top_buy": [
                    {"ticker": f"{i:06d}", "name": f"ETF{i}", "net_value": 1_000_000 - i,
                     "buy_value": 1_000_000 - i, "sell_value": 0,
                     "flow_source": "krx_mdcstat04901"}
                    for i in range(20)
                ],
                "top_sell": [
                    {"ticker": f"{i:06d}", "name": f"ETF{i}", "net_value": -1_000_000 + i,
                     "buy_value": 0, "sell_value": 1_000_000 - i,
                     "flow_source": "krx_mdcstat04901"}
                    for i in range(20)
                ],
                "core_1x_top_buy": [], "core_1x_top_sell": [],
            },
        }

        class FakeClient:
            creds = MagicMock(login_id="id", login_pw="pw", api_key=None)

            def resolve_trading_day(self, target):
                return today_yyyymmdd, [dict(r) for r in universe]

            def fetch_etf_basic_info(self):
                return {r["ticker"]: {"isin": r["isin"], "issuer": "테스트", "list_date": "20200101"}
                        for r in universe}

            def fetch_etf_period_returns(self, start, end):
                return {}

            def fetch_etf_retail_market_flow(self, yyyymmdd):
                return {"retail": {"buy_value": 9_000_000_000_000, "sell_value": 7_000_000_000_000,
                                   "net_value": 2_000_000_000_000}, "investors": {}}

            def fetch_etf_retail_flows(self, yyyymmdd, batch, max_workers=8):
                rows = [{"ticker": it["ticker"], "name": it["name"], "isin": it["isin"],
                         "buy_value": 3_000_000, "sell_value": 1_000_000, "net_value": 2_000_000,
                         "buy_volume": 30, "sell_volume": 10, "net_volume": 20,
                         "flow_source": "krx_mdcstat04901"} for it in batch[:166]]
                return {"rows": rows,
                        "stats": {"requested": len(batch), "succeeded": len(rows), "failed": 0,
                                  "failed_ratio": 0.0, "elapsed_sec": 1.0,
                                  "id_mode": "minimal_single_isin", "errors": []}}

            def fetch_etf_retail_flow_batch_naver(self, yyyymmdd, batch,
                                                 max_workers=3, min_interval=0.05):
                return {"rows": [], "stats": {"no_data": len(batch), "errors": [], "workers": 3,
                                              "elapsed_sec": 1.0, "succeeded": 0, "failed": 0}}

        with tempfile.TemporaryDirectory() as td:
            out = _Path(td) / "daily_board.json"
            out.write_text(json.dumps(prev, ensure_ascii=False), encoding="utf-8")
            with patch.object(fdb, "KRXClient", FakeClient), \
                 patch.object(fdb, "collect_retail_periods", return_value={}), \
                 patch.dict("os.environ", {"SKIP_TO_HOLDINGS": "1"}):
                payload = fdb.run_pipeline(out, target_date_str=today_yyyymmdd)
            written = json.loads(out.read_text(encoding="utf-8"))

        self.assertEqual(payload["as_of_date"], f"{today_yyyymmdd[:4]}-{today_yyyymmdd[4:6]}-{today_yyyymmdd[6:]}")
        self.assertEqual(payload["data_status"], "RETAIL_PENDING")
        self.assertTrue(payload["retail_flow"]["stale"])
        self.assertEqual(payload["retail_flow"]["carried_from_as_of"], "2026-12-08")
        self.assertIn("집계 전", payload["retail_flow"]["stale_reason"])
        self.assertEqual(payload["section_timestamps"]["retail_flow"]["as_of_date"], "2026-12-08")
        self.assertEqual(validate_daily_board(written), [])


if __name__ == "__main__":
    unittest.main()
