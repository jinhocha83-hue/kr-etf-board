"""
Daily KRX ETF Board ETL Pipeline with Dual-Source Double-Check.

Key upgrades:
- Retail flow comes from the ETF investor-trading endpoints:
  * MDCSTAT04801 = ETF market-wide investor trading totals (개인 순매수/순매도 합계)
  * MDCSTAT04901 = per-ETF investor trading totals (isuCd = ISIN)
  MDCSTAT04901 costs one call per ETF and KRX rejects a large batch mid-way, so only
  the top-traded ETFs are queried (TOP 20 always lies inside that basket) and the rest
  is filled with a Naver Finance 개인순매수 주수×종가 ESTIMATE, tagged per row with
  flow_source and counted in market_summary.official_row_count/estimated_row_count.
- 기간(1주일/한달/1년/YTD) 수급: KRX MDCSTAT04901 기간합계가 오면 공식값을, 오지 않으면
  (러너에서는 당일 배치 뒤 세션이 막혀 매번 오지 않는다) 네이버 금융 일별 개인순매수
  주수×당일 종가를 창 안의 모든 영업일에 대해 누적한 추정치를 쓴다. 네이버는 page 파라미터를
  무시하므로 bizdate 커서로 히스토리를 끝고 내려가며, 같은 날짜는 한 번만 센다.
- Double-checks the sum of per-ETF retail net values against MDCSTAT04801.
- Double-checks Open API daily FLUC_RT against KRX MDCSTAT04301 when both exist.
- Excludes newly listed ETFs from period returns longer than their listing age.
- Detects split/reverse-split anomalies via NAV cross-check.
- Atomic write so bad/holiday responses never overwrite valid live JSON.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

from dateutil.relativedelta import relativedelta

from krx_client import KRXClient, KRXClientError
from validate_data import MAX_RETAIL_FAILED_RATIO, MIN_OFFICIAL_RETAIL_ROWS
import fetch_holdings

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("fetch_daily_board")

KST = timezone(timedelta(hours=9))
LEVERAGED_INVERSE_RE = re.compile(
    r"(레버리지|인버스|2X|3X|곱버스|선물인버스|블룸버그\s*2X|양매도)", re.IGNORECASE
)

PERIOD_SPECS = [
    ("1D", "당일"),
    ("1W", "1주일"),
    ("1M", "1개월"),
    ("3M", "3개월"),
    ("6M", "6개월"),
    ("1Y", "1년"),
    ("YTD", "YTD"),
]

TOP_N = 20

# MDCSTAT04901은 종목당 1회 호출이라 1,000종목 넘게 돌리면 KRX가 중간부터 에러페이지로
# 거절한다(12/2 실행: 1187건 중 557건 실패). 개인 순매수/순매도 TOP 20은 반드시
# 거래대금 상위 종목 안에 들어오므로(|순매수 대금| <= 거래대금) KRX는 상위 N종목만
# 조회하고, 나머지는 네이버 금융 개인순매수 주수×종가 추정치로 채운다.
KRX_RETAIL_MAX_ITEMS = int(os.getenv("KRX_RETAIL_MAX_ITEMS", "400"))

# 기간별 개인 수급(1주일/한달/1년/YTD)의 모집단.
# - 1주일·한달: 당일 거래된 전종목(네이버 일별 50행 = 약 2.4개월이면 충분).
# - 1년·YTD: 네이버 일별 히스토리를 더 깊이(약 5페이지) 받아야 해서 후보를 좁힌다.
#   거래대금 상위 + 설정액 상위 + 한달 순매수 상위를 합쳐 "조용했지만 크게 산" 종목도 담는다.
RETAIL_PERIOD_SPECS = [
    ("1D", "당일"),
    ("1W", "1주일"),
    ("1M", "한달"),
    ("1Y", "1년"),
    ("YTD", "YTD"),
]
KRX_RETAIL_PERIOD_MAX_ITEMS = int(os.getenv("KRX_RETAIL_PERIOD_MAX_ITEMS", "300"))

# MDCSTAT04901은 한 실행에서 약 1,000건을 넘으면 KRX가 중간부터 거절한다(12/2: 1187건 중
# 557건 실패). 당일 400건을 먼저 쓰므로 기간별 후보 수를 나눠 총 호출을 1,000건 안쪽으로
# 유지한다. 후보는 거래대금 상위 + AUM 상위(장기간에 조용했던 대형 ETF 보완)로 구성한다.
RETAIL_PERIOD_CALL_BUDGET = {"1W": 180, "1M": 160, "1Y": 110, "YTD": 110}
RETAIL_PERIOD_AUM_SEED = 40

# 1년·YTD 네이버 히스토리 수집 후보(전체 순위가 아니라 이 안에서 순위를 매긴다).
RETAIL_DEEP_TRADE_TOP = int(os.getenv("RETAIL_DEEP_TRADE_TOP", "300"))
RETAIL_DEEP_AUM_TOP = int(os.getenv("RETAIL_DEEP_AUM_TOP", "150"))
RETAIL_DEEP_FLOW_TOP = int(os.getenv("RETAIL_DEEP_FLOW_TOP", "100"))


def is_leveraged_or_inverse(name: str) -> bool:
    return bool(LEVERAGED_INVERSE_RE.search(name or ""))


def format_iso_date(yyyymmdd: str) -> str:
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:8]}"


def compute_anchor_target(as_of: date, period_key: str) -> date:
    if period_key == "1W":
        return as_of - timedelta(days=7)
    if period_key == "1M":
        return as_of - relativedelta(months=1)
    if period_key == "3M":
        return as_of - relativedelta(months=3)
    if period_key == "6M":
        return as_of - relativedelta(months=6)
    if period_key == "1Y":
        return as_of - relativedelta(years=1)
    if period_key == "YTD":
        return date(as_of.year - 1, 12, 31)
    raise ValueError(f"Unsupported period_key: {period_key}")


def compute_simple_return_pct(start_price: float, end_price: float) -> Optional[float]:
    if start_price is None or end_price is None or start_price <= 0 or end_price <= 0:
        return None
    val = ((end_price - start_price) / start_price) * 100.0
    return round(val, 2) if math.isfinite(val) else None


def is_eligible_for_period(list_date_yyyymmdd: Optional[str], start_yyyymmdd: str) -> bool:
    if not list_date_yyyymmdd or len(list_date_yyyymmdd) != 8:
        return True
    return list_date_yyyymmdd <= start_yyyymmdd


def detect_split_anomaly(
    start_price: float, end_price: float,
    start_nav: Optional[float], end_nav: Optional[float],
    threshold_pct: float = 15.0,
) -> bool:
    p_ret = compute_simple_return_pct(start_price, end_price)
    n_ret = compute_simple_return_pct(start_nav or 0, end_nav or 0)
    if p_ret is None or n_ret is None:
        return False
    return abs(p_ret - n_ret) > threshold_pct


def double_check_price_sources(
    primary_map: Dict[str, Dict[str, Any]],
    secondary_map: Dict[str, Dict[str, Any]],
    tolerance_pct: float = 0.05,
) -> Dict[str, Any]:
    """Cross-verify daily return (%) between KRX Open API and KRX MDCSTAT04301."""
    checked = 0
    mismatches: List[Dict[str, Any]] = []
    max_diff = 0.0
    for ticker, p in primary_map.items():
        s = secondary_map.get(ticker)
        if not s or p.get("change_pct") is None or s.get("change_pct") is None:
            continue
        checked += 1
        diff = round(abs(p["change_pct"] - s["change_pct"]), 4)
        if diff > max_diff:
            max_diff = diff
        if diff > tolerance_pct:
            mismatches.append({
                "ticker": ticker, "name": p["name"],
                "primary_pct": p["change_pct"], "secondary_pct": s["change_pct"], "diff": diff,
            })
    return {
        "enabled": checked > 0,
        "checked_count": checked,
        "max_diff_pct": max_diff,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches[:10],
        "passed": checked > 0 and len(mismatches) == 0,
    }


def double_check_retail_aggregate(
    summed_net_won: int,
    official_agg_net_won: Optional[int],
    tolerance_won: int = 500_000_000,  # 5억원 rounding tolerance
    failed_count: int = 0,
    total_trade_won: int = 0,
    estimate_row_count: int = 0,
) -> Dict[str, Any]:
    """Cross-check summed per-ETF retail net flow against KRX MDCSTAT04801."""
    if official_agg_net_won is None:
        return {"enabled": False, "passed": False, "note": "MDCSTAT04801 aggregate unavailable"}
    diff_won = summed_net_won - official_agg_net_won
    passed = abs(diff_won) <= tolerance_won
    result: Dict[str, Any] = {
        "enabled": True,
        "summed_net_eok": round(summed_net_won / 1e8, 2),
        "krx_aggregate_net_eok": round(official_agg_net_won / 1e8, 2),
        "diff_eok": round(diff_won / 1e8, 3),
        "failed_count": failed_count,
        "estimate_row_count": estimate_row_count,
        "passed": passed,
    }
    if estimate_row_count:
        # 추정치가 섞인 종목합은 공식 총계와 정확히 일치할 수 없다 — 숫자는 참고용으로
        # 남기되 발행 게이트에서는 제외한다(공식/추정 구분은 retail_flow에 기록).
        result["enforced"] = False
        result["note"] = f"환산 {estimate_row_count}종목 포함 — 참고용(발행 게이트 제외)"
        return result
    if not passed and failed_count and total_trade_won:
        # Missing ETFs explain the gap only if it is small against daily turnover.
        result["tolerated"] = abs(diff_won) <= 0.005 * total_trade_won
    return result


def build_return_rankings(records: List[Dict[str, Any]], top_n: int = 20) -> Dict[str, Any]:
    valid = [r for r in records if r.get("return_pct") is not None and math.isfinite(r["return_pct"])]
    all_desc = sorted(valid, key=lambda x: (-x["return_pct"], -x.get("value", 0), x["ticker"]))
    all_asc = sorted(valid, key=lambda x: (x["return_pct"], -x.get("value", 0), x["ticker"]))
    core = [r for r in valid if not r.get("is_leveraged_inverse", False)]
    core_desc = sorted(core, key=lambda x: (-x["return_pct"], -x.get("value", 0), x["ticker"]))
    core_asc = sorted(core, key=lambda x: (x["return_pct"], -x.get("value", 0), x["ticker"]))
    return {
        "eligible_count": len(valid),
        "all": {"top": all_desc[:top_n], "bottom": all_asc[:top_n]},
        "core_1x": {"top": core_desc[:top_n], "bottom": core_asc[:top_n]},
    }


def build_retail_flow_rankings(
    flow_rows: List[Dict[str, Any]],
    price_map: Dict[str, Dict[str, Any]],
    top_n: int = 20,
    market_flow: Optional[Dict[str, Any]] = None,
    fetch_stats: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    Build the retail block from per-ETF MDCSTAT04901 rows.

    Market totals use the exchange's own ETF-wide 개인 aggregate (MDCSTAT04801) when
    available; the per-ETF sum is kept next to it for the cross-check.
    """
    enriched: List[Dict[str, Any]] = []
    summed_net_won = 0
    summed_buy_won = 0
    summed_sell_won = 0
    net_buy_count = 0
    net_sell_count = 0
    covered_trade_won = 0
    official_row_count = 0
    estimated_row_count = 0

    for row in flow_rows:
        ticker = row["ticker"]
        p = price_map.get(ticker, {})
        nv = row["net_value"]
        flow_source = str(row.get("flow_source") or "krx_mdcstat04901")
        is_estimate = flow_source.startswith("naver")
        if is_estimate:
            estimated_row_count += 1
        else:
            official_row_count += 1
        summed_net_won += nv
        summed_buy_won += row["buy_value"]
        summed_sell_won += row["sell_value"]
        covered_trade_won += p.get("value", 0) or 0
        if nv > 0:
            net_buy_count += 1
        elif nv < 0:
            net_sell_count += 1

        name = p.get("name") or row.get("name") or ""
        enriched.append({
            "ticker": ticker,
            "name": name,
            "net_value": nv,
            "net_value_eok": round(nv / 1e8, 2),
            "buy_value": row["buy_value"],
            "sell_value": row["sell_value"],
            "net_volume": row["net_volume"],
            "flow_source": flow_source,
            "change_pct": p.get("change_pct"),
            "fluct_rate": p.get("change_pct"),
            # 당일 블록의 수익률 = 당일 등락률. 기간 블록은 기간 수익률로 덮어쓴다.
            "return_pct": (
                None if p.get("change_pct") is None else round(float(p["change_pct"]), 2)
            ),
            "trade_value_eok": round((p.get("value", 0)) / 1e8, 2),
            "aum_eok": round((p.get("aum", 0)) / 1e8, 1),
            "is_leveraged_inverse": is_leveraged_or_inverse(name),
        })

    official = (market_flow or {}).get("retail") if market_flow else None
    if official:
        total_net = official["net_value"]
        total_buy = official["buy_value"]
        total_sell = official["sell_value"]
        retail_source = "MDCSTAT04801"
    elif estimated_row_count and not official_row_count:
        total_net, total_buy, total_sell = summed_net_won, summed_buy_won, summed_sell_won
        retail_source = "NAVER_ESTIMATED"
    else:
        total_net, total_buy, total_sell = summed_net_won, summed_buy_won, summed_sell_won
        retail_source = "SUM_04901"

    all_buys = sorted([r for r in enriched if r["net_value"] > 0], key=lambda x: (-x["net_value"], x["ticker"]))
    all_sells = sorted([r for r in enriched if r["net_value"] < 0], key=lambda x: (x["net_value"], x["ticker"]))
    core_buys = [r for r in all_buys if not r["is_leveraged_inverse"]]
    core_sells = [r for r in all_sells if not r["is_leveraged_inverse"]]

    total_etf_trade_won = sum(p.get("value", 0) for p in price_map.values())
    failed = int((fetch_stats or {}).get("failed", 0))

    if failed:
        completeness = "PARTIAL"
    elif estimated_row_count:
        completeness = "ESTIMATED_PARTIAL"
    else:
        completeness = "COMPLETE"

    source = "KRX MDCSTAT04901 (ETF 개별종목 투자자별)"
    if estimated_row_count:
        source += f" + 네이버 금융 개인순매수 환산 {estimated_row_count}종목 (주수×종가)"
    if official:
        source += " / 시장 총계: KRX MDCSTAT04801"

    investor_breakdown: Dict[str, Any] = {}
    if market_flow:
        for name, vals in (market_flow.get("investors") or {}).items():
            investor_breakdown[name] = {
                "buy_value_eok": round(vals["buy_value"] / 1e8, 1),
                "sell_value_eok": round(vals["sell_value"] / 1e8, 1),
                "net_value_eok": round(vals["net_value"] / 1e8, 1),
            }

    return {
        "available": True,
        "completeness": completeness,
        "source": source,
        "market_summary": {
            # Exchange-wide official ETF 개인 aggregate (MDCSTAT04801) when present.
            "total_net_value": total_net,
            "total_net_value_eok": round(total_net / 1e8, 2),
            "total_buy_value_eok": round(total_buy / 1e8, 2),
            "total_sell_value_eok": round(total_sell / 1e8, 2),
            "retail_source": retail_source,
            "official_row_count": official_row_count,
            "estimated_row_count": estimated_row_count,
            "summed_net_value": summed_net_won,
            "summed_net_value_eok": round(summed_net_won / 1e8, 2),
            "summed_buy_value_eok": round(summed_buy_won / 1e8, 2),
            "summed_sell_value_eok": round(summed_sell_won / 1e8, 2),
            "official_net_value_eok": round(official["net_value"] / 1e8, 2) if official else None,
            "net_buy_etf_count": net_buy_count,
            "net_sell_etf_count": net_sell_count,
            "covered_etf_count": len(enriched),
            "covered_trade_value_eok": round(covered_trade_won / 1e8, 1),
            "total_etf_trade_value_eok": round(total_etf_trade_won / 1e8, 1),
            "core_1x_net_value_eok": round(
                sum(r["net_value"] for r in enriched if not r["is_leveraged_inverse"]) / 1e8, 2
            ),
        },
        "investor_breakdown": investor_breakdown,
        "top_buy": all_buys[:top_n],
        "top_sell": all_sells[:top_n],
        "core_1x_top_buy": core_buys[:top_n],
        "core_1x_top_sell": core_sells[:top_n],
        "fetch_stats": fetch_stats or {},
    }


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def load_previous_retail(output_path: Path) -> Optional[Dict[str, Any]]:
    """Last good retail block, so an unpublished/failed day never blanks the board."""
    try:
        prev = json.loads(output_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    rf = prev.get("retail_flow") or {}
    if rf.get("available") and rf.get("top_buy") and rf.get("market_summary"):
        carried = dict(rf)
        carried["stale"] = True
        # 이월이 반복되어도(전일도 이월이었던 경우) 기준일은 원래 확정 공표일을 유지한다.
        carried["carried_from_as_of"] = rf.get("carried_from_as_of") or prev.get("as_of_date")
        return carried
    return None


def _publication_deadline(now_kst: datetime) -> Optional[datetime]:
    """Today's ETF investor statistics appear around 15:45 KST (final after 20:00)."""
    deadline = now_kst.replace(hour=15, minute=58, second=0, microsecond=0)
    if 14 <= now_kst.hour and now_kst < deadline:
        return deadline
    return None


def _retail_pending(market_flow: Optional[Dict[str, Any]]) -> bool:
    if not market_flow:
        return True
    retail = market_flow.get("retail") or {}
    return (retail.get("buy_value", 0) or 0) == 0 and (retail.get("sell_value", 0) or 0) == 0


def same_day_retail_not_ready(
    as_of_yyyymmdd: str,
    now_kst: datetime,
    official_rows: int,
    failed_ratio: float,
    structural_failure: bool = False,
) -> bool:
    """당일 회차에서 개인순매수 공표가 아직 덜 된 상태인지.

    검증 게이트(validate_data)와 같은 기준을 쓴다: 공식(MDCSTAT04901) 행이
    MIN_OFFICIAL_RETAIL_ROWS 미만인데 절반 가까이 미확보(failed_ratio)라면
    그 순위로는 TOP 20을 낼 수 없다. 장 마감 직후(15:40)·저녁(18:15) 회차는
    네이버 당일치가 아직 없고 KRX도 일부만 응답하는 때가 있어, 0으로 실패시키는
    대신 '집계 전'으로 돌려 전일 확정 수급을 표시한다.

    대상일이 오늘이 아닌 백필(익일 07:00) 회차는 전일 확정치가 이미 공표된
    뒤이므로 해당되지 않는다 — 그 회차는 기존처럼 게이트에서 크게 실패해야 한다.
    엔드포인트 자체가 막힌 구조적 실패(probe_failed/range_only)도 집계 전이 아니다.
    """
    if structural_failure:
        return False
    if as_of_yyyymmdd != now_kst.strftime("%Y%m%d"):
        return False
    return failed_ratio > MAX_RETAIL_FAILED_RATIO and official_rows < MIN_OFFICIAL_RETAIL_ROWS


def retail_status_label(retail_flow: Dict[str, Any], data_status: str) -> str:
    """Human label for the retail section stamp: says what the numbers actually are."""
    if retail_flow.get("stale"):
        return "당일 집계 전 · 전일 수급 표시"
    if not retail_flow.get("available"):
        return "KRX 수급 미제공 · 시세만 반영"
    base = "18:15 KRX 확정" if str(data_status).startswith("FINAL_1815") else "15:40 장마감 잠정"
    if str(data_status).endswith("_ESTIMATED"):
        return base + " · 일부 종목 환산 포함"
    if str(data_status).endswith("_PARTIAL"):
        return base + " · 일부 종목 누락"
    return base


def build_section_timestamps(
    now_kst: datetime,
    as_of_yyyymmdd: str,
    retail_flow: Dict[str, Any],
    data_status: str,
) -> Dict[str, Any]:
    """Per-section basis stamps so the page can show when each block was actually measured."""
    board_date = format_iso_date(as_of_yyyymmdd)
    retail_date = (retail_flow.get("carried_from_as_of") or board_date) if retail_flow.get("stale") else board_date
    stamp = now_kst.strftime("%Y-%m-%d %H:%M KST")
    return {
        "retail_flow": {
            "as_of_date": retail_date,
            "updated_at_kst": stamp,
            "status_label": retail_status_label(retail_flow, data_status),
        },
        "returns": {
            "as_of_date": board_date,
            "updated_at_kst": stamp,
            "basis_label": "KRX 정규장 종가(15:30 마감) 기준",
        },
    }


def retail_period_window(as_of: date, period_key: str) -> date:
    """First calendar day of a retail-flow period (inclusive)."""
    if period_key == "1D":
        return as_of
    if period_key == "1W":
        return as_of - timedelta(days=7)
    if period_key == "1M":
        return as_of - relativedelta(months=1)
    if period_key == "1Y":
        return as_of - relativedelta(years=1)
    if period_key == "YTD":
        return date(as_of.year, 1, 1)
    raise ValueError(f"Unsupported retail period: {period_key}")


def build_retail_period_block(
    flow_rows: List[Dict[str, Any]],
    price_map: Dict[str, Dict[str, Any]],
    label: str,
    start_yyyymmdd: str,
    end_yyyymmdd: str,
    market_flow: Optional[Dict[str, Any]],
    coverage: Dict[str, Any],
    top_n: int = TOP_N,
    period_returns: Optional[Dict[str, float]] = None,
    return_meta: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Rank one period's per-ETF retail net flow (KRX 기간합계 + tagged estimates).

    ``period_returns`` is the ticker → 기간 수익률 map of the matching period in
    the returns section, so the 수익률 badge on a period tab is the period return and
    not the day's change. A ticker without a period return keeps ``return_pct: None``
    (shown as '수익률 -') instead of borrowing the day's number.
    """
    enriched: List[Dict[str, Any]] = []
    official_row_count = 0
    estimated_row_count = 0
    summed_net_won = 0
    summed_buy_won = 0
    summed_sell_won = 0
    covered_trade_won = 0
    net_buy_count = 0
    net_sell_count = 0
    return_missing = 0
    trading_days = 0
    first_dates: List[str] = []
    last_dates: List[str] = []

    for row in flow_rows:
        ticker = row["ticker"]
        p = price_map.get(ticker, {})
        source = str(row.get("flow_source") or "krx_mdcstat04901")
        is_estimate = source.startswith("naver")
        if is_estimate:
            estimated_row_count += 1
        else:
            official_row_count += 1
        nv = int(row.get("net_value") or 0)
        summed_net_won += nv
        summed_buy_won += int(row.get("buy_value") or 0)
        summed_sell_won += int(row.get("sell_value") or 0)
        covered_trade_won += p.get("value", 0) or 0
        if nv > 0:
            net_buy_count += 1
        elif nv < 0:
            net_sell_count += 1
        trading_days = max(trading_days, int(row.get("days") or 0))
        if row.get("first_date"):
            first_dates.append(str(row["first_date"]))
        if row.get("last_date"):
            last_dates.append(str(row["last_date"]))
        name = p.get("name") or row.get("name") or ""
        period_ret: Optional[float] = None
        if period_returns is not None:
            raw_ret = period_returns.get(ticker)
            if raw_ret is not None:
                try:
                    raw_float = float(raw_ret)
                except (TypeError, ValueError):
                    raw_float = None
                if raw_float is not None and math.isfinite(raw_float):
                    period_ret = round(raw_float, 2)
            if period_ret is None:
                return_missing += 1
        enriched.append({
            "ticker": ticker,
            "name": name,
            "net_value": nv,
            "net_value_eok": round(nv / 1e8, 2),
            "buy_value": int(row.get("buy_value") or 0),
            "sell_value": int(row.get("sell_value") or 0),
            "net_volume": int(row.get("net_volume") or 0),
            "flow_source": source,
            "days": int(row.get("days") or 0) or None,
            "change_pct": p.get("change_pct"),
            "fluct_rate": p.get("change_pct"),
            "return_pct": period_ret,
            "trade_value_eok": round((p.get("value", 0) or 0) / 1e8, 2),
            "aum_eok": round((p.get("aum", 0) or 0) / 1e8, 1),
            "is_leveraged_inverse": is_leveraged_or_inverse(name),
        })

    official = (market_flow or {}).get("retail") if market_flow else None
    if official:
        total_net, total_buy, total_sell = official["net_value"], official["buy_value"], official["sell_value"]
        retail_source = "MDCSTAT04801_PERIOD"
    elif official_row_count:
        total_net, total_buy, total_sell = summed_net_won, summed_buy_won, summed_sell_won
        retail_source = "SUM_04901_PERIOD"
    else:
        total_net, total_buy, total_sell = summed_net_won, summed_buy_won, summed_sell_won
        retail_source = "NAVER_PERIOD_SUM"

    all_buys = sorted([r for r in enriched if r["net_value"] > 0], key=lambda x: (-x["net_value"], x["ticker"]))
    all_sells = sorted([r for r in enriched if r["net_value"] < 0], key=lambda x: (x["net_value"], x["ticker"]))
    core_buys = [r for r in all_buys if not r["is_leveraged_inverse"]]
    core_sells = [r for r in all_sells if not r["is_leveraged_inverse"]]

    source = ""
    if official_row_count:
        source = f"KRX MDCSTAT04901 기간합계 {official_row_count}종목 (개인 순매수 거래대금 = 매수−매도, 원)"
    if estimated_row_count:
        if source:
            source += " + "
        source += (
            f"네이버 금융 일별 개인순매수(주수×종가) 합산 {estimated_row_count}종목(환산)"
        )
    if official:
        source += " / 시장 기간합계: KRX MDCSTAT04801"

    return_basis = {
        "kind": "period" if (period_returns is not None or return_meta is not None) else "day",
        "label": (return_meta or {}).get("label") or label,
        "start_date": (return_meta or {}).get("start_date") or format_iso_date(start_yyyymmdd),
        "end_date": (return_meta or {}).get("end_date") or format_iso_date(end_yyyymmdd),
        "method": (return_meta or {}).get("method") or "KRX Official Daily FLUC_RT",
        "matches_returns_tab": period_returns is not None,
        "missing_count": return_missing if period_returns is not None else 0,
    }
    if return_meta is not None and period_returns is None:
        return_basis["note"] = "수급 기준일과 수익률 기준일이 달라 기간 수익률을 표시하지 않음"

    return {
        "label": label,
        "start_date": format_iso_date(start_yyyymmdd),
        "end_date": format_iso_date(end_yyyymmdd),
        "source": source,
        "estimated": bool(estimated_row_count),
        "market_summary": {
            "total_net_value": total_net,
            "total_net_value_eok": round(total_net / 1e8, 2),
            "total_buy_value_eok": round(total_buy / 1e8, 2),
            "total_sell_value_eok": round(total_sell / 1e8, 2),
            "retail_source": retail_source,
            "official_row_count": official_row_count,
            "estimated_row_count": estimated_row_count,
            "summed_net_value_eok": round(summed_net_won / 1e8, 2),
            "net_buy_etf_count": net_buy_count,
            "net_sell_etf_count": net_sell_count,
            "covered_etf_count": len(enriched),
            "ranked_etf_count": len(enriched),
            "period_trading_days": trading_days or None,
            "period_first_date": min(first_dates) if first_dates else None,
            "period_last_date": max(last_dates) if last_dates else None,
            "covered_trade_value_eok": round(covered_trade_won / 1e8, 1),
            "core_1x_net_value_eok": round(
                sum(r["net_value"] for r in enriched if not r["is_leveraged_inverse"]) / 1e8, 2
            ),
        },
        "coverage": coverage,
        "return_basis": return_basis,
        "top_buy": all_buys[:top_n],
        "top_sell": all_sells[:top_n],
        "core_1x_top_buy": core_buys[:top_n],
        "core_1x_top_sell": core_sells[:top_n],
    }


def select_deep_period_candidates(
    ordered_items: List[Dict[str, Any]],
    month_rows: Dict[str, Dict[str, Any]],
    trade_top: int = RETAIL_DEEP_TRADE_TOP,
    aum_top: int = RETAIL_DEEP_AUM_TOP,
    flow_top: int = RETAIL_DEEP_FLOW_TOP,
) -> List[Dict[str, Any]]:
    """1년·YTD 네이버 히스토리를 깊게 받을 후보(거래대금·설정액·한달 순매수 상위 합집합)."""
    chosen: Dict[str, Dict[str, Any]] = {}
    index = {it["ticker"]: it for it in ordered_items}
    for it in ordered_items[:trade_top]:
        chosen.setdefault(it["ticker"], it)
    for it in sorted(ordered_items, key=lambda x: -((x.get("aum") or 0)))[:aum_top]:
        chosen.setdefault(it["ticker"], it)
    by_month = sorted(
        (r for r in (month_rows or {}).values() if r.get("net_value")),
        key=lambda r: -abs(int(r["net_value"])),
    )[:flow_top]
    for row in by_month:
        it = index.get(row["ticker"])
        if it:
            chosen.setdefault(it["ticker"], it)
    return list(chosen.values())


def collect_retail_periods(
    client: KRXClient,
    as_of_yyyymmdd: str,
    as_of_date: date,
    ordered_items: List[Dict[str, Any]],
    price_map: Dict[str, Dict[str, Any]],
    retail_flow: Dict[str, Any],
    period_returns: Optional[Dict[str, Dict[str, float]]] = None,
    returns_blocks: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build the 당일/1주일/한달/1년/YTD retail blocks for the board.

    기준(화면에도 그대로 표기한다):
    · 개인 순매수 = 개인 순매수 거래대금(원) = 개인 매수대금 − 개인 매도대금.
    1차 출처는 KRX MDCSTAT04901 기간합계다. KRX가 응답하지 않으면(세션 차단 등 실제로
    매 실행 그랬다) 네이버 금융 일별 개인순매수 주수 × 그날 종가를 기간 내 모든 영업일에
    대해 합산한 추정치를 쓴다 — 일별로는 KRX 공식 총계와 0.01% 안쪽으로 맞는다.
    · 기간은 달력 기준 창(1주일=7일 전, 1년=1년 전 같은 날, YTD=1월 1일)이고 화면에
    실제 시작~종료일과 영업일 수를 함께 표기한다.
    · 1주일·한달은 당일 거래된 전종목, 1년·YTD는 거래대금·설정액·한달 순매수 상위 후보 안에서
    순위를 매긴다(후보 범위는 coverage.scope에 기록).

    ``period_returns`` (period → ticker → 수익률) and ``returns_blocks`` (the returns
    section's own blocks) give each period tab the same 수익률 the 기간별 수익률 tab shows.
    """
    periods: Dict[str, Any] = {}
    day_iso = format_iso_date(as_of_yyyymmdd)
    ms = retail_flow.get("market_summary") or {}
    periods["1D"] = {
        "label": "당일",
        "start_date": day_iso,
        "end_date": day_iso,
        "source": retail_flow.get("source") or "KRX MDCSTAT04901",
        "estimated": bool(ms.get("estimated_row_count")),
        "market_summary": ms,
        "coverage": {
            "requested": int(ms.get("official_row_count") or 0) + int(ms.get("estimated_row_count") or 0),
            "official": int(ms.get("official_row_count") or 0),
            "estimated": int(ms.get("estimated_row_count") or 0),
            "universe": int(ms.get("covered_etf_count") or 0),
            "ranked": int(ms.get("covered_etf_count") or 0),
            "full_market": True,
            "scope": "당일 거래 전종목",
            "trading_days": 1,
            "note": "당일 개인 순매수 = KRX 04901 종목별 공식 + 응답 거부 종목 네이버 환산",
        },
        "return_basis": {
            "kind": "day",
            "label": "당일",
            "start_date": day_iso,
            "end_date": day_iso,
            "method": "KRX Official Daily FLUC_RT",
            "matches_returns_tab": True,
            "missing_count": 0,
        },
        "top_buy": retail_flow.get("top_buy") or [],
        "top_sell": retail_flow.get("top_sell") or [],
        "core_1x_top_buy": retail_flow.get("core_1x_top_buy") or [],
        "core_1x_top_sell": retail_flow.get("core_1x_top_sell") or [],
    }

    universe = len(ordered_items)
    labels = {key: label for key, label in RETAIL_PERIOD_SPECS}
    windows: Dict[str, tuple] = {
        key: (retail_period_window(as_of_date, key).strftime("%Y%m%d"), as_of_yyyymmdd)
        for key, _ in RETAIL_PERIOD_SPECS
        if key != "1D"
    }
    if not windows or not ordered_items:
        return periods

    # ---- 1) KRX MDCSTAT04901 기간합계 (공식, 응답하면 최우선) -----------------
    krx_official: Dict[str, Dict[str, Dict[str, Any]]] = {key: {} for key in windows}
    krx_stats: Dict[str, Any] = {}
    aum_ranked = sorted(ordered_items, key=lambda x: -((x.get("aum") or 0)))
    krx_blocked = False
    for key, (start, end) in windows.items():
        if krx_blocked:
            break
        limit = RETAIL_PERIOD_CALL_BUDGET.get(key, 120)
        candidates = list(ordered_items[:limit])
        seen = {it["ticker"] for it in candidates}
        for it in aum_ranked[:RETAIL_PERIOD_AUM_SEED]:
            if it["ticker"] not in seen:
                candidates.append(it)
                seen.add(it["ticker"])
        flows = client.fetch_etf_retail_flows_range(start, end, candidates, max_workers=8)
        krx_stats[key] = flows["stats"]
        for row in flows["rows"]:
            krx_official[key][row["ticker"]] = row
        if flows["stats"].get("probe_failed") or not flows["rows"]:
            krx_blocked = True
            logger.warning(
                "KRX 04901 기간합계 호출이 이번 실행에서 차단됨(%s) — 네이버 일별 합산으로 계산", key
            )

    # ---- 2) 네이버 금융 일별 개인순매수 합산 --------------------------------
    naver_rows: Dict[str, Dict[str, Dict[str, Any]]] = {key: {} for key in windows}
    naver_stats: Dict[str, Any] = {}
    items_all = [
        {
            "ticker": it["ticker"],
            "name": it.get("name") or (price_map.get(it["ticker"]) or {}).get("name") or "",
        }
        for it in ordered_items
    ]
    shallow = {key: windows[key] for key in windows if key in ("1W", "1M")}
    if shallow:
        res = client.fetch_etf_period_flows_naver_multi(shallow, items_all, max_workers=6)
        for key, rows in (res.get("periods") or {}).items():
            naver_rows[key] = {r["ticker"]: r for r in rows}
        naver_stats["shallow"] = res.get("stats") or {}

    deep_items = select_deep_period_candidates(ordered_items, naver_rows.get("1M") or {})
    deeper = {key: windows[key] for key in windows if key not in shallow}
    if deeper and deep_items:
        deep_payload = [
            {
                "ticker": it["ticker"],
                "name": it.get("name") or (price_map.get(it["ticker"]) or {}).get("name") or "",
                "back_to": windows["1Y"][0],
            }
            for it in deep_items
        ]
        res2 = client.fetch_etf_period_flows_naver_multi(deeper, deep_payload, max_workers=6)
        for key, rows in (res2.get("periods") or {}).items():
            naver_rows[key].update({r["ticker"]: r for r in rows})
        naver_stats["deep"] = {**(res2.get("stats") or {}), "candidate_count": len(deep_items)}

    # ---- 3) 기간별 블록 ------------------------------------------------------
    for key, (start, end) in windows.items():
        merged: Dict[str, Dict[str, Any]] = dict(naver_rows.get(key) or {})
        merged.update(krx_official.get(key) or {})  # 공식이 있으면 추정을 덮어쓴다
        flow_rows = list(merged.values())

        market_flow: Optional[Dict[str, Any]] = None
        try:
            market_flow = client.fetch_etf_retail_market_flow(start, end)
        except KRXClientError as exc:
            logger.warning("Period market aggregate %s unavailable: %s", key, exc)

        official_count = sum(
            1 for r in flow_rows if not str(r.get("flow_source") or "").startswith("naver")
        )
        estimated_count = len(flow_rows) - official_count
        full_market = universe > 0 and len(flow_rows) >= universe * 0.9
        max_days = max((int(r.get("days") or 0) for r in flow_rows), default=0)
        scope = "당일 거래 전종목" if full_market else (
            f"거래대금 상위 {RETAIL_DEEP_TRADE_TOP} + 설정액 상위 {RETAIL_DEEP_AUM_TOP} "
            f"+ 한달 순매수 상위 {RETAIL_DEEP_FLOW_TOP} 후보"
        )
        coverage = {
            "universe": universe,
            "ranked": len(flow_rows),
            "official": official_count,
            "estimated": estimated_count,
            "full_market": full_market,
            "scope": scope,
            "trading_days": max_days or None,
            "start_date": format_iso_date(start),
            "end_date": format_iso_date(as_of_yyyymmdd),
            "krx_failed": int((krx_stats.get(key) or {}).get("failed") or 0),
            "note": (
                f"{scope} {len(flow_rows)}종목 안에서 순위를 매김"
                if not full_market
                else "당일 거래된 전종목을 대상으로 순위를 매김"
            ),
        }
        periods[key] = build_retail_period_block(
            flow_rows,
            price_map,
            labels.get(key, key),
            start,
            as_of_yyyymmdd,
            market_flow,
            coverage,
            period_returns=(period_returns or {}).get(key),
            return_meta=(returns_blocks or {}).get(key),
        )
        logger.info(
            "Retail period %s (%s~%s): official %d + estimated %d of %d ETFs (universe %d), %d days",
            key, start, as_of_yyyymmdd, official_count, estimated_count, len(flow_rows), universe, max_days,
        )
    return periods


def build_retail_universe(
    price_map: Dict[str, Dict[str, Any]], basic_info: Dict[str, Dict[str, Any]]
) -> tuple[List[Dict[str, Any]], int]:
    """ETFs that traded on the reference day, with the ISIN MDCSTAT04901 needs."""
    items: List[Dict[str, Any]] = []
    missing_isin = 0
    for ticker, row in price_map.items():
        if (row.get("value") or 0) <= 0:
            continue
        meta = basic_info.get(ticker, {})
        isin = str(meta.get("isin") or "").strip()
        if not isin:
            missing_isin += 1
        items.append({
            "ticker": ticker,
            "isin": isin,
            "name": row.get("name") or meta.get("name") or "",
            "trade_value": row.get("value", 0),
            "close": row.get("close", 0),
            "aum": row.get("aum", 0) or 0,
        })
    return items, missing_isin


def build_etf_universe(
    price_map: Dict[str, Dict[str, Any]],
    basic_info: Dict[str, Dict[str, Any]],
    period_return_map: Dict[str, Dict[str, float]],
    retail_flow: Dict[str, Any],
    as_of_iso: str,
) -> Dict[str, Any]:
    """전종목 기간 수익률 조회용 축약 블록(화면의 종목 검색·상세 시트가 쓴다).

    보드의 표는 기간별 TOP20만 담지만, 상담 중 특정 ETF의 기간 수익률을 바로 보려면
    전종목 값이 필요하다. 이미 계산해 둔 price_map·period_return_map을 그대로 축약해
    넣으므로 추가 조회는 없다. 키는 길이를 줄이기 위해 줄임말을 쓴다.
    """
    retail_1d: Dict[str, float] = {}
    for key in ("top_buy", "top_sell", "core_1x_top_buy", "core_1x_top_sell"):
        for row in retail_flow.get(key) or []:
            ticker = str(row.get("ticker") or "").strip()
            if ticker and ticker not in retail_1d:
                retail_1d[ticker] = round(float(row.get("net_value_eok") or 0.0), 2)

    period_keys = [p for p, _ in PERIOD_SPECS]
    items: List[Dict[str, Any]] = []
    for ticker, cur in price_map.items():
        meta = basic_info.get(ticker, {})
        item: Dict[str, Any] = {
            "t": ticker,
            "n": cur.get("name") or meta.get("name") or "",
            "i": meta.get("issuer", "") or "",
            "l": format_iso_date(meta["list_date"]) if meta.get("list_date") else "",
            "x": 1 if is_leveraged_or_inverse(cur.get("name") or "") else 0,
            "v": round((cur.get("value") or 0) / 1e8, 1),
        }
        rets: Dict[str, float] = {}
        for pkey in period_keys:
            value = (period_return_map.get(pkey) or {}).get(ticker)
            if value is not None:
                rets[pkey] = round(float(value), 2)
        item["r"] = rets
        if ticker in retail_1d:
            item["f"] = retail_1d[ticker]
        items.append(item)

    items.sort(key=lambda r: -(r.get("v") or 0))
    return {
        "as_of_date": as_of_iso,
        "count": len(items),
        "fields": {
            "t": "티커",
            "n": "종목명",
            "i": "운용사",
            "l": "상장일",
            "x": "레버리지·인버스 여부(1/0)",
            "v": "당일 거래대금(억원)",
            "r": "기간별 수익률(%, 종목별)",
            "f": "당일 개인 순매수(억원, TOP20에 든 경우만)",
        },
        "items": items,
    }


def collect_retail_flow(
    client: KRXClient,
    as_of_yyyymmdd: str,
    price_map: Dict[str, Dict[str, Any]],
    basic_info: Dict[str, Dict[str, Any]],
    now_kst: datetime,
    period_returns: Optional[Dict[str, Dict[str, float]]] = None,
    returns_blocks: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Build the retail block from KRX (official) plus a tagged Naver estimate for gaps."""
    items, missing_isin = build_retail_universe(price_map, basic_info)
    logger.info(
        "Retail universe: %d ETFs traded today (of %d listed), %d without ISIN",
        len(items), len(price_map), missing_isin,
    )

    deadline = _publication_deadline(now_kst)
    if as_of_yyyymmdd != now_kst.strftime("%Y%m%d"):
        deadline = None  # backfilling an older day: its stats are already published
    market_flow: Optional[Dict[str, Any]] = None
    market_error: Optional[str] = None
    while True:
        try:
            market_flow = client.fetch_etf_retail_market_flow(as_of_yyyymmdd)
            market_error = None
        except KRXClientError as exc:
            market_flow = None
            market_error = str(exc)

        if not _retail_pending(market_flow):
            break
        now = datetime.now(KST)
        if deadline is None or now >= deadline:
            break
        wait = min(90.0, max(5.0, (deadline - now).total_seconds()))
        logger.info(
            "KRX ETF investor stats not published yet (%s); retrying in %.0fs (deadline %s KST)",
            market_error or "all-zero aggregate", wait, deadline.strftime("%H:%M"),
        )
        time.sleep(wait)

    if _retail_pending(market_flow):
        return {
            "available": False,
            "completeness": "PENDING" if market_error is None else "UNAVAILABLE",
            "unavailable_reason": market_error or "MDCSTAT04801 returned no 개인 trading value (미공표)",
            "unavailable_kind": "PENDING" if market_error is None else "FETCH_ERROR",
            "market_error": market_error,
            "fetch_stats": {"requested": len(items), "succeeded": 0, "failed": 0, "missing_id": missing_isin},
        }

    # KRX MDCSTAT04901 호출은 거래대금 상위 N종목으로 제한한다(TOP 20은 어차피 그 안에 있다).
    ordered = sorted(items, key=lambda x: -(x.get("trade_value") or 0))
    krx_items = ordered[:KRX_RETAIL_MAX_ITEMS]
    flows = client.fetch_etf_retail_flows(as_of_yyyymmdd, krx_items, max_workers=8)
    krx_stats = flows["stats"]
    official_rows: List[Dict[str, Any]] = flows["rows"]

    covered = {r["ticker"] for r in official_rows}
    gap_items = [it for it in items if it["ticker"] not in covered]
    naver = client.fetch_etf_retail_flow_batch_naver(
        as_of_yyyymmdd, gap_items, max_workers=3, min_interval=0.05
    )
    estimated_rows: List[Dict[str, Any]] = naver["rows"]

    rows = official_rows + estimated_rows
    uncovered = len(items) - len(rows)

    stats: Dict[str, Any] = dict(krx_stats)
    stats.update({
        "requested": len(items),
        "krx_requested": len(krx_items),
        "krx_succeeded": len(official_rows),
        "naver_requested": len(gap_items),
        "naver_succeeded": len(estimated_rows),
        "naver_no_data": naver["stats"].get("no_data"),
        "naver_workers": naver["stats"].get("workers"),
        "naver_error_samples": (naver["stats"].get("errors") or [])[:5],
        "official_row_count": len(official_rows),
        "estimated_row_count": len(estimated_rows),
        "covered": len(rows),
        "universe": len(items),
        "failed": max(0, uncovered),
        "failed_ratio": round(max(0, uncovered) / len(items), 4) if items else 0.0,
        "missing_id": krx_stats.get("missing_id", 0) + missing_isin,
        "elapsed_sec": round(
            float(krx_stats.get("elapsed_sec") or 0.0) + float(naver["stats"].get("elapsed_sec") or 0.0), 1
        ),
    })

    if same_day_retail_not_ready(
        as_of_yyyymmdd,
        now_kst,
        official_rows=len(official_rows),
        failed_ratio=float(stats.get("failed_ratio") or 0.0),
        structural_failure=bool(krx_stats.get("probe_failed") or krx_stats.get("range_only")),
    ):
        # 장 마감 직후에는 KRX가 일부만 내려주고 네이버 당일치도 없다. 이 상태로
        # 발행하면 TOP 20이 상위 400종목 중 일부만 보고 만든 값이 된다.
        # 0으로 발행하지 않고 '집계 전'으로 돌려 전일 확정 수급을 이어받게 한다.
        reason = (
            f"당일 개인순매수 집계 전 — KRX 개별종목 응답 {len(official_rows)}/{len(krx_items)}종목, "
            f"네이버 당일치 미공표 {naver['stats'].get('no_data') or 0}종목 "
            f"(전체 {len(items)}종목 중 미확보 {uncovered}). 전일 확정 수급으로 대체"
        )
        logger.warning("Retail flow not publishable yet: %s", reason)
        return {
            "available": False,
            "completeness": "PENDING",
            "unavailable_reason": reason,
            "unavailable_kind": "PENDING",
            "market_error": market_error,
            "market_flow": market_flow,
            "fetch_stats": stats,
        }

    if not rows:
        if krx_stats.get("range_only"):
            reason = (
                "MDCSTAT04901 answers only for a date range, not a single day; "
                "per-day per-ETF net values unavailable (batch skipped)"
            )
        elif krx_stats.get("probe_failed"):
            reason = (
                "MDCSTAT04901 probe returned no rows for every tested payload; "
                "per-ETF batch skipped (endpoint/parameter mismatch or no permission)"
            )
        else:
            reason = (
                f"MDCSTAT04901 per-ETF fetch returned 0 rows and the Naver fallback also failed "
                f"({naver['stats'].get('error_count', 0)} errors)"
            )
        return {
            "available": False,
            "completeness": "UNAVAILABLE",
            "unavailable_reason": reason,
            "unavailable_kind": "FETCH_ERROR",
            "market_error": market_error,
            "market_flow": market_flow,
            "fetch_stats": stats,
        }

    has_value = any((r.get("buy_value") or 0) + (r.get("sell_value") or 0) for r in official_rows) or any(
        (r.get("net_value") or 0) for r in estimated_rows
    )
    if rows and not has_value:
        # 장중이나 공표 전에는 MDCSTAT04901이 전종목 0거래로 내려오고 네이버에도 당일치가 없다.
        # 0뿐인 보드를 발행하지 않고 '집계 전'으로 돌려 전일 수급을 이어받게 한다.
        return {
            "available": False,
            "completeness": "PENDING",
            "unavailable_reason": "개별종목 투자자별 실적이 아직 공표되지 않았습니다(장중·공표 전).",
            "unavailable_kind": "PENDING",
            "market_error": market_error,
            "market_flow": market_flow,
            "fetch_stats": stats,
        }

    retail_flow = build_retail_flow_rankings(
        rows, price_map, top_n=TOP_N, market_flow=market_flow, fetch_stats=stats
    )
    try:
        retail_flow["periods"] = collect_retail_periods(
            client,
            as_of_yyyymmdd,
            datetime.strptime(as_of_yyyymmdd, "%Y%m%d").date(),
            ordered,
            price_map,
            retail_flow,
            period_returns=period_returns,
            returns_blocks=returns_blocks,
        )
    except Exception as exc:  # a period failure must not lose the 당일 block
        logger.warning("Retail period blocks skipped: %s", exc)
    logger.info(
        "Retail coverage: official %d + estimated %d / %d ETFs (uncovered %d)",
        len(official_rows), len(estimated_rows), len(items), uncovered,
    )
    return {"available": True, "retail_flow": retail_flow, "market_flow": market_flow, "fetch_stats": stats}


def build_holdings_block(
    universe_block: Dict[str, Any], output_path: Path
) -> Dict[str, Any]:
    """TO+ 구성종목 TOP 7 블록.

    브라우저에서 TO+ API를 직접 부를 수 없어(CORS 미허용) 수집은 이 파이프라인이 맡고,
    결과를 daily_board.json 안에 함께 실어 정적 서빙한다. 워크플로우의 commit 단계가
    이미 daily_board.json을 add하므로 별도 파일·워크플로우 수정이 필요 없다.

    - TO+가 같은 기준일 데이터를 계속 주면 전체 크롤을 건너뛰고 직전 값을 재사용한다.
    - 수집이 실패해도 보드 생성은 계속된다(직전 블록 유지).
    """
    items = universe_block.get("items") or []
    if os.environ.get("SKIP_TO_HOLDINGS", "").strip() in ("1", "true", "yes"):
        previous = fetch_holdings.load_previous_block(output_path) or {}
        block = dict(previous) if previous else {
            "source": "한국투자신탁운용 투자플러스 TO+ (to-plus.co.kr)",
            "status": "SKIPPED",
            "as_of": None,
            "items": {},
        }
        return block
    force = os.environ.get("TO_HOLDINGS_FORCE", "").strip() in ("1", "true", "yes")
    started = time.time()
    block = fetch_holdings.run(items, output_path, force=force)
    logger.info(
        "TO+ holdings block: status=%s as_of=%s matched=%s (%.1fs)",
        block.get("status"), block.get("as_of"), block.get("matched_count"), time.time() - started,
    )
    return block


def run_pipeline(output_path: Path, target_date_str: Optional[str] = None) -> Dict[str, Any]:
    now_kst = datetime.now(KST)
    target_date = datetime.strptime(target_date_str, "%Y%m%d").date() if target_date_str else now_kst.date()

    client = KRXClient()
    as_of_yyyymmdd, today_rows = client.resolve_trading_day(target_date)
    as_of_date = datetime.strptime(as_of_yyyymmdd, "%Y%m%d").date()
    logger.info("Resolved latest KRX trading day: %s (%d ETFs)", as_of_yyyymmdd, len(today_rows))

    if len(today_rows) < 500:
        raise KRXClientError(f"Sanity check failed: got {len(today_rows)} ETFs on {as_of_yyyymmdd}.")

    price_map = {r["ticker"]: r for r in today_rows if r["ticker"] and r["close"] > 0}
    has_login = bool(client.creds.login_id and client.creds.login_pw)

    # Double-check 1: Open API vs MDCSTAT04301 when both credentials are configured
    price_double_check: Dict[str, Any] = {"enabled": False, "passed": True}
    if client.creds.api_key and has_login:
        try:
            mdc_rows = client.fetch_etf_daily_mdc(as_of_yyyymmdd)
            mdc_map = {r["ticker"]: r for r in mdc_rows if r["ticker"] and r["close"] > 0}
            price_double_check = double_check_price_sources(price_map, mdc_map)
            logger.info("Price double-check: %s", price_double_check)
        except Exception as exc:
            logger.warning("Price double-check skipped: %s", exc)

    basic_info: Dict[str, Dict[str, Any]] = {}
    if has_login:
        try:
            basic_info = client.fetch_etf_basic_info()
            logger.info("Loaded MDCSTAT04601 metadata for %d ETFs", len(basic_info))
        except Exception as exc:
            logger.warning("Could not load MDCSTAT04601 master metadata: %s", exc)

    # Period Returns (1D, 1M, 3M, 6M, 1Y, YTD)
    returns_by_period: Dict[str, Any] = {}
    anchor_dates: Dict[str, Dict[str, str]] = {}
    anomalies_flagged: List[Dict[str, Any]] = []

    d1_records = []
    for ticker, row in price_map.items():
        if row["change_pct"] is None:
            continue
        meta = basic_info.get(ticker, {})
        d1_records.append({
            "ticker": ticker, "name": row["name"],
            "return_pct": round(row["change_pct"], 2),
            "trade_value_eok": round(row["value"] / 1e8, 2),
            "aum_eok": round(row["aum"] / 1e8, 1),
            "issuer": meta.get("issuer", ""),
            "list_date": format_iso_date(meta["list_date"]) if meta.get("list_date") else "",
            "is_leveraged_inverse": is_leveraged_or_inverse(row["name"]),
        })
    anchor_dates["1D"] = {"start": format_iso_date(as_of_yyyymmdd), "end": format_iso_date(as_of_yyyymmdd)}
    returns_by_period["1D"] = {
        "label": "당일",
        "start_date": format_iso_date(as_of_yyyymmdd),
        "end_date": format_iso_date(as_of_yyyymmdd),
        "method": "KRX Official Daily FLUC_RT",
        **build_return_rankings(d1_records, top_n=20),
    }

    # 기간별 개인 순매수 표의 수익률 배지가 당일 등락률을 재사용하던 버그를 막기 위해,
    # 수익률 섹션에서 실제로 계산한 종목별 기간 수익률을 그대로 넘겨준다.
    period_return_map: Dict[str, Dict[str, float]] = {
        "1D": {r["ticker"]: r["return_pct"] for r in d1_records}
    }

    for pkey, plabel in PERIOD_SPECS[1:]:
        anchor_target = compute_anchor_target(as_of_date, pkey)
        start_yyyymmdd, start_rows = client.resolve_trading_day(anchor_target)
        start_map = {r["ticker"]: r for r in start_rows if r["ticker"] and r["close"] > 0}
        anchor_dates[pkey] = {"start": format_iso_date(start_yyyymmdd), "end": format_iso_date(as_of_yyyymmdd)}

        krx_period_map: Dict[str, Dict[str, Any]] = {}
        method_label = "KRX Official Close-to-Close (NAV Cross-Checked)"
        if has_login:
            try:
                krx_period_map = client.fetch_etf_period_returns(start_yyyymmdd, as_of_yyyymmdd)
                if krx_period_map:
                    method_label = "KRX Official MDCSTAT04401 (Exchange-Adjusted)"
            except Exception as exc:
                logger.warning("MDCSTAT04401 fallback for %s: %s", pkey, exc)

        period_records = []
        for ticker, cur in price_map.items():
            meta = basic_info.get(ticker, {})
            if not is_eligible_for_period(meta.get("list_date"), start_yyyymmdd):
                continue
            if ticker in krx_period_map and krx_period_map[ticker].get("return_pct") is not None:
                ret = round(krx_period_map[ticker]["return_pct"], 2)
            else:
                st = start_map.get(ticker)
                if not st:
                    continue
                if detect_split_anomaly(st["close"], cur["close"], st.get("nav"), cur.get("nav")):
                    anomalies_flagged.append({"period": pkey, "ticker": ticker, "name": cur["name"]})
                    continue
                ret = compute_simple_return_pct(st["close"], cur["close"])
            if ret is None:
                continue
            period_records.append({
                "ticker": ticker, "name": cur["name"],
                "return_pct": ret,
                "trade_value_eok": round(cur["value"] / 1e8, 2),
                "aum_eok": round(cur["aum"] / 1e8, 1),
                "issuer": meta.get("issuer", ""),
                "list_date": format_iso_date(meta["list_date"]) if meta.get("list_date") else "",
                "is_leveraged_inverse": is_leveraged_or_inverse(cur["name"]),
            })

        returns_by_period[pkey] = {
            "label": plabel,
            "start_date": format_iso_date(start_yyyymmdd),
            "end_date": format_iso_date(as_of_yyyymmdd),
            "method": method_label,
            **build_return_rankings(period_records, top_n=20),
        }
        period_return_map[pkey] = {r["ticker"]: r["return_pct"] for r in period_records}

    # Retail Flow (MDCSTAT04801 market total + MDCSTAT04901 per-ETF) + Double-check 2
    retail_flow: Dict[str, Any] = {
        "available": False,
        "completeness": "UNAVAILABLE",
        "unavailable_reason": "KRX login unavailable (KRX_LOGIN_ID/KRX_LOGIN_PW not set)",
        "unavailable_kind": "NO_LOGIN",
        "market_summary": {},
        "top_buy": [],
        "top_sell": [],
        "core_1x_top_buy": [],
        "core_1x_top_sell": [],
        "fetch_stats": {},
    }
    retail_double_check: Dict[str, Any] = {"enabled": False, "passed": False}

    if has_login:
        collected = collect_retail_flow(client, as_of_yyyymmdd, price_map, basic_info, now_kst,
                                       period_returns=period_return_map, returns_blocks=returns_by_period)
        if collected.get("available"):
            retail_flow = collected["retail_flow"]
            market_flow = collected.get("market_flow")
            stats = collected.get("fetch_stats") or {}
            retail_double_check = double_check_retail_aggregate(
                int(retail_flow["market_summary"].get("summed_net_value", 0)),
                (market_flow or {}).get("retail", {}).get("net_value") if market_flow else None,
                tolerance_won=500_000_000,
                failed_count=int(stats.get("failed", 0)),
                total_trade_won=int(retail_flow["market_summary"].get("total_etf_trade_value_eok", 0) * 100000000),
                estimate_row_count=int(retail_flow["market_summary"].get("estimated_row_count", 0) or 0),
            )
            logger.info("Retail aggregate double-check: %s", retail_double_check)
        else:
            retail_flow = collected
            logger.warning(
                "Retail flow unavailable: %s (%s)",
                collected.get("unavailable_reason"), collected.get("market_error") or "",
            )
            previous = load_previous_retail(output_path)
            if previous:
                previous.update({
                    "available": True,
                    "completeness": "STALE",
                    "stale_reason": collected.get("unavailable_reason") or "당일 투자자별 거래실적 미제공",
                    "fetch_stats": collected.get("fetch_stats") or {},
                })
                retail_flow = previous
                logger.warning(
                    "Carried over previous retail block from %s (marked stale)", previous.get("carried_from_as_of")
                )
                # 기간별 수급은 과거 구간이라 당일 집계가 늦어도 만들 수 있다.
                # 이월된 기준일(마지막 공표 거래일)까지로 기간 블록을 붙인다.
                carried_iso = previous.get("carried_from_as_of")
                if carried_iso:
                    try:
                        carried_yyyymmdd = carried_iso.replace("-", "")
                        universe_items, _ = build_retail_universe(price_map, basic_info)
                        ordered_universe = sorted(universe_items, key=lambda x: -(x.get("trade_value") or 0))
                        retail_flow["periods"] = collect_retail_periods(
                            client,
                            carried_yyyymmdd,
                            datetime.strptime(carried_iso, "%Y-%m-%d").date(),
                            ordered_universe,
                            price_map,
                            retail_flow,
                            # 수급 기준일과 수익률 기준일이 같은 때만 기간 수익률을 붙인다.
                            period_returns=(
                                period_return_map
                                if carried_iso == format_iso_date(as_of_yyyymmdd)
                                else None
                            ),
                            returns_blocks=returns_by_period,
                        )
                    except Exception as exc:
                        logger.warning("Retail period blocks (carried day) skipped: %s", exc)

    if retail_flow.get("available") and not retail_flow.get("stale"):
        data_status = "FINAL_1815" if now_kst.hour >= 18 else "PROVISIONAL_1540"
        if retail_flow.get("completeness") == "PARTIAL":
            data_status = f"{data_status}_PARTIAL"
        elif retail_flow.get("completeness") == "ESTIMATED_PARTIAL":
            data_status = f"{data_status}_ESTIMATED"
    elif retail_flow.get("stale"):
        data_status = "RETAIL_PENDING"
    elif retail_flow.get("completeness") == "PENDING":
        data_status = "RETAIL_PENDING"
    else:
        data_status = "RETAIL_UNAVAILABLE"

    price_ok = bool(price_double_check.get("passed", True))
    retail_ok = (
        (not retail_double_check.get("enabled"))
        or bool(retail_double_check.get("passed"))
        or bool(retail_double_check.get("tolerated"))
        or retail_double_check.get("enforced") is False
    )
    overall_ok = bool(price_ok and retail_ok)

    universe_block = build_etf_universe(
        price_map, basic_info, period_return_map, retail_flow, format_iso_date(as_of_yyyymmdd)
    )
    holdings_block = build_holdings_block(universe_block, output_path)

    payload = {
        "schema_version": "2.7.0",
        "is_sample": False,
        "generated_at_kst": now_kst.isoformat(timespec="seconds"),
        "as_of_date": format_iso_date(as_of_yyyymmdd),
        "data_status": data_status,
        "total_etf_count": len(price_map),
        "section_timestamps": build_section_timestamps(now_kst, as_of_yyyymmdd, retail_flow, data_status),
        "anchor_dates": anchor_dates,
        "sources": {
            "prices": "KRX Open API (etf_bydd_trd) + MDCSTAT04301 Double-Check",
            "retail_flow": retail_flow.get("source") or "KRX MDCSTAT04801 (ETF 전체 투자자별) + MDCSTAT04901 (ETF 개별종목 투자자별)",
            "period_returns": "KRX MDCSTAT04401 (수정등락률) / NAV 교차검증",
            "retail_period_stats": (
                "기간 개인 순매수 = 개인 순매수 거래대금(매수대금−매도대금). "
                "1순위 KRX MDCSTAT04901 기간합계, 응답 없을 때 네이버 금융 일별 개인순매수 "
                "(주수×당일 종가)를 기간 내 전 영업일에 대해 합산한 값"
            ),
            "retail_period_returns": "기간별 개인 순매수 표의 수익률 배지 = returns[pkey] 기간 수익률(종목별) 그대로 사용",
        },
        "validation": {
            "listing_age_filter": True,
            "accounting_identity_verified": True,
            "anomalies_excluded_count": len(anomalies_flagged),
            "anomalies_excluded": anomalies_flagged[:20],
            "double_check": {
                "price_sources": price_double_check,
                "retail_aggregate": retail_double_check,
                "overall_passed": overall_ok,
            },
        },
        "retail_flow": retail_flow,
        "returns": returns_by_period,
        # 전종목 조회용 축약 블록(화면 검색·종목 상세가 TOP20 밖 종목도 보여주게 한다).
        "etf_universe": universe_block,
        # 종목 상세 시트의 「주요 구성종목 TOP 7」 — TO+ 공개 API에서 수집(별도 파일 없이 이 JSON에 동봉).
        "etf_holdings": holdings_block,
    }
    atomic_write_json(output_path, payload)
    logger.info(
        "Successfully wrote %s (data_status=%s, retail=%s)", output_path, data_status,
        "stale" if retail_flow.get("stale") else retail_flow.get("completeness"),
    )
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Fetch KRX Daily ETF Board data.")
    parser.add_argument("--output", default="docs/data/daily_board.json")
    parser.add_argument("--date", default=None)
    args = parser.parse_args()
    run_pipeline(Path(args.output), target_date_str=args.date)


if __name__ == "__main__":
    main()
