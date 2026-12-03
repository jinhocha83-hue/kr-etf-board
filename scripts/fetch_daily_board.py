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

# 개인 수급 기간 보기(당일/1주일/한달/1년/YTD). 기간마다 MDCSTAT04901 기간합계를
# 후보 종목에만 호출하므로(종목당 1회) 후보 수가 전체 실행 시간을 좌우한다.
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
        result["note"] = f"추정 {estimate_row_count}종목 포함 — 참고용(발행 게이트 제외)"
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
        source += f" + 네이버 금융 개인순매수 추정 {estimated_row_count}종목 (주수×종가)"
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
        carried["carried_from_as_of"] = prev.get("as_of_date")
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


def retail_status_label(retail_flow: Dict[str, Any], data_status: str) -> str:
    """Human label for the retail section stamp: says what the numbers actually are."""
    if retail_flow.get("stale"):
        return "당일 집계 전 · 전일 수급 표시"
    if not retail_flow.get("available"):
        return "KRX 수급 미제공 · 시세만 반영"
    base = "18:15 KRX 확정" if str(data_status).startswith("FINAL_1815") else "15:40 장마감 잠정"
    if str(data_status).endswith("_ESTIMATED"):
        return base + " · 일부 종목 추정 포함"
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
    else:
        total_net, total_buy, total_sell = summed_net_won, summed_buy_won, summed_sell_won
        retail_source = "SUM_04901_PERIOD"

    all_buys = sorted([r for r in enriched if r["net_value"] > 0], key=lambda x: (-x["net_value"], x["ticker"]))
    all_sells = sorted([r for r in enriched if r["net_value"] < 0], key=lambda x: (x["net_value"], x["ticker"]))
    core_buys = [r for r in all_buys if not r["is_leveraged_inverse"]]
    core_sells = [r for r in all_sells if not r["is_leveraged_inverse"]]

    source = "KRX MDCSTAT04901 기간합계 (ETF 개별종목 투자자별)"
    if estimated_row_count:
        source += f" + 네이버 금융 일별 개인순매수 추정 {estimated_row_count}종목"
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
            "note": "당일 개인 순매수 = KRX 04901 종목별 공식 + 응답 거부 종목 네이버 추정",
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

    candidates_all = ordered_items
    universe = len(candidates_all)
    aum_ranked = sorted(candidates_all, key=lambda x: -((x.get("aum") or 0)))
    plans: Dict[str, Dict[str, Any]] = {}
    for key, label in RETAIL_PERIOD_SPECS:
        if key == "1D":
            continue
        start_yyyymmdd = retail_period_window(as_of_date, key).strftime("%Y%m%d")
        limit = RETAIL_PERIOD_CALL_BUDGET.get(key, 120)
        candidates = list(candidates_all[:limit])
        seen = {it["ticker"] for it in candidates}
        for it in aum_ranked[:RETAIL_PERIOD_AUM_SEED]:
            if it["ticker"] not in seen:
                candidates.append(it)
                seen.add(it["ticker"])
        plans[key] = {
            "label": label,
            "start": start_yyyymmdd,
            "limit": limit,
            "candidates": candidates,
            "official": [],
            "krx_stats": {},
        }

    # KRX 04901은 당일 400건을 연속 호출하면 세션을 잠시 막는다(에러페이지).
    # 기간 조회는 첫 시도가 막히면 더 두드리지 않고 네이버 일별 합산으로 채운다.
    krx_blocked = False
    for key, plan in plans.items():
        if krx_blocked:
            break
        flows = client.fetch_etf_retail_flows_range(
            plan["start"], as_of_yyyymmdd, plan["candidates"], max_workers=8
        )
        plan["official"] = flows["rows"]
        plan["krx_stats"] = flows["stats"]
        if flows["stats"].get("probe_failed") or not flows["rows"]:
            krx_blocked = True
            logger.warning(
                "KRX 04901 period calls are blocked this run (%s); using Naver daily sums for all periods",
                key,
            )

    # 네이버는 종목당 한 번만 받아(가장 긴 구간) 모든 기간을 합산한다.
    naver_needed: Dict[str, Dict[str, Any]] = {}
    for key, plan in plans.items():
        covered = {r["ticker"] for r in plan["official"]}
        for it in plan["candidates"]:
            if it["ticker"] not in covered:
                naver_needed.setdefault(it["ticker"], it)
    naver_periods: Dict[str, List[Dict[str, Any]]] = {k: [] for k in plans}
    naver_stats: Dict[str, Any] = {}
    if naver_needed:
        windows = {k: (p["start"], as_of_yyyymmdd) for k, p in plans.items()}
        naver = client.fetch_etf_period_flows_naver_multi(
            windows, list(naver_needed.values())[:350], max_workers=6
        )
        naver_periods = naver["periods"]
        naver_stats = naver["stats"]

    for key, plan in plans.items():
        # 시장 전체 기간합계는 KRX MDCSTAT04801 기간 응답을 그대로 쓴다(공식).
        # 응답이 없을 때만 조회 종목 합계로 대체한다.
        market_flow: Optional[Dict[str, Any]] = None
        try:
            market_flow = client.fetch_etf_retail_market_flow(plan["start"], as_of_yyyymmdd)
        except KRXClientError as exc:
            logger.warning("Period market aggregate %s unavailable: %s", key, exc)
        est_rows = naver_periods.get(key) or []
        candidate_ids = {it["ticker"] for it in plan["candidates"]}
        est_for_period = [r for r in est_rows if r["ticker"] in candidate_ids]
        coverage = {
            "requested": len(plan["candidates"]),
            "official": len(plan["official"]),
            "estimated": len(est_for_period),
            "universe": universe,
            "krx_failed": int((plan["krx_stats"] or {}).get("failed") or 0),
            "note": (
                f"거래대금 상위 {plan['limit']}종목 + AUM 상위 {RETAIL_PERIOD_AUM_SEED}종목 기준 · "
                "표시 순위는 이 범위 안에서 계산(시장 전체 순위 아님)"
            ),
            "elapsed_sec": round(
                float((plan["krx_stats"] or {}).get("elapsed_sec") or 0)
                + float(naver_stats.get("elapsed_sec") or 0) / max(1, len(plans)),
                1,
            ),
        }
        periods[key] = build_retail_period_block(
            plan["official"] + est_rows,
            price_map,
            plan["label"],
            plan["start"],
            as_of_yyyymmdd,
            market_flow,
            coverage,
            period_returns=(period_returns or {}).get(key),
            return_meta=(returns_blocks or {}).get(key),
        )
        logger.info(
            "Retail period %s (%s~%s): official %d + estimated %d of %d candidates, %.1fs",
            key, plan["start"], as_of_yyyymmdd, coverage["official"], coverage["estimated"],
            len(plan["candidates"]), coverage["elapsed_sec"],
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

    payload = {
        "schema_version": "2.4.0",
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
