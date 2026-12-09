"""
CI Pre-Commit Data Integrity & Double-Check Gate ("절대 수치가 틀리면 안됨").
"""

from __future__ import annotations

import json
import math
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Dict, List

REQUIRED_PERIODS = ["1D", "1W", "1M", "3M", "6M", "1Y", "YTD"]
RETAIL_PERIODS = ["1D", "1W", "1M", "1Y", "YTD"]

# 당일 개인순매수(MDCSTAT04901) 발행 기준 — TOP 20을 낼 수 있는 최소 공식 커버리지.
# 장 마감 직후에는 KRX가 일부 요청만 내려주고 네이버 당일치도 아직 없으므로,
# 이 기준에 못 미치면 발행하지 않고 fetch_daily_board가 전일 확정 수급으로 대체한다.
MIN_OFFICIAL_RETAIL_ROWS = 350
MAX_RETAIL_FAILED_RATIO = 0.10


def _version_at_least(value: Any, target: tuple) -> bool:
    """Schema gate for checks that only newer payloads must satisfy."""
    try:
        parts = tuple(int(p) for p in str(value or "0").split(".")[:3])
    except ValueError:
        return False
    return parts >= target


def _weekdays_between(start_iso: str, end_iso: str) -> int:
    """Business days (Mon~Fri) in an inclusive ISO date window; 0 when unparseable."""
    try:
        start = date.fromisoformat(str(start_iso))
        end = date.fromisoformat(str(end_iso))
    except (TypeError, ValueError):
        return 0
    if end < start:
        return 0
    days = 0
    cur = start
    while cur <= end:
        if cur.weekday() < 5:
            days += 1
        cur += timedelta(days=1)
    return days


def validate_daily_board(data: Dict[str, Any], allow_sample: bool = False) -> List[str]:
    errors: List[str] = []
    if data.get("is_sample") and not allow_sample:
        errors.append("daily_board.json is still marked is_sample=True.")
    if not data.get("as_of_date"):
        errors.append("Missing as_of_date.")
    if not allow_sample and data.get("total_etf_count", 0) < 500:
        errors.append(f"total_etf_count too low: {data.get('total_etf_count')}")

    # Double-check verification gate
    dc = data.get("validation", {}).get("double_check", {})
    if dc and dc.get("overall_passed") is False:
        errors.append("Dual-source double-check FAILED (price or retail aggregate mismatch).")

    rf = data.get("retail_flow", {})
    ms = rf.get("market_summary", {})
    available = rf.get("available", True)
    stale = bool(rf.get("stale"))

    if not available:
        # An empty retail block is only acceptable when the run says so explicitly.
        if not rf.get("unavailable_reason"):
            errors.append("retail_flow marked unavailable without unavailable_reason.")
        if rf.get("unavailable_kind") == "NO_LOGIN":
            errors.append("retail_flow unavailable: KRX login missing (set KRX_LOGIN_ID/KRX_LOGIN_PW).")
        if rf.get("top_buy") or rf.get("top_sell"):
            errors.append("retail_flow marked unavailable but still carries TOP lists.")
    else:
        if stale and not rf.get("stale_reason"):
            errors.append("retail_flow is carried over (stale) without stale_reason.")
        if "total_net_value_eok" not in ms:
            errors.append("retail_flow.market_summary missing total_net_value_eok (all-ETF total).")
        estimated_rows = int(ms.get("estimated_row_count") or 0)
        retail_source = ms.get("retail_source")
        if retail_source not in ("MDCSTAT04801", "SUM_04901", "NAVER_ESTIMATED"):
            errors.append(f"retail_flow.market_summary has unknown retail_source: {retail_source}")
        if retail_source == "NAVER_ESTIMATED":
            # No exchange total available: buy/sell gross values are unknown by construction.
            if estimated_rows <= 0:
                errors.append("retail_source=NAVER_ESTIMATED without estimated_row_count.")
        else:
            if (ms.get("total_buy_value_eok") or 0) <= 0 or (ms.get("total_sell_value_eok") or 0) <= 0:
                errors.append(
                    f"retail_flow.market_summary has zero gross buy/sell "
                    f"(buy={ms.get('total_buy_value_eok')}, sell={ms.get('total_sell_value_eok')})."
                )
        if (ms.get("total_net_value_eok") or 0) == 0 and (ms.get("total_net_value") or 0) == 0:
            errors.append("retail_flow.market_summary total retail net is exactly zero (0 vs 0 fake pass).")
        if (ms.get("covered_etf_count") or 0) <= 0:
            errors.append("retail_flow covers zero ETFs.")
        if (int(ms.get("official_row_count") or 0) + estimated_rows) <= 0:
            errors.append("retail_flow has neither official nor estimated rows.")
        counts = (ms.get("net_buy_etf_count") or 0) + (ms.get("net_sell_etf_count") or 0)
        if counts <= 50:
            errors.append(f"retail_flow net buy/sell ETF count too low: {counts}")
        if not stale:
            fs = rf.get("fetch_stats") or {}
            if (fs.get("failed_ratio") or 0) > MAX_RETAIL_FAILED_RATIO and (
                int(ms.get("official_row_count") or 0) < MIN_OFFICIAL_RETAIL_ROWS
            ):
                errors.append(
                    f"retail uncovered ETF ratio too high: {fs.get('failed_ratio')} "
                    f"({fs.get('failed')}/{fs.get('requested')})"
                )

    for key, asc, count_key in (("top_buy", False, "net_buy_etf_count"), ("top_sell", True, "net_sell_etf_count")):
        rows = rf.get(key, [])
        if available:
            expected = min(20, int(ms.get(count_key) or 0))
            if len(rows) < expected:
                errors.append(f"retail_flow.{key} has {len(rows)} rows, expected {expected}")
        prev = None
        for idx, row in enumerate(rows, 1):
            nv, bv, sv = row.get("net_value"), row.get("buy_value"), row.get("sell_value")
            flow_source = str(row.get("flow_source") or "krx_mdcstat04901")
            is_estimate = flow_source.startswith("naver")
            if nv is None or (not asc and nv <= 0) or (asc and nv >= 0):
                errors.append(f"retail_flow.{key}[{idx}] invalid sign: {nv}")
            if is_estimate:
                # Naver rows carry 주수 only; a KRW buy/sell split would be invented.
                if (bv or 0) != 0 or (sv or 0) != 0:
                    errors.append(f"retail_flow.{key}[{idx}] estimated row carries buy/sell values")
            elif bv is not None and sv is not None and nv != (bv - sv):
                errors.append(f"retail_flow.{key}[{idx}] accounting identity failed: {nv} != {bv} - {sv}")
            if prev is not None and ((not asc and nv > prev) or (asc and nv < prev)):
                errors.append(f"retail_flow.{key} sorting violated at index {idx}")
            prev = nv

    if available and not stale:
        rc = dc.get("retail_aggregate", {})
        if not rc.get("enabled"):
            errors.append("retail aggregate double-check (MDCSTAT04901 sum vs MDCSTAT04801) was not performed.")
        elif rc.get("passed") is False and not rc.get("tolerated") and rc.get("enforced", True):
            errors.append(
                "retail aggregate double-check FAILED: sum "
                f"{rc.get('summed_net_eok')}억 vs KRX {rc.get('krx_aggregate_net_eok')}억 "
                f"(diff {rc.get('diff_eok')}억, failed items {rc.get('failed_count')})"
            )

    if available and not stale and _version_at_least(data.get("schema_version"), (2, 3, 0)):
        strict_returns = _version_at_least(data.get("schema_version"), (2, 4, 0))
        strict_coverage = _version_at_least(data.get("schema_version"), (2, 5, 0))
        periods = rf.get("periods")
        if not isinstance(periods, dict) or not periods:
            errors.append("retail_flow.periods missing (당일/1주일/한달/1년/YTD 기간별 수급).")
        else:
            for pkey in RETAIL_PERIODS:
                block = periods.get(pkey)
                if not isinstance(block, dict):
                    errors.append(f"retail_flow.periods.{pkey} missing")
                    continue
                for date_key in ("start_date", "end_date"):
                    if not block.get(date_key):
                        errors.append(f"retail_flow.periods.{pkey} missing {date_key}")
                cov = block.get("coverage") or {}
                if int(cov.get("official") or 0) + int(cov.get("estimated") or 0) <= 0:
                    errors.append(f"retail_flow.periods.{pkey} covers zero ETFs")
                if "total_net_value_eok" not in (block.get("market_summary") or {}):
                    errors.append(f"retail_flow.periods.{pkey}.market_summary missing total_net_value_eok")
                if strict_coverage:
                    errors.extend(_validate_period_basis(pkey, block))
                for key, asc in (("top_buy", False), ("top_sell", True)):
                    prows = block.get(key) or []
                    if not prows:
                        errors.append(f"retail_flow.periods.{pkey}.{key} is empty")
                    if len(prows) > 20:
                        errors.append(f"retail_flow.periods.{pkey}.{key} has {len(prows)} rows (max 20)")
                    prev = None
                    for idx, row in enumerate(prows, 1):
                        nv = row.get("net_value")
                        if nv is None or (not asc and nv <= 0) or (asc and nv >= 0):
                            errors.append(f"retail_flow.periods.{pkey}.{key}[{idx}] invalid sign: {nv}")
                        if prev is not None and ((not asc and nv > prev) or (asc and nv < prev)):
                            errors.append(f"retail_flow.periods.{pkey}.{key} sorting violated at index {idx}")
                        prev = nv
                        if strict_returns:
                            if "return_pct" not in row:
                                errors.append(
                                    f"retail_flow.periods.{pkey}.{key}[{idx}] missing return_pct (기간 수익률)"
                                )
                            elif row.get("return_pct") is not None and not math.isfinite(float(row["return_pct"])):
                                errors.append(
                                    f"retail_flow.periods.{pkey}.{key}[{idx}] invalid return_pct: {row.get('return_pct')}"
                                )
                if strict_returns:
                    basis = block.get("return_basis") or {}
                    if not basis:
                        errors.append(f"retail_flow.periods.{pkey}.return_basis missing")
                    elif pkey != "1D" and not basis.get("matches_returns_tab"):
                        errors.append(
                            f"retail_flow.periods.{pkey} 수익률이 기간 수익률 탭 기준이 아님 "
                            f"(matches_returns_tab={basis.get('matches_returns_tab')})"
                        )
                for key in ("core_1x_top_buy", "core_1x_top_sell"):
                    for idx, row in enumerate(block.get(key) or [], 1):
                        if row.get("is_leveraged_inverse"):
                            errors.append(f"retail_flow.periods.{pkey}.{key}[{idx}] leaked leveraged/inverse ETF")

    returns = data.get("returns", {})
    for pkey in REQUIRED_PERIODS:
        if pkey not in returns:
            errors.append(f"Missing return period: {pkey}")
            continue
        pblock = returns[pkey]
        for bucket in ("all", "core_1x"):
            for side, asc in (("top", False), ("bottom", True)):
                rows = pblock.get(bucket, {}).get(side, [])
                if not allow_sample and len(rows) == 0:
                    errors.append(f"Empty {pkey}.{bucket}.{side}")
                prev = None
                for idx, r in enumerate(rows, 1):
                    val = r.get("return_pct")
                    if val is None or not math.isfinite(val):
                        errors.append(f"{pkey}.{bucket}.{side}[{idx}] invalid return_pct: {val}")
                    elif prev is not None and ((not asc and val > prev) or (asc and val < prev)):
                        errors.append(f"{pkey}.{bucket}.{side} sorting violated at {idx}")
                    if bucket == "core_1x" and r.get("is_leveraged_inverse"):
                        errors.append(f"{pkey}.core_1x.{side}[{idx}] leaked leveraged/inverse ETF")
                    prev = val

    errors.extend(_validate_etf_universe(data, allow_sample))
    return errors


def _validate_etf_universe(data: Dict[str, Any], allow_sample: bool) -> List[str]:
    """전종목 조회 블록이 보드와 같은 기준일·같은 종목 수를 담는지 확인한다."""
    errors: List[str] = []
    block = data.get("etf_universe")
    if not block:
        # 구버전 페이로드(블록 도입 전)는 통과시키고, 있는 경우만 검사한다.
        return errors
    items = block.get("items") or []
    if not items:
        return ["etf_universe present but has no items."]
    if block.get("as_of_date") != data.get("as_of_date"):
        errors.append(
            f"etf_universe.as_of_date({block.get('as_of_date')}) differs from board({data.get('as_of_date')})"
        )
    total = int(data.get("total_etf_count") or 0)
    if not allow_sample and abs(len(items) - total) > 1:
        errors.append(f"etf_universe count({len(items)}) differs from total_etf_count({total})")
    seen = set()
    missing_1d = 0
    for idx, it in enumerate(items, 1):
        ticker = str(it.get("t") or "").strip()
        if not ticker or not it.get("n"):
            errors.append(f"etf_universe.items[{idx}] missing ticker/name")
            continue
        if ticker in seen:
            errors.append(f"etf_universe duplicated ticker: {ticker}")
        seen.add(ticker)
        rets = it.get("r")
        if not isinstance(rets, dict) or not rets:
            errors.append(f"etf_universe.items[{idx}] missing returns")
            continue
        if "1D" not in rets:
            missing_1d += 1
        for pkey, val in rets.items():
            if pkey not in REQUIRED_PERIODS:
                errors.append(f"etf_universe.items[{idx}] unknown period {pkey}")
            elif not isinstance(val, (int, float)) or not math.isfinite(val) or abs(val) > 1000:
                errors.append(f"etf_universe.items[{idx}].r.{pkey} out of range: {val}")
    if not allow_sample and items and missing_1d > len(items) * 0.05:
        errors.append(f"etf_universe items without 1D return: {missing_1d}/{len(items)}")
    return errors


def _validate_period_basis(pkey: str, block: Dict[str, Any]) -> List[str]:
    """기간 수급이 실제 영업일 전체를 덮었는지 확인한다(네이버 50행 상한 재발 방지).

    기간 값이 짧은 히스토리만 합산되면(예전 버그: 1주일·한달·갭년·YTD가 모두 최근 50영업일)
    영업일 수가 창의 평일 수에 크게 못 미친다. 표본으로 거는 계산 게이트다.
    """
    errors: List[str] = []
    ms = block.get("market_summary") or {}
    cov = block.get("coverage") or {}
    if not cov.get("scope"):
        errors.append(f"retail_flow.periods.{pkey}.coverage missing scope(순위 모집단 설명)")
    if pkey == "1D":
        # 당일 블록은 retail_flow.market_summary(KRX 04801/04901)를 그대로 쓰므로
        # 출처·기간 일수는 위쪽 당일 게이트가 이미 본다.
        return errors
    source = ms.get("retail_source")
    if source not in ("MDCSTAT04801_PERIOD", "SUM_04901_PERIOD", "NAVER_PERIOD_SUM"):
        errors.append(f"retail_flow.periods.{pkey}.market_summary unknown retail_source: {source}")
    days = ms.get("period_trading_days")
    if days is None:
        errors.append(f"retail_flow.periods.{pkey}.market_summary missing period_trading_days")
    else:
        weekdays = _weekdays_between(block.get("start_date"), block.get("end_date"))
        if weekdays and int(days) < max(1, int(0.6 * weekdays)):
            errors.append(
                f"retail_flow.periods.{pkey} 기간 영업일 부족: {days}일 "
                f"(창의 평일 {weekdays}일) — 히스토리 누락 의심"
            )
    ranked = cov.get("ranked")
    if ranked is None:
        errors.append(f"retail_flow.periods.{pkey}.coverage missing ranked(순위 모집단 수)")
    elif int(ranked) < 30:
        errors.append(f"retail_flow.periods.{pkey} ranks only {ranked} ETFs")
    universe = int(cov.get("universe") or 0)
    if universe and int(ranked or 0) > universe:
        errors.append(
            f"retail_flow.periods.{pkey}.coverage ranked({ranked}) exceeds universe({universe})"
        )
    return errors


def validate_new_listings(data: Dict[str, Any]) -> List[str]:
    errors: List[str] = []
    if "stages" not in data or "items" not in data:
        return ["new_listings.json missing 'stages' or 'items'."]
    for stage in ("ISIN_ISSUED", "DART_FILING", "KRX_LISTING"):
        if stage not in data["stages"]:
            errors.append(f"new_listings.json missing stage: {stage}")
    for idx, it in enumerate(data.get("items", []), 1):
        if not it.get("product_name"):
            errors.append(f"new_listings.items[{idx}] missing product_name")
    return errors


def main() -> int:
    allow_sample = "--allow-sample" in sys.argv
    errors: List[str] = []
    daily_p = Path("docs/data/daily_board.json")
    listings_p = Path("docs/data/new_listings.json")
    if daily_p.exists():
        errors.extend(validate_daily_board(json.loads(daily_p.read_text(encoding="utf-8")), allow_sample=allow_sample))
    else:
        errors.append(f"Missing {daily_p}")
    if listings_p.exists():
        errors.extend(validate_new_listings(json.loads(listings_p.read_text(encoding="utf-8"))))
    else:
        errors.append(f"Missing {listings_p}")

    if errors:
        print("VALIDATION FAILED:")
        for e in errors:
            print("  -", e)
        return 1
    print("VALIDATION PASSED: All numerical, accounting, and double-check gates succeeded.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
