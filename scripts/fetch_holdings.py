"""
TO+ (한국투자신탁운용 투자플러스, https://to-plus.co.kr) 구성종목 수집기.

배경
- kr-etf-board 데이터에는 6자리 단축코드만 있고 ISIN이 없다. TO+ 공개 API는
  자체 상품코드(`KR5105...`, `K5510...`)를 키로 쓰므로 코드 매핑이 필요하다.
- TO+ 검색 API(`/api/v1/search/etf`)가 1,193종목 카탈로그를 페이지로 내려주고,
  카탈로그의 종목명이 KRX/네이버 종목명과 사실상 동일하다(정규화 후 1,193/1,194 일치).
  따라서 종목명 정규화 매칭으로 단축코드 → TO+ 상품코드를 만든다.
- TO+ API는 `Access-Control-Allow-Origin`을 주지 않아 GitHub Pages 브라우저에서 직접
  호출할 수 없다(CORS 차단). 그래서 수집은 CI/스크립트에서 하고 결과를
  `daily_board.json`의 `etf_holdings` 블록으로 정적 서빙한다.

동작
1. TO+ 카탈로그를 내려받아 종목명 → 상품코드 매핑을 만든다.
2. 대표 종목 1개를 찔러 기준일(baseDate)을 확인한다. 이전 블록의 기준일과 같고
   커버리지가 충분하면 전체 크롤을 건너뛰고 이전 값을 재사용한다(하루 1회 크롤).
3. 종목별 `holdings/preview?limit=7`을 병렬로 받아 상위 7개 구성종목과 비중을 담는다.

실패는 파이프라인 전체를 죽이지 않는다. 크롤이 통째로 막히면(예: 러너 IP 차단)
이전 블록을 그대로 넘겨 보드가 마지막으로 확인된 값을 계속 보여주게 한다.
"""

from __future__ import annotations

import json
import logging
import os
import re
import time
import unicodedata
import urllib.error
import urllib.request
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

logger = logging.getLogger("fetch_holdings")

KST = timezone(timedelta(hours=9))

TO_BASE = "https://to-plus.co.kr"
CATALOG_URL = TO_BASE + "/api/v1/search/etf?page={page}&size={size}"
PREVIEW_URL = TO_BASE + "/api/v1/etf/{code}/holdings/preview?limit={limit}"
PRODUCT_URL = TO_BASE + "/discover/etf/product/{code}"

HOLDINGS_LIMIT = 7
CATALOG_PAGE_SIZE = 100
MAX_WORKERS = 6
REQUEST_TIMEOUT = 15
RETRIES = 1
# 전체 크롤 시간 예산(초). TO+가 느리거나 일부를 막아도 파이프라인이 멈추지 않게 한다.
DEFAULT_CRAWL_BUDGET = 720
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/122.0 Safari/537.36 kr-etf-board/1.0"
)


def _norm_name(name: Any) -> str:
    """종목명 정규화: 공백·'증권상장지수투자신탁' 제거, NFKC, 대문자."""
    text = unicodedata.normalize("NFKC", str(name or ""))
    text = text.replace("증권상장지수투자신탁", "")
    text = re.sub(r"\s+", "", text)
    return text.upper()


def _get_json(url: str) -> Optional[Dict[str, Any]]:
    last_exc: Optional[Exception] = None
    for attempt in range(RETRIES + 1):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
            with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT) as res:
                return json.loads(res.read().decode("utf-8"))
        except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_exc = exc
            # 404는 그 종목에 구성종목이 없다는 뜻이라 재시도하지 않는다.
            if isinstance(exc, urllib.error.HTTPError) and exc.code in (400, 403, 404):
                break
            time.sleep(0.8 * (attempt + 1))
    logger.debug("GET failed %s: %s", url, last_exc)
    return None


def fetch_catalog() -> Dict[str, Dict[str, Any]]:
    """TO+ 전체 ETF 카탈로그를 받아 정규화 종목명 → 카탈로그 항목 dict로 돌려준다."""
    catalog: Dict[str, Dict[str, Any]] = {}
    page = 1
    total = None
    while True:
        payload = _get_json(CATALOG_URL.format(page=page, size=CATALOG_PAGE_SIZE))
        if not payload:
            if page == 1:
                raise RuntimeError("TO+ 카탈로그를 받지 못했습니다.")
            break
        rows = payload.get("data") or []
        meta = payload.get("meta") or {}
        total = meta.get("total", total)
        for row in rows:
            key = _norm_name(row.get("name"))
            if key and key not in catalog:
                catalog[key] = row
        if not meta.get("hasNext") or not rows:
            break
        page += 1
        time.sleep(0.15)
    logger.info("TO+ 카탈로그 %d종목(고지 total=%s) 로드", len(catalog), total)
    return catalog


def fetch_preview(code: str, limit: int = HOLDINGS_LIMIT) -> Optional[Dict[str, Any]]:
    payload = _get_json(PREVIEW_URL.format(code=code, limit=limit))
    if not payload:
        return None
    data = payload.get("data") or {}
    items = []
    for row in data.get("items") or []:
        name = str(row.get("name") or "").strip()
        weight = row.get("weight")
        if not name or weight is None:
            continue
        try:
            items.append([name, round(float(weight), 2)])
        except (TypeError, ValueError):
            continue
    if not items:
        return None
    return {
        "c": code,
        "d": str(data.get("baseDate") or ""),
        "n": data.get("totalCount"),
        "h": items,
    }


def _probe_base_date(sample_codes: Iterable[str]) -> Optional[str]:
    for code in sample_codes:
        entry = fetch_preview(code, limit=1)
        if entry and entry.get("d"):
            return entry["d"]
    return None


def _crawl(codes: Dict[str, str], budget_seconds: int = DEFAULT_CRAWL_BUDGET) -> Tuple[Dict[str, Dict[str, Any]], bool]:
    """종목별 상위 7구성종목을 병렬 수집한다. (결과, 완료여부)를 돌려준다.

    universe는 거래대금 순이라 예산을 넘기면 거래가 많은 종목부터 남는다.
    """
    results: Dict[str, Dict[str, Any]] = {}
    queue = list(codes.items())
    started = time.time()
    timed_out = False
    idx = 0

    def submit_next(pool: ThreadPoolExecutor, futures: Dict[Any, str]) -> None:
        nonlocal idx
        while idx < len(queue) and len(futures) < MAX_WORKERS * 2:
            ticker, code = queue[idx]
            idx += 1
            futures[pool.submit(fetch_preview, code)] = ticker

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as pool:
        futures: Dict[Any, str] = {}
        submit_next(pool, futures)
        while futures:
            done, _ = wait(list(futures.keys()), return_when=FIRST_COMPLETED)
            for future in done:
                ticker = futures.pop(future)
                try:
                    entry = future.result()
                except Exception:  # noqa: BLE001 - 개별 종목 실패는 건너뛴다
                    entry = None
                if entry:
                    results[ticker] = entry
            if time.time() - started > budget_seconds:
                timed_out = True
                logger.warning("TO+ 구성종목 수집 시간 예산(%ds) 초과 — %d/%d종목에서 중단", budget_seconds, len(results), len(codes))
                for future in futures:
                    future.cancel()
                break
            submit_next(pool, futures)
    return results, (not timed_out and len(results) == len(codes))


def build_holdings_block(
    universe_items: List[Dict[str, Any]],
    previous: Optional[Dict[str, Any]] = None,
    force: bool = False,
) -> Dict[str, Any]:
    """`daily_board.json`에 실을 etf_holdings 블록을 만든다.

    universe_items: [{"t": 단축코드, "n": 종목명, "v": 거래대금}, ...]
    previous: 직전 회차의 etf_holdings 블록(없으면 새로 크롤)
    """
    now_kst = datetime.now(KST).isoformat(timespec="seconds")
    base_block: Dict[str, Any] = {
        "source": "한국투자신탁운용 투자플러스 TO+ (to-plus.co.kr)",
        "source_url": TO_BASE,
        "limit": HOLDINGS_LIMIT,
        "product_url_template": PRODUCT_URL.format(code="{code}"),
        "note": "ETF 구성종목 상위 7종목과 편입 비중(%). TO+ 공시 기준일은 종목마다 다를 수 있다.",
    }

    rows = [r for r in universe_items if str(r.get("t") or "").strip()]
    if not rows:
        base_block.update({"status": "NO_UNIVERSE", "as_of": None, "items": {}})
        return base_block

    try:
        catalog = fetch_catalog()
    except Exception as exc:  # noqa: BLE001 - 보드 전체를 죽이지 않는다
        logger.warning("TO+ 카탈로그 실패: %s", exc)
        if previous and previous.get("items"):
            kept = dict(previous)
            kept["status"] = "REUSED_CATALOG_FAILED"
            kept["checked_at_kst"] = now_kst
            return kept
        base_block.update({"status": "CATALOG_FAILED", "as_of": None, "items": {}})
        return base_block

    codes: Dict[str, str] = {}
    matched_names: Dict[str, str] = {}
    unmatched: List[Dict[str, str]] = []
    for row in rows:
        ticker = str(row["t"]).strip()
        entry = catalog.get(_norm_name(row.get("n")))
        if entry and entry.get("code"):
            codes[ticker] = str(entry["code"])
            matched_names[ticker] = str(entry.get("name") or "")
        else:
            unmatched.append({"t": ticker, "n": str(row.get("n") or "")})

    logger.info("TO+ 코드 매칭 %d/%d (미매칭 %d)", len(codes), len(rows), len(unmatched))

    prev_items: Dict[str, Any] = dict((previous or {}).get("items") or {})
    prev_as_of = (previous or {}).get("as_of")
    prev_fetched = (previous or {}).get("fetched_at_kst")

    # 대표 종목(거래대금 최대)으로 기준일을 확인한다. 같으면 전체 크롤을 건너뛴다.
    probe_order = [str(r["t"]) for r in sorted(rows, key=lambda r: -(r.get("v") or 0))[:3]]
    probe_codes = [codes[t] for t in probe_order if t in codes]
    probe_as_of = _probe_base_date(probe_codes) if probe_codes else None

    reused = False
    if (
        not force
        and prev_items
        and probe_as_of
        and prev_as_of == probe_as_of
        and len([t for t in codes if t in prev_items]) >= int(len(codes) * 0.98)
    ):
        reused = True
        items = {t: prev_items[t] for t in codes if t in prev_items}
        fetched_at = prev_fetched or now_kst
        logger.info("TO+ 구성종목 기준일(%s) 동일 — 전체 크롤 생략, 이전 값 재사용(%d종목)", probe_as_of, len(items))
    else:
        items = {}
        fetched_at = now_kst

    missing = [t for t in codes if t not in items]
    crawl_complete = True
    if missing:
        logger.info("TO+ 구성종목 수집 %d종목 시작", len(missing))
        started = time.time()
        budget = int(os.environ.get("TO_HOLDINGS_MAX_SECONDS", DEFAULT_CRAWL_BUDGET))
        crawled, crawl_complete = _crawl({t: codes[t] for t in missing}, budget_seconds=budget)
        items.update(crawled)
        logger.info(
            "TO+ 구성종목 수집 %d/%d종목 (%.1fs, %s)",
            len(crawled), len(missing), time.time() - started, "완료" if crawl_complete else "부분",
        )
        # 시간 예산/일부 실패로 못 받은 종목은 직전 회차 값(자체 기준일 포함)을 그대로 둔다.
        carried = 0
        for t in missing:
            if t not in items and t in prev_items:
                items[t] = prev_items[t]
                carried += 1
        if carried:
            logger.info("직전 회차 구성종목 %d종목 이월", carried)

    if not items:
        logger.warning("TO+ 구성종목을 하나도 받지 못했습니다 — 이전 블록 유지")
        if prev_items:
            kept = dict(previous or {})
            kept["status"] = "REUSED_CRAWL_FAILED"
            kept["checked_at_kst"] = now_kst
            return kept
        base_block.update({"status": "CRAWL_FAILED", "as_of": None, "items": {}})
        return base_block

    dates: Dict[str, int] = {}
    for entry in items.values():
        d = entry.get("d") or ""
        if d:
            dates[d] = dates.get(d, 0) + 1
    as_of = max(dates.items(), key=lambda kv: (kv[1], kv[0]))[0] if dates else (probe_as_of or None)

    block = dict(base_block)
    if reused and not missing:
        status = "REUSED_UP_TO_DATE"
    elif crawl_complete:
        status = "FRESH"
    else:
        status = "PARTIAL_CRAWL"
    block.update(
        {
            "status": status,
            "as_of": as_of,
            "fetched_at_kst": fetched_at,
            "checked_at_kst": now_kst,
            "matched_count": len(items),
            "universe_count": len(rows),
            "unmatched": unmatched[:40],
            "items": items,
        }
    )
    return block


def load_previous_block(path) -> Optional[Dict[str, Any]]:
    try:
        with open(path, "r", encoding="utf-8") as fh:
            payload = json.load(fh)
        block = payload.get("etf_holdings")
        return block if isinstance(block, dict) else None
    except (OSError, json.JSONDecodeError):
        return None


def merge_into_payload(payload: Dict[str, Any], block: Dict[str, Any]) -> Dict[str, Any]:
    payload["etf_holdings"] = block
    return payload


def run(universe_items: List[Dict[str, Any]], output_path, force: bool = False) -> Dict[str, Any]:
    """파이프라인에서 호출하는 진입점. output_path의 직전 파일에서 이전 블록을 읽어 재사용 판단."""
    previous = load_previous_block(output_path)
    try:
        return build_holdings_block(universe_items, previous=previous, force=force)
    except Exception as exc:  # noqa: BLE001
        logger.warning("TO+ 구성종목 블록 생성 실패: %s", exc)
        if previous and previous.get("items"):
            kept = dict(previous)
            kept["status"] = "REUSED_ERROR"
            kept["checked_at_kst"] = datetime.now(KST).isoformat(timespec="seconds")
            return kept
        return {
            "source": "한국투자신탁운용 투자플러스 TO+ (to-plus.co.kr)",
            "status": "FAILED",
            "as_of": None,
            "items": {},
            "error": exc.__class__.__name__,
        }
