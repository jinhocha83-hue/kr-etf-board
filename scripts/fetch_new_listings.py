"""
New ETF Listing 3-Stage Pipeline Tracker (Rolling 7-Day Window + Clean Product Names).

Tracks:
  1. 표준코드 발급 (ISIN Issuance — KR7...)
  2. DART 일괄신고서 (OpenDART `pblntf_ty=G`, supports 기재정정/정정신고서 deduplication)
  3. KRX 금요일 오후 신규상장 보도자료 (`open.krx.co.kr` OPN05000000)

Extracts clean `product_name` (상품명) for the compact top strip and stores full
detail metadata so clicking any ETF name reveals its complete filing details below.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Dict, List

import requests
from bs4 import BeautifulSoup

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("fetch_new_listings")

KST = timezone(timedelta(hours=9))
TELEGRAM_PUBLIC_URL = "https://t.me/s/NewETFKR"
DART_LIST_URL = "https://opendart.fss.or.kr/api/list.json"
OPEN_KRX_PRESS_URL = "https://open.krx.co.kr/contents/OPN/05/05000000/OPN05000000.jsp"

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8",
}

ISIN_RE = re.compile(r"\b(KR7[0-9A-Z]{9})\b")
BRAND_PRODUCT_RE = re.compile(
    r"((?:KODEX|TIGER|ACE|RISE|SOL|PLUS|KIWOOM|KOSEF|HANARO|TIMEFOLIO|TIME|1Q|WON|KoAct|KINDEX|ARIRANG|KBSTAR|에셋플러스|히어로즈|마이티)\s+[가-힣A-Za-z0-9&\+\-\(\)\.\s]{2,45})"
)
PREFIX_CLEAN_RE = re.compile(
    r"^(\[(?:표준코드\s*발급|DART|기재정정|정정신고|신규상장|예시|보도자료)[^\]]*\]\s*)+"
)


def classify_stage(text: str) -> str:
    if any(k in text for k in ("신규상장", "상장예정", "상장일", "보도자료", "open.krx.co.kr")):
        return "KRX_LISTING"
    if any(k in text for k in ("일괄신고", "증권신고", "투자설명서", "기재정정", "DART", "dart.fss.or.kr")):
        return "DART_FILING"
    if any(k in text for k in ("표준코드", "ISIN", "KR7")):
        return "ISIN_ISSUED"
    return "OTHER"


def extract_issuer(text: str) -> str:
    brands = [
        ("KODEX", "삼성자산운용"), ("TIGER", "미래에셋자산운용"), ("ACE", "한국투자신탁운용"),
        ("RISE", "KB자산운용"), ("SOL", "신한자산운용"), ("PLUS", "한화자산운용"),
        ("KIWOOM", "키움투자자산운용"), ("KOSEF", "키움투자자산운용"),
        ("HANARO", "NH-Amundi자산운용"), ("TIMEFOLIO", "타임폴리오자산운용"),
        ("TIME", "타임폴리오자산운용"), ("1Q", "하나자산운용"), ("WON", "우리자산운용"),
        ("KoAct", "삼성액티브자산운용"), ("에셋플러스", "에셋플러스자산운용"), ("IBK", "IBK자산운용"),
    ]
    upper = text.upper()
    for brand, issuer in brands:
        if brand.upper() in upper:
            return issuer
    return "기타운용사"


def clean_etf_display_name(name: str) -> str:
    """Remove boilerplate trust suffixes like '증권상장지수투자신탁' from ETF names."""
    cleaned = re.sub(r"\s*(?:증권\s*)?상장지수투자신탁", "", name)
    return re.sub(r"\s+", " ", cleaned).strip(" ·-:,")


def extract_product_name(title: str, raw_text: str = "") -> str:
    """Extract concise ETF product name for the compact 3-stage top bar."""
    m = BRAND_PRODUCT_RE.search(f"{title} {raw_text}")
    if m:
        name = clean_etf_display_name(m.group(1))
        return name[:42]
    cleaned = PREFIX_CLEAN_RE.sub("", title).strip()
    cleaned = re.sub(r"^표준코드\s*발급\s*[·:\-]?\s*", "", cleaned).strip()
    cleaned = re.sub(r"KR7[0-9A-Z]{9}", "", cleaned).strip(" ·-:")
    cleaned = clean_etf_display_name(cleaned)
    return (cleaned or clean_etf_display_name(title))[:42]


def is_within_recent_days(date_str: str, ref_date: date, days: int = 7) -> bool:
    if not date_str or len(date_str) < 10:
        return False
    try:
        d = datetime.strptime(date_str[:10], "%Y-%m-%d").date()
        return (ref_date - timedelta(days=days)) <= d <= (ref_date + timedelta(days=1))
    except ValueError:
        return False


def fetch_telegram_newetfkr(limit: int = 80) -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    try:
        resp = requests.get(TELEGRAM_PUBLIC_URL, headers=HEADERS, timeout=20)
        resp.raise_for_status()
    except Exception as exc:
        logger.warning("Failed to fetch @NewETFKR: %s", exc)
        return items

    soup = BeautifulSoup(resp.text, "lxml")
    for wrap in soup.select(".tgme_widget_message_wrap")[-limit:]:
        msg_el = wrap.select_one(".tgme_widget_message")
        text_el = wrap.select_one(".tgme_widget_message_text")
        time_el = wrap.select_one("time")
        if not msg_el or not text_el:
            continue
        post_id = msg_el.get("data-post", "")
        raw_text = text_el.get_text("\n", strip=True)
        lines = [ln.strip() for ln in raw_text.splitlines() if ln.strip()]
        title = lines[0][:120] if lines else raw_text[:120]
        dt_str = time_el.get("datetime", "") if time_el else ""
        date_only = dt_str[:10] if len(dt_str) >= 10 else ""
        links = [a.get("href") for a in text_el.select("a[href]")]
        primary_url = links[0] if links else (f"https://t.me/{post_id}" if post_id else TELEGRAM_PUBLIC_URL)
        isin_m = ISIN_RE.search(raw_text)
        stage = classify_stage(raw_text)
        items.append({
            "id": f"tg:{post_id or abs(hash(title))}",
            "stage": stage,
            "date": date_only,
            "product_name": extract_product_name(title, raw_text),
            "title": title,
            "summary": " ".join(lines[1:4])[:240],
            "isin": isin_m.group(1) if isin_m else "",
            "issuer": extract_issuer(raw_text),
            "is_amended": ("정정" in raw_text),
            "source": "Telegram @NewETFKR",
            "url": primary_url,
        })
    return items


def fetch_dart_etf_filings(days: int = 14) -> List[Dict[str, Any]]:
    api_key = os.getenv("DART_API_KEY", "").strip()
    if not api_key:
        return []
    now_kst = datetime.now(KST)
    bgn_de = (now_kst - timedelta(days=days)).strftime("%Y%m%d")
    end_de = now_kst.strftime("%Y%m%d")
    items: List[Dict[str, Any]] = []
    for page_no in range(1, 6):
        params = {
            "crtfc_key": api_key, "bgn_de": bgn_de, "end_de": end_de,
            "pblntf_ty": "G", "last_reprt_at": "Y", "page_no": page_no, "page_count": 100,
        }
        try:
            resp = requests.get(DART_LIST_URL, params=params, timeout=20)
            resp.raise_for_status()
            data = resp.json()
        except Exception as exc:
            logger.warning("OpenDART error: %s", exc)
            break
        if data.get("status") != "000":
            break
        for row in data.get("list", []):
            report_nm = str(row.get("report_nm", "")).strip()
            corp_name = str(row.get("corp_name", "")).strip()
            combined = f"{corp_name} {report_nm}"
            if not any(k in combined for k in ("일괄신고서", "상장지수", "ETF")):
                continue
            rcp_no = str(row.get("rcept_no", "")).strip()
            rcp_dt = str(row.get("rcept_dt", "")).strip()
            iso_dt = f"{rcp_dt[:4]}-{rcp_dt[4:6]}-{rcp_dt[6:8]}" if len(rcp_dt) == 8 else rcp_dt
            items.append({
                "id": f"dart:{rcp_no}",
                "stage": "DART_FILING",
                "date": iso_dt,
                "product_name": extract_product_name(report_nm, combined),
                "title": f"[{corp_name}] {report_nm}",
                "summary": f"접수번호 {rcp_no} · 제출인 {row.get('flr_nm', corp_name)}",
                "isin": "",
                "issuer": corp_name,
                "is_amended": ("정정" in report_nm),
                "source": "OpenDART 공식공시",
                "url": f"https://dart.fss.or.kr/dsaf001/main.do?rcpNo={rcp_no}",
            })
        if page_no >= int(data.get("total_page", 1)):
            break
    return items


def fetch_krx_press_etf_listings() -> List[Dict[str, Any]]:
    items: List[Dict[str, Any]] = []
    try:
        resp = requests.get(OPEN_KRX_PRESS_URL, headers=HEADERS, timeout=20)
        resp.raise_for_status()
        soup = BeautifulSoup(resp.text, "lxml")
        for a in soup.select("a"):
            txt = a.get_text(" ", strip=True)
            if "ETF" in txt.upper() and "신규상장" in txt:
                href = a.get("href", "")
                vm = re.search(r"(\d{6,10})", href)
                vid = vm.group(1) if vm else str(abs(hash(txt)))
                url = f"{OPEN_KRX_PRESS_URL}#fe3647848b826aa1ddee224c4b5526f4=1&view={vid}" if vm else OPEN_KRX_PRESS_URL
                items.append({
                    "id": f"krx_press:{vid}",
                    "stage": "KRX_LISTING",
                    "date": datetime.now(KST).strftime("%Y-%m-%d"),
                    "product_name": extract_product_name(txt),
                    "title": txt,
                    "summary": "한국거래소 금요일 오후 공식 보도자료 (OPN05000000)",
                    "isin": "",
                    "issuer": extract_issuer(txt),
                    "is_amended": False,
                    "source": "KRX 보도자료 (OPN05000000)",
                    "url": url,
                })
    except Exception as exc:
        logger.warning("Failed to fetch open.krx.co.kr: %s", exc)
    return items


def deduplicate_items(items: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    seen = set()
    out: List[Dict[str, Any]] = []
    for item in sorted(items, key=lambda x: (x.get("date", ""), x.get("is_amended", False), x.get("id", "")), reverse=True):
        key = (item.get("stage"), item.get("isin") or item.get("product_name", "")[:35])
        if key in seen:
            continue
        seen.add(key)
        out.append(item)
    return out


def atomic_write_json(path: Path, payload: Dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)


def _week_monday(d: date) -> date:
    return d - timedelta(days=d.weekday())


def select_latest_krx_listing_batch(
    all_items: List[Dict[str, Any]], ref_date: date, max_lookback_days: int = 21
) -> tuple[List[Dict[str, Any]], str, bool]:
    """
    Stage 3 (KRX Friday new-listing press release) is published once a week, so on
    Mon-Thu this week's batch does not exist yet. Pick the most recent batch within
    `max_lookback_days` and flag it when it belongs to an earlier week.

    Returns (items, latest_date_str, is_previous_week).
    """
    krx_all = [
        x for x in all_items
        if x.get("stage") == "KRX_LISTING"
        and is_within_recent_days(x.get("date", ""), ref_date, days=max_lookback_days)
    ]
    if not krx_all:
        return [], "", False
    latest_dt = max(x.get("date", "") for x in krx_all)
    latest_batch = sorted(
        (x for x in krx_all if x.get("date", "") == latest_dt),
        key=lambda x: str(x.get("product_name", "")),
    )
    try:
        latest_date = datetime.strptime(latest_dt[:10], "%Y-%m-%d").date()
    except ValueError:
        return latest_batch, latest_dt, False
    return latest_batch, latest_dt, _week_monday(latest_date) < _week_monday(ref_date)


def _max_item_date(items: List[Dict[str, Any]]) -> str:
    return max((str(x.get("date", "")) for x in items), default="")


def _month_day(date_str: str) -> str:
    try:
        d = datetime.strptime(date_str[:10], "%Y-%m-%d").date()
        return f"{d.month}/{d.day}"
    except ValueError:
        return date_str[:10]


def _read_previous(output_path: Path) -> Dict[str, Any]:
    try:
        if output_path.exists():
            return json.loads(output_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        logger.warning("Previous %s is unreadable; starting from this run only", output_path)
    return {}


def run_tracker(output_path: Path, recent_days: int = 7) -> Dict[str, Any]:
    now_kst = datetime.now(KST)
    ref_date = now_kst.date()
    combined = deduplicate_items(
        fetch_krx_press_etf_listings()
        + fetch_dart_etf_filings(days=max(recent_days, 14))
        + fetch_telegram_newetfkr(limit=80)
    )
    previous = _read_previous(output_path)
    if not combined and previous:
        return previous

    recent = [x for x in combined if is_within_recent_days(x.get("date", ""), ref_date, days=recent_days)]
    krx_batch, krx_latest_dt, krx_is_prev = select_latest_krx_listing_batch(
        combined, ref_date, max_lookback_days=21
    )
    krx_carryover_source = "fetched"
    if not krx_batch:
        # Nothing found this run: keep the last published Friday batch instead of blanking Stage 3.
        prev_krx = list(((previous.get("stages") or {}).get("KRX_LISTING") or []))
        if prev_krx:
            krx_batch = prev_krx
            krx_latest_dt = _max_item_date(prev_krx)
            krx_is_prev = True
            krx_carryover_source = f"previous_file:{previous.get('generated_at_kst', '-')}"

    stages = {
        "ISIN_ISSUED": [x for x in recent if x["stage"] == "ISIN_ISSUED"],
        "DART_FILING": [x for x in recent if x["stage"] == "DART_FILING"],
        "KRX_LISTING": krx_batch,
    }
    all_displayed = stages["ISIN_ISSUED"] + stages["DART_FILING"] + stages["KRX_LISTING"]

    if not krx_batch:
        krx_label = f"최근 {max(7, recent_days)}일 내 발표 없음"
    elif krx_is_prev:
        krx_label = f"지난 금요일({_month_day(krx_latest_dt)}) 발표 유지"
    else:
        krx_label = "금주 금요일 발표"
    now_hm = now_kst.strftime("%Y-%m-%d %H:%M KST")

    payload = {
        "schema_version": "2.1.0",
        "is_sample": False,
        "window_days": recent_days,
        "generated_at_kst": now_kst.isoformat(timespec="seconds"),
        "section_timestamps": {
            "ISIN_ISSUED": {
                "as_of": _max_item_date(stages["ISIN_ISSUED"]) or ref_date.isoformat(),
                "checked_at_kst": now_hm,
                "label": f"최근 {recent_days}일 기준",
            },
            "DART_FILING": {
                "as_of": _max_item_date(stages["DART_FILING"]) or ref_date.isoformat(),
                "checked_at_kst": now_hm,
                "label": f"최근 {recent_days}일 · 정정최신본",
            },
            "KRX_LISTING": {
                "as_of": krx_latest_dt or ref_date.isoformat(),
                "checked_at_kst": now_hm,
                "is_prev_week_carryover": krx_is_prev,
                "carryover_source": krx_carryover_source,
                "label": krx_label,
            },
        },
        "counts": {
            "ISIN_ISSUED": len(stages["ISIN_ISSUED"]),
            "DART_FILING": len(stages["DART_FILING"]),
            "KRX_LISTING": len(stages["KRX_LISTING"]),
            "total": len(all_displayed),
        },
        "stages": stages,
        "items": all_displayed,
    }
    atomic_write_json(output_path, payload)
    return payload


def main() -> None:
    parser = argparse.ArgumentParser(description="Track new Korean ETF listings (rolling 7 days).")
    parser.add_argument("--output", default="docs/data/new_listings.json")
    parser.add_argument("--days", type=int, default=7)
    args = parser.parse_args()
    run_tracker(Path(args.output), recent_days=args.days)


if __name__ == "__main__":
    main()
