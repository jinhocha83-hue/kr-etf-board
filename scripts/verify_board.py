#!/usr/bin/env python3
"""KR ETF 보드 UI 검증 하네스 — 한 명령으로 화면을 띄워 데스크톱·모바일을 훑는다.

사용
    python3 scripts/verify_board.py
    python3 scripts/verify_board.py --port 8123 --out /tmp/verify --timeout 45 --json-only

하는 일
 1. docs/ 를 http.server 로 띄운다(fetch 로 JSON 을 읽으므로 file:// 로는 화면이 비어 버린다).
 2. Playwright Chromium 으로 데스크톱 1440x900 과 모바일 390x844 을 연다.
 3. 뷰 탭(한눈에 보기/개인 수급/기간별 수익률), 기간 탭, 전종목 검색, 엑셀 내려받기를 눌러 본다.
 4. 콘솔 오류·페이지 오류·HTTP 4xx/5xx·가로 스크롤·하단 독 8칸·표 행 수를 검사한다.
 5. 스크린샷 PNG 와 report.json 을 --out 디렉터리에 남긴다(기본: downloads/verify-kr-etf-board).

종료 코드
 0 = 모든 검사 통과, 1 = 실패한 검사 있음(콘솔 오류·가로 스크롤 등), 2 = 실행 환경 문제.

환경
 이 워크스페이스는 Chromium 이 요구하는 시스템 라이브러리(libnspr4 등)를 기본 경로에서 찾지 못한다.
 그래서 `.local/chromelibs` 와 `.cache/ms-playwright` 가 있으면 스크립트가 스스로 LD_LIBRARY_PATH 와
 PLAYWRIGHT_BROWSERS_PATH 를 채운다. CI 에서는 `pip install -r requirements-verify.txt` 와
 `python3 -m playwright install --with-deps chromium` 만 미리 해 두면 같은 명령이 그대로 돈다.
"""
import argparse
import contextlib
import json
import os
import re
import sys
import threading
import zipfile
from datetime import datetime, timedelta, timezone
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

BOARD = "kr-etf-board"
REPO_ROOT = Path(__file__).resolve().parents[1]
DOCS_DIR = REPO_ROOT / "docs"
PAGE = "index.html"
DOCK_SIZE = 8
KST = timezone(timedelta(hours=9))

WORKSPACE = REPO_ROOT.parent
CHROMELIB_DIRS = (
    WORKSPACE / ".local" / "chromelibs" / "usr" / "lib" / "x86_64-linux-gnu",
    WORKSPACE / ".local" / "chromelibs" / "usr" / "lib",
)
BROWSER_DIRS = (WORKSPACE / ".cache" / "ms-playwright",)

# 화면 상태를 한 번에 읽는 조회식 — 표·독·스크롤·상태 문구를 모두 담는다.
METRICS_JS = """() => {
  const q = s => document.querySelector(s);
  const qa = s => [...document.querySelectorAll(s)];
  const pick = (sel, key) => { const e = q(sel); return e ? (e.dataset[key] || '') : ''; };
  const de = document.documentElement;
  const over = qa('body *').filter(e => {
    const r = e.getBoundingClientRect();
    return r.width > 0 && r.right > de.clientWidth + 1;
  }).slice(0, 6).map(e => e.tagName.toLowerCase() + (e.id ? '#' + e.id : '') + '@' + Math.round(e.getBoundingClientRect().right));
  const dock = q('#pickle-bottom-dock');
  const foot = qa('footer, .foot').pop();
  return {
    title: document.title,
    asOf: (q('#asOfDate') || {}).innerText || '',
    updatedAt: (q('#updatedAt') || {}).innerText || '',
    totalEtf: (q('#totalEtfCount') || {}).innerText || '',
    clientWidth: de.clientWidth,
    scrollWidth: de.scrollWidth,
    bodyScrollWidth: document.body.scrollWidth,
    hScroll: de.scrollWidth > de.clientWidth,
    overflowers: over,
    dockItems: qa('#pickle-bottom-dock .pdk-i').length,
    dockActive: (q('#pickle-bottom-dock .pdk-i.active .pdk-lb') || {}).innerText || '',
    dockHrefs: qa('#pickle-bottom-dock .pdk-i').map(a => a.getAttribute('href')),
    dockPosition: dock ? getComputedStyle(dock).position : '',
    dockHeight: dock ? Math.round(dock.getBoundingClientRect().height) : 0,
    dockInnerScroll: (() => { const i = q('#pickle-bottom-dock .pdk-in'); return i ? { sw: i.scrollWidth, cw: i.clientWidth } : null; })(),
    bodyPadBottom: getComputedStyle(document.body).paddingBottom,
    footerBottom: foot ? Math.round(foot.getBoundingClientRect().bottom) : 0,
    dockTop: dock ? Math.round(dock.getBoundingClientRect().top) : 0,
    viewActive: pick('.view-pill.bg-slate-900', 'view'),
    viewPills: qa('.view-pill').map(b => b.dataset.view),
    periodActive: pick('.period-pill.bg-slate-900', 'period'),
    retailPeriodActive: pick('.retail-period-pill.bg-slate-900', 'retailPeriod'),
    retailVisible: !!q('#section-retail') && q('#section-retail').offsetParent !== null,
    returnsVisible: !!q('#section-returns') && q('#section-returns').offsetParent !== null,
    retailBuyRows: qa('#retailBuyBody tr').length,
    retailSellRows: qa('#retailSellBody tr').length,
    returnsTopRows: qa('#returnsTopBody tr').length,
    returnsBottomRows: qa('#returnsBottomBody tr').length,
    returnsTitle: (q('#topReturnTitle') || {}).innerText || '',
    returnsWindow: (q('#periodDateWindow') || {}).innerText || '',
    retailSub: (q('#marketRetailSub') || {}).innerText || '',
    retailTotal: (q('#marketRetailTotal') || {}).innerText || '',
    searchInfo: (q('#searchMatchInfo') || {}).innerText || '',
    searchInfoVisible: !!q('#searchMatchInfo') && q('#searchMatchInfo').offsetParent !== null,
    firstRetailRow: (q('#retailBuyBody tr') || {}).innerText || '',
    excelLabel: (q('#exportXlsxBtn') || {}).innerText || '',
    toast: (q('#toast') || {}).innerText || '',
  };
}"""

OVERLAP_JS = """() => {
  const dock = document.querySelector('#pickle-bottom-dock');
  if (!dock) return null;
  const d = dock.getBoundingClientRect();
  const last = [...document.querySelectorAll('footer, .foot')].pop();
  const bottom = last ? last.getBoundingClientRect().bottom : 0;
  return { dockTop: Math.round(d.top), lastBottom: Math.round(bottom), overlap: bottom > d.top + 1 };
}"""


def bootstrap_runtime():
    """Chromium 이 이 워크스페이스에서 바로 뜨도록 환경 변수를 채운다(자식 프로세스에만 영향)."""
    notes = []
    libs = [str(p) for p in CHROMELIB_DIRS if p.is_dir()]
    if libs:
        current = [p for p in os.environ.get("LD_LIBRARY_PATH", "").split(":") if p]
        missing = [p for p in libs if p not in current]
        if missing:
            os.environ["LD_LIBRARY_PATH"] = ":".join(missing + current)
            notes.append("LD_LIBRARY_PATH += " + ":".join(missing))
    if not os.environ.get("PLAYWRIGHT_BROWSERS_PATH"):
        for path in BROWSER_DIRS:
            if path.is_dir():
                os.environ["PLAYWRIGHT_BROWSERS_PATH"] = str(path)
                notes.append(f"PLAYWRIGHT_BROWSERS_PATH={path}")
                break
    user_site = WORKSPACE / ".local" / "lib" / "python3.12" / "site-packages"
    if user_site.is_dir() and str(user_site) not in sys.path:
        sys.path.append(str(user_site))
        notes.append(f"sys.path += {user_site}")
    return notes


class BoardHandler(SimpleHTTPRequestHandler):
    """정적 파일 서버 — 캐시를 끄고 접속 로그를 남기지 않는다(항상 최신 JSON 을 읽게)."""

    def end_headers(self):
        self.send_header("Cache-Control", "no-store, max-age=0")
        super().end_headers()

    def log_message(self, fmt, *args):
        pass


class Checklist:
    """검사 항목을 모아 두고 통과/실패를 한 번에 보고한다."""

    def __init__(self):
        self.items = []

    def add(self, name, ok, detail=None):
        entry = {"name": name, "ok": bool(ok)}
        if detail is not None and detail != "" and detail != [] and detail != {}:
            entry["detail"] = detail
        self.items.append(entry)
        return bool(ok)

    @property
    def failures(self):
        return [item for item in self.items if not item["ok"]]

    def summary(self):
        total = len(self.items)
        failed = len(self.failures)
        return {"total": total, "passed": total - failed, "failed": failed, "ok": failed == 0}


def start_server(root, port):
    """로컬 정적 서버를 띄운다. 요청한 포트가 막혀 있으면 빈 포트로 넘어간다."""
    handler = partial(BoardHandler, directory=str(root))
    try:
        server = ThreadingHTTPServer(("127.0.0.1", port), handler)
        fallback = False
    except OSError:
        if port == 0:
            raise
        server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
        fallback = True
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server, server.server_address[1], fallback


def attach_signals(page, base_url):
    """콘솔 오류·페이지 오류·HTTP 4xx/5xx 를 모은다."""
    signals = {"console": [], "pageerror": [], "http": []}

    def on_console(msg):
        if msg.type == "error":
            signals["console"].append(msg.text[:300])

    def on_pageerror(err):
        signals["pageerror"].append(str(err)[:300])

    def on_response(resp):
        if resp.status >= 400 and resp.url.startswith(base_url):
            signals["http"].append(f"{resp.status} {resp.url[len(base_url):]}")

    page.on("console", on_console)
    page.on("pageerror", on_pageerror)
    page.on("response", on_response)
    return signals


def snap(page, out_dir, name, shots):
    """화면에 보이는 그대로(뷰포트)를 찍는다 — 전체 페이지 캡처는 고정 독이 문서 중간에 겹쳐 찍혀 오해를 만든다."""
    path = out_dir / name
    page.screenshot(path=str(path))
    shots.append(str(path))
    return path


def scroll_to(page, selector):
    page.evaluate("sel => { const el = document.querySelector(sel); if (el) el.scrollIntoView({block: 'start'}); }", selector)
    page.wait_for_timeout(350)


def check_signals(checks, tag, signals):
    checks.add(f"{tag} · 콘솔 오류 0건", not signals["console"], signals["console"])
    checks.add(f"{tag} · 페이지 오류 0건", not signals["pageerror"], signals["pageerror"])
    checks.add(f"{tag} · HTTP 4xx/5xx 0건", not signals["http"], signals["http"])


def check_layout(checks, tag, metrics, mobile):
    checks.add(
        f"{tag} · 가로 스크롤 없음(hScroll)",
        metrics["hScroll"] is False,
        {"scrollWidth": metrics["scrollWidth"], "clientWidth": metrics["clientWidth"],
         "overflowers": metrics["overflowers"]} if metrics["hScroll"] else None,
    )
    checks.add(f"{tag} · 하단 독 {DOCK_SIZE}칸", metrics["dockItems"] == DOCK_SIZE, metrics["dockItems"])
    checks.add(f"{tag} · 독 고정(fixed)", metrics["dockPosition"] == "fixed", metrics["dockPosition"])
    checks.add(f"{tag} · 독 현재 탭 표시", bool(metrics["dockActive"]), metrics["dockActive"])
    checks.add(
        f"{tag} · 본문 하단 여백 ≥ 독 높이",
        _px(metrics["bodyPadBottom"]) >= metrics["dockHeight"],
        {"bodyPadBottom": metrics["bodyPadBottom"], "dockHeight": metrics["dockHeight"]},
    )
    if mobile:
        inner = metrics["dockInnerScroll"] or {}
        checks.add(f"{tag} · 독 {DOCK_SIZE}칸이 한 줄 스크롤 컨테이너", inner.get("sw", 0) >= inner.get("cw", 0), inner)


def _px(value):
    try:
        return float(str(value).replace("px", "").strip() or 0)
    except ValueError:
        return 0.0


def check_data(checks, tag, metrics):
    checks.add(f"{tag} · 수급 표 행 > 0", metrics["retailBuyRows"] > 0 and metrics["retailSellRows"] > 0,
               {"buy": metrics["retailBuyRows"], "sell": metrics["retailSellRows"]})
    checks.add(f"{tag} · 수익률 표 행 > 0", metrics["returnsTopRows"] > 0 and metrics["returnsBottomRows"] > 0,
               {"top": metrics["returnsTopRows"], "bottom": metrics["returnsBottomRows"]})
    checks.add(f"{tag} · 기준일 표시", bool(metrics["asOf"]), metrics["asOf"])


def check_static_files(checks):
    checks.add("docs/index.html 존재", (DOCS_DIR / PAGE).is_file(), str(DOCS_DIR / PAGE))
    data = DOCS_DIR / "data" / "daily_board.json"
    if data.is_file():
        try:
            payload = json.loads(data.read_text(encoding="utf-8"))
            checks.add("daily_board.json 파싱", isinstance(payload, dict), "ok")
        except (OSError, json.JSONDecodeError) as exc:
            checks.add("daily_board.json 파싱", False, str(exc))


def verify_viewport(browser, base_url, out_dir, tag, width, height, mobile, timeout_ms, report, checks, shots, holder):
    context = browser.new_context(
        viewport={"width": width, "height": height},
        device_scale_factor=2 if mobile else 1,
        is_mobile=mobile,
        has_touch=mobile,
        accept_downloads=True,
        permissions=["clipboard-read", "clipboard-write"],
    )
    page = context.new_page()
    holder.update(page=page, context=context)  # 상호작용이 멈췄을 때 그 화면을 찍어 두려고 넘겨 둔다
    page.set_default_timeout(timeout_ms)
    signals = attach_signals(page, base_url)
    size = f"{width}x{height}"
    result = {"viewport": size}

    page.goto(f"{base_url}/{PAGE}", wait_until="networkidle")
    page.wait_for_selector("#retailBuyBody tr", timeout=timeout_ms)
    page.wait_for_timeout(600)
    main = page.evaluate(METRICS_JS)
    result["main"] = main
    check_signals(checks, tag, signals)
    check_layout(checks, tag, main, mobile)
    check_data(checks, tag, main)
    checks.add(f"{tag} · 뷰 탭 3종", main["viewPills"] == ["all", "retail", "returns"], main["viewPills"])
    snap(page, out_dir, f"{BOARD}_{tag}_{size}_top.png", shots)
    scroll_to(page, "#section-retail")
    snap(page, out_dir, f"{BOARD}_{tag}_{size}_tables.png", shots)
    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
    page.wait_for_timeout(400)
    overlap = page.evaluate(OVERLAP_JS)
    snap(page, out_dir, f"{BOARD}_{tag}_{size}_bottom.png", shots)
    if overlap:
        checks.add(f"{tag} · 하단 콘텐츠가 독에 가리지 않음", not overlap["overlap"], overlap)
        result["dock_overlap"] = overlap
    page.evaluate("window.scrollTo(0, 0)")
    page.wait_for_timeout(250)

    # ── 기간별 수익률 탭 + 기간 전환
    page.click('.view-pill[data-view="returns"]')
    page.wait_for_timeout(400)
    result["returns_view"] = page.evaluate(METRICS_JS)
    checks.add(f"{tag} · '기간별 수익률 TOP 20' 탭 전환",
               result["returns_view"]["returnsVisible"] and not result["returns_view"]["retailVisible"],
               {"returnsVisible": result["returns_view"]["returnsVisible"],
                "retailVisible": result["returns_view"]["retailVisible"]})
    page.click('.period-pill[data-period="1M"]')
    page.wait_for_timeout(500)
    period = page.evaluate(METRICS_JS)
    result["period_1m"] = period
    checks.add(f"{tag} · 기간 탭 1개월 전환", period["periodActive"] == "1M" and period["returnsTitle"] == "1개월",
               {"active": period["periodActive"], "title": period["returnsTitle"]})
    checks.add(f"{tag} · 1개월 표에 행 채워짐", period["returnsTopRows"] > 0,
               {"top": period["returnsTopRows"], "window": period["returnsWindow"]})
    checks.add(f"{tag} · 1개월 조회창 표시", "~" in period["returnsWindow"], period["returnsWindow"])
    checks.add(f"{tag} · 기간 전환 후 가로 스크롤 없음", period["hScroll"] is False,
               period["overflowers"] if period["hScroll"] else None)
    snap(page, out_dir, f"{BOARD}_{tag}_{size}_returns-1m.png", shots)

    # ── 개인 수급 탭 + 누적 기간
    page.click('.view-pill[data-view="retail"]')
    page.wait_for_timeout(300)
    page.click('.retail-period-pill[data-retail-period="1M"]')
    page.wait_for_timeout(500)
    retail = page.evaluate(METRICS_JS)
    result["retail_1m"] = retail
    checks.add(f"{tag} · 개인수급 한달 누적 전환",
               retail["retailPeriodActive"] == "1M" and "한달" in retail["retailSub"],
               {"active": retail["retailPeriodActive"], "sub": retail["retailSub"]})
    checks.add(f"{tag} · 한달 누적 합계 표시", "억" in retail["retailTotal"], retail["retailTotal"])
    checks.add(f"{tag} · 한달 수급 표 행 > 0", retail["retailBuyRows"] > 0, retail["retailBuyRows"])
    checks.add(f"{tag} · 한달 전환 후 가로 스크롤 없음", retail["hScroll"] is False,
               retail["overflowers"] if retail["hScroll"] else None)
    if not mobile:
        snap(page, out_dir, f"{BOARD}_{tag}_{size}_retail-1m.png", shots)

    # ── 전종목 검색
    page.fill("#globalSearch", "KODEX")
    page.wait_for_timeout(500)
    search = page.evaluate(METRICS_JS)
    result["search_kodex"] = search
    checks.add(f"{tag} · 전종목 검색 필터", search["searchInfoVisible"] and "KODEX" in search["firstRetailRow"],
               {"info": search["searchInfo"], "first": search["firstRetailRow"][:80]})
    if not mobile:
        snap(page, out_dir, f"{BOARD}_{tag}_{size}_search-kodex.png", shots)
    page.fill("#globalSearch", "")
    page.wait_for_timeout(300)

    # ── 당일 보기로 복귀
    page.click('.retail-period-pill[data-retail-period="1D"]')
    page.wait_for_timeout(300)
    reset = page.evaluate(METRICS_JS)
    checks.add(f"{tag} · 당일 보기로 복귀", reset["retailBuyRows"] > 0 and reset["hScroll"] is False,
               {"rows": reset["retailBuyRows"]})

    # ── 엑셀 내려받기(데스크톱에서만 실제 파일까지 확인)
    if not mobile:
        result["excel_export"] = verify_export(page, out_dir, timeout_ms, checks)

    check_signals(checks, tag, signals)
    result["signals"] = signals
    report[tag] = result
    context.close()


def verify_export(page, out_dir, timeout_ms, checks):
    """엑셀 내려받기 버튼이 실제 파일을 만드는지 확인한다(2시트 = 개인수급·수익률)."""
    from playwright.sync_api import Error as PlaywrightError

    result = {"ok": False}
    try:
        with page.expect_download(timeout=timeout_ms * 1000) as info:
            page.click("#exportXlsxBtn")
        download = info.value
        target = out_dir / f"{BOARD}_export.xlsx"
        download.save_as(str(target))
        result.update({"ok": True, "filename": download.suggested_filename, "bytes": target.stat().st_size,
                       "path": str(target), "sheets": read_xlsx_sheets(target)})
    except PlaywrightError as exc:
        result["error"] = f"{type(exc).__name__}: {exc}"[:300]
    checks.add("desktop · 엑셀 내려받기 버튼 동작",
               result["ok"] and result.get("bytes", 0) > 5000,
               {k: result.get(k) for k in ("filename", "bytes", "error")})
    checks.add("desktop · 엑셀 2시트(개인수급·수익률)", result.get("sheets") == ["개인수급", "수익률"], result.get("sheets"))
    result["toast"] = page.evaluate("() => (document.querySelector('#toast') || {}).innerText || ''")
    return result


def read_xlsx_sheets(path):
    """xlsx(zip) 안의 시트 이름을 직접 읽는다 — openpyxl 같은 추가 의존성 없이 확인."""
    try:
        with zipfile.ZipFile(path) as archive:
            xml = archive.read("xl/workbook.xml").decode("utf-8")
    except (OSError, KeyError, zipfile.BadZipFile):
        return []
    return re.findall(r'<sheet[^>]*name="([^"]+)"', xml)


def main(argv=None):
    parser = argparse.ArgumentParser(description="KR ETF 보드 UI 검증 하네스(데스크톱·모바일)")
    parser.add_argument("--port", type=int, default=0, help="로컬 서버 포트(기본 0 = 빈 포트 자동)")
    parser.add_argument("--out", default=str(WORKSPACE / "downloads" / f"verify-{BOARD}"),
                        help="스크린샷·report.json 을 남길 디렉터리")
    parser.add_argument("--timeout", type=float, default=30.0, help="페이지·선택자 대기 한도(초)")
    parser.add_argument("--json-only", action="store_true", help="사람용 요약을 stderr 에 찍지 않는다")
    args = parser.parse_args(argv)

    notes = bootstrap_runtime()
    try:
        from playwright.sync_api import Error as PlaywrightError
        from playwright.sync_api import sync_playwright
    except ImportError:
        print(json.dumps({"board": BOARD, "ok": False,
                          "error": "playwright 미설치 — pip install -r requirements-verify.txt 후 "
                                   "python3 -m playwright install --with-deps chromium"}, ensure_ascii=False))
        return 2

    if not (DOCS_DIR / PAGE).is_file():
        print(json.dumps({"board": BOARD, "ok": False, "error": f"문서 없음: {DOCS_DIR / PAGE}"}, ensure_ascii=False))
        return 2

    out_dir = Path(args.out).expanduser().resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    checks = Checklist()
    shots = []
    started = datetime.now(timezone.utc)
    report = {"board": BOARD, "started_at": datetime.now(KST).isoformat(timespec="seconds"),
              "runtime_notes": notes, "out_dir": str(out_dir)}

    server, port, fallback = start_server(DOCS_DIR, args.port)
    base_url = f"http://127.0.0.1:{port}"
    report["base_url"] = f"{base_url}/{PAGE}"
    if fallback:
        report["port_fallback"] = f"{args.port} 사용 중 → {port}"

    check_static_files(checks)
    env_failure = False
    try:
        with sync_playwright() as playwright:
            browser = playwright.chromium.launch()
            report["browser"] = {"name": "chromium", "version": browser.version}
            for tag, width, height, mobile in (("desktop", 1440, 900, False), ("mobile", 390, 844, True)):
                holder = {}
                try:
                    verify_viewport(browser, base_url, out_dir, tag, width, height, mobile,
                                    int(args.timeout * 1000), report, checks, shots, holder)
                except PlaywrightError as exc:
                    # 한 뷰포트가 멈춰도 다음 뷰포트 검사는 계속한다. 멈춘 화면을 사진으로 남긴다.
                    checks.add(f"{tag} · 상호작용 검사 완료", False, f"{type(exc).__name__}: {exc}"[:400])
                    page = holder.get("page")
                    if page is not None:
                        with contextlib.suppress(PlaywrightError):
                            snap(page, out_dir, f"{BOARD}_{tag}_failure.png", shots)
            browser.close()
    except PlaywrightError as exc:
        env_failure = True
        report["error"] = f"브라우저 실행 실패: {type(exc).__name__}: {exc}"[:400]
        checks.add("브라우저 기동", False, report["error"])
    finally:
        server.shutdown()
        server.server_close()

    report["elapsed_s"] = round((datetime.now(timezone.utc) - started).total_seconds(), 1)
    report["checks"] = checks.items
    report["summary"] = checks.summary()
    report["screenshots"] = shots
    report["finished_at"] = datetime.now(KST).isoformat(timespec="seconds")
    report["command"] = ("python3 scripts/verify_board.py " + " ".join(argv if argv is not None else sys.argv[1:])).rstrip()
    if not report["summary"]["ok"] and "error" not in report:
        report["error"] = "실패한 검사: " + ", ".join(item["name"] for item in checks.failures[:6])

    report_path = out_dir / "report.json"
    report_path.write_text(json.dumps(report, ensure_ascii=False, indent=1), encoding="utf-8")
    summary_keys = ("board", "base_url", "summary", "elapsed_s", "error")
    print(json.dumps({k: report[k] for k in summary_keys if k in report}, ensure_ascii=False, indent=1))
    if not args.json_only:
        print_summary(report, checks, report_path)
    if env_failure:
        return 2
    return 0 if report["summary"]["ok"] else 1


def print_summary(report, checks, report_path):
    summary = report["summary"]
    lines = [f"[{BOARD}] UI 검증 — {summary['passed']}/{summary['total']} 통과 · {report['elapsed_s']}초",
             f"  서버 {report['base_url']}"]
    for item in checks.failures:
        lines.append(f"  ✗ {item['name']}: {json.dumps(item.get('detail'), ensure_ascii=False)[:300]}")
    lines.append(f"  스크린샷 {len(report['screenshots'])}장 → {report['out_dir']}")
    lines.append(f"  리포트 {report_path}")
    print("\n".join(lines), file=sys.stderr)


if __name__ == "__main__":
    sys.exit(main())
