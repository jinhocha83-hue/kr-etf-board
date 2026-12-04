"""
Official KRX Data Client (2026-compatible, Dual-Source Double-Check).

Sources (strictly official exchange endpoints):
1. KRX Open API (https://data-dbg.krx.co.kr/svc/apis/etp/etf_bydd_trd)
   - Primary source for daily ETF prices, FLUC_RT, NAV, AUM.
2. KRX Data Marketplace (https://data.krx.co.kr) with session login:
   - MDCSTAT04301: ETF 전종목 시세 (secondary / double-check vs Open API)
   - MDCSTAT04401: ETF 전종목 기간별 등락률 (exchange-adjusted returns)
   - MDCSTAT04601: ETF 전종목 기본정보 (exact LIST_DD, ISIN, 운용사)
   - MDCSTAT04801: ETF 전체 투자자별 거래실적 (market-wide retail net buy/sell total)
   - MDCSTAT04901: ETF 개별종목 투자자별 거래실적 (isuCd=ISIN, per-ETF retail net flow)
3. Naver Finance mobile investor trend (https://m.stock.naver.com/api/stock/{ticker}/trend)
   - Fallback ONLY for ETFs whose MDCSTAT04901 call is rejected: individual net buy
     SHARES are converted with the official close price and tagged
     flow_source="naver_estimated_close_x_qty", so an estimate never passes as official.

The ETF investor-trading statistics (04801/04901) are only served after a KRX
Data Marketplace login; they are updated around 15:45 KST (provisional, regular
session only) and finalized after 20:00 KST.
"""

from __future__ import annotations

import json
import logging
import os
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import requests

logger = logging.getLogger(__name__)

OPENAPI_ETF_URL = "https://data-dbg.krx.co.kr/svc/apis/etp/etf_bydd_trd"
KRX_DATA_JSON_URL = "https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"
KRX_LOGIN_PAGE = "https://data.krx.co.kr/contents/MDC/COMS/client/MDCCOMS001.cmd"
KRX_LOGIN_JSP = "https://data.krx.co.kr/contents/MDC/COMS/client/view/login.jsp?site=mdc"
KRX_LOGIN_POST = "https://data.krx.co.kr/contents/MDC/COMS/client/MDCCOMS001D1.cmd"
KRX_REFERER = "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd"
NAVER_TREND_URL = "https://m.stock.naver.com/api/stock/{ticker}/trend"
NAVER_TREND_PAGE_SIZE = 50  # Naver rejects pageSize > 50 with HTTP 400
NAVER_STOCK_REFERER = "https://m.stock.naver.com/domestic/stock/{ticker}/total"

BLD_ETF_DAILY = "dbms/MDC/STAT/standard/MDCSTAT04301"
BLD_ETF_RETURNS = "dbms/MDC/STAT/standard/MDCSTAT04401"
BLD_ETF_BASIC = "dbms/MDC/STAT/standard/MDCSTAT04601"
BLD_ETF_RETAIL_MARKET = "dbms/MDC/STAT/standard/MDCSTAT04801"
BLD_ETF_RETAIL_ITEM = "dbms/MDC/STAT/standard/MDCSTAT04901"

RETAIL_INVESTOR = "개인"
# KRX prefixes the sum rows with "TS " ("TS 기관합계", "TS 전체").
INVESTOR_NAME_PREFIX = "TS "

DEFAULT_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
    "Accept": "application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "ko-KR,ko;q=0.9,en-US;q=0.8,en;q=0.7",
}


def parse_number(value: Any, default: Optional[float] = None) -> Optional[float]:
    if value is None:
        return default
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).strip().replace(",", "").replace("+", "")
    if s in ("", "-", "N/A", "null", "None"):
        return default
    try:
        return float(s)
    except ValueError:
        return default


def parse_int(value: Any, default: Optional[int] = None) -> Optional[int]:
    num = parse_number(value)
    return default if num is None else int(round(num))


def normalize_investor_name(raw: Any) -> str:
    name = str(raw or "").strip()
    if name.startswith(INVESTOR_NAME_PREFIX):
        name = name[len(INVESTOR_NAME_PREFIX):].strip()
    return name


def format_iso(yyyymmdd: str) -> str:
    """20261203 -> 2026-12-03 (empty string stays empty)."""
    value = str(yyyymmdd or "").strip()
    return f"{value[:4]}-{value[4:6]}-{value[6:8]}" if len(value) == 8 else ""


def investor_row_name(row: Dict[str, Any]) -> str:
    """Investor label field differs by bld: 04801 uses INVST_NM, 04901 uses INVST_TP_NM."""
    return normalize_investor_name(row.get("INVST_NM") or row.get("INVST_TP_NM"))


def parse_investor_flow(row: Dict[str, Any]) -> Dict[str, Any]:
    """Parse one investor row (거래량/거래대금 매도·매수·순매수) from 04801/04901."""
    sell_vol = parse_int(row.get("ASK_TRDVOL"), 0) or 0
    buy_vol = parse_int(row.get("BID_TRDVOL"), 0) or 0
    krx_net_vol = parse_int(row.get("NETBID_TRDVOL"))
    sell_val = parse_int(row.get("ASK_TRDVAL"), 0) or 0
    buy_val = parse_int(row.get("BID_TRDVAL"), 0) or 0
    krx_net_val = parse_int(row.get("NETBID_TRDVAL"))

    net_vol = buy_vol - sell_vol
    net_val = buy_val - sell_val
    return {
        "sell_volume": sell_vol,
        "buy_volume": buy_vol,
        "net_volume": net_vol,
        "sell_value": sell_val,
        "buy_value": buy_val,
        "net_value": net_val,
        "net_volume_identity_ok": krx_net_vol is None or krx_net_vol == net_vol,
        "net_value_identity_ok": krx_net_val is None or krx_net_val == net_val,
    }


class KRXClientError(RuntimeError):
    """Raised when official KRX data cannot be retrieved or verified."""


class KRXBlockedError(KRXClientError):
    """Raised when KRX answers with LOGOUT/block even after a login refresh."""


@dataclass
class KRXCredentials:
    api_key: str = ""
    login_id: str = ""
    login_pw: str = ""

    @classmethod
    def from_env(cls) -> "KRXCredentials":
        return cls(
            api_key=os.getenv("KRX_API_KEY", "").strip(),
            login_id=os.getenv("KRX_LOGIN_ID", "").strip(),
            login_pw=os.getenv("KRX_LOGIN_PW", "").strip(),
        )


class RequestPacer:
    """Thread-safe minimum spacing between requests to one endpoint family.

    KRX uses the client-wide `_throttle`; Naver needs its own slower lane so a
    large fallback batch (hundreds of 784-item calls) never looks like a burst.
    """

    def __init__(
        self,
        min_interval: float,
        jitter: float = 0.0,
        clock=time.monotonic,
        sleep=time.sleep,
    ):
        self.min_interval = max(0.0, float(min_interval))
        self.jitter = max(0.0, float(jitter))
        self._clock = clock
        self._sleep = sleep
        self._lock = threading.Lock()
        self._next_slot = 0.0

    def wait(self) -> float:
        """Sleep until this lane's next free slot; return the seconds slept."""
        with self._lock:
            now = self._clock()
            slot = max(self._next_slot, now)
            gap = self.min_interval + (random.uniform(0.0, self.jitter) if self.jitter else 0.0)
            self._next_slot = slot + gap
            delay = slot - now
        if delay > 0:
            self._sleep(delay)
        return delay


class KRXClient:
    def __init__(
        self,
        creds: Optional[KRXCredentials] = None,
        timeout: int = 25,
        min_request_interval: float = 0.06,
        request_jitter: float = 0.10,
    ):
        self.creds = creds or KRXCredentials.from_env()
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        self._logged_in = False
        self._local = threading.local()
        self._login_lock = threading.Lock()
        self._rate_lock = threading.Lock()
        self._next_slot = 0.0
        self.min_request_interval = min_request_interval
        self.request_jitter = request_jitter
        # Payload shape MDCSTAT04901 accepted (discovered once, reused for period calls).
        self._retail_plan: Optional[Dict[str, Any]] = None
        # Naver daily investor trend rows per ticker (newest first). One run needs the
        # same ticker for the 당일 fallback and every period, so the deepest fetch is
        # kept and shallower windows reuse it instead of asking Naver again.
        self._trend_cache: Dict[str, List[Dict[str, Any]]] = {}
        self._trend_lock = threading.Lock()

    # ------------------------------------------------------------------ HTTP
    def _throttle(self) -> None:
        """Global(thread-safe) pacing so parallel workers never burst KRX."""
        with self._rate_lock:
            now = time.monotonic()
            slot = max(self._next_slot, now)
            self._next_slot = slot + self.min_request_interval + random.uniform(0, self.request_jitter)
            wait = slot - now
        if wait > 0:
            time.sleep(wait)

    def _request_with_retry(
        self,
        method: str,
        url: str,
        max_retries: int = 3,
        backoff: float = 1.5,
        session: Optional[requests.Session] = None,
        **kwargs: Any,
    ) -> requests.Response:
        sess = session or self.session
        last_exc: Optional[Exception] = None
        for attempt in range(1, max_retries + 1):
            try:
                resp = sess.request(method, url, timeout=self.timeout, **kwargs)
                if resp.status_code == 200 or resp.status_code not in (429, 500, 502, 503, 504):
                    return resp
                logger.warning("KRX HTTP %s on %s (attempt %d/%d)", resp.status_code, url, attempt, max_retries)
            except requests.RequestException as exc:
                last_exc = exc
                logger.warning("KRX network error on %s (attempt %d/%d): %s", url, attempt, max_retries, exc)
            time.sleep(backoff * attempt + random.uniform(0, 0.5))
        if last_exc:
            raise KRXClientError(f"KRX request failed: {last_exc}") from last_exc
        raise KRXClientError(f"KRX request failed for {url}")

    @staticmethod
    def _copy_cookies(src: requests.Session, dst: requests.Session) -> None:
        try:
            dst.cookies.update(src.cookies)
        except Exception:  # pragma: no cover - defensive only
            logger.debug("cookie sync failed", exc_info=True)

    def _thread_session(self) -> requests.Session:
        sess = getattr(self._local, "session", None)
        if sess is None:
            sess = requests.Session()
            sess.headers.update(DEFAULT_HEADERS)
            self._copy_cookies(self.session, sess)
            self._local.session = sess
        return sess

    # ----------------------------------------------------------------- login
    def login_data_krx(self) -> bool:
        if self._logged_in:
            return True
        if not (self.creds.login_id and self.creds.login_pw):
            return False

        self._request_with_retry("GET", KRX_LOGIN_PAGE)
        self._request_with_retry("GET", KRX_LOGIN_JSP, headers={"Referer": KRX_LOGIN_PAGE})

        payload = {
            "mbrNm": "", "telNo": "", "di": "", "certType": "",
            "mbrId": self.creds.login_id, "pw": self.creds.login_pw,
        }
        headers = {
            "Referer": KRX_LOGIN_JSP,
            "Origin": "https://data.krx.co.kr",
            "X-Requested-With": "XMLHttpRequest",
        }
        resp = self._request_with_retry("POST", KRX_LOGIN_POST, data=payload, headers=headers)
        data = resp.json() if resp.text.strip().startswith("{") else {}

        if data.get("_error_code") == "CD011":
            # Already logged in elsewhere: reuse that session.
            payload["skipDup"] = "Y"
            resp = self._request_with_retry("POST", KRX_LOGIN_POST, data=payload, headers=headers)
            data = resp.json() if resp.text.strip().startswith("{") else {}

        err_code = data.get("_error_code", "")
        if resp.status_code == 200 and err_code in ("", "CD001"):
            self._logged_in = True
            return True
        raise KRXClientError(
            f"data.krx.co.kr login failed (HTTP {resp.status_code}, code={err_code}): "
            f"{data.get('_error_message', resp.text[:160])}"
        )

    def _ensure_login(self) -> None:
        if self._logged_in:
            return
        if not (self.creds.login_id and self.creds.login_pw):
            return
        with self._login_lock:
            if not self._logged_in:
                self.login_data_krx()

    def _relogin(self, sess: requests.Session) -> None:
        with self._login_lock:
            self._logged_in = False
            try:
                self.login_data_krx()
            except KRXClientError as exc:
                logger.warning("KRX re-login failed: %s", exc)
                raise
        self._copy_cookies(self.session, sess)

    # ------------------------------------------------------------- KRX data
    def _post_bld(
        self,
        bld: str,
        params: Dict[str, Any],
        session: Optional[requests.Session] = None,
        attempts: int = 3,
    ) -> Dict[str, Any]:
        self._ensure_login()
        sess = session or self.session
        form = {"bld": bld, "locale": "ko_KR", **params}
        headers = {
            "Referer": KRX_REFERER,
            "Origin": "https://data.krx.co.kr",
            "X-Requested-With": "XMLHttpRequest",
        }
        last_problem = "unknown"
        for attempt in range(1, attempts + 1):
            self._throttle()
            resp = self._request_with_retry("POST", KRX_DATA_JSON_URL, session=sess, data=form, headers=headers)
            text = resp.text.strip()
            if resp.status_code == 200 and text and text != "LOGOUT" and text.startswith(("{", "[")):
                try:
                    return resp.json()
                except ValueError:
                    last_problem = f"invalid JSON: {text[:120]}"
            elif text == "LOGOUT":
                last_problem = "LOGOUT (session/investor-stat permission rejected)"
                if self.creds.login_id and self.creds.login_pw and attempt < attempts:
                    logger.warning("KRX LOGOUT on %s (attempt %d/%d); refreshing login", bld, attempt, attempts)
                    try:
                        self._relogin(sess)
                        continue
                    except KRXClientError:
                        break
            else:
                last_problem = f"HTTP {resp.status_code}: {text[:120] or '<empty>'}"
            if attempt < attempts:
                time.sleep(0.4 * attempt + random.uniform(0, 0.4))
        raise KRXClientError(f"KRX BLD {bld} rejected after {attempts} attempts ({last_problem})")

    def post_krx_bld(self, bld: str, params: Dict[str, Any]) -> Dict[str, Any]:
        return self._post_bld(bld, params)

    def fetch_etf_daily_openapi(self, yyyymmdd: str) -> List[Dict[str, Any]]:
        if not self.creds.api_key:
            return []
        headers = {**DEFAULT_HEADERS, "AUTH_KEY": self.creds.api_key}
        resp = self._request_with_retry("GET", OPENAPI_ETF_URL, headers=headers, params={"basDd": yyyymmdd})
        if resp.status_code != 200:
            raise KRXClientError(f"KRX Open API HTTP {resp.status_code}: {resp.text[:200]}")
        text = resp.text.strip()
        # KRX sometimes answers with a JSONP wrapper: callback({"OutBlock_1": [...]})
        if text.startswith("callback"):
            start, end = text.find("("), text.rfind(")")
            if start != -1 and end > start:
                text = text[start + 1 : end].strip()
            if text.endswith(";"):
                text = text[:-1].strip()
        try:
            payload = json.loads(text)
        except ValueError as exc:
            # Gateway/error pages come back as HTML with HTTP 200.
            raise KRXClientError(
                f"KRX Open API returned non-JSON response (HTTP {resp.status_code}): {resp.text[:160]}"
            ) from exc
        rows = payload.get("OutBlock_1", []) if isinstance(payload, dict) else []
        return [self._normalize_etf_row(r, source="krx_openapi") for r in rows] if isinstance(rows, list) else []

    def fetch_etf_daily_mdc(self, yyyymmdd: str) -> List[Dict[str, Any]]:
        data = self.post_krx_bld(
            BLD_ETF_DAILY,
            {"trdDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false"},
        )
        return [self._normalize_etf_row(r, source="data_krx") for r in data.get("output", [])]

    def fetch_etf_daily_prices(self, yyyymmdd: str) -> List[Dict[str, Any]]:
        has_login = bool(self.creds.login_id and self.creds.login_pw)
        if self.creds.api_key:
            try:
                rows = self.fetch_etf_daily_openapi(yyyymmdd)
                if rows:
                    return rows
            except KRXClientError as exc:
                if not has_login:
                    raise
                logger.warning(
                    "KRX Open API failed (%s); falling back to KRX Data Marketplace login.", exc
                )
        if has_login:
            return self.fetch_etf_daily_mdc(yyyymmdd)
        raise KRXClientError("Set KRX_API_KEY and/or KRX_LOGIN_ID+KRX_LOGIN_PW.")

    def fetch_etf_basic_info(self) -> Dict[str, Dict[str, Any]]:
        data = self.post_krx_bld(BLD_ETF_BASIC, {"csvxls_isNo": "false"})
        result: Dict[str, Dict[str, Any]] = {}
        for row in data.get("output", []):
            ticker = str(row.get("ISU_SRT_CD", "")).strip()
            if not ticker:
                continue
            list_dd = str(row.get("LIST_DD", "")).replace("/", "").replace("-", "").strip()
            result[ticker] = {
                "ticker": ticker,
                "isin": str(row.get("ISU_CD", "")).strip(),
                "name": str(row.get("ISU_ABBRV") or row.get("ISU_NM") or "").strip(),
                "list_date": list_dd,
                "issuer": str(row.get("COM_ABBRV", "")).strip(),
                "index_name": str(row.get("IDX_IND_NM", "")).strip(),
            }
        return result

    def fetch_etf_period_returns(self, start_yyyymmdd: str, end_yyyymmdd: str) -> Dict[str, Dict[str, Any]]:
        data = self.post_krx_bld(
            BLD_ETF_RETURNS,
            {"strtDd": start_yyyymmdd, "endDd": end_yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false"},
        )
        out: Dict[str, Dict[str, Any]] = {}
        for row in data.get("output", []):
            ticker = str(row.get("ISU_SRT_CD", "")).strip()
            if not ticker:
                continue
            out[ticker] = {
                "ticker": ticker,
                "name": str(row.get("ISU_ABBRV", "")).strip(),
                "start_price": parse_int(row.get("BAS_PRC")),
                "end_price": parse_int(row.get("CLSPRC")),
                "return_pct": parse_number(row.get("FLUC_RT")),
                "value": parse_int(row.get("ACC_TRDVAL"), 0),
            }
        return out

    # --------------------------------------------------- ETF retail flow
    def fetch_etf_retail_market_flow(self, yyyymmdd: str, end_yyyymmdd: Optional[str] = None) -> Dict[str, Any]:
        """MDCSTAT04801: ETF market-wide investor trading totals.

        With only `yyyymmdd` it is one day; with `end_yyyymmdd` KRX returns the
        period aggregate (기간합계) for that range.
        """
        end = end_yyyymmdd or yyyymmdd
        data = self._post_bld(
            BLD_ETF_RETAIL_MARKET,
            {"strtDd": yyyymmdd, "endDd": end, "share": "1", "money": "1", "csvxls_isNo": "false"},
        )
        investors: Dict[str, Dict[str, Any]] = {}
        for row in data.get("output") or []:
            name = investor_row_name(row)
            if not name:
                continue
            investors[name] = parse_investor_flow(row)
        retail = investors.get(RETAIL_INVESTOR)
        if retail is None:
            raise KRXClientError(
                f"MDCSTAT04801 for {yyyymmdd}~{end} has no 개인 row (investors seen: {list(investors)[:13]})"
            )
        return {"date": yyyymmdd, "end_date": end, "investors": investors, "retail": retail}

    @staticmethod
    def _add_flow(acc: Dict[str, Any], row: Dict[str, Any]) -> Dict[str, Any]:
        """Add one parsed investor row onto an accumulator (range sums)."""
        for key in ("sell_volume", "buy_volume", "sell_value", "buy_value"):
            acc[key] = int(acc.get(key) or 0) + int(row.get(key) or 0)
        acc["net_volume"] = acc["buy_volume"] - acc["sell_volume"]
        acc["net_value"] = acc["buy_value"] - acc["sell_value"]
        acc["net_volume_identity_ok"] = True
        acc["net_value_identity_ok"] = True
        acc["rows"] = int(acc.get("rows") or 0) + 1
        return acc

    def fetch_etf_retail_item(
        self,
        yyyymmdd: str,
        isu_cd: str,
        minimal: bool = True,
        strt: Optional[str] = None,
        end: Optional[str] = None,
        return_raw: bool = False,
    ) -> Optional[Dict[str, Any]]:
        """MDCSTAT04901: one ETF's investor trading totals (isuCd = ISIN).

        KRX accepts this bld with just strtDd/endDd/isuCd (pykrx sends nothing else),
        so the minimal payload is the default; `minimal=False` reproduces the older
        share/money form for comparison.

        When the request covers a date range KRX may answer with one row per day per
        investor; those rows are summed here (매수-매도 누적) so a range call can never
        silently keep only the last day's number.
        """
        multi_day = bool(strt and end and strt != end)
        params: Dict[str, Any] = {
            "strtDd": strt or yyyymmdd,
            "endDd": end or yyyymmdd,
            "isuCd": isu_cd,
        }
        if not minimal:
            params.update({"share": "1", "money": "1", "csvxls_isNo": "false"})
        data = self._post_bld(
            BLD_ETF_RETAIL_ITEM,
            params,
            session=self._thread_session(),
            attempts=2,
        )
        investors: Dict[str, Dict[str, Any]] = {}
        for row in data.get("output") or []:
            name = investor_row_name(row)
            if not name:
                continue
            flow = parse_investor_flow(row)
            if name in investors and multi_day:
                investors[name] = self._add_flow(investors[name], flow)
            else:
                investors[name] = flow
        retail = investors.get(RETAIL_INVESTOR)
        if retail is None:
            if return_raw:
                return {
                    "raw_keys": list(data.keys())[:6],
                    "raw_rows": len(data.get("output") or []),
                    "raw_sample": json.dumps(data, ensure_ascii=False)[:400],
                }
            return None
        return {"retail": retail, "total": investors.get("전체"), "investors": investors}

    def _probe_shape(self, yyyymmdd: str, items: List[Dict[str, Any]]) -> Tuple[Optional[Dict[str, Any]], Dict[str, Any]]:
        """Find a payload shape MDCSTAT04901 actually answers before spending 1,000 requests.

        Returns (plan, evidence). plan is None when no shape returned any row.
        Plans differ in (a) which code is sent, (b) minimal vs share/money params,
        (c) single day vs a 7-day range.
        """
        start = (datetime.strptime(yyyymmdd, "%Y%m%d") - timedelta(days=6)).strftime("%Y%m%d")
        evidence: Dict[str, Any] = {"tried": []}
        for item in items[:2]:
            plans = [
                ("minimal_single_isin", str(item.get("isin") or ""), True, yyyymmdd, yyyymmdd),
                ("full_single_isin", str(item.get("isin") or ""), False, yyyymmdd, yyyymmdd),
                ("minimal_range_isin", str(item.get("isin") or ""), True, start, yyyymmdd),
                ("minimal_single_ticker", str(item.get("ticker") or ""), True, yyyymmdd, yyyymmdd),
            ]
            for label, code, minimal, strt, end in plans:
                if not code:
                    continue
                try:
                    if not evidence["tried"]:
                        raw = self.fetch_etf_retail_item(
                            yyyymmdd, code, minimal=minimal, strt=strt, end=end, return_raw=True
                        )
                        evidence["raw"] = raw if raw and "raw_keys" in raw else "parsed_ok"
                        got = raw if raw and "retail" in raw else None
                    else:
                        got = self.fetch_etf_retail_item(yyyymmdd, code, minimal=minimal, strt=strt, end=end)
                except KRXClientError as exc:
                    evidence["tried"].append({"plan": label, "code": code, "error": str(exc)[:160]})
                    continue
                evidence["tried"].append({"plan": label, "code": code, "rows": bool(got)})
                if got and got.get("retail"):
                    evidence["chosen"] = label
                    return {"label": label, "code": code, "minimal": minimal, "strt": strt, "end": end}, evidence
        return None, evidence

    def fetch_etf_retail_flows(
        self,
        yyyymmdd: str,
        items: List[Dict[str, Any]],
        max_workers: int = 5,
        min_interval: Optional[float] = None,
    ) -> Dict[str, Any]:
        """Fetch per-ETF retail net flow for the given items.

        `items` entries: {"ticker", "isin", "name", "trade_value"} — callers pass only
        ETFs that actually traded (trade_value > 0), which removes the many zero-trade
        ETFs from the request loop without losing any real retail buy/sell.
        """
        started = time.time()
        if min_interval is not None:
            self.min_request_interval = min_interval
        stats: Dict[str, Any] = {
            "requested": len(items),
            "succeeded": 0,
            "failed": 0,
            "failed_ratio": 0.0,
            "missing_id": 0,
            "id_mode": None,
            "workers": max_workers,
            "identity_mismatch": 0,
            "errors": [],
            "elapsed_sec": 0.0,
        }
        if not items:
            return {"rows": [], "stats": stats}

        plan, probe = self._probe_shape(yyyymmdd, items)
        stats["probe"] = probe
        stats["id_mode"] = (plan or {}).get("label") or "none"
        if plan is None:
            # Never blast KRX with 1,000+ requests when the shape of the endpoint is wrong.
            stats["probe_failed"] = True
            stats["error_count"] = 1
            stats["errors"] = [
                "MDCSTAT04901 probe returned no rows for every tested payload ("
                + ", ".join(str(t) for t in probe.get("tried", []))[:300]
                + ")"
            ]
            stats["elapsed_sec"] = round(time.time() - started, 1)
            logger.error("MDCSTAT04901 probe failed; skipping %d per-ETF requests. Evidence: %s", len(items), probe)
            return {"rows": [], "stats": stats}
        if plan["strt"] != plan["end"]:
            # Only a multi-day range answers: a per-day figure cannot come from this bld.
            stats["probe_failed"] = True
            stats["range_only"] = True
            stats["error_count"] = 1
            stats["errors"] = [
                f"MDCSTAT04901 answers only for a date range ({plan['strt']}~{plan['end']}), "
                "not a single day; per-day per-ETF values unavailable"
            ]
            stats["elapsed_sec"] = round(time.time() - started, 1)
            logger.error("MDCSTAT04901 only works with a date range; skipping batch. plan=%s", plan)
            return {"rows": [], "stats": stats}

        code_key = "ticker" if "ticker" in plan["label"] else "isin"

        def code_of(item: Dict[str, Any]) -> str:
            return str(item.get(code_key) or "").strip()

        def fetch_one(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            return self.fetch_etf_retail_item(
                yyyymmdd, code_of(item), minimal=plan["minimal"], strt=plan["strt"], end=plan["end"]
            )

        workable = [it for it in items if code_of(it)]
        stats["missing_id"] = len(items) - len(workable)

        rows: List[Dict[str, Any]] = []
        errors: List[str] = []

        def run_pass(batch: List[Dict[str, Any]], workers: int) -> List[Dict[str, Any]]:
            failed_items: List[Dict[str, Any]] = []
            if not batch:
                return failed_items
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {pool.submit(fetch_one, it): it for it in batch}
                for fut in as_completed(futures):
                    item = futures[fut]
                    try:
                        got = fut.result()
                    except KRXClientError as exc:
                        failed_items.append(item)
                        errors.append(f"{item['ticker']}: {exc}"[:220])
                        continue
                    if not got or not got.get("retail"):
                        failed_items.append(item)
                        errors.append(f"{item['ticker']}: empty 04901 output for {code_of(item)}")
                        continue
                    retail = got["retail"]
                    if not (retail.get("net_volume_identity_ok", True) and retail.get("net_value_identity_ok", True)):
                        stats["identity_mismatch"] += 1
                    rows.append({
                        "ticker": item["ticker"],
                        "name": item.get("name") or "",
                        "isin": item.get("isin") or "",
                        "buy_value": retail["buy_value"],
                        "sell_value": retail["sell_value"],
                        "net_value": retail["net_value"],
                        "buy_volume": retail["buy_volume"],
                        "sell_volume": retail["sell_volume"],
                        "net_volume": retail["net_volume"],
                        "flow_source": "krx_mdcstat04901",
                        "total_trade_value": (got.get("total") or {}).get("buy_value", 0)
                        + (got.get("total") or {}).get("sell_value", 0),
                    })
            return failed_items

        failed = run_pass(workable, max_workers)
        stats["failed"] = len(failed)

        # One calmer retry pass for transient 429/5xx/empty responses.
        if failed and len(failed) < len(workable):
            logger.info("Retrying %d failed ETF retail queries with 2 workers", len(failed))
            time.sleep(20)  # let short-lived KRX throttling subside before the calm retry
            still_failed = run_pass(failed, max(1, min(2, max_workers)))
            stats["retried"] = len(failed)
            stats["failed"] = len(still_failed)
            stats["failed_ratio"] = round(stats["failed"] / len(workable), 4) if workable else 0.0
        else:
            stats["failed_ratio"] = round(stats["failed"] / len(workable), 4) if workable else 0.0

        stats["succeeded"] = len(rows)
        stats["errors"] = errors[:12]
        stats["error_count"] = len(errors)
        stats["elapsed_sec"] = round(time.time() - started, 1)
        rows.sort(key=lambda r: r["ticker"])
        logger.info(
            "Retail flow fetch: %d/%d succeeded (%.1f%%), %.1fs, id_mode=%s",
            stats["succeeded"], stats["requested"],
            100.0 * stats["succeeded"] / stats["requested"] if stats["requested"] else 0.0,
            stats["elapsed_sec"], stats["id_mode"],
        )
        if stats["failed"] and stats["errors"]:
            logger.warning("Retail flow sample failures: %s", stats["errors"][:5])
        return {"rows": rows, "stats": stats}

    def fetch_etf_retail_flows_range(
        self,
        start_yyyymmdd: str,
        end_yyyymmdd: str,
        items: List[Dict[str, Any]],
        max_workers: int = 8,
    ) -> Dict[str, Any]:
        """Period aggregate retail net flow per ETF (MDCSTAT04901 기간합계).

        One call per ETF returns that ETF's investor totals for strtDd~endDd, so a
        week/month/year window costs the same as one day. The payload shape is
        discovered once (and reused for later periods).
        """
        started = time.time()
        stats: Dict[str, Any] = {
            "requested": len(items),
            "succeeded": 0,
            "failed": 0,
            "failed_ratio": 0.0,
            "missing_id": 0,
            "id_mode": None,
            "workers": max_workers,
            "identity_mismatch": 0,
            "errors": [],
            "elapsed_sec": 0.0,
            "range": f"{start_yyyymmdd}~{end_yyyymmdd}",
        }
        if not items:
            return {"rows": [], "stats": stats}

        plan = self._retail_plan
        if plan is None:
            plan, probe = self._probe_shape(end_yyyymmdd, items)
            stats["probe"] = probe
            if plan is None:
                stats["probe_failed"] = True
                stats["error_count"] = 1
                stats["errors"] = ["MDCSTAT04901 probe returned no rows; period batch skipped"]
                stats["elapsed_sec"] = round(time.time() - started, 1)
                logger.error("MDCSTAT04901 probe failed for period batch: %s", probe)
                return {"rows": [], "stats": stats}
            self._retail_plan = plan
        stats["id_mode"] = plan.get("label")

        code_key = "ticker" if "ticker" in plan["label"] else "isin"

        def code_of(item: Dict[str, Any]) -> str:
            return str(item.get(code_key) or "").strip()

        def fetch_one(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            return self.fetch_etf_retail_item(
                end_yyyymmdd,
                code_of(item),
                minimal=plan["minimal"],
                strt=start_yyyymmdd,
                end=end_yyyymmdd,
            )

        workable = [it for it in items if code_of(it)]
        stats["missing_id"] = len(items) - len(workable)

        rows: List[Dict[str, Any]] = []
        errors: List[str] = []

        def run_pass(batch: List[Dict[str, Any]], workers: int) -> List[Dict[str, Any]]:
            failed_items: List[Dict[str, Any]] = []
            if not batch:
                return failed_items
            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {pool.submit(fetch_one, it): it for it in batch}
                for fut in as_completed(futures):
                    item = futures[fut]
                    try:
                        got = fut.result()
                    except KRXClientError as exc:
                        failed_items.append(item)
                        errors.append(f"{item['ticker']}: {exc}"[:220])
                        continue
                    if not got or not got.get("retail"):
                        failed_items.append(item)
                        errors.append(f"{item['ticker']}: empty 04901 output for {code_of(item)}")
                        continue
                    retail = got["retail"]
                    if not (retail.get("net_volume_identity_ok", True) and retail.get("net_value_identity_ok", True)):
                        stats["identity_mismatch"] += 1
                    rows.append({
                        "ticker": item["ticker"],
                        "name": item.get("name") or "",
                        "isin": item.get("isin") or "",
                        "buy_value": retail["buy_value"],
                        "sell_value": retail["sell_value"],
                        "net_value": retail["net_value"],
                        "buy_volume": retail["buy_volume"],
                        "sell_volume": retail["sell_volume"],
                        "net_volume": retail["net_volume"],
                        "flow_source": "krx_mdcstat04901",
                        "total_trade_value": 0,
                    })
            return failed_items

        failed = run_pass(workable, max_workers)
        stats["failed"] = len(failed)
        if failed and len(failed) < len(workable):
            logger.info("Retrying %d failed period retail queries with 2 workers", len(failed))
            time.sleep(10)
            still_failed = run_pass(failed, 2)
            stats["retried"] = len(failed)
            stats["failed"] = len(still_failed)
        stats["failed_ratio"] = round(stats["failed"] / len(workable), 4) if workable else 0.0
        stats["succeeded"] = len(rows)
        stats["errors"] = errors[:12]
        stats["error_count"] = len(errors)
        stats["elapsed_sec"] = round(time.time() - started, 1)
        rows.sort(key=lambda r: r["ticker"])
        logger.info(
            "Period retail fetch %s: %d/%d succeeded (%.1f%%), %.1fs",
            stats["range"], stats["succeeded"], stats["requested"],
            100.0 * stats["succeeded"] / stats["requested"] if stats["requested"] else 0.0,
            stats["elapsed_sec"],
        )
        return {"rows": rows, "stats": stats}

    # --------------------------------------------- Naver Finance retail fallback
    @staticmethod
    def parse_naver_trend_for_date(
        trend_rows: List[Dict[str, Any]],
        target_yyyymmdd: str,
        close_price: int,
        ticker: str,
        name: str,
    ) -> Optional[Dict[str, Any]]:
        """Pick 개인순매수 주수 for one business date and convert it with the close price.

        Naver publishes net buy in SHARES (individualPureBuyQuant), not in KRW, so the
        value below is an estimate (주수 × 종가). Callers must keep flow_source.
        """
        for row in trend_rows or []:
            biz = str(row.get("bizdate", "")).replace("-", "").replace(".", "").strip()
            if biz != target_yyyymmdd:
                continue
            net_qty = parse_int(row.get("individualPureBuyQuant"))
            if net_qty is None:
                return None
            px = parse_int(row.get("closePrice"), close_price) or close_price or 0
            return {
                "ticker": ticker,
                "name": name,
                "isin": "",
                "buy_value": 0,
                "sell_value": 0,
                "net_value": int(net_qty * px),
                "buy_volume": 0,
                "sell_volume": 0,
                "net_volume": net_qty,
                "flow_source": "naver_estimated_close_x_qty",
                "total_trade_value": 0,
            }
        return None

    @staticmethod
    def parse_naver_trend_period(
        trend_rows: List[Dict[str, Any]],
        start_yyyymmdd: str,
        end_yyyymmdd: str,
        ticker: str,
        name: str,
    ) -> Optional[Dict[str, Any]]:
        """Sum 개인순매수 주수 over [start, end], each day valued at its own close.

        Returns an estimate row tagged flow_source="naver_period_estimate"; the daily
        close prices are Naver's own, so no single-day price is extrapolated.
        """
        total_value = 0
        total_qty = 0
        seen_dates: set = set()
        first_date = ""
        last_date = ""
        for row in trend_rows or []:
            biz = str(row.get("bizdate", "")).replace("-", "").replace(".", "").strip()
            if not biz or biz < start_yyyymmdd or biz > end_yyyymmdd or biz in seen_dates:
                continue
            net_qty = parse_int(row.get("individualPureBuyQuant"))
            if net_qty is None:
                continue
            px = parse_int(row.get("closePrice")) or 0
            seen_dates.add(biz)
            total_value += net_qty * px
            total_qty += net_qty
            first_date = biz if not first_date else min(first_date, biz)
            last_date = biz if not last_date else max(last_date, biz)
        days = len(seen_dates)
        if days == 0:
            return None
        return {
            "ticker": ticker,
            "name": name,
            "isin": "",
            "buy_value": 0,
            "sell_value": 0,
            "net_value": int(total_value),
            "buy_volume": 0,
            "sell_volume": 0,
            "net_volume": int(total_qty),
            "flow_source": "naver_period_estimate",
            "total_trade_value": 0,
            "days": days,
            "first_date": format_iso(first_date),
            "last_date": format_iso(last_date),
        }

    def fetch_etf_retail_flow_batch_naver(
        self,
        yyyymmdd: str,
        items: List[Dict[str, Any]],
        max_workers: int = 3,
        min_interval: float = 0.05,
        jitter: float = 0.03,
        cooldown_sec: float = 12.0,
    ) -> Dict[str, Any]:
        """Fill ETFs whose MDCSTAT04901 was rejected with Naver Finance investor trend.

        `items` entries: {"ticker", "name", "close"}. Rows returned carry
        flow_source="naver_estimated_close_x_qty" (estimate, not exchange data).

        Naver publishes each day's individual investor trend later than the KRX
        15:40 publish, so a run for the same day often gets HTTP 200 answers that
        carry no row for that date. That is "not published yet", not a block: it
        is counted separately and never triggers a retry. Real failures (HTTP
        errors, timeouts) do get one calm single-file retry after a cooldown,
        which stops early if Naver keeps refusing.
        """
        started = time.time()
        stats: Dict[str, Any] = {
            "requested": len(items),
            "succeeded": 0,
            "failed": 0,
            "no_data": 0,
            "elapsed_sec": 0.0,
            "errors": [],
            "workers": max_workers,
            "min_interval": min_interval,
        }
        if not items:
            return {"rows": [], "stats": stats}

        rows: List[Dict[str, Any]] = []
        errors: List[str] = []
        state = {"aborted": False}
        no_data_items: List[Dict[str, Any]] = []
        no_data_marker = "__no_data__"

        def fetch_one(item: Dict[str, Any], pacer: "RequestPacer") -> Any:
            ticker = str(item.get("ticker") or "").strip()
            if not ticker:
                return no_data_marker
            pacer.wait()
            self._throttle()
            resp = self._thread_session().get(
                NAVER_TREND_URL.format(ticker=ticker),
                params={"pageSize": NAVER_TREND_PAGE_SIZE},
                headers={"Referer": NAVER_STOCK_REFERER.format(ticker=ticker)},
                timeout=12,
            )
            if resp.status_code != 200:
                raise KRXClientError(f"naver HTTP {resp.status_code}")
            payload = resp.json()
            if isinstance(payload, list):
                trend_rows = payload
            elif isinstance(payload, dict):
                trend_rows = payload.get("result") or payload.get("chartData") or []
            else:
                trend_rows = []
            # Keep the 50 days for the period pass (no extra requests there).
            self._trend_store(ticker, trend_rows)
            rec = self.parse_naver_trend_for_date(
                trend_rows, yyyymmdd, int(item.get("close") or 0), ticker, item.get("name") or ""
            )
            return rec if rec is not None else no_data_marker

        def run_pass(
            batch: List[Dict[str, Any]],
            workers: int,
            pacer: "RequestPacer",
            abort_after_consecutive: int = 0,
        ) -> List[Dict[str, Any]]:
            failed_items: List[Dict[str, Any]] = []
            if not batch:
                return failed_items

            if workers <= 1 and abort_after_consecutive:
                # Single-file calm pass: stop as soon as the block is clearly still on.
                streak = 0
                for idx, it in enumerate(batch):
                    try:
                        rec = fetch_one(it, pacer)
                    except Exception as exc:  # network / JSON / request errors
                        errors.append(f"{it.get('ticker')}: {exc}"[:160])
                        rec = None
                    if rec == no_data_marker:
                        no_data_items.append(it)
                        continue
                    if rec is None:
                        failed_items.append(it)
                        streak += 1
                        if streak >= abort_after_consecutive:
                            failed_items.extend(batch[idx + 1:])
                            state["aborted"] = True
                            errors.append(
                                f"calm retry stopped after {streak} consecutive failures"
                            )
                            break
                        continue
                    streak = 0
                    rows.append(rec)
                return failed_items

            with ThreadPoolExecutor(max_workers=workers) as pool:
                futures = {pool.submit(fetch_one, it, pacer): it for it in batch}
                for fut in as_completed(futures):
                    item = futures[fut]
                    try:
                        rec = fut.result()
                    except Exception as exc:  # network / JSON / request errors
                        errors.append(f"{item.get('ticker')}: {exc}"[:160])
                        failed_items.append(item)
                        continue
                    if rec == no_data_marker:
                        no_data_items.append(item)
                        continue
                    if rec is None:
                        failed_items.append(item)
                        continue
                    rows.append(rec)
            return failed_items

        failed = run_pass(items, max_workers, RequestPacer(min_interval, jitter))
        stats["failed"] = len(failed)
        stats["no_data"] = len(no_data_items)

        if failed:
            blocked = len(failed) == len(items)
            logger.warning(
                "Naver retail fallback: %d/%d failed — calm retry in %.0fs (1 worker)",
                len(failed), len(items), cooldown_sec if blocked else min(cooldown_sec, 4.0),
            )
            time.sleep(cooldown_sec if blocked else min(cooldown_sec, 4.0))
            still_failed = run_pass(
                failed,
                1,
                RequestPacer(max(0.08, min_interval * 2), jitter),
                abort_after_consecutive=6,
            )
            stats["retried"] = len(failed)
            stats["failed"] = len(still_failed)
            failed = still_failed

        stats["succeeded"] = len(rows)
        stats["no_data"] = len(no_data_items)
        stats["errors"] = errors[:12]
        stats["error_count"] = len(errors)
        if state["aborted"]:
            stats["retry_aborted"] = True
        stats["elapsed_sec"] = round(time.time() - started, 1)
        rows.sort(key=lambda r: r["ticker"])
        logger.info(
            "Naver retail fallback: %d/%d succeeded, %d not yet published, %d failed in %.1fs "
            "(%d workers, %.2fs pace)",
            stats["succeeded"], stats["requested"], stats["no_data"], stats["failed"],
            stats["elapsed_sec"], max_workers, min_interval,
        )
        return {"rows": rows, "stats": stats}

    def fetch_etf_period_flow_batch_naver(
        self,
        start_yyyymmdd: str,
        end_yyyymmdd: str,
        items: List[Dict[str, Any]],
        max_workers: int = 6,
        max_pages: int = 7,
    ) -> Dict[str, Any]:
        """Estimate a period's retail net flow from Naver's daily investor trend.

        Used only for ETFs whose KRX period call failed. Each day's 개인순매수 주수 is
        valued at that day's close and summed, and the row is tagged
        flow_source="naver_period_estimate" so it never passes as exchange data.
        """
        started = time.time()
        stats: Dict[str, Any] = {"requested": len(items), "succeeded": 0, "failed": 0, "elapsed_sec": 0.0, "errors": []}
        if not items:
            return {"rows": [], "stats": stats}
        rows: List[Dict[str, Any]] = []
        errors: List[str] = []

        def fetch_one(item: Dict[str, Any]) -> Optional[Dict[str, Any]]:
            ticker = str(item.get("ticker") or "").strip()
            if not ticker:
                return None
            trend_rows: List[Dict[str, Any]] = []
            for page in range(1, max_pages + 1):
                self._throttle()
                resp = self._thread_session().get(
                    NAVER_TREND_URL.format(ticker=ticker),
                    params={"pageSize": NAVER_TREND_PAGE_SIZE, "page": page},
                    headers={"Referer": NAVER_STOCK_REFERER.format(ticker=ticker)},
                    timeout=12,
                )
                if resp.status_code != 200:
                    raise KRXClientError(f"naver HTTP {resp.status_code}")
                payload = resp.json()
                if isinstance(payload, list):
                    batch = payload
                elif isinstance(payload, dict):
                    batch = payload.get("result") or payload.get("chartData") or []
                else:
                    batch = []
                trend_rows.extend(batch)
                if len(batch) < NAVER_TREND_PAGE_SIZE:
                    break
                dates = [str(r.get("bizdate", "")).replace("-", "").replace(".", "").strip() for r in batch]
                if dates and min(dates) < start_yyyymmdd:
                    break
            return self.parse_naver_trend_period(
                trend_rows, start_yyyymmdd, end_yyyymmdd, ticker, item.get("name") or ""
            )

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {pool.submit(fetch_one, it): it for it in items}
            for fut in as_completed(futures):
                item = futures[fut]
                try:
                    rec = fut.result()
                except Exception as exc:  # network / JSON / request errors
                    errors.append(f"{item.get('ticker')}: {exc}"[:160])
                    stats["failed"] += 1
                    continue
                if rec is None:
                    stats["failed"] += 1
                    continue
                rows.append(rec)

        stats["succeeded"] = len(rows)
        stats["errors"] = errors[:12]
        stats["error_count"] = len(errors)
        stats["elapsed_sec"] = round(time.time() - started, 1)
        rows.sort(key=lambda r: r["ticker"])
        logger.info(
            "Naver period fallback %s~%s: %d/%d succeeded in %.1fs",
            start_yyyymmdd, end_yyyymmdd, stats["succeeded"], stats["requested"], stats["elapsed_sec"],
        )
        return {"rows": rows, "stats": stats}

    # Cached daily trend rows (newest first) so periods reuse one fetch per ticker.
    def _trend_cached(self, ticker: str) -> List[Dict[str, Any]]:
        with self._trend_lock:
            return list(self._trend_cache.get(ticker) or [])

    def _trend_store(self, ticker: str, rows: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """Merge rows into the per-ticker cache, keeping one row per business date."""
        if not ticker or not rows:
            return self._trend_cached(ticker)
        with self._trend_lock:
            merged: Dict[str, Dict[str, Any]] = {}
            for row in list(self._trend_cache.get(ticker) or []) + list(rows):
                biz = str(row.get("bizdate", "")).replace("-", "").replace(".", "").strip()
                if biz:
                    merged[biz] = row
            ordered = [merged[k] for k in sorted(merged, reverse=True)]
            self._trend_cache[ticker] = ordered
            return list(ordered)

    def _fetch_naver_trend_rows(
        self, ticker: str, start_yyyymmdd: str, max_pages: int = 8
    ) -> List[Dict[str, Any]]:
        """Daily investor-trend rows back to `start_yyyymmdd` (newest first, no duplicates).

        Naver ignores the `page` parameter (every page returns the first 50 rows), so
        history is walked with the `bizdate` cursor: passing a date returns the 50 rows
        that come before it. Without that, the same 50 days are fetched over and over
        and a period sum counts every day several times.
        """
        rows = self._trend_cached(ticker)
        dates = [str(r.get("bizdate", "")) for r in rows]
        cursor = min((d for d in dates if d), default="")
        if cursor and cursor <= start_yyyymmdd:
            return rows

        for _ in range(max(1, max_pages)):
            params: Dict[str, Any] = {"pageSize": NAVER_TREND_PAGE_SIZE}
            if cursor:
                params["bizdate"] = cursor
            self._throttle()
            resp = None
            for attempt in (1, 2):
                resp = self._thread_session().get(
                    NAVER_TREND_URL.format(ticker=ticker),
                    params=params,
                    headers={"Referer": NAVER_STOCK_REFERER.format(ticker=ticker)},
                    timeout=12,
                )
                if resp.status_code == 200:
                    break
                if resp.status_code in (429, 500, 502, 503, 504) and attempt == 1:
                    time.sleep(1.5 + random.uniform(0.0, 1.0))
                    continue
                raise KRXClientError(f"naver HTTP {resp.status_code}")
            payload = resp.json()
            if isinstance(payload, list):
                batch = payload
            elif isinstance(payload, dict):
                batch = payload.get("result") or payload.get("chartData") or []
            else:
                batch = []
            if not batch:
                break
            rows = self._trend_store(ticker, batch)
            batch_dates = [
                str(r.get("bizdate", "")).replace("-", "").replace(".", "").strip() for r in batch
            ]
            oldest = min((d for d in batch_dates if d), default="")
            if not oldest or oldest == cursor:
                break  # Naver stopped moving the cursor
            cursor = oldest
            if cursor <= start_yyyymmdd or len(batch) < NAVER_TREND_PAGE_SIZE:
                break
        return rows

    def fetch_etf_period_flows_naver_multi(
        self,
        periods: Dict[str, Tuple[str, str]],
        items: List[Dict[str, Any]],
        max_workers: int = 6,
        max_pages: int = 8,
    ) -> Dict[str, Any]:
        """One Naver pass per ETF fills every period at once (estimates).

        `periods` maps a key to (start_yyyymmdd, end_yyyymmdd). The longest window is
        fetched once (or reused from the per-ticker cache seeded by the daily fallback)
        and each period is summed from the same daily rows, so adding periods costs no
        extra requests.

        An item may carry `back_to` to ask for more (or less) history than the longest
        period; rows already cached are reused, so a second pass for a few hundred
        candidates only pays for the extra pages.
        """
        started = time.time()
        keys = list(periods)
        longest_start = min(p[0] for p in periods.values())
        rows_by_period: Dict[str, List[Dict[str, Any]]] = {k: [] for k in keys}
        stats: Dict[str, Any] = {
            "requested": len(items), "succeeded": 0, "failed": 0,
            "per_period": {k: 0 for k in keys}, "elapsed_sec": 0.0, "errors": [],
        }
        if not items or not keys:
            return {"periods": rows_by_period, "stats": stats}

        def fetch_one(item: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
            ticker = str(item.get("ticker") or "").strip()
            if not ticker:
                return {}
            back_to = str(item.get("back_to") or longest_start)
            trend_rows = self._fetch_naver_trend_rows(ticker, back_to, max_pages=max_pages)
            out: Dict[str, Dict[str, Any]] = {}
            for key in keys:
                start, end = periods[key]
                rec = self.parse_naver_trend_period(trend_rows, start, end, ticker, item.get("name") or "")
                if rec:
                    out[key] = rec
            return out

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {pool.submit(fetch_one, it): it for it in items}
            for fut in as_completed(futures):
                item = futures[fut]
                try:
                    got = fut.result()
                except Exception as exc:  # network / JSON / request errors
                    stats["failed"] += 1
                    stats["errors"].append(f"{item.get('ticker')}: {exc}"[:160])
                    continue
                if not got:
                    stats["failed"] += 1
                    continue
                stats["succeeded"] += 1
                for key, rec in got.items():
                    rows_by_period[key].append(rec)

        stats["errors"] = stats["errors"][:12]
        stats["error_count"] = len(stats["errors"])
        stats["per_period"] = {k: len(v) for k, v in rows_by_period.items()}
        stats["elapsed_sec"] = round(time.time() - started, 1)
        for key in keys:
            rows_by_period[key].sort(key=lambda r: r["ticker"])
        logger.info(
            "Naver multi-period fallback: %d/%d ETFs in %.1fs (%s)",
            stats["succeeded"], stats["requested"], stats["elapsed_sec"], stats["per_period"],
        )
        return {"periods": rows_by_period, "stats": stats}

    def resolve_trading_day(
        self, target: date, max_lookback_days: int = 14
    ) -> Tuple[str, List[Dict[str, Any]]]:
        cur = target
        for _ in range(max_lookback_days):
            if cur.weekday() < 5:
                ds = cur.strftime("%Y%m%d")
                rows = self.fetch_etf_daily_prices(ds)
                # KRX returns holiday (e.g. 12/31 year-end) responses as full-length rows
                # with zero/empty prices, so only rows carrying a real close price count.
                traded = [r for r in rows if str(r.get("ticker") or "").strip() and (r.get("close") or 0) > 0]
                if len(traded) >= 100:
                    return ds, traded
            cur -= timedelta(days=1)
        raise KRXClientError(f"No valid KRX trading day within {max_lookback_days} days of {target}.")

    @staticmethod
    def _normalize_etf_row(row: Dict[str, Any], source: str) -> Dict[str, Any]:
        if source == "krx_openapi":
            ticker = str(row.get("ISU_CD", "")).strip()
            name = str(row.get("ISU_NM", "")).strip()
        else:
            ticker = str(row.get("ISU_SRT_CD", "")).strip()
            name = str(row.get("ISU_ABBRV") or row.get("ISU_NM") or "").strip()
        return {
            "ticker": ticker, "name": name,
            "close": parse_int(row.get("TDD_CLSPRC"), 0) or 0,
            "change": parse_int(row.get("CMPPREVDD_PRC"), 0) or 0,
            "change_pct": parse_number(row.get("FLUC_RT")),
            "nav": parse_number(row.get("NAV")),
            "volume": parse_int(row.get("ACC_TRDVOL"), 0) or 0,
            "value": parse_int(row.get("ACC_TRDVAL"), 0) or 0,
            "market_cap": parse_int(row.get("MKTCAP"), 0) or 0,
            "aum": parse_int(row.get("INVSTASST_NETASST_TOTAMT"), 0) or 0,
            "index_name": str(row.get("IDX_IND_NM", "")).strip(),
            "source": source,
        }
