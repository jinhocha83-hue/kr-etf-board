"""
Official KRX Data Client (2026-compatible, Dual-Source Double-Check).

Sources (strictly official exchange endpoints):
1. KRX Open API (https://data-dbg.krx.co.kr/svc/apis/etp/etf_bydd_trd)
   - Primary source for daily ETF prices, FLUC_RT, NAV, AUM.
2. KRX Data Marketplace (https://data.krx.co.kr) with Feb 2026 session login:
   - MDCSTAT04301: ETF 전종목 시세 (secondary / double-check vs Open API)
   - MDCSTAT04401: ETF 전종목 기간별 등락률 (exchange-adjusted returns)
   - MDCSTAT04601: ETF 전종목 기본정보 (exact LIST_DD 상장일, ISIN, 운용사)
   - MDCSTAT02401: 투자자별(개인=8000) 종목별 순매수/순매도 거래대금
   - MDCSTAT04901: ETF 전체 투자자별 거래실적 (market-wide retail net double-check)
"""

from __future__ import annotations

import logging
import os
import time
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

import requests

logger = logging.getLogger(__name__)

OPENAPI_ETF_URL = "https://data-dbg.krx.co.kr/svc/apis/etp/etf_bydd_trd"
KRX_DATA_JSON_URL = "https://data.krx.co.kr/comm/bldAttendant/getJsonData.cmd"
KRX_LOGIN_PAGE = "https://data.krx.co.kr/contents/MDC/COMS/client/MDCCOMS001.cmd"
KRX_LOGIN_JSP = "https://data.krx.co.kr/contents/MDC/COMS/client/view/login.jsp?site=mdc"
KRX_LOGIN_POST = "https://data.krx.co.kr/contents/MDC/COMS/client/MDCCOMS001D1.cmd"
KRX_REFERER = "https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd"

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
    s = str(value).strip().replace(",", "")
    if s in ("", "-", "N/A", "null", "None"):
        return default
    try:
        return float(s)
    except ValueError:
        return default


def parse_int(value: Any, default: Optional[int] = None) -> Optional[int]:
    num = parse_number(value)
    return default if num is None else int(round(num))


class KRXClientError(RuntimeError):
    """Raised when official KRX data cannot be retrieved or verified."""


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


class KRXClient:
    def __init__(self, creds: Optional[KRXCredentials] = None, timeout: int = 25):
        self.creds = creds or KRXCredentials.from_env()
        self.timeout = timeout
        self.session = requests.Session()
        self.session.headers.update(DEFAULT_HEADERS)
        self._logged_in = False

    def _request_with_retry(
        self, method: str, url: str, max_retries: int = 3, backoff: float = 1.5, **kwargs: Any
    ) -> requests.Response:
        last_exc: Optional[Exception] = None
        for attempt in range(1, max_retries + 1):
            try:
                resp = self.session.request(method, url, timeout=self.timeout, **kwargs)
                if resp.status_code == 200 or resp.status_code not in (429, 500, 502, 503, 504):
                    return resp
                logger.warning("KRX HTTP %s on %s (attempt %d/%d)", resp.status_code, url, attempt, max_retries)
            except requests.RequestException as exc:
                last_exc = exc
                logger.warning("KRX network error on %s (attempt %d/%d): %s", url, attempt, max_retries, exc)
            time.sleep(backoff * attempt)
        if last_exc:
            raise KRXClientError(f"KRX request failed: {last_exc}") from last_exc
        raise KRXClientError(f"KRX request failed for {url}")

    def fetch_etf_daily_openapi(self, yyyymmdd: str) -> List[Dict[str, Any]]:
        if not self.creds.api_key:
            return []
        headers = {**DEFAULT_HEADERS, "AUTH_KEY": self.creds.api_key}
        resp = self._request_with_retry("GET", OPENAPI_ETF_URL, headers=headers, params={"basDd": yyyymmdd})
        if resp.status_code != 200:
            raise KRXClientError(f"KRX Open API HTTP {resp.status_code}: {resp.text[:200]}")
        try:
            payload = resp.json()
        except ValueError as exc:
            # Gateway/error pages come back as HTML with HTTP 200.
            raise KRXClientError(
                f"KRX Open API returned non-JSON response (HTTP {resp.status_code}): {resp.text[:160]}"
            ) from exc
        rows = payload.get("OutBlock_1", []) if isinstance(payload, dict) else []
        return [self._normalize_etf_row(r, source="krx_openapi") for r in rows] if isinstance(rows, list) else []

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

    def post_krx_bld(self, bld: str, params: Dict[str, Any]) -> Dict[str, Any]:
        if not self._logged_in and self.creds.login_id and self.creds.login_pw:
            self.login_data_krx()
        form = {"bld": bld, "locale": "ko_KR", **params}
        headers = {
            "Referer": KRX_REFERER,
            "Origin": "https://data.krx.co.kr",
            "X-Requested-With": "XMLHttpRequest",
        }
        resp = self._request_with_retry("POST", KRX_DATA_JSON_URL, data=form, headers=headers)
        text = resp.text.strip()
        if resp.status_code != 200 or text == "LOGOUT":
            raise KRXClientError(f"KRX BLD {bld} rejected (HTTP {resp.status_code}, body={text[:120]})")
        return resp.json()

    def fetch_etf_daily_mdc(self, yyyymmdd: str) -> List[Dict[str, Any]]:
        data = self.post_krx_bld(
            "dbms/MDC/STAT/standard/MDCSTAT04301",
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
        data = self.post_krx_bld("dbms/MDC/STAT/standard/MDCSTAT04601", {"csvxls_isNo": "false"})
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
            "dbms/MDC/STAT/standard/MDCSTAT04401",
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

    def fetch_etf_retail_net_flow(
        self, yyyymmdd: str, etf_tickers: Optional[set] = None
    ) -> List[Dict[str, Any]]:
        data = self.post_krx_bld(
            "dbms/MDC/STAT/standard/MDCSTAT02401",
            {
                "mktId": "STK", "invstTpCd": "8000",
                "strtDd": yyyymmdd, "endDd": yyyymmdd,
                "share": "1", "money": "1", "csvxls_isNo": "false", "etf": "EF",
            },
        )
        results: List[Dict[str, Any]] = []
        tick = etf_tickers or set()
        codes = [str(r.get("ISU_SRT_CD", "")).strip() for r in data.get("output", [])]
        logger.info("DIAG retail rows=%d etf_match=%d etf_tickers=%d", len(codes), sum(1 for c in codes if c in tick), len(tick))
        variants = [
            ("stk+etfEF", {"mktId": "STK", "invstTpCd": "8000", "strtDd": yyyymmdd, "endDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false", "etf": "EF"}),
            ("stk+etfGubun", {"mktId": "STK", "invstTpCd": "8000", "strtDd": yyyymmdd, "endDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false", "etfGubun": "ETF"}),
            ("mktId_ETF", {"mktId": "ETF", "invstTpCd": "8000", "strtDd": yyyymmdd, "endDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false"}),
            ("ALL+etfEF", {"mktId": "ALL", "invstTpCd": "8000", "strtDd": yyyymmdd, "endDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false", "etf": "EF"}),
            ("trdDd+etfEF", {"mktId": "STK", "invstTpCd": "8000", "trdDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false", "etf": "EF"}),
        ]
        for nm, p in variants:
            try:
                out = self.post_krx_bld("dbms/MDC/STAT/standard/MDCSTAT02401", p).get("output", [])
                cs = [str(r.get("ISU_SRT_CD", "")).strip() for r in out]
                logger.info("DIAGV %s rows=%d etf_match=%d first=%s", nm, len(cs), sum(1 for c in cs if c in tick), cs[:4])
            except Exception as exc:
                logger.info("DIAGV %s failed: %s", nm, exc)
        for row in data.get("output", []):
            ticker = str(row.get("ISU_SRT_CD", "")).strip()
            if not ticker or (etf_tickers is not None and ticker not in etf_tickers):
                continue
            sell_vol = parse_int(row.get("ASK_TRDVOL"), 0) or 0
            buy_vol = parse_int(row.get("BID_TRDVOL"), 0) or 0
            net_vol = parse_int(row.get("NETBID_TRDVOL"))
            sell_val = parse_int(row.get("ASK_TRDVAL"), 0) or 0
            buy_val = parse_int(row.get("BID_TRDVAL"), 0) or 0
            net_val = parse_int(row.get("NETBID_TRDVAL"))

            net_vol = (buy_vol - sell_vol) if net_vol is None else net_vol
            net_val = (buy_val - sell_val) if net_val is None else net_val
            if net_val != (buy_val - sell_val):
                raise KRXClientError(f"Accounting mismatch for {ticker}: {net_val} != {buy_val} - {sell_val}")

            results.append({
                "ticker": ticker,
                "name": str(row.get("ISU_NM") or row.get("ISU_ABBRV") or "").strip(),
                "sell_volume": sell_vol, "buy_volume": buy_vol, "net_volume": net_vol,
                "sell_value": sell_val, "buy_value": buy_val, "net_value": net_val,
            })
        return results

    def fetch_etf_aggregate_retail_flow(self, yyyymmdd: str) -> Optional[Dict[str, int]]:
        """
        Fetch KRX official ETF-wide aggregate investor trading value (MDCSTAT04901)
        to double-check the sum of per-ETF retail net flows.
        """
        data = self.post_krx_bld(
            "dbms/MDC/STAT/standard/MDCSTAT04901",
            {"strtDd": yyyymmdd, "endDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false"},
        )
        for row in data.get("output", []):
            inv_nm = str(row.get("INVST_TP_NM", "")).strip()
            if inv_nm == "개인":
                sell_v = parse_int(row.get("ASK_TRDVAL"), 0) or 0
                buy_v = parse_int(row.get("BID_TRDVAL"), 0) or 0
                net_v = parse_int(row.get("NETBID_TRDVAL"))
                net_v = (buy_v - sell_v) if net_v is None else net_v
                logger.info("DIAG agg base person net=%s buy=%s sell=%s", net_v, buy_v, sell_v)
                agg_variants = [
                    ("trdDd", {"trdDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false"}),
                    ("trdDd+etfEF", {"trdDd": yyyymmdd, "share": "1", "money": "1", "csvxls_isNo": "false", "etf": "EF"}),
                    ("trdDd+STK", {"trdDd": yyyymmdd, "mktId": "STK", "share": "1", "money": "1", "csvxls_isNo": "false", "etf": "EF"}),
                ]
                for nm, p in agg_variants:
                    try:
                        out = self.post_krx_bld("dbms/MDC/STAT/standard/MDCSTAT04901", p).get("output", [])
                        per = [r for r in out if str(r.get("INVST_TP_NM", "")).strip() == "개인"]
                        logger.info("DIAGA %s rows=%d person=%s", nm, len(out), str(per[:1])[:300])
                    except Exception as exc:
                        logger.info("DIAGA %s failed: %s", nm, exc)
                return {"buy_value": buy_v, "sell_value": sell_v, "net_value": net_v}
        return None

    def resolve_trading_day(
        self, target: date, max_lookback_days: int = 14
    ) -> tuple[str, List[Dict[str, Any]]]:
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
