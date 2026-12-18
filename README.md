# KR ETF Board (깃허브 기반 국내 ETF 데일리 & 신규상장 보드)

GitHub Actions + GitHub Pages를 활용해 **매일 자동 갱신**되는 국내 ETF 전문 대시보드입니다.  
수치 오류를 원천 차단하기 위해 **KRX 공식 API · KRX 정보데이터시스템 · OpenDART 공식 공시**만 사용하며, 커밋 전 자동 데이터 무결성 검증 게이트(`scripts/validate_data.py`)를 통과한 데이터만 배포합니다.

---

## 주요 기능

1. **신규상장 ETF 3단계 트래킹 (`new_etf_tracker.yml`)**
   - **1단계 · 표준코드 발급**: `KR7...` 표준코드 발급 감지 (`@NewETFKR` 연동)
   - **2단계 · DART 일괄신고서**: 금융감독원 OpenDART API (`pblntf_ty=G` 펀드공시) 자동 수집
   - **3단계 · KRX 신규상장 보도자료**: 금요일 오후 `open.krx.co.kr` (OPN05000000) ETF 신규상장 공지 자동 정리
   - 보도자료는 주 1회(금요일)만 나오므로 **월~목에는 직전 금요일 배치를 그대로 유지**하고, 각 단계 헤더에 `기준일 · 확인시각`을 표시한다(예: `지난 금요일(11/27) 발표 유지`). 새 수집이 모두 실패하면 직전 정상 JSON의 3단계를 보존한다.
2. **개인 순매수 / 순매도 TOP 20 (`daily_etf_board.yml`)**
   - **당일 · 1주일 · 한달 · 1년 · YTD** 기간 전환 (기간별 `top_buy`/`top_sell`/1배수 랭킹)
   - 평일 **15:40 KST** (장 마감 직후 잠정치) + **18:15 KST** (KRX 투자자별 확정치 재갱신)
   - 당일: `MDCSTAT04801`(ETF 전체 투자자별, 시장 합계) + `MDCSTAT04901`(ETF 개별종목, `isuCd=ISIN`) 공식 조회
   - 기간(1주일·한달·1년·YTD): `MDCSTAT04901` **기간합계**(`strtDd~endDd`, 종목당 1회)가 오면 그 공식값을, 오지 않으면 **네이버 금융 일별 개인순매수(주수 × 당일 종가)** 를 창 안의 **모든 영업일**에 대해 누적한 추정치를 쓴다. 러너에서는 당일 배치 뒤 KRX 세션이 막혀 기간 조회가 매번 실패하므로 실제로는 네이버 합산이 기본 경로다.
   - 네이버 `trend` API는 `page` 파라미터를 무시하고 항상 최신 50행만 준다 → **`bizdate` 커서**로 히스토리를 끝고 내려가며(1년치 5페이지), 같은 날짜는 한 번만 더한다. 예전에는 page 1~7을 돌려 같은 50영업일을 7번 합산해 기간 값이 정확히 7배로 부풀었고, 1년·YTD는 둘 다 그 50영업일만 반영돼 같은 값이 됐다(수정).
   - 순위 모집단: 1주일·한달은 **당일 거래된 전종목**, 1년·YTD는 거래대금 상위 300 + 설정액 상위 150 + 한달 순매수 상위 100 후보. 모집단·영업일수는 `coverage.scope`/`coverage.ranked`/`market_summary.period_trading_days`에 남고 화면에 그대로 표기된다.
   - **개인 순매수 기준**: 개인 순매수 거래대금(원) = 개인 매수대금 − 개인 매도대금(주수 아님). 기간 창은 달력 기준(1주일=7일 전, 한달=1개월 전 같은 날, 1년=1년 전 같은 날, YTD=1월 1일)이고 양끝을 포함한다.
   - **기간 탭의 수익률 배지 = 그 기간 수익률**: 표의 종목별 `return_pct`는 `returns[pkey]`에서 계산한 **기간 수익률(종목별)** 을 그대로 쓰고, 기간 수익률이 없는 종목(기간 시작 후 상장·이상치 제외 등)은 당일 등락률을 대신 붙이지 않고 `수익률 -`로 표시한다. 블록마다 `return_basis`(기준일·방식·`matches_returns_tab`)를 남겨 기간별 수익률 탭과 같은 기준임을 확인할 수 있다(schema 2.5.0).
   - 당일 `거래대금 > 0` 종목만 조회해 요청 수를 줄이고, 요청 간 지터/백오프로 KRX 차단을 방지
   - `순매수 = 매수 - 매도` 회계 항등식·단조 정렬·종목합 vs `MDCSTAT04801` 전체합계 교차검증을 커밋 전에 검사(추정치가 섞인 날은 합계 검증을 참고용으로 돌리고 공식/추정 건수를 함께 남긴다)
3. **기간별 수익률 상위 / 하위 TOP 20**
   - **당일(1D) · 1주일(1W) · 1개월(1M) · 3개월(3M) · 6개월(6M) · 1년(1Y) · YTD** 전환 (기본 선택: 1주일)
   - **레버리지 / 인버스 제외(1배수만 보기)** 토글 기본 지원
   - 기간 시작일 이후 신규상장된 ETF 자동 제외 + 액면분할/병합 이상치 자동 차단
   - 각 표는 기본 10위까지 보여주고 **더보기**로 11~20위를 펼친다
   - **종목 상세 시트**: 표의 종목명을 누르면 그 종목이 보드에 나온 기록(기간별 수익률·개인 순매수·순위·당일 거래대금)을 한 화면에 모아 보여주고, `📋 이 종목 요약 복사`와 네이버 금융 링크를 함께 띄운다. 보드가 담는 범위는 각 기간 TOP20이므로 그 밖의 값은 `-`(TOP20 밖)로 둔다.
   - **주요 구성종목 TOP 7 (편입 비중 %)**: 상세 시트 상단에 한국투자신탁운용 「투자플러스 TO+」(`to-plus.co.kr`) 공시 기준 구성종목 상위 7개와 비중 막대를 붙이고, `TO+에서 전체 구성종목 보기` 링크(상품 상세 `https://to-plus.co.kr/discover/etf/product/{TO+코드}`)를 제공한다. 데이터는 `daily_board.json`의 `etf_holdings` 블록으로 정적 서빙된다(아래 참고).
   - **모바일 카드형 표**: 휴대폰·미니앱 iframe처럼 폭이 좁은 화면(30rem 이하, 컨테이너 쿼리)에서는 TOP20 표가 가로 스크롤 없는 카드형으로 자동 전환된다.
   - `📋 요약 복사`는 시장 합계 · 개인 순매수/순매도 TOP5 · 수익률 상위/하위 TOP5를 한 번에 복사한다(레버리지·인버스 제외 토글·검색 필터가 그대로 반영).
   - **엑셀 받기 (2시트)**: 버튼 한 번으로 `.xlsx` 파일 하나에 시트 2개가 내려간다 — 시트1 `개인수급`(개인 순매수 TOP 10 표 + 개인 순매도 TOP 10 표), 시트2 `수익률`(수익률 상위 TOP 10 표 + 수익률 하위 TOP 10 표). 두 시트 모두 **`순번`·`종목명`·`수익률`·`순매수(억)` 4컬럼**만 담는다(티커·거래대금 제외). 어떤 탭(`한눈에 보기`·`개인 수급 TOP 20`·`기간별 수익률 TOP 20`)에서 눌러도 두 시트가 항상 함께 들어간다.
     - **상위·하위 표를 붙이지 않고 분리**: 시트마다 `소제목 행`(예: `개인 순매수 TOP 10 (주간)`, A:D 병합) → `헤더 행` → `데이터 10행`(순번 1~10) → `빈 행 2줄` → `소제목 행`(예: `개인 순매도 TOP 10 (주간)`) → `헤더 행` → `데이터 10행` 순서로 놓는다(A1:D26). 소제목 행 높이 22, 헤더 행 높이 18.
     - **자동필터는 시트당 1개만** 걸 수 있어 각 시트의 첫 번째 표(상위 TOP 10, `A2:D12`)에만 건다 — 엑셀에서 열 때 복구 경고가 나지 않는다(openpyxl로 autoFilter 1개·mergeCell·서식 검증).
     - **기간 기본값은 주간(1주일)** — 개인수급 표·수익률 표 모두 1주일 기준으로 먼저 열린다. 화면에서 다른 기간을 고르면 그 기간으로 내보내고, 그 기간 데이터가 아직 없으면 주간(`1W`)으로 대체한다. 파일명에 기준 기간이 붙는다(예: `kr_etf_board_2026-12-14_주간.xlsx`, 두 표의 기간이 다르면 `수급한달_수익률YTD`).
     - `레버리지·인버스 제외(1배수)` 토글은 내보내기에도 그대로 반영한다. 수익률 시트의 `순매수(억)` 칸은 같은 기간 개인수급 상·하위 20에 오른 종목만 값이 있고, 그 밖의 종목은 빈 칸으로 둔다(다른 기간 수치로 채우지 않는다).
     - 생성은 SheetJS로 브라우저에서 바로 한다 — `docs/vendor/xlsx.full.min.js`를 버튼을 누를 때만 불러오고, 그 파일이 없을 때만 CDN(`cdn.sheetjs.com`)을 본다. 화면 표 UI와 `표 복사` 형식은 종전과 동일하다.

### 주요 구성종목 TOP 7 — TO+ 연동 방식
- 출처: 한국투자신탁운용 「투자플러스 TO+」 공개 API — `GET https://to-plus.co.kr/api/v1/etf/{TO+코드}/holdings/preview?limit=7` (종목명·편입비중·기준일).
- 브라우저에서 직접 호출할 수 없다: TO+ API 응답에 `Access-Control-Allow-Origin` 헤더가 없어 GitHub Pages 오리진에서 CORS로 막힌다(프리플라이트 403). 그래서 **수집은 파이프라인(`scripts/fetch_holdings.py`)이 맡고 결과를 `daily_board.json`의 `etf_holdings` 블록으로 함께 내려보낸다.** 별도 데이터 파일이 없어 기존 워크플로우(`git add docs/data/daily_board.json`)만으로 자동 커밋·배포된다.
- 단축코드 → TO+ 코드 매핑: TO+ 검색 API(`/api/v1/search/etf?page=&size=`)가 내려주는 1,193종목 카탈로그와 KRX 종목명을 정규화(공백·`증권상장지수투자신탁` 제거)해 매칭한다(현재 1,193/1,194, 미매칭은 `ACE 러시아MSCI(합성)` 등 거래정지·상폐 종목). 매칭된 TO+ 코드는 `items[ticker].c`에 남아 상품 상세 링크로 쓰인다.
- 갱신: 매 실행마다 대표 종목으로 기준일만 확인하고, 직전 블록과 기준일이 같으면 전체 크롤(1,193회)을 건너뛰고 이전 값을 재사용한다 → 실제 전체 수집은 하루 1회(약 2~3분, 동시 6). 전체 크롤에는 12분 시간 예산(`TO_HOLDINGS_MAX_SECONDS`)이 걸려 있어 TO+가 느리거나 일부를 막아도 파이프라인을 붙잡지 않는다(미수집 종목은 직전 회차 값을 이월하고 `status: PARTIAL_CRAWL`). TO+ 카탈로그/수집이 통째로 실패하면 직전 블록을 그대로 유지하고 보드 생성은 계속한다.
- `etf_holdings` 구조: `{source, as_of, fetched_at_kst, matched_count, unmatched[], items{ticker:{c:TO+코드, d:기준일, n:전체 종목수, h:[[종목명, 비중%], …7]}}}`. 선물 매도 노출이 있는 인버스·레버리지 ETF는 비중이 음수로 나오고, 화면에 `음수 비중은 선물 매도(숏) 노출`이라고 밝힌다.

### 섹션별 기준 시각
`daily_board.json`의 `section_timestamps`에 개인수급(`retail_flow`)·수익률(`returns`) 블록의 기준일과 수집 시각이 들어가고, 화면 상단에 `기준일 · 수집시각 · 15:40 잠정/18:15 확정/환산 포함` 형태로 표시된다. 전일 수급을 이월한 날은 `당일 집계 전 · 전일 수급 표시`로 명시한다.

---

## 수치 정확성 보장 원칙 (Zero-Error Guardrails)

| 검증 항목 | 적용 방식 |
| :--- | :--- |
| **KRX 2026년 로그인 정책 대응** | 2026년 2월 변경된 `data.krx.co.kr` 세션 인증(`MDCCOMS001D1.cmd` + `CD011` 중복 로그인 처리) 기본 내장 |
| **공식 API 우선 사용** | KRX Open API (`etf_bydd_trd`) 및 `MDCSTAT04401`(거래소 수정등락률) 우선 활용 |
| **15:40 잠정 + 18:15 확정 2회 갱신** | KRX 투자자별 매매실적 최종 확정 시점(18:00 이후)에 자동 덮어쓰기 |
| **상장일 미만 종목 제외** | `MDCSTAT04601` 상장일(`LIST_DD`) 기준으로 기간 시작일 이후 상장 종목을 기간 수익률 랭킹에서 제외 |
| **휴장일 자동 롤백** | 공휴일·주말에는 직전 영업일을 자동 탐색하며, 비정상 응답 시 기존 정상 JSON을 절대 덮어쓰지 않음 |
| **커밋 전 CI 검증 게이트** | `validate_data.py`에서 스키마, `NaN/Inf`, 항등식, 정렬 순서를 검증하고 실패 시 배포 중단 |

---

## 5분 배포 가이드 (GitHub Pages + Actions)

### 1. 저장소 생성 및 업로드
```bash
git init
git add .
git commit -m "feat: initial KR ETF Board"
git branch -M main
git remote add origin https://github.com/<YOUR_ID>/kr-etf-board.git
git push -u origin main
```

### 2. GitHub Secrets 등록 (`Settings → Secrets and variables → Actions`)
| Secret 이름 | 발급처 / 용도 | 필수 여부 |
| :--- | :--- | :--- |
| `KRX_API_KEY` | [KRX Open API](https://openapi.krx.co.kr/) 회원가입 후 `ETF 일별매매정보(etf_bydd_trd)` 신청 | 권장 (시세·NAV 공식 API) |
| `KRX_LOGIN_ID` | [KRX 정보데이터시스템](https://data.krx.co.kr/) 계정 아이디 | **필수** (개인 순매수·기간 등락률) |
| `KRX_LOGIN_PW` | KRX 정보데이터시스템 계정 비밀번호 | **필수** |
| `DART_API_KEY` | [OpenDART](https://opendart.fss.or.kr/) 무료 인증키 | 권장 (미설정 시 `@NewETFKR` 기준 수집) |

### 3. GitHub Pages 활성화
1. 저장소 **Settings → Pages** 이동
2. **Source**: `Deploy from a branch`
3. **Branch**: `main` / 폴더: `/docs` 선택 후 **Save**
4. **Actions** 탭에서 `Daily ETF Board Update` 및 `New ETF Listing Pipeline Tracker` 워크플로우를 **Run workflow**로 1회 수동 실행하면 즉시 실데이터가 반영됩니다.

---

## 로컬 테스트 실행
```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
python scripts/validate_data.py --allow-sample
```

---

## UI 검증 하네스 (`scripts/verify_board.py`)

화면을 고친 뒤 "정말 멀쩡한가"를 한 명령으로 확인한다. 서버를 띄우고, 데스크톱(1440x900)·모바일(390x844)에서 탭·기간·검색·엑셀을 눌러 보고, 콘솔 오류·가로 스크롤·하단 독을 검사한 뒤 스크린샷과 `report.json`을 남긴다.

```bash
pip install -r requirements-verify.txt
python3 -m playwright install --with-deps chromium   # 최초 1회(브라우저 바이너리)
python3 scripts/verify_board.py                      # 전부 통과하면 종료 코드 0
python3 scripts/verify_board.py --port 8123 --out /tmp/verify --timeout 45 --json-only
```

| 검사 | 통과 기준 |
|---|---|
| 콘솔 오류 / 페이지 오류 / HTTP 4xx·5xx | 각 0건 |
| 가로 스크롤 | `document.scrollWidth == clientWidth` (데스크톱·모바일 모두) |
| 하단 독 | `#pickle-bottom-dock .pdk-i` 8칸, `position: fixed`, 현재 탭(ETF 개인순매수) 표시, 본문 하단 여백 ≥ 독 높이, 하단 콘텐츠와 겹치지 않음 |
| 표 데이터 | 개인수급·수익률 표 행 > 0, 기준일 표시 |
| 탭 전환 | 한눈에 보기 / 개인 수급 / 기간별 수익률, 기간 탭(1개월) 전환 시 제목·조회창 갱신, 개인수급 한달 누적 합계 표시 |
| 전종목 검색 | `KODEX` 입력 시 매칭 문구 표시 + 표가 필터됨 |
| 엑셀 받기 | 실제 `.xlsx` 내려받기(2시트 `개인수급`·`수익률`) |

- 결과물: `downloads/verify-kr-etf-board/` 의 스크린샷 PNG(데스크톱/모바일 × 상단·표·하단 등)와 `report.json`(검사 목록·지표·환경 메모).
- 종료 코드: `0` 전부 통과 / `1` 실패한 검사 있음 / `2` 실행 환경 문제(playwright·브라우저 없음).
- 이 워크스페이스에서는 `.local/chromelibs`(libnspr4 등)와 `.cache/ms-playwright`를 스크립트가 스스로 찾아 `LD_LIBRARY_PATH`·`PLAYWRIGHT_BROWSERS_PATH`를 채운다. 다른 환경(CI)에서는 위 두 설치 명령만 먼저 실행하면 같은 명령이 그대로 돈다.
- 워크플로 파일은 GitHub App 권한(`workflows`)이 없어 커밋하지 않는다. CI에 붙이려면 `daily_etf_board.yml` 뒤에 위 설치 두 줄 + `python3 scripts/verify_board.py --json-only` 단계를 사람이 추가한다.
