"""PM 채용공고 뉴스레터 에이전트 (2장 프로젝트)

독자: 취업을 준비하는 웹·앱 서비스 기획자(PM). 매일 저녁 지원할 만한 공고를 보낸다.

START → collect → select → report(×기사 수) → verify → publish → END
         ① 수집     ② 선별     ③ 작성             ④ 검수     ⑤ 발행

실행:
    python newsletter.py            # DRY_RUN=1 (기본): 보내지 않고 카드만 출력
    DRY_RUN=0 python newsletter.py  # 실제로 텔레그램에 보냄

환경 변수 (.env 파일에 적어도 됨):
    OPENAI_API_KEY       필수 (선별·작성·검수)
    TELEGRAM_BOT_TOKEN   DRY_RUN=0일 때 필수 (@BotFather에서 발급)
    TELEGRAM_CHAT_ID     DRY_RUN=0일 때 필수 (받을 사람의 채팅 ID)
    OPENAI_MODEL         기본 gpt-4.1-mini
    HOURS                기본 24 (사람인 최근 몇 시간 공고)
    SARAMIN_ACCESS_KEY   있으면 사람인도 수집 (없으면 건너뜀)
"""

import html
import json
import operator
import os
import re
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from typing import Literal, Annotated, TypedDict

import requests
from pydantic import BaseModel, Field
from langgraph.graph import END, START, StateGraph
from langgraph.types import Send

try:  # .env가 있으면 읽는다 (없어도 됨)
    from dotenv import load_dotenv

    load_dotenv()
except ImportError:
    pass

# ───────────────────────── 설정 (모두 "결정"한 값) ─────────────────────────
MODEL = os.getenv("OPENAI_MODEL", "gpt-4.1-mini")
HOURS = int(os.getenv("HOURS", "24"))           # 사람인: 최근 몇 시간 안에 올라온 공고
DRY_RUN = os.getenv("DRY_RUN", "1") != "0"      # 기본은 보내지 않는다

PICK_N = 5            # 최종 몇 건
MAX_PER_COMPANY = 2   # 한 회사는 최대 2건 (쿠팡 쏠림 방지)
MIN_FIT = 6           # 적합도(0~10) 이 점수 미만은 탈락
READER_YEARS = (5, 6) # 독자 경력: 5~6년차
MIN_SUMMARY = 60      # 받은 공고 내용이 이보다 짧으면 브리핑하지 않는다
DESC_MAX = 6000     # 공고 본문은 앞 6000자만 (회사 소개가 길어도 자격요건까지 들어오도록)
TIMEOUT = 15
UA = {"User-Agent": "Mozilla/5.0 (pm-job-newsletter; study project)"}
KST = timezone(timedelta(hours=9))

# 독자: 취업을 준비하는 웹·앱 PM·서비스 기획자
# 수집 단계에서는 "PM·서비스 기획일 수도 있는" 공고를 넓게 잡고, 진짜 해당 직무인지는 ② 선별에서 판단한다.
PM_TITLE = re.compile(r"기획|프로덕트|(product|service|ux)\s*(manager|owner|designer|planner|planning)|\bP[MO]\b", re.I)
KOREA = re.compile(r"seoul|korea|서울|판교|성남|경기|한국", re.I)

# 소스 ① Greenhouse 공개 채용 API (키 불필요). (보드 이름, 표시할 회사명)
GREENHOUSE_BOARDS = [
    ("coupang", "쿠팡"),
    ("daangn", "당근"),
    ("krafton", "크래프톤"),
    ("sendbird", "센드버드"),
    ("moloco", "몰로코"),
]
GREENHOUSE_API = "https://boards-api.greenhouse.io/v1/boards/{board}/jobs?content=true"

# 소스 ② 사람인 Open API (SARAMIN_ACCESS_KEY 필요, 하루 500회 제한)
SARAMIN_API = "https://oapi.saramin.co.kr/job-search"
SARAMIN_KEYWORDS = ["서비스기획", "웹기획", "앱기획", "프로덕트 매니저", "PM"]  # 검색어마다 1회 호출

# 이미 보낸 공고 기록 (같은 공고를 매일 다시 보내지 않으려고)
SENT_FILE = os.getenv("SENT_FILE", "sent_ids.json")


# ───────────────────────── State ─────────────────────────
class Article(TypedDict):  # 공고 한 건의 모양 (소스가 달라도 이 칸들)
    id: str          # "소스:원래ID" (이미 보낸 공고 확인용)
    title: str
    company: str
    location: str
    url: str
    source: str      # Greenhouse / 사람인 / 원티드
    at: str          # 게시 시각 ISO (UTC)
    deadline: str    # 마감일 ISO 또는 "" (상시채용·미기재)
    experience: str  # 경력 조건 (소스가 준 값 그대로, 없으면 "")
    summary: str     # 받은 공고 내용 (브리핑은 이것보다 많이 말할 수 없다)


class Draft(TypedDict):
    item: Article
    headline: str        # 카드 제목
    summary: str         # 한 줄 소개 (어떤 서비스의 어떤 PM인지)
    must: list[str]      # 핵심 자격 (연차·필수 경험)
    nice: list[str]      # 우대사항
    why: str             # 💡 5~6년차에게 의미 (인사이트)
    evidence: list[str]  # 위 내용의 근거가 된 공고 원문 구절 (④ 검수에서 대조)


class State(TypedDict, total=False):
    hours: int
    collected: list[Article]                       # collect → select (덮어쓰기)
    picked: list[Article]                          # select → report (덮어쓰기)
    drafted: Annotated[list[Draft], operator.add]  # report ×N → verify (이어 붙이기)
    verified: list[Draft]                          # verify → publish (덮어쓰기)
    log: Annotated[list[str], operator.add]        # 모든 노드가 한 줄씩


# ───────────────────────── 공용 도구 ─────────────────────────
_client = None


def llm(system: str, user: str, schema: type[BaseModel]):
    """구조화된 출력으로 LLM을 부른다. 칸의 모양만 보장, 내용은 보장 안 함."""
    global _client
    if _client is None:
        from openai import OpenAI

        _client = OpenAI()
    resp = _client.responses.parse(
        model=MODEL,
        input=[{"role": "system", "content": system}, {"role": "user", "content": user}],
        text_format=schema,
    )
    return resp.output_parsed


def clean(text: str) -> str:
    """HTML 태그를 줄바꿈으로 바꾸고 공백을 정리한다 (자격요건 목록 구분이 살아 있게)."""
    text = re.sub(r"<\s*(br|/p|/li|/h\d|/div)\s*/?>", "\n", text or "", flags=re.I)
    text = re.sub(r"<[^>]+>", " ", text)
    text = html.unescape(text).replace("\xa0", " ")
    text = re.sub(r"[ \t]+", " ", text)
    return re.sub(r"\s*\n\s*", "\n", text).strip()


def to_utc_iso(value) -> str:
    """ISO 문자열이나 유닉스 시각을 UTC ISO로. 못 읽으면 ""."""
    if value in (None, ""):
        return ""
    try:
        if isinstance(value, (int, float)) or str(value).isdigit():
            dt = datetime.fromtimestamp(int(value), tz=timezone.utc)
        else:
            dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=KST)  # 시간대 없는 한국 사이트 날짜
        return dt.astimezone(timezone.utc).isoformat()
    except (ValueError, OSError):
        return ""


def hangul_ratio(text: str) -> float:
    letters = [c for c in text if c.isalpha()]
    if not letters:
        return 0.0
    return sum("가" <= c <= "힣" for c in letters) / len(letters)


def load_sent() -> set[str]:
    try:
        with open(SENT_FILE, encoding="utf-8") as f:
            return set(json.load(f))
    except (FileNotFoundError, json.JSONDecodeError):
        return set()


# ───────────────────────── ① 수집 ─────────────────────────
def fetch_greenhouse() -> tuple[list[Article], list[str], dict]:
    """회사 보드마다 공고 전체를 받아 '한국 근무 + PM 후보 제목'만 남긴다.
    Greenhouse는 열려 있는 공고만 주므로 시간으로 자르지 않고, 이미 보낸 공고만 나중에 뺀다."""
    items, failed, seen_total = [], [], {}
    for board, name in GREENHOUSE_BOARDS:
        try:
            r = requests.get(GREENHOUSE_API.format(board=board), headers=UA, timeout=TIMEOUT)
            r.raise_for_status()
            jobs = r.json()["jobs"]
        except Exception:
            failed.append(f"Greenhouse/{board}")  # 한 회사가 죽어도 나머지는 계속
            continue
        seen_total[name] = len(jobs)
        for j in jobs:
            loc = (j.get("location") or {}).get("name", "")
            if not (PM_TITLE.search(j["title"]) and KOREA.search(loc)):
                continue
            meta = {m["name"]: m["value"] for m in j.get("metadata") or [] if m.get("value") not in (None, "")}
            items.append(Article(
                id=f"gh:{j['id']}", title=clean(j["title"]), company=name, location=loc,
                url=j["absolute_url"], source="Greenhouse",
                at=to_utc_iso(j.get("first_published") or j.get("updated_at")),
                deadline=to_utc_iso(j.get("application_deadline") or meta.get("Valid Through")),
                experience=str(meta.get("Prior Experience", "")),
                summary=clean(html.unescape(j.get("content", "")))[:DESC_MAX],  # content는 두 번 이스케이프돼 있다
            ))
    return items, failed, seen_total


def fetch_saramin(since: datetime) -> tuple[list[Article], str]:
    """사람인 Open API. 키가 없으면 건너뛴다 (승인 전에도 나머지는 돌아가게)."""
    key = os.getenv("SARAMIN_ACCESS_KEY")
    if not key:
        return [], "키 없음"
    items = []
    for kw in SARAMIN_KEYWORDS:
        params = {"access-key": key, "keywords": kw, "count": 110, "sort": "pd",
                  "published_min": int(since.timestamp()), "sr": "directhire",  # 헤드헌팅·파견 제외
                  "fields": "posting-date expiration-date"}
        r = requests.get(SARAMIN_API, params=params, headers={**UA, "Accept": "application/json"},
                         timeout=TIMEOUT)
        r.raise_for_status()
        for j in r.json().get("jobs", {}).get("job", []):
            pos = j.get("position", {})
            exp_close = j.get("close-type", {}).get("name", "")
            parts = [f"직무: {pos.get('job-code', {}).get('name', '')}",
                     f"경력: {pos.get('experience-level', {}).get('name', '')}",
                     f"학력: {pos.get('required-education-level', {}).get('name', '')}",
                     f"근무형태: {pos.get('job-type', {}).get('name', '')}",
                     f"연봉: {j.get('salary', {}).get('name', '')}",
                     f"키워드: {j.get('keyword', '')}",
                     f"마감 방식: {exp_close}"]
            items.append(Article(
                id=f"saramin:{j['id']}", title=clean(pos.get("title", "")),
                company=clean(j.get("company", {}).get("detail", {}).get("name", "")),
                location=clean(pos.get("location", {}).get("name", "")),
                url=j.get("url", ""), source="사람인",
                at=to_utc_iso(j.get("posting-timestamp") or j.get("posting-date")),
                deadline=to_utc_iso(j.get("expiration-timestamp") or j.get("expiration-date")),
                experience=pos.get("experience-level", {}).get("name", ""),
                summary="\n".join(p for p in parts if not p.endswith(": ")),
            ))
    return items, ""


def fetch_wanted() -> tuple[list[Article], str]:
    """원티드 OpenAPI: 파트너 승인 후 문서를 보고 채운다. 그 전엔 건너뛴다."""
    if not (os.getenv("WANTED_CLIENT_ID") and os.getenv("WANTED_CLIENT_SECRET")):
        return [], "키 없음"
    return [], "미구현 (승인 후 API 문서 확인 필요)"


def collect(s: State):
    hours = s.get("hours", HOURS)
    since = datetime.now(timezone.utc) - timedelta(hours=hours)
    notes = []

    items, failed, gh_total = fetch_greenhouse()
    try:
        sr, note = fetch_saramin(since)
        items += sr
        if note:
            notes.append(f"사람인 {note}")
    except Exception as e:
        failed.append(f"사람인({type(e).__name__})")  # API가 죽어도 나머지는 계속
    wt, note = fetch_wanted()
    items += wt
    if note:
        notes.append(f"원티드 {note}")

    # 같은 공고 합치기: 소스 ID → (회사, 제목) 순으로 본다 (사람인 검색어끼리 겹친다)
    sent = load_sent()
    seen, unique, already = set(), [], 0
    for it in sorted(items, key=lambda x: x["at"], reverse=True):
        key2 = (re.sub(r"\s+", "", it["company"]), re.sub(r"\s+", "", it["title"]).lower())
        if it["id"] in seen or key2 in seen:
            continue
        seen.update([it["id"], key2])
        if it["id"] in sent:
            already += 1
            continue
        unique.append(it)

    by_src = {}
    for it in unique:
        by_src[it["source"]] = by_src.get(it["source"], 0) + 1
    line = f"① 수집  PM·기획 후보 {len(unique)}건 · {by_src} · Greenhouse 전체 공고 {gh_total}"
    if already:
        line += f" · 이미 보낸 공고 제외 {already}건"
    if notes:
        line += f" · 건너뜀 {notes}"
    if failed:
        line += f" · 응답 없음 {failed}"
    return {"collected": unique, "log": [line]}


# ───────────────────────── ② 선별 (한 건씩 점수 매기기) ─────────────────────────
# 선별 기준 문장:
#   "웹·앱 서비스의 PM·PO 또는 서비스 기획 직무이고, 5~6년차 경력자가 지원할 수 있는
#    경력 조건(최소 요구 6년 이하, 상한이 있으면 5년 이상)인 공고를 적합도 순으로 고른다."
# 지원 자격은 공고끼리 비교하지 않아도 판단할 수 있어서 '한 건씩 점수 매기기'를 쓴다.
class JobScore(BaseModel):
    role_type: Literal["PM·PO", "서비스 기획", "해당 없음"] = Field(
        description="직무 구분. 웹·앱 서비스(디지털 프로덕트)의 PM·PO이거나 서비스 기획이면 그 값, 아니면 '해당 없음'")
    role_reason: str = Field(description="직무 판단 근거 한 줄")
    min_years: int | None = Field(description="요구 최소 경력(년). 신입·경력무관이면 0, 공고에 없으면 null")
    max_years: int | None = Field(description="요구 경력 상한(년). 없으면 null")
    years_evidence: str = Field(description="경력 조건이 적힌 원문 구절을 그대로 복사. 없으면 빈 문자열")
    fit: int = Field(description="5~6년차 웹·앱 PM·서비스 기획자가 지원하기에 맞는 정도 0~10 (직무가 아니면 0)")
    fit_reason: str = Field(description="적합도 근거 한 줄")


SELECT_SYSTEM = """너는 채용공고 큐레이터다. 독자는 웹·앱 서비스 기획 경력 5~6년차로 이직을 준비하는 PM·서비스 기획자다.
공고 하나를 읽고 칸을 채워라. 공고에 적힌 내용만 근거로 삼는다.
- 직무(role_type): 제목이 아니라 실제로 하는 일을 보고 정한다.
  · "PM·PO": 웹·앱 서비스(디지털 프로덕트)의 방향·로드맵·우선순위를 정하고 만드는 일.
  · "서비스 기획": 웹·앱이나 그 서비스를 움직이는 내부 시스템(어드민·백오피스 등)의 화면·기능·정책·이용 흐름을
    기획하는 일. 요구사항 정의, 화면 설계, 정책서 작성, 개발·디자인팀과의 협업이 주 업무면 여기에 해당한다.
    제목에 PM이 없고 서비스기획·웹기획·앱기획·시스템 기획이라고만 적혀 있어도 된다.
  · "해당 없음": 디지털 제품을 만들지 않는 일. 제목에 PM·기획이 있어도 사업·전략·재무·상품(MD)·마케팅·공연·HR 기획,
    운영·CS·물류 관리, 시설 프로젝트 관리, 디자이너는 여기에 해당한다.
  "PM·PO"와 "서비스 기획"은 똑같이 대우한다. 서비스 기획이라는 이유로 적합도를 낮추지 마라.
- 경력: 제목과 자격요건에서 요구 연차를 찾아라. 'N년 이상'이면 min_years=N.
  years_evidence에는 그 구절을 공고 원문에서 글자 그대로 복사한다 (요약하거나 번역하지 마라).
- 적합도: 직무가 맞고 요구 경력이 5~6년차와 잘 맞을수록 높게. 7년 이상·리드·Principal은 낮게, 인턴은 0."""



def norm_space(t: str) -> str:
    return re.sub(r"\s+", " ", t).strip()


def score_one(a: Article) -> dict:
    """공고 한 건을 채점하고, 코드로 확인할 수 있는 것은 코드로 확인한다."""
    text = f"제목: {a['title']}\n회사: {a['company']}\n경력(소스 제공): {a['experience'] or '없음'}\n\n{a['summary']}"
    sc = llm(SELECT_SYSTEM, text, JobScore)
    rec = {"id": a["id"], "company": a["company"], "title": a["title"], **sc.model_dump(), "check": ""}

    # ① 경력 근거가 원문에 정말 있는지 (LLM이 지어낸 연차를 막는다)
    ev = norm_space(sc.years_evidence)
    if ev and ev not in norm_space(a["title"] + " " + a["summary"]):
        rec["check"] = "경력 근거가 원문에 없음 → 제목에서 다시 읽음"
        rec["min_years"] = None
    # ② 제목에 '(N년 이상)'이 있으면 그게 가장 확실한 근거
    m = re.search(r"(\d{1,2})\s*년\s*이상", a["title"])
    if m and rec["min_years"] != int(m.group(1)):
        rec["check"] = (rec["check"] + " · " if rec["check"] else "") + f"제목 기준 {m.group(1)}년으로 고침"
        rec["min_years"] = int(m.group(1))
    return rec


def decide(rec: dict) -> str:
    """기준 문장을 코드로 옮긴 것. 통과면 "", 탈락이면 이유."""
    lo, hi = READER_YEARS
    if rec["role_type"] == "해당 없음":
        return f"직무 아님: {rec['role_reason']}"
    if rec["min_years"] is not None and rec["min_years"] > hi:
        return f"경력 초과: {rec['min_years']}년 이상 요구"
    if rec["max_years"] is not None and rec["max_years"] < lo:
        return f"경력 미달: 최대 {rec['max_years']}년"
    if rec["fit"] < MIN_FIT:
        return f"적합도 {rec['fit']} < {MIN_FIT}: {rec['fit_reason']}"
    return ""


def save_run(name: str, data) -> str:
    """실행 기록을 runs/에 남긴다 (REPORT.md의 근거 자료)."""
    os.makedirs("runs", exist_ok=True)
    path = os.path.join("runs", f"{datetime.now(KST):%Y%m%d-%H%M}-{name}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, ensure_ascii=False, indent=2)
    return path


def select(s: State):
    cands = s["collected"]
    if not cands:
        return {"picked": [], "log": ["② 선별  후보 0건 → 건너뜀"]}

    with ThreadPoolExecutor(max_workers=8) as ex:
        recs = list(ex.map(score_one, cands))

    by_id = {a["id"]: a for a in cands}
    passed, dropped = [], {}
    for r in recs:
        r["drop"] = decide(r)
        if r["drop"]:
            kind = r["drop"].split(":")[0].split(" ")[0]
            dropped[kind] = dropped.get(kind, 0) + 1
        else:
            passed.append(r)

    # 적합도 높은 순 → 같으면 최근 공고 먼저, 한 회사 최대 MAX_PER_COMPANY건
    passed.sort(key=lambda r: (r["fit"], by_id[r["id"]]["at"]), reverse=True)
    picked, per_co = [], {}
    capped = []
    for r in passed:
        if len(picked) == PICK_N:
            r["drop"] = "정원 초과 (적합도 순위 밖)"
        elif per_co.get(r["company"], 0) >= MAX_PER_COMPANY:
            r["drop"] = f"회사 상한: {r['company']} {MAX_PER_COMPANY}건 초과"
            capped.append(r)
        else:
            per_co[r["company"]] = per_co.get(r["company"], 0) + 1
            r["picked"] = True
            picked.append(by_id[r["id"]])
    # 다른 회사 후보가 모자라 정원이 비면, 상한에 걸렸던 공고로 채운다 (적합도 순)
    backfill = 0
    for r in capped:
        if len(picked) == PICK_N:
            break
        r["drop"], r["picked"] = "", True
        r["check"] = (r["check"] + " · " if r["check"] else "") + "정원이 비어 회사 상한 예외로 추가"
        picked.append(by_id[r["id"]])
        backfill += 1
    for r in passed:
        if r["drop"]:
            kind = r["drop"].split(":")[0].split(" ")[0]
            dropped[kind] = dropped.get(kind, 0) + 1

    path = save_run("select", sorted(recs, key=lambda r: (not r.get("picked"), -r["fit"])))
    checks = sum(1 for r in recs if r["check"])
    line = (f"② 선별  {len(cands)}건 채점 → 통과 {len(passed)} → {len(picked)}건 · 탈락 {dropped}"
            f"{f' · 상한 예외 {backfill}건' if backfill else ''} · 코드 교정 {checks}건 · 기록 {path}")
    return {"picked": picked, "log": [line]}


def route_after_select(s: State):
    """0건이면 report가 하나도 안 떠서 그래프가 조용히 끝난다 → publish로 바로."""
    if not s["picked"]:
        return "publish"
    return [Send("report", {"item": it}) for it in s["picked"]]


# ───────────────────────── ③ 작성 (공고마다 워커) ─────────────────────────
# Greenhouse는 API가 공고 본문 전체를 주므로 그게 곧 원문이다 (원문을 따로 가져오지 않는다).
# 마감일은 LLM에게 맡기지 않는다: 소스가 준 값을 코드가 그대로 붙인다 (틀리면 안 되는 값).
class Briefing(BaseModel):
    summary: str = Field(description="한 줄 소개: 어떤 서비스에서 무엇을 책임지는 자리인지. 공고에 있는 내용만")
    must: list[str] = Field(description="핵심 자격 최대 3개. 연차를 먼저. 공고의 자격요건에서만")
    nice: list[str] = Field(description="우대사항 최대 2개. 공고에 우대사항이 없으면 빈 목록")
    why: str = Field(description="5~6년차 웹·앱 PM·서비스 기획자에게 이 자리가 갖는 의미와 지원 시 어필할 점. 두 문장, 160자 이내. "
                                 "해석은 되지만 공고에 없는 사실(연봉·복지·숫자·일정) 금지")
    evidence: list[str] = Field(description="summary·must·nice를 쓸 때 근거로 삼은 공고 원문 구절들. "
                                            "글자 그대로 복사 (번역·요약 금지), 항목마다 하나 이상")


REPORT_SYSTEM = """너는 PM 채용공고 뉴스레터 에디터다. 독자는 웹·앱 서비스 기획 경력 5~6년차로 이직을 준비하는 PM·서비스 기획자다.
'공고 원문'만 근거로 카드 칸을 채워라. 원문에 없는 내용은 쓰지 않는다.
모든 칸은 한국어로 쓴다 (회사·제품·직무 이름은 원어 그대로 둬도 된다). 영어 공고면 번역해서 쓴다.
- summary·must·nice는 사실만. 원문에 없으면 쓰지 말고 칸을 비워 둔다.
- why는 독자 관점의 해석이다. "이 경력에서 어떤 의미인지, 무엇을 어필하면 좋은지"를 쓰되
  원문에 없는 연봉·복지·숫자·일정은 지어내지 마라.
- evidence에는 근거로 쓴 원문 구절을 글자 그대로 복사한다. 영어 원문이면 영어 그대로."""


class ReportInput(TypedDict):
    item: Article


def card_input(it: Article) -> str:
    return (f"회사: {it['company']}\n공고 제목: {it['title']}\n근무지: {it['location']}\n"
            f"경력(소스 제공): {it['experience'] or '없음'}\n\n공고 원문:\n{it['summary']}")


def first_sentences(text: str, n: int) -> str:
    """'두 문장'이라고 해도 LLM이 길게 쓰므로 코드로 앞 n문장만 남긴다."""
    parts = re.split(r"(?<=[.!?])\s+", text.strip())
    return " ".join(parts[:n])


def write_card(it: Article, feedback: str = "") -> tuple[Draft | None, str]:
    """카드 한 장을 쓴다. feedback이 있으면 검수에서 떨어진 이유를 알려 주고 다시 쓰게 한다."""
    user = card_input(it)
    if feedback:
        user += f"\n\n※ 직전 카드가 검수에서 떨어졌다. 아래 문제를 고쳐 다시 써라 (원문에 없는 내용은 빼라):\n{feedback}"
    b = llm(REPORT_SYSTEM, user, Briefing)
    note = ""
    korean = lambda b: b.summary + " ".join(b.must + b.nice) + b.why
    if hangul_ratio(korean(b)) < 0.3:  # 코드로 확인할 수 있으면 코드로
        b = llm(REPORT_SYSTEM, user + "\n\n※ 직전 답이 영어였다. evidence를 뺀 모든 칸을 한국어로 다시 써라.", Briefing)
        note = " (한국어로 1회 재요청)"
        if hangul_ratio(korean(b)) < 0.3:  # 재요청은 1번만
            return None, "재요청 후에도 한국어 아님"
    # 카드 제목은 공고 원래 제목 그대로 (LLM이 제목을 지어내면 지원할 공고를 헷갈린다)
    d = Draft(item=it, headline=it["title"], summary=b.summary, must=b.must[:3], nice=b.nice[:2],
              why=first_sentences(b.why, 2), evidence=b.evidence)
    return d, note


def report(s: ReportInput):
    it = s["item"]
    tag = f"{it['company']} · {it['title'][:30]}"
    if len(it["summary"]) < MIN_SUMMARY:
        return {"log": [f"③ 작성  제외 {tag} · 받은 내용 {len(it['summary'])}자 < {MIN_SUMMARY}"]}
    d, note = write_card(it)
    if d is None:
        return {"log": [f"③ 작성  제외 {tag} · {note}"]}
    return {"drafted": [d], "log": [f"③ 작성  {tag} · 자격 {len(d['must'])} · 우대 {len(d['nice'])}"
                                    f" · 근거 {len(d['evidence'])}구절{note}"]}


def deadline_text(it: Article) -> str:
    """마감일은 코드가 소스 값 그대로 만든다."""
    if not it["deadline"]:
        return "상시채용 (마감일 미기재)"
    d = datetime.fromisoformat(it["deadline"]).astimezone(KST)
    left = (d.date() - datetime.now(KST).date()).days
    return f"{d:%Y-%m-%d} (D-{left})" if left >= 0 else f"{d:%Y-%m-%d} (마감)"


# ───────────────────────── ④ 검수 (코드 대조 + LLM 대조) ─────────────────────────
# 틀리면 안 되는 것: 요구 경력(연차)·숫자, 원문에 없는 자격·우대. 마감일은 코드가 붙이므로 검수 대상이 아니다.
# 숫자·인용처럼 그대로 있어야 하는 것은 코드로, 과장·잘못된 해석은 LLM으로 본다.
MAX_REWRITE = 1  # 떨어진 카드는 문제점을 알려 주고 1번만 다시 쓴다. 그래도 떨어지면 그 카드만 뺀다.
READER_NUMBERS = {"5", "6"}  # why에서 독자를 가리키는 '5~6년차'는 원문 숫자가 아니어도 된다


class Verdict(BaseModel):
    ok: bool = Field(description="카드의 모든 사실이 공고 원문에서 뒷받침되면 true")
    problems: list[str] = Field(description="불합격이면 어느 칸의 무엇이 원문과 다른지 짧게. 합격이면 빈 목록")


VERIFY_SYSTEM = """너는 채용공고 카드의 사실 검수자다. '공고 원문'과 한국어 카드(summary·must·nice·why)를 대조한다.
네가 찾는 것은 오직 '사실 오류'다. 문체·표현·해석의 질은 평가하지 않는다.

사실 오류 (불합격):
- 원문과 다른 연차·숫자 (예: 원문 '3년 이상'인데 카드 '5년 이상')
- 원문에 없는 자격요건·우대사항을 must/nice에 넣음, 또는 우대사항을 필수 자격(must)으로 바꿔 씀
- 원문에 없는 사실: 연봉·복지·근무형태·팀 규모·회사 수치·일정
- 원문과 반대되는 내용, 과장 (예: '경험이 있으면 좋음'을 '필수'로)

사실 오류가 아님 (합격):
- 영어 원문을 한국어로 옮긴 것, 여러 항목을 묶어 줄인 것
- why의 해석·의견·조언 ("~을 어필하면 좋다", "~경험을 살릴 기회")
- why에서 독자(5~6년차 웹·앱 PM·서비스 기획자)를 가리키는 말

problems에는 사실 오류만 적고, 없으면 ok=true와 빈 목록."""

NUM = re.compile(r"\d[\d,]*(?:\.\d+)?")


def numbers(text: str) -> set[str]:
    return {n.replace(",", "") for n in NUM.findall(text)}


def code_check(d: Draft) -> list[str]:
    """코드로 확인할 수 있는 것은 코드로: 인용이 원문에 있는가, 숫자가 원문에 있는가."""
    it, problems = d["item"], []
    source = norm_space(it["title"] + " " + it["summary"])
    missing = [q for q in d["evidence"] if norm_space(q) not in source]
    if missing:
        problems.append(f"근거 구절 {len(missing)}개가 원문에 없음: " + " / ".join(f"「{q[:40]}」" for q in missing))
    if not d["evidence"]:
        problems.append("근거 구절이 하나도 없음")
    if not d["must"]:
        problems.append("핵심 자격이 비어 있음")
    src_nums = numbers(source)
    facts = d["summary"] + " " + " ".join(d["must"] + d["nice"])
    bad = sorted(numbers(facts) - src_nums)
    bad_why = sorted(numbers(d["why"]) - src_nums - READER_NUMBERS)
    if bad:
        problems.append(f"원문에 없는 숫자 {bad} (summary/must/nice)")
    if bad_why:
        problems.append(f"원문에 없는 숫자 {bad_why} (why)")
    return problems


def judge(d: Draft) -> Verdict:
    user = (f"{card_input(d['item'])}\n\n── 카드 ──\n- summary: {d['summary']}\n- must: {d['must']}\n"
            f"- nice: {d['nice']}\n- why: {d['why']}")
    return llm(VERIFY_SYSTEM, user, Verdict)  # 쓴 호출과 다른 호출에서 검사


def inspect(d: Draft) -> list[str]:
    """코드 검사 → 통과하면 LLM 검사 (코드에서 걸리면 LLM 호출을 아낀다)."""
    problems = code_check(d)
    if problems:
        return [f"[코드] {p}" for p in problems]
    v = judge(d)
    return [] if v.ok else [f"[LLM] {p}" for p in (v.problems or ["사유 없이 불합격"])]


def check_and_fix(d: Draft) -> tuple[Draft | None, dict]:
    """검수 → 떨어지면 문제점을 주고 다시 쓰기 → 다시 검수. MAX_REWRITE번까지."""
    rec = {"id": d["item"]["id"], "company": d["item"]["company"], "title": d["item"]["title"], "rounds": []}
    for attempt in range(MAX_REWRITE + 1):
        try:
            problems = inspect(d)
        except Exception as e:  # 검수 자체가 실패해도 그래프는 멈추지 않는다 (그 카드만 뺀다)
            problems = [f"[오류] 검수 실패 {type(e).__name__}"]
        rec["rounds"].append({"attempt": attempt, "problems": problems,
                              "card": {k: d[k] for k in ("summary", "must", "nice", "why", "evidence")}})
        if not problems:
            rec["result"] = "통과" if attempt == 0 else f"다시 써서 통과 ({attempt}회)"
            return d, rec
        if attempt == MAX_REWRITE:
            break
        try:
            nd, _ = write_card(d["item"], feedback="\n".join(problems))
        except Exception as e:
            nd = None
            rec["rounds"][-1]["rewrite_error"] = type(e).__name__
        if nd is None:
            break
        d = nd
    rec["result"] = "제외"
    return None, rec


def verify(s: State):
    drafts = s.get("drafted", [])
    if not drafts:
        return {"verified": [], "log": ["④ 검수  0건 → 건너뜀"]}
    with ThreadPoolExecutor() as ex:
        results = list(ex.map(check_and_fix, drafts))

    passed, logs = [], []
    for d, rec in results:
        tag = f"{rec['company']} · {rec['title'][:30]}"
        first = rec["rounds"][0]["problems"]
        if d is not None:
            passed.append(d)
            if first:  # 처음엔 떨어졌다가 다시 써서 통과
                logs.append(f"④ 검수  재작성 후 통과 {tag} · 처음 문제 {first}")
        else:
            logs.append(f"④ 검수  제외 {tag} · {rec['rounds'][-1]['problems']}")
    order = {a["id"]: i for i, a in enumerate(s.get("picked", []))}  # 선별 순서대로
    passed.sort(key=lambda d: order.get(d["item"]["id"], 99))
    path = save_run("verify", [rec for _, rec in results])
    rewritten = sum(1 for d, r in results if d is not None and r["rounds"][0]["problems"])
    return {"verified": passed, "log": logs + [f"④ 검수  {len(drafts)} → {len(passed)}건"
                                               f" (재작성 통과 {rewritten}, 제외 {len(drafts) - len(passed)}) · 기록 {path}"]}


# ───────────────────────── ⑤ 발행 ─────────────────────────
TELEGRAM_API = "https://api.telegram.org/bot{token}/sendMessage"
TG_MAX = 4096  # 텔레그램 메시지 한 통 글자 상한


def card_text(d: Draft) -> str:
    """공고 카드 한 장 (텔레그램 HTML). LLM이 쓴 글은 모두 escape 한다."""
    e = html.escape
    it = d["item"]
    lines = [f'<b><a href="{e(it["url"], quote=True)}">{e(d["headline"])}</a></b>',
             f"<i>{e(it['company'])} · {e(it['location'])}</i>", "", e(d["summary"]), "", "<b>핵심 자격</b>"]
    lines += [f"• {e(m)}" for m in d["must"]]
    if d["nice"]:
        lines += ["<b>우대</b>"] + [f"• {e(n)}" for n in d["nice"]]
    lines += [f"<b>마감</b> {e(deadline_text(it))}", "", f"💡 <b>{e(d['why'])}</b>"]
    return "\n".join(lines)


def build_messages(verified: list[Draft]) -> list[str]:
    """머리말 1통 + 카드마다 1통 (한 통에 다 넣으면 4096자를 넘기 쉽다)."""
    today = datetime.now(KST).strftime("%Y-%m-%d")
    if not verified:  # 아무것도 안 보내면 멈춘 건지 소식이 없는 건지 모른다
        return [f"💼 <b>PM·서비스 기획 채용 브리핑 {today}</b>\n\n오늘은 새로 보낼 공고가 없습니다.\n"
                "(선별·검수를 통과한 공고 0건 · 파이프라인은 정상 실행됨)"]
    head = (f"💼 <b>PM·서비스 기획 채용 브리핑 {today}</b>\n5~6년차 웹·앱 PM·서비스 기획자를 위한 공고 {len(verified)}건\n\n"
            + "\n".join(f"{i}. {html.escape(d['item']['company'])} · {html.escape(d['headline'])}"
                        for i, d in enumerate(verified, 1)))
    foot = "\n\n<i>Powered by 취업 사람인</i>" if any(d["item"]["source"] == "사람인" for d in verified) else ""
    return [head + foot] + [card_text(d)[:TG_MAX] for d in verified]


def save_sent(ids: list[str]):
    sent = load_sent() | set(ids)
    with open(SENT_FILE, "w", encoding="utf-8") as f:
        json.dump(sorted(sent), f, ensure_ascii=False, indent=0)


def publish(s: State):
    verified = s.get("verified", [])
    msgs = build_messages(verified)
    # 보내든 안 보내든 내용을 출력한다 (Actions 로그에서 무엇이 나갔는지 확인용)
    print(f"\n── {'DRY_RUN: 보낼 내용' if DRY_RUN else '보낸 내용'} ({len(msgs)}통) ──")
    for m in msgs:
        print(m, "\n")
    if DRY_RUN:
        return {"log": [f"⑤ 발행  DRY_RUN · 공고 {len(verified)}건 · 메시지 {len(msgs)}통 (보내지 않음)"]}

    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    if not (token and chat):
        raise RuntimeError("DRY_RUN=0인데 TELEGRAM_BOT_TOKEN 또는 TELEGRAM_CHAT_ID가 없습니다")
    for i, m in enumerate(msgs):  # 0번은 머리말, 1번부터 카드
        r = requests.post(TELEGRAM_API.format(token=token), timeout=TIMEOUT, json={
            "chat_id": chat, "text": m, "parse_mode": "HTML",
            "link_preview_options": {"is_disabled": True}})
        body = r.json() if r.headers.get("content-type", "").startswith("application/json") else {}
        if not body.get("ok"):  # 토큰이 로그에 찍히지 않게 응답 설명만 남긴다
            raise RuntimeError(f"텔레그램 전송 실패 {r.status_code}: {body.get('description', '')[:200]}")
        if i:  # 카드 한 장마다 기록한다. 중간에 끊겨도 이미 보낸 공고를 다시 보내지 않게
            save_sent([verified[i - 1]["item"]["id"]])
    return {"log": [f"⑤ 발행  텔레그램 전송 · 공고 {len(verified)}건 · 메시지 {len(msgs)}통"]}


# ───────────────────────── 그래프 ─────────────────────────
def build_graph():
    b = StateGraph(State)
    b.add_node("collect", collect)
    b.add_node("select", select)
    b.add_node("report", report)
    b.add_node("verify", verify)
    b.add_node("publish", publish)

    b.add_edge(START, "collect")
    b.add_edge("collect", "select")
    b.add_conditional_edges("select", route_after_select, ["report", "publish"])
    b.add_edge("report", "verify")  # 워커가 모두 끝나면 verify 한 번
    b.add_edge("verify", "publish")
    b.add_edge("publish", END)
    return b.compile()


graph = build_graph()


def main():
    if not os.getenv("OPENAI_API_KEY"):
        sys.exit("OPENAI_API_KEY가 없습니다. .env 파일이나 환경 변수에 넣어 주세요.")
    if not DRY_RUN and not (os.getenv("TELEGRAM_BOT_TOKEN") and os.getenv("TELEGRAM_CHAT_ID")):
        sys.exit("TELEGRAM_BOT_TOKEN 또는 TELEGRAM_CHAT_ID가 없습니다. 보낼 수 없어서 시작하지 않습니다.")
    result = graph.invoke({"hours": HOURS, "log": []})
    print("\n── 로그 ──")
    for line in result["log"]:
        print(line)


if __name__ == "__main__":
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")  # Windows 콘솔에서 한글·이모지
    main()
