"""키 없이 그래프 구조를 확인하는 시험 (수집은 진짜, LLM은 가짜).

    python test_offline.py

확인하는 것:
  1. 전체 흐름이 publish까지 가는지 (수집 → 선별 → 작성 ×N → 검수 → 발행)
  2. 선별: 직무 아닌 공고 탈락, 원문에 없는 경력 근거는 코드가 버리는지, 한 회사 상한
  3. 영어 답이면 1번만 다시 요청하는지
  4. 검수가 '없는 사실'을 넣은 브리핑을 떨어뜨리는지
  5. 후보 0건인 날에도 publish까지 가서 '새 소식 없음' 카드를 만드는지
"""

import sys

import newsletter as nl

sys.stdout.reconfigure(encoding="utf-8")
calls = {"select": 0, "report": 0, "verify": 0}


def fake_llm(system, user, schema):
    if schema is nl.JobScore:
        calls["select"] += 1
        title = user.split("\n")[0]
        pm = "Product Manager" in title
        # 일부러 원문에 없는 경력 근거를 지어내서, 코드가 걸러 내는지 시험
        fake_ev = calls["select"] % 7 == 0
        return nl.JobScore(role_type="PM·PO" if pm else "해당 없음", role_reason="시험", min_years=9 if fake_ev else 3, max_years=None,
                           years_evidence="경력 99년 이상 (지어낸 문장)" if fake_ev else "",
                           fit=8 if pm else 0, fit_reason="시험")
    if schema is nl.Briefing:
        calls["report"] += 1
        # 근거 구절은 진짜 공고 원문의 한 줄을 그대로 쓴다 (코드 검수를 통과하도록)
        body = user.split("공고 원문:\n", 1)[1].split("\n\n※", 1)[0]
        ev = [next(l for l in body.split("\n") if len(l) > 10)]
        ok = dict(summary="공고 원문을 한국어로 옮김", must=["프로덕트 기획 경험"], nice=[], evidence=ev)
        if calls["report"] == 1:  # 첫 답은 영어 → 재요청 1번
            return nl.Briefing(**{**ok, "summary": "English only", "must": ["product experience"]}, why="English")
        if calls["report"] == 3:  # 이 카드는 없는 사실을 넣는다 → 검수에서 떨어지고 다시 써야
            return nl.Briefing(**ok, why="내년 상반기에 한국 지사를 열 예정이다")
        if calls["report"] == 4:  # 이 카드는 근거 구절을 지어낸다 → 코드 검수가 잡아야
            return nl.Briefing(**{**ok, "evidence": ["지어낸 근거 문장"]}, why="데이터 전략을 점검할 때")
        return nl.Briefing(**ok, why="데이터 전략을 점검할 때")
    if schema is nl.Verdict:
        calls["verify"] += 1
        bad = "한국 지사" in user
        return nl.Verdict(ok=not bad, problems=["받은 요약에 없는 일정"] if bad else [])
    raise AssertionError(schema)


nl.llm = fake_llm
nl.save_run = lambda name, data: "(시험이라 저장 안 함)"  # 진짜 실행 기록과 섞이지 않게

# 서비스 기획은 PM·PO와 똑같이 통과하고, 다른 기획(전략·재무 등)은 떨어진다
base = dict(role_reason="", min_years=5, max_years=None, fit=8, fit_reason="")
assert nl.decide({**base, "role_type": "서비스 기획"}) == nl.decide({**base, "role_type": "PM·PO"}) == ""
assert nl.decide({**base, "role_type": "해당 없음"}).startswith("직무")
assert nl.PM_TITLE.search("서비스기획 담당자") and nl.PM_TITLE.search("Service Planner")

print("== 시험 1: 진짜 수집 + 가짜 LLM ==")
r = nl.graph.invoke({"hours": 24, "log": []})
for line in r["log"]:
    print(" ", line)
assert r["log"][-1].startswith("⑤ 발행"), "publish까지 못 감"
assert any("직무" in l for l in r["log"] if l.startswith("② 선별")), "직무 탈락 기록 없음"
assert any("코드 교정" in l and "코드 교정 0건" not in l for l in r["log"]), "지어낸 경력 근거를 못 잡음"
assert any("한국어로 1회 재요청" in l for l in r["log"]), "한국어 재요청 안 됨"
assert any("재작성 후 통과" in l and "[LLM]" in l for l in r["log"]), "LLM 검수가 새 사실을 못 잡음"
assert any("재작성 후 통과" in l and "[코드] 근거 구절" in l for l in r["log"]), "코드 검수가 지어낸 근거를 못 잡음"
cos = [a["company"] for a in r["picked"]]
assert len(cos) <= nl.PICK_N
assert "상한 예외" in r["log"][1] or all(cos.count(x) <= nl.MAX_PER_COMPANY for x in cos), f"회사 상한 넘음 {cos}"

print("\n== 시험 2: 후보 0건인 날 ==")
nl.fetch_greenhouse = lambda: ([], ["Greenhouse/coupang"], {})
nl.fetch_saramin = lambda since: ([], "키 없음")
r = nl.graph.invoke({"hours": 24, "log": []})
for line in r["log"]:
    print(" ", line)
assert r["log"][-1].startswith("⑤ 발행"), "0건일 때 publish까지 못 감"
assert "응답 없음 ['Greenhouse/coupang']" in r["log"][0]

print("\n모든 시험 통과 ✅")
