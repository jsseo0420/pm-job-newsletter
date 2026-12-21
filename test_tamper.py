"""일부러 틀린 카드를 넣어 검수가 잡아내는지 확인 (PDF 4단계 힌트). 실제 LLM 사용.

    python test_tamper.py runs/<날짜>-report.json
"""
import copy, json, sys
from concurrent.futures import ThreadPoolExecutor
import newsletter as n

sys.stdout.reconfigure(encoding="utf-8")
src = sys.argv[1]
ds = json.load(open(src, encoding="utf-8"))
base = next(d for d in ds if d["item"]["company"] == "쿠팡")  # 쿠팡 카드 하나를 기준으로
base["headline"] = base["item"]["title"]

def tamper(name, fn):
    d = copy.deepcopy(base); fn(d); return name, d

cases = [
    tamper("0. 원본 그대로", lambda d: None),
    tamper("1. 연차를 바꿈 (5년→12년)", lambda d: d["must"].__setitem__(0, d["must"][0].replace("5", "12"))),
    tamper("2. why에 연봉을 지어냄", lambda d: d.__setitem__("why", d["why"] + " 연봉은 8,000만 원 수준이다.")),
    tamper("3. 원문에 없는 우대사항", lambda d: d["nice"].append("MBA 학위 소지자")),
    tamper("4. 근거 구절을 지어냄", lambda d: d["evidence"].append("Must have 3 years of Figma experience")),
    tamper("5. 우대를 필수로 바꿈", lambda d: d["must"].__setitem__(2, d["nice"][0] + " (필수)")),
]
with ThreadPoolExecutor() as ex:
    out = list(ex.map(lambda c: (c[0], n.inspect(c[1])), cases))
for name, problems in out:
    print(("✅ 통과" if not problems else "❌ 잡음"), "|", name)
    for p in problems:
        print("     ", p[:150])
