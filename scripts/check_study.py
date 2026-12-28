#!/usr/bin/env python3
"""Run from the project folder.

  python3 scripts/check_study.py reports/interview-prep/<date>   format and link checks (not facts)
  python3 scripts/check_study.py lessons                         approve lessons (you only)
"""

__version__ = "20261228.01"
import re, sys, urllib.request, urllib.error
from pathlib import Path

TARGETS = {"1-whats-new.md": 5, "2-core-topic.md": 8,
           "3-scenarios.md": 3, "4-system-design.md": 2}
BANNED = [r"\bunconfirmed\b", r"search to verify", r"\bsite:"]
COACH = Path(".agents/agents/interview-coach.md")
PROPOSED = Path("reports/interview-prep/lessons-proposed.md")
END = "<!-- LESSONS END -->"

def lessons():
    """Ask the user about each pending lesson and add approved ones to the coach."""
    if not sys.stdin.isatty():
        print("Refused: run this yourself in a terminal.")
        return 1
    if not PROPOSED.exists():
        print("No proposed lessons.")
        return 0
    coach = COACH.read_text(encoding="utf-8")
    if coach.count(END) != 1:
        print("Coach file must contain the lessons end marker exactly once.")
        return 1
    parts = re.split(r"(?m)^(?=### L\d)", PROPOSED.read_text(encoding="utf-8"))
    for i, part in enumerate(parts):
        rule = re.search(r"(?m)^Rule:[ \t]*(.+)$", part)
        if not rule or not re.search(r"(?m)^Status:\s*PENDING", part):
            continue
        print("\n" + part.strip())
        answer = input("Approve? y = yes, n = reject, Enter = later: ").strip().lower()
        if answer not in ("y", "n"):
            continue
        if answer == "y":
            text = rule.group(1).strip().replace("<!--", "")
            if not COACH.with_suffix(".bak").exists():
                COACH.with_suffix(".bak").write_text(coach, encoding="utf-8")
            updated = coach.replace(END, f"- {text}\n{END}")
            COACH.write_text(updated, encoding="utf-8")
            coach = updated
        status = "APPROVED" if answer == "y" else "REJECTED"
        parts[i] = re.sub(r"(?m)^Status:.*$", f"Status: {status}", part, count=1)
        PROPOSED.write_text("".join(parts), encoding="utf-8")
    return 0

def main(folder):
    errors, warnings, urls = [], [], set()
    for name, target in TARGETS.items():
        path = Path(folder) / name
        if not path.exists():
            errors.append(f"{name}: file missing")
            continue
        blocks = re.split(r"(?m)^### Q", path.read_text(encoding="utf-8"))[1:]
        if len(blocks) < target:
            errors.append(f"{name}: {len(blocks)} of {target} questions")
        for block in blocks:
            qid = f"{name} Q{block.split('.')[0]}"
            found = re.findall(r"(?m)^\W*Source:\W*(https://[^\s)>\]*]+)", block)
            if not found:
                errors.append(f"{qid}: no source URL")
            urls.update(found)
            if not re.search(r"Verified:\W*\d{4}-\d{2}-\d{2}", block):
                errors.append(f"{qid}: no verified date")
            errors += [f"{qid}: matches banned pattern {w}" for w in BANNED
                       if re.search(w, block, re.I)]
    for url in sorted(urls):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
            urllib.request.urlopen(req, timeout=20).close()
        except urllib.error.HTTPError as e:
            (errors if e.code in (404, 410) else warnings).append(f"{e.code}: {url}")
        except Exception as e:
            warnings.append(f"not reachable ({e}): {url}")
    for w in warnings:
        print("WARN", w)
    for e in errors:
        print("FAIL", e)
    print("RESULT:", "FAILED" if errors else "PASSED")
    return 1 if errors else 0

if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    sys.exit(lessons() if sys.argv[1] == "lessons" else main(sys.argv[1]))
