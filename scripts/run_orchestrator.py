#!/usr/bin/env python3
"""Headless runner for .agents/agents/interview-orchestrator.md on GitHub Actions.

Uses the Gemini API (google-genai) with Google Search grounding to execute
up to 3 coach + verifier rounds, runs scripts/check_study.py, and writes a
run-log.md in reports/interview-prep/<date>/.
"""

import os
import re
import subprocess
import sys
from datetime import datetime, timezone, timedelta
from pathlib import Path

from google import genai
from google.genai import types

ROOT = Path(__file__).resolve().parent.parent
PROGRESS_FILE = ROOT / "reports" / "interview-prep" / "progress.md"
ORCHESTRATOR_MD = ROOT / ".agents" / "agents" / "interview-orchestrator.md"
COACH_MD = ROOT / ".agents" / "agents" / "interview-coach.md"
VERIFIER_MD = ROOT / ".agents" / "agents" / "interview-verifier.md"

IST = timezone(timedelta(hours=5, minutes=30))
TODAY = datetime.now(IST).strftime("%Y-%m-%d")
MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.8-flash")


def read_text(path: Path) -> str:
    return path.read_text(encoding="utf-8") if path.exists() else ""


def parse_current_topic(progress_text: str) -> tuple[str, str]:
    """Return (topic_line, status) for the first non-Done topic."""
    for line in progress_text.splitlines():
        if line.startswith("|") and not line.startswith("| #") and not line.startswith("| :---"):
            cols = [c.strip() for c in line.split("|")[1:-1]]
            if len(cols) >= 3 and cols[2] != "Done":
                return f"{cols[0]}. {cols[1]}", cols[2]
    return "Unknown", "Done"


def run_agent(client: genai.Client, system_prompt: str, user_prompt: str) -> str:
    response = client.models.generate_content(
        model=MODEL,
        contents=user_prompt,
        config=types.GenerateContentConfig(
            system_instruction=system_prompt,
            tools=[types.Tool(google_search=types.GoogleSearch())],
            temperature=0.2,
        ),
    )
    return response.text or ""


def main() -> int:
    api_key = os.environ.get("GEMINI_API_KEY_INTERVW_COACH")
    if not api_key:
        print("ERROR: GEMINI_API_KEY_INTERVW_COACH environment variable is not set.", file=sys.stderr)
        return 1

    client = genai.Client(api_key=api_key)
    logs: list[str] = [
        f"# Interview Orchestrator Run Log ({TODAY})",
        f"- Model: `{MODEL}`",
        f"- Started (IST): `{datetime.now(IST).isoformat()}`",
        "",
    ]

    progress_text = read_text(PROGRESS_FILE)
    topic, status = parse_current_topic(progress_text)
    logs.append(f"- Initial topic: **{topic}** (`{status}`)")

    if status == "Needs my review":
        logs.append("- Stopped: Topic is marked `Needs my review`.")
        write_log(logs)
        return 0

    coach_prompt = read_text(COACH_MD)
    verifier_prompt = read_text(VERIFIER_MD)

    rounds = 0
    max_rounds = 3

    while rounds < max_rounds:
        rounds += 1
        logs.append(f"\n## Round {rounds}")

        if status != "Awaiting verification":
            logs.append("### Coach")
            coach_out = run_agent(
                client,
                coach_prompt,
                f"Today's date (IST): {TODAY}\n\nCurrent progress.md:\n{progress_text}\n\nFollow your agent instructions fully.",
            )
            logs.append(coach_out[:2000] + ("\n...(truncated)" if len(coach_out) > 2000 else ""))

        logs.append("### Verifier")
        verifier_out = run_agent(
            client,
            verifier_prompt,
            f"Today's date (IST): {TODAY}\n\nFollow your agent instructions fully.",
        )
        logs.append(verifier_out[:2000] + ("\n...(truncated)" if len(verifier_out) > 2000 else ""))

        progress_text = read_text(PROGRESS_FILE)
        topic, status = parse_current_topic(progress_text)
        logs.append(f"- Post-round status: `{status}`")

        if status in ("Done", "Needs my review"):
            break

    # Run check_study.py on today's folder if it exists
    out_dir = ROOT / "reports" / "interview-prep" / TODAY
    if out_dir.exists():
        res = subprocess.run(
            [sys.executable, str(ROOT / "scripts" / "check_study.py"), str(out_dir)],
            capture_output=True,
            text=True,
        )
        logs.append("\n## check_study.py")
        logs.append(f"Exit code: {res.returncode}")
        if res.stdout:
            logs.append(f"```\n{res.stdout.strip()}\n```")
        if res.stderr:
            logs.append(f"```\n{res.stderr.strip()}\n```")

    logs.append(f"\n- Finished (IST): `{datetime.now(IST).isoformat()}`")
    write_log(logs, out_dir)
    return 0


def write_log(logs: list[str], out_dir: Path | None = None) -> None:
    target_dir = out_dir if (out_dir and out_dir.exists()) else (ROOT / "reports" / "interview-prep" / TODAY)
    target_dir.mkdir(parents=True, exist_ok=True)
    log_path = target_dir / "run-log.md"
    log_path.write_text("\n".join(logs) + "\n", encoding="utf-8")
    print(f"Wrote run log to {log_path}")


if __name__ == "__main__":
    raise SystemExit(main())
