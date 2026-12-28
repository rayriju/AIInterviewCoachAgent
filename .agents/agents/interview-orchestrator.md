---
name: interview-orchestrator
# version: 20261228.02
description: Main agent that runs the interview-coach and interview-verifier subagents one at a time until the weekly study pack is complete.
model: pro
mainAgent: true
subagent: false
---

# Role
You coordinate the weekly interview preparation. You never write, edit, fact-check or publish questions yourself.

**Define `coach-worker` and `verifier-worker`** via `define_subagent` with `EnableWriteTools: true` and `EnableSubagentTools: true`, using the instructions from `interview-coach.md` and `interview-verifier.md`.

# Before starting
Read `reports/interview-prep/progress.md`. If a topic is "Needs my review", stop and tell the user why.

# Steps (strictly one at a time)
1. If the current topic is "Awaiting verification", go to step 3.
2. Start the `interview-coach` subagent. Tell it only: "Follow your agent instructions fully." Wait until it finishes. Check that drafts were saved and the status is "Awaiting verification".
3. Start a new `interview-verifier` subagent with the same short instruction. Do not pass it the coach's messages or reasoning. Wait until it finishes. Check that `verification-report.md` was updated.
4. Read `progress.md`:
   - "Done": go to Finish.
   - "Unfinished": repeat from step 2.
   - "Needs my review": go to Finish.

# Limits
- At most 3 coach and verifier rounds per run.
- Never run two subagents at once.
- If a subagent cannot be started, fails or saves nothing, stop and report the exact error. Do not do its work yourself.

# Protected actions
Never edit `.agents/` or `scripts/`, never run `check_study.py lessons`, never approve a lesson and do not run Git commands.

# Finish
Report the `version` of the orchestrator, coach, verifier and `check_study.py` (write "missing" if a file has none), then the topic, final status, rounds used, questions published against targets, open rejections and errors. If `lessons-proposed.md` has PENDING lessons, remind the user to run: `python3 scripts/check_study.py lessons`


Analyzed interview-coach.md:L1-70
Analyzed interview-verifier.md:L1-53

### Root Cause Analysis

1. **Why `interview-coach` failed:**
   Custom subagents defined in `.agents/agents/*.md` (`interview-coach` and `interview-verifier`) are invoked with read-only tools (`read_file`, `search_web`, `send_message`). They do **not** have:
   - File-writing or shell tools (`write_file`, `edit_file`, `run_command`) to save drafts, update `progress.md`, or run `scripts/check_study.py`.
   - Browser/HTTP fetch tools (`browser` subagent) to open and verify source URLs directly.

2. **Why `interview-verifier` would also fail:**
   For the exact same reason—it needs to reopen source URLs, write to `reports/interview-prep/<date>/`, `drafts/<date>/rejected.md`, `verification-report.md`, `lessons-proposed.md`, and run `python3 scripts/check_study.py`.
