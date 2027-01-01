# Ratify project constitution v1.0.0

## Context
`/speckit.constitution` was run with empty input. `.specify/memory/constitution.md` is still the unfilled template (all `[PLACEHOLDER]` tokens). Goal: overwrite that single file with a concrete constitution for the Oireachtas Legislative Tracker, derived from the repo (README, requirements.txt, main.py, verification.py, tests). No other file is touched. No deferred non-governance intents exist, so omit `Next Actions`.

## Approach
1. Pre-hooks: `.specify/extensions.yml` does not exist (verified) → skip silently. Same for post-hooks.
2. Template: `.specify/scripts/bash/resolve-template.sh constitution-template --json` succeeded (verified); structure = title, `## Core Principles` with 5 `###` principles, `## [SECTION_2_NAME]`, `## [SECTION_3_NAME]`, `## Governance`, version line. Keep 5 principles, exactly these headings, no comments retained.
3. Write `.specify/memory/constitution.md` (overwrite) with, in order:
   - Top HTML comment Sync Impact Report: `Version change: (unfilled template) → 1.0.0`; modified principles: none renamed (all newly defined); added sections: all; removed: none; deferred TODOs: none.
   - `# Oireachtas Legislative Tracker Constitution`
   - `### I. Verified, Source-Grounded Summaries (NON-NEGOTIABLE)` — every LLM summary MUST pass `verification.py` checks (name, role, current-member, chamber sanity) against transcripts/reference members before inclusion in a report; unverifiable claims MUST be dropped or flagged, never published silently. Rationale: reports describe real legislators.
   - `### II. Local-First LLM, Official Data Only` — summarization MUST use the local Ollama model (no third-party LLM APIs); facts MUST come from the Oireachtas API/cached reference data (`data/members_cache.json`), not model memory.
   - `### III. Modular Pipeline with Clear Boundaries` — keep harvester → persistence (`LegislativeDB`, SQLite) → brain → editor → messenger/verification separation; `main.py` only orchestrates; chamber logic stays in `chamber.py`; new stages MUST be separate modules.
   - `### IV. Test Coverage for Deterministic Logic` — parsing, chamber classification, verification, persistence metrics, API response shapes MUST have pytest-style tests (existing `test_*.py`) added/updated in the same change; bug fixes MUST add a regression test; LLM output itself is not asserted.
   - `### V. Observability and Reproducibility` — use `logging` (INFO default, `--debug` for detail), no bare `print` in pipeline code; runs MUST be idempotent over the SQLite DB; report filenames keep `report_<chamber>_YYYY_WW.md` and `active_bills_initiation.csv` formats.
   - `## Technology & Data Constraints` — Python 3; dependencies limited to `requirements.txt` (requests, ollama, tqdm, fastapi, uvicorn); new dependency requires justification in PR; generated artifacts (`oireachtas_tracker.db`, `raw_data/`, `*.pyc`, `venv/`) MUST NOT be hand-edited; respect Oireachtas API terms/rate limits.
   - `## Development Workflow & Quality Gates` — changes reviewed against this constitution; tests pass before merge; CLI flags (`--debug`, `--limit-bills`, `--days`) remain backward compatible unless amended; report/CSV output format changes need README update.
   - `## Governance` — constitution supersedes other practice; amendments via PR editing this file with updated Sync Impact Report, version bump per semver (MAJOR = removal/redefinition of a principle, MINOR = new/expanded principle or section, PATCH = wording); compliance reviewed on every PR; runtime guidance in `README.md`.
   - Final line: `**Version**: 1.0.0 | **Ratified**: 2026-12-30 | **Last Amended**: 2026-12-30` (today's date used as ratification date; no earlier adoption record exists — git history holds only code commits).
   Use MUST/SHOULD wording, lines ≤100 chars, one blank line between sections, no trailing whitespace.
4. Final user summary: version 1.0.0 (initial ratification → MAJOR baseline), no TODOs, suggested commit `docs: ratify constitution v1.0.0 (initial principles and governance)`.

## Critical files & anchors
- `.specify/memory/constitution.md` — sole file written.
- `verification.py` (`run_name_check`, `run_role_check`, `run_current_member_check`, `run_summary_reference_sanity`) — basis for Principle I.

## Verification
From repo root after writing:
- `grep -nE '\[[A-Z_0-9]+\]' .specify/memory/constitution.md` → no output.
- `grep -n 'Version' .specify/memory/constitution.md` → footer `1.0.0` matches the report comment.
- `grep -nE ' +$' .specify/memory/constitution.md` → no output.
- `git status --short` shows only `.specify/memory/constitution.md` changed.

## Assumptions & contingencies
- Ratification date = 2026-12-30 (no earlier record). Override if the project was formally adopted earlier.
- Principles inferred from repo since no user input was given; user may amend later via `/speckit.constitution`.
