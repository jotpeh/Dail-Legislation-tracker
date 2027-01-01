<!--
Sync Impact Report
Version change: 1.0.0 -> 1.0.1 (PATCH: wording clarification)
Modified principles: II (the cached reference data, data/members_cache.json, is an
  untracked local cache regenerated from the Oireachtas API, not a committed file)
Added sections: none
Removed sections: none
Templates requiring updates: none
Deferred TODOs: none
-->

# Oireachtas Legislative Tracker Constitution

## Core Principles

### I. Verified, Source-Grounded Summaries (NON-NEGOTIABLE)

Every LLM-generated summary MUST pass the checks in `verification.py` (name, role,
current-member, and chamber sanity) against transcripts and reference members before
it is included in a report. Claims that cannot be verified MUST be dropped or flagged,
and MUST NOT be published silently. Rationale: reports describe real legislators, so
a fabricated name or role is a real-world harm.

### II. Local-First LLM, Official Data Only

Summarization MUST use the local Ollama model; third-party LLM APIs MUST NOT be used.
Facts MUST come from the Oireachtas API or cached reference data, never from model
memory. The cached reference data is `data/members_cache.json`, an untracked local cache
(listed in `.gitignore`) that `python -m reference_members refresh` regenerates from the
Oireachtas API and that the pipeline refreshes automatically when it is missing or stale.

### III. Modular Pipeline with Clear Boundaries

The pipeline keeps harvester, persistence (`LegislativeDB`, SQLite), brain, editor,
and messenger/verification stages separate. `main.py` MUST only orchestrate. Chamber
logic MUST live in `chamber.py`. New pipeline stages MUST be separate modules.

### IV. Test Coverage for Deterministic Logic

Parsing, chamber classification, verification, persistence metrics, and API response
shapes MUST have pytest-style tests (`test_*.py`) added or updated in the same change.
Bug fixes MUST include a regression test. LLM output itself MUST NOT be asserted.

### V. Observability and Reproducibility

Pipeline code MUST use `logging` (INFO by default, `--debug` for detail) and MUST NOT
use bare `print`. Runs MUST be idempotent over the SQLite database. Report filenames
MUST keep the `report_<chamber>_YYYY_WW.md` format, and the bill initiation export MUST
remain `active_bills_initiation.csv`.

## Technology & Data Constraints

- Python 3 only; dependencies are limited to `requirements.txt` (requests, ollama,
  tqdm, fastapi, uvicorn). A new dependency MUST be justified in its PR.
- Generated artifacts (`oireachtas_tracker.db`, `raw_data/`, `data/members_cache.json`,
  `*.pyc`, `venv/`) MUST NOT be hand-edited.
- Usage MUST respect Oireachtas API terms and rate limits.

## Development Workflow & Quality Gates

- Changes MUST be reviewed against this constitution.
- Tests MUST pass before merge.
- CLI flags (`--debug`, `--limit-bills`, `--days`) MUST remain backward compatible
  unless this constitution is amended.
- Changes to report or CSV output formats MUST update `README.md`.

## Governance

This constitution supersedes other practices. Amendments are made by pull request
editing this file, with an updated Sync Impact Report and a semantic version bump:
MAJOR for removal or redefinition of a principle, MINOR for a new or expanded
principle or section, PATCH for wording clarifications. Compliance MUST be reviewed on
every PR. Runtime guidance lives in `README.md`.

**Version**: 1.0.1 | **Ratified**: 2026-12-30 | **Last Amended**: 2027-01-01
