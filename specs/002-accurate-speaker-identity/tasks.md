---
description: "Task list for Accurate Speaker Identity"
---

# Tasks: Accurate Speaker Identity

**Input**: Design documents from `/specs/002-accurate-speaker-identity/`

**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/ (`reference-cache.schema.json`, `speaker-roster.md`), quickstart.md

**Tests**: Included. Constitution Principle IV requires pytest coverage for parsing, verification and persistence in the same change, and a regression test for bug fixes. LLM output is never asserted.

**Organization**: Grouped by user story. Within a phase, tasks are split into waves by `⟶ Wait` lines: tasks inside one wave touch different files and are independent; a `⟶ Wait` marks where the next tasks depend on everything above it.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: can run in parallel (different files, no dependency on an unfinished task)
- **[Story]**: US1 to US4, used only inside user-story phases
- Field constraints live in `data-model.md`; tasks cite them as `data-model.md Entity.field`

## Path Conventions

Single flat Python project at the repository root, as in plan.md. Tests are `test_*.py` at the root. Fixtures go in `test_fixtures/`.

---

## Phase 1: Setup

**Purpose**: small, hand-written fixtures so no test depends on the network or the 700 KB API payload.

- [x] T001 [P] Create `test_fixtures/members_api_dail.json` with 5 hand-written members in the real API shape: one Minister with two offices (one ending and a new one starting the same day, as for Peter Burke on 2026-11-06), one member whose party changes part-way, one with an apostrophe and a fada in the name (`Ó Broin`), one with a membership end date, and two sharing a surname. Include one Seanad-style member whose `represents` is a panel in `test_fixtures/members_api_seanad.json`.
- [x] T002 [P] Create `test_fixtures/debate_sample.xml`: a minimal Akoma Ntoso debate with a `TLCPerson` table, speeches with `by`, with and without `as`, a speech with `by="#"` and a witness `<from>` label, a speech whose `by` id is not in the table, and an acting-chair label `An Cathaoirleach Gníomhach (Deputy David Maxwell)`. Include a second file `test_fixtures/debate_housing_title_only.xml` where "Minister" appears only in the bill title and the only substantive speaker is an opposition mover (the Social Housing Passport pattern).

**Checkpoint**: fixtures exist and are valid XML/JSON.

---

## Phase 2: Foundational (blocks every story)

**Purpose**: the dated reference and the stored roster column. Stories 1, 2 and 4 cannot resolve or check anyone without them; User Story 3 below covers the operator-facing behaviour on top.

**⚠️ CRITICAL**: no story work starts until this phase is complete.

- [x] T003 [P] Write `test_reference_members.py`: building schema v2 from the fixtures gives one `Member` per `member_code` (data-model.md `Member.member_code` unique; a duplicate raises); `offices_on(code, date)` returns the right offices for dates inside and outside a range and both offices on the day one ends and another begins; `party_on(code, date)` follows a party change; `Office.kind` is derived from the name prefix (Minister, Minister of State, Ceann Comhairle / Leas-Cheann Comhairle, other) and never from party; `data-model.md Member.aliases` covers fada and apostrophe variants and title-stripped forms ("Deputy", "Senator", "Teachta", "Minister"); a bare surname is not an alias; a cache without `schema_version: 2` is treated as stale.
- [x] T004 [P] Write the `speaker_roster` round-trip test in `test_persistence_metrics.py`: a new `debates.speaker_roster` column is created on an old database without losing rows, is NULL for rows stored before the change, and stores and returns a roster JSON unchanged through `update_debate_summary`.

**⟶ Wait for Wave 1 to finish, then:**

- [x] T005 Rework `reference_members.py` to schema v2 per `contracts/reference-cache.schema.json`: one API request per house (`chamber=dail&house_no=34`, `chamber=seanad&house_no=27`, `limit=500`); build `Member`, `Membership`, `Office` records (data-model.md `Member.show_as`, `Membership.parties`, `Membership.represents`, `Office.kind`); build aliases; add `member_as_of`, `party_on`, `offices_on`, `find_by_code`, `find_by_name` (alias lookup; a bare surname resolves only when unique among the supplied candidates). Keep `get_current_member_names()`, `get_government_members()` and `get_opposition_members()` and the CSV override working (FR-012). Write the cache atomically, stamp `updated`, and keep the cache when a refresh fails.
- [x] T006 Add the nullable `speaker_roster` TEXT column through the existing `ALTER TABLE` pattern in `persistence.py`, accept and store it in `update_debate_summary`, and return it from the debate read paths used by `messenger.py` and `api.py`.

**⟶ Wait for Wave 2 to finish, then:**

- [x] T007 Run `python -m pytest test_reference_members.py test_persistence_metrics.py -q` and make both pass. Then run `python -m reference_members refresh` once and confirm `data/members_cache.json` is `schema_version: 2` with 176 Dáil and 61 Seanad members.

**Checkpoint**: the reference answers date-specific questions and the database can hold a roster.

---

## Phase 3: User Story 1 - Every named person is correct (Priority: P1) 🎯 MVP

**Goal**: the model is told who actually spoke, and a summary naming anyone else is withheld.

**Independent Test**: summarise the 8-debate set; no summary names a person outside that debate's roster (SC-001).

### Tests for User Story 1

- [x] T008 [P] [US1] Write `test_speakers.py`: resolving `by="#EoinOBroin"` through the `TLCPerson` href tail gives the right `Member` (not by eId text: `GeraldNash` resolves to "Ged Nash"); speakers ordered by `data-model.md Speaker.speech_count` descending; a member speaking in two capacities is one entry with both in `Speaker.capacities`; `Speaker.display_name` is the member's `show_as`; party and `represents` are as of the debate date.
- [x] T009 [P] [US1] Write `test_parser_speakers.py`: against `test_fixtures/debate_sample.xml`, `parse_debate_sections` returns a `SectionRecord` with a transcript whose speaker lines follow the label table in `contracts/speaker-roster.md` (member → `show_as`; member in office → `show_as (office)`; never the raw eId) and a roster list; the old `Unknown:` label is never produced when `<from>` has text.
- [x] T010 [P] [US1] Extend `test_verification.py` with `run_roster_name_check`: a name matching a roster speaker (including "Deputy Ged Nash", "Eoin O Broin", a typographic apostrophe) passes; a name in no roster fails and is listed in `names_not_in_roster`; a bare surname shared by two speakers is an `ambiguous_surnames` soft flag, not a failure; a null roster gives `no_roster_recorded`.
- [x] T011 [P] [US1] Extend `test_editor.py`: the roster block follows the prompt-block contract (at most 40 entries, `…and N others` when truncated, non-members marked "not a member of the Oireachtas", no text from the model) and is present in the single-pass, chunk and long-debate final prompts; the old "Reference role hints" block is gone.

### Implementation for User Story 1

- [x] T012 [US1] Create `speakers.py` with the speaker resolution and roster builder from data-model.md (`Speaker.record_id`, `Speaker.label`, `Speaker.member_code`, `Speaker.is_member`, `Speaker.display_name`, `Speaker.speech_count`) and the roster JSON shape in `contracts/speaker-roster.md`. Unresolved member ids keep the record label and log a warning; a non-member is never given a member's name, party or office (FR-007, FR-014).

**⟶ Wait for Wave 1 to finish, then:**

- [x] T013 [US1] Change `parser.py`: keep `by`, `as` and `<from>` per speech, build the `TLCPerson` eId-to-code map, return `SectionRecord(transcript, roster)` from `parse_debate_sections`, and format speaker lines per the contract. Keep `parse_debate_xml` working for its current callers.
- [x] T014 [P] [US1] Add `run_roster_name_check` to `verification.py`: extract names with the existing extraction helpers, match through the aliases in `reference_members.py` (`find_by_name`), and return `roster_name_check`, `names_not_in_roster`, `ambiguous_surnames` per the results table in `contracts/speaker-roster.md`. Leave the existing `run_name_check` unchanged; `run_current_member_check` is made date-aware in T030.

**⟶ Wait for Wave 2 to finish, then:**

- [x] T015 [US1] Update `brain.py` to carry `roster` with each entry and build the roster once per section with the debate date and chamber.
- [x] T016 [P] [US1] Update `editor_local.py`: add the participants block to the single-pass, chunk and long-debate final prompts per the contract, replace `reference_roles` and the role-hint text, and instruct the model to name only listed people and to write "a speaker" when unsure. Keep the chunk cap and conversational guard as they are.

**⟶ Wait for Wave 3 to finish, then:**

- [x] T017 [US1] Wire `main.py`: pass the roster to `summarize_debate`, store it with the debate through `update_debate_summary`, and merge `run_roster_name_check` into the QC flags next to the existing checks. Orchestration only (Principle III).
- [x] T018 [US1] Update `messenger.py` so a stored `roster_name_check: fail` withholds the summary through the existing withholding path, with a notice naming the person, and `no_roster_recorded` appears as a soft note only. Add the matching case to `test_messenger.py`.

**⟶ Wait for Wave 4 to finish, then:**

- [x] T019 [US1] Run `python -m pytest -q` and fix any existing test that pinned the old transcript speaker labels or the removed `reference_roles` argument (Principle IV: update tests whose contract changed).

**Checkpoint**: User Story 1 works on its own: rosters are built, shown to the model, stored, checked and enforced.

---

## Phase 4: User Story 2 - Contributions are credited to the right person and role (Priority: P1)

**Goal**: "the Minister argued…" is accepted only when a speaker in that office exists, and the role check finally runs.

**Independent Test**: the title-only Minister fixture produces `office_claim_check: fail` for a summary that credits the mover to "the Minister" (SC-002, SC-006).

### Tests for User Story 2

- [x] T020 [P] [US2] Extend `test_verification.py` with `run_office_claim_check`: claims such as "The Minister argued", "the Taoiseach said", "the Minister of State outlined" pass when a roster speaker holds that office on the debate date (use `Speaker.offices_on_date` from data-model.md), and fail with the claimed office in `office_claims_unmatched` when none does; a speaker who held the office before or after the debate date does not match; the `test_fixtures/debate_housing_title_only.xml` roster has no ministerial speaker, so the claim fails.
- [x] T021 [P] [US2] Extend `test_verification.py` with the role check: `run_role_check` no longer skips when the roster provides office kinds; a "Government" label needs a minister or minister-of-state office on the date or a government entry in the CSV; an "Opposition" label contradicting either fails; with no roster and an empty CSV it still skips. Cover the `role_check: fail` result with its `role_check_warnings`.

### Implementation for User Story 2

- [x] T022 [US2] Add `run_office_claim_check` to `verification.py` with a conservative pattern list for office claims (Minister, Minister of State, Taoiseach, Tánaiste, Ceann Comhairle, Cathaoirleach and their Irish titles) matched against `Speaker.offices_on_date` and `Speaker.capacities`. Return `office_claim_check` and `office_claims_unmatched`.
- [x] T023 [US2] Rework `run_role_check` in `verification.py` to take the roster and the reference: derive Government from `Office.kind` in (`minister`, `minister_of_state`) on the debate date, fall back to the CSV override, and never infer a label from party. Keep the return keys `role_check` and `role_check_warnings`.

**⟶ Wait for Wave 1 to finish, then:**

- [x] T024 [US2] Merge `run_office_claim_check` and the reworked role check into `main.py` QC flags, and extend `messenger.py` and `test_messenger.py` so `office_claim_check: fail` and `role_check: fail` withhold the summary with a notice naming the claim.
- [x] T025 [P] [US2] Add the office-claim rule to the participants block in `editor_local.py` ("credit an argument to an office only when a person listed above holds it") if not already present from T016, and extend its prompt test in `test_editor.py`.

**⟶ Wait for Wave 2 to finish, then:**

- [x] T026 [US2] Run `python -m pytest -q` and make it pass.

**Checkpoint**: User Stories 1 and 2 both work: wrong names and unsupported office claims are withheld.

---

## Phase 5: User Story 3 - A maintained reference of members and office holders (Priority: P2)

**Goal**: the operator can refresh, inspect and trust the reference; a run never proceeds with an empty one.

**Independent Test**: `python -m reference_members refresh` reports 176 and 61 members, and a run with no cache and no network stops before summarising (SC-004, SC-007).

### Tests for User Story 3

- [x] T027 [P] [US3] Extend `test_reference_members.py`: a failed refresh keeps an existing usable cache and reports its age; a missing or empty reference with no network raises a clear error instead of returning an empty object; counts per house and the duplicate-code error are reported; a v1 cache triggers a refresh; `member_as_of(code, date)` returns nothing for a date before the member's `Membership.start` and after a non-null `Membership.end`, and the right house when a member has memberships in both houses.

### Implementation for User Story 3

- [x] T028 [US3] Extend the `python -m reference_members` CLI: `refresh` prints counts per house, age and the number of office records; add `show <member_code|name>` and `offices-on <code> <date>`; keep `validate-csv`. Use `logging`, not `print` (Principle V).
- [x] T029 [US3] In `main.py`, stop the run before summarising when the reference is empty or unusable, with a message saying how to fix it, and log the reference age otherwise. No change to existing flags.

**⟶ Wait for Wave 1 to finish, then:**

- [x] T030 [US3] Make `run_current_member_check` in `verification.py` and `run_summary_reference_sanity` (used by `messenger.py` at report time) judge each named member as of the debate's date using `member_as_of`, not against today's current-member list (FR-004, US3 scenario 4): a member whose membership (data-model.md `Membership.start`, `Membership.end`) covers the debate date is not flagged, and one who had not yet joined is flagged. Pass the debate date from `main.py` and `messenger.py`; keep the existing return keys. Add the matching cases to `test_verification.py` and `test_messenger.py`.
- [x] T031 [P] [US3] Update `README.md` (a short "Reference members" section: refresh command, offline behaviour, the government/opposition CSV and what the tool will and will not label), as the constitution requires for user-visible behaviour.

**Checkpoint**: the reference can be refreshed, inspected and relied on offline.

---

## Phase 6: User Story 4 - People who are not members are named from the record (Priority: P3)

**Goal**: witnesses, officials and acting chairs are named only as the record labels them.

**Independent Test**: a committee debate with witnesses yields a roster whose non-members carry their `<from>` label and no party or constituency (spec User Story 4).

### Tests for User Story 4

- [x] T032 [P] [US4] Extend `test_speakers.py` and `test_parser_speakers.py`: `by="#"` speakers are marked `Speaker.is_member` false with `display_name` equal to the verbatim `<from>` text and no `party`, `represents` or `offices_on_date`; an unresolved member id falls back to the label; Irish titles (`An Cathaoirleach`, `An Leas-Chathaoirleach`, `Teachta`) are kept as written and treated as roles, not names; the acting-chair label with a deputy in brackets resolves to that member when the id is present.
- [x] T033 [P] [US4] Extend `test_verification.py`: a non-member name in a summary passes only if it appears in the roster as a non-member; a witness name not in the roster fails `roster_name_check`; an Irish title alone is not flagged as a person.

### Implementation for User Story 4

- [x] T034 [US4] Make any change T032 and T033 show is missing in `speakers.py` and `verification.py` (the core behaviour is built in T012 and T014, so this task may be small). Confirm the prompt block marks non-members "not a member of the Oireachtas" and that their label is never replaced.

**⟶ Wait for Wave 1 to finish, then:**

- [x] T035 [US4] Run `python -m pytest -q` and make it pass.

**Checkpoint**: all four stories work independently.

---

## Phase 7: Polish & Cross-Cutting Concerns

**Purpose**: prove the success criteria on real data and finish the documentation.

- [x] T036 Create `scripts/evaluate_identity.py` with `--resolve-all` (every `TLCPerson` code in `raw_data/` resolves), `--debate <id> --show-roster`, and `--set eval8 --summarise` (summarise the 8 stored debates used in the model comparison, print per-debate `names_not_in_roster`, unmatched office claims and flags, exit non-zero on any hard flag). `--show-roster` prints each speaker with party, constituency or panel and offices on the date (SC-008). Add `--time`, which prints the roster-building and lookup time per debate, excluding model time (SC-007). It reads the database and raw transcripts and writes only to the console and `/tmp` unless `--store` is given. Use `logging`, and keep it out of `main.py`.

**⟶ Wait for Wave 1 to finish, then:**

- [x] T037 Run quickstart scenarios 1 to 4 and 7 (`specs/002-accurate-speaker-identity/quickstart.md`) and record results: 233 of 233 identifiers resolved (SC-003), 176 and 61 members (SC-004), as-of office lookups (SC-005), non-member labels (P4).
- [x] T038 Run quickstart scenarios 5 and 6 with the local model (about 30 minutes): the Social Housing Passport debate no longer credits the mover to "the Minister" or is withheld (SC-002), and the 8-debate set has no name outside its roster (SC-001, SC-006). Report the per-debate table and the `--time` preparation figure against the 5-second limit (SC-007). Flag any remaining failure instead of loosening a check.

**⟶ Wait for Wave 2 to finish, then:**

- [x] T039 Run the full suite `python -m pytest -q` and `python3 .specify/extensions/companion/scripts/doctor.py`, and fix what they report for this feature.

**Checkpoint**: success criteria SC-001 to SC-008 are each backed by a run or a test.

---

## Dependencies & Execution Order

- **Setup (Phase 1)**: no dependencies.
- **Foundational (Phase 2)**: depends on Phase 1; blocks every story.
- **US1 (Phase 3)**: depends on Phase 2. MVP.
- **US2 (Phase 4)**: depends on Phase 2 and on US1's roster (T012, T013, T015) and the `verification.py` structure from T014; it edits `verification.py`, `main.py`, `messenger.py` after US1, so it runs after US1, not beside it.
- **US3 (Phase 5)**: depends on Phase 2, and T030 depends on the roster and date handling from US1; it edits `main.py`, `verification.py`, `messenger.py` and `reference_members.py`, so run it after US2.
- **US4 (Phase 6)**: depends on US1 (the behaviour is in `speakers.py` and `verification.py`); it mainly adds tests and closes gaps.
- **Polish (Phase 7)**: depends on the stories being complete.

**Shared files** (edit sequentially across stories): `verification.py` (T014, T022, T023, T030, T034), `main.py` (T017, T024, T029, T030), `messenger.py` (T018, T024, T030), `editor_local.py` (T016, T025), `test_verification.py` (T010, T020, T021, T033), `speakers.py` (T012, T034).

## Parallel Example

```text
# Phase 2, wave 1
T003 test_reference_members.py      T004 test_persistence_metrics.py

# Phase 3, wave 1 tests
T008 test_speakers.py   T009 test_parser_speakers.py   T010 test_verification.py   T011 test_editor.py
```

## Implementation Strategy

1. **MVP**: Phases 1, 2 and 3. That alone removes fabricated names and gives the model the roster.
2. **Next**: Phase 4 fixes the "Minister" misattribution and makes the role check real. Phases 3 and 4 are both P1; deliver them together if you want the reported failures closed.
3. Then Phases 5 and 6 (operator and non-member handling), then Phase 7 to prove it on the 8-debate set.
4. Old debates keep a null roster until re-summarised. That backfill belongs to spec `001-backfill-junk-summaries` (FR-013).

## Requirement Coverage

| Requirement | Tasks |
|---|---|
| FR-001, FR-002 | T003, T005 |
| FR-003 | T005, T027, T028, T029 |
| FR-004 | T003, T005, T030, T037 |
| FR-005 | T008, T012, T013 |
| FR-006 | T011, T016 |
| FR-007 | T012, T032 |
| FR-008 | T010, T014, T018, T033 |
| FR-009 | T020, T022, T024 |
| FR-010 | T003, T010 |
| FR-011 | T014, T022, T018, T024 |
| FR-012 | T005, T021, T023 |
| FR-013 | T004, T006 (no change to stored debates; backfill is spec 001) |
| FR-014 | T012, T016, T023 |
| SC-007 | T036, T038 |
| SC-008 | T006, T036 |
