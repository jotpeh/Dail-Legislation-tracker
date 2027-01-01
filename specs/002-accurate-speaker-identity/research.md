# Research: Accurate Speaker Identity

All findings below were measured on 2026-12-31 against the stored transcripts in `raw_data/` (176 XML files), the live Oireachtas members API, and the code on `main`. No Technical Context item remains "NEEDS CLARIFICATION"; the one residual risk is recorded in R2.

## R1. Why the model gets names and roles wrong today

**Decision**: fix the input, not the model. The summariser is given only `EoinOBroin: …`-style labels, so it invents first names and credits arguments to whichever office it sees in the bill title.

**Evidence**:
- `parser.py` turns each speech into `<by-attribute without "#">: <text>` and uses `"Unknown"` when `by` is missing. It never reads the `as` capacity attribute or the `<from>` label.
- 9,788 of 38,799 stored speeches (25%) have `by="#"` (no member identity); these become `Unknown` or a bare label.
- In the 8-debate evaluation, the 4B model produced a surname with zero occurrences in the transcript ("Rónán Crowe"), and all three models credited the Social Housing Passport mover (`EoinOBroin`) to "the Minister". The word "Minister" appears there only in the bill's title.
- `run_role_check` returns `"skip"` whenever the government and opposition sets are both empty. They are: `data/government_opposition.csv` holds only the header and the cache has `government: []`, `opposition: []`. So the role check has never run, and the "Reference role hints" block in `editor_local.py` is empty.

**Alternatives considered**: a bigger model (measured: 12B and 14B were 2.9–3.1× slower and still misattributed the same speaker; 12B raised more name flags than 4B); post-hoc name correction by fuzzy matching (cannot recover who said what).

## R2. Source of speaker identity: the XML record, not eId guessing

**Decision**: resolve each speech's `by="#<eId>"` through the document's own `<TLCPerson eId=… href="/ie/oireachtas/member/id/<memberCode>" showAs=…>` table, then join `memberCode` to the members API.

**Evidence**:
- 233 distinct TLCPerson member codes appear in the stored transcripts. All 233 exist in the API (Dáil 34 plus Seanad 27). Unresolved: 0.
- Deriving the member from the eId text is unreliable: normalising `showAs` reproduces the eId for only 216 of 233 (93%). Counter-examples: `GeraldNash` for "Ged Nash", `MarianHarkinIND`, `JamesGeogheganFG`, `AengusOSnodaighSF`.
- Speeches carry `as="#Minister_for_…"` and a `<from>` such as "Minister for Public Expenditure, … (Deputy Jack Chambers)". 2,754 of 9,401 Dáil speeches carry an `as` role.
- Witnesses, officials and acting chairs have `by="#"` and a label in `<from>` ("Mr. Graham Doyle", "An Leas-Chathaoirleach").

**Residual risk**: the TLCPerson table might omit a speaker in some future file. The plan handles it by falling back to the `<from>` label and marking the speaker unresolved (spec edge case).

**Alternatives considered**: matching names in the transcript text against the reference (loses the one-to-one link between speech and person); using the API's debate endpoint (same XML underneath).

## R3. Reference store: extend the JSON cache

**Decision**: keep `data/members_cache.json` as the single offline reference, move it to schema v2 and add a version field so a v1 file triggers a refresh.

**Rationale**: the constitution names this file as the cached reference (Principle II). It is tracked, diffable, works offline, and parses in milliseconds. A v2 file for 237 members is about 0.3 MB.

**Alternatives considered**:
- A SQLite members table: date queries are easy, but the DB is gitignored, so a fresh clone must refresh first, and it adds a migration and a second source of truth. Rejected.
- A new file under another name: would need a constitution amendment for no gain.

## R4. What the members API provides

**Decision**: use one request per house with `limit=500`: `GET /v1/members?chamber=dail&house_no=34&limit=500` and `chamber=seanad&house_no=27`.

**Evidence**: Dáil 34 returned 176 members (0.7 MB, 0.1 s), Seanad 27 returned 61 (0.3 MB, 0.1 s). Each member has `memberCode`, `fullName`, `firstName`, `lastName`, `memberships[]` with `dateRange`, `house`, `parties[]` (each with its own `dateRange`), `represents[]` (constituency for the Dáil; panel for the Seanad, e.g. "Administrative Panel") and `offices[]` with `officeName.showAs` and `dateRange`. 80 office records exist in the Dáil data, including ministries and Ceann Comhairle. Only 2 Dáil memberships carry an end date, so members who left during the term are few but real. No two Dáil members share a full name.
Party counts for current Dáil members: Fianna Fáil 48, Sinn Féin 39, Fine Gael 38, Independent 15, Social Democrats 12, Labour 11, others 13.

**Open item**: the house numbers (34 and 27) are constants for now. They are made configurable and recorded in the cache. Whether the API can list the current house numbers was not verified; if not, a new term needs a one-line change plus a refresh.

**Alternatives considered**: paging 50 at a time as the current code does (more requests, no benefit); no house filter (returns historic members, 10× larger).

## R5. As-of-date semantics

**Decision**: every question to the reference takes a date: `member_as_of(code, date)` returns party, constituency/panel and the offices whose `dateRange` contains the date. Debate date comes from the debate record already stored.

**Rationale**: ministries change within the window. Example from the API: Peter Burke held "Minister for Enterprise, Tourism and Employment" from 2025-06-02 to 2026-11-06; Colm Brophy's office title changed on 2025-06-05. Stored debates span 2026-02-12 to 2026-12-18, so using today's offices would mislabel some.

## R6. Government and opposition labels

**Decision**: derive "Minister" and "Minister of State" from office data (government side by definition). Keep `data/government_opposition.csv` as the maintainer-owned override for party-based Government and Opposition labels, and never emit those labels without one of the two.

**Rationale**: which parties form the government is not in the members data. Inferring it from party counts would be a guess, which Principle I forbids.

**Alternatives considered**: hard-code the governing parties (goes stale; no source), ask the model (forbidden by FR-014).

## R7. Name matching rules

**Decision**: an alias table per member built from: API `fullName`, record `showAs`, `firstName lastName`, with and without fadas, with and without apostrophes, and with the titles Deputy, Senator, Teachta, Minister stripped. A bare surname matches only if exactly one roster speaker has it; with two or more it is an "ambiguous surname" soft flag.

**Evidence for the need**: `Ó Broin` appears as `EoinOBroin` in the record and "Eoin O Broin" or "Ó Broin" in text; "Ged Nash" is "Gerald Nash" in the API; `O’Reilly` uses a typographic apostrophe in some summaries.

**Alternatives considered**: edit-distance matching (would accept near-misses like "Keira Keogh" for a real name); exact full-name only (too many false flags, as the 12B run showed).

## R8. Office-claim check

**Decision**: detect phrases that credit an argument to an office ("The Minister argued", "the Taoiseach said", "the Minister of State outlined") and require a roster speaker whose capacity or office on the debate date matches. No match: flag `office_claim_unmatched` and withhold.

**Rationale**: this is exactly the Social Housing Passport failure. The roster there has no speaker in a ministerial capacity, so the claim fails. It is deterministic and needs no model.

**Limit**: it catches an unsupported office claim, not a swap between two Ministers in the same debate. The summary then names them, and the name-in-roster check plus the roster in the prompt cover that.

## R9. Where the roster is stored

**Decision**: add a nullable `speaker_roster` JSON column to `debates` and store the roster at summarisation time. Existing rows stay null. Checks on a null-roster debate fall back to reference-only checks as of the debate date and report a soft flag ("no roster recorded").

**Rationale**: `verification` and `messenger` run on stored data and may run long after the XML was fetched. Rebuilding rosters for old debates is a re-summarisation step already covered by spec `001-backfill-junk-summaries` and is out of scope here (FR-013).

**Alternatives considered**: re-parse the XML at report time (couples reporting to raw files, which are generated artifacts); embed the roster in `qc_flags` (mixes data and verdicts).

## R10. Evaluation

**Decision**: a repo script `scripts/evaluate_identity.py` re-runs the 8-debate set used in the model comparison and reports, per debate: names not in the roster, unmatched office claims, and flags. This reproduces SC-001 and SC-002 without hand reading.

**Rationale**: the existing harness is under `/tmp` and not in the repository.

## R11. Parser format change and downstream effects

**Decision**: change the transcript line label from the raw eId to the canonical display name (plus the capacity when the speech carries one). The old name check in `verification.run_name_check` compares summary names to the transcript text; richer labels give it more real names to match, not fewer. `raw_transcript` is stored as text, so old rows keep the old format and remain readable.

**Risk**: `test_verification.py` and `test_editor.py` pin some transcript shapes; they are updated in the same change (Principle IV).
