# Feature Specification: Backfill Junk Summaries

**Feature Branch**: `n/a (work stays on main)`

**Created**: 2026-12-31

**Status**: Draft

**Input**: User description: "backfill the junk summaries still in the database and regenerate them with the current editor"

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Replace stored junk summaries with real ones (Priority: P1)

The tracker's database still holds summaries that were produced before the current editor and its quality guard existed. 22 of the 105 stored summaries (about 21%, dated 2026-02-12 to 2026-12-18) read as chat replies instead of debate summaries: they open with "Okay, here's…" or "That's an excellent summary…" or end by offering further help. The maintainer wants each of these regenerated from the stored debate transcript using the current editor, so the stored record contains only real summaries.

**Why this priority**: Stored summaries feed every future report. Until they are replaced, a junk summary is only kept out of a report by the withholding rule at publication time, and the debate it belongs to shows a "withheld" notice instead of content.

**Independent Test**: Run the backfill on the current database and count conversational summaries afterwards. Success is that every debate that could be regenerated has a real summary, and the remaining count equals the number of debates the editor refused to summarise.

**Acceptance Scenarios**:

1. **Given** a stored summary that reads as a chat reply and a stored transcript for the same debate, **When** the backfill runs, **Then** the summary is regenerated from the transcript and the new text replaces the old one.
2. **Given** a stored summary that is already a real summary, **When** the backfill runs, **Then** it is left unchanged and is not regenerated.
3. **Given** the editor still cannot produce a real summary for a debate after its retries, **When** the backfill runs, **Then** the existing stored summary is kept untouched, the debate is listed as unresolved, and the rest of the backfill continues.

---

### User Story 2 - See exactly what changed (Priority: P2)

The maintainer wants a record of the backfill so the result can be checked: which debates were found, which were regenerated, which stayed unresolved and why, and each regenerated summary's quality-check outcome (names, roles, chamber).

**Why this priority**: The summaries are produced by a small local model, and an earlier run showed it can still misattribute speakers or invent names. The maintainer needs to see what was replaced before trusting it or publishing it.

**Independent Test**: After a backfill, read the record and confirm every one of the 22 found debates appears exactly once with an outcome.

**Acceptance Scenarios**:

1. **Given** a completed backfill, **When** the maintainer reads the record, **Then** each found debate is listed once as regenerated, unchanged or unresolved, with the debate's date, chamber and title.
2. **Given** a regenerated summary that fails a name, role or chamber check, **When** the record is written, **Then** that failure is shown beside the debate.

---

### User Story 3 - Preview and re-run safely (Priority: P3)

The maintainer wants to see which debates would be regenerated before anything changes, and wants to run the backfill again later (for example after the model changes) without redoing work or damaging good summaries.

**Why this priority**: A full backfill takes tens of minutes, and later runs should only touch what is still broken.

**Independent Test**: Run in preview mode and confirm nothing in the database changed. Run the backfill twice and confirm the second run finds no conversational summaries beyond the unresolved ones.

**Acceptance Scenarios**:

1. **Given** preview mode, **When** the maintainer runs it, **Then** the list of debates that would be regenerated is shown and no stored summary changes.
2. **Given** a backfill that already completed, **When** it runs again, **Then** only debates that are still conversational are processed.
3. **Given** the backfill is interrupted part-way, **When** it is run again, **Then** the debates already regenerated are not redone and none is left half-written.

---

### Edge Cases

- A conversational summary whose stored transcript is missing or empty: the debate is reported as unresolved, and no placeholder summary is invented.
- A summary that mentions a chat phrase inside real content: it is judged by the same quality rule used when reports are published, so a summary is replaced only if that rule calls it conversational.
- A very long transcript (over 300,000 characters): it still goes through the editor's normal long-debate handling and must not stop the backfill.
- The model service is not running: the backfill stops before changing anything and says so.
- Some debates fail while others succeed: successful replacements are kept and failures are listed.
- A debate that has two stored summaries on the same date (for example separate sections of one bill): each one is handled on its own.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST find every stored summary that the current conversational-summary rule rejects, and MUST NOT select summaries the rule accepts.
- **FR-002**: The system MUST regenerate each selected summary from the debate's stored transcript using the current editor, including its retries and its guard against conversational output.
- **FR-003**: The system MUST replace a stored summary only with a summary that the same rule accepts, and MUST leave the existing summary in place when none is produced.
- **FR-004**: The system MUST store each replacement together with the quality-check results for that summary (names, roles, chamber) so reports reflect them.
- **FR-005**: The system MUST list every debate it found with one outcome (regenerated, unchanged or unresolved), plus the reason for any unresolved debate.
- **FR-006**: The system MUST offer a preview that lists the debates which would be regenerated and changes nothing.
- **FR-007**: The system MUST be safe to re-run: debates that already have an accepted summary are skipped.
- **FR-008**: The system MUST continue past a failure on one debate and finish the others.
- **FR-009**: The system MUST report progress while it runs and a final count of regenerated, unchanged and unresolved debates.
- **FR-010**: The system MUST NOT alter debates that have no conversational summary, nor any data other than the summaries and their quality-check results.
- **FR-011**: The system MUST NOT rewrite or republish reports that were already issued. Newly generated reports use the corrected summaries.

### Key Entities *(include if feature involves data)*

- **Stored debate**: one debate's record, with its date, chamber, bill, full transcript, current summary and quality-check state.
- **Conversational summary**: a stored summary that reads as a chat reply or a chat offer instead of a summary of the debate, as judged by the project's existing publication rule.
- **Backfill record**: the list of debates found, with each outcome and quality-check result, written at the end of a run.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: After a run, no stored summary is conversational except for debates listed as unresolved; the starting count is 22.
- **SC-002**: Every one of the 22 found debates appears in the backfill record exactly once.
- **SC-003**: A preview run changes no stored summary and finishes in under one minute.
- **SC-004**: A second run on the same data processes zero debates apart from the unresolved ones.
- **SC-005**: At least 90% of the debates found are regenerated, with the rest listed as unresolved with a reason. A debate the editor refuses is better left alone than filled with a bad summary.
- **SC-006**: A full run finishes in under two hours on the maintainer's machine, using the local model only and no outside service.

## Assumptions

- The maintainer's reports are read by people who rely on summaries being faithful. Consistent with the project constitution, an unverifiable or conversational summary is withheld instead of being published.
- "Current editor" means the summarisation behaviour on the main branch at run time, including the chunk-note cap and guard, using whichever local model is configured then.
- The 22 figure is the count at 2026-12-31. The backfill works from the live database, so the real number may differ.
- All 22 have a stored transcript (checked on 2026-12-31). A missing transcript is still handled as unresolved.
- A regenerated summary replaces the old text in place. The old text is not kept, because it is the junk being removed, and git does not track the database.
- Debates the editor still cannot summarise stay as they are. They remain withheld at report time and are retried by a later backfill.
- Reports already committed to the repository are not regenerated by this feature. They can be refreshed in a separate step.
- Wherever a run happens, it uses the existing local model service. Running it for real needs that service available.
