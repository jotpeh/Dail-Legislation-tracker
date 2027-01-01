# Feature Specification: Accurate Speaker Identity

**Feature Branch**: `n/a (work stays on main)`

**Created**: 2026-12-31

**Status**: Draft

**Input**: User description: "Improve the quality of the output instead of pipeline efficiency: ensure the named entities in the debates, such as members of parliament (TDs), ministers and senators, are represented correctly by name and that their contributions are correctly identified. This may require a database of current TDs, Senators and members of government that can be referenced when the process is run."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Every named person is correct (Priority: P1)

A reader of a weekly report sees a summary of a debate. Every TD, Senator and Minister named in it must be a real person who took part in that debate, with their name written the way the official record writes it. Today the summariser is shown speakers as bare record labels (for example `EoinOBroin`) and has to guess the rest. In the evaluation of 8 stored debates it produced one surname that appears nowhere in the debate transcript ("Rónán Crowe") and several first-name and surname combinations that do not match the record.

**Why this priority**: A wrong name in a report about real legislators is the most serious fault the tool can produce. The project constitution makes verified, source-grounded summaries non-negotiable.

**Independent Test**: Summarise a fixed set of stored debates and check every person named in each summary against the list of people recorded as speaking in that debate. Success is no name outside that list.

**Acceptance Scenarios**:

1. **Given** a debate in which a member speaks, **When** the summariser is given the debate, **Then** it is also given that member's full official name, house, party and constituency or panel, so it does not have to infer them.
2. **Given** a summary that names someone who did not speak in the debate, **When** quality checks run, **Then** the summary is flagged and withheld from reports.
3. **Given** a member named with a short or alternative form ("Deputy Ged Nash", "Eoin O Broin"), **When** the summary is checked, **Then** it is matched to the same person as the name the official record displays ("Ged Nash", "Eoin Ó Broin"), the formal name in the member's official identifier ("Gerald Nash") is accepted as another form of the same person, and the summary is not flagged.

---

### User Story 2 - Contributions are credited to the right person and role (Priority: P1)

A summary says who argued what: the Minister, the opposition mover, a named Senator. Each such claim must credit the person who actually said it, in the office they actually held on the debate date. In the evaluation, all three models credited an opposition bill-mover's arguments to "the Minister" in the Social Housing Passport debate, because the word "Minister" appeared only in the bill's title. No existing check caught it.

**Why this priority**: Crediting a statement to the wrong office holder, or to the Government instead of the Opposition, misrepresents the political record as seriously as a wrong name does.

**Independent Test**: Summarise a debate where the only mention of a Minister is in the bill's title and confirm the summary does not credit anyone's argument to "the Minister".

**Acceptance Scenarios**:

1. **Given** a debate with a Minister who spoke, **When** a summary credits an argument to "the Minister", **Then** the Minister named matches a person recorded as speaking in that office in the debate.
2. **Given** a debate with no Minister speaking, **When** a summary credits an argument to "the Minister", **Then** the summary is flagged and withheld.
3. **Given** a member who held a ministerial office for only part of the year, **When** a debate on a date outside that period is summarised, **Then** the member is not described as holding that office.

---

### User Story 3 - A maintained reference of members and office holders (Priority: P2)

The maintainer wants one dependable reference of TDs, Senators and members of government, drawn from the official Oireachtas data, that the tool consults every time it runs. It records each member's name and alternative forms, house, party, constituency or panel, and the offices they have held with start and end dates. It can be refreshed on demand, works offline after a refresh, and can answer "who held what on this date?".

**Why this priority**: Stories 1 and 2 depend on it. The current reference holds 232 names only. Its government and opposition lists are empty, so the role hints given to the summariser are empty, and it only knows people who are members today, so a TD who left part-way through the year looks like a stranger in the earlier debates.

**Independent Test**: Refresh the reference, then confirm the count of members matches the official data for each house, and that a date-specific question about a ministerial office returns the right person.

**Acceptance Scenarios**:

1. **Given** a refresh, **When** it completes, **Then** every member of the current Dáil and Seanad appears exactly once with their house, party and constituency or panel.
2. **Given** a member who held a ministerial office between two dates, **When** the reference is asked about a date inside and outside that range, **Then** it answers correctly for both.
3. **Given** no network, **When** the tool runs after an earlier refresh, **Then** it uses the stored reference and says how old it is.
4. **Given** a member who left or joined part-way through the period covered by stored debates, **When** an earlier debate is checked, **Then** the member is judged as of that debate's date and not as of today.

---

### User Story 4 - People who are not members are named from the record (Priority: P3)

Committee hearings and some debates include witnesses, officials and chairs who are not members: a department secretary general, an agency chief executive, an acting Cathaoirleach. About a quarter of all recorded speeches (9,788 of 38,799 in the stored transcripts) carry no member identity at all. The tool must name these people only from the label the record gives them, and must not guess or substitute a member's name.

**Why this priority**: These speakers are most of the committee material, and a guessed name for a witness is as damaging as a wrong member name. They matter less than members because they appear mostly in committee reports.

**Independent Test**: Summarise a committee debate with witnesses and confirm any witness named appears in the record under the same label and title.

**Acceptance Scenarios**:

1. **Given** a speech by someone with no member identity, **When** the debate is prepared, **Then** that speaker is labelled exactly as the record labels them and marked as not a member.
2. **Given** a summary that names such a speaker, **When** it is checked, **Then** the name is accepted only if the record contains it.

---

### Edge Cases

- Two members share a surname in one debate: names are matched on the full official name, and a bare surname with two possible matches is flagged as ambiguous.
- Names with fadas and apostrophes in several spellings (Ó Broin, O'Broin, O Broin, Ó Laoghaire): all forms match the same member.
- A member speaks in both houses over the period (for example a Senator later elected a TD): the house and party shown are the ones for the debate date.
- A member changes party part-way through the year: the party shown is the one on the debate date.
- A member's speeches are recorded under an identity the reference does not contain: the debate is flagged and the label from the record is used, and the tool does not drop the speech.
- The official data source is unreachable and no stored reference exists: the run stops before summarising and says why, and never summarises with an empty reference.
- A speech is spoken in an official capacity but the member is named in the label ("Minister for Housing (Deputy James Browne)"): the member and the office are both captured.
- Irish-language titles and forms (An Cathaoirleach, An Leas-Chathaoirleach, Teachta): they are kept as written in the record and treated as roles, not names.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The system MUST keep a reference of every TD and Senator in the current Dáil and Seanad terms, drawn only from the official Oireachtas data.
- **FR-002**: For each member the reference MUST hold the official name, accepted alternative spellings, house, party, constituency or panel, and every ministerial or other office held, each with a start and an end date.
- **FR-003**: The reference MUST be refreshable on demand, MUST be usable offline after a refresh, and MUST report its age. A run MUST NOT proceed with an empty reference.
- **FR-004**: The reference MUST answer questions about a specific date: who a member is, which party they belonged to, and which office they held on that date.
- **FR-005**: The system MUST identify each speaker of each speech using the identity in the official record, not the summariser's guess, and MUST resolve member speakers to the reference.
- **FR-006**: The summariser MUST be given, for every debate, the list of people who spoke in it with their official name, house, party, constituency or panel, and the office held on the debate date, and MUST be told to name only those people.
- **FR-007**: A speaker who is not a member MUST be labelled exactly as the record labels them and marked as not a member.
- **FR-008**: Every person named in a summary MUST be checked against the people recorded as speaking in the debate. A summary naming someone who did not speak and whose full name does not appear in the debate transcript MUST be flagged and withheld from reports. A person who did not speak but is named in the transcript (for example an official thanked by a member) MUST be recorded as a soft note and MUST NOT cause withholding.
- **FR-009**: Every claim that credits an argument to an office ("the Minister", "the Minister of State", "the Taoiseach", "the Ceann Comhairle") MUST be checked against the offices recorded for the debate's speakers. A claim with no matching speaker MUST be flagged and withheld.
- **FR-010**: Name matching MUST treat accepted alternative spellings, fadas, apostrophes and titles (Deputy, Senator, Teachta, Minister) as the same member, and MUST flag a bare surname that could mean two speakers.
- **FR-011**: Each flagged summary MUST record which check failed and the person or claim concerned, so a maintainer can review it.
- **FR-012**: The system MUST keep the existing government and opposition override file working and MUST NOT label anyone Government or Opposition unless the record or that file supports it.
- **FR-013**: The change MUST not alter what is stored for debates that were already summarised, except through a separate re-summarisation run requested by the maintainer.
- **FR-014**: The system MUST NOT take any name, party or office from the language model's own knowledge.

### Key Entities *(include if feature involves data)*

- **Member**: a TD or Senator. Holds the official name, accepted alternative forms, a stable official identifier, and the member's house memberships.
- **Membership**: a member's period in a house, with party and constituency or panel, each with start and end dates.
- **Office**: a ministerial or other position held by a member for a date range (for example Minister for Housing, Local Government and Heritage).
- **Speaker in a debate**: one recorded speaker in one debate. Holds the label shown in the record, the member it resolves to (if any), the role the speaker spoke in, and whether the speaker is a member.
- **Debate roster**: the list of speakers in one debate, passed to the summariser and to the quality checks.
- **Identity flag**: a recorded quality finding of the kind "name not in roster", "office claim with no matching speaker" or "ambiguous surname".

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: On the 8-debate evaluation set, no summary names a person who does not appear in that debate's speaker list (the starting count is 1 fabricated surname and 4 to 11 name-check flags, depending on the model).
- **SC-002**: On the same set, the Social Housing Passport debate no longer credits the mover's arguments to "the Minister". The starting state is that all 3 models did.
- **SC-003**: 100% of the 233 distinct member identities that appear in the stored transcripts resolve to a member in the reference.
- **SC-004**: After a refresh, the reference holds every member of the current Dáil (176) and Seanad (61), each exactly once, matching the official counts.
- **SC-005**: For every ministerial office in the official data, a date-specific question returns the correct holder for dates inside the range and none for dates outside it.
- **SC-006**: A summary that names a non-speaker or credits an unrecorded office is withheld from reports in every case tested, with the failed check recorded.
- **SC-007**: A refresh takes under two minutes, and a run using the stored reference adds under five seconds of preparation time per debate.
- **SC-008**: For any debate, the maintainer can see in one place which people spoke in it and in what office on that date, from the roster stored with the debate, and the evaluation script can print it for a chosen debate.

## Assumptions

- The official Oireachtas data is the only source of names, parties and offices, as the project constitution already requires.
- "Current terms" means the 34th Dáil and the 27th Seanad. The reference is checked against the debate date, so members who left or joined during the term are handled by date.
- The official record of each debate already carries the speaker's identity, the capacity they spoke in, and the display label for the great majority of speeches. A quarter of speeches carry no member identity and are handled as Story 4 describes.
- Which parties are in government changes and is not part of the member data. The existing maintainer-owned government and opposition file stays the source for that label, and nothing is labelled Government or Opposition without it. A ministerial office in the official data is enough to say "Minister".
- Re-summarising already-stored debates with the new reference is a separate request (see the backfill spec) and is not done by this change.
- The reference is refreshed by the maintainer or at the start of a run when it is older than a week, as it is today.
- The summaries stay in English. Irish-language titles are kept as the record writes them.
- The evaluation set is the 8 stored debates used in the model comparison (1,137 to 309,151 characters).
