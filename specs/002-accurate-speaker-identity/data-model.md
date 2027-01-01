# Data Model: Accurate Speaker Identity

Entities from the spec, with the fields, relationships and rules that the design needs. Types are descriptive; the persisted shapes are in `contracts/`.

## Member (reference record)

One TD or Senator in the current terms.

| Field | Meaning |
|---|---|
| `member_code` | Official identifier, e.g. `Eoin-Ó-Broin.D.2016-10-03`. Unique key. Equals the code in the record's `TLCPerson href` and the API's `memberCode`. |
| `full_name` | API `fullName` (e.g. `Ged Nash`). The formal first name appears only in `member_code` (`Gerald-Nash.D.2011-03-09`), and the name in that identifier is also an accepted alias (`Gerald Nash`). |
| `show_as` | Name as the debate record displays it (e.g. `Ged Nash`). Canonical display name in prompts and reports. |
| `first_name`, `last_name` | From the API. |
| `aliases` | Derived, normalised accepted forms (see rules). |
| `memberships[]` | Membership records. |
| `offices[]` | Office records. |

**Rules**
- `member_code` is unique; a refresh that yields a duplicate stops with an error.
- `aliases` is rebuilt from the other fields on every refresh and never edited by hand.
- A bare surname is not an alias. It resolves only through the lookup rule for ambiguity.

## Membership

| Field | Meaning |
|---|---|
| `house` | `dail` or `seanad`. |
| `house_no` | 34 or 27 in the current terms. |
| `start`, `end` | Date range; `end` may be empty (current). |
| `parties[]` | `{party, start, end}` so a party change is dated. |
| `represents` | `{type: constituency|panel, code, show_as}`. |

**Rules**: a member can have several memberships (a Senator later elected a TD). The membership used for a debate is the one whose house matches the debate's chamber and whose range contains the debate date.

## Office

| Field | Meaning |
|---|---|
| `name` | e.g. `Minister for Housing, Local Government and Heritage`. |
| `start`, `end` | Date range; `end` empty means current. |
| `kind` | Derived: `minister`, `minister_of_state`, `chair` (Ceann Comhairle, Leas-Cheann Comhairle) or `other`. |

**Rules**: `kind` is derived from the office name by fixed prefixes, never guessed from party. A member is on the government side on a date only when they hold a `minister` or `minister_of_state` office that day, or appear in the government list of the override file.

## Speaker (in one debate)

One recorded speaker in one debate.

| Field | Meaning |
|---|---|
| `record_id` | The `by` eId, e.g. `EoinOBroin`, or empty. |
| `label` | The record's `<from>` text, verbatim. |
| `capacities[]` | The `as` role labels this speaker spoke in, possibly empty (e.g. `Minister for Public Expenditure, …`). |
| `member_code` | Resolved member, or null. |
| `is_member` | True when `member_code` is set. |
| `display_name` | `Member.show_as` (the name the debate record displays, e.g. `Ged Nash`) for members; the verbatim `label` for non-members. The name in the member's identifier (`Gerald Nash`) is an accepted alias, not the display form. |
| `party` | Party on the debate date, or null for non-members. |
| `represents` | Constituency or panel name on the debate date, or null for non-members. |
| `offices_on_date[]` | Offices held on the debate date (`Office.name` with `Office.kind`), each listed once; empty for non-members. |
| `house` | `dail` or `seanad`: the house the member sat in for this debate, or null. |
| `side` | `government` (a minister or minister of state on the date, or listed in the maintainer CSV), `opposition` (listed in the maintainer CSV), or null. Party alone never sets it. |
| `in_reference` | False when the record names a member the reference does not contain. |
| `speech_count` | Speeches in this debate (for ordering in the roster). |
| `word_count` | Words spoken in this debate. A claim that an office holder "argued", "outlined", "explained" and similar needs a holder who spoke at least 25 words (`MIN_ARGUMENT_WORDS`); rosters without a word count are not held to this. |

**Rules**
- Resolution: `record_id` → TLCPerson `href` → `member_code` → Member. No match for a non-empty `record_id` leaves `member_code` null, logs a warning and keeps the label.
- A non-member is never given a member's name, nor any party or office.
- A member who speaks in two capacities in one debate (as themselves and as Minister) is one roster entry with both capacities listed.

## Debate roster

The set of Speakers for one debate section, ordered by `speech_count` descending, together with the debate date and chamber.

| Field | Meaning |
|---|---|
| `debate_date`, `chamber` | From the debate record. |
| `speakers[]` | Speaker records; each carries its own `offices_on_date`. |

**Rules**: the roster is stored with the debate as JSON (`speaker_roster`); it is created once, when the debate is summarised, and reused by checks and reports. It contains only people recorded as speaking in that debate.

## Identity flag

A recorded finding from the checks; stored with the existing QC flags.

Keys are the QC flag keys defined in `contracts/speaker-roster.md` section 4.

| Flag (QC key) | Raised when | Effect |
|---|---|---|
| `roster_name_check: fail`, with `names_not_in_roster` | A person named in the summary matches no roster speaker and their full name is absent from the transcript. | Hard: withhold. |
| `names_mentioned_not_speaking` | A person named in the summary matches no roster speaker but their full name appears in the transcript. | Soft. |
| `ambiguous_surnames` | A bare surname matches two or more roster speakers. | Soft. |
| `office_claim_check: fail`, with `office_claims_unmatched` | The summary credits an argument to an office and no roster speaker held it on the debate date. | Hard: withhold. |
| `role_check: fail`, with `role_check_warnings` | A Government or Opposition label contradicts the roster, the offices on the date, or the override file. | Hard: withhold. |
| `no_roster_recorded` | The debate has no stored roster (older rows). | Soft. |

## Relationships

```mermaid
erDiagram
    MEMBER ||--o{ MEMBERSHIP : has
    MEMBER ||--o{ OFFICE : held
    DEBATE ||--|| ROSTER : has
    ROSTER ||--o{ SPEAKER : lists
    SPEAKER }o--o| MEMBER : "resolves to"
    DEBATE ||--o{ IDENTITY_FLAG : "checked into"
```

## State transitions

- **Reference cache**: `absent` or `v1` or `older than 7 days` → refresh → `v2 current`. Refresh failure with no usable cache stops the run (spec edge case); a failure with a usable cache keeps it and logs its age.
- **Debate**: `unsummarised` → summarised with `speaker_roster` set → checked (flags recorded) → published or withheld. Rows from before this change stay at `no roster` until re-summarised.
