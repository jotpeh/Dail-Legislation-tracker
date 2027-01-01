# Contract: speaker lines, stored roster and prompt block

Three interfaces between modules. They are internal to the pipeline but are written down because tests pin them and the summariser's prompt depends on them.

## 1. Parser output: section transcript

`parser.parse_debate_sections(xml_content)` today returns `{section_id: text}`. It will return `{section_id: SectionRecord}` where:

```text
SectionRecord
  transcript : str                 # speech blocks, see line format
  roster     : list[Speaker]       # see roster JSON below, before resolution to members
```

`brain.py` keeps passing `transcript` to the editor exactly as before and adds the section's raw `speakers` to each entry. `main.py` turns them into the stored roster with `speakers.build_roster(speakers, reference, debate_date, chamber)`, which adds party, constituency or panel, offices, `side` and `in_reference`. Speakers with no identity and no label, and generic labels such as "A Deputy", are left out of the roster (their speeches stay in the transcript).

### Speaker line format (inside `transcript`)

One speech per block, blocks separated by a blank line, as today:

```text
<speaker label>: <paragraphs joined with newlines>
```

`<speaker label>` is built from the record, never from the model:

| Speech | Label |
|---|---|
| Member, no capacity | `show_as` of the member, e.g. `Eoin Ó Broin` |
| Member, speaking in an office (`as` present) | `show_as (office)`, e.g. `Jack Chambers (Minister for Public Expenditure, Infrastructure, Public Service Reform and Digitalisation)` |
| Not a member (`by="#"`) | The record's `<from>` text, verbatim, e.g. `Mr. Graham Doyle`, `An Leas-Chathaoirleach` |
| Member id present but not in the reference | The record's `<from>` text, verbatim (and a warning is logged) |

Guarantees: a label never contains a name that is not in the record for that speech; a non-member label is never replaced by a member's name; the old `Unknown:` label is not produced when `<from>` has text.

## 2. Stored roster (`debates.speaker_roster`, JSON text)

```json
{
  "debate_date": "2026-02-12",
  "chamber": "Dáil",
  "speakers": [
    {
      "record_id": "EoinOBroin",
      "label": "Deputy Eoin Ó Broin",
      "display_name": "Eoin Ó Broin",
      "is_member": true,
      "member_code": "Eoin-Ó-Broin.D.2016-10-03",
      "capacities": [],
      "offices_on_date": [],
      "house": "dail",
      "side": null,
      "in_reference": true,
      "party": "Sinn Féin",
      "represents": "Dublin Mid-West",
      "speech_count": 14,
      "word_count": 2541
    },
    {
      "record_id": "",
      "label": "Mr. Graham Doyle",
      "display_name": "Mr. Graham Doyle",
      "is_member": false,
      "member_code": null,
      "capacities": [],
      "offices_on_date": [],
      "house": null,
      "side": null,
      "in_reference": false,
      "party": null,
      "represents": null,
      "speech_count": 5,
      "word_count": 61
    }
  ]
}
```

Rules: `offices_on_date` is a list of `{"name", "kind"}`; `speakers` is ordered by `speech_count` descending; `offices_on_date` and `party` are computed for `debate_date` and are empty or null for non-members; column is NULL for debates stored before this change. A null roster is valid input to every check and produces `no_roster_recorded`.

## 3. Prompt block given to the model

Added to the system prompt of both the single-pass and the chunk passes, and to the final consolidation pass of long debates:

```text
Participants in this debate (the only people you may name):
- Eoin Ó Broin, TD, Sinn Féin, Dublin Mid-West
- Jack Chambers, TD, Fianna Fáil, Minister for Public Expenditure, Infrastructure, Public Service Reform and Digitalisation
- Mr. Graham Doyle (not a member of the Oireachtas)

Name only the people listed above, spelled exactly as listed. Credit an argument to an office
(for example "the Minister") only when a person listed above holds that office. If you are unsure
who said something, write "a speaker" instead of guessing.
```

Rules: at most 40 entries, highest `speech_count` first, with a final line `…and N others` when truncated. The block replaces today's "Reference role hints" block. It contains only data from the roster, never model-generated text.

## 4. Check results (stored in existing QC flags)

New keys merged into `qc_flags`; existing keys keep their meaning.

| Key | Values |
|---|---|
| `roster_name_check` | `pass` \| `fail` \| `skip` |
| `names_not_in_roster` | list of names matching no speaker and absent from the transcript |
| `names_mentioned_not_speaking` | list of names matching no speaker but present in the transcript (soft) |
| `ambiguous_surnames` | list of surnames |
| `office_claim_check` | `pass` \| `fail` \| `skip` |
| `office_claims_unmatched` | list of claimed offices |
| `role_check` | now `pass` / `soft_fail` / `fail`; `skip` only when neither the roster nor the override file gives a role |
| `no_roster_recorded` | `true` when the debate has no stored roster |

`messenger.py` withholds a summary when `roster_name_check`, `office_claim_check` or `role_check` is `fail`, through the same path and notice as the existing QC withholding.
