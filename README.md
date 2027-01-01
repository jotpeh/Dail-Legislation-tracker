# Oireachtas Legislative Tracker

A small command-line tool that pulls current Irish legislation, identifies recent debates, summarises them with a local LLM, and generates weekly reports for the Dáil, Seanad, and Committees.

## What it does
- Fetches active bills from the Oireachtas API
- Backfills the earliest known initiation date for each bill
- Finds relevant debates and summarises them locally
- Names speakers from the official debate record and checks each summary against them
- Produces separate weekly reports per chamber

## Usage
```bash
python3 main.py
```

Debug mode and a limiter for quick testing:
```bash
python3 main.py --debug --limit-bills 3
```

## Outputs
Reports are written to:
- `report_dáil_YYYY_WW.md`
- `report_seanad_YYYY_WW.md`
- `report_committee_YYYY_WW.md`

An initiation-date dataset is also exported as `active_bills_initiation.csv`.

## Reference members
Summaries are checked against a dated reference of TDs and Senators (name, party,
constituency or panel, and the offices they held, each with dates) built from the
Oireachtas members API for the 34th Dáil and 27th Seanad and stored in
`data/members_cache.json`.

```bash
python -m reference_members refresh                       # rebuild from the API
python -m reference_members show "Ged Nash"               # one member's record
python -m reference_members offices-on <member_code> 2026-12-01
python -m reference_members validate-csv
```

- The cache is refreshed automatically when it is older than a week, and the pipeline
  works offline from the stored copy. If there is no usable reference, a run stops before
  summarising and tells you to refresh.
- Each debate's speakers come from the debate record itself. The summariser is told who
  spoke, with their party and office on the debate date, and may name only those people.
  People who are not members (witnesses, officials) keep the label the record gives them.
- A summary is withheld from reports if it names someone who did not speak in the debate,
  credits an argument to an office no speaker held ("the Minister argued…"), or uses a
  Government/Opposition label the record does not support. The reason is shown in the report.
- Before withholding, the pipeline asks the summariser to write the summary again, up to
  twice, telling it the specific errors and who actually made each argument. The chunk
  notes are reused, so a retry repeats only the final pass. The number of retries is stored
  as `identity_retries` in the debate's QC flags.
- If the checks still fail after the retries, one more attempt is made with a larger model
  (`gemma3:12b` by default; set `OIREACHTAS_ESCALATION_MODEL` to change it, or to an empty
  value to turn it off). It runs only for debates that would otherwise be withheld, and
  Ollama downloads it (about 8 GB) the first time it is needed. `identity_escalated` and
  `identity_summary_model` are stored in the QC flags.
- Ministers count as Government on the dates they hold office. Any other Government or
  Opposition label needs a row in `data/government_opposition.csv` (`name,role,house,party`
  with `role` of `government` or `opposition`); party membership alone never creates one.
- A Government/Opposition label that the record does not support is published with an
  `unverified_role_labels` note, not withheld.
- Debates summarised before this change, and debates whose transcript has no speaker
  information, have no stored speaker list. They are checked against the reference only
  and show a `no_roster_recorded` note.
