# Quickstart: validating Accurate Speaker Identity

A run guide that proves the feature works end to end. Data shapes are in [data-model.md](data-model.md) and the interfaces in [contracts/](contracts/).

## Prerequisites

- Venv active: `source venv/bin/activate` (Python with `requirements-dev.txt` installed).
- `SPECIFY_FEATURE_DIRECTORY` unset in your shell.
- Network access to `api.oireachtas.ie` for the refresh step; Ollama only for scenarios 5 and 6.
- Stored transcripts in `raw_data/` and the database `oireachtas_tracker.db` (the 8-debate evaluation set is read from the database).

## Scenario 1: refresh the reference (P3, SC-004)

```bash
python -m reference_members refresh
```

Expect: INFO log with the age and counts, and `data/members_cache.json` rewritten with `schema_version: 2`. Check:

```bash
python - <<'E'
import json
d = json.load(open("data/members_cache.json"))
by_house = {}
for m in d["members"]:
    h = m["memberships"][0]["house"]; by_house[h] = by_house.get(h, 0) + 1
print(d["schema_version"], by_house, len({m["member_code"] for m in d["members"]}) == len(d["members"]))
E
```

Expected: `2 {'dail': 176, 'seanad': 61} True` (counts match the live API on the day).

## Scenario 2: as-of-date office lookup (P3, SC-005)

```bash
python -c "from reference_members import load_or_refresh as l; r=l(); print(r.offices_on('Peter-Burke.D.2016-10-03','2026-10-01'), r.offices_on('Peter-Burke.D.2016-10-03','2026-12-01'))"
```

Expected (from the live API on 2026-12-31): for 2026-10-01, one office, "Minister for Enterprise, Tourism and Employment" (2025-06-02 to 2026-11-06). For 2026-12-01, two offices that both start on 2026-11-06: "Minister for Enterprise, Tourism and Employment" (renewed) and "Minister for Culture, Communications and Sport". A date before 2025-01-23 returns an empty list. This shows that the answer depends on the date and that an office ending and a new one starting on the same day is handled.

## Scenario 3: every stored speaker resolves (P1, SC-003)

```bash
python scripts/evaluate_identity.py --resolve-all
```

Expected: `233 distinct speaker identifiers, 233 resolved, 0 unresolved` (measured 2026-12-31).

## Scenario 4: non-members keep their record label (P4)

```bash
python scripts/evaluate_identity.py --debate 2026-03-03-dbsect_11-2025-82 --show-roster --time
```

Expected: members listed with party, constituency and office on the debate date, and non-members such as "An Leas-Chathaoirleach" listed as "not a member" with the record's label and no party or office. `--time` prints the roster and check time (well under 5 s; measured about 0.1 ms and 4 ms).

## Scenario 5: the unsupported "Minister" claim is caught (P2, SC-002)

```bash
python scripts/evaluate_identity.py --debate 2026-02-12-dbsect_34-16 --summarise --show-roster
```

Expected: the roster lists `Eoin Ó Broin` (the mover) with most of the speech, and `Frankie Feighan`, a Minister of State who said one word. Either the summary does not credit the mover's argument to "the Minister", or the run prints `office claims unmatched: ['the Minister']` and `HARD FLAGS: office_claim_check`, because an argument claim needs an office holder who said at least 25 words (`MIN_ARGUMENT_WORDS`). Measured 2026-12-31 with `gemma3:latest`: the summary still wrote "The Minister argued that the legislation addresses…" (the mover's case), and the check flagged it.

## Scenario 6: the 8-debate evaluation set (P1, SC-001, SC-006)

```bash
python scripts/evaluate_identity.py --set eval8 --summarise
```

Expected: each debate prints its flags and the run exits non-zero if any hard flag is set, which means a summary that the pipeline would withhold. Allow about 12 minutes with `gemma3:latest`. Measured 2026-12-31: 6 of 8 debates clean; the Social Housing Passport debate failed the office-claim check (above), and the 190k-character Seanad International Protection debate named "Fiona O'Hanlon", who is not a speaker (the roster has Fiona O'Loughlin). Both are caught by the checks and withheld. Roster and check preparation took under 10 ms per debate.

## Scenario 7: tests

```bash
python -m pytest test_reference_members.py test_speakers.py test_parser_speakers.py test_verification.py test_persistence_metrics.py -q
```

Expected: all pass. Then `python -m pytest -q` for the full suite.

## Cleanup

The evaluation script writes only to the console and to `/tmp`. It does not change `oireachtas_tracker.db` unless run with `--store`, which is not used above.
