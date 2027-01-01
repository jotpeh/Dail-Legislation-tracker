#!/usr/bin/env python3
"""Evaluate speaker-identity handling on stored debates.

Run from the repository root:

  python scripts/evaluate_identity.py --resolve-all
  python scripts/evaluate_identity.py --debate 2026-02-12-dbsect_34-16 --show-roster [--time]
  python scripts/evaluate_identity.py --set eval8 --summarise [--time] [--store]

Reads oireachtas_tracker.db and raw_data/ and writes only to the console and
/tmp/evaluate_identity.json, unless --store is given (which saves the new summary,
roster and QC flags for each debate through LegislativeDB.update_debate_summary).
"""

import argparse
import glob
import json
import logging
import os
import re
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from editor_local import JunkSummaryError, LocalLegislativeEditor  # noqa: E402
from parser import OireachtasParser  # noqa: E402
from persistence import LegislativeDB  # noqa: E402
from reference_members import load_or_refresh, require_usable  # noqa: E402
from speakers import build_roster  # noqa: E402
from editor_local import escalation_editor  # noqa: E402
from summary_identity import hard_failures, identity_flags, summarise_with_identity_checks  # noqa: E402

logger = logging.getLogger("evaluate_identity")

RAW_DIR = "raw_data"
OUT_PATH = "/tmp/evaluate_identity.json"

# The 8 stored debates used in the model comparison (1,137 to 309,151 characters).
EVAL8 = [
    "2026-03-04-dbsect_11-53",
    "2026-02-12-dbsect_34-16",
    "2026-02-17-dbsect_10-53",
    "2026-03-04-dbsect_21-20",
    "2026-03-03-dbsect_9-6",
    "2026-12-16-dbsect_17-2026-122",
    "https://data.oireachtas.ie/akn/ie/debateRecord/seanad/2026-03-03/debate/main-6",
    "2026-12-09-dbsect_15-2026-63",
]

_ID_RE = re.compile(r"^(\d{4}-\d{2}-\d{2})-(dbsect_\d+)-(.+)$")
_DATE_RE = re.compile(r"(\d{4}-\d{2}-\d{2})")


def resolve_all(reference):
    """Every member id in the stored transcripts must resolve to a member in the reference."""
    codes = set()
    for path in glob.glob(os.path.join(RAW_DIR, "*.xml")):
        with open(path, encoding="utf-8") as f:
            codes.update(re.findall(r'<TLCPerson[^>]*href="/ie/oireachtas/member/id/([^"]+)"', f.read()))
    resolved = {c for c in codes if reference.find_by_code(c)}
    logger.info(
        "%d distinct speaker identifiers, %d resolved, %d unresolved",
        len(codes), len(resolved), len(codes) - len(resolved),
    )
    for code in sorted(codes - resolved):
        logger.info("  unresolved: %s", code)
    return len(codes) == len(resolved)


def _debate_row(db, debate_id):
    row = db.conn.execute(
        "SELECT d.debate_id, d.debate_date, d.chamber, d.transcript_content, d.raw_transcript, "
        "b.title, b.stage FROM debates d LEFT JOIN bills b ON b.bill_id = d.bill_id WHERE d.debate_id = ?",
        (debate_id,),
    ).fetchone()
    if not row:
        return None
    keys = ("debate_id", "date", "chamber", "summary", "raw_transcript", "title", "stage")
    return dict(zip(keys, row))


def find_section(debate):
    """The parsed XML section that holds this stored debate's transcript, or None.

    Stored transcripts predate speaker names, so sections are matched on the text of the
    first speech; a section id match is preferred when several sections contain it.
    """
    match = _ID_RE.match(debate["debate_id"])
    sec_id = match.group(2) if match else None
    raw = debate.get("raw_transcript") or ""
    first = raw.split(": ", 1)[1][:120] if ": " in raw else raw[:120]
    if not first.strip():
        return None
    parser = OireachtasParser(raw_data_dir=RAW_DIR)
    date = debate["date"] or (_DATE_RE.search(debate["debate_id"]) or [None, None])[1]
    best = None
    for path in sorted(glob.glob(os.path.join(RAW_DIR, f"*{date}*.xml"))):
        with open(path, "rb") as f:
            sections = parser.parse_debate_sections(f.read())
        for key, record in sections.items():
            if first in record.transcript:
                if key == sec_id:
                    return record
                best = best or record
    return best


def evaluate(debate, reference, editor, summarise, escalation=None):
    record = find_section(debate)
    out = {"debate_id": debate["debate_id"], "chars": len(debate.get("raw_transcript") or "")}
    if record is None:
        out["error"] = "no XML section found for this stored transcript"
        return out
    start = time.perf_counter()
    roster = build_roster(record.speakers, reference, debate["date"], debate["chamber"])
    out["roster_seconds"] = round(time.perf_counter() - start, 4)
    out["roster"] = roster
    if summarise:
        began = time.perf_counter()
        entry = {
            "title": debate["title"] or "Unknown Bill", "transcript": record.transcript,
            "chamber": debate["chamber"], "stage": debate["stage"], "date": debate["date"],
        }
        try:
            text, flags = summarise_with_identity_checks(editor, entry, roster, reference, escalation=escalation)
        except JunkSummaryError:
            out["error"] = "no valid summary produced"
            return out
        out["summary_seconds"] = round(time.perf_counter() - began, 1)
    else:
        text = debate["summary"]
        checks_start = time.perf_counter()
        flags = identity_flags(text, record.transcript, roster, reference, debate["date"])
        out["check_seconds"] = round(time.perf_counter() - checks_start, 4)
    out["summary"] = text
    out["flags"] = flags
    out["hard_flags"] = hard_failures(flags)
    return out


def show_roster(result):
    for s in (result.get("roster") or {}).get("speakers", []):
        details = [s["display_name"], "member" if s["is_member"] else "not a member"]
        for key in ("party", "represents"):
            if s.get(key):
                details.append(s[key])
        details.extend(o["name"] for o in s.get("offices_on_date") or [])
        details.extend(c for c in s.get("capacities") or [])
        logger.info("  %3d  %s", s["speech_count"], " | ".join(details))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--resolve-all", action="store_true", help="check every stored speaker id resolves")
    parser.add_argument("--debate", help="a stored debate_id")
    parser.add_argument("--set", choices=["eval8"], help="the 8-debate evaluation set")
    parser.add_argument("--show-roster", action="store_true", help="print each debate's speakers")
    parser.add_argument("--summarise", action="store_true", help="regenerate summaries with the local model")
    parser.add_argument("--time", action="store_true", help="print roster and check time, excluding model time")
    parser.add_argument("--store", action="store_true", help="save the new summary, roster and flags")
    parser.add_argument("--no-escalation", action="store_true", help="do not try the larger model after failed retries")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(message)s")

    reference = require_usable(load_or_refresh())
    ok = True
    if args.resolve_all:
        ok = resolve_all(reference) and ok
    ids = EVAL8 if args.set == "eval8" else ([args.debate] if args.debate else [])
    results = []
    if ids:
        db = LegislativeDB()
        editor = LocalLegislativeEditor() if args.summarise else None
        escalation = escalation_editor(editor) if editor and not args.no_escalation else None
        for debate_id in ids:
            debate = _debate_row(db, debate_id)
            if debate is None:
                logger.info("%s: not in the database", debate_id)
                ok = False
                continue
            result = evaluate(debate, reference, editor, args.summarise, escalation)
            results.append(result)
            logger.info("%s (%d chars)", debate_id, result["chars"])
            if result.get("error"):
                logger.info("  %s", result["error"])
                ok = False
                continue
            if args.show_roster:
                show_roster(result)
            flags = result["flags"]
            logger.info(
                "  names not in roster: %s | ambiguous: %s | office claims unmatched: %s | role: %s | current-member: %s",
                flags.get("names_not_in_roster") or "none",
                flags.get("ambiguous_surnames") or "none",
                flags.get("office_claims_unmatched") or "none",
                flags.get("role_check"),
                flags.get("current_member_check"),
            )
            if args.time:
                logger.info(
                    "  preparation: roster %.4fs%s%s",
                    result["roster_seconds"],
                    f", checks {result['check_seconds']:.4f}s" if "check_seconds" in result else "",
                    f", model {result['summary_seconds']}s (retries: {flags.get('identity_retries', 0)}"
                    f", escalated: {flags.get('identity_escalated', False)}, written by {flags.get('identity_summary_model')})"
                    if "summary_seconds" in result else "",
                )
            if result["hard_flags"]:
                logger.info("  HARD FLAGS: %s", ", ".join(result["hard_flags"]))
                ok = False
            if args.store and args.summarise:
                db.update_debate_summary(
                    debate_id=debate["debate_id"], bill_id=None, summary=result["summary"],
                    debate_date=debate["date"], chamber=debate["chamber"],
                    qc_flags_extra=flags, speaker_roster=result["roster"],
                )
        db.close()
        with open(OUT_PATH, "w", encoding="utf-8") as f:
            json.dump(results, f, ensure_ascii=False, indent=1)
        logger.info("Results written to %s", OUT_PATH)
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
