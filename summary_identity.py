"""
Identity checks for one debate summary, and a bounded retry when they fail.

A summary that names someone who did not speak, credits an argument to an office no speaker
held, or contradicts the record's Government/Opposition labels would be withheld from the
report. Before giving up, the summariser is shown the specific errors and asked to write the
summary again, up to MAX_IDENTITY_RETRIES more times.
"""

import logging

from editor_local import JunkSummaryError
from verification import (
    run_current_member_check,
    run_name_check,
    run_office_claim_check,
    run_role_check,
    run_roster_name_check,
)

logger = logging.getLogger(__name__)

MAX_IDENTITY_RETRIES = 2
_TOP_SPEAKERS = 3


def identity_flags(summary, transcript, roster, reference, debate_date):
    """Every QC flag stored with a summary."""
    flags = {}
    flags.update(run_name_check(summary, transcript or ""))
    flags.update(run_role_check(summary, reference, roster))
    flags.update(run_current_member_check(summary, reference, debate_date))
    flags.update(run_roster_name_check(summary, roster, reference))
    flags.update(run_office_claim_check(summary, roster))
    return flags


def hard_failures(flags):
    """Names of the checks that make the report withhold this summary."""
    return [
        key for key in ("roster_name_check", "office_claim_check", "role_check") if flags.get(key) == "fail"
    ]


def correction_note(flags, roster):
    """Tell the summariser what was wrong with its last draft, using only roster facts."""
    lines = []
    if flags.get("roster_name_check") == "fail":
        names = ", ".join(flags.get("names_not_in_roster") or [])
        lines.append(
            f"- You named {names}, who did not speak in this debate. Name only people from the participants list."
        )
    if flags.get("office_claim_check") == "fail":
        claims = ", ".join(flags.get("office_claims_unmatched") or [])
        speakers = [s for s in (roster or {}).get("speakers") or [] if s.get("word_count")]
        speakers.sort(key=lambda s: -s["word_count"])
        top = ", ".join(f"{s['display_name']} ({s['word_count']} words)" for s in speakers[:_TOP_SPEAKERS])
        lines.append(
            f"- You credited an argument to {claims}, but no one holding that office made an argument in this "
            + (f"debate. The longest speeches were by {top}. " if top else "debate. ")
            + "Credit each argument to the person who made it, by name, or write \"a speaker\"."
        )
    if flags.get("role_check") == "fail":
        for warning in flags.get("role_check_warnings") or []:
            if len(warning) > 2 and warning[2] in ("government", "opposition"):
                lines.append(
                    f"- You called {warning[0]} {warning[1]}, but the record shows {warning[0]} as {warning[2]}."
                )
    if not lines:
        return ""
    return "Your previous draft was rejected for these errors. Write the summary again without them:\n" + "\n".join(lines)


def summarise_with_identity_checks(editor, entry, roster, reference, max_retries=MAX_IDENTITY_RETRIES):
    """Summarise a debate, check the summary, and retry with corrections while checks fail.

    Returns (summary, flags). `flags` carries `identity_retries`, the number of retries used.
    A JunkSummaryError on the first attempt propagates (the debate is skipped); on a retry it
    keeps the previous draft. After the last retry a still-failing summary is returned as is,
    and the report withholds it.
    """
    transcript = entry.get("transcript") or ""
    date = entry.get("date")

    def summarise(corrections=None):
        return editor.summarize_debate(
            entry["title"], entry["transcript"], chamber=entry.get("chamber"),
            stage=entry.get("stage"), roster=roster, corrections=corrections,
        )

    summary = summarise()
    flags = identity_flags(summary, transcript, roster, reference, date)
    retries = 0
    while retries < max_retries and hard_failures(flags):
        note = correction_note(flags, roster)
        logger.warning(
            "Summary of '%s' failed %s; retrying with corrections (%d/%d).",
            entry.get("title"), ", ".join(hard_failures(flags)), retries + 1, max_retries,
        )
        retries += 1
        try:
            draft = summarise(note)
        except JunkSummaryError:
            logger.warning("Retry produced no valid summary; keeping the previous draft.")
            break
        summary, flags = draft, identity_flags(draft, transcript, roster, reference, date)
    flags["identity_retries"] = retries
    return summary, flags
