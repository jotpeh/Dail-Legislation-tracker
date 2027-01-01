"""Tests that unusable summaries are withheld from weekly reports."""
import unittest.mock as mock

import pytest

from messenger import LegislativeMessenger

GOOD = "The Dáil heard that the Minister argued the Bill would strengthen sentencing."


def _report(summary):
    item = {
        "bill_id": "b1",
        "title": "Test Bill 2026",
        "status": "Current",
        "duration_days": 3,
        "stage": "Second Stage",
        "sponsor": "Someone",
        "narrative_summary": summary,
    }
    db = mock.Mock()
    db.get_weekly_changes.return_value = [item]
    with mock.patch("messenger.load_or_refresh", return_value=None):
        return LegislativeMessenger(db).generate_weekly_report(chamber="Dáil", days=7)


@pytest.mark.parametrize("junk", [
    "",
    "   ",
    None,
    "Okay, thank you for the incredibly detailed feedback.",
    "The Dáil debated the Bill. Would you like me to expand on the economics?",
])
def test_unusable_summary_is_withheld(junk):
    report = _report(junk)
    assert "Summary withheld pending QC review: no valid summary was produced." in report
    if junk and junk.strip():
        assert junk not in report


def test_valid_summary_is_published():
    report = _report(GOOD)
    assert GOOD in report
    assert "withheld" not in report.split("### Summary of Debates")[1]


def _report_with_flags(summary, flags):
    item = {
        "bill_id": "b1", "title": "Test Bill 2026", "status": "Current", "duration_days": 3,
        "stage": "Second Stage", "sponsor": "Someone", "narrative_summary": summary, "qc_flags": flags,
    }
    db = mock.Mock()
    db.get_weekly_changes.return_value = [item]
    with mock.patch("messenger.load_or_refresh", return_value=None):
        return LegislativeMessenger(db).generate_weekly_report(chamber="Dáil", days=7)


def test_summary_naming_a_non_speaker_is_withheld_with_the_name_shown():
    summary = "Senator Rónán Crowe said the Bill would strengthen sentencing."
    report = _report_with_flags(summary, {"roster_name_check": "fail", "names_not_in_roster": ["Rónán Crowe"]})
    assert "withheld pending QC review" in report and "Rónán Crowe" in report.split("### Summary of Debates")[1]
    assert summary not in report


def test_roster_check_pass_and_soft_flags_still_publish_with_a_note():
    flags = {"roster_name_check": "pass", "ambiguous_surnames": ["Murphy"], "no_roster_recorded": False}
    report = _report_with_flags(GOOD, flags)
    assert GOOD in report and "ambiguous_surnames=Murphy" in report
    report = _report_with_flags(GOOD, {"roster_name_check": "skip", "no_roster_recorded": True})
    assert GOOD in report and "no_roster_recorded" in report


def test_debates_without_identity_flags_publish_as_before():
    assert GOOD in _report_with_flags(GOOD, None)


def test_unsupported_office_claim_is_withheld_naming_the_claim():
    flags = {"office_claim_check": "fail", "office_claims_unmatched": ["the Minister"]}
    report = _report_with_flags("The Minister argued that the Government is not delivering.", flags)
    section = report.split("### Summary of Debates")[1]
    assert "withheld pending QC review" in section and "the Minister" in section
    assert "argued that the Government" not in section


def test_contradicted_role_label_is_withheld_naming_the_person():
    flags = {"role_check": "fail", "role_check_warnings": [["Peter Burke", "opposition", "government"], ["X Y", "government", "unverifiable"]]}
    section = _report_with_flags(GOOD, flags).split("### Summary of Debates")[1]
    assert "withheld pending QC review" in section and "Peter Burke" in section and "X Y" not in section


def test_soft_role_and_office_results_do_not_withhold():
    flags = {"role_check": "soft_fail", "role_check_warnings": [["A B", "government", "unverifiable"]], "office_claim_check": "pass"}
    assert GOOD in _report_with_flags(GOOD, flags)


def _report_item(summary, flags, roster="unset"):
    item = {
        "bill_id": "b1", "title": "Test Bill 2026", "status": "Current", "duration_days": 3,
        "stage": "Second Stage", "sponsor": "Someone", "narrative_summary": summary, "qc_flags": flags,
    }
    if roster != "unset":
        item["speaker_roster"] = roster
    db = mock.Mock()
    db.get_weekly_changes.return_value = [item]
    with mock.patch("messenger.load_or_refresh", return_value=None):
        return LegislativeMessenger(db).generate_weekly_report(chamber="Dáil", days=7)


def test_debates_stored_without_a_roster_carry_a_note_even_if_their_flags_predate_it():
    assert "no_roster_recorded" in _report_item(GOOD, {"name_check": "pass"}, roster=None)
    assert "no_roster_recorded" not in _report_item(GOOD, {"name_check": "pass"}, roster={"speakers": [{"display_name": "A"}]})


def test_unverified_government_opposition_labels_are_shown_not_hidden():
    flags = {"role_check": "soft_fail", "role_check_warnings": [["Ged Nash", "opposition", "unverifiable"]]}
    report = _report_item(GOOD, flags, roster={"speakers": [{"display_name": "Ged Nash"}]})
    assert GOOD in report and "unverified_role_labels=Ged Nash" in report
