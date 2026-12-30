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
