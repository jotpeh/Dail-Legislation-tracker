"""Tests for the identity checks on one summary and the bounded retry when they fail."""
import json
from pathlib import Path

import pytest

from editor_local import JunkSummaryError
from parser import OireachtasParser
from reference_members import ReferenceMembers, build_cache
from speakers import build_roster
from summary_identity import (
    MAX_IDENTITY_RETRIES,
    correction_note,
    hard_failures,
    identity_flags,
    summarise_with_identity_checks,
)

FIX = Path(__file__).parent / "test_fixtures"

GOOD = "The Dáil debated the Bill, moved by Deputy Eoin Ó Broin, who argued that families lose their place on the list."
BAD_OFFICE = "The Minister argued that families lose their place on the housing list when they move."
BAD_NAME = "Senator Rónán Crowe argued that families lose their place on the housing list when they move."


def _ref():
    res = lambda n: json.loads((FIX / f"members_api_{n}.json").read_text(encoding="utf-8"))["results"]
    return ReferenceMembers(members=build_cache({"dail": res("dail"), "seanad": res("seanad")})["members"])


@pytest.fixture(scope="module")
def setup():
    ref = _ref()
    record = OireachtasParser(raw_data_dir="/tmp/raw_data_tests").parse_debate_sections(
        (FIX / "debate_housing_minister_brief.xml").read_bytes()
    )["dbsect_34"]
    roster = build_roster(record.speakers, ref, "2026-02-12", "Dáil")
    entry = {"title": "Social Housing Passport Bill 2026", "transcript": record.transcript,
             "chamber": "Dáil", "stage": "Second Stage", "date": "2026-02-12"}
    return ref, roster, entry


class FakeEditor:
    """Returns the queued drafts in order and records what it was asked."""

    def __init__(self, drafts):
        self.drafts = list(drafts)
        self.calls = []

    def summarize_debate(self, title, transcript, chamber=None, stage=None, roster=None, corrections=None):
        self.calls.append(corrections)
        draft = self.drafts.pop(0)
        if isinstance(draft, Exception):
            raise draft
        return draft


def test_hard_failures_name_the_checks_that_withhold_a_summary(setup):
    ref, roster, entry = setup
    flags = identity_flags(BAD_OFFICE, entry["transcript"], roster, ref, entry["date"])
    assert hard_failures(flags) == ["office_claim_check"]
    assert hard_failures(identity_flags(GOOD, entry["transcript"], roster, ref, entry["date"])) == []


def test_a_passing_first_draft_is_not_retried(setup):
    ref, roster, entry = setup
    editor = FakeEditor([GOOD])
    summary, flags = summarise_with_identity_checks(editor, entry, roster, ref)
    assert summary == GOOD and len(editor.calls) == 1 and editor.calls[0] is None
    assert flags["identity_retries"] == 0


def test_a_failing_draft_is_retried_with_the_specific_errors_and_the_real_speakers(setup):
    ref, roster, entry = setup
    editor = FakeEditor([BAD_OFFICE, GOOD])
    summary, flags = summarise_with_identity_checks(editor, entry, roster, ref)
    assert summary == GOOD and hard_failures(flags) == [] and flags["identity_retries"] == 1
    note = editor.calls[1]
    assert "the Minister" in note
    assert "Eoin Ó Broin" in note and "words" in note  # who actually made the case
    assert "Michael Murphy (1 words)" in note


def test_a_name_error_is_described_in_the_retry(setup):
    ref, roster, entry = setup
    editor = FakeEditor([BAD_NAME, GOOD])
    summarise_with_identity_checks(editor, entry, roster, ref)
    assert "Rónán Crowe" in editor.calls[1] and "did not speak" in editor.calls[1]


def test_retries_stop_at_the_limit_and_the_last_draft_is_returned_for_withholding(setup):
    ref, roster, entry = setup
    editor = FakeEditor([BAD_OFFICE] * (MAX_IDENTITY_RETRIES + 1))
    summary, flags = summarise_with_identity_checks(editor, entry, roster, ref)
    assert len(editor.calls) == MAX_IDENTITY_RETRIES + 1
    assert flags["identity_retries"] == MAX_IDENTITY_RETRIES
    assert hard_failures(flags) == ["office_claim_check"] and summary == BAD_OFFICE


def test_a_junk_retry_keeps_the_previous_draft(setup):
    ref, roster, entry = setup
    editor = FakeEditor([BAD_OFFICE, JunkSummaryError("chatty")])
    summary, flags = summarise_with_identity_checks(editor, entry, roster, ref)
    assert summary == BAD_OFFICE and hard_failures(flags) == ["office_claim_check"]
    assert flags["identity_retries"] == 1


def test_junk_on_the_first_attempt_still_skips_the_debate(setup):
    ref, roster, entry = setup
    with pytest.raises(JunkSummaryError):
        summarise_with_identity_checks(FakeEditor([JunkSummaryError("chatty")]), entry, roster, ref)


def test_no_roster_means_nothing_to_retry(setup):
    ref, _, entry = setup
    editor = FakeEditor([BAD_OFFICE])
    summary, flags = summarise_with_identity_checks(editor, entry, None, ref)
    assert len(editor.calls) == 1 and flags["identity_retries"] == 0


def test_role_contradiction_is_described_in_the_retry():
    flags = {"role_check": "fail", "role_check_warnings": [["Peter Burke", "opposition", "government"], ["X Y", "government", "unverifiable"]]}
    note = correction_note(flags, None)
    assert "You called Peter Burke opposition, but the record shows Peter Burke as government." in note
    assert "X Y" not in note


def test_no_note_without_hard_failures():
    assert correction_note({"roster_name_check": "pass", "role_check": "soft_fail"}, None) == ""


# --- escalation to a larger model --------------------------------------------------------------

BAD_BOTH = "Senator Rónán Crowe said the Minister argued that families lose their place on the housing list."


class FakeModelEditor(FakeEditor):
    def __init__(self, drafts, model):
        super().__init__(drafts)
        self.model = model


def test_escalation_is_tried_only_after_the_retries_fail_and_its_draft_is_kept_when_it_passes(setup):
    ref, roster, entry = setup
    small = FakeModelEditor([BAD_OFFICE] * (MAX_IDENTITY_RETRIES + 1), "gemma3:latest")
    large = FakeModelEditor([GOOD], "gemma3:12b")
    summary, flags = summarise_with_identity_checks(small, entry, roster, ref, escalation=large)
    assert summary == GOOD and hard_failures(flags) == []
    assert len(small.calls) == MAX_IDENTITY_RETRIES + 1 and len(large.calls) == 1
    assert "the Minister" in large.calls[0]  # it is told what was wrong
    assert flags["identity_escalated"] is True and flags["identity_summary_model"] == "gemma3:12b"
    assert flags["identity_retries"] == MAX_IDENTITY_RETRIES


def test_escalation_is_not_used_when_the_small_model_passes(setup):
    ref, roster, entry = setup
    small = FakeModelEditor([BAD_OFFICE, GOOD], "gemma3:latest")
    large = FakeModelEditor([GOOD], "gemma3:12b")
    summary, flags = summarise_with_identity_checks(small, entry, roster, ref, escalation=large)
    assert summary == GOOD and large.calls == []
    assert flags["identity_escalated"] is False and flags["identity_summary_model"] == "gemma3:latest"


def test_without_an_escalation_editor_behaviour_is_unchanged(setup):
    ref, roster, entry = setup
    small = FakeModelEditor([BAD_OFFICE] * (MAX_IDENTITY_RETRIES + 1), "gemma3:latest")
    summary, flags = summarise_with_identity_checks(small, entry, roster, ref)
    assert summary == BAD_OFFICE and hard_failures(flags) == ["office_claim_check"]
    assert flags["identity_escalated"] is False


def test_a_larger_model_that_fails_more_checks_does_not_replace_the_draft(setup):
    ref, roster, entry = setup
    small = FakeModelEditor([BAD_OFFICE] * (MAX_IDENTITY_RETRIES + 1), "gemma3:latest")
    large = FakeModelEditor([BAD_BOTH], "gemma3:12b")
    summary, flags = summarise_with_identity_checks(small, entry, roster, ref, escalation=large)
    assert summary == BAD_OFFICE and flags["identity_summary_model"] == "gemma3:latest"
    assert flags["identity_escalated"] is True


def test_a_larger_model_that_still_fails_but_no_worse_is_kept_and_still_withheld(setup):
    ref, roster, entry = setup
    small = FakeModelEditor([BAD_OFFICE] * (MAX_IDENTITY_RETRIES + 1), "gemma3:latest")
    large = FakeModelEditor([BAD_NAME], "gemma3:12b")
    summary, flags = summarise_with_identity_checks(small, entry, roster, ref, escalation=large)
    assert summary == BAD_NAME and hard_failures(flags) == ["roster_name_check"]
    assert flags["identity_summary_model"] == "gemma3:12b"


@pytest.mark.parametrize("failure", [JunkSummaryError("chatty"), RuntimeError("model could not be pulled")])
def test_a_failed_escalation_keeps_the_previous_draft_and_does_not_stop_the_run(setup, failure):
    ref, roster, entry = setup
    small = FakeModelEditor([BAD_OFFICE] * (MAX_IDENTITY_RETRIES + 1), "gemma3:latest")
    large = FakeModelEditor([failure], "gemma3:12b")
    summary, flags = summarise_with_identity_checks(small, entry, roster, ref, escalation=large)
    assert summary == BAD_OFFICE and flags["identity_escalated"] is True
    assert flags["identity_summary_model"] == "gemma3:latest"


def test_escalation_model_comes_from_the_environment(monkeypatch):
    from editor_local import LocalLegislativeEditor, escalation_editor

    primary = LocalLegislativeEditor(model_name="gemma3:latest")
    monkeypatch.delenv("OIREACHTAS_ESCALATION_MODEL", raising=False)
    assert escalation_editor(primary).model == "gemma3:12b"
    monkeypatch.setenv("OIREACHTAS_ESCALATION_MODEL", "qwen3:14b")
    assert escalation_editor(primary).model == "qwen3:14b"
    monkeypatch.setenv("OIREACHTAS_ESCALATION_MODEL", "")
    assert escalation_editor(primary) is None
    monkeypatch.setenv("OIREACHTAS_ESCALATION_MODEL", "gemma3:latest")
    assert escalation_editor(primary) is None  # same model as the primary: nothing to escalate to
