"""Unit tests for verification.run_name_check and run_role_check."""
import pytest
from verification import run_name_check, run_role_check


def test_name_check_pass_when_all_names_in_transcript():
    summary = "Deputy Mary Smith and Minister John Doe spoke. The Opposition TD Jane O'Brien raised concerns."
    transcript = "Deputy Mary Smith: I move the amendment. Minister John Doe replied. Jane O'Brien (Opposition) asked a question."
    out = run_name_check(summary, transcript)
    assert out["name_check"] == "pass"
    assert "mentioned_persons" in out
    failures = out.get("name_check_failures", [])
    assert len(failures) == 0


def test_name_check_fail_when_name_missing_from_transcript():
    summary = "Deputy Mary Smith and Minister John Doe spoke. TD Alice Unknown also contributed."
    transcript = "Deputy Mary Smith: I move. Minister John Doe replied."
    out = run_name_check(summary, transcript)
    assert out["name_check"] == "fail"
    assert "Alice Unknown" in out.get("name_check_failures", [])


def test_name_check_empty_summary():
    out = run_name_check("", "Some transcript with names.")
    assert out["name_check"] == "pass"
    assert out.get("mentioned_persons") == []


def test_role_check_pass():
    class Ref:
        def get_government_members(self):
            return {"John Doe", "Mary Minister"}
        def get_opposition_members(self):
            return {"Jane O'Brien", "Mary Smith"}
    # Use verbs in _TRAILING_STOP so names strip to "Mary Smith" / "John Doe" for lookup
    summary = "Opposition TD Mary Smith spoke. Government Minister John Doe replied."
    out = run_role_check(summary, Ref())
    assert out["role_check"] == "pass"
    assert out.get("role_check_warnings", []) == []


def test_role_check_fail_wrong_role():
    class Ref:
        def get_government_members(self):
            return {"Mary Smith"}
        def get_opposition_members(self):
            return {"John Doe"}
    summary = "Opposition TD Mary Smith spoke. Government Minister John Doe replied."
    out = run_role_check(summary, Ref())
    assert out["role_check"] == "fail"
    warnings = out.get("role_check_warnings", [])
    assert len(warnings) >= 1
    names_in_warnings = [w[0] for w in warnings]
    assert "Mary Smith" in names_in_warnings or "John Doe" in names_in_warnings


@pytest.mark.parametrize("reference", [
    None,
    type("Ref", (), {
        "get_government_members": lambda self: set(),
        "get_opposition_members": lambda self: set(),
    })(),
])
def test_role_check_skip_when_no_reference_or_no_roles(reference):
    """No reference or empty roles -> skip (check not runnable)."""
    out = run_role_check("Opposition TD X spoke.", reference)
    assert out["role_check"] == "skip"
