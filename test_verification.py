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


# --- roster name check -------------------------------------------------------------

import json
from pathlib import Path

from reference_members import ReferenceMembers, build_cache
from verification import _extract_names_from_summary, run_roster_name_check

_FIX = Path(__file__).parent / "test_fixtures"


def _ref():
    res = lambda n: json.loads((_FIX / f"members_api_{n}.json").read_text(encoding="utf-8"))["results"]
    return ReferenceMembers(members=build_cache({"dail": res("dail"), "seanad": res("seanad")})["members"])


def _speaker(name, code=None, member=True):
    return {"display_name": name, "label": name, "is_member": member, "member_code": code, "capacities": []}


ROSTER = {
    "speakers": [
        _speaker("Ged Nash", "Gerald-Nash.D.2011-03-09"),
        _speaker("Eoin Ó Broin", "Eoin-Ó-Broin.D.2016-10-03"),
        _speaker("Mary Murphy", "Mary-Murphy.D.2024-11-29"),
        _speaker("Michael Murphy", "Michael-Murphy.D.2016-10-03"),
        _speaker("Mr. Graham Doyle", member=False),
    ]
}


@pytest.mark.parametrize(
    "summary",
    [
        "Deputy Ged Nash criticised the Bill.",
        "Deputy Gerald Nash criticised the Bill.",  # formal name from the member's code
        "Teachta Eoin O Broin moved the motion.",
        "Deputy Eoin Ó Broin moved the motion.",
        "Deputy Nash said that waiting lists are too long.",  # unique surname among speakers
        "Deputy Ó Broin said that waiting lists are too long.",
        "Senator Mary Murphy welcomed it.",
    ],
)
def test_roster_name_check_accepts_recorded_speakers_in_any_recorded_form(summary):
    out = run_roster_name_check(summary, ROSTER, _ref())
    assert out["roster_name_check"] == "pass", out
    assert out["names_not_in_roster"] == []


def test_roster_name_check_fails_on_a_name_that_is_not_a_speaker():
    summary = "Deputy Ged Nash criticised the Bill. Senator Rónán Crowe agreed."
    out = run_roster_name_check(summary, ROSTER, _ref())
    assert out["roster_name_check"] == "fail"
    assert out["names_not_in_roster"] == ["Rónán Crowe"]


def test_roster_name_check_only_notes_a_non_speaker_whose_full_name_is_in_the_transcript():
    transcript = "Deputy Ged Nash: I thank Ms Rónán Crowe of the Legal Advisers for her help. Senator Mary Murphy: Agreed."
    summary = "Deputy Ged Nash thanked the office. Ms Rónán Crowe of the Legal Advisers told the committee it was sound."
    out = run_roster_name_check(summary, ROSTER, _ref(), transcript)  # fada and case are folded
    assert out["roster_name_check"] == "pass"
    assert out["names_not_in_roster"] == []
    assert out["names_mentioned_not_speaking"] == ["Rónán Crowe"]


def test_roster_name_check_still_fails_a_name_absent_from_the_transcript():
    transcript = "Deputy Ged Nash: I thank Ms Rónán Crowe for her help."
    out = run_roster_name_check("Mr. Derek Tierney told the committee the agency was on track.", ROSTER, _ref(), transcript)
    assert out["roster_name_check"] == "fail"
    assert out["names_not_in_roster"] == ["Derek Tierney"]
    assert out["names_mentioned_not_speaking"] == []


def test_roster_name_check_does_not_excuse_a_surname_only_match_in_the_transcript():
    transcript = "Deputy Ged Nash: I thank Ms Crowe for her help."
    out = run_roster_name_check("Senator Rónán Crowe agreed with the Bill.", ROSTER, _ref(), transcript)
    assert out["roster_name_check"] == "fail"


def test_roster_name_check_is_not_fooled_by_a_known_first_name_with_a_wrong_surname():
    out = run_roster_name_check("Deputy Eoin Murphy spoke.", ROSTER, _ref())
    assert out["roster_name_check"] == "fail"


def test_roster_name_check_flags_appositive_mentions():
    out = run_roster_name_check("Louise O\u2019Reilly, a TD, said it was unfair.", ROSTER, _ref())
    assert out["roster_name_check"] == "fail" and out["names_not_in_roster"] == ["Louise O'Reilly"]


def test_bare_surname_shared_by_two_speakers_is_a_soft_flag_not_a_failure():
    out = run_roster_name_check("Deputy Murphy replied to the Minister.", ROSTER, _ref())
    assert out["roster_name_check"] == "pass"
    assert out["ambiguous_surnames"] == ["Murphy"]


def test_name_is_not_read_across_a_full_stop():
    """Regression: the older extractor let a name run on across sentences ("Murphy. Deputy Ged")."""
    summary = "Deputy Mary Murphy. Deputy Ged Nash replied."
    assert "Mary Murphy. Deputy" in _extract_names_from_summary(summary)  # what the older extractor yields
    out = run_roster_name_check(summary, ROSTER, _ref())
    assert out["roster_name_check"] == "pass", out
    assert out["names_not_in_roster"] == []


def test_no_roster_is_recorded_not_failed():
    for roster in (None, {}, {"speakers": []}):
        out = run_roster_name_check("Deputy Ged Nash spoke.", roster, _ref())
        assert out["roster_name_check"] == "skip" and out["no_roster_recorded"] is True


def test_summary_without_names_passes():
    out = run_roster_name_check("The House debated the Bill at length.", ROSTER, _ref())
    assert out["roster_name_check"] == "pass" and out["names_not_in_roster"] == []


# --- office claims and roster-aware role check -------------------------------------

from parser import OireachtasParser
from speakers import build_roster
from verification import run_office_claim_check

_BURKE = "Peter-Burke.D.2016-10-03"


def _xml_roster(xml_name, section, date, reference=None):
    parser = OireachtasParser(raw_data_dir="/tmp/raw_data_tests")
    record = parser.parse_debate_sections((_FIX / xml_name).read_bytes())[section]
    return build_roster(record.speakers, reference if reference is not None else _ref(), date, "Dáil")


def _roster_without_capacities(date):
    """Speakers of the sample debate with only the reference's offices on `date` (no `as` capacity)."""
    parser = OireachtasParser(raw_data_dir="/tmp/raw_data_tests")
    record = parser.parse_debate_sections((_FIX / "debate_sample.xml").read_bytes())["dbsect_1"]
    raw = [dict(s, capacities=[]) for s in record.speakers]
    return build_roster(raw, _ref(), date, "Dáil")


HOUSING = lambda: _xml_roster("debate_housing_title_only.xml", "dbsect_34", "2026-02-12")
SAMPLE = lambda: _xml_roster("debate_sample.xml", "dbsect_1", "2026-12-01")


def test_minister_claim_with_no_ministerial_speaker_fails_social_housing_pattern():
    """Regression: 'Minister' appears only in the bill title; the mover is an opposition TD."""
    summary = "The Minister argued that the Government is not delivering sufficient social housing."
    out = run_office_claim_check(summary, HOUSING())
    assert out["office_claim_check"] == "fail"
    assert out["office_claims_unmatched"] == ["the Minister"]


def test_crediting_the_actual_speaker_passes_and_government_is_not_an_office():
    summary = "Deputy Eoin Ó Broin argued that the Government is not delivering sufficient social housing."
    assert run_office_claim_check(summary, HOUSING())["office_claim_check"] == "pass"


def test_office_named_without_a_claim_verb_is_not_a_claim():
    summary = "The Bill would allow the Minister for Housing, Local Government and Heritage to introduce a passport."
    assert run_office_claim_check(summary, HOUSING())["office_claim_check"] == "pass"


@pytest.mark.parametrize(
    "summary",
    [
        "The Minister argued that the fees were fair.",
        "The Minister for Enterprise, Tourism and Employment argued that the fees were fair.",
        "The Minister for Culture, Communications and Sport replied to the point.",
        "The Leas-Chathaoirleach ruled that time was short.",  # a non-member speaker labelled with the office
    ],
)
def test_claims_pass_when_a_speaker_held_the_office_on_the_date(summary):
    assert run_office_claim_check(summary, SAMPLE())["office_claim_check"] == "pass"


@pytest.mark.parametrize(
    "summary,claimed",
    [
        ("The Minister of State outlined the plan.", "the Minister of State"),
        ("The Taoiseach said the Bill was urgent.", "the Taoiseach"),
        ("The Minister for Housing said the Bill was urgent.", "the Minister for Housing"),
    ],
)
def test_claims_fail_when_no_speaker_held_that_office(summary, claimed):
    out = run_office_claim_check(summary, SAMPLE())
    assert out["office_claim_check"] == "fail" and out["office_claims_unmatched"] == [claimed]


def test_office_held_before_or_after_the_debate_date_does_not_match():
    summary = "The Minister argued that the fees were fair."
    assert run_office_claim_check(summary, _roster_without_capacities("2026-12-01"))["office_claim_check"] == "pass"
    assert run_office_claim_check(summary, _roster_without_capacities("2024-12-15"))["office_claim_check"] == "fail"
    assert run_office_claim_check(summary, _roster_without_capacities("2025-03-01"))["office_claim_check"] == "pass"


def test_minister_of_state_claim_matches_a_minister_of_state_speaker():
    roster = {"speakers": [{"display_name": "Michael Murphy", "is_member": True, "capacities": [],
                            "offices_on_date": [{"name": "Minister of State at the Department of Health", "kind": "minister_of_state"}]}]}
    assert run_office_claim_check("The Minister of State outlined the plan.", roster)["office_claim_check"] == "pass"
    # A bare "the Minister" is accepted for a Minister of State, as in press usage; a specific
    # Cabinet portfolio is not.
    assert run_office_claim_check("The Minister argued it was fair.", roster)["office_claim_check"] == "pass"
    assert run_office_claim_check("The Minister for Housing argued it was fair.", roster)["office_claim_check"] == "fail"


def test_office_claim_check_skips_without_a_roster():
    for roster in (None, {"speakers": []}):
        assert run_office_claim_check("The Minister argued it was fair.", roster) == {
            "office_claim_check": "skip", "office_claims_unmatched": [],
        }


def _role_ref(opposition=()):
    base = _ref()
    return ReferenceMembers(members=base.members, opposition=set(opposition))


def _role_roster(opposition=()):
    return _xml_roster("debate_sample.xml", "dbsect_1", "2026-12-01", reference=_role_ref(opposition))


def test_minister_on_the_date_is_government_so_an_opposition_label_fails():
    ref = _role_ref()
    roster = _role_roster()
    assert run_role_check("Government Minister Peter Burke replied.", ref, roster)["role_check"] == "pass"
    out = run_role_check("Opposition TD Peter Burke replied.", ref, roster)
    assert out["role_check"] == "fail"
    assert out["role_check_warnings"][0][:3] == ["Peter Burke", "opposition", "government"]


def test_opposition_label_comes_only_from_the_maintainer_csv():
    roster = _role_roster(opposition={"Eoin Ó Broin"})
    ref = _role_ref({"Eoin Ó Broin"})
    assert run_role_check("Opposition TD Eoin Ó Broin spoke.", ref, roster)["role_check"] == "pass"
    assert run_role_check("Government TD Eoin Ó Broin spoke.", ref, roster)["role_check"] == "fail"


def test_label_with_no_supporting_record_is_soft_not_assumed_from_party():
    # Ged Nash is in no CSV list and holds no office: the label cannot be verified.
    out = run_role_check("Opposition TD Ged Nash spoke.", _role_ref(), _role_roster())
    assert out["role_check"] == "soft_fail"
    assert out["role_check_warnings"][0][2] == "unverifiable"


def test_role_check_runs_with_a_roster_even_when_the_csv_is_empty():
    out = run_role_check("Government Minister Peter Burke replied.", _role_ref(), _role_roster())
    assert out["role_check"] == "pass"


def test_role_check_without_roster_or_csv_still_skips():
    assert run_role_check("Opposition TD Ged Nash spoke.", _role_ref(), None)["role_check"] == "skip"


# --- current-member check as of the debate date --------------------------------------

from verification import run_current_member_check


def test_member_who_left_mid_term_is_judged_as_of_each_debate():
    """Regression: 'current' meant today, so anyone who later left was flagged for earlier debates."""
    ref = _ref()  # Sean O'Reilly held his seat from 2024-11-29 to 2026-06-30
    summary = "Deputy Sean O'Reilly welcomed the Bill."
    inside = run_current_member_check(summary, ref, "2026-03-01")
    assert inside["current_member_check"] == "pass" and inside["non_current_member_mentions"] == []
    after = run_current_member_check(summary, ref, "2026-07-15")
    assert after["current_member_check"] == "fail" and after["non_current_member_mentions"] == ["Sean O'Reilly"]
    before = run_current_member_check(summary, ref, "2024-01-01")
    assert before["current_member_check"] == "fail"


def test_unknown_full_name_fails_and_unknown_surname_is_soft_as_of_a_date():
    ref = _ref()
    out = run_current_member_check("Senator Rónán Crowe agreed. Deputy Zed spoke.", ref, "2026-03-01")
    assert out["non_current_member_mentions"] == ["Rónán Crowe"]
    assert out["non_current_member_mentions_soft"] == ["Zed"]


def test_bare_surname_shared_by_two_members_is_soft_when_neither_is_in_seat():
    out = run_current_member_check("Deputy Murphy spoke.", _ref(), "2010-01-01")
    assert out["current_member_check"] == "pass"
    assert out["non_current_member_mentions_soft"] == ["Murphy"]


def test_without_a_date_the_check_still_uses_todays_members():
    out = run_current_member_check("Deputy Sean O'Reilly welcomed the Bill.", _ref())
    assert out["current_member_check"] == "fail"  # his seat ended on 2026-06-30


def test_sanity_check_passes_the_debate_date_through():
    from verification import run_summary_reference_sanity

    summary = "Deputy Sean O'Reilly welcomed the Bill."
    assert run_summary_reference_sanity(summary, _ref(), debate_date="2026-03-01")["current_member_check"] == "pass"
    assert run_summary_reference_sanity(summary, _ref(), debate_date="2026-07-15")["current_member_check"] == "fail"


# --- people who are not members ---------------------------------------------------------


@pytest.mark.parametrize(
    "summary",
    [
        "Mr. Graham Doyle told the committee the agency was on track.",
        "Mr Graham Doyle told the committee the agency was on track.",
        "The committee heard from Ms Bernie McNally, who said staffing was short.",
    ],
)
def test_witness_names_are_checked_against_the_roster(summary):
    roster = {"speakers": [_speaker("Mr. Graham Doyle", member=False), _speaker("Ms Bernie McNally", member=False)]}
    out = run_roster_name_check(summary, roster, _ref())
    assert out["roster_name_check"] == "pass", out


def test_witness_not_in_the_record_fails():
    roster = {"speakers": [_speaker("Mr. Graham Doyle", member=False)]}
    out = run_roster_name_check("Mr. Derek Tierney told the committee the agency was on track.", roster, _ref())
    assert out["roster_name_check"] == "fail" and out["names_not_in_roster"] == ["Derek Tierney"]


def test_a_non_member_name_is_not_accepted_as_a_member_and_vice_versa():
    roster = {"speakers": [_speaker("Mr. Graham Doyle", member=False)]}
    out = run_roster_name_check("Deputy Ged Nash said the agency was on track.", roster, _ref())
    assert out["names_not_in_roster"] == ["Ged Nash"]


def test_irish_titles_alone_are_roles_not_names():
    roster = {"speakers": [_speaker("An Leas-Chathaoirleach", member=False)]}
    summary = "An Leas-Chathaoirleach and the Cathaoirleach said time was short. The Ceann Comhairle ruled."
    out = run_roster_name_check(summary, roster, _ref())
    assert out["roster_name_check"] == "pass" and out["names_not_in_roster"] == []


def test_acting_chair_named_with_a_deputy_is_matched_to_that_member():
    roster = _xml_roster("debate_sample.xml", "dbsect_1", "2026-12-01")
    out = run_roster_name_check("Deputy David Maxwell, in the chair, moved on.", roster, _ref())
    assert out["roster_name_check"] == "pass"


def test_multi_word_surname_is_judged_as_a_member_as_of_the_date():
    """Regression: 'Boyd Barrett' style surnames were treated as unknown full names."""
    ref = _ref()
    out = run_current_member_check("Deputy Ó Broin spoke.", ref, "2026-03-01")
    assert out["current_member_check"] == "pass"


def test_possessive_does_not_become_part_of_the_name():
    out = run_roster_name_check("Deputy Ó Broin\u2019s amendment was rejected.", ROSTER, _ref())
    assert out["roster_name_check"] == "pass", out


def test_typographic_apostrophe_in_a_surname_is_not_cut_short():
    """Regression: "Jim O’Callaghan" was read as "Jim O" and failed the roster check."""
    roster = {"speakers": [_speaker("Jim O'Callaghan", "Jim-O'Callaghan.D.2011-03-09")]}
    out = run_roster_name_check("Minister Jim O\u2019Callaghan told the House the Bill was urgent.", roster, None)
    assert out["roster_name_check"] == "pass", out
    out = run_roster_name_check("Minister Jim O\u2019Callaghan said no. Deputy Ged Nash agreed.", roster, _ref())
    assert out["names_not_in_roster"] == ["Ged Nash"]  # only the genuinely absent name is reported


# --- an office holder who said a word has not "argued" ----------------------------------

BRIEF = lambda: _xml_roster("debate_housing_minister_brief.xml", "dbsect_34", "2026-02-12")


def test_minister_who_only_said_agreed_has_not_argued_regression_social_housing():
    """Regression: a Minister of State spoke one word ("Agreed."); the mover made the case."""
    roster = BRIEF()
    minister = next(s for s in roster["speakers"] if s["display_name"] == "Michael Murphy")
    assert minister["word_count"] == 1
    out = run_office_claim_check("The Minister argued that the Bill fixes the waiting list problem.", roster)
    assert out["office_claim_check"] == "fail" and out["office_claims_unmatched"] == ["the Minister"]


@pytest.mark.parametrize("summary", [
    "The Minister confirmed the Government's support for the Bill.",
    "The Minister said the Government would not oppose the Bill.",
    "The Minister of State replied briefly.",
])
def test_brief_speech_still_supports_non_argument_claims(summary):
    assert run_office_claim_check(summary, BRIEF())["office_claim_check"] == "pass"


def test_substantial_speech_supports_an_argument_claim():
    roster = {"speakers": [{"display_name": "Michael Murphy", "is_member": True, "capacities": [], "word_count": 120,
                            "offices_on_date": [{"name": "Minister of State at the Department of Health", "kind": "minister_of_state"}]}]}
    assert run_office_claim_check("The Minister argued that the Bill was well drafted.", roster)["office_claim_check"] == "pass"


def test_rosters_without_word_counts_are_not_held_to_the_substance_rule():
    roster = {"speakers": [{"display_name": "Michael Murphy", "is_member": True, "capacities": [],
                            "offices_on_date": [{"name": "Minister of State at the Department of Health", "kind": "minister_of_state"}]}]}
    assert run_office_claim_check("The Minister argued that the Bill was well drafted.", roster)["office_claim_check"] == "pass"


# --- gaps found by the independent requirements check ----------------------------------------

_MINISTER_FOR_HOUSING = {
    "speakers": [{"display_name": "James Browne", "is_member": True, "capacities": [], "word_count": 200,
                  "offices_on_date": [{"name": "Minister for Housing, Local Government and Heritage", "kind": "minister"}]}]
}


def test_portfolio_is_matched_on_its_first_segment_not_the_whole_clause():
    """Regression: "the Minister for Housing, Deputy Browne, said" was read as portfolio "Housing, Deputy Browne"."""
    for summary in (
        "The Minister for Housing, Deputy Browne, said the plan works.",
        "The Minister for Housing (Deputy Browne) said the plan works.",
        "The Minister for Housing, Local Government and Heritage said the plan works.",
    ):
        assert run_office_claim_check(summary, _MINISTER_FOR_HOUSING)["office_claim_check"] == "pass", summary
    out = run_office_claim_check("The Minister for Health, Deputy Browne, said the plan works.", _MINISTER_FOR_HOUSING)
    assert out["office_claims_unmatched"] == ["the Minister for Health"]


def test_untitled_name_before_a_verb_is_checked_when_it_starts_with_a_members_first_name():
    roster = {"speakers": [_speaker("Mary Murphy", "Mary-Murphy.D.2024-11-29")]}
    ref = _ref()
    out = run_roster_name_check("Ged Nash argued that the Bill was flawed.", roster, ref)
    assert out["roster_name_check"] == "fail" and out["names_not_in_roster"] == ["Ged Nash"]
    out = run_roster_name_check("Taoiseach Peter Doyle said the date would hold.", roster, ref)
    assert out["names_not_in_roster"] == ["Peter Doyle"]
    assert run_roster_name_check("Mary Murphy argued that the Bill was flawed.", roster, ref)["roster_name_check"] == "pass"


@pytest.mark.parametrize("summary", [
    "Sinn Féin criticised the Government over the delay.",
    "The Health Service Executive said the plan was on track.",
    "Fine Gael welcomed the amendment.",
])
def test_parties_and_bodies_before_a_verb_are_not_read_as_people(summary):
    out = run_roster_name_check(summary, {"speakers": [_speaker("Mary Murphy", "Mary-Murphy.D.2024-11-29")]}, _ref())
    assert out["roster_name_check"] == "pass", out


def test_untitled_names_are_not_extracted_without_a_reference():
    roster = {"speakers": [_speaker("Mary Murphy")]}
    assert run_roster_name_check("Ged Nash argued that the Bill was flawed.", roster, None)["roster_name_check"] == "pass"


def test_last_word_of_a_multi_word_surname_matches_the_member():
    base = _ref()
    barrett = {
        "member_code": "Richard-Boyd-Barrett.D.2011-03-09", "full_name": "Richard Boyd Barrett",
        "show_as": "Richard Boyd Barrett", "first_name": "Richard", "last_name": "Boyd Barrett",
        "memberships": [{"house": "dail", "house_no": 34, "start": "2024-11-29", "end": None, "parties": [],
                         "represents": {"type": "constituency", "code": "x", "show_as": "Dún Laoghaire"}}],
        "offices": [],
    }
    ref = ReferenceMembers(members=base.members + [barrett])
    roster = {"speakers": [_speaker("Richard Boyd Barrett", barrett["member_code"])]}
    for text in ("Deputy Barrett said no.", "Deputy Boyd Barrett said no.", "Deputy Boyd Barrett\u2019s amendment failed."):
        assert run_roster_name_check(text, roster, ref)["roster_name_check"] == "pass", text
    assert run_current_member_check("Deputy Barrett said no.", ref, "2026-03-01")["current_member_check"] == "pass"


def test_role_check_ignores_phrases_that_are_not_names():
    """Regression (real run): "government whips on votes" and "Government's majority" produced
    junk 'unverifiable' warnings such as ['whips on votes'] and ['s']."""
    summary = (
        "Senators voiced concerns about the influence of government whips on votes and whether the "
        "Government's majority truly represented the House. Opposition TD Ged Nash spoke."
    )
    out = run_role_check(summary, _role_ref(), _role_roster())
    assert [w[0] for w in out["role_check_warnings"]] == ["Ged Nash"]
    assert out["role_check"] == "soft_fail"


def test_name_at_the_end_of_a_sentence_does_not_keep_its_full_stop():
    """Regression (real run): "proposed by TD Carol Nolan." stored name_check=fail for 'Carol Nolan.'"""
    summary = "The Bill was proposed by TD Carol Nolan. The House agreed."
    transcript = "Carol Nolan: I move the Bill.\n\nThe Ceann Comhairle: Agreed."
    out = run_name_check(summary, transcript)
    assert out["name_check"] == "pass", out
    assert out["mentioned_persons"] == ["Carol Nolan"]


def test_a_middle_initial_keeps_its_dot():
    from verification import _extract_names_from_summary

    assert "Conor D. McGuinness" in _extract_names_from_summary("Deputy Conor D. McGuinness spoke for Waterford.")
