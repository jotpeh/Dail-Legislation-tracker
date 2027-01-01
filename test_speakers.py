"""Tests for speaker resolution and the per-debate roster."""
import json
from pathlib import Path

import pytest

from parser import OireachtasParser
from reference_members import ReferenceMembers, build_cache
from speakers import (
    build_roster,
    clean_capacity,
    member_code_from_href,
    roster_prompt_block,
    speech_identity,
    speech_label,
)

FIX = Path(__file__).parent / "test_fixtures"
NASH = "Gerald-Nash.D.2011-03-09"
BURKE = "Peter-Burke.D.2016-10-03"
OBROIN = "Eoin-Ó-Broin.D.2016-10-03"
MAXWELL = "David-Maxwell.D.2024-11-29"


def _results(name):
    return json.loads((FIX / f"members_api_{name}.json").read_text(encoding="utf-8"))["results"]


@pytest.fixture(scope="module")
def ref():
    cache = build_cache({"dail": _results("dail"), "seanad": _results("seanad")})
    return ReferenceMembers(members=cache["members"])


@pytest.fixture(scope="module")
def raw_speakers():
    section = OireachtasParser(raw_data_dir="/tmp/raw_data_tests").parse_debate_sections(
        (FIX / "debate_sample.xml").read_bytes()
    )["dbsect_1"]
    return section.speakers


def test_member_code_comes_from_the_href_tail_not_the_eid_text():
    assert member_code_from_href("/ie/oireachtas/member/id/Gerald-Nash.D.2011-03-09") == NASH
    assert member_code_from_href("") is None and member_code_from_href("/somewhere/else") is None
    # eId `GeraldNash` is not how the member is named on the record; the people table decides.
    people = {"GeraldNash": {"member_code": NASH, "show_as": "Ged Nash"}}
    ident = speech_identity({"by": "#GeraldNash", "as": "", "from": "Deputy Ged Nash"}, people)
    assert ident["member_code"] == NASH and ident["display_name"] == "Ged Nash" and ident["is_member"]


def test_capacity_is_cleaned_and_shown_in_the_label():
    assert clean_capacity("#Minister_for_Housing,_Local_Government_and_Heritage") == (
        "Minister for Housing, Local Government and Heritage"
    )
    people = {"PeterBurke": {"member_code": BURKE, "show_as": "Peter Burke"}}
    ident = speech_identity({"by": "#PeterBurke", "as": "#Minister_for_Culture", "from": "x"}, people)
    assert speech_label(ident) == "Peter Burke (Minister for Culture)"


def test_unresolved_and_empty_ids_keep_the_record_label():
    ident = speech_identity({"by": "#", "as": "", "from": "  Mr.  Graham Doyle "}, {})
    assert (ident["is_member"], ident["display_name"], ident["member_code"]) == (False, "Mr. Graham Doyle", None)
    ident = speech_identity({"by": "#Ghost", "as": "", "from": "Deputy Mystery Person"}, {})
    assert (ident["is_member"], ident["display_name"]) == (False, "Deputy Mystery Person")


def test_speakers_are_aggregated_one_entry_per_person_most_active_first(raw_speakers):
    burke = [s for s in raw_speakers if s["member_code"] == BURKE]
    assert len(burke) == 1
    assert burke[0]["speech_count"] == 2
    # He spoke once as Minister and once as himself: one entry, the capacity listed once.
    assert burke[0]["capacities"] == ["Minister for Enterprise, Tourism and Employment"]
    counts = [s["speech_count"] for s in raw_speakers]
    assert counts == sorted(counts, reverse=True)
    assert raw_speakers[0]["member_code"] == BURKE


def test_empty_label_speech_is_not_a_named_speaker(raw_speakers):
    assert all(s["display_name"] != "Unknown speaker" for s in raw_speakers)


def test_roster_adds_party_constituency_and_offices_as_of_the_debate_date(ref, raw_speakers):
    roster = build_roster(raw_speakers, ref, "2026-12-01", "Dáil")
    by_code = {s["member_code"]: s for s in roster["speakers"] if s["member_code"]}
    burke = by_code[BURKE]
    assert burke["party"] == "Fine Gael" and burke["represents"] == "Longford-Westmeath" and burke["house"] == "dail"
    assert sorted(o["name"] for o in burke["offices_on_date"]) == [
        "Minister for Culture, Communications and Sport",
        "Minister for Enterprise, Tourism and Employment",
    ]
    assert burke["side"] == "government"
    assert by_code[NASH]["party"] == "Labour Party" and by_code[NASH]["side"] is None
    # The same people on an earlier date: no ministerial office yet.
    early = build_roster(raw_speakers, ref, "2024-12-15", "Dáil")
    assert [s for s in early["speakers"] if s["member_code"] == BURKE][0]["offices_on_date"] == []


def test_non_members_get_no_party_constituency_or_office(ref, raw_speakers):
    roster = build_roster(raw_speakers, ref, "2026-12-01", "Dáil")
    witness = next(s for s in roster["speakers"] if s["display_name"] == "Mr. Graham Doyle")
    assert witness["is_member"] is False
    assert witness["member_code"] is None and witness["party"] is None
    assert witness["represents"] is None and witness["offices_on_date"] == [] and witness["side"] is None


def test_member_missing_from_the_reference_keeps_the_record_name(ref, raw_speakers):
    roster = build_roster(raw_speakers, ref, "2026-12-01", "Dáil")
    ghost = next(s for s in roster["speakers"] if s["record_id"] == "NobodyKnown")
    assert ghost["display_name"] == "Nobody Known" and ghost["in_reference"] is False and ghost["party"] is None


def test_no_reference_still_gives_a_roster_of_names(raw_speakers):
    roster = build_roster(raw_speakers, None, "2026-12-01", "Dáil")
    assert {s["display_name"] for s in roster["speakers"]} >= {"Ged Nash", "Mr. Graham Doyle"}
    assert all(s["party"] is None for s in roster["speakers"])


def test_member_in_both_houses_gets_details_for_the_debates_house(ref):
    raw = [{"record_id": "EoinOBroin", "label": "", "display_name": "Eoin Ó Broin", "is_member": True,
            "member_code": OBROIN, "capacities": [], "speech_count": 1}]
    dail = build_roster(raw, ref, "2026-03-01", "Dáil")["speakers"][0]
    seanad = build_roster(raw, ref, "2026-03-01", "Seanad")["speakers"][0]
    assert (dail["house"], dail["represents"]) == ("dail", "Dublin Mid-West")
    assert (seanad["house"], seanad["represents"]) == ("seanad", "Cultural and Educational Panel")


def test_prompt_block_lists_only_roster_people_and_marks_non_members(ref, raw_speakers):
    block = roster_prompt_block(build_roster(raw_speakers, ref, "2026-12-01", "Dáil"))
    assert block.startswith("Participants in this debate (the only people you may name):")
    assert "- Ged Nash, TD, Labour Party, Louth" in block
    assert "- Mr. Graham Doyle (not a member of the Oireachtas)" in block
    assert "Fine Gael" in block
    assert "Government" in block.split("Peter Burke")[1].split("\n")[0]
    assert '"a speaker"' in block


def test_prompt_block_is_capped_and_says_how_many_were_left_out():
    speakers = [
        {"display_name": f"Person {i}", "is_member": False, "capacities": [], "offices_on_date": [], "speech_count": 50 - i}
        for i in range(45)
    ]
    block = roster_prompt_block({"speakers": speakers})
    assert block.count("\n- ") == 41  # 40 people plus the "and N others" line
    assert "- …and 5 others" in block and "Person 39" in block and "Person 40" not in block


def test_prompt_block_is_empty_without_a_roster():
    assert roster_prompt_block(None) == "" and roster_prompt_block({"speakers": []}) == ""


def test_generic_labels_name_no_one_and_offices_are_listed_once(ref):
    from speakers import collect_speakers

    idents = [
        {"record_id": "", "label": "A Deputy", "display_name": "A Deputy", "is_member": False, "member_code": None, "capacity": ""},
        {"record_id": "", "label": "Deputies", "display_name": "Deputies", "is_member": False, "member_code": None, "capacity": ""},
        {"record_id": "", "label": "Mr. Graham Doyle", "display_name": "Mr. Graham Doyle", "is_member": False, "member_code": None, "capacity": ""},
    ]
    assert [s["display_name"] for s in collect_speakers(idents)] == ["Mr. Graham Doyle"]
    raw = [{"record_id": "PeterBurke", "label": "", "display_name": "Peter Burke", "is_member": True,
            "member_code": BURKE, "capacities": ["Minister for Culture, Communications and Sport"], "speech_count": 1}]
    burke = build_roster(raw, ref, "2026-12-01", "Dáil")["speakers"][0]
    names = [o["name"] for o in burke["offices_on_date"]]
    assert len(names) == len(set(names))
    block = roster_prompt_block({"speakers": [burke]})
    assert block.count("Minister for Culture, Communications and Sport") == 1
