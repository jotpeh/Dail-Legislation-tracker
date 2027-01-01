"""Tests that the parser keeps speaker identity from the debate XML."""
from pathlib import Path

import pytest

from parser import OireachtasParser, SectionRecord

FIX = Path(__file__).parent / "test_fixtures"


@pytest.fixture(scope="module")
def sections():
    parser = OireachtasParser(raw_data_dir="/tmp/raw_data_tests")
    return parser.parse_debate_sections((FIX / "debate_sample.xml").read_bytes())


def test_each_section_is_a_record_with_transcript_and_speakers(sections):
    assert set(sections) == {"dbsect_1", "dbsect_2"}
    assert isinstance(sections["dbsect_1"], SectionRecord)
    assert {s["display_name"] for s in sections["dbsect_2"].speakers} == {"Ged Nash"}


def test_speaker_lines_use_record_names_never_the_raw_eid(sections):
    text = sections["dbsect_1"].transcript
    assert "GeraldNash" not in text and "EoinOBroin" not in text and "PeterBurke:" not in text
    lines = {block.split(": ", 1)[0] for block in text.split("\n\n")}
    assert "Ged Nash" in lines and "Eoin Ó Broin" in lines and "Peter Burke" in lines


def test_member_speaking_in_office_shows_the_office(sections):
    text = sections["dbsect_1"].transcript
    assert "Peter Burke (Minister for Enterprise, Tourism and Employment): I move" in text
    assert "David Maxwell (An Cathaoirleach Gníomhach): The House" in text


def test_non_members_keep_the_record_label_and_no_unknown_label(sections):
    text = sections["dbsect_1"].transcript
    assert "Mr. Graham Doyle: As the witness" in text
    assert "An Leas-Chathaoirleach: Time is short." in text
    assert "Deputy Mystery Person: Unknown id" in text  # id not in the record's table
    assert "Unknown:" not in text
    assert "Unknown speaker: No label at all." in text  # nothing to name, but the speech is kept


def test_speaker_ids_resolve_through_the_records_people_table(sections):
    by_id = {s["record_id"]: s for s in sections["dbsect_1"].speakers}
    assert by_id["GeraldNash"]["member_code"] == "Gerald-Nash.D.2011-03-09"
    assert by_id["EoinOBroin"]["member_code"] == "Eoin-Ó-Broin.D.2016-10-03"
    assert by_id["NotInTable"]["is_member"] is False


def test_empty_or_invalid_xml_gives_no_sections():
    parser = OireachtasParser(raw_data_dir="/tmp/raw_data_tests")
    assert parser.parse_debate_sections(b"") == {}
    assert parser.parse_debate_sections(b"<not xml") == {}


def test_parse_debate_xml_still_works_for_its_caller():
    parser = OireachtasParser(raw_data_dir="/tmp/raw_data_tests")
    speeches = parser.parse_debate_xml((FIX / "debate_sample.xml").read_bytes())
    assert speeches and {"speaker", "text"} <= set(speeches[0])


def test_non_member_speakers_carry_no_member_details_in_the_parsed_roster(sections):
    for s in sections["dbsect_1"].speakers:
        if not s["is_member"]:
            assert s["member_code"] is None and "party" not in s and "offices_on_date" not in s


def test_irish_chair_titles_are_kept_as_the_record_writes_them(sections):
    names = {s["display_name"] for s in sections["dbsect_1"].speakers}
    assert "An Leas-Chathaoirleach" in names
    # The acting chair is resolved to the member named in the record, with the title as capacity.
    chair = next(s for s in sections["dbsect_1"].speakers if s["member_code"] == "David-Maxwell.D.2024-11-29")
    assert chair["display_name"] == "David Maxwell" and chair["capacities"] == ["An Cathaoirleach Gníomhach"]
