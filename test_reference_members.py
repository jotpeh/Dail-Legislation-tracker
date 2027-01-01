"""Tests for the dated member reference (schema v2) built from API-shaped fixtures."""
import json
from pathlib import Path

import pytest

import reference_members as rm
from reference_members import (
    ReferenceMembers,
    ReferenceUnavailableError,
    build_cache,
    house_for_chamber,
    name_keys,
    normalize_name,
    office_kind,
)

FIX = Path(__file__).parent / "test_fixtures"
BURKE = "Peter-Burke.D.2016-10-03"
NASH = "Gerald-Nash.D.2011-03-09"
OBROIN = "Eoin-Ó-Broin.D.2016-10-03"
OREILLY = "Sean-O'Reilly.D.2020-02-08"
MARY = "Mary-Murphy.D.2024-11-29"
MICHAEL = "Michael-Murphy.D.2016-10-03"


def _results(name):
    return json.loads((FIX / f"members_api_{name}.json").read_text(encoding="utf-8"))["results"]


@pytest.fixture(scope="module")
def cache():
    return build_cache({"dail": _results("dail"), "seanad": _results("seanad")}, updated="2026-12-31T00:00:00+00:00")


@pytest.fixture(scope="module")
def ref(cache):
    return ReferenceMembers(members=cache["members"], updated=cache["updated"])


def test_cache_has_one_member_per_code_and_schema_fields(cache):
    codes = [m["member_code"] for m in cache["members"]]
    assert len(codes) == len(set(codes)) == 8  # 7 Dáil + Seanad-only Garret; Ó Broin is in both
    assert cache["schema_version"] == 2
    assert cache["houses"] == {"dail": 34, "seanad": 27}
    nash = next(m for m in cache["members"] if m["member_code"] == NASH)
    assert nash["show_as"] == "Ged Nash" and nash["first_name"] == "Ged"


def test_duplicate_code_in_one_house_raises():
    dup = _results("dail") + [_results("dail")[0]]
    with pytest.raises(ValueError):
        build_cache({"dail": dup})


def test_member_in_both_houses_is_merged_and_selected_by_house(ref):
    houses = {m["house"] for m in ref.find_by_code(OBROIN)["memberships"]}
    assert houses == {"dail", "seanad"}
    dail = ref.member_as_of(OBROIN, "2026-03-01", house="dail")
    seanad = ref.member_as_of(OBROIN, "2026-03-01", house="seanad")
    assert dail["represents"] == "Dublin Mid-West"
    assert seanad["represents"] == "Cultural and Educational Panel"


def test_offices_on_respects_date_ranges_and_same_day_handover(ref):
    names = lambda day: sorted(o["name"] for o in ref.offices_on(BURKE, day))
    assert names("2024-12-01") == []
    assert names("2025-03-01") == ["Minister for Enterprise, Trade and Employment"]
    assert names("2026-10-01") == ["Minister for Enterprise, Tourism and Employment"]
    # The day one office ends and the next begin, every office in force that day is returned.
    assert len(ref.offices_on(BURKE, "2026-11-06")) == 3
    after = ref.offices_on(BURKE, "2026-12-01")
    assert sorted(o["name"] for o in after) == [
        "Minister for Culture, Communications and Sport",
        "Minister for Enterprise, Tourism and Employment",
    ]
    assert all(o["end"] is None for o in after)


def test_party_follows_dated_party_change(ref):
    assert ref.party_on(OREILLY, "2026-02-28") == "Labour Party"
    assert ref.party_on(OREILLY, "2026-03-01") == "Independent"


def test_member_is_not_as_of_outside_their_membership(ref):
    assert ref.member_as_of(OREILLY, "2026-06-30") is not None
    assert ref.member_as_of(OREILLY, "2026-07-01") is None
    assert ref.member_as_of(OREILLY, "2024-11-28") is None


@pytest.mark.parametrize(
    "name,kind",
    [
        ("Minister for Housing, Local Government and Heritage", "minister"),
        ("Minister of State at the Department of Health", "minister_of_state"),
        ("Taoiseach", "minister"),
        ("Tánaiste and Minister for Foreign Affairs", "minister"),
        ("Ceann Comhairle", "chair"),
        ("Leas-Cheann Comhairle", "chair"),
        ("Chair of the Committee on Health", "other"),
    ],
)
def test_office_kind_comes_from_name_prefix(name, kind):
    assert office_kind(name) == kind


def test_kind_is_never_inferred_from_party(ref):
    # Michael Murphy holds a Minister of State office; Mary Murphy is in the same party and holds none.
    assert ref.is_government_on(MICHAEL, "2026-03-01") is True
    assert ref.is_government_on(MARY, "2026-03-01") is False


@pytest.mark.parametrize(
    "text",
    [
        "Deputy Ged Nash", "Ged Nash", "Gerald Nash", "Senator Ged Nash", "Teachta Ged Nash",
        "ged nash", "Minister Ged Nash",
    ],
)
def test_aliases_match_title_and_formal_name_variants(ref, text):
    assert [m["member_code"] for m in ref.find_by_name(text)] == [NASH]


@pytest.mark.parametrize("text", ["Eoin Ó Broin", "Eoin O Broin", "Eoin O'Broin", "Deputy Eoin Ó Broin"])
def test_fada_and_apostrophe_variants_match(ref, text):
    assert [m["member_code"] for m in ref.find_by_name(text)] == [OBROIN]


@pytest.mark.parametrize("text", ["Sean O'Reilly", "Sean O\u2019Reilly", "Sean O Reilly", "Sean OReilly"])
def test_typographic_apostrophe_matches(ref, text):
    assert [m["member_code"] for m in ref.find_by_name(text)] == [OREILLY]


def test_bare_surname_is_not_an_alias_and_matches_all_holders(ref):
    assert "nash" not in ref._alias_index
    assert sorted(m["member_code"] for m in ref.find_by_name("Murphy")) == [MARY, MICHAEL]
    # Restricted to the speakers of one debate it resolves to one person.
    assert [m["member_code"] for m in ref.find_by_name("Murphy", candidate_codes=[MARY])] == [MARY]


def test_unknown_name_matches_nothing(ref):
    assert ref.find_by_name("Rónán Crowe") == []


def test_normalize_name_strips_titles_and_accents():
    assert normalize_name("Deputy Eoin Ó Broin") == "eoin o broin"
    assert normalize_name("Minister of State Michael Murphy") == "michael murphy"
    assert "sean oreilly" in name_keys("Sean O\u2019Reilly") and "sean o reilly" in name_keys("Sean O'Reilly")


def test_house_for_chamber():
    assert house_for_chamber("Dáil") == "dail"
    assert house_for_chamber("Seanad") == "seanad"
    assert house_for_chamber("Committee") is None


def test_cache_without_schema_version_2_is_stale(tmp_path, monkeypatch):
    path = tmp_path / "members_cache.json"
    path.write_text(json.dumps({"member_names": ["A B"], "updated": "2026-12-30T00:00:00"}))
    calls = []
    monkeypatch.setattr(rm, "refresh_cache", lambda p: calls.append(p) or (_ for _ in ()).throw(RuntimeError("offline")))
    ref = rm.load_or_refresh(cache_path=str(path), csv_path=str(tmp_path / "none.csv"))
    assert calls, "a v1 cache must trigger a refresh"
    assert not ref.is_usable()


def test_failed_refresh_keeps_existing_cache_and_reports_age(tmp_path, monkeypatch, cache, caplog):
    path = tmp_path / "members_cache.json"
    old = dict(cache, updated="2020-01-01T00:00:00+00:00")
    path.write_text(json.dumps(old))
    # Make the cache look big enough to count as usable for this test.
    monkeypatch.setattr(rm, "MIN_REASONABLE_MEMBER_COUNT", 5)
    monkeypatch.setattr(rm, "refresh_cache", lambda p: (_ for _ in ()).throw(RuntimeError("offline")))
    with caplog.at_level("WARNING"):
        ref = rm.load_or_refresh(cache_path=str(path), csv_path=str(tmp_path / "none.csv"))
    assert ref.member_count() == 8 and ref.is_usable()
    assert ref.age_days() > 365
    assert any("days old" in r.message for r in caplog.records)


def test_require_usable_raises_clear_error_for_empty_reference():
    with pytest.raises(ReferenceUnavailableError, match="reference_members refresh"):
        rm.require_usable(ReferenceMembers())
    with pytest.raises(ReferenceUnavailableError):
        rm.require_usable(None)


def test_refresh_refuses_to_overwrite_cache_with_tiny_result(tmp_path, monkeypatch):
    path = tmp_path / "members_cache.json"
    path.write_text("keep me")
    monkeypatch.setattr(rm, "_fetch_house", lambda house, no, timeout=30: _results(house))
    with pytest.raises(ReferenceUnavailableError):
        rm.refresh_cache(str(path))
    assert path.read_text() == "keep me"


def test_refresh_writes_schema_v2_atomically(tmp_path, monkeypatch):
    path = tmp_path / "members_cache.json"
    monkeypatch.setattr(rm, "MIN_REASONABLE_MEMBER_COUNT", 5)
    monkeypatch.setattr(rm, "_fetch_house", lambda house, no, timeout=30: _results(house))
    rm.refresh_cache(str(path))
    data = json.loads(path.read_text(encoding="utf-8"))
    assert data["schema_version"] == 2 and len(data["members"]) == 8
    assert not list(tmp_path.glob("*.tmp"))


def test_government_opposition_csv_override_still_loads(tmp_path):
    csv = tmp_path / "go.csv"
    csv.write_text("name,role,house,party\nMary Murphy,government,Dáil,FF\nEoin Ó Broin,opposition,Dáil,SF\n", encoding="utf-8")
    gov, opp = rm._load_csv_override(str(csv))
    assert gov == {"Mary Murphy"} and opp == {"Eoin Ó Broin"}


def test_cli_reports_counts_per_house_and_office_records(tmp_path, monkeypatch, caplog):
    path = tmp_path / "members_cache.json"
    monkeypatch.setattr(rm, "DEFAULT_CACHE_PATH", str(path))
    monkeypatch.setattr(rm, "DEFAULT_CSV_PATH", str(tmp_path / "none.csv"))
    monkeypatch.setattr(rm, "MIN_REASONABLE_MEMBER_COUNT", 5)
    monkeypatch.setattr(rm, "_fetch_house", lambda house, no, timeout=30: _results(house))
    with caplog.at_level("INFO"):
        rm.main(["refresh"])
    summary = next(r.message for r in caplog.records if r.message.startswith("Members:"))
    # 8 members; one sits in both houses, so the house counts add up to 9.
    assert "8 (dail 7, seanad 2)" in summary and "6 office records" in summary
    assert "cache age: 0.0 days" in summary


def test_cli_offices_on_prints_the_offices_for_the_date(tmp_path, monkeypatch, caplog):
    path = tmp_path / "members_cache.json"
    monkeypatch.setattr(rm, "DEFAULT_CACHE_PATH", str(path))
    monkeypatch.setattr(rm, "DEFAULT_CSV_PATH", str(tmp_path / "none.csv"))
    monkeypatch.setattr(rm, "MIN_REASONABLE_MEMBER_COUNT", 5)
    monkeypatch.setattr(rm, "_fetch_house", lambda house, no, timeout=30: _results(house))
    with caplog.at_level("INFO"):
        rm.main(["offices-on", BURKE, "2026-12-01"])
    lines = [r.message for r in caplog.records if "[minister]" in r.message]
    assert len(lines) == 2 and all("2026-11-06 to now" in line for line in lines)


def test_reference_older_than_a_week_is_refreshed(tmp_path, monkeypatch, cache):
    path = tmp_path / "members_cache.json"
    path.write_text(json.dumps(dict(cache, updated="2020-01-01T00:00:00+00:00")))
    monkeypatch.setattr(rm, "MIN_REASONABLE_MEMBER_COUNT", 5)
    monkeypatch.setattr(rm, "_fetch_house", lambda house, no, timeout=30: _results(house))
    ref = rm.load_or_refresh(cache_path=str(path), csv_path=str(tmp_path / "none.csv"))
    assert ref.age_days() < 1


def test_fresh_reference_is_not_refreshed(tmp_path, monkeypatch, cache):
    from datetime import datetime, timezone

    path = tmp_path / "members_cache.json"
    path.write_text(json.dumps(dict(cache, updated=datetime.now(timezone.utc).isoformat(timespec="seconds"))))
    monkeypatch.setattr(rm, "MIN_REASONABLE_MEMBER_COUNT", 5)

    def boom(*a, **k):
        raise AssertionError("a fresh cache must not hit the network")

    monkeypatch.setattr(rm, "_fetch_house", boom)
    assert rm.load_or_refresh(cache_path=str(path), csv_path=str(tmp_path / "none.csv")).member_count() == 8


def test_multi_word_surname_alone_finds_the_member(ref):
    # "Ó Broin" is one surname written as two words; it must not be treated as an unknown full name.
    assert [m["member_code"] for m in ref.find_by_name("O Broin")] == [OBROIN]
    assert [m["member_code"] for m in ref.find_by_name("Ó Broin")] == [OBROIN]
    assert ref.find_by_name("Rónán Crowe") == []
