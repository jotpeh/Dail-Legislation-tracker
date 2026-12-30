"""Tests for shared chamber inference (chamber.py)."""

import pytest

from chamber import infer_chamber, infer_chamber_from_uri


def test_infer_chamber_from_text_seanad():
    assert infer_chamber(text="Debate in the Seanad") == "Seanad"
    assert infer_chamber(text="Senator Murphy spoke") == "Seanad"
    assert infer_chamber(text="The Cathaoirleach") == "Seanad"


def test_infer_chamber_from_text_committee():
    assert infer_chamber(text="Joint committee on health") == "Committee"
    assert infer_chamber(text="Select committee meeting") == "Committee"
    assert infer_chamber(text="committee on finance") == "Committee"


def test_infer_chamber_from_text_dail():
    assert infer_chamber(text="Dáil Éireann debate") == "Dáil"
    assert infer_chamber(text="TD and Teachta Dála") == "Dáil"
    assert infer_chamber(text="Ceann Comhairle") == "Dáil"
    assert infer_chamber(text="dail sitting") == "Dáil"


def test_infer_chamber_from_text_default():
    assert infer_chamber(text="") == "Dáil"
    assert infer_chamber(text=None) == "Dáil"
    assert infer_chamber(text="Generic debate with no chamber cues") == "Dáil"


def test_infer_chamber_from_uri():
    assert infer_chamber_from_uri("https://api.oireachtas.ie/v1/dail/2026-02-11") == "Dáil"
    assert infer_chamber_from_uri("/dail/debate/123") == "Dáil"
    assert infer_chamber_from_uri("/seanad/sitting") == "Seanad"
    assert infer_chamber_from_uri("https://example.ie/seanad/2026") == "Seanad"
    assert infer_chamber_from_uri("joint_committee_on_health_2026") == "Committee"
    assert infer_chamber_from_uri("committee_of_public_accounts") == "Committee"
    assert infer_chamber_from_uri("") is None
    assert infer_chamber_from_uri(None) is None
    assert infer_chamber_from_uri("/unknown/path") is None


def test_infer_chamber_uri_wins_over_text():
    assert infer_chamber(uri="/seanad/2026", text="committee meeting") == "Seanad"
    assert infer_chamber(uri="/dail/debate", text="Senator X") == "Dáil"
    assert infer_chamber(uri="joint_committee_on_health", text="Dáil sitting") == "Committee"


def test_infer_chamber_text_fallback_when_uri_empty():
    assert infer_chamber(uri=None, text="Seanad Éireann") == "Seanad"
    assert infer_chamber(uri="", text="Joint committee") == "Committee"
