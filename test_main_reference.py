"""A run must not proceed with an empty member reference."""
import sys
import unittest.mock as mock

import pytest

import main
from reference_members import ReferenceMembers


def test_run_stops_before_fetching_anything_when_the_reference_is_empty(monkeypatch):
    harvester = mock.Mock()
    monkeypatch.setattr(sys, "argv", ["main.py"])
    monkeypatch.setattr(main, "LegislativeDB", mock.Mock())
    monkeypatch.setattr(main, "OireachtasHarvester", mock.Mock(return_value=harvester))
    monkeypatch.setattr(main, "LegislativeBrain", mock.Mock())
    monkeypatch.setattr(main, "LocalLegislativeEditor", mock.Mock())
    monkeypatch.setattr(main, "LegislativeMessenger", mock.Mock())
    monkeypatch.setattr(main, "load_or_refresh", lambda: ReferenceMembers())
    with pytest.raises(SystemExit) as exc:
        main.main()
    assert exc.value.code == 1
    harvester.get_active_bills.assert_not_called()
