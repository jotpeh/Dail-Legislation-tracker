import pytest
from fastapi.testclient import TestClient

from api import app


@pytest.fixture(scope="module")
def client():
    # Entering the context runs the app's startup, which migrates the database schema.
    with TestClient(app) as test_client:
        yield test_client


def test_reports_weekly_endpoint_shapes(client):
    resp = client.get("/reports/weekly", params={"chamber": "Dáil", "days": 30})
    assert resp.status_code in (200, 404)
    if resp.status_code == 200:
        data = resp.json()
        assert "markdown" in data
        assert "items" in data


def test_metrics_status_endpoint_shape(client):
    resp = client.get("/metrics/legislation/status")
    assert resp.status_code == 200
    data = resp.json()
    assert "by_status" in data

