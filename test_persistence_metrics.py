from datetime import datetime, timedelta

from persistence import LegislativeDB


def _seed_sample_data(db: LegislativeDB):
    cursor = db.conn.cursor()
    today = datetime.now().date()
    # Two bills, one enacted, one active
    cursor.execute(
        """
        INSERT INTO bills (bill_id, uri, title, status, date_initiated, date_enacted, last_updated, lifecycle_phase, stage, sponsor)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "2026-1",
            "/bill/2026/1",
            "Sample Bill One",
            "Enacted",
            (today - timedelta(days=10)).strftime("%Y-%m-%d"),
            today.strftime("%Y-%m-%d"),
            today.strftime("%Y-%m-%d"),
            "Completed",
            "Fifth Stage",
            "Sponsor A",
        ),
    )
    cursor.execute(
        """
        INSERT INTO bills (bill_id, uri, title, status, date_initiated, date_enacted, last_updated, lifecycle_phase, stage, sponsor)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            "2026-2",
            "/bill/2026/2",
            "Sample Bill Two",
            "Current",
            (today - timedelta(days=5)).strftime("%Y-%m-%d"),
            None,
            today.strftime("%Y-%m-%d"),
            "Active",
            "Second Stage",
            "Sponsor B",
        ),
    )
    db.conn.commit()


def _summaries_for(db, chamber="Seanad"):
    return {u["bill_id"]: u for u in db.get_weekly_changes(chamber=chamber, days=30)}


def test_weekly_changes_prefers_usable_summary_over_newer_junk():
    """Regression: a later-inserted junk row must not hide a valid summary."""
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    today = datetime.now().strftime("%Y-%m-%d")
    good = "The Seanad debated the Bill and the Minister outlined its aims."
    db.update_debate_summary("d-good", "2026-2", good, debate_date=today, chamber="Seanad")
    db.update_debate_summary(
        "d-junk", "2026-2", "Okay, thank you for the feedback. Would you like me to expand?",
        debate_date=today, chamber="Seanad",
    )
    items = _summaries_for(db)
    assert len(items) == 1
    assert items["2026-2"]["narrative_summary"] == good


def test_weekly_changes_picks_latest_usable_summary():
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    today = datetime.now().date()
    old = (today - timedelta(days=3)).strftime("%Y-%m-%d")
    db.update_debate_summary("d-new", "2026-2", "Newer valid summary of the debate.",
                             debate_date=today.strftime("%Y-%m-%d"), chamber="Seanad")
    db.update_debate_summary("d-old", "2026-2", "Older valid summary of the debate.",
                             debate_date=old, chamber="Seanad")
    items = _summaries_for(db)
    assert items["2026-2"]["narrative_summary"] == "Newer valid summary of the debate."


def test_weekly_changes_falls_back_to_junk_so_report_can_withhold():
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    today = datetime.now().strftime("%Y-%m-%d")
    junk = "Okay, sure thing! Let me know if you want more."
    db.update_debate_summary("d-junk", "2026-2", junk, debate_date=today, chamber="Seanad")
    items = _summaries_for(db)
    assert items["2026-2"]["narrative_summary"] == junk


def test_legislative_metrics_by_status():
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    metrics = db.get_legislative_metrics_by_status()
    assert "Enacted" in metrics
    assert metrics["Enacted"]["count"] == 1
    assert metrics["Enacted"]["min_days"] <= metrics["Enacted"]["max_days"]


def test_sponsor_metrics_basic():
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    sponsors = db.get_sponsor_metrics()
    sponsor_names = {s["sponsor"] for s in sponsors}
    assert "Sponsor A" in sponsor_names
    assert "Sponsor B" in sponsor_names

