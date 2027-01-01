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



ROSTER = {
    "debate_date": "2026-02-12",
    "chamber": "Dáil",
    "speakers": [{"display_name": "Eoin Ó Broin", "is_member": True, "member_code": "Eoin-Ó-Broin.D.2016-10-03"}],
}


def test_speaker_roster_column_is_added_to_an_old_database(tmp_path):
    import sqlite3

    path = str(tmp_path / "old.db")
    conn = sqlite3.connect(path)
    conn.execute(
        "CREATE TABLE debates (debate_id TEXT PRIMARY KEY, bill_id TEXT, debate_date TEXT, "
        "transcript_content TEXT, is_summarized INTEGER DEFAULT 0)"
    )
    conn.execute("INSERT INTO debates (debate_id, bill_id, debate_date, transcript_content, is_summarized) VALUES ('old', 'b', '2026-01-01', 's', 1)")
    conn.commit()
    conn.close()

    db = LegislativeDB(db_path=path)
    cols = {r[1] for r in db.conn.execute("PRAGMA table_info(debates)")}
    assert "speaker_roster" in cols
    assert db.conn.execute("SELECT speaker_roster FROM debates WHERE debate_id='old'").fetchone()[0] is None
    assert db.conn.execute("SELECT count(*) FROM debates").fetchone()[0] == 1


def test_speaker_roster_round_trips_and_is_kept_when_not_supplied():
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    today = datetime.now().strftime("%Y-%m-%d")
    db.update_debate_summary(
        "d-roster", "2026-2", "A valid summary of the debate in the House.",
        debate_date=today, chamber="Seanad", speaker_roster=ROSTER,
        qc_flags_extra={"roster_name_check": "pass"},
    )
    item = _summaries_for(db)["2026-2"]
    assert item["speaker_roster"] == ROSTER
    assert item["qc_flags"]["roster_name_check"] == "pass"

    # Re-storing without a roster must not wipe the one already stored.
    db.update_debate_summary("d-roster", "2026-2", "A second valid summary of the same debate.", debate_date=today, chamber="Seanad")
    assert _summaries_for(db)["2026-2"]["speaker_roster"] == ROSTER


def test_debates_stored_before_the_change_have_no_roster():
    db = LegislativeDB(db_path=":memory:")
    _seed_sample_data(db)
    today = datetime.now().strftime("%Y-%m-%d")
    db.update_debate_summary("d-plain", "2026-2", "A valid summary of the debate in the House.", debate_date=today, chamber="Seanad")
    assert _summaries_for(db)["2026-2"]["speaker_roster"] is None
