import argparse
import json
from datetime import datetime

from persistence import LegislativeDB


def load_qc_flags(raw):
    if not raw:
        return {}
    try:
        return json.loads(raw)
    except Exception:
        return {}


def find_problem_summaries(db):
    cursor = db.conn.cursor()
    cursor.execute(
        """
        SELECT debate_id, bill_id, debate_date, chamber, qc_flags
        FROM debates
        WHERE is_summarized = 1
        """
    )
    rows = cursor.fetchall()
    out = []
    for debate_id, bill_id, debate_date, chamber, qc_raw in rows:
        flags = load_qc_flags(qc_raw)
        role_state = flags.get("role_check")
        member_state = flags.get("current_member_check")
        non_current = flags.get("non_current_member_mentions") or []
        severe = False
        reasons = []
        if role_state == "fail":
            severe = True
            reasons.append("role_check=fail")
        if member_state == "fail" and non_current:
            severe = True
            reasons.append(
                "current_member_check=fail (non_current_members=%s)"
                % ", ".join(non_current[:3])
            )
        if not severe:
            continue
        out.append(
            {
                "debate_id": debate_id,
                "bill_id": bill_id,
                "debate_date": debate_date,
                "chamber": chamber,
                "reasons": reasons,
            }
        )
    return out


def mark_for_resummarise(db, debate_ids, delete=False):
    cursor = db.conn.cursor()
    if delete:
        cursor.executemany(
            "DELETE FROM debates WHERE debate_id = ?", [(d,) for d in debate_ids]
        )
    else:
        cursor.executemany(
            "UPDATE debates SET is_summarized = 0 WHERE debate_id = ?",
            [(d,) for d in debate_ids],
        )
    db.conn.commit()


def main():
    parser = argparse.ArgumentParser(
        description="Review and optionally repair debate summaries with severe QC issues."
    )
    parser.add_argument(
        "--mark-for-resummarise",
        action="store_true",
        help="Mark problematic debates so they will be re-summarised on the next run.",
    )
    parser.add_argument(
        "--delete",
        action="store_true",
        help="Delete problematic summaries entirely instead of just marking them.",
    )
    args = parser.parse_args()

    db = LegislativeDB()
    problems = find_problem_summaries(db)

    if not problems:
        print("No debates with severe QC issues were found.")
        return

    print(
        f"Found {len(problems)} debates with severe QC issues "
        f"as of {datetime.now().strftime('%Y-%m-%d %H:%M')}:"
    )
    for item in problems:
        print(
            f"- {item['debate_date']} [{item['chamber'] or 'Unknown'}] "
            f"bill_id={item['bill_id']} debate_id={item['debate_id']}"
        )
        print(f"  reasons: {', '.join(item['reasons'])}")

    if args.mark_for_resummarise or args.delete:
        debate_ids = [p["debate_id"] for p in problems]
        mark_for_resummarise(db, debate_ids, delete=args.delete)
        action = "deleted" if args.delete else "marked for re-summarise"
        print(f"\n{len(debate_ids)} debates have been {action}.")


if __name__ == "__main__":
    main()

