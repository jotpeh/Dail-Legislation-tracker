from datetime import datetime
from reference_members import load_or_refresh
from verification import run_summary_reference_sanity, looks_conversational


class LegislativeMessenger:
    def __init__(self, db_manager):
        self.db = db_manager
    
    def generate_weekly_report(self, bill_ids=None, chamber=None, days=7, debug=False):
        """Builds a Markdown report for weekly activity, optionally filtered by chamber.

        debug=True: include heavy QC artefacts (source links, full transcripts).
        """
        report_date = datetime.now().strftime('%Y-%m-%d')
        title = "Weekly Legislative Update"
        if chamber:
            title = f"Weekly {chamber} Legislative Update"
        report = f"# {title}: {report_date}\n\n"

        report += (
            "_QC notes:_ `non_current_members` indicates names that could not be matched to the current Oireachtas "
            "membership list; `chamber_mismatch` means the summary text refers to a different chamber than this "
            "report (e.g. Seanad vs Dáil). Summaries are withheld when there is a hard contradiction in "
            "government/opposition role labelling, or when no valid summary was produced.\n\n"
        )

        # Fetch recent changes; if none are found within the requested window,
        # fall back to a slightly longer window so that infrequent sittings
        # still produce a meaningful report.
        effective_days = days
        updates = self.db.get_weekly_changes(chamber=chamber, days=days)
        if not updates and days < 30:
            fallback_days = 30
            updates = self.db.get_weekly_changes(chamber=chamber, days=fallback_days)
            effective_days = fallback_days

        if bill_ids:
            wanted = set(bill_ids)
            updates = [u for u in updates if u.get("bill_id") in wanted]
        
        if not updates:
            return report + "No major legislative activity detected this week."

        report += f"_Reporting window: last {effective_days} days._\n\n"
        ref_members = None
        try:
            ref_members = load_or_refresh()
        except Exception:
            ref_members = None

        for item in updates:
            duration_val = item.get("duration_days")
            duration = "Unknown" if duration_val is None else duration_val
            report += f"## {item['title']}\n"
            report += f"**Status:** {item['status']} | **Timeline:** {duration} days in progress\n\n"
            stage = item.get("stage") or "Unknown"
            sponsor = item.get("sponsor") or "Unknown"
            report += f"**Stage:** {stage} | **Sponsor:** {sponsor}\n\n"
            if debug:
                source_uri = item.get("debate_id")
                if source_uri:
                    report += f"**Source transcript (QC):** [{source_uri}]({source_uri})\n\n"
            
            # The Narrative Summary from Module 3
            report += "### Summary of Debates\n"
            sanity = run_summary_reference_sanity(
                item.get("narrative_summary") or "",
                ref_members,
                expected_chamber=chamber,
                debate_date=item.get("debate_date"),
            )
            # Keep reports usable: hard-block only role mislabelling.
            # Chamber/member mismatches are shown as QC warnings with the summary.
            role_failed = sanity.get("role_check") == "fail"
            narrative = item.get("narrative_summary") or ""
            flags = item.get("qc_flags") or {}
            identity_problem = self._identity_problem(flags)
            if not narrative.strip() or looks_conversational(narrative):
                report += "> Summary withheld pending QC review: no valid summary was produced.\n\n"
            elif identity_problem:
                report += f"> Summary withheld pending QC review: {identity_problem}\n\n"
            elif role_failed:
                report += "> Summary withheld pending QC review due to role/member reference mismatch.\n\n"
                warnings = []
                rw = sanity.get("role_check_warnings") or []
                if rw:
                    warnings.append(f"role_warnings={len(rw)}")
                ncm = sanity.get("non_current_member_mentions") or []
                if ncm:
                    warnings.append(f"non_current_members={', '.join(ncm[:3])}")
                cw = sanity.get("chamber_warning")
                if cw:
                    warnings.append(f"chamber_mismatch={cw[0]}!= {cw[1]}")
                if warnings:
                    report += f"_QC note: {'; '.join(warnings)}_\n\n"
            else:
                report += f"> {item['narrative_summary']}\n\n"
                warnings = []
                ncm = sanity.get("non_current_member_mentions") or []
                if ncm:
                    warnings.append(f"non_current_members={', '.join(ncm[:3])}")
                cw = sanity.get("chamber_warning")
                if cw:
                    warnings.append(f"chamber_mismatch={cw[0]}!= {cw[1]}")
                amb = flags.get("ambiguous_surnames") or []
                if amb:
                    warnings.append(f"ambiguous_surnames={', '.join(amb[:3])}")
                if flags.get("no_roster_recorded") or not item.get("speaker_roster"):
                    warnings.append("no_roster_recorded")
                unverified = [
                    w[0] for w in (flags.get("role_check_warnings") or [])
                    if len(w) > 2 and w[2] == "unverifiable"
                ]
                if flags.get("role_check") == "soft_fail" and unverified:
                    warnings.append(f"unverified_role_labels={', '.join(unverified[:3])}")
                if warnings:
                    report += f"_QC note: {'; '.join(warnings)}_\n\n"
            # Full raw transcript (model input) for QC only in debug mode
            if debug:
                full_text = item.get("raw_transcript") or ""
                if full_text:
                    report += "### Full Transcript (QC)\n"
                    # Use a fenced block so it's visually separated; this may be large.
                    report += "```text\n"
                    report += full_text
                    report += "\n```\n\n"

            report += "---\n"
            
        return report

    @staticmethod
    def _identity_problem(flags):
        """Why stored identity checks block this summary, or None when they do not."""
        if flags.get("roster_name_check") == "fail":
            names = ", ".join(flags.get("names_not_in_roster") or [])
            return f"it names people who did not speak in this debate ({names})."
        if flags.get("office_claim_check") == "fail":
            claims = ", ".join(flags.get("office_claims_unmatched") or [])
            return f"it credits an argument to an office no speaker in this debate held ({claims})."
        if flags.get("role_check") == "fail":
            bad = [w[0] for w in (flags.get("role_check_warnings") or []) if len(w) > 2 and w[2] != "unverifiable"]
            return f"a Government/Opposition label contradicts the record ({', '.join(bad)})."
        return None

    def _compute_duration(self, start_date, end_date):
        try:
            start = datetime.strptime(start_date, '%Y-%m-%d')
        except Exception:
            return "Unknown"
        if end_date:
            try:
                end = datetime.strptime(end_date, '%Y-%m-%d')
            except Exception:
                end = datetime.now()
        else:
            end = datetime.now()
        return (end - start).days

    def save_report(self, content, chamber=None):
        suffix = chamber.lower() if chamber else "all"
        filename = f"report_{suffix}_{datetime.now().strftime('%Y_%W')}.md"
        with open(filename, "w") as f:
            f.write(content)
        print(f"✅ Weekly report generated: {filename}")
