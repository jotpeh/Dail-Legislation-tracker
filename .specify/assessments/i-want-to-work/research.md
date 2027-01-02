# Idea Research: Local website frontend for the Dáil reports

- **Slug**: i-want-to-work
- **Created**: 2027-01-02
- **Evidence confidence (overall)**: medium (internal data measured directly; external findings come from search excerpts, not full page fetches; demand is unevidenced)

## Users & Demand

- The only demand signal is the maintainer's own request in the idea file. No tickets, interviews, usage data or named users exist in the repo. — [source: `.speckit-companion/process-create/idea-i-want-to-work.md`] (confidence: high that it is the only signal)
- The named audiences (political journalists, citizens, members of parliament and their staff) are stated wants, not observed behaviour. Whether any of them wants a summary site is not evidenced. — [ASSUMPTION] (confidence: low)
- The same audiences already use alert and search services on the Oireachtas record (see Prior Art), which shows demand for searchable, alert-driven access to debates in general, not for this product. — [source: kildarestreet.com, theyworkforyou.com, mysociety.org] (confidence: medium)

## Prior Art

- **KildareStreet.com** describes itself as a searchable archive of everything said in the Dáil and all written parliamentary questions since January 2004, the Seanad since September 2002 and committees since September 2012. It offers search, advanced search, email alerts, and reading and commenting on debates. It was current as of the week of 2026-12-10. It already covers Dáil, Seanad and committee views and a calendar-by-day browse. — [source: kildarestreet.com home, Seanad and committees pages] (confidence: high)
- **oireachtas.ie** publishes the Official Report from 1919 to the present, with a "Find a Debate" search, topic filters, and XML in Akoma Ntoso format. — [source: oireachtas.ie debates pages] (confidence: high)
- **Oireachtas open data APIs** (`api.oireachtas.ie/v1`) expose debates, divisions (votes), parliamentary questions, members and legislation under the Oireachtas (Open Data) PSI Licence. The Oireachtas also runs a PQ Explorer built on them. — [source: api.oireachtas.ie, oireachtas.ie/en/open-data, data.gov.ie dataset] (confidence: high)
- **TheyWorkForYou** (UK, mySociety) is the closest model for the features requested: keyword and phrase search, per-member pages, alerts when a keyword is mentioned or a member speaks or votes, and (added 2025) committees and vote data beyond the chamber record. Its 2025 alert redesign notes that very few people created alerts when it required search operators, and that an interface with suggested phrases and a view of recent hits makes alerts far easier to use. — [source: theyworkforyou.com, mysociety.org 2025-10-23 and 2026-09-09] (confidence: medium)
- **Internal**: this repo already exposes a FastAPI app with `/reports/weekly`, `/metrics/legislation/status`, `/metrics/sponsors`, `/metrics/legislation/timeline`, `/bills/{bill_id}/timeline`, `/bills/{bill_id}/policies`, `/policies/{party}` and QC endpoints (`/qc/summaries`). A frontend would consume these or the database. — [source: `api.py`] (confidence: high)
- No earlier spec or decision in `.specify/` covers a frontend. `specs/001-backfill-junk-summaries` and `specs/002-accurate-speaker-identity` are both pipeline work. — [source: `specs/`] (confidence: high)

## Market & Context

- Alternatives users cope with today: KildareStreet search and alerts, oireachtas.ie search, and the raw APIs. None of them offers an LLM-written per-bill weekly summary grouped by legislation; that is this project's distinguishing content. — [source: kildarestreet.com, oireachtas.ie; the "none offers" part is an inference from the pages read] (confidence: medium, partly ASSUMPTION)
- Cost of doing nothing: the reports remain committed Markdown files (9 files) and an API that a reader needs a developer to use. — [source: repo listing] (confidence: high)

## Data & Constraints

Measured on the local database (`oireachtas_tracker.db`) on 2027-01-02:

- **Volume**: 106 debates (Dáil 65, Seanad 34, Committee 7), 103 bills (all `Active`), 32 bills with at least one debate. — [source: database query] (confidence: high)
- **Time coverage is thin and gapped**: debates fall only in 2026-02 (50), 2026-03 (38) and 2026-12 (18). There is nothing for April to November 2026 and nothing before February 2026. Week, month and year grouping would show mostly empty periods. — [source: database query] (confidence: high)
- **Ministers and cabinet**: there is no ministerial or cabinet category in the data. `chamber` holds only Dáil, Seanad and Committee. The speaker roster (with the offices each speaker held on the debate date) is stored for only 6 of 106 debates, and none of those 6 shows a minister office. A ministerial view would need either re-summarising old debates with rosters or a new data source. — [source: database query; `speakers.py` design in `specs/002-accurate-speaker-identity`] (confidence: high)
- **Legislative period**: the reports already label a stage with the Dáil term, for example "Second Stage (34th Dáil)", and the members API takes `house_no`, so term is a usable grouping key for bills. The database has no column for it. — [source: `report_dáil_2027_00.md`, verification of members API use in `reference_members.py`] (confidence: medium)
- **Summary quality**: every stored summary is `unreviewed` (106 of 106). Before the guards were added, about 23% of 105 stored summaries were conversational or preamble-prefixed (measured 2026-12-31). The pipeline now withholds summaries that fail identity checks, and reports carry QC notes such as `chamber_mismatch=Committee!= Dáil` that a public site would have to show or resolve. — [source: database query; benchmark measurement earlier in this project] (confidence: medium)
- **Licence**: Oireachtas data is published under the Oireachtas (Open Data) PSI Licence; reuse terms and attribution requirements were not read in full. — [source: oireachtas.ie open data page, search excerpt] (confidence: low on the exact terms)
- **Platform**: the current stack is Python with FastAPI and SQLite; local summarisation is slow (a full run took about 63 minutes on a laptop), so updates are batch, not live. — [source: constitution, pipeline runs] (confidence: high)

## Evidence Against the Idea

- KildareStreet and oireachtas.ie already provide search, browse-by-date, Dáil, Seanad and committee views, and alerts, and have archives going back years. A generic "filter and group" site would duplicate them; only the per-bill LLM summaries are new.
- The data cannot yet support the requested views: one year of sparse coverage, no ministerial category, and rosters for under 6% of debates.
- Showing machine-written summaries to journalists and members of parliament carries accuracy risk. All 106 summaries are unreviewed, a measured share of earlier summaries was junk, and flagged or withheld items would appear in public.
- No evidence of demand beyond the maintainer exists, and the comparable services show that alerts, not browse views, are the feature people actually adopt once they are easy to use.

## Additional Options to Consider

These come from the comparable services and the available data, and are inputs for the later stages, not recommendations:

- Keyword or phrase search across summaries, with an "also searches related terms" helper (TheyWorkForYou pattern).
- Alerts by bill, keyword or member (email or feed), after a local version works (KildareStreet and TheyWorkForYou both offer them).
- Bill page combining status, timeline, sponsor and stage, using the existing `/bills/{bill_id}/timeline` and `/metrics` endpoints.
- Member and party views, using the member reference already held for identity checks.
- Votes (divisions) and parliamentary questions as extra activity types, since the Oireachtas APIs publish them.
- A visible quality badge, with a link back to the official record, for each summary.
- Export of filtered results as CSV or JSON for journalists.

## Gaps & Open Questions

- [NEEDS CLARIFICATION: Is the aim to show the LLM summaries specifically, or to offer a general tracker? This decides whether KildareStreet is competition or context.]
- [NEEDS CLARIFICATION: Are any of the named audiences willing to be consulted, so demand can be observed instead of assumed?]
- [NEEDS CLARIFICATION: Is ministerial and cabinet activity meant as debate activity by ministers (derivable from rosters), written answers (a new source), or cabinet decisions (a different source)?]
- [NEEDS CLARIFICATION: How much history should the local version show, given that only three months of 2026 are stored?]
- [NEEDS CLARIFICATION: The exact reuse and attribution terms of the PSI Licence were not read in full.]

## Sources

- https://api.oireachtas.ie/ (host: api.oireachtas.ie, policy: search excerpt only, not fetched)
- https://api.oireachtas.ie/v1/swagger.json (host: api.oireachtas.ie, policy: search excerpt only, not fetched)
- https://www.oireachtas.ie/en/debates (host: www.oireachtas.ie, policy: search excerpt only, not fetched)
- https://www.oireachtas.ie/en/debates/find (host: www.oireachtas.ie, policy: search excerpt only, not fetched)
- https://www.oireachtas.ie/en/open-data (host: www.oireachtas.ie, policy: search excerpt only, not fetched)
- https://data.gov.ie/dataset/houses-of-the-oireachtas-open-data-apis (host: data.gov.ie, policy: search excerpt only, not fetched)
- http://www.kildarestreet.com/ (host: www.kildarestreet.com, policy: search excerpt only, not fetched)
- https://www.kildarestreet.com/committees and https://www.kildarestreet.com/sendebates (host: www.kildarestreet.com, policy: search excerpt only, not fetched)
- https://www.theyworkforyou.com/alert (host: www.theyworkforyou.com, policy: search excerpt only, not fetched)
- https://www.mysociety.org/2025/10/23/improving-theyworkforyou-email-alerts (host: www.mysociety.org, policy: search excerpt only, not fetched)
- https://www.mysociety.org/2025/10/23/theyworkforyou-update-a-richer-view-of-parliament (host: www.mysociety.org, policy: search excerpt only, not fetched)
- Local: `oireachtas_tracker.db`, `api.py`, `report_d*il_2027_00.md`, `specs/`
