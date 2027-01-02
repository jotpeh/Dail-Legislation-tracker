# Concept: Local, browsable view of the Dáil legislative summaries

- **Slug**: i-want-to-work
- **Created**: 2027-01-02
- **Recommended option**: A (generated local pages, filter by link)

## Options

### Option A — Generated local pages (smallest thing that could work)
- **Sketch**: A run of the existing Python tooling turns the stored summaries into a set of linked pages that open from a folder on the maintainer's machine, with no server to run. There is a front page with the latest week, a page per bill (stage, sponsor, timeline, debate summaries), and index pages that list bills by chamber (Dáil, Seanad, committees) and by week, month, year and Dáil term. "Filtering" is navigation between these pages, not a live query box. Each summary shows its quality status (reviewed, unreviewed, flagged, withheld) and a link to the official record. Periods without data are shown as gaps.
- **Appetite**: small (days). [ASSUMPTION: based on the small data volume of 106 debates and 103 bills, not on an estimate of the work]
- **Trade-offs**:
  - Wins: cheapest way to put the summaries in front of real people; no new service to host; works offline; stays inside the existing Python stack; tests the demand question first.
  - Sacrifices: no free-text search or combined filters (for example chamber and bill together); pages go stale until regenerated after each pipeline run; fewer interactions to impress viewers.
  - Risks: journalists may judge it by search and alerts, which this option does not offer.
- **Rabbit holes**: deciding what "legislative period" means for bills that span terms; presenting QC flags so they are clear and not alarming; generating an index for every combination of filters, which multiplies pages.

### Option B — Interactive site served by the existing app
- **Sketch**: The existing FastAPI application also serves pages in the browser, with live filters for legislation, chamber and time grouping, a keyword search across summaries, and per-bill pages. Readers change filters and see results immediately. It runs locally first and could later be hosted.
- **Appetite**: medium (weeks). [ASSUMPTION]
- **Trade-offs**:
  - Wins: matches the request most directly (live filtering, grouping, search); reuses the current endpoints for reports, bill timelines, sponsors and policies; the natural path to a later public version.
  - Sacrifices: a server has to run for every viewing; more surface to test and keep correct; reaching a public audience brings hosting, performance and accuracy obligations.
  - Risks: spends weeks before learning whether anyone wants it; the thin data (Feb, Mar and Dec 2026 only) makes time grouping look sparse.
- **Rabbit holes**: the ministers and cabinet view, because the data has no such category and rosters exist for only 6 of 106 debates; search quality; adding alerts, accounts or votes and parliamentary questions because similar services have them.

### Option C — Share the existing reports as readable documents (reuse instead of build)
- **Sketch**: Do not build a site. Present the committed Markdown reports in a readable form (for example rendered from the repository) and point interested people to KildareStreet and oireachtas.ie for search, browse and alerts.
- **Appetite**: small (hours to days). [ASSUMPTION]
- **Trade-offs**:
  - Wins: almost no work; avoids competing with established services; gets early reactions to the summaries' content.
  - Sacrifices: no filtering or grouping, so it meets none of the stated goals about narrowing by legislation or chamber or browsing over time; the reports are long and carry QC notes that are hard to read.
  - Risks: may answer "is the content useful" but not "is a site useful".
- **Rabbit holes**: none significant; the risk is that it becomes the permanent answer by default.

## Recommendation

Option A. The problem is that the work cannot be shown to real readers, and nobody outside the maintainer has been shown to want it (research: demand unevidenced). Option A meets the core goals (see a bill and its summary without code, narrow by chamber and legislation by navigating, follow time periods, show quality honestly) at the smallest size, stays on the current stack, and produces something a journalist or citizen can react to. If that feedback asks for live filters and search, Option B is the growth path and would reuse Option A's content and page layout.

Option C alone does not meet the goals; it is a cheap preview to run alongside.

## Out of Scope (for the recommended option)

- Public hosting or launch.
- Free-text search, alerts, accounts and comments.
- A ministers and cabinet view. The data has no ministerial category and stored rosters cover 6 of 106 debates. This narrows part of the original request and needs the maintainer's confirmation (see Assumptions).
- Votes, parliamentary questions and written answers.
- Changing how summaries are produced or checked.
- Backfilling debates before February 2026 or filling the April to November 2026 gap.

## Assumptions to Validate

- A navigate-by-link experience (no live query box) is enough to get useful reactions from the named audiences.
- Leaving out the ministers and cabinet view in the first version is acceptable, or "government ministers' activity" can be read as debate contributions by ministers that later stages can derive.
- "Legislative period" means the Dáil term (for example the 34th Dáil), which the reports already label on each bill's stage.
- Showing unreviewed summaries with a visible status is acceptable for a local, shown-by-hand demonstration; it would not be for a public release.
- The three months of stored data are enough for a first demonstration, or more can be summarised first.
- The reuse and attribution terms of the Oireachtas (Open Data) PSI Licence permit showing summaries derived from its debates; the terms have not been read in full.
- The stack stays Python with FastAPI and SQLite, so any front-end technology choice is a later, explicit decision.
