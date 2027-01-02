# Idea Intake: Local website frontend for the Dáil reports

- **Slug**: i-want-to-work
- **Created**: 2027-01-02
- **Source**: repo path `.speckit-companion/process-create/idea-i-want-to-work.md`
- **Type**: new-capability

## Idea (as captured)

> I want to work on a website frontend for the dail reports, so i can start showing this to people. the idea is to build a local standalone site first.
>
> The site itself should have a functionality to filter for different pieces of legislation, it should also allow users to select activities in the Dail, the Seanad or activities of the government ministers / cabinet.
>
> Since the intention is to have regular updates about government business it should be able to group by week, month, year, legislative period.
>
> Rsearch additional options to be included here.
>
> ## Who it is for
>
> Political journalists, interested Citizens, Members of Parliament and their staff.

## Restated

A website frontend for the weekly Dáil reports, built first as a local standalone site so it can be shown to people. It would let users filter by piece of legislation, choose activity in the Dáil, the Seanad or by government ministers and the cabinet, and group the results by week, month, year and legislative period. Further feature options are to be researched. The intended users are political journalists, interested citizens, members of parliament and their staff.

## Origin & Context

- **Raised by**: the project maintainer, through the SpecKit Companion "create process" form (name not recorded in the source file) [NEEDS CLARIFICATION: who owns the idea]
- **Trigger**: the wish to start showing the report output to people; the pipeline already produces `report_<chamber>_YYYY_WW.md` files and a FastAPI `api.py` [NEEDS CLARIFICATION: any specific audience, event or deadline]

## First-Glance Unknowns

- [NEEDS CLARIFICATION: What does "local standalone" mean in practice: a static site generated from the existing reports and database, a site served by the existing FastAPI app, or something separate?]
- [NEEDS CLARIFICATION: What is the source of the displayed data: the committed `report_*.md` files, the SQLite database, or the API?]
- [NEEDS CLARIFICATION: "Activities of government ministers / cabinet": the pipeline reports Dáil, Seanad and committee debates. Is ministerial and cabinet activity already captured, or is it a new data source?]
- [NEEDS CLARIFICATION: What is a "legislative period" here (Dáil term such as the 34th Dáil, a session, or a Bill's stage range)?]
- [NEEDS CLARIFICATION: How far back does the stored data go, given weekly reports exist only for recent weeks?]
- [NEEDS CLARIFICATION: Which additional options should the research cover (for example search, member or party views, bill tracking, alerts, exports)?]
- [NEEDS CLARIFICATION: Is publishing to a public audience planned after the local version, and what would that require for summaries that are withheld or flagged by the quality checks?]
- [NEEDS CLARIFICATION: Any constraints on the technology choice for the frontend, given the current project stack is Python with FastAPI?]
