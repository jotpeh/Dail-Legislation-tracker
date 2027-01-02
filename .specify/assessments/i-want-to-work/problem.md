# Problem Definition: Making the Dáil legislative summaries usable by people who are not developers

- **Slug**: i-want-to-work
- **Created**: 2027-01-02
- **Inputs used**: intake.md, research.md

## Problem Statement

The tracker's per-bill summaries of Dáil, Seanad and committee debates exist only as Markdown report files and a developer-oriented API, so the maintainer cannot show the work to the people it is meant for, and those people cannot narrow it to the legislation, chamber, period or kind of government activity they care about. The idea arrived as a solution (a local website); the underlying problem is access and exploration of the summaries by non-technical readers, starting with showing them to people locally.

## Affected Users & Stakeholders

- **Users**:
  - Political journalists: want the recent state of named bills and who argued what, quickly. [source: idea file] [NEEDS CLARIFICATION: whether they need this or already rely on KildareStreet and oireachtas.ie]
  - Interested citizens: want to follow specific legislation without reading official debate records. [source: idea file]
  - Members of parliament and their staff: want to follow legislation and other members' positions. [source: idea file]
  - None of these groups has been consulted or observed; their needs are stated, not evidenced. [source: research.md, Users & Demand]
- **Stakeholders**:
  - Project maintainer: owns the project and wants to start showing it to people; decides scope. [source: idea file]
  - Readers named in summaries (members of parliament, ministers, officials): their names and offices appear in machine-written text, so accuracy matters to them. [source: research.md, Data & Constraints] [NEEDS CLARIFICATION: whether any have a say in publication]

## Goals

- A non-technical reader can see the current state of a piece of legislation and the summary of its debates without running code or reading Markdown files.
- A reader can narrow what they see to the legislation, the chamber (Dáil, Seanad, committees) and, where the data allows, government ministers' activity that they care about.
- A reader can follow activity over time (by week, month, year and legislative term) as new reports arrive.
- The maintainer can demonstrate the tracker to others locally before any public release.
- What readers see is honest about quality: withheld, flagged or unreviewed summaries are not presented as reliable. [source: research.md, Evidence Against]

## Non-Goals

- Public hosting or a public launch (the idea says local and standalone first).
- Replacing or matching KildareStreet or oireachtas.ie as a full record of debates, votes or parliamentary questions. [source: research.md, Prior Art]
- Changing how summaries are produced or checked (that is the pipeline's job and is covered by specs 001 and 002).
- Backfilling historical data beyond what is needed for the local version. [NEEDS CLARIFICATION: how much history is needed]
- Accounts, comments, or any user-generated content.

## Success Metrics

- The maintainer can show the current reports to a person who is not a developer, start to finish, on one machine. (qualitative; baseline: not possible today, the output is files and an API)
- Given a named bill, a reader reaches its latest debate summary and stage in a small number of steps. (qualitative until a target is set; baseline: unknown) [NEEDS CLARIFICATION: target number of steps or seconds]
- Every summary shown states its quality status (reviewed, unreviewed, flagged or withheld). (baseline: 0 of 106 stored summaries are reviewed) [source: research.md, Data & Constraints]
- At least one person from the named audiences uses it and says whether it helps. (qualitative; baseline: no user evidence) [NEEDS CLARIFICATION: who, and what counts as "helps"]
- Periods with no stored data are shown as gaps, not as empty success. (qualitative; baseline: data exists only for Feb, Mar and Dec 2026) [source: research.md, Data & Constraints]

## Cost of Inaction

The summaries stay as committed Markdown files (9 of them) and an API that needs a developer to use, so the work cannot be shown or tested with its intended readers, and the real demand question stays unanswered. Nothing else breaks: the pipeline keeps producing reports, and existing alternatives (KildareStreet, oireachtas.ie) keep serving the general need for searchable debates and alerts. [source: research.md]

## Open Questions

- [NEEDS CLARIFICATION: Is the aim to show the LLM summaries specifically, or to offer a general tracker? This decides whether KildareStreet is competition or context.]
- [NEEDS CLARIFICATION: What does "activities of government ministers / cabinet" mean: ministers' debate activity (partly derivable from stored rosters, 6 of 106 debates), written answers (a new source), or cabinet decisions (a different source)?]
- [NEEDS CLARIFICATION: How much history should the local version show, given only Feb, Mar and Dec 2026 are stored?]
- [NEEDS CLARIFICATION: Which named audience, and which specific people, will try it?]
- [NEEDS CLARIFICATION: What quality level must a summary reach before it is shown, given all 106 are unreviewed?]
- [NEEDS CLARIFICATION: Which further features from the research (search, alerts, member and party views, votes, parliamentary questions, export) are wanted for the first local version?]
- [NEEDS CLARIFICATION: Exact reuse and attribution terms of the Oireachtas (Open Data) PSI Licence.]
