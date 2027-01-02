# Decision: Local, browsable view of the Dáil legislative summaries

- **Slug**: i-want-to-work
- **Decided**: 2027-01-02
- **Verdict**: needs-clarification
- **Artifacts reviewed**: intake.md, research.md, problem.md, concept.md

## Scorecard

| Criterion | Rating | Justification |
|-----------|--------|---------------|
| Problem validity | adequate | The output exists only as Markdown files and a developer API, so it cannot be shown to non-developers (problem.md). That the named audiences need it is stated, not observed. |
| Evidence strength | weak | Internal data is measured and solid, but demand rests on the maintainer's request alone, the audiences are an assumption, and external findings are search excerpts (research.md, overall confidence medium; demand confidence low). |
| Value vs. inaction | adequate | Inaction costs little: the pipeline keeps working and KildareStreet and oireachtas.ie serve the general need (problem.md). The gain is being able to show the work and test demand. |
| Feasibility / appetite | adequate | Option A is small and stays on the current stack; appetites are guesses from the small data volume (concept.md). The requested ministers and cabinet view is not feasible with the current data. |
| Strategic fit | adequate | The constitution favours official data, a modular pipeline and reproducible outputs; a generated view fits if it is a separate module and keeps quality status visible. Publishing unreviewed summaries publicly would sit badly with the constitution's verified-summaries principle. |
| Risk posture | adequate | The main risks are named (thin data from Feb, Mar and Dec 2026 only, unreviewed summaries, licence terms unread, duplication of existing services), and Option A bounds them by keeping the view local. The licence risk is not mitigated yet. |

No rating is `unknown`; the `weak` evidence rating is the deciding one.

## Verdict & Rationale

Needs-clarification. The decision rule forbids `go` when evidence strength is `weak`, and here the weakness is in the part that matters most: nobody beyond the maintainer is shown to want this, and the audience, purpose and data questions that would shape the first version are open. The problem is real enough and a concept (Option A) is recommended, so this is not a kill. The cost of answering the questions is low, and Option A is itself a cheap way to collect demand evidence, so the idea should return quickly with a clearer case or a clear stop.

## If needs-clarification

- **Blocking questions**:
  - [NEEDS CLARIFICATION: Is the aim to show the LLM-written per-bill summaries specifically, or to offer a general tracker? This decides whether KildareStreet is competition or context.]
  - [NEEDS CLARIFICATION: Which named audience, and which specific person or people, will try a local demonstration, and what would they need to see to say it helps?]
  - [NEEDS CLARIFICATION: What does "activities of government ministers / cabinet" mean (ministers' debate contributions, written answers, or cabinet decisions)? The current data does not support any of them as a separate view. Is leaving it out of the first version acceptable?]
  - [NEEDS CLARIFICATION: What quality level must a summary reach before it is shown to anyone, given all 106 stored summaries are unreviewed?]
  - [NEEDS CLARIFICATION: Do the Oireachtas (Open Data) PSI Licence terms permit showing summaries derived from its debates, and what attribution is required?]
  - [NEEDS CLARIFICATION: How much history does the first version need, given data exists only for Feb, Mar and Dec 2026?]
- **Revisit stage**: research (demand, licence terms and the ministers question), then define (refresh goals and metrics with the answers). Shape does not need to be redone unless the answers change the recommended option.

## If go — Handoff to `/speckit.specify`

Not applicable: the verdict is not `go`.
