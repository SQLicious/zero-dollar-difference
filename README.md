# The $0 Difference

**Two systems. Same six purchase orders. Same $100,000. A $0 difference, and $50,000 sitting with the wrong approver.**

Row counts match. Totals match, even per approver. A migration can pass both checks and still be wrong. This project tests whether an AI agent can find the problem before release, and what has to surround the agent when it can't.

> **Status:** working experiment on Databricks Free Edition. All data is fictional.

## What happened when I ran it

30 live investigations on Databricks: 5 scenarios, 3 runs each, two versions of the agent, model `databricks-gpt-oss-120b`.

| | Agent v1 | Agent v2 | SQL checks + signed rules, no AI |
|---|---:|---:|---:|
| Correct decisions | 9 / 15 | 11 / 15 | **5 / 5 scenarios** |
| Recommended releasing a broken migration | 3 / 6 | 1 / 6 | 0 |
| Passed without running a test | 9 | 0 | n/a |
| Asked the buyer when the ticket was vague | 0 / 3 | 0 / 3 | Always, if no rule is signed |
| Replies in an invalid format | 0 | 5 | n/a |
| Broken migrations that got past the checks | 0 | 0 | 0 |

**The run worth reading:** in one of three tries on the hidden handover bug, v2 ran 12 tests, saw 5 failures, cited four passing rows as evidence and recommended approval. The SQL checks blocked it.

This is a small sample. The gap between v1 and v2 comes from two runs of one scenario, so it doesn't show that v2 is better.

## The five scenarios

| # | What changed | Right answer |
|---|---|---|
| 1 | Two $25,000 orders swapped approvers. Totals still match | Hold |
| 2 | All six orders match, but the handover date is off by one | Hold |
| 3 | Same swap as 1, but the buyer asked for it | Pass |
| 4 | Same swap again, and the ticket doesn't say which rule applies | Ask |
| 5 | Correct migration | Pass |

Scenarios 1, 3 and 4 have identical data and identical SQL. Only the ticket differs.

## How it works

```mermaid
flowchart LR
  T[Buyer's ticket] --> A[AI investigator]
  B[Order batch] --> A
  A -->|asks for a test order| S[Old and new SQL side by side]
  S -->|both approvers| A
  A --> R[Recommendation]
  R --> G{Independent SQL checks}
  O[Signed business rule] --> G
  G --> H[Hold]
  G --> Q[Ask the buyer]
  G --> P[Ready for human review]
```

The model never writes SQL, never sees the answer key and never releases anything.

## Run it

**On Databricks:** import `notebooks/01_investigation_lab.py`. Leave `mode = baseline` to run the checks with no model calls. Then try `mode = agent` with scenario 2.

**On your laptop**, no account or keys needed:

```bash
python tests/check_controller.py
python tests/case_06_approved_mid_review.py
```

| Path | What's there |
|---|---|
| `notebooks/01_investigation_lab.py` | Agent v1, the SQL checks and all five scenarios |
| `notebooks/02_v1_vs_v2_live.py` | The paired experiment behind the table above |
| `results/` | Every model reply, test row and verdict from the 30 runs |
| `docs/index.html` | A clickable walkthrough with precomputed results |
| `tests/` | Local checks, plus an order approved while the migration is under review |

## What's next

- [ ] Let SQL decide Hold or Pass. Give the model the job SQL can't do: turning a vague ticket into possible rules and one clear question
- [ ] 20 to 30 varied tickets, labelled by someone else
- [ ] Overlapping rules: approval limits and temporary delegation
- [ ] Lakebase for reviewer decisions and orders that change mid-review
- [ ] Genie for questions about past decisions

Built by [Ruby Gunna](https://github.com/SQLicious) with Codex and Claude.
