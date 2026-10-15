# Claims example: predictions, written before the example or its test exist

Committed before any code for the example, so the verdicts below are against what was written.

## Setup (decided, not measured)

- Graph: `Seq(s2, Seq(s1, extract, Gate(approve, Verify(audit, FanOut(assess: fraud, estimate; join = decide), code judge), _.amount > 5000)), settle)`
  Concretely: extract (LLM, `Llm.haiku`, `maxTokens = 512`) -> approve (Gate) around audit (Verify, a deterministic
  judge) around assess (FanOut of `fraud` and `estimate`, joined into a `ClaimDecision`) -> settle.
- Two claims in the fixture: BIG (amount 8400, the gate holds) and SMALL (amount 1200, the gate does not).
  Each extract response is recorded as 4000 input and 130 output tokens: `4000*1 + 130*5 = 4650` micro-USD.
- Store: real Postgres (testcontainers). "Restart" means closing the store's `Scope` (both pools) and
  opening a new store over the same database.
- Counts are taken from counters in the nodes and a counting `LlmClient` wrapper over the replay client, and
  from the store (`list`, `costs`, `pendingGates`, `gateDecisions`).
- No network: the replay fixture is committed; an unrecorded request is a typed `Rejected`.

## Predictions

P1. BIG, first run (`runOrSuspend`): `Left(Suspended)` naming exactly one gate, `approve`. LLM calls 1; fraud 1;
    estimate 1; judge 1. Checkpoints 4 (extract, fraud, estimate, the judge verdict). `costs` = 4650 USD micros.
    One pending gate row. The lease is free afterwards (a probe claim is `Acquired`).
P2. After the restart: `GateDecisions.pending` is `Listed(live = 1, stale = 0)` and no `GraphMismatch`.
P3. `resume` Grant by "alice": `Ran(Right(decision))` with `approved = true`. Totals after: LLM calls 1, fraud 1,
    estimate 1, judge 1, settle 1. Checkpoints 5. `costs` still 4650. One gate-decision audit row. Lease free.
P4. SMALL run: `Right(decision)`, never suspended. Checkpoints 5 (extract, fraud, estimate, judge verdict,
    settle). The gate's stored state is `NotRequired`. LLM calls 1 for SMALL. `costs` 4650.
P5. Contention, two concurrent `resume`s of the same Grant, settle held on a latch until the second returns:
    exactly one `Ran` and one `DecidedButBusy(holder = the RunLease holder, mayHavePartlyRun = false)`.
    Settle ran once. One audit row. LLM calls for the run: 1. After the latch: the first is `Ran(Right(_))` and
    checkpoints are 5.
P6. The opposite decision after a grant, `Deny`: `Resumed.NotApplied(AlreadyDecided(Granted ...))`; nothing runs.
P7. Budget ceiling 0.003 USD (3000 micros; headroom 3000 >= worst case 2560): the run fails
    `BudgetExceeded(4650, 3000)` after extract commits. Checkpoints 1; fraud, estimate, judge 0 calls; LLM calls 1.
    Rerun of the same `RunId` under a ceiling of 0.01 USD: `Left(Suspended)`, LLM calls still 1 (extract
    replays), checkpoints 4.
P8. Budget ceiling 0.002 USD (2000 micros < worst case 2560): `NodeFailed(extract, WouldExceedBudget(2560, 2000))`.
    LLM calls 0, checkpoints 0.
P9. A request not in the fixture: `LlmError.Rejected`; no call leaves the process.
P10. `sbt publishLocal`, then `scala-cli run examples/.../ClaimsExample.scala` exits 0 and prints a suspension
    line and then an approved-decision line, using the in-memory store and the same fixture.

## Verdicts

(filled in after the runs, each as met or missed, as for the stall measurement)
