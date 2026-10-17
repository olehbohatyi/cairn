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

Run against Postgres 16 (testcontainers), 2026-10-15, `ClaimsAcceptanceSpec` (6 tests) and `ClaimsExampleSpec` (2).
Every prediction was met on the first run, except that P4's first spec under-checked it (see P4); no defect was found. What each verdict rests on, and what changed
from the plan while building:

- P1 met: `Left(Suspended)` at the gate `claim#0/review#1/approve`; counts (llm, fraud, estimate, judge, settle) =
  (1, 1, 1, 1, 0); 4 checkpoints; `costs` sum 4650; one pending gate; lease free.
- P2 met: `Listed(live = 1, stale = 0)` from a store opened over new pools.
- P3 met: `Ran(Right(ClaimDecision(true, 7560, ...)))`; counts (1, 1, 1, 1, 1); 5 checkpoints; 4650; one audit row; lease free.
- P4 met: `Right`, 5 checkpoints, 4650, no pending gate, and the gate's stored state is `NotRequired`. The
  prediction already said `NotRequired`; the first version of the spec checked only "no pending gate", which was
  weaker than the prediction, and the assertion was added after that first green run. The first green run
  therefore did not verify P4 in full.
- P5 met: one `Ran(Right(_))`, one `DecidedButBusy("pod-1", _, false)`; settle ran once; counts (1, 1, 1, 1, 1); 5 checkpoints; one audit row.
- P6 met: `NotApplied(AlreadyDecided(state with status Granted))`.
- P7 met: `BudgetExceeded(4650, 3000)`; 1 checkpoint; counts (1, 0, 0, 0, 0); the rerun under 0.01 USD is `Left`
  (suspended) with 4 checkpoints and the model called once in total.
- P8 met: `NodeFailed(extract, WouldExceedBudget(2560, 2000))`; 0 checkpoints; 0 model calls.
- P9 met: `LlmError.Rejected`; the counting wrapper saw the one attempt, nothing left the process.
- P10 met: `sbt publishLocal` (at 0.1.0-SNAPSHOT, see below) then `scala-cli run ...ClaimsExample.scala` exited 0 and
  printed `suspended at claim#0/review#1/approve` and `resumed: Ran(Right(ClaimDecision(true,7560,fraud score 0, payout 7560)))`.

Mutations (each caught): the gate threshold raised past the amount (3 of 6 fail), no lease taken for gate-bearing
graphs (P5 fails alone), the judge hook never counted (3 of 6 fail), and for the offline spec: a header dependency
at another version, a header Scala at another version, the threshold raised.

Found while building, none a library defect:
- On a case-insensitive file system (macOS) an `@main def claimsExample` in `ClaimsExample.scala` compiles to
  `claimsExample.class`, which overwrites the object's `ClaimsExample.class`; the symptom was "value big is not a
  member of object ClaimsExample" from a test. The example's main is `claims`.
- The build's version is dynver (`0.0.0+106-916f7fdf+...-SNAPSHOT`), so `publishLocal` does not produce the version the
  file's `//> using dep` lines name. Procedure: a temporary `ThisBuild / version := "0.1.0-SNAPSHOT"` sbt file,
  `publishLocal` of core, llm, storeMemory and testkit, then `scala-cli run`. scala-cli probes Maven Central for
  snapshot metadata first (the "Failed to download" lines) and then resolves from `~/.ivy2/local`.
- `testFast` runs `examples/testOnly` on the two offline specs only, because the acceptance spec needs Docker.
- Docker Desktop was not running; it was started to run the spec.

## Mutations (each caught by the spec written for it)

| Mutation | Spec | Failing tests |
|---|---|---|
| gate threshold raised to 50000 | acceptance | P1-P3, P5-P6, P7 |
| no lease taken for gate-bearing graphs | acceptance | P5-P6 only |
| judge hook never counted | acceptance | P1-P3, P4, P5-P6 |
| no budget ceiling check at all | acceptance | P7 only |
| `WouldExceedBudget` guard removed | acceptance | P8 only |
| a fixture miss falls through to a default response | acceptance | P9 only |
| committed nodes re-executed (replay ignored) | acceptance | P1-P3, P5-P6, P7 |
| a header dependency at another version | example | the header test |
| header Scala set to 3.3.8 | example | the header test |
| gate threshold raised (offline run) | example | "holds at the gate" |

"Extract is not re-billed" is covered by the re-execution mutation: with replay ignored the second model call is
`Rejected` (the fixture holds one response) and the resumes fail.

"All ten met" means six predictions with exact numbers or shapes (P1, P3, P4, P5, P7, P8) and four that prove less
(P2, P6, P9, P10); it should not be read as ten equally strong results.

## What could have been wrong

Specific enough to fail on a wrong number or shape (exact values or counts): P1 (counts 1,1,1,1,0, 4 checkpoints,
4650), P3 (counts 1,1,1,1,1, 5 checkpoints, 4650, one audit row, `approved` and payout), P4 (5 checkpoints, 4650,
`NotRequired`), P5 (one `Ran`, one `DecidedButBusy` with holder and `mayHavePartlyRun = false`, settle once,
5 checkpoints, one audit row), P7 (`BudgetExceeded(4650, 3000)`, 1 checkpoint, counts, 4 after the rerun), P8
(`WouldExceedBudget(2560, 2000)`, 0 checkpoints, 0 calls). Less specific, "it works" with a shape: P2 (live 1,
stale 0), P6 (a constructor and a status), P9 (an error type) and P10 ("prints a suspension line and an
approved-decision line").

What the example does and does not show. The spend figures follow from token counts the fixture's author chose
(4000 in, 130 out), so P1, P3, P7 and P8 check the integration of `Model.cost`, the commit of spend, the
summation in `costs` and the budget comparison, each of which has its own tests; they say nothing about a
provider's responses. The example shows that the mechanisms work together, not provider fidelity.

Exercised: extract on replay, fan-out, a code `Verify`, a gate (held and not required), a budget (refusal before
the call and a crossing after the commit), the run lease (claimed, contended and released against Postgres; its renewal was NOT exercised in rounds 1 to 4, which ran on a frozen `TestClock`, see round 5), `runOrSuspend` and
`resume`, a pool restart, write-once replay of committed nodes. Not exercised: `Loop`; a failing `Verify`
(the judge always passes here); a `Deny` that stops the run (P6 sends the opposite decision after a grant, not a
denial first); a crash in the middle of a graph (the restart is at the gate, between two runs, not a kill during
one); `GraphVersion`, `rebind` and `adoptOrphan`; a failing fan-out branch; tiering; a model-judged `Verify`.
The pool restart is in `ClaimsAcceptanceSpec`, not in the example file, which uses the in-memory store.

---

# Round 2: a failing Verify, a Loop, an interrupted run (predictions written before the code)

Committed before the example gains `zero`, `hopeless` and `repair`, or the acceptance spec gains these tests.
Same setup as above: Postgres, replay fixture, counts in the order (llm, fraud, estimate, judge, settle).
The fixture gains new responses; its existing entries do not change.

P11. ZERO claim (the model extracts amount 0, so the decision is approved with payout 0, which the code judge
     rejects): `runOrSuspend` fails `VerificationFailed(audit, "judge rejected the output")`. Counts (1, 1, 1, 1, 0).
     Checkpoints 4 (extract, fraud, estimate, the judge's verdict). No gate row at all (`pendingGates` empty, the
     gate's `gateState` is `None`): the gate never evaluated. `costs` 4650. Lease free.
P12. The same `RunId` run again: it fails the same way, and the judge is not called again: counts stay (1, 1, 1, 1, 0),
     checkpoints stay 4. A failed verdict replays as a failure.
P13. REPAIR claim: a `Loop` (max 3) over a model node whose first reply is invalid (amount -5) and whose second is
     valid (amount 700), with a code `accept` (amount > 0): the result is the valid `ClaimData(.., 700, ..)`.
     Llm calls 2. Checkpoints 4 (body attempt 0, accept verdict attempt 0, body attempt 1, accept verdict attempt 1).
     `costs` sum 9300 (two calls of 4650).
P14. HOPELESS claim (every reply invalid): `Exhausted(repair, 3)`. Llm calls 3. Checkpoints 6 (three bodies, three
     verdicts). `costs` 13950. A rerun of the same `RunId` is `Exhausted(repair, 3)` again with no new model call.
P15. An interrupted run: BIG claim, the `estimate` branch hangs on a latch after `fraud` has committed; the run fiber is
     interrupted and the store's scope (both pools) is closed. Checkpoints 2 (extract, fraud). Counts (1, 1, 1, 0, 0).
     A new store over the same database, same `RunId`, plain hooks: `Left(Suspended)` at the gate. Counts (1, 1, 2, 1, 0):
     `estimate` ran twice and committed once (the known window, shown), extract and fraud not again. Checkpoints 4.
     `costs` 4650. Lease free afterwards.
     This is an interrupt plus a pool close, not a process kill; a killed JVM would leave the lease to expire, which is
     not exercised.

## Round 2 verdicts

Run 2026-10-17 against Postgres 16, `ClaimsAcceptanceSpec` (now 10 tests). All of P11 to P15 were met on the first run.
They are exact counts and shapes, so each could have failed on a wrong number.

- P11 met: `VerificationFailed(audit, ...)`; counts (1, 1, 1, 1, 0); 4 checkpoints; no pending gate and no gate row
  (`gateState` is `None`); `costs` 4650; lease free.
- P12 met: the rerun fails the same way, counts and checkpoints unchanged (the failed verdict replays).
- P13 met: amount 700; 2 model calls; 4 checkpoints; `costs` 9300.
- P14 met: `Exhausted(repair, 3)`; 3 calls; 6 checkpoints; `costs` 13950; the rerun made no new call.
- P15 met: 2 checkpoints and counts (1, 1, 1, 0, 0) after the interrupt; after the restart `Left(Suspended)`, counts
  (1, 1, 2, 1, 0), 4 checkpoints, 4650, lease free. `estimate` ran twice and committed once.

Mutations (each caught): `Verify` ignores the verdict (P11-P12 fail); `Loop` accepts whatever the body returns (P13 and
P14 fail); `Loop` gives up one attempt late (P14 fails); committed nodes re-executed (P15 fails, alone when run alone,
and 6 of 10 overall).

Found while building, none a library defect: a first version of the fixture generator matched prompts by substring and
the `"0 euros"` of the ZERO claim also matched the REPAIR claim's `"700 euros"`; the repair claim then looped three
times. The generator now matches on the policy ids. This is a fixture-authoring slip, caught by the fixture holding
three repair prompts instead of two.

Now exercised that round 1 listed as not: `Loop` (success and exhaustion), a failing `Verify`, and an interrupted run
with a restart. Still not exercised (the process kill listed here was done in round 5): a process kill (a JVM that dies leaves its lease to expire; here the run is
interrupted and the pools are closed, so the lease is released), `GraphVersion`, `rebind`, `adoptOrphan`, a failing
fan-out branch, a `Deny` that stops the run, tiering, a model-judged `Verify`.

---

# Round 3: a failing fan-out branch and a Deny (predictions written before the code)

Committed before the example's `Hooks.onFraud` can fail, and before the acceptance spec gains these tests.
Counts (llm, fraud, estimate, judge, settle). `fraud`'s counter counts executions that started.

P16. BIG claim, `fraud` fails on its first execution with `LlmError.Rejected("fraud service down")`:
     `runOrSuspend` fails `NodeFailed(fraud, Rejected("fraud service down"))`. `extract` committed (it is in the store),
     `fraud` did not, the judge and `settle` never ran (judge 0, settle 0), no gate row. The failed `fraud` execution is
     recorded as one attempt record (`listAttempts` has one entry for it). `estimate` is a sibling that fail-fast
     `foreachPar` interrupts: it may or may not have committed first, so the checkpoint count is 1 or 2 and is not
     asserted exactly. Lease free.
P17. The same `RunId` run again with `fraud` healthy: `Left(Suspended)` at the gate. `extract` is not called again
     (llm 1); `fraud` ran twice in total (a failed execution and a good one); the judge ran once; `estimate` ran once
     or twice in total (twice only if it was interrupted the first time). Checkpoints 4. `costs` 4650 (a failed
     `fraud` spends nothing).
P18. BIG suspended, then `resume` with `Deny` by "bob" and a reason: `Resumed.DecidedButFailed(ApprovalDenied(gate, "bob",
     reason))`. `settle` never ran (settle 0). One gate-decision audit row, recorded as denied by "bob". The gate's
     stored state is `Denied`.
P19. After that denial: `resume` with `Grant` by "alice" is `Resumed.NotApplied(AlreadyDecided(<state with status Denied>))`,
     nothing runs, settle stays 0, and the audit still has exactly one row. A denial is terminal.

## Round 3 verdicts

Run 2026-10-17 against Postgres 16, `ClaimsAcceptanceSpec` (now 12 tests). P16 to P19 were met on the first run.

- P16 met: `NodeFailed(fraud, Rejected("fraud service down"))`; the checkpoint count was 1 or 2 as predicted (the test
  asserts the range, since the interrupted sibling `estimate` may or may not have committed); counts (1, 1, _, 0, 0);
  exactly one attempt record, for `fraud`; no gate row; lease free.
- P17 met: `Left(Suspended)`; llm 1, fraud 2, judge 1, settle 0, estimate 1 or 2 (asserted as a range); 4 checkpoints;
  `costs` 4650.
- P18 met: `DecidedButFailed(ApprovalDenied(_, "bob", Some("fraud suspected")))`; the gate's stored state is `Denied`; one
  audit row, a denial by "bob"; settle 0.
- P19 met: `NotApplied(AlreadyDecided(state with status Denied))`; the audit still has one row; settle stays 0.

P16 and P17 first asserted ranges (1 or 2 checkpoints; 1 or 2 `estimate` executions). That was too loose, so the test now
asserts the exact relation behind them: after the failure there are 2 checkpoints if `estimate` committed first and 1 if it
was interrupted first, and `estimate`'s total executions equal the ones in the first run plus 1 only if it had not
committed. A defect would show as 0 checkpoints (`extract` missing), 3 or more (`fraud` or the judge committed), or an
`estimate` total that breaks the relation (a committed node re-run, or a missing one not run). Measured over 15 runs:
all 15 had 2 checkpoints, `estimate` started once and the total stayed 1, i.e. `estimate` committed before the failure
reached it every time. The interrupted-first end was never seen, which says nothing about its probability.

Mutations (each caught, alone): a failed effect's attempt record not written (P16-P17 fails); a `Denied` gate passing the
output on (P18-P19 fails).

Now exercised in addition to rounds 1 and 2: a failing fan-out branch with a rerun, and a `Deny` that stops the run and
is terminal. Still not exercised: a process kill, `GraphVersion`, `rebind`, `adoptOrphan`, tiering, a model-judged
`Verify`, and recovery from a denial by `delete` (the fixture holds one response per request, so a deleted run cannot
extract again).

---

# Round 4: `GraphVersion`, `rebind` and `adoptOrphan` (predictions written before the code)

Committed before the example's `build` takes a settle node id, and before the acceptance spec gains these tests.
Same setup; counts (llm, fraud, estimate, judge, settle), where `settle` counts executions of the node after the gate
under whichever id it has. Positions: the node after the gate is `claim#1/settle` (renamed: `claim#1/payout`), and
`extract` is `claim#0/review#0/extract`.

P20. BIG run under `GraphVersion` claims@1: `Left(Suspended)`, counts (1, 1, 1, 1, 0). The run's binding carries
     `Some(claims@1)`.
P21. `resume` with a Grant under claims@2 (same structure): the run is refused with
     `DecidedButFailed(StoreFailed(_, VersionMismatch(runId, Some(claims@1), Some(claims@2), structure = Same)))`. The
     decision IS recorded (one audit row) though the run refused. Nothing ran: settle 0.
     `resume` with the same Grant under no version at all: refused the same way, with `supplied = None`, still one
     audit row. `resume` with the same Grant under claims@1: `Ran(Right(decision))` (the retried decision proceeds),
     settle 1, counts (1, 1, 1, 1, 1), 5 checkpoints.
P22. Same version, changed structure: a run under claims@1 resumed with the node after the gate renamed to `payout`,
     under claims@1: refused as `DecidedButFailed(StoreFailed(_, GraphMismatch(runId, c)))` and not as a version
     mismatch; `c` has a `Missing` at `claim#1/settle` and an `Extra` at `claim#1/payout`.
P23. Rebind. BIG suspended, unversioned. `resume` with a Grant on a graph whose node after the gate is renamed to
     `payout`: `DecidedButFailed(StoreFailed(_, GraphMismatch(...)))` with `Missing claim#1/settle` and
     `Extra claim#1/payout`; one audit row; nothing ran (settle 0). `GraphBinding.rebind(runId, renamedGraph,
     currentBound, Some(reason))` is `Rebound(overridden, written)` with `overridden` not `Same` and containing that
     Missing/Extra, and `written.version` empty. `resume` again with the same Grant: `Ran(Right(_))`. Counts
     (1, 1, 1, 1, 1): extract, fraud, estimate and the judge are not run again; the renamed node ran once.
     5 checkpoints, `costs` 4650. `rebindHistory` has exactly one record: kind `Rebind`, the given reason, old and new
     fingerprints different. A second `rebind` with the old `expected` is `Stale(Some(<the new bound>))` and the history
     stays at one.
P24. Adopt. A checkpoint for `extract` is written into the store by hand (the right key, a `ClaimData` for the BIG
     claim, no cost) and no binding exists. `runOrSuspend`: `StoreFailed(_, BindingMissing(runId))`, nothing ran, counts
     (0, 0, 0, 0, 0). `GraphBinding.adoptOrphan(runId, graph, "restored from a backup")` is `Adopted`. The run then
     gives `Left(Suspended)` with llm 0 (extract replayed from the hand-written checkpoint, which this graph never
     wrote: the caller vouches), fraud 1, estimate 1, judge 1; 4 checkpoints; `costs` 0 (the hand-written row has no
     cost). A second `adoptOrphan` is `NotOrphaned(Some(bound))`. `rebindHistory` has one record, kind `Adopt`, with the
     reason.

## Round 4 verdicts

Run 2026-10-17 against Postgres 16, `ClaimsAcceptanceSpec` (now 15 tests). P20 to P24 were met on the first run.

- P20 met: `Left(Suspended)` under claims@1; counts (1, 1, 1, 1, 0); the stored binding carries `Some(claims@1)`.
- P21 met: under claims@2 the resume is `DecidedButFailed(StoreFailed(_, VersionMismatch(_, Some(claims@1), Some(claims@2),
  Same)))`; the Grant IS recorded (one audit row) though the run refused; settle 0. With no version: the same with
  `supplied = None`, still one audit row. Under claims@1 the retried Grant proceeds: `Ran(Right(_))`, counts (1, 1, 1, 1, 1),
  5 checkpoints.
- P22 met: the same version with the node after the gate renamed is a `GraphMismatch`, not a version mismatch. The
  comparison, as the library writes it: `Different(Chunk(Missing(["claim#1","settle"]), Extra(["claim#1","payout"])), 0)`.
  (The prediction wrote the positions as `claim#1/settle`; the stored form is the JSON array of segments. Same position.)
- P23 met: the renamed graph is refused after the Grant is recorded (one audit row, nothing ran); `rebind` is `Rebound` with
  the Missing/Extra above and no version; the retried Grant then gives `Ran(Right(_))` with counts (1, 1, 1, 1, 1),
  5 checkpoints and `costs` 4650, so extract was not re-billed; `rebindHistory` has one `Rebind` record with the given reason
  and different old and new fingerprints; a second `rebind` with the old `expected` is `Stale(Some(_))` and the history stays at one.
- P24 met: `BindingMissing`, counts all 0; `adoptOrphan` is `Adopted`; the run then suspends at the gate with llm 0
  (extract replayed from the hand-written checkpoint), fraud, estimate and judge 1 each; 4 checkpoints; `costs` 0; a second
  `adoptOrphan` is `NotOrphaned(Some(_))`; one `Adopt` record with the reason.

Worth stating plainly: P21 shows that `resume` records the decision first and the run is refused afterwards, so a version
or graph mismatch leaves a recorded decision with no run behind it. The decision stands and the retry under the right
version, or after a rebind, proceeds; but a caller that reads `DecidedButFailed` as "nothing happened" is wrong.

Mutations (each caught): the version comparison skipped (P20-P22 fail); a structure mismatch ignored (P22 and P23 fail);
an orphan treated as fresh (P24 fails); `rebind` writing the old binding back (P23 fails).

Now exercised in addition: `GraphVersion`, `rebind` (including a stale one) and `adoptOrphan`. Still not exercised: a process
kill, tiering, a model-judged `Verify`, and recovery from a denial by `delete`.

---

# Round 5: a killed process (predictions written before the code)

Committed before `KillableRun` (a main class in the examples tests) or the test that launches it exist.
This is the first scenario in which the holder dies for real: a second JVM runs the SMALL claim against Postgres and is
killed with SIGKILL (`Process.destroyForcibly`) while `settle` is blocked, so its lease is never released.

Setup. Lease 3000 ms, renewal every 1000 ms (`allowShortLease`), holder name "child". The child prints `READY` from inside
`settle`, then blocks. The parent kills it on `READY`, and then retries `runOrSuspend` on the same `RunId` every 100 ms
until it succeeds, timing from the kill. Counts are the parent's (llm, fraud, estimate, judge, settle).

P25. At the kill: 4 checkpoints (extract, fraud, estimate, the judge verdict), `costs` 4650, no pending gate (SMALL is
     not held), and the lease row still held by "child" with an expiry in the future.
P26. The first `runOrSuspend` after the kill: `Left(RunBusy(runId, "child", expiresAt, mayHavePartlyRun = false))`.
     Nothing ran: counts (0, 0, 0, 0, 0).
P27. The retries keep failing with `RunBusy` until the lease expires, then succeed. The gap from the kill to the first
     success, g, is at least 1800 ms and at most 3600 ms: the expiry is the child's last renewal plus 3000 ms, the last
     renewal was within 1000 ms before the kill, and the poll adds up to 100 ms plus scheduling. The measured g is
     reported.
P28. The run that takes over gives `Right(decision)` and re-executes only the unfinished node: counts (0, 0, 0, 0, 1), i.e.
     no model call (extract replays), no `fraud`, `estimate` or judge; 5 checkpoints; `costs` 4650.
P29. Afterwards the lease is free (a probe claim is `Acquired`): the dead holder never released it, so the takeover
     was by expiry only.

Not covered: a killed pool-owning process leaves server-side connections that Postgres closes on its own timing;
the test does not examine them.

## Round 5 verdicts

Run 2026-10-17 against Postgres 16 (testcontainers), the child JVM launched with the test's own class path, killed with
`Process.destroyForcibly` (SIGKILL) on its `READY` line. P25 to P29 were met on the first run that reached them.

- P25 met: 4 checkpoints, `costs` 4650, no pending gate at the kill (observed just before it, with the child blocked
  in `settle`).
- P26 met: the first attempt after the kill is `Left(RunBusy(_, "child", _, false))`, counts (0, 0, 0, 0, 0).
- P27 met on 10 of 10 runs: the gap from the kill to the first successful takeover was 2381, 2648, 2704, 2795, 2808,
  2874, 2924, 2988, 3037 and 3071 ms for a 3000 ms lease renewed every 1000 ms. The predicted window was 1800 to 3600.
  Fifteen later runs gave 2538 to 3071 ms in total (2381 to 3071 over all). The 3071 is 71 ms over the 3000 ms lease, which
  the prediction's own window allows but a plain "expiry is the last renewal plus 3000" would not; the measure includes up
  to 100 ms of polling and the survivor's own attempt (a bind and a claim round trip) and starts before the kill signal,
  so the overshoot is plausibly that, but it was not isolated. The window 1800 to 3600 ms was a prediction, not a bound.
  The spread (about 700 ms) is the phase of the child's last renewal; the lower end observed, 2381, is above the
  theoretical 2000. The child's exit took 18 to 49 ms.
- P28 met: `Right(decision)`, counts (0, 0, 0, 0, 1), 5 checkpoints, `costs` 4650: no model call, only the unfinished node.
- P29 met: the lease is free afterwards, though the dead holder never released it.

Mutations (each caught): committed nodes re-executed (replay ignored), and an expired lease never taken over (the claim's
`expires_at <= clock_timestamp()` made impossible).

Found while building, not a library defect but a harness one, and it affects earlier rounds: the acceptance spec ran on
zio-test's default `TestClock`, which never advances by itself. The kill test hung for ten minutes on its first run
because the retry's sleeps never elapsed. That also means that in P1 to P24 every lease's heartbeat and fence fiber
was frozen: leases were claimed and released through Postgres (whose clock is real), but never renewed, and the 3 s
floor and the fence were never exercised there. The spec now runs under `TestAspect.withLiveClock`; all 19 `examples`
tests pass on it, so no earlier verdict changed, but P5's contention, the Deny and the others now also run with a live
heartbeat. Earlier rounds' statements that the lease was "taken, contended, released" were true of the claim and release,
not of renewal.

Still not exercised: tiering, a model-judged `Verify`, recovery from a denial by `delete`, and a kill while the child
holds a gate-pending run (here the child is killed inside `settle`).

---

# Round 6: a kill with a gate pending, and recovery from a denial by delete (predictions written before the code)

Committed before `KillableRun` gains a second mode, before the fixture holds a second answer for the BIG claim, and before
the acceptance spec gains these tests. Counts (llm, fraud, estimate, judge, settle).

The kill with a gate pending is the Friday-to-Monday case: a run is held for a human, and the process that held it dies.

P30. A child JVM runs the BIG claim to the gate (`Left(Suspended)`), prints `SUSPENDED`, and idles. Killed with SIGKILL:
     4 checkpoints, one pending gate, `costs` 4650, and the lease is FREE at once (a probe claim right after the kill is
     `Acquired`), because a suspended run holds nothing: no fiber, no thread, no lease.
P31. A new process: `GateDecisions.pending` is `Listed(live = 1, stale = 0)`; `resume` with a Grant by "alice" gives
     `Ran(Right(decision))` on the FIRST attempt (no `RunBusy`, no wait for any expiry); counts (0, 0, 0, 0, 1): no model
     call, only `settle` ran; 5 checkpoints; `costs` 4650. The time from the kill to the finished resume is reported and is
     well under the 3000 ms lease of round 5.
P32. Recovery from a denial: BIG suspended in the parent's process, `resume` with a Deny by "bob" gives
     `DecidedButFailed(ApprovalDenied(_, "bob", _))`. `delete(runId)` then leaves 0 checkpoints, no binding, no pending
     gate and no lease, while the decision audit still has its one row (it outlives `delete`).
P33. The same `RunId` run again after the delete: `Left(Suspended)` at the gate (the denial is not inherited), with the model
     called a second time (the fixture then holds two answers for this request): counts over both runs (2, 2, 2, 2, 0),
     4 checkpoints, `costs` 4650 (only the new run's).
P34. A Grant by "alice" on that new run gives `Ran(Right(_))`, settle 1, and the audit now has two rows in order: the
     denial by "bob", then the grant by "alice".

## Round 6 verdicts

Run 2026-10-17 against Postgres 16. P30 to P34 were met on the first run.

- P30 met: the SIGKILLed child had left 4 checkpoints, one pending gate and `costs` 4650, and the lease was free at once
  (a probe claim right after the kill was `Acquired`): a suspended run holds nothing.
- P31 met: `GateDecisions.pending` listed one live gate and no stale; `resume` with a Grant gave `Ran(Right(_))` on the
  first attempt, counts (0, 0, 0, 0, 1), 5 checkpoints, `costs` 4650. Kill to finished resume took 96 ms (one run of the
  spec on this machine; the test asserts under 3000 ms, the lease of round 5, not the 96).
- P32 met: after the Deny (`DecidedButFailed(ApprovalDenied(_, "bob", _))`) and `delete`: 0 checkpoints, no binding, no pending
  gate, the lease claimable, and the audit still has its one row.
- P33 met: the rerun gave `Left(Suspended)`, the model was called a second time, counts (2, 2, 2, 2, 0), 4 checkpoints,
  `costs` 4650.
- P34 met: the Grant by "alice" gave `Ran(Right(_))`, settle 1, and the audit has two rows ordered by time: the denial by
  "bob", then the grant by "alice".

The two kills hit different points, and the results do not contradict each other. In round 5 (P25 to P29) the child was killed
INSIDE `settle`, still running with the lease held, so the lease stayed held until it expired (a takeover after about 2.5
to 3 s). In round 6 (P30 and P31) the child was killed AFTER its run had ended in `Left(Suspended)` at a pending gate: the
run had already released the lease on the way out and holds no fiber, so the lease was free at once and the resume took
about 100 ms.

Mutations (each caught): a held run not releasing its lease (P30-P31 fails, and the other tests that suspend); `delete` keeping
the gate rows (P32-P34 fails alone); committed nodes re-executed (P31 fails).

To record the cost of this recovery path honestly: a denial is recovered only by `delete`, which discards the run's
committed work, so the re-run asks the model again and spends again (P33). That is the documented design, not a defect.

Now exercised in addition: a kill while a gate is pending, and recovery from a denial by `delete`. Still not exercised: tiering
and a model-judged `Verify`.
