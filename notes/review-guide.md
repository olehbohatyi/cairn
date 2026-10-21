# Review guide

For a first read of the whole project. Each entry: what the file claims, and which spec checks the claim.
A claim with no spec named is checked by nothing, and is marked so.

## How to read the evidence

- `CLAUDE.md` is the record of every decision and every open limit. Where it says "verified", the sentence names
  the spec and often the mutations that were tried against it.
- A spec that is not a mutation-tested spec says less than it seems to. The mutation lists in `CLAUDE.md`
  ("broken N ways, each caught") are the evidence that a test can fail; read them with the specs.
- Timing results (stall, noise, saturation) are single-machine, small samples, and are labelled as such in
  `CLAUDE.md` and under `measurements/`.

- The claim-to-spec mapping below is a judgement from the spec names and `CLAUDE.md`. Three entries were spot-checked
  by breaking the claimed behaviour and running the mapped spec: the lease (release never called: `LeaseRunSpec`
  fails 6 tests), the fingerprint (output schema left out of the text: `FingerprintSpec` fails 5), the budget
  (post-commit check removed: `BudgetSpec` fails 6) and `Verify` failing closed (verdict ignored: `VerifySpec` fails
  1, "an explicit false fails with VerificationFailed, not a silent pass"). All four specs caught their mutation.
  The other claims, in the long `Interpreter` entry especially, are unchecked in that way.

## Reading order

0. **The README's "What exists today" snippet** (about 30 lines). The one piece of prose tied to a test
   (`ReadmeApiSpec`), and the API in use before any detail: `runOrSuspend`, `GateDecisions.pending`, `resume`.
1. **`CLAUDE.md`**, from the top to "Open decisions". Claims: the design (the graph is a value), the invariants, the
   checkpoint contract, the budget and lease mechanisms. Checked by: the specs named in each paragraph. The
   "Open decisions" section is long on purpose; read the bullets headed FIXED, BUILT or COVERED for what each
   claims, and the ones headed OPEN or unresolved for what is not done.
2. **`core/src/main/scala/cairn/Interpreter.scala`.** Claims: checkpoints at `Effect` boundaries only; a committed
   node replays and is not billed again; `Loop` advances the attempt only on a rejection, never on a crash (`LoopSpec` covers the attempts, `ReplaySpec`
   the loop replayed after a crash); `Verify` fails closed; a `Gate`
   holds without a fiber; a budget is enforced at the commit sites; a gate-bearing run takes a lease; `resume`
   reports every failure after a recorded decision as a value. Checked by: `InterpreterSpec`, `ReplaySpec`,
   `LoopSpec`, `VerifySpec`, `VerifyTimeoutSpec`, `GateSpec`, `HeldPropagationSpec`, `BudgetSpec`, `CostSpec`,
   `Week4Spec`, `ResumeSpec`, `OverlapSpec`, `LeaseRunSpec`.
3. **`Path.scala`** (with `Fingerprint.scala`). Claims: a store key is an injective encoding of a position, so no two
   nodes and no node and verdict share a key; the interpreter and `Path.walk` agree; the fingerprint text pins a
   graph's structure. Checked by: `PathEncodingSpec` (every segment list of length 1 to 3 over twelve atoms, pairwise
   distinct), `PositionDriftSpec`, `SeqPathSpec`, `NestedPathSpec`, `KeyCollisionSpec`, `FingerprintSpec`,
   `FingerprintSchemaSpec`, `SchemaStrictnessSpec`, `GraphBindingSpec`, `GraphVersionSpec`.
4. **The `CheckpointStore` trait (`Checkpoint.scala`) and `InMemoryStore`.** Claims: write-once commits, the gate and
   lease operations, run binding, and atomicity of each. Checked by: the contract specs, which run the same
   tests against both stores (`InMemoryContractSpec` here, `PostgresContractSpec` against real Postgres, needs Docker), plus
   `InMemoryLeaseSpec`, `LeaseLostSpec`, `NoneStoreGateSpec`, `NoneStoreBindingSpec`.
5. **`store-postgres/.../PostgresStore.scala`.** Claims: the schema stamp rejects a database from another build; the
   per-run advisory locks make bind, rebind, adopt, delete, evaluate and decide atomic; two pools with a socket
   timeout on the lease pool; `renewRun` in autocommit. Checked by: `PostgresContractSpec`,
   `PostgresSchemaStampSpec`, `PostgresRunBindingSpec`, `PostgresCrashRecoverySpec`, `PostgresLeasePoolSpec` (all
   of these need Docker), `PostgresUnreachableSpec`, `MigrationDecisionSpec` (offline). The race rates are in `CLAUDE.md` and `measurements/`;
   the in-suite race tests are tripwires, not proofs.
6. **`RunLeasing.scala` and `RunLease.scala`.** Claims: claim, heartbeat and release in one uninterruptible acquire;
   a monotonic fence; the claim is bounded; the heartbeat runs on its own threads; a lease under 3 s is refused.
   Checked by: `LeaseRunSpec` (TestClock), `RunLeaseSpec`, `SaturationSpec` (real clock; its timing limits are
   described under "The heartbeat executor" in `CLAUDE.md`), `PostgresLeasePoolSpec`.
7. **`llm` and `testkit`.** Claims: structured output parses or fails; the transport maps provider statuses; a replayed
   call reports spend from tokens. Checked by: `StructuredNodeSpec`, `JsonSchemaSpec`, `HeadroomSpec`,
   `AnthropicTransportSpec` (against a fake client only; fixtures are hand-written, never captured from the
   provider), `RecordingLlmClientSpec`.
8. **The claims example and its predictions.** `examples/src/main/scala/cairn/examples/ClaimsExample.scala`,
   `measurements/claims-predictions.md`. Claims: the mechanisms work together on Postgres with a replayed model.
   Checked by: `ClaimsAcceptanceSpec` (needs Docker), `ClaimsExampleSpec`. Read "What could have been wrong" in the
   predictions file for what it does not show: no provider fidelity, no tiering, no model-judged `Verify`. Rounds 2 to 6
   added a failing `Verify`, a `Loop`, an interrupted run, a failing fan-out branch, a `Deny`, `GraphVersion`, `rebind`,
   `adoptOrphan`, a SIGKILLed second JVM whose lease expires and whose run another process finishes, a SIGKILL while a gate is pending (nothing held, the next process resumes at once) and a denial recovered by `delete`. The spec runs
   on the live clock; until round 5 it ran on `TestClock`, so earlier rounds' leases were claimed and released but never
   renewed.

## Not tied to any test

- **README "Known limits"** and the rest of the README prose. Only the "What exists today" snippet is tied
  (`ReadmeApiSpec`). Everything else can drift from the code unnoticed.
- **`CLAUDE.md`'s numbers.** Test counts, race rates and timings are quoted from runs; nothing re-checks them.
- **Heartbeat renewal in `GateSpec`, `HeldPropagationSpec` and `ResumeSpec`.** Those specs run gate-bearing graphs on
  zio-test's `TestClock`, so the lease heartbeat in them is frozen and never renews. Their assertions do not depend on
  renewal (they finish at once), so they are not wrong, but a reviewer should not read them as exercising it. Renewal is
  exercised by `LeaseRunSpec` (driving `TestClock` deliberately), `SaturationSpec`, `PostgresLeasePoolSpec`,
  `ClaimsAcceptanceSpec` (live clock since round 5) and the stall measurement.
- **`.github/workflows/ci.yml`.** Ran green on its first three pushes (the job logs are the evidence, nothing in the
  repository re-checks it). Its manual `all` (Docker) job ran three times and passed (`38916599171`, `39017577964`,
  `39076499920`), the last with the three child-JVM kill tests on a hosted runner; Docker on any other runner is unverified. The first run on a clean cache is the
  authoritative one: later runs reuse sbt 2's disk cache and print partial totals, so they say less. The `all` job's log
  proves the suites ran and passed, not their totals: under `;test` sbt prints only the last suite's summary per module.
- **The `notes/` files** (`currency-field.md`, `release-checklist.md`, `release-workflow.md`, this guide). Their
  facts (the count of `Effect` construction sites, what Central's pages say, what the build sets) were true when
  written and nothing re-checks them.
- **`measurements/`.** The harnesses are not on an sbt source path and do not run in any suite; the results files are
  raw output from single runs, and the mutation scripts mostly no longer match the source text.
- **The mutation lists in `CLAUDE.md`** ("broken N ways, each caught"). They record runs that were made; no spec
  re-runs them, and most of the scripts that made them were not kept.

## Open items

- **The `Node.Effect` currency field.** `notes/currency-field.md`: recommends refusing in the pre-call bound now and
  leaving the field. Needs your decision.
- **`cairn-store-dbos`.** No implementation (one scaffold spec). Marked "planned, not built" in the README and not
  published (`publish / skip`). Decide whether to keep the module.
- **The release path.** Parked. `notes/release-checklist.md` and `notes/release-workflow.md` list what a first
  publish needs; no release workflow, secrets, GPG key or Central token exist, and nothing is on Maven Central.
- **CI.** `ci.yml` ran green on JDK 17 and 21 on its first three pushes (see `CLAUDE.md`). The manual `all` (Docker)
  job ran three times and passed (see above).
- **`SaturationSpec` is in `testFast`.** It is a real-clock test sized from the core count; on a hosted runner with
  fewer cores a red result may be the test and not a defect.
  Three hosted failures, three shapes, kept apart (run ids and the distribution are in `CLAUDE.md`): the non-yielding
  test on JDK 17 (run 39135840787: no interrupt seen, the next node ran), which was loosened, so it no longer asserts that
  the stop lands, only the overlap and that the outcome is stopped-or-ran-on; the yielding test on JDK 21 with the stop
  never taking effect before the next node (run 39144368230, `afterRan = 1`); and the yielding test on JDK 21 with the
  stop taking effect only after the node ended (run 39174303938, `afterRan = 0`, `interrupted = None`). The last two are
  traced (CLAUDE.md, CI paragraph: the fence and signal are prompt, the fiber that acts on the signal is woken late by the
  scheduler) and the test is unchanged. Two placement variants (race side, direct interrupt on the heartbeat executor) were
  tried in 30 hosted runs: neither fixes the stop (A removes the late race-side wake and the node is still stopped late) (`measurements/race-placement-predictions.md`). The stronger finding is the distribution: on hosted runners a node that yields
  was interrupted only when its work ended in 7 of 10 runs on each JDK, so "yielding" there behaves almost like
  "non-yielding". Not reproduced in a Linux container with a CPU quota or pinned cores (120 of 120 passed) or on the laptop at
  2 processors, loaded or not (140 of 140): see `CLAUDE.md` for the configurations and the image digest. The fence itself is held by the yielding test and `LeaseRunSpec`; the non-yielding test would not notice
  the fence removed.
- **Unexplained or unresolved, from `CLAUDE.md`:** the SSL-probe flake seen in early Postgres runs; the 9 to 14 ms
  gap between two stall-measurement runs; the idle cost of the heartbeat executor (not resolved at the sample
  size); a lease at the 30 s default was never run; `core` only was tested on Scala 3.3.8.
- **Anything you find that `CLAUDE.md` says is closed and is not** is the most valuable thing a review can produce.
