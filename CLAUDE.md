# CLAUDE.md

Standing instructions for this repository. Read fully before the first edit of a session.

## What this is

A typed, durable orchestration library for LLM workflows on ZIO 2 / Scala 3.

Describe a multi-step AI process as a graph of typed nodes; get crash recovery,
cost ceilings, fail-closed verification, human approval gates and an audit trail
without writing any of that per project.

Not a general durable-execution engine. `dbos4s` already binds the Java DBOS
transact library and we do not compete with it — durability is a pluggable
backend and DBOS is one of the implementations. Our layer is the agent graph:
typed orchestration, budget, tiering, verification.

Use it when more than two LLM calls must happen in a defined order and a crash
halfway through causes a real problem. Below that threshold plain ZIO is correct
and we say so in the README.

## The one decision everything follows from

**The graph is a value, not a function.** A GADT describing nodes and edges,
interpreted separately.

This buys four things a function-based DSL cannot give: static validation at
startup, a serializable graph for tooling, deterministic replay, and
cross-cutting concerns as interpreters that wrap any graph without node code
knowing about them.

Reject any design that makes the graph opaque — no `I => ZIO[R, E, O]` hiding
structure, no builder that erases node identity.

## Public API shape

Target ergonomics. Written before implementation; treat as the contract.

```scala
val claim =
  AgentGraph[ClaimRequest, Decision]
    .node("extract")(Llm.haiku.structured[ClaimData])
    .fanOut("fraud", "estimate")(FraudCheck.run, Estimator.run)
    .join("decide")(Decision.combine)
    .verify("audit", freshContext = true)(Verdict.defaultFail)
    .approvalGate(when = _.amount > Money.eur(5000))
    .withBudget(Budget.eur(0.40))
    .withCheckpoints(Dbos.backend)      // or InMemory.backend in tests

claim.run(request): ZIO[R, GraphError[E], Either[Suspended, Decision]]
Graph.resume(runId, Approval.Granted)   // same path as crash recovery
```

## Core ADT

Six cases. Adding a seventh touches every interpreter — resist it. `retry`,
`timeout`, `cache` and similar are interpreters over `Effect`, not constructors.

Invariant in all four parameters. `O` appears in result position (`Effect`)
and argument position (`Loop.accept`, `Gate.when`), so no consistent variance
annotation exists — `[-R, +E, -I, +O]` does not compile.

`Effect` carries its own `Schema[O]`: you cannot checkpoint a value you cannot
encode, and the node producing the value is where that belongs. The
consequence is a rule worth holding onto — **checkpoints are taken at Effect
boundaries only.** `Seq` returns its right child's output and `FanOut` joins
its branches', and both are already covered by their leaves.

```scala
sealed trait Node[R, E, I, O]:
  def id: NodeId

case class Effect [R,E,I,O](id: NodeId, run: I => ZIO[R,E,O], outputSchema: Schema[O])
case class Seq    [R,E,I,M,O](left: Node[R,E,I,M], right: Node[R,E,M,O])
case class FanOut [R,E,I,O](id: NodeId, branches: NonEmptyChunk[Node[R,E,I,?]],
                            join: Chunk[Any] => O)
case class Loop   [R,E,I,O](id: NodeId, body: Node[R,E,(I, Option[Feedback]), O],
                            accept: O => ZIO[R,E,Boolean], max: Int)
case class Verify [R,E,I,O](id: NodeId, inner: Node[R,E,I,O], judge: Judge[R,E,O])
case class Gate   [R,E,I,O](id: NodeId, inner: Node[R,E,I,O], when: O => Boolean)
```

`FanOut`'s existential branch type is the one real fight with the compiler.
`Chunk[Any]` plus a typed join function is the accepted escape hatch and stays
private to the interpreter — it must never appear in a user-facing signature.

## Error model

```scala
enum GraphError[+E]:
  case NodeFailed(nodeId: NodeId, error: E)
  case BudgetExceeded(spent: Money, ceiling: Money)
  case VerificationFailed(nodeId: NodeId, reason: String)
  case Exhausted(nodeId: NodeId, attempts: Int)
  case StoreFailed(nodeId: NodeId, error: StoreError)
  case JudgeTimedOut(nodeId: NodeId, timeout: Duration)
  case BudgetCurrencyMismatch(nodeId: NodeId, mismatch: CurrencyMismatch)
  case AwaitingApproval(suspended: Suspended)
  case ApprovalDenied(nodeId: NodeId, decidedBy: String, reason: Option[String])
  case RunBusy(runId: RunId, holder: String, expiresAt: Instant, mayHavePartlyRun: Boolean)
```

The first seven are the original contract; the last three arrived with gates and leases and are
described under "Gate and suspension" in Open decisions.

`BudgetCurrencyMismatch` was added with the budget check. It
means a ceiling and the run's spend could not be compared because they are in
different currencies (`mismatch.a` is the spend's, `mismatch.b` the ceiling's).
Not folded into `BudgetExceeded`, which would claim a ceiling was crossed when
nothing was compared, and not a `NodeFailed`, since no node's effect failed.

`JudgeTimedOut` was added when `Verify` gained an optional
`timeout`. Distinct from `NodeFailed` because the judge's own effect never
actually failed — it simply didn't finish — so there is no `E` value to carry.

`StoreFailed` was added when checkpointing landed. A backend
failure is genuinely not a node failure — the node may never have run, or may
have run and succeeded but failed to commit. Folding it into `NodeFailed`
would tell the caller something untrue.

`Suspended` is **not** an error. It is a success value carrying the run id and
the pending approval, hence `Either[Suspended, O]` in the success channel.
Getting this wrong forces a painful refactor later.

On `run`, which returns `O` and so has no value to give for a held gate, the same
condition is a typed failure, `GraphError.AwaitingApproval`, added after
`BudgetCurrencyMismatch`, carrying the same data as `Suspended` (see "Gate and
suspension" in Open decisions). `Suspended` remains a success value on
`runOrSuspend`.

## Checkpoint contract

One row per `(runId, nodeId, attempt)`: the node output encoded via its
`Schema`, plus cost, token counts and status.

- **Write-once, never upsert.** A collision means a concurrent worker took the
  same run; the loser abandons.
- **The caller supplies `runId`. cairn never generates one.** It is the
  idempotency key for the whole run: a retried request, a redelivered message
  and a restarted pod must all arrive with the same id or they are, correctly,
  different runs. Derive it from something stable — a claim id, a message key —
  never `UUID.randomUUID()` at the call site.
- **`attempt` counts logical loop iterations, never physical executions.**
  Crash recovery does not increment it: a resumed run recomputes the same
  attempt number, finds the checkpoint and replays. That is what separates the
  two cases — crash-retry of attempt 0 hits the same key and replays, while a
  loop retry moves to attempt 1 and executes. A loop therefore needs no
  checkpointed counter of its own.
- "Replayed" means the committed value is read back. The node body does not run
  again and is not billed again.
- `zio-schema` derivation gives both the checkpoint codec and the JSON Schema
  sent to the model's structured-output API from one `derives Schema`. There is
  no second serialization story — do not introduce one.

## Determinism boundary

Node *bodies* may be non-deterministic and do I/O. That is the point.

The graph *structure* must be a function of checkpointed state only. Branch on a
committed node output, never on the clock, a fresh UUID or ambient config.
Enforce structurally: `Gate`'s predicate takes the previous node's output and
nothing else, so there is no ergonomic way to reach for `Instant.now`.

## Known open window

A node whose side effect landed but whose checkpoint did not. The library cannot
close this — the email provider is not in our transaction. Mitigation, built on 2026-10-24:
`IdempotencyKey.current` hands the running node a key derived from `(runId, store key, attempt)`,
the same on a re-run after a crash, easy to pass to Stripe, SES or an upsert. Until then this
section, the README and later notes said every `Effect` receives such a key, which was untrue; a
review found it on 2026-10-23 and the docs were corrected before the key was built. It is a
mitigation only for callers who pass it through, and for providers that deduplicate on a key;
nothing in cairn forces either. Document this prominently: the honest treatment is a
credibility signal. Design record: `notes/idempotency-key-design.md`; what was built and measured is under
"The idempotency key" in Open decisions.

## What wraps the graph at run time

`Interpreter` is the only interpreter. A **budget** is enforced inside it, at
the commit sites, from ambient configuration; tiering and tracing, when they
arrive, wrap it from outside.

```scala
Budget.within(Budget.usd(0.40))(Interpreter.run(graph, input, runId))
```

**Why ambient configuration, not a service in `R` or a second entry point.**
`Interpreter.run` had 47 call sites. A `BudgetGuard` in `R` breaks every one,
because ZIO has no optional service; `CheckpointStore` earned its place in `R`
by being required from the start, which a later optional concern cannot claim.
A second, bounded entry point duplicates the mechanism. `Budget.ref` is a
`FiberRef` set only through `Budget.within` (which restores it), the same
precedent as `Cost.ref`. It is read-only configuration, not aggregation, so
invariant #8 holds: the total is re-summed from the store every time. Forked
`FanOut` branches inherit the value at fork time (tested). Default `FiberRef`
semantics also copy a child's own `set` back to its parent on `join` (checked,
not assumed); nothing here sets it that way, and it must stay that way.

**Where it is enforced.** One helper, `Budget.spending`, wraps only the
cache-miss branch of every path that commits new spend: an `Effect`, and the
shared verdict path used by a `Loop`'s `accept` and a `Verify`'s `judge`. The
replay branch is never gated: it costs nothing new, and gating it would strand
a resumed run that had already reached its ceiling. Two checks, with a published
value after them:

- *Before* the node runs: refuse if spend has already reached the ceiling
  (`>=`). Exact, from committed history, no estimate.
- *After* it commits: fail if spend now exceeds the ceiling (`>`). The node's
  checkpoint is already committed, so its spend is never lost and a resume with
  a higher ceiling replays it.

The published value rides on the same helper. The pre-check has already
summed the run's spend, so `Budget.spending` publishes `ceiling - spent` as
`Budget.headroom` (a `FiberRef`, set with `locally`, so restored) for the
duration of `body`. It is a snapshot at node start, read-only configuration
like `Budget.ref`, not aggregation. A body may consult it to refuse a call that
cannot fit; `Llm.node` does: if `maxTokens * outMicros` exceeds the headroom it
fails with `LlmError.WouldExceedBudget(worst, headroom)` before calling the
provider. Equal is allowed, since a spend landing on the ceiling is not over it.
Because `spending` publishes it, a `Loop.accept` or `Verify.judge` that calls
`Llm.node` is bounded by the same mechanism with nothing wired per call site.
`WouldExceedBudget` is a sixth `LlmError` case, not `Rejected` (the provider
said no) and not `BudgetExceeded` (no ceiling was crossed); it carries `worst`
and `headroom` so a caller can lower `maxTokens`, escalate or alert. It reaches
the caller as `NodeFailed(id, WouldExceedBudget(..))`.

**The total** is `CheckpointStore.costs(runId)`: the cost of every checkpoint
and every attempt record, values never read. Correct after a crash with no
counter to rebuild. `costs` is the seventh store method, added because a
measurement said so: against real Postgres, a budgeted run summing with `list`
took 6.1 s for 50 nodes of 100 KB and 23.1 s for 100, against 0.27 s and 0.56 s
unbudgeted in the same run (quadratic in value size). In a second run, with
`costs`, the same chains took 0.51 s and 0.85 s against that run's own
unbudgeted 0.30 s and 0.66 s. The unbudgeted baseline moved by up to 17%
between the two runs, which is the noise floor here. The residual overhead is
about 2–5 ms per node (1.9 to 4.8 ms across five chain shapes) for the two extra
queries. One machine, `postgres:16-alpine`, medians of three.

**Verified** by `BudgetSpec` (20 tests, against `InMemoryStore`), and by `costs`
in the store contract against both stores and real Postgres. The machinery was
broken eleven ways, each caught by a test written for it: the pre-run gate
removed, the post-commit check removed, `>=` weakened to `>`, attempt spend not
summed, the ceiling never restored, the replay branch of `effect` gated, the
replay branch of the verdict path gated, the verdict checkpoint dropping its
cost, a failed verdict's spend not recorded, the verdict compute outside its own
cost scope, and the post-check also running after a failed body. The pre-call
bound has its own `HeadroomSpec` (9 tests). The first eight were broken eight
ways, each caught: the refusal removed, `>` weakened to `>=`, spend not
subtracted from the ceiling, the headroom set but never restored, never
published, restored on success only, a currency mismatch refusing, and
`Money.-` adding. The ninth (a `Loop` whose `accept` calls `Llm.node`) was
checked against one mutation only, the headroom never published. Not run: a
budgeted graph end to end against real Postgres. The probe there measured
timing only.

**Limits, stated so they are not rediscovered:**

- **A soft bound between nodes; inside an LLM node, bounded on the output side
  only.** A single node's cost is only known after it runs, so a node that does
  not consult `Budget.headroom` can blow through the ceiling before anything
  can stop it. `Llm.node` does, with `maxTokens * outMicros` as the worst case.
  Input tokens are not bounded without a tokenizer, so a huge prompt still
  spends past the check; it is caught after the commit, as before.
- **The pre-call bound is conservative.** `maxTokens` is usually set well above
  real output, so it refuses calls that would have fit: 4096 on Opus is a worst
  case of 307,200 micro-dollars against a typical reply costing far less. Lower
  `maxTokens` to buy headroom. It is fail-closed by design, not a bug.
- **A ceiling in another currency refuses the model call.** The worst case is
  priced in the model's currency (`"USD"`); against a ceiling in another currency
  `Llm.node` fails before calling the provider with `LlmError.BudgetCurrencyMismatch`
  (the seventh `LlmError` case, added after `WouldExceedBudget`), reaching the caller as
  `NodeFailed(id, BudgetCurrencyMismatch(..))`: nothing sent, nothing billed. Before this the
  bound was skipped, the call went out, and `GraphError.BudgetCurrencyMismatch` was reported
  only after its spend was committed. It is a second spelling of the condition: the budget
  check still reports it as a `GraphError` for everything that does not go through `Llm.node`
  (a custom node, an `accept` or `judge` that spends another way), and those still pay for one
  node first. Tested (`HeadroomSpec`: refused, zero calls; the old skip put back fails it).
- **`FanOut` overshoots.** Branches spend concurrently and each is checked
  after its own commit, so the overshoot is up to one node per branch in flight.
  For two 30-cent branches under a 50-cent ceiling both run and the run fails
  with `BudgetExceeded(60, 50)`. Trials do not prove that: 50 clean runs bound a
  divergence rate at about 6% (95%). It follows from the ordering: whichever
  branch commits last runs its post-check after both commits, so it always sees
  both spends. Fail-fast `foreachPar` then discards siblings, as it already does.
  `Budget.headroom` does not help: each branch computes its own headroom at its
  own pre-check, so two that start before either commits both see the same
  value and both start.
- **Spend from a node that crashes before its commit is unrecoverable.** It is
  recorded nowhere; no library can close that.
- **A node that spends past the ceiling and then fails reports its own failure,
  not `BudgetExceeded`.** The post-check runs only after a body that succeeded,
  so the error is `NodeFailed` (`StoreFailed` for an oversize value), and the
  overspend is caught by the next execution's pre-check, which refuses to start
  it. Enforcement lags by one failed execution: a caller that retries on
  `NodeFailed` is stopped at the first retry, so the overshoot is bounded by one
  failed node's spend, which is recorded as an attempt and counted. Tested for an
  `Effect`, an `accept` and a `judge`.
- **A resumed run whose every node is already committed completes even if over
  its ceiling.** It spends nothing new. The `BudgetExceeded` was reported by the
  run that crossed the line, not repeated.
- **At exactly the ceiling, further nodes are refused, free ones included.**
  `BudgetExceeded(50, 50)` means the ceiling was reached, not passed.
- **Currency is checked at run time.** A ceiling and a spend in different
  currencies is `BudgetCurrencyMismatch`. It cannot be checked when the graph is
  built: `Node.Effect` is `(id, run, outputSchema)` and carries no currency, so
  the model that prices a node is invisible to the graph. Static validation would
  need a new field on `Effect`, an ADT change that needs its own sign-off.
- **`Money.>` still throws on a mismatch, on purpose.** Returning `false` would
  turn a comparison meant to stop a spend into a silent pass. The budget uses
  `Money.compare`, which returns the mismatch as a value.

**Cost precision is fixed:** `Money`'s minor unit is a micro-unit, not a cent,
so `Model.cost` is exact for today's price table, no division, no truncation.
See Open decisions for what "fixed" does not cover.

## Modules

`core` must not depend on any LLM or database library.

```
core           graph ADT, interpreter, budget, GraphError
llm            LlmClient, structured outputs, tiering
store-memory   in-memory checkpoints
store-postgres plain JDBC + HikariCP (see Stack note)
store-dbos     planned, not built: a scaffold spec only, no code and no dbos4s dependency
testkit        stubbed LLM, recorded fixtures, graph assertions
examples       runnable, scala-cli friendly
```

`llm` went through two drafted variants before merge; one was selected and the
other is not kept anywhere, including in git history. **v2 was selected over
v1: fewer files, one shared `node` constructor instead of duplicated
request-building logic per method, and a seven-case `LlmError` trimmed to
five** (`RateLimited`/`Overloaded`/`Transport` collapsed into `Retryable`,
since a caller does the same thing with all three: retry; `InvalidRequest`
and `UnexpectedStatus` both fell into a generic `Rejected` — v1's distinct
`Provider` enum and `Chunk[Message]` multi-turn history were either unread
anywhere or speculative for a library where every node is a fresh call by
design). v2's own regression — a dropped `stopReason` on `LlmResponse`, which
made a `max_tokens` truncation indistinguishable from ordinary malformed
output — was restored as part of the merge, along with a `status: Int`-
carrying `UnexpectedStatus` case, now a distinct fifth `LlmError` case rather
than folded into `Rejected`. v1 is rejected, not deferred. A sixth case,
`WouldExceedBudget`, was added later with the pre-call budget bound (see "What
wraps the graph at run time"); it is not a provider outcome, so it does not
reopen the split above.

## Stack

Versions verified 2026-09-15. Pin them in `project/Dependencies.scala`; do not
bump anything in this file without checking the notes below first. A row for a library
that is not in the build is a note, not a pin.

### Toolchain

| | Version | Note |
|---|---|---|
| Scala | `3.9.0` | LTS, released 2026-09-03, succeeds 3.3 LTS |
| sbt | `2.0.9` | sbt 2 line |
| JDK | 21 or 25 | target `-release 17` |

No 2.13 cross-build in 0.x. Inline and macros are needed for structured-output
derivation, and cross-building doubles CI for users we do not have yet.

**Publishing reach, decided deliberately:** artifacts built with 3.9 cannot be
consumed by Scala 3.3 projects, and roughly 56% of Scala 3 libraries are still
published against 3.3 LTS. Building on 3.9.0 means anyone still on 3.3.x cannot
use us. That is accepted for 0.x — early adopters track LTS moves. Revisit
before 1.0; if reach matters more than language features by then, the fallback
is to publish from 3.3.8, which every 3.3-through-3.9 consumer can read.

### Libraries

| | Version | Note |
|---|---|---|
| `dev.zio::zio`, `zio-streams`, `zio-test` | `2.1.26` | |
| `dev.zio::zio-schema`, `zio-schema-json` | `1.8.7` | checkpoint codecs + JSON Schema |
| `dev.zio::zio-http` | `3.3.3` | `llm`'s Anthropic transport |
| `dev.zio::zio-opentelemetry` | `3.1.18` | not in the build (tracing is unbuilt); a note for when it is: 4.0.0 is still RC12, stay on 3.1.x |
| dbos4s | not in the build | removed 2026-10-23 with no code using it; it was `xyz.matthieucourt` `dbos4s-transact0.9` 0.1.0, resolve latest again when the adapter is written |
| testcontainers-scala | resolve latest | `store-postgres` tests |

Entries marked *resolve latest* were not pinned at the time of writing — check
Maven Central and fix the version before first use. Do not guess.

**`zio-jdbc` and `zio-sql` are deprecated and moved to `zio-archive`.** Do not
add either. The checkpoint table is one write-once table with four queries, so
`store-postgres` uses plain JDBC over a HikariCP pool wrapped in a `ZLayer`.
That keeps the module dependency-light and avoids betting on a persistence
library at all. If typed queries ever become worth it, Quill
(`quill-jdbc-zio`) is the only actively maintained RDBMS option in the ZIO
ecosystem — but the bar for adding it is high.

Watch but do not adopt: `zio-blocks` (0.0.x) is a new ZIO umbrella covering
schema, JSON and streams work that may eventually supersede `zio-schema`. Far
too early to depend on.

### Build plugins

| | Version | sbt 2 |
|---|---|---|
| `sbt-ci-release` | `1.11.2` | yes |
| `sbt-scalafix` | `0.14.6` | yes, `sbt2_3` artifact |
| `sbt-scalafmt` | `2.6.1` | yes |
| `scalafmt-core` | `3.11.1` | |
| `sbt-mdoc` | `2.9.2` | yes, since 2.8.0 |
| `sbt-mima-plugin` | `1.1.6` | **no** — sbt 2 support is still an open PR |

MiMa having no sbt 2 release costs us nothing: binary-compatibility checking is
deferred past 1.0 anyway. If any other plugin turns out to lack an sbt 2
artifact, drop the plugin rather than downgrading the build to sbt 1.

## Invariants

Violations of these are review-blocking regardless of how the code reads.

1. The graph is data. Never a function that hides structure.
2. `core` imports nothing beyond `zio` and `zio-schema`. No transport library
   (`zio-http` today) may appear in a public signature — it lives behind our
   own `LlmClient` trait.
3. Every public failure is a case in `GraphError`. No leaked exceptions, no
   `Throwable` in a user-facing error channel.
4. No test makes a network call. Ever. Use recorded fixtures.
5. Verification is fail-closed. Anything other than an explicit pass is a
   failure; there is no path to success that bypasses a `Verify` node.
6. `Suspended` holds no fiber, no thread and no memory. State is on disk.
7. Prefer a deterministic code verifier over an LLM judge wherever the check can
   be expressed in Scala.
8. Cost aggregation is store summation, never live FiberRef propagation. This
   holds only because every `Node.Effect` execution clears its `Cost.ref` via
   `locally`, without exception — see `Cost.scala`.

## Test strategy

Build the recording layer early — before it exists, tests either cost money or
are nondeterministic, and they will not get written.

`RecordingLlmClient` (in `testkit`) has two explicit modes. `record(path)` wraps
a real `LlmClient` and writes its successful responses to a JSON fixture;
`replay(path)` answers from that file and never calls anything else. There is
deliberately no "record if the file is missing" mode: a fresh CI checkout would
then spend money and go nondeterministic silently. The full suite runs offline
in seconds. This doubles as a shipped feature: users want it too.

Crash-recovery tests kill the interpreter mid-graph under testcontainers
Postgres and assert that committed nodes are not re-executed.

## Roadmap

| Week | Deliverable |
|------|-------------|
| 1 | Graph ADT, interpreter, `Seq`/`FanOut`/join, in-memory store |
| 2 | `LlmClient`, structured outputs via zio-schema, tiering, budget interpreter |
| 3 | `Verify` / fail-closed, `Loop` / `onExhausted` |
| 4 | Postgres store, crash-recovery tests under testcontainers |
| 5 | Suspension and approval gates, resume API |
| 6 | One full example, docs site, publish `0.1.0` |

`testkit` + recorded fixtures did not fit Week 3 alongside `Verify` and `Loop`.
It was parked as its own unit of work and has since been built: see
`RecordingLlmClient` under Test strategy and its Open decisions bullet.
`Anthropic`'s untested transport was once listed here as `testkit`'s job; it
was closed inside `llm`'s own tests instead, because a recorder above
`LlmClient` cannot reach `decode`.

Week 4 is the one that slips. If motivation stalls there, the accepted fallback
is to cut our own Postgres store from v1 and ship with `dbos4s` as the only
durable backend — differentiator kept, two weeks saved.

Deferred past 0.1.0: Kafka/streams integration, the replay console UI, MCP
server, gRPC, binary-compatibility checks. Stay on 0.x and state that the API
is unstable; MiMa this early only slows things down.

## Reference scenarios

Three worked scenarios drive API design. When an ergonomic question comes up,
resolve it against these rather than in the abstract.

1. **Insurance claims.** Extract → parallel fraud + estimate → decide → audit →
   approval gate above €5000. Exercises fan-out, verification, suspension.
2. **Nightly partner feeds.** 60 feeds, schema drift detection, an LLM repair
   loop with a *deterministic* validator (apply the mapping to ten rows and
   check they parse), quarantine on exhaustion, 8 in parallel, per-feed budget.
   Exercises loops, code verifiers, exactly-once writes.
3. **Security alert triage.** Kafka stream, dedup by fingerprint, tiered
   escalation haiku → sonnet → human, side effects gated by approval, fail-closed
   so no alert is silently closed. Exercises streaming, tiering, guarded actions.

Build the CI-reviewer variant of (1) first — it can run against our own PRs from
week 3, and real usage reshapes the API faster than design discussion.

## Dogfooding

Intended, not built (`ci.yml` runs the build, lint and tests only, and no `VERDICT:` parser exists): the library's own CI is to run an agent graph over incoming PRs: four parallel
reviewers (security, API ergonomics, docs-sync, coverage) into an aggregator,
then an asymmetric verifier with fresh context and a fail-closed verdict.
Reuse the calibration work from `agent-patterns-lab` rather than redoing it.

The verdict parser must key on an explicit `VERDICT:` marker, never on the
judge's first word — that bug silently broke the fail-safe default once already.

## Working conventions

- Conventional Commits. `feat`, `fix`, `chore`, `docs`, `refactor`, `test`.
- Documentation is signal only. No boilerplate, no restating what the code says,
  no "in this section we will". Trim aggressively.
- Only the "What exists today" README snippet is compile-checked (`ReadmeApiSpec`, by text equality
  with a compiled copy). The README's other Scala blocks are target API or build lines and are not
  compiled. `docs/index.md` is a placeholder with no snippets, so `sbt docs/mdoc` checks nothing and
  CI does not run it (mdoc also prints a `NoSuchFieldException: path` and still succeeds). Real mdoc
  snippets are not planned for 0.1.0; revisit if wanted.
- README-driven: when adding a feature, write its README paragraph and example
  first, then implement. If the example is awkward to write, the API is wrong.
- Do not add a dependency to `core` without asking.
- Do not invent a new node constructor without asking.
- Only the "What exists today" snippet in the README is tied to a test (`ReadmeApiSpec`); every other README claim,
  "Known limits" included, can drift without a test failing. Check them when the code they describe changes.
- After any sbt `++` switch run `sbt shutdown`: the server keeps the switched Scala version and the next command
  fails on broken class files.
- One writer per working tree at a time. Two sessions committing to one tree is how
  three commits arrived unreviewed; if another session is active, stop and say so.

## Commands

```
sbt lint          scalafmtCheck + scalafix --check
sbt testAll       unit + integration (needs Docker)
sbt testFast      unit only, offline, no Docker (examples: only its two offline specs)
sbt docs/mdoc     builds the placeholder docs site: no snippets, not run in CI
```

`examples/` holds the claims scenario (`ClaimsExample.scala`, runnable with `scala-cli` after a
`publishLocal` at `0.1.0-SNAPSHOT`; the build's own version is dynver) and `ClaimsAcceptanceSpec`, which
runs it on Postgres and needs Docker. Its predictions and verdicts are in `measurements/claims-predictions.md`.
On a case-insensitive file system do not give an `@main` the name of an object in the same file.
CI ran for the first time on 2026-10-16 (three pushes, all green; read with `gh run view`): the log says "welcome to sbt
2.0.9" (the runner is 2.0.10, which reads `project/build.properties`), `fast` passed on JDK 17.0.20 and 21.0.12, and the
caches saved (setup-java, the sbt runner and sbt 2's disk cache). The first run took about 2m35s on 17 and 3m10s on 21
with cold caches; later runs restore the disk cache, and their printed totals are partial (for example 37, 18 and 3
tests, not every suite), so a green later run means results were reused for unchanged inputs, not that every test
re-ran. `SaturationSpec` passed on both JDKs on the hosted runner, but its timings were worse than on the laptop:
the yielding node was interrupted at 1355 ms (JDK 21) and 1557 ms (JDK 17) against a fence due near 800 ms and an
expiry near 1200 ms: about 550 to 750 ms after the fence on the hosted runner, against 107 to 568 ms on the laptop
(100 runs), and after the lease had expired. On JDK 17 the non-yielding node ended before it saw its interrupt
(`interrupted = None`), so that run exercised nothing about interruption and is not evidence for it. The suite does not
assert these timings, so nothing failed. Whether the 5 s default margin covers a hosted runner is a judgement, not a
measurement: these delays are well under a second, which suggests it does, and nothing was run at the default.
The first run on a clean cache is the authoritative one; later runs reuse sbt 2's disk cache and say less. The disk
cache was left on deliberately (the runs are 2 to 4 minutes, so disabling it is a cost-benefit call that was not made). `ci.yml` has run since 2026-10-16: 11 push runs listed by `gh run list` (10 passed, 1 cancelled by the next push). Its manual `all` (Docker) job ran three times and passed (runs `38916599171`, `39017577964`, `39076499920`); the last included the three child-JVM kill tests (`ClaimsAcceptanceSpec` P25-P34) on a GitHub-hosted runner. Not verified: per-module totals from the `all` log (`;test` prints only the last suite per module), and Docker on any runner other than GitHub's ubuntu.
`SaturationSpec` stays in `testFast` (decided: its current assertions held in 25 of 25 runs at margin 400 ms and the
healthy-run test in 19 of 19 results; it is ignored loudly below two cores). On 2026-10-18 and 19 it failed on hosted runners three times, in three different shapes, kept apart here.
(1) Non-yielding test, JDK 17, run 39135840787 (commit 1f76d32): the node saw no interrupt and the run went on to the next
node and finished (`interrupted = None, afterRan = 1, Right`); the other six attempts at that commit passed on JDK 17, and
that test's assertions no longer depend on the stop landing (see the heartbeat executor bullet). (2) Yielding test, JDK 21,
run 39144368230 (commit d2ba004): the fence's stop did not take effect before the next node (`interrupted = None,
afterRan = 1, Right`), the same outcome as the fence removed. (3) Yielding test, JDK 21, run 39174303938 (same commit): the
stop took effect only after the node had run all its slices (`interrupted = None, afterRan = 0, Left(Unconfirmed)`, returned
at 2010 ms against a fence due near 800 ms and an expiry near 1200 ms). (2) and (3) fail different assertions
(`afterRan == 0` and `interrupted.isDefined`), are explained below, and the test was changed on 2026-10-21 to assert the
fence's signal, not the stop (the seam bullet under Open decisions). Each is one failure among few
attempts: an observation, not a rate.
The distribution is the stronger finding. In ten dispatched runs at d2ba004 (39172436373, 39172693038, 39172966543,
39173258907, 39173520119, 39173782096, 39174022391, 39174303938, 39174548920, 39174845420) the yielding node (a 50 ms slice
then a yield, 2 s of work, fence due near 800 ms, expiry near 1200 ms) was interrupted at, in ms, on JDK 17: 957, 1860,
2010, 2004, 2007, 1362, 1009, 2010, 2011, 2016; on JDK 21: 1252, 2012, 2029, 1757, 2009, 1904, 1007, never (run 39174303938,
stopped only after the node ended), 1204, 1956. Interrupted before the expiry (1200 ms): 2 of 10 on JDK 17, 1 of 10 on
JDK 21. At or after about 1750 ms, when the node's work ended or nearly: 7 of 10 on each. On a hosted runner a node that
yields is therefore often not stopped until it finishes, the same limit as a node that never yields, with the holder
running about 800 ms past a takeover. The laptop figures in this file (107 to 568 ms after the fence's deadline) do not
describe the hosted case, and "late" understates it.
Not reproduced elsewhere, a negative result: the same spec run as a plain `main` in a Linux container
(`eclipse-temurin:21-jdk`, digest `sha256:23cc5734ff46e776f51ce66eb9ee08444fd47caabec0a95b7eb6e94be2d3696d`, JDK 21.0.12.1,
on Docker Desktop's 4-CPU VM, 40 runs each) passed 40 of 40 under `--cpus=2 --memory=3g` (yielding node interrupted at 922
to 1091 ms, median 966), 40 of 40 under `--cpus=2` (932 to 994 ms) and 40 of 40 pinned with `--cpuset-cpus=0,1` (961 to
1003 ms; the non-yielding node ran on once). On the laptop, 100 of 100 passed at `-XX:ActiveProcessorCount=2` and 40 of 40
with three external CPU hogs added. So CPU count, a CFS quota and core pinning did not reproduce the hosted behaviour; the
hypothesis that a CPU quota explains it is not supported by this evidence, and it is not refuted either (the hosted runner's
own virtualisation was not reproduced). Only a trace from a hosted run can show where the stop is delayed.
That trace was taken: a diagnostic branch (since deleted) printed offsets from the claim, thread names and fixed labels for the
three links of the stop, in ten dispatched runs (39340788089, 39341164953, 39341589178, 39341962750, 39342311779, 39342659244,
39342954705, 39343298658, 39343719621, 39344127575): 19 job attempts, since the JDK 21 job of 39341962750 failed in `lint`, and 38
test rows. In every row the fence ticked 0 to 9 ms after the claim, fired at 800 to 803 ms on the dedicated `cairn-heartbeat`
thread, and completed the signal within 0 to 2 ms. The late link is the fiber that acts on the signal (`RACE-SIDE-RESUMED`, on a
`ZScheduler-Worker`): 101 to 1205 ms after the signal for the yielding node (JDK 17: 451, 553, 656, 855, 909 and five of 1201 to
1205; JDK 21: 101, 164, 204, 361, 952, 1005 and three of 1203 to 1204) and 1200 to 1208 ms for the non-yielding node (all 19). The
node's own interrupt followed the resume by 1 to 7 ms (non-yielding, already finished) or 3 to 159 ms (yielding, about one slice).
So the delay is in waking a fiber on the default executor, not in the fence, the signal or the node's interruption. The yielding
test failed in 2 of 10 JDK 17 attempts and 0 of 9 on JDK 21 (an observation, not a rate): 39342659244 (`interrupted = None,
afterRan = 0`) and 39343719621 (`interrupted = None, afterRan = 1, Left(Unconfirmed)`).
Mechanism, read from the bytecode of ZIO 2.1.26's `ZScheduler` worker loop (`ZScheduler$$anon$3`: `(opCount & 63) == 0` polls the
global queue first, otherwise the local queue first and the global queue only when the local one is empty) and measured on the
laptop: a fiber woken from outside the pool (a promise completed by the heartbeat thread) is queued globally and waits for a
worker's 64th loop iteration. With burners that yield, an iteration is one CPU slice, so the wait is up to 64 times the slice, per
worker. At 2 processors, 6 yielding burners, lease 1.2 s, margin 0.4 s, 8 trials per run: 5 ms slices, every trial interrupted at
817 to 1113 ms (3 runs, passed); 20 ms slices, up to 2049 ms (delay about 1250 ms against 64 x 20 = 1280; 2 runs, failed); 50 ms
slices, up to 2504 ms (3 runs, failed). My prediction before those runs, 64 x slice divided by the worker count, was wrong by that
factor. The rule that follows: the margin must exceed 64 times the longest CPU slice between yield points of any node, plus the
scheduling delay. At the default 5 s margin a 50 ms slice (3.2 s) fits; the 0.4 s margin `SaturationSpec` uses does not. Status of
this rule: derived from ZIO 2.1.26's bytecode and checked on a laptop (slices of 5, 20 and 50 ms), not measured on hosted
runners, and a ZIO upgrade can change it. The hosted measurements it is consistent with are the trials near 3 s of a 50 ms slice
test (`OversubscribedFenceSpec`); nothing was measured there with other slice lengths.
`Unconfirmed` does not mean no node ran after the lease expired. In run 39343719621 the run ended as `Left(Unconfirmed)` with
`afterRan = 1`: the stop was delivered when the burners ended and the next node had already started. A node can execute, and
bill, and act on the world, after the lease has expired and a takeover is possible, while the run reports a stop. Write-once
commits keep the stored state consistent; they do not prevent the second execution of a side effect. No library-provided mitigation
exists (the known open window); a key the caller derives from the `RunId` and node id is the only protection.
Race placement, tried on 2026-10-20 (30 dispatches on a branch since deleted, run ids and the table in
`measurements/results/race-placement-runs.txt` and `measurements/race-placement-predictions.md`): variant A (the race's waiting
side on the heartbeat executor) and variant B (a watcher on the heartbeat executor interrupts the body directly) both wake the
race side at once, and neither fixes the stop. A is the informative one: it removed the late race-side wake (0 to 1 ms against a
tail of 1209) and the node was still stopped late, so the late race-side wake is not the only late link. A's yielding node was interrupted at 961 to 2023 ms on JDK 17 and 1408 to
2008 on JDK 21 (control: 959 to 2014 and 1004 to 2009); B's was never interrupted in 10 of 20 attempts (control: 1 of 20). A new
test, `OversubscribedFenceSpec` (8 trials of a leased run with 3 x cores yielding burners of 50 ms, each required to be
interrupted before the lease expires; kept in `measurements/`, not in the build), failed in 60 of 60 hosted job attempts for all
three variants, and in 13 of 13 local runs on the unmodified guard: a reliable failing test, which is evidence of the problem and
not a verification of any fix. The wake-up delay is therefore not removed by moving the fence's signal or the race; see the
mechanism above. Not in the suite because it would be red. Premise of the user-side remedy, laptop only: the same test with the
burners' slices run on the blocking pool (`attemptBlocking`, default executor left free) passed, every trial interrupted at 832 to
1001 ms (5 runs of 8 trials, 2 processors); it was not run on a hosted runner.
Rerun policy: a job that fails in `lint` with `scalafmt: failed to download .scalafmt.conf` (run 39341962750, JDK 21) is the
network fetching scalafmt-core; re-run that job once. A failing test is read first (name, assertion, timeline) and recorded here
before any re-run, and a re-run that passes is not a fix. On a hosted CI runner with fewer cores a red
result from it may be the test and not a defect: read the first runs before calling one real. If it is ever tagged out
of `testFast`, `testFast` no longer covers the saturation limit and this paragraph must say so.
The example shows that the mechanisms work together, not provider fidelity: its spend follows from token counts
the fixture's author chose. What it exercises and what it does not is listed in the predictions file. CI is
`.github/workflows/ci.yml` (see above and the review guide); there is a `LICENSE`. `testAll` (`;test` over every module) includes the Docker spec,
and `testFast` is the offline set a CI without Docker would run.

## Open decisions

Recorded at the code that would change, not just here.

- **Blob-sized checkpoint values: FIXED (Week 4), approximately.** `Checkpoint`
  commits now reject anything over `CheckpointSize.MaxApproxBytes` (256 KB)
  with a typed `StoreError.ValueTooLarge`, checked via `approxBytes` — a
  `toString.length` proxy, not a byte-accurate encoding, since `core` has no
  serializer to measure real bytes (invariant #2: no `zio-schema-json` in
  `core`). Catches the "silently wrote a 40MB row" failure mode; does not
  implement full blob-storage spillover, which is still real, undone scope if
  256 KB turns out too small for a real workload.
- **Node id collisions: CLOSED, for one graph.** `Path` qualifies `FanOut`
  branches and `Seq`'s `left`/`right` both by position (`"<id>#0"`,
  `"<id>#1"`), and `Loop`/`Verify` bodies by ancestor id, before hitting the
  store. `Seq` not disambiguating its children was the one gap left open
  after Week 4; it's fixed the same way `FanOut` was, and `SeqPathSpec`
  proves it three ways: two `Seq` siblings sharing a literal id no longer
  collide, a crash between them resumes at the second without replaying the
  first's checkpoint for the second, and a tree with `Seq`, `FanOut`, `Loop`
  and `Verify` all nested and every single node sharing one literal id still
  replays every position independently. The fix was mutation-checked, not
  just written: reverting `Seq`'s path descent fails the two sibling-specific
  tests, confirming they depend on it; the nested-tree test does not fail
  under that same reversion, because every position in that particular tree
  also sits under a `FanOut`/`Loop`/`Verify` ancestor that qualifies it on
  its own - so that test proves composition, not that `Seq`'s own fix is
  load-bearing, and its doc comment says so rather than overclaiming.

  Still open, narrowed by the graph guard (see "Graph identity under a reused
  `RunId`"): the design assumes one graph per `RunId`, and `qualify` is the
  identity at the graph's own root position, so two root graphs whose root
  nodes share a literal id address the same key. Two different *structures*
  under one `RunId` now fail with `StoreFailed(GraphMismatch)` before any node
  runs (`GraphBindingSpec`). The same structure with a different closure is
  still accepted, and replays the old value: reproduced on the in-memory store,
  the second graph never reaches `commit`, because `effect` calls `get` first
  and finds the first graph's checkpoint, so with the same output type it
  silently returns the first graph's value (`Right(6)` where that graph alone
  would have produced `500`). That is pinned as a known limit by the `LIMIT:`
  test in `GraphBindingSpec` ("a graph that differs only in a closure is not
  noticed, and replays the old value"). A caller-supplied `GraphVersion` closes
  it only if the caller bumps it. The checkpoint contract's "the caller
  supplies `runId`... a retried request, a redelivered message and a restarted
  pod must all arrive with the same id" is what steers callers away from it.
- **Verdict keys collided with node keys: FIXED.** Invariant #5 ("no path to
  success bypasses a `Verify`") was false for any graph whose `Verify` inner was
  an `Effect` named `judge`, and `Loop`'s accept had the same hole for a body
  named `accept`. A verdict was stored at `<id>/judge` or `<id>/accept`, and
  `Path.qualify` gave the inner or body node that same string. The inner ran
  first and committed; the verdict path then read that row back as the verdict.
  A `Boolean` inner was silently taken as the judge's answer, so a judge that
  would have said no never ran; any other output type failed
  `StoreFailed(DecodeFailed)` on a correct graph. No slash in any id was needed.
  By the history: accept's verdict key predates `Path` (`15ffdba`, 2026-09-17),
  when a body's key was its bare id and nothing collided; the judge verdict and
  `Path` qualification landed together in `64f854d` (2026-09-19), which opened
  the hole for both. Nothing was deployed. Found by reading the code, then
  reproduced before any fix: the first three tests of `KeyCollisionSpec` (a
  fourth, for a `~judge` inner, came with the fix) failed against the old code
  (`Right(true)` with the judge called 0 times; `DecodeFailed` at `v/judge`; a
  `Loop` returning `Right(true)` with accept called 0 times).

  A store key is now the encoding of a segment list (`Path`, "Key encoding"):
  in each segment a backslash, `/` and `~` are escaped with a backslash, and the
  segments are joined with `/`. A verdict key is its owner's segment list plus a
  marker segment, `~accept` or `~judge`, whose `~` is the only unescaped tilde the
  encoding produces, so a verdict cannot be spelled as a path plus an id. Plain
  ids keep their spelling; verdict keys moved from `l/accept` to `l/~accept`.
  `#` needs no escaping, since positions differ at a `Seq` or `FanOut` node.
  `SchemaVersion` is 2 because rows keyed the old way would stop matching and
  silently re-execute, which re-bills an LLM-backed node or judge. A database
  stamped 1 is rejected whole, rows included, and left as found (tested with a
  verdict row spelled the old way). The stamp cannot tell which rows would still
  match: ordinary ids with no backslash, `/` or `~` keep their keys, while verdict
  rows and escaped ids do not. So it rejects all of them, and it is the only
  protection; nothing migrates the old rows.

  Injectivity is proved by enumeration (`PathEncodingSpec`): every segment list
  of length 1 to 3 over twelve atoms, ordinary and as each verdict kind, 1884
  lists and 5652 keys, pairwise distinct. The atoms include the markers' own
  spellings, which the first version left out; with them missing the spec
  passed while `~` was unescaped, found by mutation. `PositionDriftSpec` checks
  that `Path.walk` and the interpreter agree: the keys a real run commits equal
  the keys `Path.walk` implies, through the same encoder. Broken ten ways, plus
  one variant, each caught: `/` unescaped, `~` unescaped, backslash unescaped,
  the marker spelled without `~` (this one also fails the reproduction tests),
  the interpreter's judge site back on the old spelling (the drift spec only: the
  new encoder escapes that `/`, so it no longer collides; the variant, that
  spelling with `/` also left unescaped, fails the reproduction tests too),
  `walk` placing `Seq`'s right child like its left, a `FanOut` branch index off
  by one in `walk` and in the interpreter separately, and `walk`'s order changed
  to post-order or right-before-left (the literal order test; the drift spec
  compares sets and does not see order).

  Limits. Injectivity is a property of the interpreter's encoder only: a key
  built by hand, such as a test calling `NodeId("x")` on a store, can still
  collide with one. Attempt rows for a failed `Effect` carry the plain id, not
  the qualified key, while a failed verdict's row carries the derived key, so two
  failed Effects at different positions with the same id are indistinguishable
  in the audit trail; the budget is unaffected, since it sums everything. Not
  fixed here. `Path.walk` places a `Gate`'s inner under the owner's own id, like
  `Loop` and `Verify`. The interpreter runs a `Gate` (`Interpreter.gate`) and
  descends into its inner node with `path.underOwner`, the same spelling; the
  gate case of `PositionDriftSpec` (`store-memory`, "a Gate's inner sits under
  the gate's id, and every gate is evaluated at its walk key") holds the two
  together. The fingerprint writes a `gate` line and places the inner the same
  way (`FingerprintSpec`, one-node `Gate` literal).
- **Storage-schema stamp: BUILT (`store-postgres`).** `cairn_schema_version`
  holds one row, enforced by a `BOOLEAN PRIMARY KEY CHECK`, with the version
  this build writes (`PostgresStore.SchemaVersion`, now 5: see the verdict-key,
  graph-identity and Gate bullets). `migrate` reads it under the advisory lock and
  decides before running any DDL (`PostgresStore.decide`, pure, tested offline):
  no stamp and no tables creates and stamps; this
  build's stamp proceeds as before; any other stamp, or tables with no stamp,
  fails `StoreError.SchemaMismatch(found, expected)`. Detection only: nothing is
  migrated, altered or repaired, and a rejected database is left as found
  (asserted: no stamp table, no new table, the old column still there). Bump
  `SchemaVersion` on any change `CREATE TABLE IF NOT EXISTS` cannot apply to an
  existing table, which is every column change; the bump comes with a rejection
  at startup, not a migration. Verified against real Postgres
  (`PostgresSchemaStampSpec`, 6 tests, one database each; `MigrationDecisionSpec`,
  4 offline) and by breaking `migrate` seven ways, each caught: tables without a
  stamp adopted, the version not compared, the stamp never written, only one of
  the two tables counted, DDL run before a rejection, the stamp table not
  single-row, and `decide` accepting the previous version (added with the test
  that pins a database stamped one version back, rows included). The first six
  runs also caught a bug in the spec itself: the helper that
  checks a table exists read a boolean with `getString`, which the driver
  returns as `"t"`/`"f"`, so every "table does not exist" assertion was
  vacuous until the DDL-before-rejection mutation exposed it. Not covered: a
  stamp row left behind by a crash (DDL is transactional, so the stamp and the
  tables appear together or not at all, but that is Postgres's guarantee and is
  not tested here).
- **Graph identity under a reused `RunId`: BUILT, the structural check,
  `GraphVersion`, `rebind` and `adoptOrphan`.** Two silent failures, which need
  different checks. (1) *Structural*: rename, insert or
  remove a node under a reused `RunId` and nothing fails; the renamed node
  finds no checkpoint and runs again, which re-bills. `DecodeFailed` cannot
  catch it, because there is no stored value to decode. (2) *Same id, same
  output type, different logic*: the `Right(6)` where that graph alone gives
  `500` (see node id collisions). Closures cannot be fingerprinted, so only a
  caller-supplied version catches it, and only once the caller bumps it.

  Built: a per-run binding (`cairn_run`, one row per run) written once and
  atomically by `Interpreter.run` before any node runs, and compared on every
  later run. The fingerprint is the canonical text itself, node kind, position
  and output schema (`Schema.ast`) per line, with the format version in its
  header; no hash is stored, since comparing the text is exact and a second
  column could disagree with it. The position segments come from `Path`'s own
  constructors, and the text is stored so a mismatch can name the differing
  position. `Loop.max` and `Verify.timeout` are excluded: they do not change what
  a checkpoint means, and including them would block every in-flight run on a
  timeout tweak. The fingerprint function lives in `core`, built on `Path.walk`,
  which stays `private[cairn]`; the stores receive the canonical text and never
  the graph.

  Built, versions: a run is bound to a `Bound`, the fingerprint text and an
  optional `GraphVersion` (a name and a version, both compared, blank parts and
  NUL refused by `GraphVersion.of`), supplied with `GraphVersion.within(v)(run)`
  following the `Budget.within` precedent (not `Graph`, which the README
  reserves for the builder). `Interpreter.run` compares the version first, as
  the caller's explicit statement, and then the structure. A different version
  is `VersionMismatch(runId, stored, supplied, structure)`, and `structure` is
  always attached, `Same` included: a closure-only change that the caller marked
  with a new version has an unchanged structure, and `StoreError.describe` says
  "structure unchanged" in words so the error is not doubted. The same version
  with another structure is the `GraphMismatch` above. A versioned run given no
  version, and an unversioned run given one, are both refused, since otherwise
  omitting `within` would skip the check. So the closure hole closes for a caller
  who bumps the version, and stays open for one who does not (`GraphBindingSpec`
  pins both).

  Built, the way past the guard, as the operator surface `GraphBinding` in `core`
  (`Interpreter` never calls it). `rebind(runId, graph, expected, reason)` is a
  compare-and-swap on the exact `expected` `Bound`, text and version: if it
  matches, the binding becomes the new graph's under the ambient version, an
  audit row (old and new, both fields, the time, an optional reason) is written
  in the same step, and the result reports the structural comparison it
  overrode and the `Bound` it wrote (a rebind outside `GraphVersion.within` writes
  no version, and only `written` shows it, since the comparison is `Same`); if
  not, nothing changes and nothing is recorded, and the result says what the
  binding is. `adoptOrphan(runId, graph, reason)` is the explicit way
  past `BindingMissing`, a separate method and not a case of `rebind`, because it
  binds over checkpoints this graph may not have written: it requires a reason,
  writes an audit row, and refuses a bound run and an empty one. Neither touches
  checkpoints, and neither checks that the new graph is compatible with them; the
  caller vouches. That has a consequence worth knowing: a rebind does not migrate
  keys, so a change that moves an existing node's position, such as wrapping it
  in a `Seq`, runs that node again and bills it again, while a new `FanOut`
  branch keeps every existing key. `delete` leaves the audit rows
  (`cairn_run_rebind` has no foreign key): the audit exists for after the fact,
  and deleting a run is when what was rebound before it matters most. A
  `Fingerprint` format change (the `Node.Effect` currency field) reads as
  `FormatChanged`, not a mismatch.

  Decided up front: the structural check is on by default. A stored row with no
  version, when a version is later supplied, is a mismatch, not a silent skip. A
  run that has checkpoints and no binding row is refused with `BindingMissing`,
  not adopted: adopting would make the guard skippable for any run whose binding
  was lost. Reachable only by writing to a store without going through
  `Interpreter.run` (a test that commits by hand) or by losing the row.

  Measured with a throwaway hook in `Interpreter.run`, not committed: 163 runs
  across the suite formed 119 (store, `RunId`) groups, 33 of them reused, 31 with
  identical structure (the replay and crash-resume pattern the guard must allow).
  Two tripped the rule "node ids or positions differ": `CostSpec`'s "leak" test
  (real: two different graphs under one `RunId`; since fixed, see its commit) and
  `InterpreterSpec` against the shared, stateless `CheckpointStore.none` (an
  artifact: a binding there is a no-op). Adding node kind and each output schema
  gave the same two. On the Postgres side (5 of the 33 groups, none of the 2
  trips) the figures are an upper bound: groups there are keyed by (JVM, `RunId`),
  and every `store-postgres` spec in a JVM has its own container, so runs from two
  specs can merge into one group. The in-memory side keys on the store instance
  and is exact. The count covers the existing tests only, hooks the public
  `Interpreter.run` entry, and does not run the `docs` snippets.

  The fingerprint: `Fingerprint.of(graph)` in `core`, on `Path.walk`, producing
  the canonical text (format version 1, documented in `Fingerprint.scala`, pinned
  by two literal examples, a product-schema example with its `\u000a` escape, an
  escape example with a quote, backslash, tab, newline, NUL and a non-ASCII
  letter, and a one-node `Gate`), and `Fingerprint.compare(stored, current)`.
  No hash is stored: the text is compared exactly. `compare` reads the header and
  compares versions first, so any other version, older or newer, is
  `FormatChanged` whatever its lines look like (a version 2 that added a field
  to node lines must not read as unreadable; tested, and the check moved after
  the line parse fails that test). Text that is not a fingerprint, or has a
  duplicate position, is `Unreadable`. Differences are `Missing`, `Extra` and
  `Changed(position, field, was, now)` at the level of positions, positions
  shown as the segment array as written; a changed kind is reported on `kind`
  only, since the schema difference is its consequence; `was` and `now` are the
  raw field text and the schema is never parsed. At most `MaxShown` (10) are
  shown and the rest counted. `Missing` and `Changed` come in the stored text's
  order and then `Extra`, so a rename of many nodes can fill the cap before any
  `Extra` shows. Verified by `FingerprintSpec` (20 tests), `FingerprintSchemaSpec`
  (2) and by breaking `Fingerprint` seventeen ways, each caught (the comparison
  ones re-run after `compare` was restructured): the schema, the
  position or the order of lines dropped or changed, an escape changed or
  uppercased, `Loop.max` included, the cap and the hidden count off by one, a
  kind change, a missing node, the version check, the version check moved after
  the line parse, kind and schema precedence, duplicate detection, the `Gate`
  label, NUL left unescaped, and `Extra` listed first. Positions are distinct by
  construction (one node per slot) and a test asserts it over a tree where every
  node is named `x`.

  The `ast` renderings the text embeds are pinned in `SchemaStrictnessSpec`, one
  literal each, every literal checked live by altering it once: product, enum of
  case objects (with blank lines and a trailing newline), enum with data,
  `Option`, `List`, `Map`, `Either`, tuple, a recursive type, and a record
  mixing them. They are not a regular tree format (`Option[Int]` is `?int` but an
  `Option` of a product is `product?`; in a record, list and map fields carry
  no `|--` prefix and either and tuple fields do), so they are compared as opaque
  text and never parsed. A change to any of them means `Fingerprint.Version` must
  be bumped, and a stored text of an older version is a `FormatChanged`
  rejection that needs an explicit `rebind`, never a silent adoption.

  Wired: `CheckpointStore.bindRun` and `runBinding`, and `Interpreter.run`.
  `bindRun(runId, text)` is one atomic decision returning a `Binding`: `Fresh`
  (the run was empty and is now bound), `Existing(text)` (what was bound first,
  never overwritten) or `Orphaned` (checkpoints or attempts but no binding;
  nothing written). `Interpreter.run` computes the fingerprint, binds, and then:
  `Fresh` proceeds without comparing, since the text just written is the current
  one; `Existing` compares and only `Same` proceeds, anything else being
  `StoreFailed(rootId, GraphMismatch(runId, comparison))` before any node runs;
  `Orphaned` is `BindingMissing(runId)`. `GraphMismatch` is built in one place,
  after `Same`, so it never carries `Same` (structural, not separately tested).
  `CheckpointStore.none` answers `Fresh` always and remembers nothing, so against
  it the guard is a no-op, and `InterpreterSpec` relies on that.

  `delete` removes a run's checkpoints, attempts and binding as one atomic step.
  `InMemoryStore` keeps all its state in one `Ref`, so every method is a single
  atomic step; separate `Ref`s updated in turn would let a bind land between the
  removals. Postgres has a `cairn_run` table (`run_id` primary key, the text,
  `bound_at`); `bindRun` is one conditional insert (only if no checkpoint and no
  attempt exists, `ON CONFLICT DO NOTHING`) whose update count says it took
  effect. Both existence checks are index-only scans: `EXPLAIN` over 100,000
  checkpoints and 20,000 attempts across 1,000 runs chose `cairn_checkpoint_pkey`
  and `cairn_attempt_run` (one data shape, freshly loaded, not checked on a table
  where one run holds most rows). Bind and delete both take a per-run
  `pg_advisory_xact_lock`, the two-int form, whose key space is separate from
  `migrate`'s bigint lock (tested, including the pair that would alias it).
  Without it, 5 of 4000 bind-versus-delete races against real Postgres returned
  `Orphaned` for a run that was never orphaned at any moment, because the insert
  and the following select read different snapshots; with it, 0 of 20000 did (95%
  upper bound about 0.015%), measured once outside the suite. The in-suite
  3000-race test is a tripwire only: with the lock removed it failed in 3 of 5
  runs. A checkpoint commit overlapping the first bind gives `Fresh` (bind first)
  or `Orphaned` (commit first), both valid; with the lock the commit wins almost
  always (1999 to 1 in 2000), without it about evenly (1066 to 934).
  `PostgresStore.SchemaVersion` is 5 (3 added `cairn_run`; 4 added the graph
  name and version columns and `cairn_run_rebind`, which `CREATE TABLE IF NOT
  EXISTS` cannot add to an existing table; 5 added the gate and lease tables),
  so a database an earlier build created is rejected at startup and not left to
  fail on its first run.

  The rebind and adopt operations were raced against real Postgres before their
  lock was written, 5000 races each, with bind and delete keeping theirs. What
  each measurement can and cannot show, by pair:

  - Rebind against delete: only the rebind-first order occurred (5000 of 5000),
    so delete-first never happened and this measurement could not have shown an
    anomaly in it. One order observed, nothing more.
  - Rebind against rebind (2505 / 2495) and adopt against bind (3796 / 1204):
    both serial orders occurred in numbers, 0 anomalies in 5000 each, a 95% upper
    bound of about 0.06% per pair (rule of three, 3 / 5000).
  - Rebind against bind (4997 / 3): both orders occurred, but the minority one
    only 3 times, so an anomaly that needs it is bounded by nothing useful (the
    rule of three on 3 samples is 100%). 0 anomalies in 5000 is a statement about
    the common order.
  - Rebind against `Interpreter.run` (3000): 2977 times the rebind went first and
    the run was refused having run nothing, 23 times the run went first and ran, 0
    anomalies. This shows the guard holds across a rebind. It does not show the
    lock is needed for it, since nothing went wrong without the lock.
  - Adopt against delete: a binding and no checkpoints in 223 of 5000 races
    (4.5%), a state neither serial order produces. The insert saw the checkpoint
    in its snapshot while the delete's `DELETE FROM cairn_run` found no row yet,
    so the delete left behind the binding the adopt then wrote. This is the one
    race that went wrong, and the one the lock is measured to fix.

  All four operations that write a run's binding or rows (bind, rebind, adopt and
  delete) now take the per-run lock, and with it there were no
  anomalies in 25000 races, both serial orders occurring evenly. For rebind the
  lock is therefore there for consistency, not because a race was shown. The
  in-suite race tests are tripwires: removing the lock from `adoptOrphan` failed
  the contract in 4 of 4 runs, and removing it from `rebindRun` in 0 of 3, which
  agrees with the measurement. No operation takes a second lock or calls another
  locked method: each takes the one per-run lock first, in its own transaction on
  its own connection. A 12-fiber test running every operation over three runs
  completes with no error on both stores, and fails (deadlock detected, `Backend`)
  when `bindRun` and `rebindRun` are made to take a second run's lock.

  Verified by the store contract `RunBindingContract` (29 tests, run against both
  stores, the 8-fiber ones on a pool of 16), `GraphBindingSpec` (25),
  `PostgresRunBindingSpec` (8), `GraphVersionSpec` (5), and by breaking the code
  46 ways, 45 caught and one not (the lock removed from `rebindRun`, above): 41
  at first, of which 8 in the in-memory store, 7 in the Postgres store, 5 in
  `Interpreter` (the compare skipped, `Orphaned` treated as `Fresh`, a non-`Same`
  result ignored, the bind after the run, and the compare done before the bind).
  Coverage limits:
  that last one fails only the 200-race two-graphs test, so every single-threaded
  test is blind to a gap between checking and binding, and that in-memory race
  test is the only tripwire for it. On Postgres, bind atomicity rests on the
  8-fiber contract tests and the 3000-race test; there is no interpreter-level
  race against Postgres. The whole suite passes with the guard on, and 30 existing
  tests resume a run through the compare path (checked by refusing every
  `Existing` run).

  The five added later, on `rebindRun`'s compare, were all caught: text only,
  version only and `IS NOT DISTINCT FROM` as `=` in the Postgres store, text only
  and version only in the in-memory store. The version-only one passed the stale
  test as it was first written, which is why that test now has a right-version,
  wrong-text case.

  Cost, one-node run, real Postgres, a container on the same host: the bind adds
  about 3.2 and 3.35 ms on a fresh `RunId` (lock plus an insert that takes effect;
  medians of 3 and then 7 trials, 5.62 against 2.27 ms), and about 4.25 ms on a
  resume (lock, an insert that does nothing, a select; the median of the 7
  per-trial differences, whose medians were 5.52 against 1.25 ms, a difference of
  4.27; the differences ranged 3.77 to 5.48 ms; measured again after the graph
  name and version columns were added, the earlier figure having been 4.45 ms,
  5.62 against 1.17 ms), which is the case the guard exists for. Fifty nodes is
  within noise (cell spread 104 to 156 ms). `Fingerprint.of` itself takes about
  0.4 to 0.55 ms for 50 nodes and 1 to 5 microseconds for one.

  The upgrade path. The guard is on by default. A graph change under an
  in-flight `RunId`, a stored text of another format version, an unreadable one,
  all fail `StoreFailed`, and the supported ways past it are `GraphBinding.rebind`
  (keeps the committed checkpoints, with the position caveat above),
  `GraphBinding.adoptOrphan`, and `store.delete(runId)` (discards the checkpoints
  and re-bills the whole run). So a run suspended on Friday and a deploy before
  Monday's approval is no longer stranded: an operator rebinds it, and the
  dependency that `rebind` land before `Gate` and before any release is met.
  What remains is that someone has to do it, and that a rebind is an assertion:
  nothing checks the new graph against the committed values beyond the decoder
  on replay.

  What the fingerprint cannot see: anything in a closure (`Effect.run`, a prompt,
  the model, `maxTokens`, `join`, `accept`, `when`, `Judge.check`), a
  `Schema.transform` (its `ast` equals the underlying schema's), the output
  class's name (two classes with the same fields fingerprint the same), and a
  nested `Option` (`Option[Option[Int]]` renders as `?int`, identical to
  `Option[Int]`). All four are pinned in `SchemaStrictnessSpec`. For the nested
  `Option` the decoder is a partial backstop, and only on replay: the
  interpreter decodes a committed value with the node's current schema when it
  replays it, so a node that never committed never meets the decoder. Measured:
  a committed `Some(3)` does not decode through `Option[Option[Int]]`, so replay
  fails with `DecodeFailed` for that value, but a committed `None` decodes, so
  for it neither check notices.

  Consequence for `Gate`, recorded now because suspension is built on resume: a
  suspended run cannot survive any change to a node's output type, not even an
  added `Option` field. `Schema.fromDynamic` in zio-schema 1.8.7 rejects every
  record change tried (renamed, retyped, added optional, added required, removed,
  reordered); only an unchanged shape, or a still-present enum case, decodes.
  That is library behaviour, not a cairn guarantee, so `SchemaStrictnessSpec`
  pins the table: an upgrade that relaxes it fails there, and the case against
  fingerprinting every checkpoint (which rests on it) needs revisiting.
- **Fan-out failure mode.** `foreachPar` is fail-fast: one branch failing
  interrupts its siblings, discarding LLM calls already paid for and leaving a
  partially checkpointed fan-out. Safe on resume, not free. The alternative is
  to let all branches finish and collect failures. One call site either way.
- **Spend on a failed node is not recorded anywhere: FIXED (Week 4).** A
  distinct `AttemptRecord` (not a `Checkpoint` — a checkpoint means "final and
  safe to replay," an attempt record means "this much was spent trying," and
  conflating them would let a failed attempt's data get replayed as if it had
  succeeded) is written via `CheckpointStore.recordAttempt` from `effect`'s
  failure branch, best-effort (`.ignore`d — a store hiccup while auditing a
  failure must never mask the real failure). A failed `accept` or `judge` is
  recorded the same way, under its derived key. `listAttempts` reads them back;
  replay logic does not consume them, but a `Budget` counts their cost, through
  `CheckpointStore.costs`. `CheckpointStore` was seven methods then, not four,
  and is twenty now (`bindRun` and `runBinding` came with the graph guard,
  `rebindRun`, `adoptOrphan` and `rebindHistory` with its way past, and eight with
  gates and leases); the README's
  method count and "afternoon" line are kept to match.
- **`Spend` accumulation assumes single-currency pricing: FIXED as a typed
  failure; construction-time validation not possible today.** `Money.+` and
  `Spend.+` return `Either[CurrencyMismatch, _]`, and `Cost.report` is
  `IO[CurrencyMismatch, Unit]`, so a mixed-currency report is a typed failure
  instead of a dead fiber (invariant #3). The node body chooses what a mismatch
  means in its own error type: `Llm.node` maps it to `LlmError.Rejected`; a
  `CurrencyMismatch` in a custom `E` surfaces as `NodeFailed`. On a mismatch the
  accumulator is left unchanged, so the mismatching spend is recorded nowhere,
  not even as an `AttemptRecord`. The budget check compares with
  `Money.compare` and reports `GraphError.BudgetCurrencyMismatch`, tested for a
  EUR ceiling against USD spend (the README's own original pitch) and for spend
  that mixes currencies within one run. `Money.>` still `require`s matching
  currencies and throws, deliberately (see "What wraps the graph at run time");
  nothing calls it. Validating one currency per graph when it is built is not
  possible without a new field on `Node.Effect`, since the graph cannot see a
  node's model. `store-postgres` stores `Money` as `(cost_micros BIGINT,
  currency VARCHAR(3))`, not a fixed-currency column, so a second currency later
  is not a migration.
- **Cost precision: FIXED.** `Money`'s minor unit is a micro-unit (a
  millionth of the currency: a micro-dollar for `"USD"`), not a cent.
  `Model.haiku.cost(TokenCount(2000, 500))` used to truncate to `Money(0,
  USD)`, the same as `(1000, 500)`; both are now exact (`2000*1 + 500*5 =
  4500` and `1000*1 + 500*5 = 3500` micro-dollars) with no division anywhere
  in `Model.cost`. `Model`'s rates changed from cents-per-million-tokens
  (`100, 500` / `300, 1500` / `1500, 7500`) to micro-dollars-per-token (`1,
  5` / `3, 15` / `15, 75`) - the same real prices, exact in the new unit
  because every current rate happens to be a whole number of micro-dollars.
  A smaller fix was checked first and does not work: keep `Money` and the
  column, let `Spend` accumulate fractions, round once at commit. `Llm.node`
  reports once per node and each node commits its own checkpoint, so that is
  the same as rounding per call - for 100 nodes of Haiku 2000/500 the true
  cost was 45 cents and rounding once per node still recorded 0 (half-up) or
  100 (ceiling), because the fraction is lost between checkpoints and a
  sub-cent amount has to be persisted to survive. Round-up-per-call was also
  ruled out: fail-closed, but a 100-token call would record as a full cent,
  overstating tiny calls by up to two orders of magnitude. The chosen fix has
  no such tradeoff for today's price table.

  This was a real, if free, migration: nothing was deployed, so reinterpreting
  every `Money(...)` literal and renaming `cost_cents` to `cost_micros`
  (confirmed against a real Postgres column, not just the SQL string) cost
  nothing. Against a database that already has the old schema, `migrate`'s
  `CREATE TABLE IF NOT EXISTS` would not reinterpret those stored integers
  and it would not backfill anything - it would no-op on a table that already
  exists, and the next `commit` would fail outright with a real Postgres
  error, `column "cost_micros" does not exist` (reproduced against a real
  container: manually created the old `cost_cents` shape, ran the new store
  against it, first commit failed exactly that way). The application would
  stop working, not compute wrong numbers, until someone hand-`ALTER`s or
  drops the table - a harder failure than "wrong data," but a louder and
  safer one.
  Since the schema stamp (its bullet is above), that database is rejected at
  startup with `StoreError.SchemaMismatch(None, 5)`, tested against the old
  `cost_cents` shape, and left untouched. The stamp also rejects every
  database an earlier build created, correct shape included: they have tables
  and no stamp. Drop them; nothing is deployed.

  Not future-proof: exact only because the current four per-token rates
  happen to be whole numbers of micro-dollars. A future model priced at a
  fractional micro-dollar per token would truncate again, one order of
  magnitude smaller than before.
- **`Anthropic`'s transport layer: COVERED against a fake `Client`, not against
  the provider.** `StructuredNodeSpec` stubs `LlmClient` above `decode`, so it
  never reached the status match. `AnthropicTransportSpec` (22 tests) now builds
  a real `Anthropic` over zio-http's in-memory `TestClient` (`zio-http-testkit`
  3.3.3, `Test` scope of `llm` only, no socket) and covers every arm: `401`,
  `403`, `400`, `429`, `500`, `529`, the `UnexpectedStatus` catch-all (`404`,
  `418`), the `200` branch (tool_use payload, text payload, `max_tokens` stop
  reason, missing usage, first-block-wins, non-JSON body, no content array,
  wanted-block mismatch, tool_use without input), the transport-failure
  `Retryable` (a refusing `Driver` behind `ZClient.fromDriver`, with and without
  an exception message), the outgoing headers and forced tool call, and an
  unparseable base URL. Checked by breaking `Anthropic.scala` eight ways (429
  mapping, `>= 500`, `401 | 403`, the wanted block, the version header, usage
  defaults, the transport mapping, its message fallback); each was caught by the
  test written for it. Still uncovered, on purpose: the fixtures are
  hand-written bodies, not captured from the real API, so a change in the
  provider's actual response shape would not be caught; nothing here reaches
  the real endpoint (invariant #4); `Anthropic.layer` (the config-secret
  wiring) has no test. Related but distinct: `Llm.node`'s truncation-detecting
  `mapError` has a `case other => other` fallthrough that is dead code today,
  not defensive code that is merely unexercised — `structured`'s and `text`'s
  `decode` closures only ever produce `Malformed` or succeed, so nothing
  currently reaches that arm. Fine to keep for a future error shape; "correct
  but currently unreachable" is the honest label, not "defensive."
- **`RecordingLlmClient`: built; cost is derived at replay, not stored.**
  `Cost.report` is called by `Llm.node` from `model.cost(response.tokens)`, not
  by any `LlmClient`, so a replayed call reports spend by construction and a
  fixture needs only token counts. It carries no `Money` and no currency, so
  replay cannot introduce a currency mismatch; the currency is whatever
  `Model.cost` returns (`"USD"` today). Consequence, deliberate: a test that
  asserts an exact spend follows the model's price table and changes when a
  `Model` is repriced; a fixture stays valid, since prices are not part of the
  request key. Verified in `RecordingLlmClientSpec` (18 tests): spend
  `Money(1_100_000, "USD")` from 100000/200000 tokens, the fixture text
  containing no `USD`, `cents` or `cost`, and `Money(2_200_000, "USD")` after
  repricing. The budget interpreter that compares that spend to a ceiling is
  built (see "What wraps the graph at run time"), and cost precision is fixed
  (see Open decisions), so a replayed call's spend is exact, the same as a live
  call's.
  Also checked by breaking the recorder nine ways. Eight (call order, the
  exhausted case, prices leaking into the key, starting from an empty fixture,
  `stop_reason`, the version check, `system` missing from the key, and no lock
  around writes) were each caught by a test.
  The ninth, dropping the key's decode round trip, was not caught, because
  that round trip was redundant, so it was removed. The write lock guards
  against two different races, which the runs separated. Without it, writers
  collide on the shared `.tmp` file and a `Files.move` fails loudly: the
  concurrency test failed with that error in 3 of 3 targeted runs. Giving each
  writer its own temp file and still removing the lock exposes the second,
  silent one: a stale snapshot overwrites a fuller fixture, leaving 5 to 9 of
  16 entries. That race is timing-dependent: in 4 of 6 runs the final fixture
  was missing entries and the test failed; in the other 2 the final fixture
  held all 16 and the test correctly passed. The test reads only the final
  file, so a green run means nothing was lost in the end. A stale write that a
  later, fuller write happened to overwrite would not be visible to it. With
  the lock present the spec passed in 6 of 6 (small samples).

  Limits, on purpose: only successful responses are recorded, so a transient
  failure never becomes a fixture; a request matches by its exact text, so a
  prompt with a timestamp or random id will never replay (nodes should keep
  prompts deterministic); numbers match by printed form, so a hand-edited `1.5`
  written as `1.50` no longer matches; one process only (atomic rename, no
  cross-process lock); no streaming. Failures reuse `LlmError.Rejected` rather
  than adding a sixth case for test tooling.
- **`JsonSchema`'s permissive fallback.** Sum types with data-carrying cases,
  `Either`, tuples, and schemas recursing past the first `Lazy` unwrapping all
  render as a permissive `{}` rather than failing derivation. Right while the
  surface is small — a loose schema still produces usable output, where a hard
  failure would block a node that would otherwise work — but it will start
  hiding bugs once someone models a real domain. Revisit whether an
  unsupported construct should instead be a compile-time error.
- **`cairn-store-dbos` positioning.** Dropping it for dependency purity also
  drops the answer to "why not just use Temporal's Java SDK". Not a dependency
  decision, a positioning one — unresolved.
- **`sttp-ai` is a neighbour, not just a dependency declined.** At 0.11.0 it
  ships structured outputs, tool calling, an agent loop, and an
  `agent-testkit` module that overlaps with `cairn-testkit` (built; `RecordingLlmClient`). It
  does no durable checkpointing and no graph, so cairn's differentiator
  (durability + the graph ADT) holds — but that's the argument that needs
  making explicitly if the question ever comes up, not an assumption to leave
  unstated.
- **`Verify`'s judge verdict is not checkpointed: FIXED (Week 4).**
  `Interpreter.checkedJudge` checkpoints the verdict under a path-qualified
  derived id (`"<verifyId>/~judge"`), mirroring `checkedAccept` exactly. A
  crash after a `Verify` node has already passed now replays the verdict on
  resume instead of re-invoking the judge from scratch — verified by the
  updated replay test in `ReplaySpec` (previously asserted `judgeRuns == 2`,
  proving the gap; now asserts `judgeRuns == 1`, proving the fix) and by
  `NestedPathSpec`, which confirms the same qualification works correctly
  when `Verify` sits inside a non-root path handed down from an enclosing
  `FanOut` branch, not just at the graph root.
- **`Verify` has no timeout: FIXED (Week 4).** `Node.Verify` gained an
  additive `timeout: Option[Duration] = None` field — every existing
  `Node.Verify(id, inner, judge)` call site is unaffected by the default. When
  set, `checkedJudge` bounds the judge call with `.timeout(d)` and fails with
  the new `GraphError.JudgeTimedOut(nodeId, timeout)` rather than hanging the
  run; when unset, behavior is unchanged from before. Timeout handling only
  applies on a cache miss — a replayed verdict is instant, so there is nothing
  to bound. Verified with `TestClock` (fork, adjust, join), not real sleeps,
  in `VerifyTimeoutSpec`.
- **`store-postgres`'s migration-lock test is probabilistic; its rate was
  measured, not assumed.** `PostgresStore.migrate` takes
  `pg_advisory_xact_lock` because concurrent `CREATE TABLE IF NOT EXISTS` is
  not race-free in Postgres: without the lock the loser fails with
  `duplicate key value violates unique constraint "pg_type_typname_nsp_index"`
  (a few times `type "cairn_checkpoint" already exists`), surfacing as
  `StoreError.Backend`. Measured 2026-09-21 by deleting the lock line, on one
  machine with `postgres:16-alpine`, small samples: the designed test
  (`many stores starting at once…`, `PostgresCrashRecoverySpec`) failed in 25 of
  25 valid runs when run alone (95% upper bound on its miss rate about 12%) and
  in 7 of 8 inside the whole spec. Every failure was one of those two Postgres
  messages; no other failure mode appeared. With the lock present it passed in
  13 of 13 valid runs alone (95% upper bound ~23%) and the whole spec passed in
  10 of 10 (95% upper bound ~30%): no observed flakiness on either, not a claim
  of zero on either. Those are different measurements (one test, then one
  spec), not one rate, and the spec's wider bound is wider only because n=10 is
  smaller than n=13 — it is the same race observed with less data, not a
  second, independent confirmation of the first result. A second
  effect, not a second bug: the spec's other three tests each open a store on
  the shared database and zio-test runs them in parallel, so they hit the same
  race. With the lock removed the spec had at least two failing tests in all 8
  runs, including the one where the designed test passed. That detection is
  incidental and vanishes if the tests are serialized or given separate
  databases, leaving only the designed test's rate. Runs with no result (4 of
  63: an sbt client stall seen with and without the lock, one earlier silent
  run, and one caused by killing a stalled client) are excluded from every
  count. Tried and abandoned: gating the 8 fibers on one `Promise` so they
  start at the same instant, instead of trusting `foreachPar`'s own
  scheduling. With the lock removed it failed in 15 of 15 runs, no better than
  the ungated test's 25 of 25 — no evidence of a tighter race window. Only
  checked once with the lock present (passed), not enough runs for a bound.
  Not worth a second test measuring the same thing with no demonstrated
  benefit; removed.
- **`Loop.accept` and `Verify.judge` spend: FIXED, with the budget check.** They
  used to run outside any `Cost.ref` scope and hardcode `cost = None` on their
  verdict checkpoint, so an LLM-backed judge's spend would have been silently
  uncounted, and a budget would have been enforced by a check the judge could
  bypass. Both now go through one method, `Interpreter.checkedVerdict`: the
  compute runs under its own `Cost.ref.locally`, the verdict checkpoint carries
  the cost and tokens, a failed attempt is recorded under the derived key, and
  the whole cache-miss branch is inside `Budget.spending`. Tested with an
  `accept` and a `judge` that report spend (counted, and stopping the run), with
  an `accept` that spends then fails (recorded as an attempt), and with a resumed
  over-budget run replaying both verdicts ungated. Dormant in real use until an
  `accept` or `judge` calls a model, but no longer a hole when one does. Not
  covered: a judge that times out after reporting spend, where the spend before
  the interrupt is read back but no test asserts it.
- **`Gate` and suspension: Outcome threaded (a), the gate store built (b), the
  interpreter's `Gate` built (c, steps 1 and 2); the lease, heartbeat,
  `resume`, the stall measurement and the docs pass are built too (c, steps 3 and 4).** `Interpreter`
  returns an internal `Outcome`, `Done(value)` or `Held(at)`, where `at` is a
  `HeldGate(key, segments, attempt, since)` taken from the gate evaluation this run
  read back from the store, never rebuilt from `pendingGates` (which can list rows
  for gates a rebind removed). A `Gate` runs its inner node under its own id, then
  reads the stored evaluation or makes one: `when` is called only when none is
  stored, so never on a replay, and an edit to it between suspend and resume
  changes nothing for a gate already evaluated. `NotRequired` and `Granted` pass
  the output on, `Pending` holds, `Denied` fails with `ApprovalDenied`. A gate
  holds nothing while held: no fiber, thread or lease (invariant #6).
  `runOrSuspend` returns `Left(Suspended)` naming the gates, and `run` fails the
  same condition with `GraphError.AwaitingApproval`. Closed in step 2: the
  `Interpreter.holdAfter` test seam is deleted (a search for it comes back empty),
  the `notYetInterpreted` placeholder is gone, and `HeldPropagationSpec` (10
  tests) runs on real gates.
  - Semantics, pinned in `HeldPropagationSpec` and `GateSpec` (9 tests): a held
    `Seq` left runs nothing after it; a `Loop` body that is held runs no `accept`
    and does not advance the attempt, and a resume iterates again from attempt 0,
    replaying every earlier body and verdict, to the same attempt; a `Verify` inner
    that is held calls no judge; an outer gate is not evaluated while the gate
    inside it holds; a denial inside a `Loop` does not retry the body; a `FanOut`
    with a held branch lets the other branches finish and checkpoint, does not
    join, and reports every held position in branch index order (not completion or
    string order). That last guarantee holds only when no branch fails first: a
    failing branch still wins, and `foreachPar` interrupts its siblings, so a held
    or slow sibling's work is checkpointed only if it finished before the failure.
  - Positions. A gate's key is `path.qualify(gate id)` and its inner node's
    checkpoint is `<gate>/<inner>`, so wrapping an existing node in a `Gate` (or
    unwrapping it) moves its key: it re-runs and re-bills, needs a rebind first
    under the graph guard, and its approval starts over. `PositionDriftSpec` checks
    the gate keys against `Path.walk`, and that a held gate's `segments` are the
    position its `gate` line in the fingerprint carries, through the one renderer
    `Fingerprint.positionText`.
  - Resume overlap. A lease on a resumed run takes a heartbeat; a holder that
    stalls past its lease overlaps the next holder and both can run, and bill, the
    same uncommitted nodes. Writes are write-once per key, so state is not
    corrupted. The longest stall a holder survives before its heartbeat is missed
    was measured (see "Stall measurement" below), and `IdempotencyKey.current` is
    the key to dedupe it with (the known open window); it helps only a caller who passes it through.

  Built in step (b), in `CheckpointStore` (twenty methods now) and both stores:
  - Gate state, `cairn_gate`, primary key `(run, gate position, attempt)`, the
    position being the Path-encoded key checkpoints use. `evaluateGate` is
    write-once and authoritative: the first call stores `Pending` or
    `NotRequired` and every later call returns what is stored whatever `required`
    says, so an edited `when` changes nothing for an evaluation already made. A
    conflicting insert that finds no row afterwards is `StoreError.Backend`, never
    the caller's proposal. `decideGate` is a compare-and-swap from `Pending` with
    an audit row in the same step, and returns a value for a lost race
    (`Decide.AlreadyDecided`, `NoSuchGate`) as `rebindRun` does. `Granted` and
    `Denied` are terminal: recovery from a denial is `delete`, and a denial inside
    a `Loop` does not retry. `decidedBy` is recorded and never verified; the
    guarantee is that the library will not continue without a recorded decision,
    not that an authorised person made it. A CHECK requires `decided_at` and
    `decided_by` for exactly the two decided statuses.
  - Audit, `cairn_gate_decision`: append-only, no foreign key, outlives `delete`
    and is read by nothing that decides. `delete` removes gate state and the
    lease, so an approval given before a delete is not inherited by a restarted
    run (tested).
  - The lease is on the run, `cairn_run_lease`, not a `Resuming` status on a gate
    row: a run can have several gates, and a status left by a crashed holder
    would need expiry to undo anyway. The token comes from one sequence, so it is
    unique and increasing across runs and survives `delete`: a token taken before
    a delete cannot renew a lease taken after it (tested). Expiry uses the store's
    clock (Postgres `clock_timestamp()`, ZIO's `Clock` in memory), never the
    caller's, so `claimRun` and `renewRun` take no instant. `renewRun` extends the
    lease its token names, expired or not, unless someone took it over. `holder`
    is informational: only the token is liveness, and a second claim under the
    same name against an unexpired lease is `Busy` (tested), so two pods
    configured with one default name do not both believe they hold the run.
  - Orphans and zombies. Gate rows count, with checkpoints and attempt records,
    when `bindRun` decides a run is orphaned and `adoptOrphan` decides it can be
    adopted. Without that, a zombie still executing a run an operator deleted
    could evaluate a gate after the delete, leave a `NotRequired` row, and a
    restart under that `RunId` would bind `Fresh` and inherit it, skipping an
    approval its own `when` would require: a fail-open. Now the restart is refused
    (`BindingMissing`) until the run is deleted again, and the second delete
    clears the row. `delete` does not refuse a run whose lease is held: that would
    make recovery wait for an expiry, or forever if a zombie keeps renewing. It
    clears the lease instead, so the zombie's next renewal is `Lost` and it
    should stop; the window is until that renewal plus any node in flight, and
    what it writes in that window is an orphan the second delete removes. Tested
    in the contract, including a 1000-race check that after evaluate against
    delete the run is `Orphaned` exactly when the gate row survived.
  - `CheckpointStore.none` answers `Pending` for a required gate, remembers
    nothing and decides nothing (`NoSuchGate`), so a run that suspends on it can
    never resume; every claim is granted. Pinned in `NoneStoreGateSpec`.
  - Races, real Postgres, one side delayed 1 to 8 ms in two of three runs so both
    orders occur. 5000 each except claim over an expired lease and renew against
    a takeover, which are 1000 because a lease must expire in each. Without a
    lock on any gate or lease operation, 0 anomalies in every pair but one.
    Splits, first order named against second: decide / decide 2537 A-won, 2463
    B-won; claim / claim over a free run 2533 / 2467, over an expired lease 521 /
    479; evaluate / evaluate with different answers 2479 not-required-won, 2521
    required-won; renew / takeover of an expired lease 641 renew-first, 359
    claim-first; decide / delete 3970 decide-first, 1030 delete-first; evaluate /
    delete 3741 evaluate-first, 1259 delete-first; claim / delete 4019
    claim-first, 981 delete-first; renew / delete 4242 renew-first, 758
    delete-first. Decide / claim are independent operations on different tables,
    so no order is defined: all 5000 ended `Decided` and `Acquired`.
  - The exception is evaluate / decide: 699 of 5000 (14%) with 1 to 8 ms of
    jitter returned `AlreadyDecided` for a gate that was still `Pending`, because
    `decideGate`'s `UPDATE` ran before the evaluation committed and its `SELECT`
    after. With less jitter it was 1173 of 5000 (1 ms, 23%) and, with none, 1777,
    1694 and 1750 of 5000 in three runs (34% to 36%); only the 1 ms and 1 to 8 ms
    outputs were saved, the three unjittered counts are from the session. Both
    methods now take the per-run lock, and with it all eleven measurements showed
    0 anomalies, with splits decide / decide 2555 / 2445, decide / delete 2533 /
    2467, claim / claim 2558 / 2442 and 506 / 494, evaluate / delete 2555 / 2445,
    evaluate / evaluate 2472 / 2528, evaluate / decide 2485 / 2515, renew /
    takeover 643 / 357, claim / delete 3915 / 1085, renew / delete 861
    delete-first / 4139. Removing either lock alone fails the contract's
    evaluate-versus-decide test, 3 of 3 runs each.
  - What the zeros bound. Rule of three, 3 divided by the sample of the smaller
    order, since an anomaly that needs that order can only have been seen there.
    Unlocked, 1 to 8 ms jitter: decide / decide 3 / 2463 = 0.12%; claim / claim
    over a free run 3 / 2467 = 0.12%, over an expired lease 3 / 479 = 0.63%;
    evaluate / evaluate 3 / 2479 = 0.12%; renew / takeover 3 / 359 = 0.84%;
    decide / delete 3 / 1030 = 0.29%; evaluate / delete 3 / 1259 = 0.24%; claim /
    delete 3 / 981 = 0.31%; renew / delete 3 / 758 = 0.40%; decide / claim has no
    order, 3 / 5000 = 0.06%. Locked: decide / decide 3 / 2445 = 0.12%; decide /
    delete 3 / 2467 = 0.12%; claim / claim 3 / 2442 = 0.12%, over an expired lease
    3 / 494 = 0.61%; evaluate / delete 3 / 2445 = 0.12%; evaluate / evaluate 3 /
    2472 = 0.12%; evaluate / decide 3 / 2485 = 0.12%; renew / takeover 3 / 357 =
    0.84%; claim / delete 3 / 1085 = 0.28%; renew / delete 3 / 861 = 0.35%.
    Evaluate / delete has no anomaly a final state can show: a gate row after a
    delete is a valid orphan only if the evaluation came second, so its checks are
    on the pre-existing row and the checkpoint. `claimRun`, `renewRun` and
    `releaseRun` take no lock because no pair showed an anomaly without one: no
    lock and no evidence either way, and a lock would cost a round trip per
    heartbeat.
  - Not measured when step (b) was written: a claim racing a gate-bearing
    `Interpreter.run`, and the longest stall a holder survives. Both exist since
    step (c): `OverlapSpec` races two holders, and the stall measurement is below.
  - Cost, one connection, real Postgres, a container on the same host, median of
    7 trials of 300 calls: `claimRun` 2.08 ms (1.94 to 2.51), `renewRun` 1.04
    (0.94 to 1.16), `releaseRun` of a token that matches nothing 0.87,
    `evaluateGate` 2.93 (2.64 to 3.26), `decideGate` 3.79 (3.64 to 4.36),
    `gateState` 1.05. So the first evaluation of a gate in a run, which reads
    `gateState` and then writes `evaluateGate`, is two round trips and about 4 ms,
    and a replay of it is the one read, about 1 ms.
  - Verified by `GateContract` (38 tests, run against both stores), the 12-fiber
    mix test extended to every gate and lease operation (fails with `deadlock
    detected` when `evaluateGate` and `decideGate` are made to take a second run's
    lock), `NoneStoreGateSpec` (3) and `InMemoryLeaseSpec` (2, the expiry
    boundary under `TestClock`). Content mutations beyond the locks: 29 runs, 27
    caught, one uncatchable by construction and one invalid mutation, replaced.
    The same 14 mutations ran once on `PostgresStore` (against
    `PostgresContractSpec`) and once on `InMemoryStore` (against
    `InMemoryContractSpec` and `InMemoryLeaseSpec`), 28 runs, plus one redo on
    Postgres: evaluate overwriting on a second call; decide updating a decided
    row; decide writing no audit row; a stale decide writing one; `delete`
    removing the audit; `delete` keeping gate state; `delete` keeping the lease;
    claim never taking over an expired lease; claim always taking over; the
    expiry comparison off by one; renew ignoring the token; release ignoring the
    token; the token resetting on `delete`; two claims getting one token. All 14
    were caught in memory; on Postgres 12 were caught outright and two were not:
    the expiry comparison, `<` for `<=`, which is uncatchable by construction (a
    real clock cannot land on the boundary, so it rests on the SQL text, while
    its in-memory twin is caught only by `InMemoryLeaseSpec`, the contract
    passing), and the first token reset, `max(token) + 1` over every row, which
    kept increasing whenever another run held a lease, so it was not a reset. The
    redo, a per-run counter, is caught by two tests. The `Gate` case for
    `PositionDriftSpec` is a step (c) dependency, with the fingerprint's `gate`
    line already pinned.
  - Tokens have gaps: `nextval` fires inside the claim's `INSERT` even when the
    upsert is then refused, so a refused claim consumes a number. Only that
    tokens increase matters.
  - Operator procedure after deleting a run that is still executing. A zombie
    can write a gate row (or a checkpoint) after the delete; the restart is then
    refused with `BindingMissing`, and the remedy is to delete the run a second
    time, once the zombie has stopped. Recovery needing two deletes is odd and is
    stated here so nobody finds it by surprise.
  - Decided: `GraphError` gains `AwaitingApproval` (done), `ApprovalDenied` (done,
    added after it) and `RunBusy(runId, holder, expiresAt, mayHavePartlyRun)` (a caller retries it later;
    raised only for gate-bearing graphs), in that order of arrival. `StoreError.LeaseLost` carries a reason,
    `Deleted` (the row was gone while the run held its token, which only a delete
    causes) or `Unconfirmed` (a renewal was not confirmed in time), because an
    operator acts differently on each. `Renewal.Lost(current)` and
    `StoreError.LeaseLost` are built and contract-tested on both stores, with the
    holder named after a takeover and `None` after a delete or release; four
    content mutations on it were each caught. A lease
    lost mid-run is `RunBusy` when `Renewal.Lost` names a current holder, and
    `StoreError.LeaseLost(runId)` when the lease row is gone (a delete) or could
    not be confirmed; the holder is read in the same transaction as the failed
    renewal, never by a probing claim. Defaults: lease 30 s, renewal every L/3, a
    random per-process holder id that is informational, all validated at
    construction.
  - Built in step 3b (core, no store change): `GateDecisions.pending(runId)`
    splits a run's pending rows into `live` (a `gate` line of the bound graph) and
    `stale` (a position the bound graph lacks, such as after a rebind, or a key no
    ordinary position encodes to); `GateDecisions.decide(runId, gate, decision,
    by, reason)` refuses a position that is not a gate line of the bound graph, or
    whose key and segments differ, as `NotAGate`, and an unbound run as
    `RunNotBound`. That check is advisory, on what an operator typed: the
    compare-and-swap on the gate row is the guard, and a rebind between the check
    and the swap can let a decision land for a gate the new graph lacks, which is
    harmless since nothing evaluates the row. `Path.decode` is partial and the
    inverse of `encode` on ordinary keys only: a verdict key (an unescaped `~`)
    and malformed text decode to nothing. `Interpreter.resume` decides, then runs
    `runOrSuspend`: `Decided` runs; the same decision already made, by anyone
    (the audit shows only the first decider), is a retried request and runs; the
    opposite decision, a missing gate, a non-gate or an unbound run is
    `Resumed.NotApplied` and runs nothing. A crash between the decision and the run
    leaves a decided gate that a retry resumes (tested). The root input is not
    stored, so the `RunId` must come from the input's identity. Verified by
    `GateDecisionsSpec` (7), `ResumeSpec` (7), `PathEncodingSpec` (two new tests,
    the round trip over all 1884 ordinary lists) and `LeaseLostSpec` (1), and by
    six content mutations, each caught: `decide` skipping the fingerprint check,
    skipping the key/segments check, `resume` running after an opposite decision,
    not running after a same-decision retry, `pending` treating stale as live, and
    `decode` splitting on an escaped slash. The fingerprint check is caught only by
    the rebind test, since the key/segments check refuses the other fabricated
    positions first.
  - Built in step 3c: a run whose graph has a `Gate` (found by `Path.walk`, not by
    the stored text) takes the run's lease, in this order: bind, claim, run, stop
    the heartbeat, release. The claim and the start of the heartbeat are one
    uninterruptible `acquire`, so an interrupt cannot land between the store
    granting a lease and the run being able to release it (a first version claimed
    outside the acquire and leaked the lease in that window; the test for it
    failed on that code before the fix). A claim that finds the lease held took
    nothing, is modelled as `Left`, and releases nothing. A graph the bind refuses
    never takes a lease; a held run, a failed run and an interrupted run all
    release; a gate-free graph never claims. `RunBusy` is the failure when the
    lease is already held. `RunLease` (validated at construction, ambient through
    `RunLease.within` like `Budget.within`) defaults to a lease of 30 s renewed
    every 10 s, stopping 5 s before the deadline, a random per-process holder name
    that is informational and shared by every user of `RunLease.default` in a
    process, and a release bounded by the renewal interval. The renewal interval
    must be under half the lease, and two renewal rounds must fit before the
    deadline.
  - The fence. Each renewal is stamped with the holder's monotonic clock when it
    is sent, and a renewal confirmed by the store moves the last-confirmed stamp
    to that send time, never to the time the reply came back: the store's expiry
    is at least that stamp plus the lease, so the stamp is a conservative local
    deadline. A fence fiber, independent of the renewals, sends the interrupt at
    `lease - margin` after the last confirmed send whether or not a renewal has
    returned, so a renewal that hangs, or a partition that returns no error at
    all, cannot stop the interrupt being sent. What it bounds is when the
    interrupt is sent, not when the run stops: interruption waits for the node
    that is running, so uninterruptible work runs on to its end (the measurement
    below shows it), and the fence also needs its fiber scheduled. Two consecutive
    store errors stop the run earlier, with `StoreFailed`; that is an earlier stop
    and not the guarantee. The count is consecutive errors: a confirmed renewal
    resets it, and a renewal that gets no answer in time neither counts nor resets
    (error, timeout, error is two). `Lost` with a holder is `RunBusy`; `Lost` with
    none is `StoreError.LeaseLost(Gone)`, because the row alone cannot say whether
    the run was deleted or a takeover finished and released; a fence stop is
    `LeaseLost(Unconfirmed)`. Ticks are `renewEvery` apart however slow a renewal
    is, a renewal is abandoned after `renewEvery` (`disconnect` plus a timeout; an
    uninterruptible call does not stall the tick, tested) and only one is in
    flight at a time, so a hung call holds one connection and not one per tick.
    Observed on hosted runners, since explained (the signal is prompt, the stop is delayed; details and run ids in the CI paragraph under Commands, and the stop-time promise bullet below): in `SaturationSpec`'s yielding test the fence's stop did not take effect before the next node in one run (`39144368230`, `afterRan = 1`, the outcome of the fence removed) and took effect only after the node had finished in another (`39174303938`, `afterRan = 0`); in 7 of 10 runs on each JDK the yielding node was interrupted only when its work ended. Do not read the fence as a promise of when the run stops on a loaded host; it promises the signal.
  - Limits, stated. The fence assumes the holder's monotonic clock and the store's
    tick at the same rate; on Linux `nanoTime` may not count a host suspend, so
    after one the holder cannot see the gap and only its next renewal reveals the
    loss. A JDBC call under `attemptBlocking` is not interrupted, so a commit
    already in flight completes (write-once makes that safe) and bounds how fast a
    run stops. The claim is itself uninterruptible, so it is bounded explicitly:
    see "The claim is bounded" below. The heartbeat runs on an executor of its
    own (see "The heartbeat executor" below), so a node that does CPU work without
    yielding no longer starves the renewals; it still cannot be stopped by the
    fence until it yields. A process that is paused whole (a GC or VM freeze) may
    commit once after its lease expired, before its fence fiber runs. An
    interrupted in-flight node is re-run, and billed again, by the next holder;
    the tokens are paid either way. `IdempotencyKey.current` is the mitigation,
    for callers who pass it through. The 30 s
    default is an inference, not a measurement: the stall measurement used a 500
    ms lease with the same ratios (renewal at a third, margin at a sixth), and
    even there a healthy run was stopped in 1 of 14 trials across the two
    corrected runs (2 of 7 in the discarded one), so a short lease is within
    scheduling noise on the machine used. The ratios scale; nothing was run at 30
    s.
  - What an overlap can and cannot do. Checkpoint writes do not carry the lease
    token, so a stale holder's writes are not rejected as stale; they are stopped
    only by write-once. Whichever holder commits a node first wins, the other's
    commit fails with `AlreadyCommitted`, and that run abandons without running
    anything after the contested node (`OverlapSpec` races two holders of one run
    and checks all of that, and fails if the loser carries on with its own value).
    So an overlap cannot corrupt what is stored: a gate evaluation is write-once
    and a decision is a compare-and-swap too. What it can do is run a node's
    external effect twice and bill it twice, for the nodes both holders reached
    before one of them committed: the known open window, with a caller-derived key
    as its only mitigation (cairn provides none), and a real hazard for any node with a side effect. The
    stall measurement bounds how long an overlap lasts (112 ms at most for a 200
    ms uninterruptible node, with a 500 ms lease); it does not make an overlap
    impossible.
  - The lease pool. Claim, renew and release use their own connection pool
    (`PostgresConfig.leasePoolSize`, default 4, refused below 1, one idle
    connection kept), so node commits queueing on a busy main pool cannot starve a
    heartbeat into a false stop. `delete` runs on the main pool; a renewal racing
    it waits on the lease row's lock and then reads `Lost`, so both orders are
    valid. Size it to the number of gate-bearing runs a process executes at once:
    a renewal that cannot get a connection inside the fence is an `Unconfirmed`
    stop. Proved by holding every main connection hostage on an advisory lock,
    waiting on the database until two backends are queued, showing a plain read
    cannot get a connection, and requiring claim, renew and release to complete.
    Operating note: every store now opens two pools, so a process holds up to
    `maxPoolSize + leasePoolSize` connections (default 10 + 4 = 14) where it held
    `maxPoolSize` before, and a fleet's total grows by that much per process;
    against a server's `max_connections` that is the number to recompute. This is
    what caused `too many clients already` in the tests: the migration-race test
    (eight stores at once) hit it until it used small pools.
  - `renewRun` is an `UPDATE` in autocommit on the lease connection, with the
    follow-up read of the current holder on the same connection when it matches
    nothing. A transaction around it tripled the cost, 1.04 to 2.81 ms, and bought
    nothing, since under `READ COMMITTED` the follow-up read has its own snapshot
    either way (an earlier version of this text said "the same transaction"; it
    was neither needed nor true of the guarantee). Measured after the change on
    real Postgres, one connection, median of 7 trials of 300 calls: 1.07 ms (0.98
    to 1.22) and, in a second run, 1.26 ms (1.15 to 1.46).
  - Shutdown. The heartbeat is stopped and joined before the lease is released,
    and the release has its own timeout with its failure ignored, since expiry
    covers a lost release. The release phase of `acquireRelease` is
    uninterruptible, where `ZIO#timeout` waits out its own sleep, so the bound is
    two daemons racing to complete a promise. A renewal still in flight when the
    run ends cannot turn the finished run into a failure (tested; the structure
    guarantees it, since the signal is only read while the body runs).
  - `resume` after a recorded decision. If another process holds the lease the
    caller gets `Resumed.DecidedButBusy(holder, expiresAt, mayHavePartlyRun)` as a
    value, not a failure, because a failure reads like a refusal and a webhook
    handler might retry it with the opposite decision. `mayHavePartlyRun` is false
    when the lease was already held at the claim, so nothing ran, and true when
    this call took the lease and lost it to a takeover mid-run, after nodes ran;
    their checkpoints are committed and the next holder replays them. The decision
    stands; retrying the same call later proceeds.
  - What `resume` reports, for a caller. `Interpreter.resume` has an error channel
    and a value channel. The error channel, `GraphError[Nothing]`, means the *decide
    step* failed (a store error, say), so the decision may or may not be recorded; a
    caller retries the same call. Everything after a recorded decision is a value:
    `Ran` (finished, or held at the next gate), `DecidedButBusy` (another holder has
    the run), `DecidedButFailed(error)` (the run failed for any reason a run fails,
    `ApprovalDenied` after a denial included); a refused decision is `NotApplied`. The decision is recorded BEFORE the run
    starts, so it stays recorded when the run is then refused (a version or graph mismatch, `ClaimsAcceptanceSpec`
    P21-P23): `DecidedButFailed` never means nothing happened, and the retry after the right version or a `rebind`
    proceeds with it. `DecidedButFailed(ApprovalDenied)` is
    the normal terminal outcome of a `Deny` and is not retried (`ClaimsAcceptanceSpec` P18-P19: a later `Grant` is
    `NotApplied`).
    The two decided-but-not-done cases are never answered with the opposite
    decision, because a failure reads like a refusal. Retrying the same call
    proceeds from the checkpoints in every case. `runOrSuspend` callers see no
    `Resumed`; a bare `RunBusy` there has one of two origins, told apart by
    `mayHavePartlyRun`: false, the lease was already held when this call tried to
    claim it, nothing ran; true, this call held the lease and lost it to a
    takeover, nodes ran and an in-flight one is re-run, and re-billed, by the next
    holder. Wrapping was decided against: `DecidedButFailed` carries the
    `GraphError[E]` as is, and no second error type exists.
  - The claim is bounded. The claim runs inside the uninterruptible acquire, so a
    claim that hangs (a stalled server, a dropped connection) would have hung the
    run and everything above it, uninterruptibly. It now runs in a daemon, raced
    against an interruptible timer of `RunLease.claimTimeout` (default the renewal
    interval, the same shape as the release bound); on timeout the run fails with
    `StoreFailed(StoreError.Backend("the lease claim did not return within N ms"))`
    and takes nothing. A claim that lands after the caller gave up took a lease
    nobody holds a token for: the daemon releases it, and expiry covers a lost
    release. The lease pool also has a JDBC `socketTimeout`
    (`PostgresConfig.leaseSocketTimeoutSeconds`, default 20, refused below 1), so the
    abandoned call frees its connection instead of holding it. The two bounds
    are different and the order matters: the default `claimTimeout` is the renewal
    interval, 10 s, and the socket timeout is 20 s, so a claim that times out at
    10 s leaves its daemon holding a lease-pool connection for up to 10 s more,
    until the socket gives up. With the default pool of 4, four such hung claims
    in that window occupy every lease connection, and a heartbeat that needs one
    waits (an `Unconfirmed` stop if it waits past the fence). Raising
    `claimTimeout` past the socket timeout would make the claim bound meaningless;
    `RunLease.of` refuses a `claimTimeout` at or above the lease; the claim timeout and
    the socket timeout are not validated against each other. Tested against a paused
    container (`docker pause`) and with mutations on the timeout, the late
    release, the socket timeout and its validation.
  - The heartbeat executor. The renewal loop and the fence run on two daemon threads
    of their own (`RunLeasing.heartbeatExecutor`), because a node whose CPU work does
    not yield can occupy every thread of ZIO's default executor, and the noise run
    that burned every core on it starved the measuring fibers for 48 minutes. With
    the renewals queued behind the node, a healthy run loses its lease. Evidence
    (`SaturationSpec`, real clock, 4 cores, lease 900 ms renewed every 250 ms, a node
    of 4 burners x 40 slices of 50 ms = 2 s, a claimer polling every 20 ms from its
    own thread): a healthy run completes and the claimer never gets the lease; with
    the beat and fence back on the default executor the same test fails (3 runs
    clean with the executor, the mutation caught; moving only the beat back is also
    caught). The beat's placement is demonstrated by that test, and the fence's by the signal-timing assertions
    (the seam bullet below: moved back to the default executor, the non-yielding test fails in 4 of 4 runs). The race's waiting
    side was tried on the heartbeat executor on hosted runners: it wakes at once (0 to 1 ms after the signal in 19 of 20 attempts,
    against 5 to 1209 ms for the control) and the node is still stopped late, so that placement brings nothing
    (CI paragraph, race-placement series). The failing assertion with the beat and fence on the default
    executor is the healthy run's result, `Left(StoreFailed(LeaseLost(Unconfirmed)))`
    instead of `Right`; the claimer did not need to take the lease for it to fail.
    Two threads serve every leased run in the JVM, on the assumption that a tick is a
    clock read and a call into the store, and that a JDBC store makes its call on the
    blocking pool. What the
    executor does NOT do, measured with renewals hung (lease 1200 ms, margin 400 ms,
    so the fence is due about 800 ms after the claim; 25 runs, real clock): a node
    that yields between its 50 ms slices was interrupted at a median of 973 ms
    (range 930 to 1272), that is about 170 ms after the fence's deadline (range 125
    to 467), and the run returned within about 5 ms of that. The store's expiry is
    1200 ms after the claim, so one run in 25 (1272 ms) was interrupted after the
    lease had expired. These are laptop figures: on a hosted 2-core runner the same node was most often interrupted only
    when its work ended (CI paragraph under Commands). A first version of the test, with a margin of 200 ms,
    asserted that the run returned before the claimer got the lease. That
    assertion measured nothing: a stopped holder releases its lease and the claimer
    then takes it, so "returned before claimed" holds by construction. The overlap
    that counts is a claim that lands before the holder's release, and only the
    non-yielding case shows one. With that version, in 17 completed runs, one run
    was interrupted at 1305 ms against an expiry near 1205 and failed it; three more
    runs of the 20 gave no result (an sbt client stall, as noted elsewhere). The tests
    now assert the fence's signal timing and the outcomes the code allows, not the stop (the seam bullet below), and
    print the timings. A node that never yields was interrupted when
    its 2 s of work ended (on hosted JDK 17 not always: the node can end without having seen the interrupt, and the run
    then either still stops before the next node or goes on to it and finishes (seen once in seven attempts); the test asserts the
    takeover came before the holder returned and that the outcome is one of those two, not that the stop landed), at 2011 to 2026 ms, 25 runs: the claimer, polling from its
    own thread, took the lease at about 1203 to 1217 ms, an overlap of 787 to 1141
    ms (and 2503 ms in one earlier run). That is the limit. For a node that does yield, the stop is
    observed and not tested: nothing in the suite asserts that it stops before expiry,
    because under saturation the lateness is noisy (a timing assertion broke 1 run in
    17 and was removed). The observation is kept out of the suite in
    `measurements/SaturationTiming.scala`, 100 runs at margin 400 ms
    (`measurements/results/saturation-timing.txt`): the interrupt came 107 to 568 ms
    after the fence's deadline (median 147, 90th percentile 198), and 1 run in 100 came
    after the lease had expired (with 1 in 25 earlier): a measured counterexample at
    that margin, with a node that yields every 50 ms. The delay is not the yield
    interval; it is the yield interval plus the scheduling delay on a saturated
    default executor, which the node's author cannot control. The rule: the margin
    must exceed the node's longest gap between yield points plus the scheduling delay
    under the host's worst load. The default margin of L/6 (5 s) is about ten times
    the worst lateness seen here, which is a judgement from one machine and one load
    shape, with the same standing as the 3 s floor, not a bound. The three runs of
    the first 20 that gave no result (an sbt client stall) are excluded from every
    count above, not counted as passes. The healthy-run test alone, run 20 times
    (with the poller): 19 passed and 1 gave no result (excluded); an earlier attempt
    ran two loops at once, which loads the machine, and was discarded. A
    CPU-bound node that does not yield runs past a takeover whatever executor the
    fence is on, so the overlap bound of the stall measurement holds only for nodes
    that yield (or block interruptibly); an uninterruptible or non-yielding node
    extends it by its remaining work, as the 200 ms uninterruptible node did. Cost
    with no load, one JVM, `InMemoryStore`, 1000 trivial leased runs per trial, 5
    trials after a warm-up, two measurements per tree
    (`measurements/LeaseOverhead.scala`): 0.820 and 0.852 ms per run with the
    dedicated executor, 0.678 and 0.748 ms with the heartbeat on the caller's: about
    0.1 ms more per leased run, within the spread of two measurements. Claim and
    release daemons stay on the caller's executor: the claim happens before the
    work, and the release after it.
  - The stop-time promise: DECIDED (2026-10-21). cairn promises the signal, not the stop: the fence completes its signal at
    `lease - margin` after the last confirmed renewal was sent, and that is what the tests assert (the seam, next bullet). When the
    node stops depends on waking fibers on the default executor and is not promised. A run reported as `Unconfirmed` may have
    started a node after the lease expired (run 39343719621), so protection against that node's side effect
    running twice has to come from the caller, who passes `IdempotencyKey.current` to the provider
    (the known open window). The user-facing rule (README, `RunLease` comment): keep CPU slices below the margin divided by 64,
    or run CPU-bound work off the default executor; LLM nodes are IO-bound and do not normally hit this. Status of the 64:
    derived from ZIO 2.1.26's bytecode and checked on a laptop, not measured on hosted runners, and a ZIO upgrade can change it.
    Rejected, with the evidence: a hard limit where the caller abandons a node that outlives the lease. Variant B abandoned the
    node (never interrupted in 10 of 20 attempts) and the caller still returned at 1267 to 2011 ms, because the caller is itself a
    default-executor fiber woken from outside; the abandoned node keeps burning CPU and acting, and it would need a new public
    error. Not built, by decision: a library helper that moves a node's CPU work to the blocking pool (new public API). Caveat of
    the user-side remedy: `attemptBlocking` uses a large pool that on a real deployment may compete with JDBC on the same pool,
    which the lease pool avoids. The evidence for the remedy is laptop-only: the oversubscribed test with its slices on the
    blocking pool passed in 5 of 5 runs, every trial interrupted at 832 to 1001 ms. Open, not established: a hosted run of that
    test, and a hosted run with a slice other than 50 ms.
  - The signal-timing seam: BUILT (2026-10-21). `LeaseProbe` (`core`, `private[cairn]`): an ambient `FiberRef` observer set with
    `LeaseProbe.within`, captured once in `Heartbeat.start`, called by the fence's own branch after `signal.succeed` has
    returned, with the promise's completion state read from the promise (so a `fire` that does nothing is caught). Observers must
    not block: they run on a heartbeat thread. `SaturationSpec` asserts, for the yielding node, the non-yielding node and a
    3 x cores oversubscribed case (2 trials, cut from 5 on 2026-10-21, see the isolation bullet), that the fence signalled exactly once 790 to 950 ms after the claim, and that the
    outcome is one the code allows (`Unconfirmed`, with or without the next node having started, or ran on to its end); the stop
    timing is printed, not asserted. The window: 470 hosted oversubscribed trials had fires at 800 to 804 ms and signals at 800
    to 805; 15 local runs with 6 and 12 burners, 800 to 809 ms. `LeaseProbeVisibilitySpec` (package `outside`, using `typeCheck`)
    fails if `LeaseProbe` becomes visible outside `cairn`, with a public member as the control. Mutations, each run against
    `SaturationSpec` at 2 processors: fence never fires (branch unreachable), 3 tests fail; fence at `lease` instead of
    `lease - margin`, 3 fail (fires at 1200 to 1204 ms); `fire` doing nothing, 3 fail; fence moved back to the default executor:
    the non-yielding test failed in 4 of 4 runs (the fence fired at 2001 to 2002 ms, when the burners ended) and the oversubscribed
    test in 3 of 4 (fires at 953, 2755 and 3003 ms in some trials), the yielding test passed in 4 of 4. So the fence's placement
    on the heartbeat executor is now demonstrated, by the non-yielding test every time and by the oversubscribed test in 3 of 4
    runs. Local stability of the new assertions: 15 of 15 unmutated runs passed (10 at 2 processors, 5 at the default 4 cores).
    With the oversubscribed test cut to 2 trials, the placement mutation was caught in 8 of 8 runs: the non-yielding test failed
    every time, the oversubscribed test in 5 of 8 (late fires at 945 to 3007 ms in one trial of five runs); with 5 trials it caught
    it in 3 of 4. The oversubscribed test alone lost detection power (its per-run catch is about 60% with 2 trials); the mutation as a
    whole is still caught every time because of the non-yielding test.
  - Test isolation: BUILT (2026-10-21). The seam's first CI run (`39604334041`, JDK 17) failed two `LeaseRunSpec` tests with
    "Timeout of 20 s exceeded", not the fence: the new oversubscribed test had added about 11 s of default-executor saturation (the
    storeMemory group went from 8.9 and 9.7 s to 19 to 23 s) and zio-test runs the specs of one module concurrently in one JVM
    (probe: two 5 s sleeping specs started in the same millisecond and the module took 5.3 s). Locally at 2 processors, 6 runs each:
    the seam commit failed once, a `LeaseRunSpec` 20 s timeout; the commit before it failed in 4 of 6 runs in one batch (assertion
    not read) and 2 of 6 in another, both `t.interrupted.isDefined` of the old yielding test. Different failure, different cause: the
    two rates do not rank the commits. What `testFast` runs: a `;`-separated alias, so modules run one after another; only the specs
    inside one module's JVM overlap, and `Test / parallelExecution` (true here) does not control zio-test's own concurrency.
    `SaturationSpec` has `TestAspect.sequential`, so its four tests, the oversubscribed one included, do not overlap each other.
    The change is in `build.sbt`: `SaturationSpec` is a forked test group of its own and `Global / concurrentRestrictions +=
    Tags.limit(Tags.ForkedTestGroup, 1)` runs forked groups one at a time (the groups ran in both orders). The `testFast` alias and
    `ci.yml` are unchanged. Side effect, not measured: that restriction is global, so the forked test groups of different modules no
    longer run concurrently in `testAll` either, which lengthens its wall time. Measured on the laptop at 2 processors, full
    storeMemory group: with the grouping, 0 of 10 runs failed, 14 to 19 s in total (saturation group 10.8 to 15 s, the rest 3.2 to
    3.9 s); with the oversubscribed test then cut to 2 trials, 0 of 10, 10 to 14 s (saturation 7.8 to 9.4 s). Ten clean runs bound
    the failure rate at about 30% (rule of three): 0 of 10 is an observation, not a fix, and nothing here is called fixed until
    the hosted runs are in. Which of the two changes removed the timeouts is not established: each was measured on its own,
    0 of 10, against a baseline of 1 failure in 6, and those samples cannot tell them apart or tell either from no effect. Untested
    until the hosted runs: the timing on hosted runners, where the `LeaseRunSpec` timeouts came from a group time near 20 s;
    the hosted storeMemory group times are to be read against about 9 s before the seam and 19 to 23 s with it.
    Hosted so far, one executing run: the push run `39614632507` (3f31322) passed on both JDKs; storeMemory took 14.9 s on JDK 17
    (saturation group 10.8 s, the rest 4.1 s) and 13.7 s on JDK 21 (9.8 s and 3.9 s); the oversubscribed test's two trials fired at
    800 ms, with the nodes interrupted at 1959 to 2757 ms (JDK 17) and 908 to 2860 ms (JDK 21). The five manual runs after it
    (`39615295220`, `39617597950`, `39618066126`, `39618380095`, `39618611205`) were green on both JDKs and executed none of the
    storeMemory tests: sbt's disk cache returned the push run's passing results (`Passed: Total 0`, only the 3 `ClaimsExampleSpec`
    tests ran). The cache entries are immutable per key, the key hashes the build files, so after a build change the first run
    executes and saves, and later runs on identical inputs reuse it (`gh cache list`: the new `diskcache` keys were created by the
    push run). A green manual re-run on an unchanged commit therefore proves nothing about a timing test. The `all` run
    `39622402866` took 2 m 25 s against 3 m 56 s to 4 m 40 s before, but only storePostgres (229 tests, 1 m 7 s) and the examples
    (18 tests, 11.9 s; kill gap 2806 ms, pending-kill resume 38 ms) executed, so it says nothing about the cost of running the
    forked groups one at a time.
    Fresh hosted runs, 2026-10-21 (`workflow_dispatch` with `fresh=true`, which turns off `setup-sbt`'s `disk-cache` input so every
    test executes; verified by real counts per module in the log, not `Passed: Total 0`): five runs at `bfaf6fa`, `39625572984`,
    `39626109459`, `39627058906`, `39627702076`, `39628578080`, ten job attempts, all green, no failing test and no `LeaseRunSpec`
    timeout. storeMemory group time per attempt, JDK 17: 11.8, 12.3, 15.5, 14.6, 14.7 s (saturation group 8.0 to 11.6 s, the rest
    2.7 to 4.3 s); JDK 21: 14.0, 14.0, 13.7, 12.7, 12.8 s (saturation 9.0 to 10.9 s, the rest 3.2 to 3.7 s); against about 9 s
    before the seam and 19 to 23 s with it. With the push run at `3f31322` (two executing attempts, also green), that is 12 executing
    attempts after the change with no failure, against 1 failed in 4 executing attempts on the regressed commit; 0 of 12 against
    1 of 4 is not a significant difference (one-sided exact p of 0.25), so this shows the timeouts did not recur in 12 attempts and
    does not show they are gone. A fresh `all` run, `39629113385` (testAll job 4 m 43 s, against 3 m 56 s, 4 m 05 s and
    4 m 40 s before the global `Tags.limit`): everything executed (storePostgres 229 tests in 1 m 19 s, storeMemory 142 + 4, examples
    21; kill gap 2701 ms, pending-kill resume 48 ms). Three more fresh `all` runs
    (`39699967877`, `39700486862`, `39700885601`, 2026-10-22, all green, everything executed) took 4 m 41 s, 3 m 49 s and 3 m 44 s.
    With the first, four samples with the limit: 4 m 43 s, 4 m 41 s, 3 m 49 s, 3 m 44 s, mean 4 m 14 s; three samples before it
    (4 m 05 s, 3 m 56 s, 4 m 40 s), mean 4 m 14 s. The means agree to the second and the ranges overlap, so the global restriction
    is not shown to cost anything measurable on a hosted runner and is left global (seven samples in all; they could hide a
    difference of tens of seconds). A manual run on an unchanged commit executes no passing test unless `fresh=true` is set. That
    switch was checked in the logs, not assumed: in a normal run the `setup-sbt` disk-cache key is restored (and reported as a
    primary-key hit when the run ends); in the fresh runs the input reads `disk-cache: false` and neither a disk-cache restore nor a
    save appears, while the runner and `setup-java` caches are restored as before (JDK 21 jobs of `39625572984` and `39629113385`
    against `39699596050`).
  - The idempotency key: BUILT (2026-10-24). `IdempotencyKey` and `IdempotencyKey.current` are public (`current` is an `Option`,
    `None` outside a run); the setter `IdempotencyKey.within`, the `FiberRef` and `derive` are `private[cairn]` and the constructor is
    closed (`IdempotencyKeyVisibilitySpec`, outside package `cairn`, with `current` and the type as the compiling control). The key
    is `cairn1-` plus the SHA-256 of an injective, length-prefixed encoding of `(runId, store key, attempt)`; the store key is the
    qualified checkpoint key (a verdict key for an `accept` or `judge`), so nodes sharing a literal id at different positions get
    different keys. It is set with `locally` around an `Effect` body on a cache miss and around an `accept` or `judge` computation
    (`Interpreter.effect`, `checkedVerdict`); a replay runs no user code and sets nothing. The format is a stability promise,
    documented on the type: a change needs a new version prefix, since a provider reads new keys as new requests. Tests:
    `IdempotencyKeyDerivationSpec` (`core`, 5: four literals computed by an independent Python implementation of the encoding,
    and injectivity over 300 triples), `IdempotencyKeySpec` (`storeMemory`, 10: crash and resume in process, per attempt, per
    position with every node sharing a literal id, per run, two holders, none outside a run, none left after success, failure,
    `FanOut` and interruption, `accept` and `judge` keys, replay), `IdempotencyKeyVisibilitySpec` (5) and
    `ClaimsAcceptanceSpec` P35: a child JVM prints the key its body sees and is SIGKILLed, and the survivor in another JVM sees
    the same key (10 of 10 local rounds, `KEYKILL rounds=10 equal=10`, 59 s; on the hosted runner one round only,
    `KEYKILL rounds=1 equal=1`). Mutations, each run against the new specs: the attempt dropped from the derivation is caught by
    "a different key per attempt of a Loop body" (and by the literals and injectivity tests); the plain node id in place of the
    store key, by the position test; the `RunId` dropped, by the per-run test (and the literals and injectivity tests); `set` in
    place of `locally`, by three leak tests; restore on success only, by two leak tests (the failure and interruption ones);
    `current` returning a key outside a run, by four tests including "none outside a run". **An equivalent mutant, not a gap in
    the tests:** the ref set on replay, scoped like the real code (`locally` around the decode in the cache-hit branch of
    `Interpreter.effect`), survives, and every test passes (`testFast` green; `storeMemory` 4 + 157 of 161). The reason: both
    cache-hit branches (`effect` and `checkedVerdict`) run only schema decoders and no user code; an `accept` or `judge` closure
    runs only on a miss, under its own `within`; `Gate.when` is a pure function called after the inner node returns, outside any
    `within`; so nothing can read `current` while it is set on a replay, unless user code reads the ref outside ZIO's effect
    system (an `Unsafe.run` from `when`). The unscoped variant (set on replay, never restored) is caught by the replay test's
    assertion that nothing is left set, an assertion written for that variant before it was run, so catching it is not an
    independent finding. Deviations from the predictions: the crash test stands in a node that records its key and fails once for
    a store that fails the commit once (the same state, no checkpoint and a re-run body; P35 covers the real crash), and the
    position test first expected 6 keys for 5 effects, a counting error in the test. Hosted fresh run `40115213244`
    (`fresh=true`, `all=true`, 2026-10-24): green on JDK 17, JDK 21 and the Docker job; storeMemory took 15.2 s (JDK 17), 12.7 s
    (JDK 21) and 12.5 s (Docker job), against 11.8 to 15.5 s before; the `all` job about 3 m 35 s. Not covered, and stated: a
    provider that ignores keys; a key the provider has forgotten after a long suspension; `store.delete(runId)` followed by a
    restart under the same `RunId` reproduces the same keys by design; a `rebind` that moves a node moves its key; the Stripe
    figures in the design note (255 characters, about a day) are from memory.
  - The lease floor, a stopgap. `RunLease.of` refuses a lease under
    `RunLease.MinLease` (3 s) unless `allowShortLease = true`. Basis
    (`measurements/results/noise-and-decomposition.txt`, 300 samples per line,
    loopback `postgres:16-alpine`, 4 cores). Tick lateness of a 167 ms sleep, maximum
    over each run: idle 22.1, 50.6, 6.6 and 8.1 ms in four runs. `renewRun` round
    trip, idle, maximum: 36.5, 307.9, 11.0 and 32.8 ms. The two idle maxima that
    drove the floor, 50.6 and 307.9, came from the same run; the other three runs
    are an order of magnitude lower, so the maxima are noise-floor events of a
    shared laptop and not bounds. Load, and what it did and did not test. The first
    loaded run (max lateness 5.7 ms, round trip 230.4 ms) burned CPU with
    `attemptBlockingInterrupt`, which runs on the blocking pool, while the
    heartbeat's ticks run on the default executor: it never competed with them, and
    "load did not worsen tick lateness" was a statement about a load that did not
    touch the thing measured. Redone with the burn on the default executor (a
    `ZIO.succeed` spin of 50 ms slices, 8 committing fibers): with 3 burners on 4
    cores, lateness p99 10.2 and max 56.9 ms, round trip p99 39.4 and max 134.0 ms
    (idle in that run: 8.1 and 32.8); with 4 burners on 4 cores the measuring
    fibers were starved as well and the loaded condition had not finished after 48
    minutes, so it was killed. That last case is the documented limit (a saturated
    default executor starves the heartbeat, which would read as `Unconfirmed`): the
    starvation of the measuring fibers was observed, `SaturationSpec` shows
    the stop: with the beat and fence on the default executor, a healthy leased run
    under 4 burners on 4 cores fails with `StoreFailed(LeaseLost(Unconfirmed))`. The floor: the renewal interval is a third of the
    lease and a renewal is abandoned after it, so a 3 s lease gives 1 s against the
    largest round trip seen, 307.9 ms (3.2 times), and a 500 ms margin against the
    largest lateness seen, 56.9 ms (8.8 times). Those ratios are a judgement and not
    a derivation; nothing proves 3 s is safe on another machine, under a worse load,
    or against a remote database, whose own round trip is not in these numbers.
  - Deploy consequence. A bump of `Fingerprint.Version` makes every suspended run
    undecidable: `GateDecisions.decide` and `pending` fail with
    `GraphMismatch(FormatChanged)` until the run is rebound, consistent with the
    guard's policy for any stored text of another version.
  - Verified. Counts, taken with `sbt "<module>/testOnly cairn.*"` (the plain `test` task
    printed one summary line here that was not the module's total and is not used).
    On 2026-10-24 (fresh hosted run `40115213244`), 0 failed in each: core 76, llm 66, storeMemory 161
    (4 + 157), storeDbos 1, testkit 18, examples 22 (19 acceptance, 3 offline), storePostgres 229. Counts elsewhere in
    this file were true when written and are not kept current: take them from `sbt "<module>/testOnly cairn.*"`. By
    commit, measured by running each: storeMemory 132 at `81f3410`, 133 at
    `6829562` (`OverlapSpec` 1, commit `57b297e`), 137 before `ecc4318`, 139 at
    `a5eaca3`, 142 with `SaturationSpec` (3). core 68 and storePostgres 227 are the figures reported at `81f3410`, not
    re-run there. Itemised, from the last reported figures: core +3, all in
    `RunLeaseSpec` (5 to 8): the claim-timeout validation (a non-positive timeout is
    refused, the default is the renewal interval), the lease floor, and a claim
    timeout at or above the lease being refused. storeMemory 133 to 139 (+6): `LeaseRunSpec`
    22 to 24, the two claim-bound tests ("a claim that never returns..." and "a
    claim that lands after the timeout..."); `ResumeSpec` 9 to 11: "a failure after
    the decision is recorded comes back as a value, and the decision stands" and "a
    failure of the decision step itself stays in the error channel: it may not be
    recorded"; `ReadmeApiSpec` 0 to 2 (the
    README snippet and its tie to `README.md`). storePostgres 227 to 229 (+2),
    both in `PostgresLeasePoolSpec` (4 to 6): the stalled-server socket-timeout
    test and the socket-timeout validation. The earlier 107 baseline for
    storeMemory is from before the lease work (`LeaseRunSpec` 22 and its
    siblings); the older 132 and 133 above are the totals at those commits.
    Thirty-one content mutations, each caught, then six more on the claim bound and
    the lease pool's socket timeout and two on the lease floor, each caught (the
    claim-bound ones are those listed in its bullet). Against `LeaseRunSpec` and
    `ResumeSpec` (25): lease not taken; a gate-free graph leased; lease never
    released; released only on success; heartbeat never renewing; `Lost` ignored
    with a holder; `Lost` ignored with none; fence removed; fence at the lease and
    not lease minus margin; fence stamping the reply and not the send; no
    one-in-flight rule; one failure stopping the run; three needed; release before
    the heartbeat stops; cadence stretched by slow renewals; the heartbeat started
    before bind; `DecidedButBusy` turned back into a failure; the claim moved back
    outside the acquire; release called when the claim found `Busy`; the tick
    waiting on the renewal (no timeout on the join); a no-answer renewal resetting
    the failure count; `DecidedButBusy` always saying nothing ran; always saying
    something may have; the heartbeat not stopped at the end; the run waiting for
    the heartbeat's verdict after the body ends. Against `PostgresLeasePoolSpec`
    (5): claim, renew and release each routed to the main pool; the pool size not
    validated; the heartbeat never renewing, against real Postgres. Against
    `OverlapSpec` (1): the loser carrying on with its own value after losing the
    commit. Standing of one test: the late-renewal test ("a renewal still in
    flight when the run ends cannot turn the finished run into a failure") was
    added without a mutation and now fails under two, not stopping the heartbeat
    and making the run wait for the heartbeat's verdict. The first is the
    discriminating one and is caught only through its `renewals == 1` assertion,
    shared with the "no renewal is sent once the run has ended" test; the second
    breaks 17 tests by hanging, so it attributes nothing. Its first assertion,
    that the run returns `Right`, is structural (the heartbeat's signal is only
    read while the body runs) and no mutation I could write fails it alone. Bugs
    the tests found while building: the heartbeat's daemons were forked inside the
    uninterruptible acquire and so could not be interrupted; `timeout` inside the
    release phase; two tests whose timelines I had computed with the wrong renewal
    interval (`RunLease.of` defaults it to a third of the lease).
  - Test flakiness found and fixed. Before the fixes 4 of 9 full runs of the
    Postgres suite failed with one test each: `too many clients already` (the
    second pool), the driver's SSL probe ("An error occurred while setting up the
    SSL connection", now skipped for the container, which has no SSL), and the
    starvation test, whose precondition was a 500 ms sleep and is now a wait on
    the database for two queued backends. After: 0 of 9, but not nine runs of one tree: six ran
    before the `renewRun` autocommit change and three after it, so the nine span
    different code. Nine clean runs only bound the rate at about a third at 95%, so
    this is watched and not closed. The SSL probe is the open one. It was seen only
    in those early runs, as the driver's `An error occurred while setting up the SSL
    connection`, while eight stores opened two pools each at once. A later
    experiment opened 96 connections in a burst, with the default `sslmode` and
    with `sslmode=disable`, and neither failed (`SSLBURST` in
    `measurements/results/noise-and-decomposition.txt`): the cause is not
    reproduced, and "a burst of new connections fails the probe" is a hypothesis,
    not a finding. If it is real it is real for a deployment too, and
    `sslmode=disable` in `PostgresTestSupport.noSsl` only hides it from the tests.
    It is a test-only setting; a deployment against a server with TLS must not copy
    it. Nothing else was done about it.
  - Stall measurement (step 4). Predictions were written before the run and are
    unchanged; the setup and the criterion are as written. Trees: the discarded
    first run was at `0e9c9cb` (`renewRun` inside a transaction); the final runs
    were on the main code of `d649c77` (`0e9c9cb` plus `renewRun` in autocommit;
    the runs preceded that commit and used the same uncommitted code, and
    `d649c77` changed nothing else in `main`). The harness, the raw output lines
    of every run and the mutation scripts are in `measurements/`, outside the sbt
    source paths. Real Postgres, 7 trials per row after two discarded warm-ups. A
    first run was discarded: its claimer could start before the holder's claim on
    a cold trial and record a takeover at t=0 (an overlap of 1207 ms, longer than
    the run), and its blocking node never started, because each node also commits
    (about 3 ms) so the interrupt landed first. The harness was fixed (the claimer
    starts after the holder's first node; the blocking node starts earlier;
    overlap is the claimer's acquire to the holder's return) and rerun. Results
    against the predictions. A late write: overlap 0 in every row (met); no stop
    at N=100 ms (7 of 7 finished), a stop in 7 of 7 at N=167 ms and every larger N
    (met: the call also takes about 3 ms, so 167 is already past the interval); a
    takeover once N exceeds about 333 ms: MISSED, 0 of 7 before the holder stopped
    at 333, 500 and 1000 ms, because the fence stops the holder at about 430 ms
    and it releases before the lease expires at 500 ms, so a claimer only ever got
    the lease after the holder had stopped. The prediction confused the lease
    expiring with someone taking it while the holder runs. A late response: the
    same stops from N=167 ms up, never a takeover before the stop in any row
    (met). A hung `renewRun`: overlap 0 and exactly one renewal sent (met); the
    stop at 417 ms: MISSED, as recorded: the medians were 433 and 438 ms in two
    runs, 16 to 21 ms over 417, with the clock started before the bind. That verdict
    stands and the tally below counts it. A reading made afterwards, kept apart from
    the verdict: the decomposition run (`DECOMP` lines, 9 trials after 2 warm-ups,
    medians, clock started before the bind) gives bind and claim sent at 5.0 ms;
    claim round trip 2.8; first renewal sent at 172.3; node interrupted at 420.9;
    release started 421.6 and ended 424.2; run returned at 424.3 (worst 443.1).
    Measured from the claim being sent, the interrupt went out at about 415.9 ms
    (420.9 - 5.0), within about 1 ms of the 417 predicted, so the fence did what
    it was predicted to do and the miss was the origin of the clock. The earlier
    explanation "429 ms including the bind" double-counted the bind (424.3 already
    contains it) and is withdrawn. Unexplained: the earlier runs' medians (433, 438)
    are 9 to 14 ms above this run's 424.3 for the same code and clock origin; they
    were different runs and harness builds, and no test was made. A node that blocks uninterruptibly for
    200 ms from about 370 ms: the run returned at a median of 626 ms, since the
    interrupt waited for the node; the claimer took the lease before the holder
    stopped in 7 of 7; the largest overlap was 112 ms against up to about 117
    predicted (the discarded first run's overlap metric was wrong: it was taken
    against the last node's completion and a claimer that could start before the
    holder's own claim, which produced an "overlap" of 1207 ms, longer than the run;
    the corrected metric is the claimer's acquire to the holder's return), inside the
    criterion of 83 + 200 + 20 = 303 ms (met). Tally as first recorded: seven
    predictions, five met (late-write overlap, the false stop above 167 ms, the late
    response, the hung run's overlap and single call, the uninterruptible node's
    overlap) and two missed (the takeover above 333 ms, the stop at 417 ms). Not
    predicted: with a healthy store the run was stopped as `Unconfirmed` in 1 of 7
    trials in the first corrected run and in 0 of 7 in the rerun of the
    reconstructed harness, the sign of the 500 ms lease being at the edge of what
    this machine's scheduling allows. The reconstructed harness was rerun against
    the current code and gave the same pattern
    (`measurements/results/stall-rerun-of-reconstructed-harness.txt`): the
    blocking-node row overlapped by up to 106 ms, the hung run stopped at a median
    of 435 ms, `renewRun` cost 1.09 ms.
