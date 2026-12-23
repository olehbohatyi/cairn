# cairn

[![ci](https://github.com/olehbohatyi/cairn/actions/workflows/ci.yml/badge.svg)](https://github.com/olehbohatyi/cairn/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
![Scala](https://img.shields.io/badge/Scala-3.9.0-red.svg)
![ZIO](https://img.shields.io/badge/ZIO-2.1.26-blueviolet.svg)

Durable, typed orchestration for LLM workflows on ZIO.

> Your agent crashed at step four. It resumes at step four.

**Status: pre-release.** Nothing is published yet, and the API is unstable through 0.x. The builder
example just below (`Graph[...]`, `.node`, `.approvalGate`) is the target and is not built; "What exists today"
shows the API you can call now, and "Known limits" says where it stops.

## The problem

Four LLM calls in a `for` comprehension works on your laptop in an afternoon.
Then it reaches production:

- The pod restarts mid-run. Steps that already completed run again, cost money
  again, and send the customer a second email.
- A step waits on a human. Your process holds a thread open from Monday
  afternoon until Tuesday morning. Multiply by 400 concurrent runs.
- A prompt change makes the model chatty and one Friday costs €900 instead of €4.
- The model answers "Looks approved to me!" instead of a verdict, the parser
  doesn't match, and control falls through to the approval branch.
- None of it is testable, because every test hits a real API.

None of these are AI problems. They are plumbing problems, and every team
building on LLMs rediscovers all five.

## Quickstart

```scala
libraryDependencies ++= Seq(
  "io.github.olehbohatyi" %% "cairn-core"           % "0.1.0",
  "io.github.olehbohatyi" %% "cairn-llm"            % "0.1.0",
  "io.github.olehbohatyi" %% "cairn-store-postgres" % "0.1.0"
)
```

This is the target API, not what is built, and nothing is published, so the coordinates above do not
resolve yet. The builder (`Graph[...]`, `.node`, `.fanOut`, `.approvalGate`, `.withBudget`,
`.withCheckpoints`) does not exist yet, nor do `freshContext` and `Verdict.defaultFail`; "What exists
today" below is the API you can call now.

```scala
import cairn.*

case class ClaimData(policyId: String, amount: Money, cause: String) derives Schema
case class Decision(approved: Boolean, amount: Money, rationale: String) derives Schema

val claim =
  Graph[ClaimRequest, Decision]
    .node("extract")(Llm.haiku.structured[ClaimData])
    .fanOut("fraud", "estimate")(FraudCheck.run, Estimator.run)
    .join("decide")(Decision.combine)
    .verify("audit", freshContext = true)(Verdict.defaultFail)
    .approvalGate(when = _.amount > Money.eur(5000))
    .withBudget(Budget.usd(0.40))
    .withCheckpoints(Postgres.store)

claim.run(request)
// ZIO[R, GraphError[E], Either[Suspended, Decision]]
```

## What each line buys you

These describe the target builder above. The mechanisms behind them exist today as nodes and
interpreters (`Node.Effect`, `FanOut`, `Verify`, `Gate`, `Budget.within`, the stores); the builder
methods do not.

`.structured[ClaimData]` — the model's answer is parsed into your case class or
the node fails. The `Schema` derivation produces both the JSON Schema sent to
the model and the codec used to checkpoint the result. One declaration, no
second serialization story, no string matching.

`.fanOut` — branches run in parallel as ZIO fibers, each checkpointed
independently.

`.verify(freshContext = true)` — a second model reviews the decision without
seeing the reasoning that produced it. `Verdict.defaultFail` means anything
other than an explicit pass is a failure. There is no path to success that
bypasses a verifier.

`.approvalGate` — the run *stops*. No thread, no fiber, no memory held; state is
on disk. A human decision continues it from that node, days later if necessary
(today: `Interpreter.resume`, below).

`.withBudget` — the run aborts at the ceiling. `BudgetExceeded` is a case in the
error channel, so the compiler makes you handle it. The ceiling is in the
currency your models are priced in (USD for the built-in ones); cairn does no
currency conversion.

`.withCheckpoints` — state is committed after every node. Crash at `estimate`
and a restart picks up there; `extract` and `fraud` are not re-run and not
re-billed.

## What exists today

Nodes are built directly; `Interpreter.runOrSuspend` returns `Left(Suspended)` at a held gate and
`Interpreter.resume` records a decision and runs again. This snippet is compiled by
`ReadmeApiSpec`.

```scala
val estimate =
  Node.Effect[Any, String, Int, Int](NodeId("estimate"), i => ZIO.succeed(i * 100), summon)
val approve = Node.Gate(NodeId("approve"), estimate, _ > 5000)
val pay = Node.Effect[Any, String, Int, Int](NodeId("pay"), i => ZIO.succeed(i), summon)
val claim: Node[Any, String, Int, Int] = Node.Seq(NodeId("claim"), approve, pay)

// first call: Left(Suspended(runId, pending)) once `approve` holds. The RunId comes from the
// request's identity, never from a random UUID.
def firstRun(
    runId: RunId,
    request: Int
): ZIO[CheckpointStore, GraphError[String], Either[Suspended, Int]] =
  RunLease.within(RunLease.default)(Interpreter.runOrSuspend(claim, request, runId))

// later, when a human decides:
def decideLater(
    runId: RunId,
    request: Int
): ZIO[CheckpointStore, StoreError | GraphError[String], Resumed[String, Int]] =
  for
    listed <- GateDecisions.pending(runId)
    gate <- listed match
      case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
      case PendingResult.RunNotBound => ZIO.dieMessage("not bound")
    resumed <- Interpreter.resume(claim, request, runId, gate, Decision.Grant, "alice", None)
  yield resumed
```

`resume` returns a `Resumed`, and its cases matter. `Ran` is the run's own outcome (finished, or held
at the next gate). `NotApplied` means the decision was refused and nothing ran (the opposite of one
already made, a missing gate, an unbound run). `DecidedButBusy` and `DecidedButFailed` mean the
decision **is recorded** but the run did not complete: another process holds the run, or the run
failed. Never answer either with the opposite decision; repeat the same call, which continues from
the checkpoints. The decision is recorded before the run starts, so it stays recorded even when the run is then refused (for example
because the graph or its version no longer matches the run's binding): `DecidedButFailed` never means "nothing
happened", and a retry under the right version, or after a `rebind`, proceeds with that decision. The one exception is a denial: `DecidedButFailed` carrying `ApprovalDenied` is the normal, terminal
outcome of a `Deny`, not an error to retry. The error channel is only for a failed decide step, where the decision may or may not
have been recorded; repeat the call then too.

A graph with a `Gate` takes a lease on its run while it executes, renewed by a heartbeat, so a second
process resuming the same run does not execute and bill the same nodes at once. Configure it with
`RunLease.within(RunLease.of(lease = ...).toOption.get)`. A lease under 3 s is refused unless
`allowShortLease = true`: a 500 ms lease false-stopped a healthy run on a loopback Postgres, and a
round trip of 308 ms was seen. The heartbeat runs on two threads of its own, so a node that burns CPU
without yielding on every core does not starve the renewals (`SaturationSpec`). A holder that
loses its lease is told to stop before the lease expires, but a node already running finishes first
(see below), so two holders can briefly overlap; checkpoints are write-once, so the
state stays consistent, and the cost is a node run (and billed) twice. Making that node's side
effect safe to repeat is the caller's job, and `IdempotencyKey.current` gives the body the key to do it with (see Known limits).
`RunBusy.mayHavePartlyRun` says which of the two situations a busy run is in.

A node is stopped only where it yields. CPU-bound work in a node must yield between steps (`ZIO.yieldNow`)
or, inside `ZIO.attemptBlockingInterrupt`, check `Thread.interrupted`: a bare busy loop there ignores the
interrupt. A node that does neither runs to its end, past the lease and any takeover, whatever the
heartbeat does. A node that does yield is stopped promptly only on an idle host: with every core busy it may not be
stopped until it finishes. Measured with a 1.2 s lease and a 0.4 s margin: on a 4-core laptop with every core busy,
a node yielding every 50 ms was interrupted 107 to 568 ms after the heartbeat's deadline in 100 runs, and in one of
them after the lease had expired. On GitHub-hosted runners (JDK 17 and 21, ten runs each, run ids in `CLAUDE.md`) the
same node was interrupted before the lease expired in 2 of 10 runs on JDK 17 and 1 of 10 on JDK 21, and in 7 of 10 on
each only when its 2 s of work ended, which is the non-yielding case: the holder ran about 800 ms past the takeover.
A node of 2 s of unyielding CPU overlapped a takeover by about 800 ms on the laptop. The cause, traced on the hosted runners:
the fence fires on time, but the fiber that acts on its signal is woken from outside ZIO's scheduler and, with the default
executor saturated, waits behind the work. So:

- cairn promises the signal, not the stop. The fence fires at `lease - margin` after the last confirmed renewal; the tests check
  that, on hosted runners too. When the node stops is not promised.
- Keep CPU slices below the margin divided by 64, or run CPU-bound work off the default executor (for instance in
  `ZIO.attemptBlocking`; those pools are large and shared, and on a real deployment may compete with JDBC on the same pool, which
  the lease pool avoids). The 64 is derived from ZIO 2.1.26's scheduler and checked on a laptop, not measured on hosted runners, and a
  ZIO upgrade can change it.
- Treat `Unconfirmed` as "a node may have started after expiry". Pass `IdempotencyKey.current` to the provider (see Known
  limits) and make the side effect safe to repeat.
- LLM nodes are IO-bound and do not normally hit this; the rule concerns nodes with real CPU work (parsing, embedding, large
  JSON). Nothing was measured at the defaults (30 s lease, 5 s margin).

## Known limits

- **A crash after a side effect, before its checkpoint.** The node runs again. A node body can read
  `IdempotencyKey.current` (an `Option`, `None` outside a run). It is the same on the re-run, because it is a function of the
  run, the node's position and the loop attempt, and nothing else; it differs between positions, loop attempts and runs. Checked
  across a SIGKILL of the process, in a second JVM (10 of 10 local rounds; the hosted runner did one round). Pass its `value` to a provider that deduplicates on a key (Stripe, an upsert on
  a unique column). It does not help a provider that ignores keys (SES: a dedupe of your own), a key the provider has already
  forgotten after a long suspension, or a deliberate redo after `store.delete(runId)` under the same `RunId` (use a new one). The
  format is `cairn1-` and 64 hex characters, and it is a stability promise: a change gets a new prefix.
- **One currency per run.** A budget ceiling and a run's spend must be in the same currency. Only `Llm.node` refuses
  early: a mismatch with a model node is refused before the call (`LlmError.BudgetCurrencyMismatch`). Any other node
  that reports spend still pays for one node first: the mismatch is found at run time, after its spend is committed,
  and fails the run with `BudgetCurrencyMismatch`.
- **`FanOut` can overshoot a budget.** Branches spend concurrently and each is checked after its own commit, so a run
  can pass the ceiling by up to one node per branch in flight.
- **Leases.** A run with a gate holds a lease, renewed by a heartbeat on two threads of its own. A lease under 3 s is
  refused unless you allow it, a claim that hangs fails after its timeout, and a node that never yields can run past
  the lease (see above). The 30 s default lease is an inference from measurements at 0.5 to 1.2 s, not a measurement.
- **Changing a graph under a live `RunId`.** A run is bound to its graph. Renaming, adding or removing a node, or
  changing an output type, is refused until an operator rebinds the run. A rebind keeps committed checkpoints but
  does not move keys, so wrapping an existing node moves its key and it runs, and bills, again. A change inside a
  node (a prompt, a model, a `maxTokens`) is invisible to the check unless you supply a `GraphVersion` and bump it.

## When not to use cairn

A single LLM call — summarize this, classify that. Use an HTTP client.

The line is roughly **more than two LLM calls that must happen in a defined
order, where a crash halfway through causes a real problem.** Below that, plain
ZIO is the right answer and we will tell you so.

## How it works

The graph is a value, not a function — a small ADT interpreted separately. That
buys four things a closure-based DSL cannot: a check, at the start of a run, that
the graph still matches the one the run began with (not a validation of the whole
graph), deterministic replay, a canonical text of the structure for tooling (the
closures inside nodes stay opaque), and cross-cutting concerns as interpreters
that wrap any graph without node code knowing they exist. The budget is built;
tiering and tracing are not.

**Checkpoints.** One row per `(runId, nodeId, attempt)` holding the node's
output encoded via its `Schema`, plus cost and token counts. Write-once, never
upsert: a collision means a concurrent worker took the same run, and the loser
abandons. "Replayed" means the committed value is read back — the node body does
not execute again.

**Determinism boundary.** Node bodies may be as non-deterministic as they like;
that is the point, they call models. The graph *structure* must be a function of
checkpointed state only. Branch on a committed node output, never on the clock
or a fresh UUID. The API makes this the path of least resistance.

**The crash window we do not close.** A node whose side effect landed but whose
checkpoint did not. No library can fix this — your email provider is not part of
our transaction. cairn gives the node the means to cope: `IdempotencyKey.current`, the same key
on the re-run, to pass to Stripe or into your own upsert (see Known limits). Anyone claiming
exactly-once across a third-party API is selling something.

## Testing

Swap one line and the whole workflow becomes an offline unit test (target API again; today you provide
`InMemoryStore` and `RecordingLlmClient.replay` as layers to the nodes you built):

```scala
claim.withCheckpoints(InMemory.store)
     .provide(RecordingLlmClient.replay("fixtures/claim-happy-path.json"))
```

`cairn-testkit` ships `RecordingLlmClient`. Wrap a real client once with
`RecordingLlmClient.record(path)` and it writes each response to a JSON fixture;
from then on `RecordingLlmClient.replay(path)` answers from that file. Replay
never falls through to a live client: a request it has not seen is a typed
error, so a fresh checkout cannot quietly spend money. Spend is computed from
the recorded token counts, so budget behaviour is testable offline too. The
suite runs in milliseconds, costs nothing, and is deterministic.

## Persistence backends

| Module | Backend | Use for |
|---|---|---|
| `cairn-store-memory` | none | tests, single-process experiments |
| `cairn-store-postgres` | Postgres over JDBC | the default |
| `cairn-store-dbos` | [DBOS](https://github.com/dbos-inc) via `dbos4s` | planned, not built |

**Connections.** `cairn-store-postgres` opens two pools per store: the main one
(`maxPoolSize`, default 10) and a lease pool for the run-lease heartbeat
(`leasePoolSize`, default 4; one connection is opened at start and it grows on demand). The main
pool opens all of `maxPoolSize` at start, so a process holds 11 connections at rest and up to
`maxPoolSize + leasePoolSize`, 14 by default, where earlier builds held
`maxPoolSize`, and a fleet's total grows by `leasePoolSize` per process. Recompute it against the
server's `max_connections`. Size `leasePoolSize` to the number of gate-bearing runs one process
executes at once; a heartbeat that cannot get a connection in time stops its run as a lost lease.

`CheckpointStore` is a twenty-method trait — `get`/`commit`/`list`/`delete` for
checkpoints, `recordAttempt`/`listAttempts` for the audit trail of what a failed
attempt cost, `costs` for what a budget sums, `bindRun`/`runBinding` for the
binding of a run to its graph, which is what stops a renamed node under a reused
`RunId` from running and billing again, `rebindRun`/`adoptOrphan`/`rebindHistory`
for the audited way an operator moves that binding, and eight for approval gates:
`evaluateGate`/`gateState`/`pendingGates`/`decideGate`/`gateDecisions` for the
write-once evaluation of a gate and the compare-and-swap that decides it, and
`claimRun`/`renewRun`/`releaseRun` for the lease that keeps two processes from
resuming one run. Writing one is not a small job: `bindRun` must be a single
atomic decision, `decideGate` must never report a pending gate as already decided,
a lease must be timed by the store's own clock, and `delete` must be atomic with
all of it. The contracts in `store-postgres`'s tests, races included, are what
check exactly that for the stores in this repository.

## Relationship to other tools

cairn is not a durable execution engine and does not try to be one. Temporal,
Restate and DBOS solve persistence and replay, and the planned `cairn-store-dbos`
would delegate to DBOS rather than compete with it. cairn is the layer above: typed agent
orchestration, budgets, fail-closed verification, approval gates, and model tiering (planned).

The closest analogue is LangGraph, which has no JVM equivalent. The difference
is the type system — `ZIO[R, E, A]` makes a node's dependencies and failure
modes compile-time facts rather than runtime surprises.

## Requirements

Scala 3.9.0 (LTS), ZIO 2.1.26, JDK 17+. No Scala 2.13 build.

Artifacts built on Scala 3.9 cannot be consumed by Scala 3.3 projects. If you
are pinned to 3.3 LTS, cairn will not work for you yet — open an issue and say
so, it is the kind of signal that changes the decision.

## Roadmap

| | |
|---|---|
| 0.1 | core graph, LLM nodes, budget, verification, loops, Postgres store, approval gates (tiering is not built yet) |
| 0.2 | streaming input (Kafka), `keyBy` deduplication |
| 0.3 | replay console — inspect a run, re-execute from any node against new code |
| later | MCP server, gRPC nodes, binary-compatibility guarantees |

## Contributing

Issues and discussion welcome.

**Planned, not built:** the library's own CI is meant to run a cairn graph over incoming pull requests:
four parallel reviewers into an aggregator, then an asymmetric verifier with fresh context and a
fail-closed verdict. Today `ci.yml` builds, lints and runs the tests only.

## License

[MIT](LICENSE)
