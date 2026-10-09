package cairn

import zio.*
import zio.schema.DynamicValue

import java.time.Instant

/**
 * One committed node result. Keyed by `(runId, nodeId, attempt)` — see CLAUDE.md, "Checkpoint
 * contract". `nodeId` here is already path-qualified by the interpreter (see [[Path]]) before it
 * reaches the store; the store itself has no idea qualification exists.
 *
 * The value is held as a `DynamicValue` rather than JSON so that `core` stays on `zio-schema` alone
 * (invariant #2) — no `zio-schema-json`, no codec dependency. Backends convert to their own wire
 * format: `store-postgres` will render this to JSON, `store-memory` keeps it as is.
 */
final case class Checkpoint(
    runId: RunId,
    nodeId: NodeId,
    attempt: Attempt,
    value: DynamicValue,
    cost: Option[Money],
    tokens: Option[TokenCount],
    committedAt: Instant
)

/**
 * Token accounting, carried alongside a checkpoint so a resumed run can report what the crashed
 * attempt already spent. Populated by the `llm` module; always `None` for plain ZIO nodes.
 */
final case class TokenCount(input: Long, output: Long):
  def total: Long = input + output

/**
 * A record of what one execution *attempt* of a node cost, kept even when the attempt failed and
 * therefore produced no [[Checkpoint]] to attach spend to. Closes the "spend on a failed node is
 * silently dropped" gap (CLAUDE.md, Open decisions) — this is a pure audit trail, never read by
 * `Interpreter` and never replayed; a checkpoint means "this output is final and safe to replay,"
 * an attempt record means "this much was spent trying," and conflating the two would let a failed
 * attempt's leftover data be replayed as if it had succeeded.
 */
final case class AttemptRecord(
    runId: RunId,
    nodeId: NodeId,
    attempt: Attempt,
    outcome: AttemptRecord.Outcome,
    cost: Option[Money],
    tokens: Option[TokenCount],
    recordedAt: Instant
)

object AttemptRecord:
  enum Outcome:
    case Succeeded, Failed

/**
 * Conservative size guard for [[Checkpoint.value]] — CLAUDE.md, "Open decisions", blob-sized
 * checkpoints.
 */
object CheckpointSize:
  val MaxApproxBytes: Long = 256 * 1024L // 256 KB

  /**
   * `toString.length` on the `DynamicValue`, not an actual encoding. `core` has no serializer to
   * call — `zio-schema-json` is a dependency of `llm` and `store-postgres`, not of `core`
   * (invariant #2) — so this is a crude proxy, not a byte-accurate count. It undercounts values
   * with heavy escaping and overcounts values with none, but it is monotonic enough to catch
   * "someone checkpointed forty pages of extracted PDF text" without pulling a codec into `core`
   * just to measure a size.
   */
  def approxBytes(value: DynamicValue): Long = value.toString.length.toLong

/**
 * Failures from a checkpoint backend.
 *
 * No `Throwable` case, per CLAUDE.md invariant #3 — which costs a real stack trace when a JDBC
 * driver throws. `store-postgres` settles that as anticipated: the cause is logged with its stack
 * trace at the backend boundary (`PostgresStore.typed`) and this channel stays structured.
 */
enum StoreError:
  /**
   * The write-once rule was violated: another worker already committed this key. The loser abandons
   * the run rather than overwriting.
   */
  case AlreadyCommitted(runId: RunId, nodeId: NodeId, attempt: Attempt)

  /**
   * The stored `DynamicValue` did not decode against the node's current schema — almost always a
   * deployed schema change mid-flight.
   */
  case DecodeFailed(runId: RunId, nodeId: NodeId, reason: String)

  /**
   * A node's output exceeded [[CheckpointSize.MaxApproxBytes]]. The interpreter rejects the commit
   * before it ever reaches a store — no backend is asked to accept an oversized row, so this exists
   * on the shared error type rather than as a `store-postgres`-specific concern.
   */
  case ValueTooLarge(runId: RunId, nodeId: NodeId, approxBytes: Long, ceilingBytes: Long)

  case Backend(message: String)

  /**
   * The database was written by a different version of cairn's own storage schema, or by a build
   * that predates the version stamp (`found = None`: tables exist and carry no stamp). Detection
   * only: nothing is migrated, altered or repaired, and the caller gets this at startup instead of
   * a driver error on the first commit. `found` is the stored version, `expected` the one this
   * build writes.
   */
  case SchemaMismatch(found: Option[Int], expected: Int)

  /**
   * The graph given to `Interpreter.run` is not the graph the run was bound to when it first ran
   * (see [[Fingerprint]]), so running it would re-execute renamed, inserted or removed nodes under
   * a reused `RunId` and bill for them again. Raised before any node runs. `comparison` is what
   * `Fingerprint.compare` found and is never `Same`: the one place this is built is the case that
   * follows `Same`.
   */
  case GraphMismatch(runId: RunId, comparison: Fingerprint.Comparison)

  /**
   * The run has checkpoints or attempt records but no binding, so there is no graph to compare
   * with. Adopting the current graph would make the guard skippable for any run whose binding was
   * lost, so it is refused. Reachable only by writing to a store without going through
   * `Interpreter.run` (a test that commits by hand) or by losing the binding row.
   */
  case BindingMissing(runId: RunId)

  /**
   * The version given to `Interpreter.run` is not the one the run was bound under: another name or
   * another version, or a version where the run has none, or none where the run has one (omitting
   * `GraphVersion.within` must not skip the check). Raised before any node runs. `structure` is
   * what `Fingerprint.compare` found and may be `Same`: a closure-only change that the caller
   * marked with a new version has an unchanged structure, and [[describe]] says so in words.
   */
  case VersionMismatch(
      runId: RunId,
      stored: Option[GraphVersion],
      supplied: Option[GraphVersion],
      structure: Fingerprint.Comparison
  )

  /**
   * A run stopped itself rather than overlap whoever resumes next, and no other holder is known to
   * name (when one is, the failure is `GraphError.RunBusy`). `reason` says which of two different
   * causes: the lease row was gone while the run still held its token (a `delete` of the run, or a
   * takeover that has since finished and released), or the holder could not confirm a renewal in
   * time, a slow or partitioned store. An operator acts differently on each.
   */
  case LeaseLost(runId: RunId, reason: LeaseLossReason)

  /** A one-line rendering for an operator. The structure is spelled out, `Same` included. */
  def describe: String = this match
    case StoreError.GraphMismatch(runId, comparison) =>
      s"run ${runId.value}: the graph's structure differs from the one it was bound to: " +
        StoreError.renderStructure(comparison)
    case StoreError.VersionMismatch(runId, stored, supplied, structure) =>
      s"run ${runId.value}: bound as ${StoreError.renderVersion(stored)}, given " +
        s"${StoreError.renderVersion(supplied)}; ${StoreError.renderStructure(structure)}"
    case StoreError.BindingMissing(runId) =>
      s"run ${runId.value} has checkpoints but no binding to a graph"
    case StoreError.LeaseLost(runId, LeaseLossReason.Gone) =>
      s"run ${runId.value}: its lease is gone, either because the run was deleted or because " +
        "another process took it over and has since released it"
    case StoreError.LeaseLost(runId, LeaseLossReason.Unconfirmed) =>
      s"run ${runId.value} could not confirm its lease in time and stopped; the store may be slow"
    case other => other.toString

/** Why a run lost its lease with no other holder to name. See [[StoreError.LeaseLost]]. */
enum LeaseLossReason:
  /**
   * The lease row was gone while the run still held its token. Two things do that, and the row
   * alone cannot tell them apart: the run was deleted, or another process took the lease over and
   * finished, which releases it. Not named `Deleted` for that reason.
   */
  case Gone

  /** A renewal was not confirmed within the margin before expiry. */
  case Unconfirmed

object StoreError:
  private[cairn] def renderVersion(version: Option[GraphVersion]): String =
    version.fold("no version")(v => s"${v.name}@${v.version}")

  private[cairn] def renderStructure(comparison: Fingerprint.Comparison): String =
    comparison match
      case Fingerprint.Comparison.Same => "structure unchanged"
      case Fingerprint.Comparison.FormatChanged(stored, current) =>
        s"fingerprint format $stored, this build writes $current"
      case Fingerprint.Comparison.Unreadable(reason) => s"stored fingerprint unreadable ($reason)"
      case Fingerprint.Comparison.Different(shown, hidden) =>
        val first = shown.headOption.fold("")(d => s", first: $d")
        s"structure differs in ${shown.size + hidden} place(s)$first"

/**
 * What a run is bound to: the graph's structural [[Fingerprint]] text and, if the caller supplied
 * one, its [[GraphVersion]].
 */
final case class Bound(fingerprint: String, version: Option[GraphVersion])

/**
 * What binding a run to a graph found, decided in one atomic step by the store.
 */
enum Binding:
  /** The run had no binding and no checkpoint or attempt record: it is now bound to the offer. */
  case Fresh

  /** The run was already bound. `bound` is what whoever bound it first bound it to. */
  case Existing(bound: Bound)

  /**
   * The run has checkpoints, attempt records or gate rows but no binding, so there is nothing to
   * compare the graph with. Nothing was written: adopting the current graph would make the guard
   * skippable for any run whose binding was lost. Gate rows count because a zombie that evaluates a
   * gate after its run was deleted would otherwise leave a row that a restarted run inherits.
   */
  case Orphaned

/** The outcome of a compare-and-swap of a run's binding. */
enum Rebind:
  /**
   * The binding was what the caller expected; it is now the replacement, and an audit row says so.
   */
  case Rebound

  /** It was not. `actual` is what it is (`None`: no binding). Nothing was changed or recorded. */
  case Stale(actual: Option[Bound])

/** The outcome of adopting an orphaned run. */
enum Adoption:
  /**
   * The run had checkpoints or attempts and no binding; it is now bound, and an audit row says so.
   */
  case Adopted

  /**
   * It was not an orphan. `actual` is its binding, or `None` if the run is empty. Nothing changed.
   */
  case NotOrphaned(actual: Option[Bound])

enum RebindKind:
  case Rebind, Adopt

/**
 * One audit row: a run's binding changed because a caller vouched for it. Checkpoints are never
 * touched. `old` is `None` for an adoption. The rows outlive `delete`.
 */
final case class RebindRecord(
    runId: RunId,
    kind: RebindKind,
    old: Option[Bound],
    replacement: Bound,
    reason: Option[String],
    at: java.time.Instant
)

/**
 * Twelve methods now, not four - `recordAttempt` and `listAttempts` came with the failed-node-spend
 * fix, `costs` with the budget, `bindRun` and `runBinding` with the graph guard, and `rebindRun`,
 * `adoptOrphan` and `rebindHistory` with its sanctioned way past. The README's method count is kept
 * in step, per CLAUDE.md's own policy against letting documentation drift.
 */
trait CheckpointStore:
  def get(runId: RunId, nodeId: NodeId, attempt: Attempt): IO[StoreError, Option[Checkpoint]]

  /**
   * Write-once. Must fail with [[StoreError.AlreadyCommitted]] rather than overwrite — this is what
   * makes replay and concurrent pickup safe.
   */
  def commit(checkpoint: Checkpoint): IO[StoreError, Unit]

  def list(runId: RunId): IO[StoreError, Chunk[Checkpoint]]

  /**
   * Removes everything stored for the run: checkpoints, attempt records and its binding, as one
   * atomic step. A `bindRun` racing a `delete` is either wholly before it or wholly after it.
   */
  def delete(runId: RunId): IO[StoreError, Unit]

  /**
   * Binds `runId` to `offer` unless it is already bound, and reports what it found:
   * [[Binding.Fresh]] if the run was empty and is now bound to `offer`, [[Binding.Existing]] with
   * what was bound first (never overwritten, whatever `offer` says), or [[Binding.Orphaned]] if the
   * run has checkpoints or attempt records but no binding, in which case nothing is written. One
   * atomic step: of several concurrent binds of a fresh run exactly one sees `Fresh`, and the rest
   * see its text.
   */
  def bindRun(runId: RunId, offer: Bound): IO[StoreError, Binding]

  /**
   * The text `runId` is bound to, if any. For tooling and tests: `Interpreter` never calls it, so
   * it cannot become a way around [[bindRun]]'s single atomic decision.
   */
  def runBinding(runId: RunId): IO[StoreError, Option[Bound]]

  /**
   * Compare-and-swap of a run's binding: if it is exactly `expected` (fingerprint text and
   * version), it becomes `replacement` and an audit row is written, as one atomic step; otherwise
   * nothing changes and nothing is recorded, and the result says what the binding is. The caller
   * vouches that the replacement graph is compatible with the checkpoints already committed, which
   * are never touched. `bound_at`, the time of the first binding, is not changed either.
   */
  def rebindRun(
      runId: RunId,
      expected: Bound,
      replacement: Bound,
      reason: Option[String],
      at: java.time.Instant
  ): IO[StoreError, Rebind]

  /**
   * The explicit way past [[Binding.Orphaned]], and deliberately not a case of [[rebindRun]]: it
   * binds a run that has checkpoints or attempts and no binding to `replacement`, over checkpoints
   * this graph may not have written. So it needs a `reason`, and writes an audit row. It refuses a
   * run that is bound or empty (use [[bindRun]]) without changing anything.
   */
  def adoptOrphan(
      runId: RunId,
      replacement: Bound,
      reason: String,
      at: java.time.Instant
  ): IO[StoreError, Adoption]

  /**
   * Every rebind and adoption recorded for `runId`, oldest first. `delete` leaves these rows: the
   * audit exists for after the fact, and deleting a run is when what was rebound before it matters
   * most. For tooling and tests; `Interpreter` never calls it.
   */
  def rebindHistory(runId: RunId): IO[StoreError, Chunk[RebindRecord]]

  /**
   * Records what one execution attempt cost, independent of whether it succeeded. See
   * [[AttemptRecord]].
   */
  def recordAttempt(record: AttemptRecord): IO[StoreError, Unit]

  def listAttempts(runId: RunId): IO[StoreError, Chunk[AttemptRecord]]

  /**
   * The cost of every checkpoint and every attempt record of this run, and nothing else: what a
   * [[Budget]] sums. Exists so that check does not read every committed value on every node - a
   * measured cost, not a guess: against Postgres a 100-node run of 100 KB values took 23 s with
   * `list` and 0.56 s with no budget (CLAUDE.md, "What wraps the graph at run time"). Entries with
   * no cost are omitted; order is unspecified.
   */
  def costs(runId: RunId): IO[StoreError, Chunk[Money]]

  /**
   * Records the evaluation of a gate, write-once: the first call stores `Pending` if `required` and
   * `NotRequired` if not, and every later call returns the stored state whatever `required` says.
   * That is what makes the evaluation authoritative on replay, so editing a gate's `when` between
   * suspend and resume changes nothing for an evaluation already made.
   */
  def evaluateGate(
      runId: RunId,
      gate: NodeId,
      attempt: Attempt,
      required: Boolean,
      at: java.time.Instant
  ): IO[StoreError, GateState]

  def gateState(runId: RunId, gate: NodeId, attempt: Attempt): IO[StoreError, Option[GateState]]

  /** The run's gates that are `Pending`, in no particular order. */
  def pendingGates(runId: RunId): IO[StoreError, Chunk[GateState]]

  /**
   * Compare-and-swap from `Pending` to the decision, with an audit row written in the same step. Of
   * several concurrent decisions on one gate exactly one is [[Decide.Decided]]. `decidedBy` is
   * recorded, not verified.
   */
  def decideGate(
      runId: RunId,
      gate: NodeId,
      attempt: Attempt,
      decision: Decision,
      decidedBy: String,
      reason: Option[String],
      at: java.time.Instant
  ): IO[StoreError, Decide]

  /** Every decision recorded for the run, oldest first. Survives `delete`. */
  def gateDecisions(runId: RunId): IO[StoreError, Chunk[GateDecisionRecord]]

  /**
   * Takes the run's lease if none is held or the held one has expired. Time is the store's own
   * clock (a lease exists so separate processes agree, so it cannot depend on each one's clock):
   * Postgres's `clock_timestamp()`, and ZIO's `Clock` in memory. The token is unique and strictly
   * increasing across all runs, and `delete` does not reset it, so a holder whose lease was deleted
   * or taken over can never renew a later one.
   */
  def claimRun(runId: RunId, holder: String, lease: Duration): IO[StoreError, Claim]

  /** Extends the lease named by `token`, expired or not, unless someone else has taken it. */
  def renewRun(runId: RunId, token: Long, lease: Duration): IO[StoreError, Renewal]

  /** Releases the lease named by `token`; a token that is not current changes nothing. */
  def releaseRun(runId: RunId, token: Long): IO[StoreError, Unit]

object CheckpointStore:

  /**
   * Commits nothing, remembers nothing, so every node runs every time. For exercising graph
   * structure without persistence — not a test double for replay behaviour, which is what
   * `cairn-store-memory` is for.
   */
  val none: CheckpointStore = new CheckpointStore:
    def get(runId: RunId, nodeId: NodeId, attempt: Attempt): IO[StoreError, Option[Checkpoint]] =
      ZIO.none
    def commit(checkpoint: Checkpoint): IO[StoreError, Unit] = ZIO.unit
    def list(runId: RunId): IO[StoreError, Chunk[Checkpoint]] = ZIO.succeed(Chunk.empty)
    def delete(runId: RunId): IO[StoreError, Unit] = ZIO.unit
    // Remembers nothing, so every run is fresh and the graph guard is a no-op against this store.
    // `InterpreterSpec` relies on that.
    def bindRun(runId: RunId, offer: Bound): IO[StoreError, Binding] =
      ZIO.succeed(Binding.Fresh)
    def runBinding(runId: RunId): IO[StoreError, Option[Bound]] = ZIO.none
    def rebindRun(
        runId: RunId,
        expected: Bound,
        replacement: Bound,
        reason: Option[String],
        at: java.time.Instant
    ): IO[StoreError, Rebind] = ZIO.succeed(Rebind.Stale(None))
    def adoptOrphan(
        runId: RunId,
        replacement: Bound,
        reason: String,
        at: java.time.Instant
    ): IO[StoreError, Adoption] = ZIO.succeed(Adoption.NotOrphaned(None))
    def rebindHistory(runId: RunId): IO[StoreError, Chunk[RebindRecord]] =
      ZIO.succeed(Chunk.empty)
    def recordAttempt(record: AttemptRecord): IO[StoreError, Unit] = ZIO.unit
    def listAttempts(runId: RunId): IO[StoreError, Chunk[AttemptRecord]] =
      ZIO.succeed(Chunk.empty)
    def costs(runId: RunId): IO[StoreError, Chunk[Money]] = ZIO.succeed(Chunk.empty)
    // Remembers nothing, so a required gate is always `Pending`, nothing can be decided
    // (`NoSuchGate`), and a run that suspends here can never resume. There is no lease to contend
    // for, so every claim is granted.
    def evaluateGate(
        runId: RunId,
        gate: NodeId,
        attempt: Attempt,
        required: Boolean,
        at: java.time.Instant
    ): IO[StoreError, GateState] =
      ZIO.succeed(
        GateState(
          runId,
          gate,
          attempt,
          if required then GateStatus.Pending else GateStatus.NotRequired,
          at,
          None,
          None,
          None
        )
      )
    def gateState(
        runId: RunId,
        gate: NodeId,
        attempt: Attempt
    ): IO[StoreError, Option[GateState]] = ZIO.none
    def pendingGates(runId: RunId): IO[StoreError, Chunk[GateState]] = ZIO.succeed(Chunk.empty)
    def decideGate(
        runId: RunId,
        gate: NodeId,
        attempt: Attempt,
        decision: Decision,
        decidedBy: String,
        reason: Option[String],
        at: java.time.Instant
    ): IO[StoreError, Decide] = ZIO.succeed(Decide.NoSuchGate)
    def gateDecisions(runId: RunId): IO[StoreError, Chunk[GateDecisionRecord]] =
      ZIO.succeed(Chunk.empty)
    def claimRun(runId: RunId, holder: String, lease: Duration): IO[StoreError, Claim] =
      ZIO.succeed(Claim.Acquired(0L))
    def renewRun(runId: RunId, token: Long, lease: Duration): IO[StoreError, Renewal] =
      ZIO.succeed(Renewal.Renewed)
    def releaseRun(runId: RunId, token: Long): IO[StoreError, Unit] = ZIO.unit

  val noneLayer: ULayer[CheckpointStore] = ZLayer.succeed(none)
