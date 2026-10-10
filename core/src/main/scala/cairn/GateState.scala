package cairn

import java.time.Instant

/** An approver's answer to a pending gate. */
enum Decision:
  case Grant, Deny

enum GateStatus:
  /** Evaluated, and `when` said no approval is needed. Terminal, and state: replay reads it. */
  case NotRequired

  /** Evaluated, and waiting for a decision. The only status a decision can leave. */
  case Pending

  /** Terminal. Recovery from a denial is `delete`; a denial inside a `Loop` does not retry. */
  case Granted, Denied

/**
 * One gate evaluation at one `(run, position, attempt)`. `gate` is the Path-encoded store key of
 * the `Gate` node, the same spelling checkpoints use. `decidedBy` is recorded and never verified:
 * the guarantee is that the library will not continue without a recorded decision, not that an
 * authorised person made it.
 */
final case class GateState(
    runId: RunId,
    gate: NodeId,
    attempt: Attempt,
    status: GateStatus,
    evaluatedAt: Instant,
    decidedAt: Option[Instant],
    decidedBy: Option[String],
    reason: Option[String]
)

/** What `decideGate` found. A value, as `Rebind.Stale` is: nothing is thrown for a lost race. */
enum Decide:
  /** The gate was `Pending`; it now holds the decision, and an audit row says so. */
  case Decided

  /** It was not pending. `current` is what it is. Nothing changed and nothing was recorded. */
  case AlreadyDecided(current: GateState)

  /** No evaluation exists at that `(run, position, attempt)`. */
  case NoSuchGate

/** One audit row of a decision. Outlives `delete`; nothing reads it to decide anything. */
final case class GateDecisionRecord(
    runId: RunId,
    gate: NodeId,
    attempt: Attempt,
    decision: Decision,
    decidedBy: String,
    reason: Option[String],
    at: Instant
)

/** The outcome of asking for a run's lease. */
enum Claim:
  /** The caller holds the lease. `token` is unique and increases across every claim and run. */
  case Acquired(token: Long)

  /** Someone else holds an unexpired lease. */
  case Busy(holder: String, expiresAt: Instant)

/** Who holds a run's lease and until when, as the store last saw it. */
final case class LeaseHolder(holder: String, expiresAt: Instant)

enum Renewal:
  case Renewed

  /**
   * The token no longer names the lease. `current` is the lease that exists now, read right after
   * the failed renewal on the same connection: `Some` when someone else took it over (the caller is
   * told who), `None` when there is none, because it was released or deleted with the run. A holder
   * it names is a point-in-time reading, not a guarantee that it still holds.
   */
  case Lost(current: Option[LeaseHolder])
