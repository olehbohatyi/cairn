package cairn

import zio.*

import java.time.Instant

/**
 * A gate a run is held at. `key` is the encoded store key a decision is recorded under; `segments`
 * is the same position as `Fingerprint` writes it, so an operator comparing a decision with the
 * graph sees one spelling. `attempt` is the loop attempt the gate was evaluated at and `since`
 * when.
 */
final case class PendingGate(
    key: NodeId,
    segments: List[String],
    attempt: Attempt,
    since: Instant
)

/**
 * A run that reached a gate it may not pass yet. A success value, not an error: everything before
 * the gate is checkpointed, nothing is running, and no fiber, thread or memory is held (invariant
 * #6). State is in the store, and the run continues when it is run again under the same `RunId`
 * after the gates in `pending` are decided.
 */
final case class Suspended(runId: RunId, pending: NonEmptyChunk[PendingGate])
