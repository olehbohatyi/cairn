package cairn

import zio.*

/**
 * What interpreting a node produced: its value, or a hold. A `Held` is a success, not an error: it
 * says the run reached a point it may not pass yet, and everything before that point is
 * checkpointed. It carries the encoded store positions of what is holding it, in branch order, and
 * nothing else, so it holds no fiber and no memory.
 *
 * Internal. Nothing produces a `Held` yet except the test seam in `Interpreter`; `Gate` will.
 */
private[cairn] enum Outcome[+O]:
  case Done(value: O)
  case Held(at: NonEmptyChunk[HeldGate])

/**
 * One gate a run is held at: its encoded store key, the loop attempt it was evaluated at, and when
 * it was evaluated. A `Gate` takes the last two from the `GateState` its evaluation returned, so a
 * `Suspended` is built from what this run evaluated and never from `pendingGates`, which can list
 * rows for gates a rebind removed.
 */
final private[cairn] case class HeldGate(
    key: String,
    segments: Chunk[String],
    attempt: Attempt,
    since: java.time.Instant
)
