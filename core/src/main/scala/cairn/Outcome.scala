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
  case Held(at: NonEmptyChunk[String])
