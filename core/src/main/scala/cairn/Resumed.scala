package cairn

/**
 * What [[Interpreter.resume]] did. `Ran` carries the run's own outcome: it finished, or it is held
 * at the next gate. `NotApplied` means the decision was refused, so nothing ran: the opposite
 * decision to one already made, a gate that was never evaluated or is not in the run's graph, or a
 * run with no binding.
 */
enum Resumed[+O]:
  case Ran(result: Either[Suspended, O])
  case NotApplied(result: DecideResult)
