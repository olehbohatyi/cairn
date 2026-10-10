package cairn

/**
 * What [[Interpreter.resume]] did. `Ran` carries the run's own outcome: it finished, or it is held
 * at the next gate. `NotApplied` means the decision was refused, so nothing ran: the opposite
 * decision to one already made, a gate that was never evaluated or is not in the run's graph, or a
 * run with no binding. `DecidedButBusy` means the decision is recorded, but another process holds
 * the run's lease (a first resume still running, say): it is a value and not a failure so that a
 * caller does not mistake it for a refusal; retry the same call later and it proceeds.
 * `mayHavePartlyRun` is false when the lease was already held at the claim, so nothing ran, and
 * true when this call took the lease and then lost it to a takeover mid-run, after nodes ran: their
 * checkpoints are committed and the next holder replays them.
 */
enum Resumed[+O]:
  case Ran(result: Either[Suspended, O])
  case NotApplied(result: DecideResult)
  case DecidedButBusy(holder: String, expiresAt: java.time.Instant, mayHavePartlyRun: Boolean)
