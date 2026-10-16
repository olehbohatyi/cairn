package cairn

/**
 * What [[Interpreter.resume]] did. `Ran` carries the run's own outcome: it finished, or it is held
 * at the next gate. `NotApplied` means the decision was refused, so nothing ran: the opposite
 * decision to one already made, a gate that was never evaluated or is not in the run's graph, or a
 * run with no binding.
 *
 * The other two are the cases where the decision IS recorded but the run did not complete, so a
 * caller can tell them from a refusal and never answers them with the opposite decision.
 * `DecidedButBusy`: another process holds the run's lease (a first resume still running, say), or
 * this call lost it to a takeover; `mayHavePartlyRun` is false when the lease was already held at
 * the claim, so nothing ran, and true when this call took the lease and lost it mid-run, after
 * nodes ran (their checkpoints are committed and the next holder replays them). `DecidedButFailed`:
 * the run failed after the decision, for any reason a run fails (a node, a budget, a store error, a
 * graph the run is not bound to, or `ApprovalDenied` after a denial). Retrying the same call
 * proceeds from the checkpoints in every one of these cases except a denial. The decision is
 * recorded before the run starts, so it stays recorded when the run is then refused or fails,
 * including a refusal for a graph or version mismatch (`StoreFailed(VersionMismatch |
 * GraphMismatch)`): the run did not start, but "nothing happened" is wrong, because the decision
 * and its audit row exist, and a retry under the right version or after a `rebind` proceeds with
 * it. Denial: `DecidedButFailed` carrying `ApprovalDenied` is the normal, terminal outcome of a
 * `Deny`, not an error to retry, and a later `Grant` is `NotApplied`.
 */
enum Resumed[+E, +O]:
  case Ran(result: Either[Suspended, O])
  case NotApplied(result: DecideResult)
  case DecidedButBusy(holder: String, expiresAt: java.time.Instant, mayHavePartlyRun: Boolean)
  case DecidedButFailed(error: GraphError[E])
