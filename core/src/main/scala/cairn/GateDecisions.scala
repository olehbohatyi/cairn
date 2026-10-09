package cairn

import zio.*

/** What [[GateDecisions.decide]] found. The store's own results pass through. */
enum DecideResult:
  /** The gate was `Pending`; it holds the decision now. */
  case Decided

  /** It was not pending. `current` is what it is. Nothing changed. */
  case AlreadyDecided(current: GateState)

  /** The run is bound to a graph with that gate, but no evaluation exists at that attempt. */
  case NoSuchGate

  /**
   * The position is not a `gate` line of the graph the run is bound to, or key and segments differ.
   */
  case NotAGate

  /** The run has no binding, so there is no graph to check the position against. */
  case RunNotBound

/** Pending gates of a run, split by whether the bound graph still has them. */
enum PendingResult:
  /**
   * `live` are pending gates the bound graph has. `stale` are pending rows for positions it does
   * not have, or keys that no ordinary position encodes to: left by a graph a rebind replaced.
   * Nothing evaluates a stale row, and deciding one is refused as `NotAGate`.
   */
  case Listed(live: Chunk[PendingGate], stale: Chunk[GateState])

  case RunNotBound

/**
 * The operator surface for gate decisions. `Interpreter` never calls `decide`; `resume` does, for a
 * caller. Positions are checked against the fingerprint the run is bound to, which is a check on
 * what the operator typed: the compare-and-swap on the gate row in the store is the actual guard. A
 * rebind between the check and the swap can let a decision land for a gate the new graph no longer
 * has. That is harmless, since nothing evaluates the row.
 */
object GateDecisions:

  /** The run's pending gates, from the store, split into live and stale against the bound graph. */
  def pending(runId: RunId): ZIO[CheckpointStore, StoreError, PendingResult] =
    ZIO.serviceWithZIO[CheckpointStore] { store =>
      store.runBinding(runId).flatMap {
        case None => ZIO.succeed(PendingResult.RunNotBound)
        case Some(bound) =>
          Fingerprint.gatePositions(bound.fingerprint) match
            case Left(comparison) => ZIO.fail(StoreError.GraphMismatch(runId, comparison))
            case Right(gates) =>
              store.pendingGates(runId).map { rows =>
                def live(row: GateState): Option[PendingGate] =
                  Path
                    .decode(row.gate.value)
                    .filter(segments => gates.contains(Fingerprint.positionText(segments)))
                    .map(PendingGate(row.gate, _, row.attempt, row.evaluatedAt))
                PendingResult.Listed(
                  rows.flatMap(row => live(row).toList),
                  rows.filter(row => live(row).isEmpty)
                )
              }
      }
    }

  /**
   * Records `decision` for `gate` unless it is not a gate of the run's graph. `decidedBy` is
   * recorded and never verified.
   */
  def decide(
      runId: RunId,
      gate: PendingGate,
      decision: Decision,
      decidedBy: String,
      reason: Option[String]
  ): ZIO[CheckpointStore, StoreError, DecideResult] =
    ZIO.serviceWithZIO[CheckpointStore] { store =>
      store.runBinding(runId).flatMap {
        case None => ZIO.succeed(DecideResult.RunNotBound)
        case Some(bound) =>
          Fingerprint.gatePositions(bound.fingerprint) match
            case Left(comparison) => ZIO.fail(StoreError.GraphMismatch(runId, comparison))
            case Right(gates) =>
              val consistent = Path.decode(gate.key.value).contains(gate.segments)
              if !consistent || !gates.contains(Fingerprint.positionText(gate.segments)) then
                ZIO.succeed(DecideResult.NotAGate)
              else
                Clock.instant.flatMap { now =>
                  store
                    .decideGate(runId, gate.key, gate.attempt, decision, decidedBy, reason, now)
                    .map {
                      case Decide.Decided => DecideResult.Decided
                      case Decide.AlreadyDecided(current) => DecideResult.AlreadyDecided(current)
                      case Decide.NoSuchGate => DecideResult.NoSuchGate
                    }
                }
      }
    }
