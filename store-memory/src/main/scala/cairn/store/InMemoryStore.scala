package cairn.store

import cairn.*
import zio.*

/**
 * Ref-backed [[CheckpointStore]]. Survives for the life of the process, not beyond it.
 *
 * This is the store the test suite runs against - it enforces the same write-once rule as
 * `store-postgres` does, so a replay bug shows up here in milliseconds instead of under
 * testcontainers. It is not a no-op double; for that, `CheckpointStore.none` lives in `core`.
 *
 * One `Ref` holds everything: checkpoints, attempt records and run bindings. Every method is a
 * single `get`, `update` or `modify` on it, so each is atomic and `delete` removes a run's
 * checkpoints, attempts and binding in one step. Separate `Ref`s updated one after the other would
 * let a `bindRun` land between the removals and see a run that is half deleted. (Checkpoints and
 * attempt records remain logically separate concerns - a checkpoint means "final, replayable", an
 * attempt record means "this much was spent trying", see `AttemptRecord` - they just share a lock.)
 */
final class InMemoryStore(state: Ref[InMemoryStore.State]) extends CheckpointStore:
  import InMemoryStore.{Key, Lease}

  def get(runId: RunId, nodeId: NodeId, attempt: Attempt): IO[StoreError, Option[Checkpoint]] =
    state.get.map(_.checkpoints.get(Key(runId, nodeId, attempt)))

  /**
   * Write-once. `modify` gives the check and the insert as one atomic step, which is what a real
   * backend gets from a unique constraint rather than from a read-then-write.
   */
  def commit(checkpoint: Checkpoint): IO[StoreError, Unit] =
    state
      .modify { s =>
        val key = Key(checkpoint.runId, checkpoint.nodeId, checkpoint.attempt)
        if s.checkpoints.contains(key) then
          (
            Some(
              StoreError.AlreadyCommitted(checkpoint.runId, checkpoint.nodeId, checkpoint.attempt)
            ),
            s
          )
        else (None, s.copy(checkpoints = s.checkpoints.updated(key, checkpoint)))
      }
      .flatMap {
        case Some(err) => ZIO.fail(err)
        case None => ZIO.unit
      }

  def list(runId: RunId): IO[StoreError, Chunk[Checkpoint]] =
    state.get.map { s =>
      Chunk
        .fromIterable(s.checkpoints.collect { case (k, v) if k.runId == runId => v })
        .sortBy(c => (c.committedAt, c.nodeId.value, c.attempt.value))
    }

  def delete(runId: RunId): IO[StoreError, Unit] =
    state.update { s =>
      // The rebind audit rows stay: see `CheckpointStore.rebindHistory`.
      // The audit rows (`rebinds`, `decisions`) stay, and `nextToken` is never reset, so a lease
      // token taken before a delete cannot name a lease taken after it.
      s.copy(
        checkpoints = s.checkpoints.filterNot { case (k, _) => k.runId == runId },
        attempts = s.attempts.filterNot(_.runId == runId),
        bindings = s.bindings - runId,
        gates = s.gates.filterNot { case (k, _) => k.runId == runId },
        leases = s.leases - runId
      )
    }

  def bindRun(runId: RunId, offer: Bound): IO[StoreError, Binding] =
    state.modify { s =>
      s.bindings.get(runId) match
        case Some(bound) => (Binding.Existing(bound), s)
        case None =>
          if s.hasRun(runId) then (Binding.Orphaned, s)
          else (Binding.Fresh, s.copy(bindings = s.bindings.updated(runId, offer)))
    }

  def runBinding(runId: RunId): IO[StoreError, Option[Bound]] =
    state.get.map(_.bindings.get(runId))

  def rebindRun(
      runId: RunId,
      expected: Bound,
      replacement: Bound,
      reason: Option[String],
      at: java.time.Instant
  ): IO[StoreError, Rebind] =
    state.modify { s =>
      s.bindings.get(runId) match
        case Some(current) if current == expected =>
          val record =
            RebindRecord(runId, RebindKind.Rebind, Some(expected), replacement, reason, at)
          (
            Rebind.Rebound,
            s.copy(bindings = s.bindings.updated(runId, replacement), rebinds = s.rebinds :+ record)
          )
        case other => (Rebind.Stale(other), s)
    }

  def adoptOrphan(
      runId: RunId,
      replacement: Bound,
      reason: String,
      at: java.time.Instant
  ): IO[StoreError, Adoption] =
    state.modify { s =>
      s.bindings.get(runId) match
        case Some(bound) => (Adoption.NotOrphaned(Some(bound)), s)
        case None if !s.hasRun(runId) => (Adoption.NotOrphaned(None), s)
        case None =>
          val record = RebindRecord(runId, RebindKind.Adopt, None, replacement, Some(reason), at)
          (
            Adoption.Adopted,
            s.copy(bindings = s.bindings.updated(runId, replacement), rebinds = s.rebinds :+ record)
          )
    }

  def rebindHistory(runId: RunId): IO[StoreError, Chunk[RebindRecord]] =
    state.get.map(_.rebinds.filter(_.runId == runId))

  def evaluateGate(
      runId: RunId,
      gate: NodeId,
      attempt: Attempt,
      required: Boolean,
      at: java.time.Instant
  ): IO[StoreError, GateState] =
    state.modify { s =>
      val key = Key(runId, gate, attempt)
      s.gates.get(key) match
        case Some(existing) => (existing, s)
        case None =>
          val created = GateState(
            runId,
            gate,
            attempt,
            if required then GateStatus.Pending else GateStatus.NotRequired,
            at,
            None,
            None,
            None
          )
          (created, s.copy(gates = s.gates.updated(key, created)))
    }

  def gateState(runId: RunId, gate: NodeId, attempt: Attempt): IO[StoreError, Option[GateState]] =
    state.get.map(_.gates.get(Key(runId, gate, attempt)))

  def pendingGates(runId: RunId): IO[StoreError, Chunk[GateState]] =
    state.get.map { s =>
      Chunk.fromIterable(
        s.gates.values.filter(g => g.runId == runId && g.status == GateStatus.Pending)
      )
    }

  def decideGate(
      runId: RunId,
      gate: NodeId,
      attempt: Attempt,
      decision: Decision,
      decidedBy: String,
      reason: Option[String],
      at: java.time.Instant
  ): IO[StoreError, Decide] =
    state.modify { s =>
      val key = Key(runId, gate, attempt)
      s.gates.get(key) match
        case None => (Decide.NoSuchGate, s)
        case Some(current) if current.status != GateStatus.Pending =>
          (Decide.AlreadyDecided(current), s)
        case Some(current) =>
          val decided = current.copy(
            status = if decision == Decision.Grant then GateStatus.Granted else GateStatus.Denied,
            decidedAt = Some(at),
            decidedBy = Some(decidedBy),
            reason = reason
          )
          val record = GateDecisionRecord(runId, gate, attempt, decision, decidedBy, reason, at)
          (
            Decide.Decided,
            s.copy(gates = s.gates.updated(key, decided), decisions = s.decisions :+ record)
          )
    }

  def gateDecisions(runId: RunId): IO[StoreError, Chunk[GateDecisionRecord]] =
    state.get.map(_.decisions.filter(_.runId == runId))

  def claimRun(runId: RunId, holder: String, lease: Duration): IO[StoreError, Claim] =
    Clock.instant.flatMap { now =>
      state.modify { s =>
        s.leases.get(runId) match
          case Some(held) if now.isBefore(held.expiresAt) =>
            (Claim.Busy(held.holder, held.expiresAt), s)
          case _ =>
            val token = s.nextToken + 1
            (
              Claim.Acquired(token),
              s.copy(
                leases = s.leases.updated(runId, Lease(holder, token, now.plus(lease))),
                nextToken = token
              )
            )
      }
    }

  def renewRun(runId: RunId, token: Long, lease: Duration): IO[StoreError, Renewal] =
    Clock.instant.flatMap { now =>
      state.modify { s =>
        s.leases.get(runId) match
          case Some(held) if held.token == token =>
            (
              Renewal.Renewed,
              s.copy(leases = s.leases.updated(runId, held.copy(expiresAt = now.plus(lease))))
            )
          case other =>
            (Renewal.Lost(other.map(h => LeaseHolder(h.holder, h.expiresAt))), s)
      }
    }

  def releaseRun(runId: RunId, token: Long): IO[StoreError, Unit] =
    state.update { s =>
      s.leases.get(runId) match
        case Some(held) if held.token == token => s.copy(leases = s.leases - runId)
        case _ => s
    }

  def recordAttempt(record: AttemptRecord): IO[StoreError, Unit] =
    state.update(s => s.copy(attempts = s.attempts :+ record))

  def listAttempts(runId: RunId): IO[StoreError, Chunk[AttemptRecord]] =
    state.get.map(_.attempts.filter(_.runId == runId))

  def costs(runId: RunId): IO[StoreError, Chunk[Money]] =
    state.get.map { s =>
      Chunk.fromIterable(s.checkpoints.values.filter(_.runId == runId).flatMap(_.cost)) ++
        s.attempts.filter(_.runId == runId).flatMap(_.cost)
    }

object InMemoryStore:
  final private[store] case class Lease(holder: String, token: Long, expiresAt: java.time.Instant)

  final private[store] case class Key(runId: RunId, nodeId: NodeId, attempt: Attempt)

  final private[store] case class State(
      checkpoints: Map[Key, Checkpoint],
      attempts: Chunk[AttemptRecord],
      bindings: Map[RunId, Bound],
      rebinds: Chunk[RebindRecord],
      gates: Map[Key, GateState],
      decisions: Chunk[GateDecisionRecord],
      leases: Map[RunId, Lease],
      nextToken: Long
  ):
    def hasRun(runId: RunId): Boolean =
      checkpoints.keys.exists(_.runId == runId) || attempts.exists(_.runId == runId) ||
        gates.keys.exists(_.runId == runId)

  private[store] object State:
    val empty: State =
      State(Map.empty, Chunk.empty, Map.empty, Chunk.empty, Map.empty, Chunk.empty, Map.empty, 0L)

  /**
   * Returns `CheckpointStore`, not `InMemoryStore` - deliberately unchanged from before this turn's
   * work. Every existing test does `store <- InMemoryStore.make` then
   * `.provideEnvironment(ZEnvironment(store))` against a `CheckpointStore` requirement, and
   * `ZEnvironment` is invariant: widening this signature to `UIO[InMemoryStore]` would silently
   * infer `ZEnvironment[InMemoryStore]` at every one of those call sites and break them all. Every
   * method is on the trait itself, so nothing is lost by keeping this narrow.
   */
  val make: UIO[CheckpointStore] =
    Ref.make(State.empty).map(new InMemoryStore(_))

  val layer: ULayer[CheckpointStore] = ZLayer(make)
