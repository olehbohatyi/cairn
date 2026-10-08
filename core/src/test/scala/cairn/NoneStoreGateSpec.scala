package cairn

import zio.*
import zio.test.*

import java.time.Instant

/**
 * `CheckpointStore.none` remembers nothing, so against it a required gate is `Pending` and nothing
 * can ever be decided: a run that suspends on this store can never resume. Pinned so that is a
 * documented property and not an accident.
 */
object NoneStoreGateSpec extends ZIOSpecDefault:
  private val t = Instant.parse("2026-10-07T08:00:00Z")
  private val runId = RunId("r")
  private val gate = NodeId("g")

  def spec = suite("CheckpointStore.none and gates")(
    test("a required gate is Pending, a not-required one is NotRequired, and neither is kept") {
      val store = CheckpointStore.none
      for
        required <- store.evaluateGate(runId, gate, Attempt.first, required = true, t)
        optional <- store.evaluateGate(runId, gate, Attempt.first, required = false, t)
        kept <- store.gateState(runId, gate, Attempt.first)
        pending <- store.pendingGates(runId)
      yield assertTrue(
        required.status == GateStatus.Pending,
        optional.status == GateStatus.NotRequired,
        kept.isEmpty,
        pending.isEmpty
      )
    },
    test("nothing can be decided, so a suspended run can never resume, and nothing is audited") {
      val store = CheckpointStore.none
      for
        _ <- store.evaluateGate(runId, gate, Attempt.first, required = true, t)
        result <- store.decideGate(runId, gate, Attempt.first, Decision.Grant, "ana", None, t)
        audit <- store.gateDecisions(runId)
      yield assertTrue(result == Decide.NoSuchGate, audit.isEmpty)
    },
    test("every claim is granted, since there is no one to contend with") {
      val store = CheckpointStore.none
      for
        first <- store.claimRun(runId, "a", 1.second)
        second <- store.claimRun(runId, "b", 1.second)
        renewed <- store.renewRun(runId, 0L, 1.second)
        _ <- store.releaseRun(runId, 0L)
      yield assertTrue(
        first.isInstanceOf[Claim.Acquired],
        second.isInstanceOf[Claim.Acquired],
        renewed == Renewal.Renewed
      )
    }
  )
