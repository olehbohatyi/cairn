package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * The snippet under "What exists today" in the README, compiled. If this stops compiling, that
 * snippet is wrong and must change with it.
 */
object ReadmeApiSpec extends ZIOSpecDefault:

  private given Schema[Int] = Schema.primitive[Int]

  // --- README snippet starts
  private val estimate =
    Node.Effect[Any, String, Int, Int](NodeId("estimate"), i => ZIO.succeed(i * 100), summon)
  private val approve = Node.Gate(NodeId("approve"), estimate, _ > 5000)
  private val pay = Node.Effect[Any, String, Int, Int](NodeId("pay"), i => ZIO.succeed(i), summon)
  private val claim: Node[Any, String, Int, Int] = Node.Seq(NodeId("claim"), approve, pay)

  private def decideLater(
      runId: RunId,
      request: Int
  ): ZIO[CheckpointStore, StoreError | GraphError[String], Resumed[String, Int]] =
    for
      listed <- GateDecisions.pending(runId)
      gate <- listed match
        case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
        case PendingResult.RunNotBound => ZIO.dieMessage("not bound")
      resumed <- Interpreter.resume(claim, request, runId, gate, Decision.Grant, "alice", None)
    yield resumed
  // --- README snippet ends

  def spec = suite("README API")(
    test("runOrSuspend holds at the gate, resume grants it and the run finishes") {
      val runId = RunId("claim-1")
      for
        store <- InMemoryStore.make
        env = ZEnvironment[CheckpointStore](store)
        held <- RunLease
          .within(RunLease.default)(Interpreter.runOrSuspend(claim, 80, runId))
          .provideEnvironment(env)
        resumed <- decideLater(runId, 80).provideEnvironment(env)
      yield assertTrue(held.isLeft, resumed == Resumed.Ran(Right(8000)))
    }
  )
