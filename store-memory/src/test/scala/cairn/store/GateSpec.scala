package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

import java.util.concurrent.atomic.AtomicInteger

/**
 * What an interpreted `Gate` does with each evaluation: pass on `NotRequired` and `Granted`, hold
 * on `Pending`, fail on `Denied`. The evaluation is read from the store, and `when` is called only
 * when there is none, so it is never called on a replay and an edit to it between a suspend and a
 * resume changes nothing for a gate already evaluated.
 */
object GateSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private type Graph = Node[Any, String, Int, Int]
  private val runId = RunId("gate")

  private def counted(calls: Ref[Int]): Graph =
    Node.Effect[Any, String, Int, Int](NodeId("n"), i => calls.update(_ + 1).as(i + 1), intSchema)

  private def gate(inner: Graph, when: Int => Boolean): Graph = Node.Gate(NodeId("g"), inner, when)

  private def run(store: CheckpointStore, graph: Graph) =
    Interpreter.runOrSuspend(graph, 1, runId).provideEnvironment(ZEnvironment(store))

  private def stored[A](effect: IO[StoreError, A]): UIO[A] =
    effect.mapError(e => new RuntimeException(e.toString)).orDie

  private def decide(store: CheckpointStore, decision: Decision, by: String, why: Option[String]) =
    for
      gates <- stored(store.pendingGates(runId))
      now <- Clock.instant
      results <- ZIO.foreach(gates)(g =>
        stored(store.decideGate(runId, g.gate, g.attempt, decision, by, why, now))
      )
    yield results

  def spec = suite("an interpreted Gate")(
    test("a gate that is not required passes the output on, and the evaluation is stored") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        result <- run(store, gate(counted(calls), _ => false))
        gates <- stored(store.pendingGates(runId))
        state <- stored(store.gateState(runId, NodeId("g"), Attempt.first))
      yield assertTrue(
        result == Right(2),
        gates.isEmpty,
        state.map(_.status) == Some(GateStatus.NotRequired)
      )
    },
    test("a required gate holds; once granted the run carries on and the inner node ran once") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        graph = gate(counted(calls), _ => true)
        held <- run(store, graph)
        granted <- decide(store, Decision.Grant, "ana", None)
        resumed <- run(store, graph)
        ran <- calls.get
      yield assertTrue(
        held.isLeft,
        granted == Chunk(Decide.Decided),
        resumed == Right(2),
        ran == 1
      )
    },
    test("a denied gate fails the run with ApprovalDenied, naming the gate, who and why") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        graph = gate(counted(calls), _ => true)
        _ <- run(store, graph)
        _ <- decide(store, Decision.Deny, "bo", Some("too large"))
        result <- run(store, graph).either
        ran <- calls.get
      yield assertTrue(
        result == Left(GraphError.ApprovalDenied(NodeId("g"), "bo", Some("too large"))),
        ran == 1
      )
    },
    test("a denial inside a loop does not retry the body") {
      for
        store <- InMemoryStore.make
        body <- Ref.make(0)
        accepts <- Ref.make(0)
        loopBody = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
          NodeId("l"),
          { case (i, _) => body.update(_ + 1).as(i) },
          intSchema
        )
        graph: Graph = Node.Loop[Any, String, Int, Int](
          NodeId("loop"),
          Node.Gate(NodeId("g"), loopBody, _ => true),
          _ => accepts.update(_ + 1).as(false),
          max = 5
        )
        _ <- run(store, graph)
        _ <- decide(store, Decision.Deny, "bo", None)
        result <- run(store, graph).either
        bodies <- body.get
        verdicts <- accepts.get
      yield assertTrue(
        result == Left(GraphError.ApprovalDenied(NodeId("g"), "bo", None)),
        bodies == 1,
        verdicts == 0
      )
    },
    test("when is called once, on the first evaluation, and never on a replay") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        asked = new AtomicInteger(0)
        graph = gate(counted(calls), _ => asked.incrementAndGet() > 0)
        _ <- run(store, graph)
        _ <- run(store, graph)
        _ <- decide(store, Decision.Grant, "ana", None)
        _ <- run(store, graph)
      yield assertTrue(asked.get == 1)
    },
    test("a when edited between suspend and resume changes nothing for an evaluated gate") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        // the same structure, so the graph guard accepts both; only the closure differs
        required = gate(counted(calls), _ => true)
        notRequired = gate(counted(calls), _ => false)
        held <- run(store, required)
        _ <- decide(store, Decision.Grant, "ana", None)
        resumed <- run(store, notRequired)
      yield assertTrue(held.isLeft, resumed == Right(2))
    },
    test("a when that throws dies before any evaluation is stored, so the gate does not pass") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        exit <- run(store, gate(counted(calls), _ => sys.error("when failed"))).exit
        state <- stored(store.gateState(runId, NodeId("g"), Attempt.first))
        pending <- stored(store.pendingGates(runId))
      yield assertTrue(exit.causeOption.exists(_.isDie), state.isEmpty, pending.isEmpty)
    },
    test("an edit that now requires approval does not hold a gate already found unnecessary") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        first <- run(store, gate(counted(calls), _ => false))
        again <- run(store, gate(counted(calls), _ => true))
      yield assertTrue(first == Right(2), again == Right(2))
    },
    test("an outer gate is not evaluated while the gate inside it holds") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        inner = Node.Gate(NodeId("inner"), counted(calls), (_: Int) => true)
        outer: Graph = Node.Gate(NodeId("outer"), inner, (_: Int) => true)
        held <- run(store, outer)
        first <- stored(store.pendingGates(runId))
        _ <- decide(store, Decision.Grant, "ana", None)
        second <- run(store, outer)
        secondPending <- stored(store.pendingGates(runId))
      yield (held, second) match
        case (Left(a), Left(b)) =>
          assertTrue(
            // only the inner gate existed while it held; the outer appears once the inner passes
            first.size == 1,
            a.pending.size == 1,
            secondPending.size == 1,
            b.pending.head.segments == List("outer"),
            a.pending.head.segments == List("outer", "inner")
          )
        case other => assertNever(s"expected two holds, got $other")
    },
    test("a retried decision is AlreadyDecided and the run still carries on") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        graph = gate(counted(calls), _ => true)
        _ <- run(store, graph)
        first <- decide(store, Decision.Grant, "ana", None)
        gates <- stored(store.gateState(runId, NodeId("g"), Attempt.first))
        now <- Clock.instant
        retry <- stored(
          store.decideGate(runId, NodeId("g"), Attempt.first, Decision.Grant, "ana", None, now)
        )
        opposite <- stored(
          store.decideGate(runId, NodeId("g"), Attempt.first, Decision.Deny, "bo", None, now)
        )
        resumed <- run(store, graph)
      yield assertTrue(
        first == Chunk(Decide.Decided),
        retry == Decide.AlreadyDecided(gates.get),
        opposite == Decide.AlreadyDecided(gates.get),
        resumed == Right(2)
      )
    }
  )
