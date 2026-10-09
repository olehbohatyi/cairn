package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * Gate decisions are checked against the graph the run is bound to, and the pending list says which
 * pending rows that graph still has. The check is advisory; the compare-and-swap on the gate row is
 * the guard.
 */
object GateDecisionsSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private type Graph = Node[Any, String, Int, Int]
  private val runId = RunId("decisions")

  private def leaf(id: String): Graph =
    Node.Effect[Any, String, Int, Int](NodeId(id), i => ZIO.succeed(i + 1), intSchema)

  private def gated(id: String, inner: Graph): Graph = Node.Gate(NodeId(id), inner, _ => true)

  private val withGate: Graph = Node.Seq(NodeId("s"), leaf("a"), gated("g", leaf("b")))

  private def held(store: CheckpointStore, graph: Graph): IO[GraphError[String], PendingGate] =
    Interpreter.runOrSuspend(graph, 1, runId).provideEnvironment(ZEnvironment(store)).flatMap {
      case Left(suspended) => ZIO.succeed(suspended.pending.head)
      case Right(_) => ZIO.dieMessage("expected the run to hold")
    }

  private def provide[A](store: CheckpointStore)(zio: ZIO[CheckpointStore, StoreError, A]) =
    zio.provideEnvironment(ZEnvironment(store))

  def spec = suite("gate decisions against the bound graph")(
    test("a held gate is listed live, with its segments, attempt and time") {
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        listed <- provide(store)(GateDecisions.pending(runId))
      yield assertTrue(
        gate.segments == List("s#1", "g"),
        listed == PendingResult.Listed(Chunk(gate), Chunk.empty)
      )
    },
    test("a run with no binding has nothing listed and nothing to decide against") {
      for
        store <- InMemoryStore.make
        listed <- provide(store)(GateDecisions.pending(runId))
        decided <- provide(store)(
          GateDecisions.decide(
            runId,
            PendingGate(NodeId("g"), List("g"), Attempt.first, java.time.Instant.EPOCH),
            Decision.Grant,
            "ana",
            None
          )
        )
      yield assertTrue(listed == PendingResult.RunNotBound, decided == DecideResult.RunNotBound)
    },
    test("deciding the gate that was listed is Decided, and again is AlreadyDecided") {
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        first <- provide(store)(GateDecisions.decide(runId, gate, Decision.Grant, "ana", None))
        again <- provide(store)(GateDecisions.decide(runId, gate, Decision.Grant, "ana", None))
        audit <- store.gateDecisions(runId)
      yield assertTrue(
        first == DecideResult.Decided,
        again.isInstanceOf[DecideResult.AlreadyDecided],
        audit.size == 1
      )
    },
    test("a position that is not a gate of the bound graph is refused, and nothing is recorded") {
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        notAGate = gate.copy(segments = List("s#0", "a"))
        result <- provide(store)(GateDecisions.decide(runId, notAGate, Decision.Grant, "ana", None))
        state <- store.gateState(runId, gate.key, gate.attempt)
        audit <- store.gateDecisions(runId)
      yield assertTrue(
        result == DecideResult.NotAGate,
        state.map(_.status) == Some(GateStatus.Pending),
        audit.isEmpty
      )
    },
    test("a real position that is not a gate is refused, with its genuine key and segments") {
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        // the Effect `a`, before the gate: a real node, a consistent key, a position in the graph
        effect = PendingGate(NodeId("s#0/a"), List("s#0", "a"), Attempt.first, gate.since)
        result <- provide(store)(GateDecisions.decide(runId, effect, Decision.Grant, "ana", None))
        audit <- store.gateDecisions(runId)
      yield assertTrue(result == DecideResult.NotAGate, audit.isEmpty)
    },
    test("a key that does not encode the segments given is refused, however real each is") {
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        // the key of the real gate, with segments of another real position
        mixed = gate.copy(segments = List("s#0", "a"))
        other = gate.copy(key = NodeId("s#0/a"))
        r1 <- provide(store)(GateDecisions.decide(runId, mixed, Decision.Grant, "ana", None))
        r2 <- provide(store)(GateDecisions.decide(runId, other, Decision.Grant, "ana", None))
      yield assertTrue(r1 == DecideResult.NotAGate, r2 == DecideResult.NotAGate)
    },
    test("a real gate position at an attempt that was never evaluated is NoSuchGate") {
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        result <- provide(store)(
          GateDecisions.decide(runId, gate.copy(attempt = Attempt(7)), Decision.Grant, "ana", None)
        )
      yield assertTrue(result == DecideResult.NoSuchGate)
    },
    test(
      "after a rebind to a graph without the gate, its pending row is stale and cannot be decided"
    ) {
      val without: Graph = Node.Seq(NodeId("s"), leaf("a"), leaf("b"))
      for
        store <- InMemoryStore.make
        gate <- held(store, withGate)
        bound <- provide(store)(GraphBinding.current(runId))
        rebound <- provide(store)(
          GraphBinding.rebind(runId, without, bound.get, Some("gate removed"))
        )
        listed <- provide(store)(GateDecisions.pending(runId))
        result <- provide(store)(GateDecisions.decide(runId, gate, Decision.Grant, "ana", None))
        row <- store.gateState(runId, gate.key, gate.attempt)
      yield listed match
        case PendingResult.Listed(live, stale) =>
          assertTrue(
            rebound.isInstanceOf[GraphBinding.RebindResult.Rebound],
            live.isEmpty,
            stale.map(_.gate) == Chunk(gate.key),
            result == DecideResult.NotAGate,
            // the row is still pending: nothing evaluates it, and nothing decided it
            row.map(_.status) == Some(GateStatus.Pending)
          )
        case PendingResult.RunNotBound => assertNever("the run is bound")
    }
  )
