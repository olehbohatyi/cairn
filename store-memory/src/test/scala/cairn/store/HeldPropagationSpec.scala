package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

import java.util.concurrent.atomic.AtomicBoolean

/**
 * A `Held` must travel up through every combinator unchanged and stop everything that would have
 * come after it. Each test holds a run at a real `Gate` whose `when` always asks for approval, and
 * resumes it the way a caller would: by deciding the pending gates and running the graph again.
 *
 * The gate wraps its inner node, so the inner node's checkpoint is keyed `<gate>/<inner>` and the
 * position a run is held at is the gate's own key.
 */
object HeldPropagationSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private type Graph = Node[Any, String, Int, Int]
  private val runId = RunId("held")

  private def counted(id: String, calls: Ref[Int]): Graph =
    Node.Effect[Any, String, Int, Int](NodeId(id), i => calls.update(_ + 1).as(i + 1), intSchema)

  private def failing(id: String): Graph =
    Node.Effect[Any, String, Int, Int](NodeId(id), _ => ZIO.fail("boom"), intSchema)

  /** `inner` behind a gate named `G<name>` that asks for approval whenever `when` holds. */
  private def gated[I](
      name: String,
      inner: Node[Any, String, I, Int],
      when: Int => Boolean = _ => true
  ): Node[Any, String, I, Int] =
    Node.Gate(NodeId(s"G$name"), inner, when)

  private def outcome(store: CheckpointStore, graph: Graph): IO[GraphError[String], Outcome[Int]] =
    Interpreter.runOutcome(graph, 1, runId).provideEnvironment(ZEnvironment(store))

  private def heldKeys(o: Outcome[Int]): Chunk[String] = o match
    case Outcome.Held(at) => at.map(_.key)
    case Outcome.Done(_) => Chunk.empty

  private def heldAttempts(o: Outcome[Int]): Chunk[Attempt] = o match
    case Outcome.Held(at) => at.map(_.attempt)
    case Outcome.Done(_) => Chunk.empty

  private def stored[A](effect: IO[StoreError, A]): UIO[A] =
    effect.mapError(e => new RuntimeException(e.toString)).orDie

  private def listed(store: CheckpointStore): UIO[Chunk[Checkpoint]] = stored(store.list(runId))

  private def keys(store: CheckpointStore): UIO[Chunk[String]] =
    listed(store).map(_.map(_.nodeId.value))

  private def pendingKeys(store: CheckpointStore): UIO[Chunk[String]] =
    stored(store.pendingGates(runId)).map(_.map(_.gate.value))

  /** Grants every pending gate, as an approver would before the run is run again. */
  private def grantAll(store: CheckpointStore): UIO[Unit] =
    for
      gates <- stored(store.pendingGates(runId))
      now <- Clock.instant
      _ <- ZIO.foreachDiscard(gates)(g =>
        stored(store.decideGate(runId, g.gate, g.attempt, Decision.Grant, "test", None, now))
      )
    yield ()

  def spec = suite("a Held is never swallowed")(
    test("Seq: a held left stops the right, and holding again replays the left") {
      for
        store <- InMemoryStore.make
        left <- Ref.make(0)
        right <- Ref.make(0)
        graph = Node.Seq(NodeId("s"), gated("h", counted("h", left)), counted("r", right))
        first <- outcome(store, graph)
        again <- outcome(store, graph)
        committed <- keys(store)
        pending <- pendingKeys(store)
        ranLeft <- left.get
        ranRight <- right.get
      yield assertTrue(
        // the inner node committed, under the gate; nothing after it did
        committed.size == 1,
        pending.size == 1,
        heldKeys(first) == pending,
        again == first,
        ranLeft == 1,
        ranRight == 0
      )
    },
    test("FanOut: a held branch lets its siblings finish, then holds without joining") {
      for
        store <- InMemoryStore.make
        a <- Ref.make(0)
        h <- Ref.make(0)
        b <- Ref.make(0)
        joined = new AtomicBoolean(false)
        graph = Node.FanOut[Any, String, Int, Int](
          NodeId("f"),
          NonEmptyChunk(counted("a", a), gated("h", counted("h", h)), counted("b", b)),
          _ =>
            joined.set(true)
            0
        )
        result <- outcome(store, graph)
        committed <- keys(store)
        pending <- pendingKeys(store)
        ranA <- a.get
        ranB <- b.get
      yield assertTrue(
        committed.size == 3,
        pending.size == 1,
        heldKeys(result) == pending,
        ranA == 1,
        ranB == 1,
        !joined.get
      )
    },
    test("FanOut: two held branches are both reported, in branch order") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        graph = Node.FanOut[Any, String, Int, Int](
          NodeId("f"),
          NonEmptyChunk(
            gated("x", counted("x", calls)),
            counted("y", calls),
            gated("z", counted("z", calls))
          ),
          _ => 0
        )
        result <- outcome(store, graph)
      yield result match
        case Outcome.Held(at) =>
          assertTrue(at.size == 2, at(0).key.contains("Gx"), at(1).key.contains("Gz"))
        case Outcome.Done(_) => assertNever("expected Held")
    },
    test("FanOut: held positions follow branch index, not completion order or string order") {
      // 11 branches: by string "f#10" sorts before "f#2", and the branch at index 10 finishes
      // first because the branch at index 2 waits for it. Only branch index gives [h2, h10].
      for
        store <- InMemoryStore.make
        release <- Promise.make[Nothing, Unit]
        calls <- Ref.make(0)
        branches = Chunk.tabulate(11) {
          case 2 =>
            gated(
              "h2",
              Node.Effect[Any, String, Int, Int](NodeId("h2"), i => release.await.as(i), intSchema)
            )
          case 10 =>
            gated(
              "h10",
              Node.Effect[Any, String, Int, Int](
                NodeId("h10"),
                i => release.succeed(()).as(i),
                intSchema
              )
            )
          case i => counted(s"b$i", calls)
        }
        graph = Node.FanOut[Any, String, Int, Int](
          NodeId("f"),
          NonEmptyChunk(branches.head, branches.tail*),
          _ => 0
        )
        result <- outcome(store, graph)
      yield result match
        case Outcome.Held(at) =>
          assertTrue(at.size == 2, at(0).key.contains("Gh2"), at(1).key.contains("Gh10"))
        case Outcome.Done(_) => assertNever("expected Held")
    },
    test("FanOut: a failing branch still wins over a held one") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        graph = Node.FanOut[Any, String, Int, Int](
          NodeId("f"),
          NonEmptyChunk(gated("h", counted("h", calls)), failing("bad")),
          _ => 0
        )
        result <- outcome(store, graph).either
      yield assertTrue(result == Left(GraphError.NodeFailed(NodeId("bad"), "boom")))
    },
    test(
      "FanOut: a failing branch interrupts a slow held sibling, whose work is not checkpointed"
    ) {
      // Pins the caveat to "siblings finish": that holds only when no branch fails first.
      for
        store <- InMemoryStore.make
        slow = gated(
          "h",
          Node.Effect[Any, String, Int, Int](NodeId("h"), _ => ZIO.never, intSchema)
        )
        graph = Node.FanOut[Any, String, Int, Int](
          NodeId("f"),
          NonEmptyChunk(slow, failing("bad")),
          _ => 0
        )
        result <- outcome(store, graph).either
        committed <- keys(store)
        pending <- pendingKeys(store)
      yield assertTrue(
        result == Left(GraphError.NodeFailed(NodeId("bad"), "boom")),
        committed.isEmpty,
        pending.isEmpty
      )
    } @@ TestAspect.timeout(10.seconds),
    test("Loop: a held body runs no accept and does not advance the attempt; resume carries on") {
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
          gated("l", loopBody),
          _ => accepts.update(_ + 1).as(true),
          max = 3
        )
        first <- outcome(store, graph)
        checkpoints <- listed(store)
        pending <- pendingKeys(store)
        acceptsWhileHeld <- accepts.get
        _ <- grantAll(store)
        resumed <- outcome(store, graph)
        bodyRuns <- body.get
        acceptRuns <- accepts.get
      yield assertTrue(
        heldKeys(first) == pending,
        // one checkpoint, at the first attempt: no verdict row, no second attempt
        checkpoints.size == 1,
        checkpoints.head.attempt == Attempt.first,
        acceptsWhileHeld == 0,
        resumed == Outcome.Done(1),
        bodyRuns == 1,
        acceptRuns == 1
      )
    },
    test("Loop: a hold at attempt 1 replays attempt 0 and its verdict, and judges attempt 1 once") {
      for
        store <- InMemoryStore.make
        bodyRuns <- Ref.make(0)
        accepted <- Ref.make(Chunk.empty[Int])
        loopBody = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
          NodeId("l"),
          { case (_, feedback) =>
            bodyRuns.update(_ + 1).as(if feedback.isEmpty then 10 else 11)
          },
          intSchema
        )
        // attempt 0 produces 10, which needs no approval; attempt 1 produces 11, which does
        graph: Graph = Node.Loop[Any, String, Int, Int](
          NodeId("loop"),
          gated("l", loopBody, when = _ == 11),
          out => accepted.update(_ :+ out).as(out == 11),
          max = 3
        )
        first <- outcome(store, graph)
        checkpoints <- listed(store)
        pending <- pendingKeys(store)
        _ <- grantAll(store)
        resumed <- outcome(store, graph)
        bodies <- bodyRuns.get
        verdicts <- accepted.get
      yield assertTrue(
        // body 0, the verdict on it, and body 1, which is behind the held gate
        checkpoints.size == 3,
        checkpoints.count(_.attempt == Attempt.first.next) == 1,
        heldKeys(first) == pending,
        // the hold names the attempt it happened at, not attempt 0
        heldAttempts(first) == Chunk(Attempt.first.next),
        resumed == Outcome.Done(11),
        // each body ran once and each verdict was computed once: attempt 0's was replayed
        bodies == 2,
        verdicts == Chunk(10, 11)
      )
    },
    test("Verify: a held inner calls no judge; resume judges once") {
      for
        store <- InMemoryStore.make
        inner <- Ref.make(0)
        judged <- Ref.make(0)
        judge = new Node.Verify.Judge[Any, String, Int]:
          def check(output: Int): IO[String, Boolean] = judged.update(_ + 1).as(true)
        graph: Graph = Node.Verify(NodeId("v"), gated("i", counted("i", inner)), judge)
        first <- outcome(store, graph)
        committed <- keys(store)
        pending <- pendingKeys(store)
        judgedWhileHeld <- judged.get
        _ <- grantAll(store)
        resumed <- outcome(store, graph)
        innerRuns <- inner.get
        judgeRuns <- judged.get
      yield assertTrue(
        heldKeys(first) == pending,
        committed.size == 1,
        judgedWhileHeld == 0,
        resumed == Outcome.Done(2),
        innerRuns == 1,
        judgeRuns == 1
      )
    },
    test("the public run fails a held gate as AwaitingApproval, and runOrSuspend returns it") {
      for
        store <- InMemoryStore.make
        calls <- Ref.make(0)
        graph = gated("h", counted("h", calls))
        env = ZEnvironment(store)
        viaRun <- Interpreter.run(graph, 1, runId).provideEnvironment(env).either
        viaSuspend <- Interpreter.runOrSuspend(graph, 1, runId).provideEnvironment(env)
        pending <- stored(store.pendingGates(runId))
      yield (viaRun, viaSuspend) match
        case (Left(GraphError.AwaitingApproval(a)), Left(b)) =>
          assertTrue(
            a == b,
            a.runId == runId,
            a.pending.size == 1,
            a.pending.head.key == pending.head.gate,
            a.pending.head.segments == List("Gh"),
            a.pending.head.attempt == Attempt.first,
            a.pending.head.since == pending.head.evaluatedAt
          )
        case other => assertNever(s"expected a suspension from both, got $other")
    }
  )
