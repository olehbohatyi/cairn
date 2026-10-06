package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * `Interpreter.run` binds a run to its graph's fingerprint before any node runs, and refuses a
 * graph that is not the run's own. The cases that matter are the ones where, without the guard, a
 * renamed, inserted or removed node finds no checkpoint and runs again: each is checked with an
 * execution counter, and with the attempts and checkpoints the store holds, so "refused before
 * anything ran" is asserted and not assumed. No network calls - CLAUDE.md invariant #4.
 */
object GraphBindingSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private given stringSchema: Schema[String] = Schema.primitive[String]

  private type Graph = Node[Any, Nothing, Int, Int]

  private def counted(id: String, calls: Ref[Int]): Node.Effect[Any, Nothing, Int, Int] =
    Node.Effect(NodeId(id), i => calls.update(_ + 1).as(i * 2), intSchema)

  private def seq(id: String, left: Graph, right: Graph): Graph = Node.Seq(NodeId(id), left, right)

  private def fan(id: String, branches: Seq[Graph]): Graph =
    Node.FanOut(NodeId(id), NonEmptyChunk(branches.head, branches.tail*), rs => rs.length)

  private def looping(max: Int, calls: Ref[Int]): Graph =
    val body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
      NodeId("l"),
      { case (i, _) => calls.update(_ + 1).as(i) },
      intSchema
    )
    Node.Loop(NodeId("l"), body, (_: Int) => ZIO.succeed(true), max)

  private def verified(timeout: Option[Duration], calls: Ref[Int]): Graph =
    val judge = new Node.Verify.Judge[Any, Nothing, Int]:
      def check(output: Int): UIO[Boolean] = ZIO.succeed(true)
    Node.Verify(NodeId("v"), counted("v", calls), judge, timeout)

  private def runIn(store: CheckpointStore, graph: Graph, run: String) =
    Interpreter.run(graph, 1, RunId(run)).provideEnvironment(ZEnvironment(store)).either

  private def mismatch(run: String, root: String, comparison: Fingerprint.Comparison) =
    Left(GraphError.StoreFailed(NodeId(root), StoreError.GraphMismatch(RunId(run), comparison)))

  private def different(diffs: Fingerprint.Difference*) =
    Fingerprint.Comparison.Different(Chunk.fromIterable(diffs), hidden = 0)

  def spec = suite("a run is bound to its graph")(
    test("the same graph under its own RunId resumes, and the run is bound to its fingerprint") {
      for
        a <- Ref.make(0)
        b <- Ref.make(0)
        store <- InMemoryStore.make
        graph = seq("s", counted("a", a), counted("b", b))
        first <- runIn(store, graph, "r")
        second <- runIn(store, graph, "r")
        bound <- store.runBinding(RunId("r"))
        ranA <- a.get
        ranB <- b.get
      yield assertTrue(
        first == Right(4),
        second == Right(4),
        bound == Some(Fingerprint.of(graph).text),
        ranA == 1,
        ranB == 1
      )
    },
    test("a renamed node is refused before any node runs, so nothing is billed again") {
      for
        a <- Ref.make(0)
        b <- Ref.make(0)
        renamed <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runIn(store, seq("s", counted("a", a), counted("b", b)), "r")
        before <- store.list(RunId("r"))
        second <- runIn(store, seq("s", counted("a", a), counted("b2", renamed)), "r")
        after <- store.list(RunId("r"))
        attempts <- store.listAttempts(RunId("r"))
        ranRenamed <- renamed.get
        ranA <- a.get
      yield assertTrue(
        second == mismatch(
          "r",
          "s",
          different(
            Fingerprint.Difference.Missing("[\"s#1\",\"b\"]"),
            Fingerprint.Difference.Extra("[\"s#1\",\"b2\"]")
          )
        ),
        ranRenamed == 0,
        ranA == 1,
        after.size == before.size,
        attempts.isEmpty
      )
    },
    test("a node added under a FanOut is refused as Extra, one taken away as Missing") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        two = fan("f", Seq(counted("x", calls), counted("y", calls)))
        three = fan("f", Seq(counted("x", calls), counted("y", calls), counted("z", calls)))
        _ <- runIn(store, two, "grow")
        grown <- runIn(store, three, "grow")
        _ <- runIn(store, three, "shrink")
        shrunk <- runIn(store, two, "shrink")
      yield assertTrue(
        grown == mismatch("grow", "f", different(Fingerprint.Difference.Extra("[\"f#2\",\"z\"]"))),
        shrunk == mismatch(
          "shrink",
          "f",
          different(Fingerprint.Difference.Missing("[\"f#2\",\"z\"]"))
        )
      )
    },
    test("a node whose output schema changed is refused as Changed on `schema`") {
      val asString = Node.Effect[Any, Nothing, Int, String](
        NodeId("a"),
        _ => ZIO.succeed(""),
        stringSchema
      )
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runIn(store, counted("a", calls), "r")
        second <- Interpreter
          .run(asString, 1, RunId("r"))
          .provideEnvironment(ZEnvironment(store))
          .either
      yield assertTrue(
        second == mismatch(
          "r",
          "a",
          different(Fingerprint.Difference.Changed("[\"a\"]", "schema", "\"int\"", "\"string\""))
        )
      )
    },
    test("Loop.max and Verify.timeout may change between runs of one RunId: tuning, not meaning") {
      for
        loopCalls <- Ref.make(0)
        verifyCalls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runIn(store, looping(2, loopCalls), "loop")
        loop <- runIn(store, looping(50, loopCalls), "loop")
        _ <- runIn(store, verified(None, verifyCalls), "verify")
        verify <- runIn(store, verified(Some(Duration.fromSeconds(30)), verifyCalls), "verify")
        ranLoop <- loopCalls.get
        ranVerify <- verifyCalls.get
      yield assertTrue(loop == Right(1), verify == Right(2), ranLoop == 1, ranVerify == 1)
    },
    test(
      "LIMIT: a graph that differs only in a closure is not noticed, and replays the old value"
    ) {
      // The fingerprint cannot see inside `run`. Same id, same output type, different body: the
      // second graph's body never runs and the first graph's value is returned (the `Right(6)`
      // where that graph alone gives `500`, CLAUDE.md, Open decisions). Only a caller-supplied
      // version would catch it.
      val plusOne =
        Node.Effect[Any, Nothing, Int, Int](NodeId("a"), i => ZIO.succeed(i + 5), intSchema)
      for
        ran <- Ref.make(0)
        times500 = Node.Effect[Any, Nothing, Int, Int](
          NodeId("a"),
          i => ran.update(_ + 1).as(i * 500),
          intSchema
        )
        store <- InMemoryStore.make
        first <- runIn(store, plusOne, "r")
        second <- runIn(store, times500, "r")
        ranSecond <- ran.get
      yield assertTrue(first == Right(6), second == Right(6), ranSecond == 0)
    },
    test("a run with a hand-committed checkpoint and no binding is refused, not adopted") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- store.commit(
          Checkpoint(
            RunId("r"),
            NodeId("a"),
            Attempt.first,
            intSchema.toDynamic(7),
            None,
            None,
            java.time.Instant.EPOCH
          )
        )
        result <- runIn(store, counted("a", calls), "r")
        ran <- calls.get
        bound <- store.runBinding(RunId("r"))
      yield assertTrue(
        result == Left(GraphError.StoreFailed(NodeId("a"), StoreError.BindingMissing(RunId("r")))),
        ran == 0,
        bound.isEmpty
      )
    },
    test("a stored text of another format version is refused as FormatChanged") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- store
          .bindRun(RunId("r"), "cairn-graph-fingerprint 2\n[\"a\"]\teffect\t\"int\"\textra\n")
        result <- runIn(store, counted("a", calls), "r")
        ran <- calls.get
      yield assertTrue(
        result == mismatch("r", "a", Fingerprint.Comparison.FormatChanged(2, 1)),
        ran == 0
      )
    },
    test("a stored text that is not a fingerprint is refused as Unreadable") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- store.bindRun(RunId("r"), "garbage")
        result <- runIn(store, counted("a", calls), "r")
        ran <- calls.get
      yield assertTrue(
        result.left.exists {
          case GraphError.StoreFailed(
                _,
                StoreError.GraphMismatch(_, Fingerprint.Comparison.Unreadable(_))
              ) =>
            true
          case _ => false
        },
        ran == 0
      )
    },
    test("two different graphs starting together under one RunId: one runs, the other is refused") {
      ZIO
        .foreach(0 until 200) { i =>
          val run = s"race-$i"
          for
            ranA <- Ref.make(0)
            ranB <- Ref.make(0)
            store <- InMemoryStore.make
            results <- runIn(store, seq("s", counted("a", ranA), counted("x", ranA)), run)
              .zipPar(runIn(store, seq("s", counted("b", ranB), counted("x", ranB)), run))
            a <- ranA.get
            b <- ranB.get
            refused = (r: Either[GraphError[Nothing], Int]) =>
              r.left.exists {
                case GraphError.StoreFailed(_, _: StoreError.GraphMismatch) => true
                case _ => false
              }
          yield (results._1.isRight != results._2.isRight) &&
            (refused(results._1) || refused(results._2)) &&
            (a == 0 || b == 0)
        }
        .map(all => assertTrue(all.forall(identity)))
    },
    test("against CheckpointStore.none the guard is a no-op: any graph runs under any RunId") {
      for
        calls <- Ref.make(0)
        first <- runIn(CheckpointStore.none, counted("a", calls), "r")
        second <- runIn(
          CheckpointStore.none,
          seq("s", counted("a", calls), counted("b", calls)),
          "r"
        )
      yield assertTrue(first == Right(2), second == Right(4))
    }
  )
