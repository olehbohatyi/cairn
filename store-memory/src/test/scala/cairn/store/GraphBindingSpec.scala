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

  private def v(name: String, version: String): GraphVersion =
    GraphVersion.of(name, version).toOption.get

  private def runVersioned(
      store: CheckpointStore,
      graph: Graph,
      run: String,
      version: Option[GraphVersion]
  ) =
    val effect = runIn(store, graph, run)
    version.fold(effect)(GraphVersion.within(_)(effect))

  private def versionMismatch(
      run: String,
      root: String,
      stored: Option[GraphVersion],
      supplied: Option[GraphVersion],
      structure: Fingerprint.Comparison
  ) =
    Left(
      GraphError.StoreFailed(
        NodeId(root),
        StoreError.VersionMismatch(RunId(run), stored, supplied, structure)
      )
    )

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
        bound == Some(Bound(Fingerprint.of(graph).text, None)),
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
          .bindRun(
            RunId("r"),
            Bound("cairn-graph-fingerprint 2\n[\"a\"]\teffect\t\"int\"\textra\n", None)
          )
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
        _ <- store.bindRun(RunId("r"), Bound("garbage", None))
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
    },
    // ---- versions: compared first, with the structure always worked out and attached ----
    test("the same version on both runs resumes") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        graph = counted("a", calls)
        first <- runVersioned(store, graph, "r", Some(v("claims", "3")))
        second <- runVersioned(store, graph, "r", Some(v("claims", "3")))
        ran <- calls.get
      yield assertTrue(first == Right(2), second == Right(2), ran == 1)
    },
    test(
      "another version with the same structure is refused, and the error says the structure is unchanged"
    ) {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runVersioned(store, counted("a", calls), "r", Some(v("claims", "3")))
        second <- runVersioned(store, counted("a", calls), "r", Some(v("claims", "4")))
        ran <- calls.get
      yield assertTrue(
        second == versionMismatch(
          "r",
          "a",
          Some(v("claims", "3")),
          Some(v("claims", "4")),
          Fingerprint.Comparison.Same
        ),
        ran == 1,
        second.left.exists {
          case GraphError.StoreFailed(_, e) => e.describe.contains("structure unchanged")
          case _ => false
        }
      )
    },
    test("the same version with another structure is a GraphMismatch, not a VersionMismatch") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runVersioned(
          store,
          seq("s", counted("a", calls), counted("b", calls)),
          "r",
          Some(v("claims", "3"))
        )
        second <- runVersioned(
          store,
          seq("s", counted("a", calls), counted("b2", calls)),
          "r",
          Some(v("claims", "3"))
        )
      yield assertTrue(
        second == mismatch(
          "r",
          "s",
          different(
            Fingerprint.Difference.Missing("[\"s#1\",\"b\"]"),
            Fingerprint.Difference.Extra("[\"s#1\",\"b2\"]")
          )
        )
      )
    },
    test(
      "another version and another structure: the VersionMismatch carries the structural difference"
    ) {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runVersioned(
          store,
          seq("s", counted("a", calls), counted("b", calls)),
          "r",
          Some(v("claims", "3"))
        )
        second <- runVersioned(
          store,
          seq("s", counted("a", calls), counted("b2", calls)),
          "r",
          Some(v("claims", "4"))
        )
      yield assertTrue(
        second == versionMismatch(
          "r",
          "s",
          Some(v("claims", "3")),
          Some(v("claims", "4")),
          different(
            Fingerprint.Difference.Missing("[\"s#1\",\"b\"]"),
            Fingerprint.Difference.Extra("[\"s#1\",\"b2\"]")
          )
        )
      )
    },
    test("another name with the same version string is refused") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runVersioned(store, counted("a", calls), "r", Some(v("claims", "3")))
        second <- runVersioned(store, counted("a", calls), "r", Some(v("fraud", "3")))
      yield assertTrue(
        second == versionMismatch(
          "r",
          "a",
          Some(v("claims", "3")),
          Some(v("fraud", "3")),
          Fingerprint.Comparison.Same
        )
      )
    },
    test("a run bound with a version is refused when none is given, and the reverse") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        _ <- runVersioned(store, counted("a", calls), "with", Some(v("claims", "3")))
        omitted <- runVersioned(store, counted("a", calls), "with", None)
        _ <- runVersioned(store, counted("a", calls), "without", None)
        supplied <- runVersioned(store, counted("a", calls), "without", Some(v("claims", "3")))
      yield assertTrue(
        omitted == versionMismatch(
          "with",
          "a",
          Some(v("claims", "3")),
          None,
          Fingerprint.Comparison.Same
        ),
        supplied == versionMismatch(
          "without",
          "a",
          None,
          Some(v("claims", "3")),
          Fingerprint.Comparison.Same
        )
      )
    },
    test(
      "the closure-only change the fingerprint cannot see is refused once the caller bumps the version"
    ) {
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
        _ <- runVersioned(store, plusOne, "r", Some(v("claims", "1")))
        unbumped <- runVersioned(store, times500, "r", Some(v("claims", "1")))
        bumped <- runVersioned(store, times500, "r", Some(v("claims", "2")))
        ranBody <- ran.get
      yield assertTrue(
        unbumped == Right(6),
        bumped.left.exists {
          case GraphError.StoreFailed(_, _: StoreError.VersionMismatch) => true
          case _ => false
        },
        ranBody == 0
      )
    },
    // ---- GraphBinding: the sanctioned way past the guard ----
    test(
      "rebind to a graph with a new node reports the structure it overrode, then the run resumes"
    ) {
      for
        x <- Ref.make(0)
        y <- Ref.make(0)
        z <- Ref.make(0)
        store <- InMemoryStore.make
        two = fan("f", Seq(counted("x", x), counted("y", y)))
        three = fan("f", Seq(counted("x", x), counted("y", y), counted("z", z)))
        _ <- runIn(store, two, "r")
        expected = Bound(Fingerprint.of(two).text, None)
        refused <- runIn(store, three, "r")
        rebound <- GraphBinding
          .rebind(RunId("r"), three, expected, Some("added z"))
          .provideEnvironment(ZEnvironment(store))
        resumed <- runIn(store, three, "r")
        oldGraph <- runIn(store, two, "r")
        history <- store.rebindHistory(RunId("r"))
        ranX <- x.get
        ranY <- y.get
        ranZ <- z.get
      yield assertTrue(
        refused.isLeft,
        rebound == GraphBinding.RebindResult.Rebound(
          Fingerprint.compare(expected.fingerprint, Fingerprint.of(three)),
          Bound(Fingerprint.of(three).text, None)
        ),
        rebound == GraphBinding.RebindResult.Rebound(
          different(Fingerprint.Difference.Extra("[\"f#2\",\"z\"]")),
          Bound(Fingerprint.of(three).text, None)
        ),
        resumed == Right(3),
        // the committed branches are replayed, not run again; only the new one runs
        ranX == 1,
        ranY == 1,
        ranZ == 1,
        // the binding moved: the old graph is now the one refused
        oldGraph.isLeft,
        history.map(_.reason) == Chunk(Some("added z"))
      )
    },
    test(
      "a rebind that only moves the version overrides an unchanged structure, and records both versions"
    ) {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        graph = counted("a", calls)
        _ <- runVersioned(store, graph, "r", Some(v("claims", "3")))
        expected = Bound(Fingerprint.of(graph).text, Some(v("claims", "3")))
        rebound <- GraphVersion
          .within(v("claims", "4"))(GraphBinding.rebind(RunId("r"), graph, expected))
          .provideEnvironment(ZEnvironment(store))
        resumed <- runVersioned(store, graph, "r", Some(v("claims", "4")))
        history <- store.rebindHistory(RunId("r"))
        ran <- calls.get
      yield assertTrue(
        rebound == GraphBinding.RebindResult.Rebound(
          Fingerprint.Comparison.Same,
          Bound(Fingerprint.of(graph).text, Some(v("claims", "4")))
        ),
        resumed == Right(2),
        ran == 1,
        history.map(r => (r.old.flatMap(_.version), r.replacement.version)) ==
          Chunk((Some(v("claims", "3")), Some(v("claims", "4"))))
      )
    },
    test("a rebind made outside `within` reports the version it dropped in what it wrote") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        graph = counted("a", calls)
        _ <- runVersioned(store, graph, "r", Some(v("claims", "3")))
        expected = Bound(Fingerprint.of(graph).text, Some(v("claims", "3")))
        rebound <- GraphBinding
          .rebind(RunId("r"), graph, expected)
          .provideEnvironment(ZEnvironment(store))
        bound <- store.runBinding(RunId("r"))
        versioned <- runVersioned(store, graph, "r", Some(v("claims", "3")))
      yield assertTrue(
        // the structure is unchanged, so `overridden` shows nothing wrong
        rebound == GraphBinding.RebindResult.Rebound(
          Fingerprint.Comparison.Same,
          Bound(Fingerprint.of(graph).text, None)
        ),
        bound == Some(Bound(Fingerprint.of(graph).text, None)),
        // and the run now refuses the version it was bound under
        versioned.isLeft
      )
    },
    test("a stale rebind changes nothing: the new graph is still refused and no audit row exists") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        graph = counted("a", calls)
        _ <- runIn(store, graph, "r")
        wrong = Bound("not the bound text", None)
        stale <- GraphBinding
          .rebind(RunId("r"), counted("renamed", calls), wrong)
          .provideEnvironment(ZEnvironment(store))
        bound <- store.runBinding(RunId("r"))
        history <- store.rebindHistory(RunId("r"))
      yield assertTrue(
        stale == GraphBinding.RebindResult.Stale(Some(Bound(Fingerprint.of(graph).text, None))),
        bound == Some(Bound(Fingerprint.of(graph).text, None)),
        history.isEmpty
      )
    },
    test("adoptOrphan lets a run whose binding was lost proceed, with a reason on record") {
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
        refused <- runIn(store, counted("a", calls), "r")
        adopted <- GraphBinding
          .adoptOrphan(RunId("r"), counted("a", calls), "restored from backup without cairn_run")
          .provideEnvironment(ZEnvironment(store))
        resumed <- runIn(store, counted("a", calls), "r")
        history <- store.rebindHistory(RunId("r"))
        ran <- calls.get
      yield assertTrue(
        refused == Left(GraphError.StoreFailed(NodeId("a"), StoreError.BindingMissing(RunId("r")))),
        adopted == Adoption.Adopted,
        resumed == Right(7),
        ran == 0,
        history.map(r => (r.kind, r.reason)) ==
          Chunk((RebindKind.Adopt, Some("restored from backup without cairn_run")))
      )
    },
    test("describe renders a structure mismatch in words, 'structure unchanged' for Same") {
      val run = RunId("r")
      val unchanged =
        StoreError.VersionMismatch(run, None, Some(v("claims", "3")), Fingerprint.Comparison.Same)
      val differs = StoreError.GraphMismatch(
        run,
        different(Fingerprint.Difference.Extra("[\"f#2\",\"z\"]"))
      )
      assertTrue(
        unchanged.describe == "run r: bound as no version, given claims@3; structure unchanged",
        differs.describe.contains("structure differs in 1 place(s)"),
        StoreError.BindingMissing(run).describe.contains("no binding")
      )
    },
    test(
      "a rebind racing Interpreter.run: the run goes first and runs, or is refused having run nothing"
    ) {
      // The run holds the old graph. Rebind first: the run sees the new binding and is refused with
      // nothing run. Run first: it runs both nodes. Anything else is a half-applied step.
      ZIO
        .foreach(0 until 500) { i =>
          val run = s"race-rebind-$i"
          for
            calls <- Ref.make(0)
            store <- InMemoryStore.make
            old = seq("s", counted("a", calls), counted("b", calls))
            newer = seq("s", counted("a", calls), counted("c", calls))
            oldBound = Bound(Fingerprint.of(old).text, None)
            _ <- store.bindRun(RunId(run), oldBound)
            raced <- runIn(store, old, run).zipPar(
              GraphBinding
                .rebind(RunId(run), newer, oldBound)
                .provideEnvironment(ZEnvironment(store))
            )
            ran <- calls.get
            bound <- store.runBinding(RunId(run))
          yield
            val (runResult, rebindResult) = raced
            val refused = runResult.left.exists {
              case GraphError.StoreFailed(_, _: StoreError.GraphMismatch) => true
              case _ => false
            }
            rebindResult.isInstanceOf[GraphBinding.RebindResult.Rebound] &&
            bound == Some(Bound(Fingerprint.of(newer).text, None)) &&
            ((runResult == Right(4) && ran == 2) || (refused && ran == 0))
        }
        .map(all => assertTrue(all.forall(identity)))
    }
  ) @@ TestAspect.withLiveClock
