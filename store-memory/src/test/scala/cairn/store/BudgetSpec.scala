package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * The budget check against a real store: total spend is re-summed from committed checkpoints and
 * attempt records, gated before a node spends anew, and checked after it commits. No network calls -
 * CLAUDE.md invariant #4.
 */
object BudgetSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private def pay(amount: Long, currency: String = "USD"): UIO[Unit] =
    Cost
      .report(Spend(Some(Money(amount, currency)), None))
      .orDieWith(m => new AssertionError(m.toString))

  /** An Effect that spends `amount` and counts its own executions. */
  private def spends(
      id: String,
      amount: Long,
      calls: Ref[Int],
      currency: String = "USD"
  ): Node.Effect[Any, Nothing, Int, Int] =
    Node.Effect(NodeId(id), i => calls.update(_ + 1) *> pay(amount, currency).as(i + 1), intSchema)

  private def ceiling(amount: Long): Budget = Budget(Money(amount, "USD"))

  private def runWith[E, A](budget: Budget, node: Node[Any, E, Int, A], store: CheckpointStore) =
    Budget
      .within(budget)(Interpreter.run(node, 0, RunId("run")))
      .provideEnvironment(ZEnvironment(store))
      .either

  private def exceeded(spent: Long, limit: Long) =
    GraphError.BudgetExceeded(Money(spent, "USD"), Money(limit, "USD"))

  private def seq3(
      a: Node[Any, Nothing, Int, Int],
      b: Node[Any, Nothing, Int, Int],
      c: Node[Any, Nothing, Int, Int]
  ) =
    Node.Seq(NodeId("s2"), Node.Seq(NodeId("s1"), a, b), c)

  def spec = suite("budget")(
    suite("gating")(
      test("with no budget set nothing is gated, however much is spent") {
        for
          store <- InMemoryStore.make
          n <- Ref.make(0)
          node = seq3(
            spends("a", 1_000_000, n),
            spends("b", 1_000_000, n),
            spends("c", 1_000_000, n)
          )
          result <- Interpreter
            .run(node, 0, RunId("run"))
            .provideEnvironment(ZEnvironment(store))
            .either
          ran <- n.get
        yield assertTrue(result == Right(3), ran == 3)
      },
      test("an unbudgeted run does not read the store's history at all") {
        for
          store <- InMemoryStore.make
          reads <- Ref.make(0)
          counting = new CheckpointStore:
            def get(r: RunId, n: NodeId, a: Attempt) = store.get(r, n, a)
            def commit(c: Checkpoint) = store.commit(c)
            def list(r: RunId) = reads.update(_ + 1) *> store.list(r)
            def delete(r: RunId) = store.delete(r)
            def bindRun(r: RunId, o: Bound) = store.bindRun(r, o)
            def runBinding(r: RunId) = store.runBinding(r)
            def rebindRun(
                r: RunId,
                e: Bound,
                n: Bound,
                why: Option[String],
                at: java.time.Instant
            ) =
              store.rebindRun(r, e, n, why, at)
            def adoptOrphan(r: RunId, n: Bound, why: String, at: java.time.Instant) =
              store.adoptOrphan(r, n, why, at)
            def rebindHistory(r: RunId) = store.rebindHistory(r)
            def recordAttempt(a: AttemptRecord) = store.recordAttempt(a)
            def listAttempts(r: RunId) = reads.update(_ + 1) *> store.listAttempts(r)
            def costs(r: RunId) = reads.update(_ + 1) *> store.costs(r)
            def evaluateGate(
                r: RunId,
                g: NodeId,
                a: Attempt,
                required: Boolean,
                at: java.time.Instant
            ) = store.evaluateGate(r, g, a, required, at)
            def gateState(r: RunId, g: NodeId, a: Attempt) = store.gateState(r, g, a)
            def pendingGates(r: RunId) = store.pendingGates(r)
            def decideGate(
                r: RunId,
                g: NodeId,
                a: Attempt,
                d: Decision,
                by: String,
                why: Option[String],
                at: java.time.Instant
            ) = store.decideGate(r, g, a, d, by, why, at)
            def gateDecisions(r: RunId) = store.gateDecisions(r)
            def claimRun(r: RunId, holder: String, lease: Duration) =
              store.claimRun(r, holder, lease)
            def renewRun(r: RunId, token: Long, lease: Duration) = store.renewRun(r, token, lease)
            def releaseRun(r: RunId, token: Long) = store.releaseRun(r, token)
          n <- Ref.make(0)
          _ <- Interpreter
            .run(spends("a", 5, n), 0, RunId("run"))
            .provideEnvironment(ZEnvironment[CheckpointStore](counting))
          count <- reads.get
        yield assertTrue(count == 0)
      },
      test("a run that stays under its ceiling completes") {
        for
          store <- InMemoryStore.make
          n <- Ref.make(0)
          node = seq3(spends("a", 30, n), spends("b", 30, n), spends("c", 30, n))
          result <- runWith(ceiling(100), node, store)
        yield assertTrue(result == Right(3))
      },
      test("the node that crosses the ceiling is committed, then the run fails BudgetExceeded") {
        for
          store <- InMemoryStore.make
          a <- Ref.make(0)
          b <- Ref.make(0)
          c <- Ref.make(0)
          node = seq3(spends("a", 30, a), spends("b", 30, b), spends("c", 30, c))
          result <- runWith(ceiling(50), node, store)
          // b is seq3's inner-Seq right child ("s1#1"), itself s2's left child ("s2#0"), so its
          // checkpoint key is qualified, not the bare id - look it up by its node id's suffix
          // rather than hardcoding the exact path shape.
          committed <- store.list(RunId("run"))
          bCommitted = committed.find(_.nodeId.value.endsWith("/b"))
          ran <- ZIO.collectAll(List(a.get, b.get, c.get))
        yield assertTrue(
          result == Left(exceeded(60, 50)),
          bCommitted.flatMap(_.cost) == Some(Money(30, "USD")),
          ran == List(1, 1, 0)
        )
      },
      test("spend exactly at the ceiling passes the post-check but refuses any further node") {
        for
          store <- InMemoryStore.make
          n <- Ref.make(0)
          two = Node.Seq(NodeId("s"), spends("a", 25, n), spends("b", 25, n))
          done <- runWith(ceiling(50), two, store)
          store2 <- InMemoryStore.make
          three = Node.Seq(NodeId("s2"), two, spends("free", 0, n))
          refused <- runWith(ceiling(50), three, store2)
        yield assertTrue(done == Right(2), refused == Left(exceeded(50, 50)))
      }
    ),
    suite("resume")(
      test(
        "a resumed run replays its committed prefix ungated and refuses the first node that would spend anew"
      ) {
        for
          store <- InMemoryStore.make
          a <- Ref.make(0)
          b <- Ref.make(0)
          c <- Ref.make(0)
          node = seq3(spends("a", 30, a), spends("b", 30, b), spends("c", 30, c))
          first <- runWith(ceiling(50), node, store)
          second <- runWith(ceiling(50), node, store)
          ran <- ZIO.collectAll(List(a.get, b.get, c.get))
        yield assertTrue(
          first == Left(exceeded(60, 50)),
          second == Left(exceeded(60, 50)),
          // a and b were replayed, not re-run, though spend was already over the ceiling;
          // c's body never ran: the pre-run gate stopped it.
          ran == List(1, 1, 0)
        )
      },
      test("a run whose every node is already committed completes even when over its ceiling") {
        for
          store <- InMemoryStore.make
          n <- Ref.make(0)
          node = Node.Seq(NodeId("s"), spends("a", 30, n), spends("b", 30, n))
          first <- runWith(ceiling(50), node, store)
          second <- runWith(ceiling(50), node, store)
          ran <- n.get
        yield assertTrue(first == Left(exceeded(60, 50)), second == Right(2), ran == 2)
      },
      test("raising the ceiling lets the resumed run finish, running only what never ran") {
        for
          store <- InMemoryStore.make
          a <- Ref.make(0)
          b <- Ref.make(0)
          c <- Ref.make(0)
          node = seq3(spends("a", 30, a), spends("b", 30, b), spends("c", 30, c))
          _ <- runWith(ceiling(50), node, store)
          resumed <- runWith(ceiling(500), node, store)
          ran <- ZIO.collectAll(List(a.get, b.get, c.get))
        yield assertTrue(resumed == Right(3), ran == List(1, 1, 1))
      },
      test("a failed attempt's spend counts toward the ceiling on the next run") {
        for
          store <- InMemoryStore.make
          calls <- Ref.make(0)
          flaky = Node.Effect[Any, String, Int, Int](
            NodeId("flaky"),
            _ => calls.update(_ + 1) *> pay(60) *> ZIO.fail("boom"),
            intSchema
          )
          first <- runWith(ceiling(50), flaky, store)
          second <- runWith(ceiling(50), flaky, store)
          ran <- calls.get
        yield assertTrue(
          first == Left(GraphError.NodeFailed(NodeId("flaky"), "boom")),
          second == Left(exceeded(60, 50)),
          ran == 1 // the second run was stopped before flaky's body could run again
        )
      }
    ),
    suite("every commit site is counted and gated")(
      test("a Loop's accept that spends is committed with its cost and stops the run") {
        for
          store <- InMemoryStore.make
          body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
            NodeId("propose"),
            { case (i, _) => ZIO.succeed(i) },
            intSchema
          )
          accept = (_: Int) => pay(60).as(true)
          node = Node.Loop(NodeId("loop"), body, accept, max = 3)
          result <- runWith(ceiling(50), node, store)
          verdict <- store.get(RunId("run"), NodeId("loop/~accept"), Attempt.first)
        yield assertTrue(
          result == Left(exceeded(60, 50)),
          verdict.flatMap(_.cost) == Some(Money(60, "USD"))
        )
      },
      test("a Verify's judge that spends is committed with its cost and stops the run") {
        for
          store <- InMemoryStore.make
          inner = Node.Effect[Any, Nothing, Int, Int](NodeId("inner"), ZIO.succeed(_), intSchema)
          judge = new Node.Verify.Judge[Any, Nothing, Int]:
            def check(output: Int): UIO[Boolean] = pay(60).as(true)
          node = Node.Verify(NodeId("audit"), inner, judge)
          result <- runWith(ceiling(50), node, store)
          verdict <- store.get(RunId("run"), NodeId("audit/~judge"), Attempt.first)
        yield assertTrue(
          result == Left(exceeded(60, 50)),
          verdict.flatMap(_.cost) == Some(Money(60, "USD"))
        )
      },
      test("a committed accept verdict replays ungated on a resumed run that is over its ceiling") {
        for
          store <- InMemoryStore.make
          acceptCalls <- Ref.make(0)
          body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
            NodeId("propose"),
            { case (i, _) => ZIO.succeed(i + 1) },
            intSchema
          )
          accept = (_: Int) => acceptCalls.update(_ + 1) *> pay(60).as(true)
          node = Node.Loop(NodeId("loop"), body, accept, max = 3)
          first <- runWith(ceiling(50), node, store)
          second <- runWith(ceiling(50), node, store)
          ran <- acceptCalls.get
        yield assertTrue(first == Left(exceeded(60, 50)), second == Right(1), ran == 1)
      },
      test("a committed judge verdict replays ungated on a resumed run that is over its ceiling") {
        for
          store <- InMemoryStore.make
          judgeCalls <- Ref.make(0)
          inner = Node.Effect[Any, Nothing, Int, Int](
            NodeId("inner"),
            i => ZIO.succeed(i + 1),
            intSchema
          )
          judge = new Node.Verify.Judge[Any, Nothing, Int]:
            def check(output: Int): UIO[Boolean] = judgeCalls.update(_ + 1) *> pay(60).as(true)
          node = Node.Verify(NodeId("audit"), inner, judge)
          first <- runWith(ceiling(50), node, store)
          second <- runWith(ceiling(50), node, store)
          ran <- judgeCalls.get
        yield assertTrue(first == Left(exceeded(60, 50)), second == Right(1), ran == 1)
      },
      test(
        "an accept that spends past the ceiling and then fails reports its own failure; the next run is stopped before it"
      ) {
        for
          store <- InMemoryStore.make
          acceptCalls <- Ref.make(0)
          body = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
            NodeId("propose"),
            { case (i, _) => ZIO.succeed(i) },
            intSchema
          )
          accept = (_: Int) => acceptCalls.update(_ + 1) *> pay(60) *> ZIO.fail("judge down")
          node = Node.Loop(NodeId("loop"), body, accept, max = 3)
          first <- runWith(ceiling(50), node, store)
          second <- runWith(ceiling(50), node, store)
          ran <- acceptCalls.get
        yield assertTrue(
          first == Left(GraphError.NodeFailed(NodeId("loop"), "judge down")),
          second == Left(exceeded(60, 50)),
          ran == 1
        )
      },
      test(
        "a judge that spends past the ceiling and then fails reports its own failure; the next run is stopped before it"
      ) {
        for
          store <- InMemoryStore.make
          judgeCalls <- Ref.make(0)
          inner = Node.Effect[Any, String, Int, Int](
            NodeId("inner"),
            i => ZIO.succeed(i + 1),
            intSchema
          )
          judge = new Node.Verify.Judge[Any, String, Int]:
            def check(output: Int): IO[String, Boolean] =
              judgeCalls.update(_ + 1) *> pay(60) *> ZIO.fail("judge down")
          node = Node.Verify(NodeId("audit"), inner, judge)
          first <- runWith(ceiling(50), node, store)
          second <- runWith(ceiling(50), node, store)
          ran <- judgeCalls.get
        yield assertTrue(
          first == Left(GraphError.NodeFailed(NodeId("audit"), "judge down")),
          second == Left(exceeded(60, 50)),
          ran == 1
        )
      },
      test("an accept that spends and then fails has its spend recorded as an attempt") {
        for
          store <- InMemoryStore.make
          body = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
            NodeId("propose"),
            { case (i, _) => ZIO.succeed(i) },
            intSchema
          )
          accept = (_: Int) => pay(60) *> ZIO.fail("judge down")
          node = Node.Loop(NodeId("loop"), body, accept, max = 3)
          result <- Interpreter
            .run(node, 0, RunId("run"))
            .provideEnvironment(ZEnvironment(store))
            .either
          attempts <- store.listAttempts(RunId("run"))
        yield assertTrue(
          result == Left(GraphError.NodeFailed(NodeId("loop"), "judge down")),
          attempts.map(a => (a.nodeId, a.cost)) == Chunk(
            (NodeId("loop/~accept"), Some(Money(60, "USD")))
          )
        )
      }
    ),
    suite("FanOut")(
      test(
        "both branches spend past the ceiling before either is checked: a soft bound; no divergence in 50 runs"
      ) {
        // 50 clean runs bound a divergence rate at about 6% (95%); they do not prove determinism. The
        // outcome also follows from the ordering: whichever branch commits last runs its post-check
        // after both commits, so it always sees both spends.
        val once =
          for
            store <- InMemoryStore.make
            a <- Ref.make(0)
            b <- Ref.make(0)
            node = Node.FanOut[Any, Nothing, Int, Int](
              NodeId("fan"),
              NonEmptyChunk(spends("x", 30, a), spends("y", 30, b)),
              rs => rs.map(_.asInstanceOf[Int]).sum
            )
            result <- runWith(ceiling(50), node, store)
            ran <- ZIO.collectAll(List(a.get, b.get))
          yield (result, ran)
        ZIO.foreach(1 to 50)(_ => once).map { outcomes =>
          assertTrue(outcomes.forall(_ == (Left(exceeded(60, 50)), List(1, 1))))
        }
      },
      test("forked branches inherit the ceiling, and it is restored afterwards") {
        for
          store <- InMemoryStore.make
          seen = Node.Effect[Any, Nothing, Int, Int](
            NodeId("seen"),
            _ => Budget.ref.get.map(_.map(_.ceiling.micros.toInt).getOrElse(-1)),
            intSchema
          )
          fan = Node.FanOut[Any, Nothing, Int, Int](
            NodeId("fan"),
            NonEmptyChunk(seen, seen, seen),
            rs => rs.map(_.asInstanceOf[Int]).sum
          )
          inside <- runWith(ceiling(500), fan, store)
          after <- Budget.ref.get
        yield assertTrue(inside == Right(1500), after.isEmpty)
      }
    ),
    suite("currency")(
      test("a EUR ceiling against USD spend is a typed BudgetCurrencyMismatch, not a defect") {
        for
          store <- InMemoryStore.make
          n <- Ref.make(0)
          result <- runWith(Budget.eur(0.50), spends("a", 30, n), store)
        yield assertTrue(
          result == Left(
            GraphError.BudgetCurrencyMismatch(NodeId("a"), CurrencyMismatch("USD", "EUR"))
          )
        )
      },
      test("spend that mixes currencies within one run is a typed BudgetCurrencyMismatch") {
        for
          store <- InMemoryStore.make
          n <- Ref.make(0)
          node = Node.Seq(NodeId("s"), spends("a", 10, n), spends("b", 10, n, currency = "EUR"))
          result <- runWith(ceiling(1000), node, store)
        yield assertTrue(
          result == Left(
            GraphError.BudgetCurrencyMismatch(NodeId("b"), CurrencyMismatch("USD", "EUR"))
          )
        )
      }
    )
  )
