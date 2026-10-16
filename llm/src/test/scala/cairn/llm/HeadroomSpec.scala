package cairn.llm

import cairn.*
import cairn.store.InMemoryStore
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * The pre-call bound: `Llm.node` refuses before calling when `maxTokens * outMicros` cannot fit the
 * headroom `Budget.spending` published. A stub client that counts calls makes "nothing was sent"
 * observable. The stub's reply costs 110 micro-dollars on Haiku (10 in * 1 + 20 out * 5); a node
 * with `maxTokens = 100` has a worst case of 500.
 *
 * No network calls - CLAUDE.md invariant #4.
 */
object HeadroomSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private def stub(calls: Ref[Int]): LlmClient =
    new LlmClient:
      def complete(request: LlmRequest): IO[LlmError, LlmResponse] =
        calls.update(_ + 1).as(LlmResponse("ok", TokenCount(10, 20), None))

  private def node(id: String, maxTokens: Int) =
    Llm.haiku.withMaxTokens(maxTokens).text[String](id)(identity)

  private def usd(micros: Long): Budget = Budget(Money(micros, "USD"))

  /** Runs `graph` under `budget` against a fresh store; returns the result and the call count. */
  private def runUnder[E, A](
      budget: Option[Budget],
      runId: String,
      graph: Node[LlmClient, LlmError, String, A]
  ) =
    for
      calls <- Ref.make(0)
      store <- InMemoryStore.make
      env = ZEnvironment(stub(calls)).add(store)
      run = Interpreter.run(graph, "p", RunId(runId)).provideEnvironment(env).either
      result <- budget.fold(run)(Budget.within(_)(run))
      n <- calls.get
    yield (result, n)

  def spec = suite("pre-call budget bound")(
    test("a worst case above the headroom is refused before the client is called") {
      runUnder(Some(usd(100)), "refuse", node("a", 100)).map { (result, calls) =>
        assertTrue(
          result == Left(
            GraphError.NodeFailed(
              NodeId("a"),
              LlmError.WouldExceedBudget(Money(500, "USD"), Money(100, "USD"))
            )
          ),
          calls == 0
        )
      }
    },
    test("a worst case exactly equal to the headroom runs") {
      runUnder(Some(usd(500)), "equal", node("a", 100)).map { (result, calls) =>
        assertTrue(result == Right("ok"), calls == 1)
      }
    },
    test("the headroom is the ceiling minus what earlier nodes spent") {
      def graph = Node.Seq(NodeId("s"), node("a", 10), node("b", 100))
      // a spends 110. At 600 b sees 490 < 500: refused. At 610 b sees exactly 500: runs.
      for
        refused <- runUnder(Some(usd(600)), "prior-refuse", graph)
        allowed <- runUnder(Some(usd(610)), "prior-allow", graph)
      yield assertTrue(
        refused._1 == Left(
          GraphError.NodeFailed(
            NodeId("b"),
            LlmError.WouldExceedBudget(Money(500, "USD"), Money(490, "USD"))
          )
        ),
        refused._2 == 1, // a ran, b was never called
        allowed._1 == Right("ok"),
        allowed._2 == 2
      )
    },
    test("with no budget the bound does not apply") {
      runUnder(None, "no-budget", node("a", 1_000_000)).map { (result, calls) =>
        assertTrue(result == Right("ok"), calls == 1)
      }
    },
    test("a replayed node is not gated by a ceiling below its worst case") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        env = ZEnvironment(stub(calls)).add(store)
        run = Interpreter.run(node("a", 100), "p", RunId("replay")).provideEnvironment(env).either
        first <- Budget.within(usd(1_000_000))(run)
        second <- Budget.within(usd(100))(run)
        n <- calls.get
      yield assertTrue(first == Right("ok"), second == Right("ok"), n == 1)
    },
    test("the headroom is restored after a normal run and after a refused one") {
      for
        _ <- runUnder(Some(usd(1_000_000)), "restore-ok", node("a", 100))
        afterOk <- Budget.headroom.get
        _ <- runUnder(Some(usd(100)), "restore-refused", node("a", 100))
        afterRefused <- Budget.headroom.get
      yield assertTrue(afterOk.isEmpty, afterRefused.isEmpty)
    },
    test("a Verify judge that calls an LLM node is bounded by the same headroom") {
      val judge = new Node.Verify.Judge[LlmClient, LlmError, Int]:
        def check(output: Int): ZIO[LlmClient, LlmError, Boolean] =
          node("j", 100).run(output.toString).as(true)
      val inner = Node.Effect[LlmClient, LlmError, String, Int](
        NodeId("e"),
        _ => ZIO.succeed(1),
        intSchema
      )
      val graph = Node.Verify(NodeId("v"), inner, judge)
      runUnder(Some(usd(100)), "judge", graph).map { (result, calls) =>
        assertTrue(
          result == Left(
            GraphError.NodeFailed(
              NodeId("v"),
              LlmError.WouldExceedBudget(Money(500, "USD"), Money(100, "USD"))
            )
          ),
          calls == 0
        )
      }
    },
    test("a Loop accept that calls an LLM node is bounded by the same headroom") {
      val body = Node.Effect[LlmClient, LlmError, (String, Option[Node.Loop.Feedback]), Int](
        NodeId("e"),
        _ => ZIO.succeed(1),
        intSchema
      )
      val graph = Node.Loop[LlmClient, LlmError, String, Int](
        NodeId("l"),
        body,
        (_: Int) => node("j", 100).run("x").as(true),
        max = 2
      )
      runUnder(Some(usd(100)), "accept", graph).map { (result, calls) =>
        assertTrue(
          result == Left(
            GraphError.NodeFailed(
              NodeId("l"),
              LlmError.WouldExceedBudget(Money(500, "USD"), Money(100, "USD"))
            )
          ),
          calls == 0
        )
      }
    },
    test("a ceiling in another currency refuses the call before it is made") {
      runUnder(Some(Budget.eur(1)), "currency", node("a", 100)).map { (result, calls) =>
        assertTrue(
          result == Left(
            GraphError.NodeFailed(
              NodeId("a"),
              LlmError.BudgetCurrencyMismatch(CurrencyMismatch("USD", "EUR"))
            )
          ),
          calls == 0
        )
      }
    }
  )
