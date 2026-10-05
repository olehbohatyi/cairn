package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * [[Cost]] is the one place a fiber-local side channel is trusted instead of a typed value, so its
 * two failure modes get their own tests rather than relying on [[ReplaySpec]] to catch them by
 * accident: under-accumulation (a node body bills twice, only the last report counts) and leakage
 * (a failed node's spend bleeds into whatever runs next on the same fiber). No network calls —
 * CLAUDE.md invariant #4.
 */
object CostSpec extends ZIOSpecDefault:

  private given Schema[Int] = Schema.primitive[Int]

  private def billing(id: String, spend: Spend*): Node.Effect[Any, String, Int, Int] =
    Node.Effect(
      NodeId(id),
      i =>
        ZIO
          .foreachDiscard(spend)(s => Cost.report(s).orDieWith(m => new AssertionError(m.toString)))
          .as(i),
      summon[Schema[Int]]
    )

  private def failingAfterBilling(id: String, spend: Spend): Node.Effect[Any, String, Int, Int] =
    Node.Effect(
      NodeId(id),
      _ => Cost.report(spend).orDieWith(m => new AssertionError(m.toString)) *> ZIO.fail("boom"),
      summon[Schema[Int]]
    )

  def spec = suite("cost")(
    test("a node's reported spend is attached to its checkpoint") {
      val spend = Spend(Some(Money(5, "USD")), Some(TokenCount(10, 20)))
      val node = billing("single-report", spend)
      val runId = RunId("single")
      for
        store <- InMemoryStore.make
        _ <- Interpreter.run(node, 1, runId).provideEnvironment(ZEnvironment(store))
        committed <- store.get(runId, NodeId("single-report"), Attempt.first)
      yield assertTrue(
        committed.map(_.cost) == Some(spend.cost),
        committed.map(_.tokens) == Some(spend.tokens)
      )
    },
    test("multiple reports within one execution accumulate rather than overwrite") {
      val first = Spend(Some(Money(1, "USD")), Some(TokenCount(1, 1)))
      val second = Spend(Some(Money(2, "USD")), Some(TokenCount(2, 2)))
      val node = billing("double-report", first, second)
      val runId = RunId("double")
      for
        store <- InMemoryStore.make
        _ <- Interpreter.run(node, 1, runId).provideEnvironment(ZEnvironment(store))
        committed <- store.get(runId, NodeId("double-report"), Attempt.first)
      yield assertTrue(
        committed.flatMap(_.cost) == Some(Money(3, "USD")),
        committed.flatMap(_.tokens) == Some(TokenCount(3, 3))
      )
    },
    test("spend from a failed node does not leak into the next node's checkpoint") {
      val expensive = failingAfterBilling(
        "billed-then-fails",
        Spend(Some(Money(99, "USD")), Some(TokenCount(50, 50)))
      )
      val quiet = Node.Effect[Any, String, Int, Int](
        NodeId("quiet"),
        i => ZIO.succeed(i),
        summon[Schema[Int]]
      )
      val runId = RunId("leak")
      val quietRunId = RunId("leak-quiet")
      for
        store <- InMemoryStore.make
        env = ZEnvironment(store)
        _ <- Interpreter.run(expensive, 1, runId).provideEnvironment(env).either
        _ <- Interpreter.run(quiet, 1, quietRunId).provideEnvironment(env)
        committed <- store.get(quietRunId, NodeId("quiet"), Attempt.first)
      yield assertTrue(committed.exists(c => c.cost.isEmpty && c.tokens.isEmpty))
    },
    // The run-level counterpart of the test above, and guard-compatible: one graph, one RunId, the
    // second run is a resume. The failed first execution leaves an attempt record carrying spend;
    // neither checkpoint of the resumed run may inherit it, from the fiber or from the store.
    //
    // Assumes no GraphVersion: both runs are unversioned, and the graph is identical across them,
    // so the structural check passes and `rebind` is never reached. Once versions are enforced both
    // runs must supply the same version, or none: a stored row with no version meets a later-supplied
    // one as a mismatch (CLAUDE.md, Open decisions, graph identity under a reused `RunId`).
    test(
      "a resumed run's failed first attempt does not leak its spend into the run's checkpoints"
    ) {
      val runId = RunId("leak-resume")
      for
        failing <- Ref.make(true)
        flaky = Node.Effect[Any, String, Int, Int](
          NodeId("flaky"),
          i =>
            failing.get.flatMap { f =>
              if f then
                Cost
                  .report(Spend(Some(Money(99, "USD")), Some(TokenCount(50, 50))))
                  .orDieWith(m => new AssertionError(m.toString)) *> ZIO.fail("boom")
              else ZIO.succeed(i)
            },
          summon[Schema[Int]]
        )
        quiet = Node.Effect[Any, String, Int, Int](
          NodeId("quiet"),
          i => ZIO.succeed(i),
          summon[Schema[Int]]
        )
        graph = Node.Seq(NodeId("s"), flaky, quiet)
        store <- InMemoryStore.make
        env = ZEnvironment(store)
        first <- Interpreter.run(graph, 1, runId).provideEnvironment(env).either
        _ <- failing.set(false)
        second <- Interpreter.run(graph, 1, runId).provideEnvironment(env).either
        checkpoints <- store.list(runId)
        attempts <- store.listAttempts(runId)
      yield assertTrue(
        first.isLeft,
        second.isRight,
        checkpoints.size == 2,
        checkpoints.forall(c => c.cost.isEmpty && c.tokens.isEmpty),
        attempts.flatMap(_.cost) == Chunk(Money(99, "USD"))
      )
    }
  )
