package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * What a node body sees as `IdempotencyKey.current`: the same key when the body runs again after a
 * crash, a different one per attempt, per position and per run, none outside a run, and none left
 * behind after one. Every case runs against the in-memory store; the SIGKILL case, the claim the
 * feature exists for, is in `ClaimsAcceptanceSpec`. No network calls - CLAUDE.md invariant #4.
 */
object IdempotencyKeySpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private type Keys = Ref[List[Option[IdempotencyKey]]]
  private type Graph = Node[Any, String, Int, Int]

  private def record(keys: Keys): UIO[Unit] =
    IdempotencyKey.current.flatMap(k => keys.update(_ :+ k))

  private def effect(id: String, keys: Keys): Node.Effect[Any, String, Int, Int] =
    Node.Effect(NodeId(id), i => record(keys).as(i + 1), intSchema)

  private def runIn(store: CheckpointStore, graph: Graph, run: String) =
    Interpreter.run(graph, 1, RunId(run)).provideEnvironment(ZEnvironment(store))

  private def present(keys: List[Option[IdempotencyKey]]): List[String] = keys.flatten.map(_.value)

  def spec = suite("IdempotencyKey.current in a node body")(
    test("the same key when the body runs again after a crash before its commit") {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        calls <- Ref.make(0)
        // the side effect "lands" (the key is recorded), then the node fails before it commits
        flaky = Node.Effect[Any, String, Int, Int](
          NodeId("pay"),
          i =>
            record(keys) *> calls
              .updateAndGet(_ + 1)
              .flatMap(n => if n == 1 then ZIO.fail("crash") else ZIO.succeed(i)),
          intSchema
        )
        first <- runIn(store, flaky, "r").either
        second <- runIn(store, flaky, "r").either
        seen <- keys.get
      yield assertTrue(
        first.isLeft,
        second == Right(1),
        seen.size == 2,
        seen.forall(_.isDefined),
        present(seen).distinct.size == 1
      )
    },
    test("a different key per attempt of a Loop body") {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        rejections <- Ref.make(0)
        body = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
          NodeId("l"),
          { case (i, _) => record(keys).as(i) },
          intSchema
        )
        accept = (_: Int) => rejections.updateAndGet(_ + 1).map(_ > 2)
        graph: Graph = Node.Loop(NodeId("l"), body, accept, 5)
        result <- runIn(store, graph, "r").either
        seen <- keys.get
      yield assertTrue(result == Right(1), seen.size == 3, present(seen).distinct.size == 3)
    },
    test("a different key per position, even when every node shares one literal id") {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        fan: Graph = Node.FanOut(
          NodeId("x"),
          NonEmptyChunk(effect("x", keys), effect("x", keys), effect("x", keys)),
          _.length
        )
        guarded = Node.Gate[Any, String, Int, Int](NodeId("x"), effect("x", keys), _ => false)
        verified: Graph = Node.Verify(
          NodeId("x"),
          guarded,
          new Node.Verify.Judge[Any, String, Int]:
            def check(output: Int): UIO[Boolean] = ZIO.succeed(true)
        )
        graph: Graph = Node.Seq(
          NodeId("x"),
          Node.Seq(NodeId("x"), effect("x", keys), fan),
          verified
        )
        result <- runIn(store, graph, "r").either
        seen <- keys.get
      // five effects: one in the first Seq, three in the FanOut, one inside the Gate
      yield assertTrue(result.isRight, seen.size == 5, present(seen).distinct.size == 5)
    },
    test("a different key per run for the same graph") {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        graph = effect("a", keys)
        _ <- runIn(store, graph, "run-1")
        _ <- runIn(store, graph, "run-2")
        seen <- keys.get
      yield assertTrue(seen.size == 2, present(seen).distinct.size == 2)
    },
    test("two holders of one run compute the same key for the node both reach") {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        started <- Ref.make(0)
        go <- Promise.make[Nothing, Unit]
        a = Node.Effect[Any, String, Int, Int](
          NodeId("a"),
          i =>
            for
              _ <- record(keys)
              n <- started.updateAndGet(_ + 1)
              _ <- if n == 2 then go.succeed(()).unit else ZIO.unit
              _ <- go.await
            yield i,
          intSchema
        )
        _ <- ZIO.foreachPar(0 until 2)(_ => runIn(store, a, "overlap").either)
        seen <- keys.get
      yield assertTrue(seen.size == 2, seen.forall(_.isDefined), present(seen).distinct.size == 1)
    },
    test("none outside a run, and none when a node's run is called directly") {
      for
        outside <- IdempotencyKey.current
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        _ <- effect("a", keys).run(1)
        seen <- keys.get
      yield assertTrue(outside.isEmpty, seen == List(None))
    },
    test(
      "none left on the caller's fiber after a run that succeeded, one that failed and a FanOut"
    ) {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        failing = Node.Effect[Any, String, Int, Int](
          NodeId("f"),
          _ => record(keys) *> ZIO.fail("no"),
          intSchema
        )
        fan: Graph = Node.FanOut(
          NodeId("fan"),
          NonEmptyChunk(effect("p", keys), effect("q", keys)),
          _.length
        )
        _ <- runIn(store, effect("ok", keys), "r1")
        afterSuccess <- IdempotencyKey.current
        _ <- runIn(store, failing, "r2").either
        afterFailure <- IdempotencyKey.current
        _ <- runIn(store, fan, "r3")
        afterFan <- IdempotencyKey.current
      yield assertTrue(afterSuccess.isEmpty, afterFailure.isEmpty, afterFan.isEmpty)
    },
    test(
      "none left behind by a run that was interrupted, seen through the child's inherited values"
    ) {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        started <- Promise.make[Nothing, Unit]
        blocked = Node.Effect[Any, String, Int, Int](
          NodeId("b"),
          i => record(keys) *> started.succeed(()) *> ZIO.never.as(i),
          intSchema
        )
        fiber <- runIn(store, blocked, "r").either.fork
        _ <- started.await
        _ <- fiber.interrupt
        _ <- fiber.inheritAll
        after <- IdempotencyKey.current
        seen <- keys.get
      yield assertTrue(after.isEmpty, seen.size == 1, seen.forall(_.isDefined))
    },
    test(
      "an accept and a judge see keys of their own, distinct from their node's and from each other"
    ) {
      for
        store <- InMemoryStore.make
        bodyKeys <- Ref.make(List.empty[Option[IdempotencyKey]])
        acceptKeys <- Ref.make(List.empty[Option[IdempotencyKey]])
        judgeKeys <- Ref.make(List.empty[Option[IdempotencyKey]])
        body = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
          NodeId("l"),
          { case (i, _) => record(bodyKeys).as(i) },
          intSchema
        )
        looped = Node.Loop[Any, String, Int, Int](
          NodeId("l"),
          body,
          (_: Int) => record(acceptKeys).as(true),
          2
        )
        graph: Graph = Node.Verify(
          NodeId("v"),
          looped,
          new Node.Verify.Judge[Any, String, Int]:
            def check(output: Int): UIO[Boolean] = record(judgeKeys).as(true)
        )
        result <- runIn(store, graph, "r").either
        b <- bodyKeys.get
        a <- acceptKeys.get
        j <- judgeKeys.get
        all = present(b) ++ present(a) ++ present(j)
      yield assertTrue(
        result == Right(1),
        b.size == 1 && a.size == 1 && j.size == 1,
        all.size == 3,
        all.distinct.size == 3
      )
    },
    test("a replay never runs the body, so a second run records nothing, and leaves nothing set") {
      for
        store <- InMemoryStore.make
        keys <- Ref.make(List.empty[Option[IdempotencyKey]])
        graph = effect("a", keys)
        first <- runIn(store, graph, "r").either
        second <- runIn(store, graph, "r").either
        seen <- keys.get
        afterReplay <- IdempotencyKey.current
      yield assertTrue(first == Right(2), second == Right(2), seen.size == 1, afterReplay.isEmpty)
    }
  ) @@ TestAspect.timeout(30.seconds)
