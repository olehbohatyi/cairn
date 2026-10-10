package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * Two holders running one `RunId` at once, which is what a lease that expired under a still-running
 * holder allows. A checkpoint write does not carry the lease token, so the only thing stopping the
 * stale holder is write-once: whichever commits a node first wins, the other fails with
 * `AlreadyCommitted` and abandons the run, and nothing after the contested node runs twice. The
 * overlap can double a node's external effect and its billing; it cannot corrupt what is stored. No
 * lease is involved here (the graph has no gate), so the test is the overlap and nothing else.
 */
object OverlapSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private val runId = RunId("overlap")

  def spec = suite("two holders of one run")(
    test("the first to commit a node wins; the other abandons, and nothing after it runs twice") {
      for
        store <- InMemoryStore.make
        started <- Ref.make(0)
        go <- Promise.make[Nothing, Unit]
        first <- Ref.make(0)
        afterRuns <- Ref.make(0)
        // `a` returns a different value per call and waits until both holders are inside it
        a = Node.Effect[Any, String, Int, Int](
          NodeId("a"),
          _ =>
            for
              n <- started.updateAndGet(_ + 1)
              _ <- if n == 2 then go.succeed(()).unit else ZIO.unit
              _ <- go.await
              value <- first.updateAndGet(_ + 1)
            yield value * 100,
          intSchema
        )
        b = Node.Effect[Any, String, Int, Int](
          NodeId("b"),
          i => afterRuns.update(_ + 1).as(i + 1),
          intSchema
        )
        graph: Node[Any, String, Int, Int] = Node.Seq(NodeId("s"), a, b)
        env = ZEnvironment[CheckpointStore](store)
        results <- ZIO
          .foreachPar(0 until 2)(_ =>
            Interpreter.run(graph, 0, runId).provideEnvironment(env).either
          )
        committed <- store.list(runId).mapError(e => new RuntimeException(e.toString)).orDie
        aValue = committed.find(_.nodeId.value.endsWith("a")).map(_.value)
        winners = results.collect { case Right(v) => v }
        losers = results.collect { case Left(e) => e }
        ranAfter <- afterRuns.get
      yield assertTrue(
        winners.size == 1,
        losers.size == 1,
        losers.head match
          case GraphError.StoreFailed(_, _: StoreError.AlreadyCommitted) => true
          case _ => false
        ,
        // what is stored for `a` is the winner's value, and the winner's result is built on it
        aValue.contains(intSchema.toDynamic(winners.head - 1)),
        // the loser abandoned: `b` ran once, for the winner only
        ranAfter == 1
      )
    }
  ) @@ TestAspect.timeout(20.seconds)
