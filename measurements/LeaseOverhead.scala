package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * What the dedicated heartbeat executor costs with no load: the wall time of a trivial leased run
 * (bind, claim, start the heartbeat, one node, stop it, release) against `InMemoryStore`, 5 trials
 * of 1000 runs, after one discarded trial. Run it on two trees, with the heartbeat on the dedicated
 * executor and with it on the caller's, and compare the medians. Prints `OVERHEAD` lines.
 */
object LeaseOverhead extends ZIOSpecDefault:
  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private val graph: Node[Any, String, Int, Int] =
    Node.Gate(
      NodeId("g"),
      Node.Effect[Any, String, Int, Int](NodeId("n"), i => ZIO.succeed(i), intSchema),
      _ => false
    )

  private def trial(store: CheckpointStore, tag: String): UIO[Double] =
    for
      a <- Clock.nanoTime
      _ <- ZIO.foreachDiscard(0 until 1000)(i =>
        Interpreter
          .runOrSuspend(graph, 1, RunId(s"$tag-$i"))
          .provideEnvironment(ZEnvironment(store))
          .mapError(e => new RuntimeException(e.toString))
          .orDie
      )
      b <- Clock.nanoTime
    yield (b - a) / 1e6 / 1000

  def spec = suite("lease overhead")(
    test("per-run cost of a trivial leased run") {
      for
        store <- InMemoryStore.make
        _ <- trial(store, "warm")
        xs <- ZIO.foreach(0 until 5)(t => trial(store, s"t$t"))
        sorted = xs.sorted
        _ <- Console.printLine(
          f"OVERHEAD per leased run, ms: median=${sorted(2)}%.3f min=${sorted.head}%.3f max=${sorted.last}%.3f"
        )
      yield assertTrue(true)
    }
  ) @@ TestAspect.withLiveClock @@ TestAspect.timeout(120.seconds)
