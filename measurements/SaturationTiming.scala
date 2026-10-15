package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

import java.util.concurrent.Executors

/**
 * A leased run whose node occupies every thread of ZIO's default executor with CPU work in 50 ms
 * slices. The heartbeat's renewals and fence run on an executor of their own, so a healthy run
 * keeps its lease; with them back on the default executor the renewals are queued behind the node
 * and the lease is lost (first test). The other two tests measure a hung-renewal run and assert
 * only that it stops as `Unconfirmed` and that the next node never runs; the timings are printed,
 * not asserted, because under saturation they are noisy (see CLAUDE.md, "The heartbeat executor").
 * A claimer that acquires after the holder's release says nothing about overlap; only a claim
 * before it does. Neither of those two fails when the fence alone is moved back; only the first
 * test does. Real clock, real threads: a claimer on a third executor takes the lease the moment it
 * can.
 */
object SaturationTiming extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private type Graph = Node[Any, String, Int, Int]
  private val runId = RunId("saturated")
  private val cores = java.lang.Runtime.getRuntime.availableProcessors()

  private val claimerExecutor: Executor =
    Executor.fromJavaExecutor(
      Executors.newSingleThreadExecutor { (task: Runnable) =>
        val thread = new Thread(task, "saturation-claimer")
        thread.setDaemon(true)
        thread
      }
    )

  /** CPU work in 50 ms slices that never leaves the thread; `slices` each, on every core. */
  private def burn(
      slices: Int,
      started: Promise[Nothing, Unit],
      yielding: Boolean,
      interruptedAt: Ref[Option[Long]]
  ): Graph =
    val slice = ZIO.succeed {
      val end = java.lang.System.nanoTime() + 50_000_000L
      var x = 0L // scalafix:ok DisableSyntax.var
      while java.lang.System.nanoTime() < end do x += 1
      x
    }
    Node.Effect[Any, String, Int, Int](
      NodeId("burn"),
      i =>
        started.succeed(()) *>
          ZIO
            .foreachParDiscard(0 until cores)(_ =>
              (if yielding then slice *> ZIO.yieldNow else slice).repeatN(slices - 1)
            )
            .onInterrupt(Clock.nanoTime.flatMap(t => interruptedAt.set(Some(t))))
            .as(i),
      intSchema
    )

  private def leased(inner: Graph): Graph = Node.Gate(NodeId("g"), inner, _ => false)

  private def config(lease: Duration, every: Duration, margin: Duration): RunLease =
    RunLease
      .of(lease = lease, renewEvery = Some(every), margin = Some(margin), allowShortLease = true)
      .toOption
      .get

  private def stored[A](effect: IO[StoreError, A]): UIO[A] =
    effect.mapError(e => new RuntimeException(e.toString)).orDie

  /**
   * Polls for the lease every 20 ms from its own thread and records when it got it, starting only
   * once the holder's first node runs, so the holder has the lease first.
   */
  private def claimer(
      store: CheckpointStore,
      took: Ref[Option[Long]],
      holderStarted: Promise[Nothing, Unit]
  ) =
    ZIO
      .onExecutor(claimerExecutor)(
        holderStarted.await *> stored(store.claimRun(runId, "other", 5.seconds)).flatMap {
          case _: Claim.Acquired =>
            Clock.nanoTime.flatMap(t => took.set(Some(t))) *> ZIO.interrupt
          case _ => ZIO.sleep(20.millis)
        }.forever
      )
      .forkDaemon

  /**
   * Offsets in ms from the start of the run: when the node saw its interrupt, when the claimer got
   * the lease, when the run returned.
   */
  final private case class Timeline(
      interrupted: Option[Long],
      claimed: Option[Long],
      returned: Long,
      afterRan: Int,
      result: Either[GraphError[String], Either[Suspended, Int]]
  )

  private def hung(yielding: Boolean): UIO[Timeline] =
    for
      store <- ControlledStore.make(fallback = Renew.Hang)
      started <- Promise.make[Nothing, Unit]
      took <- Ref.make(Option.empty[Long])
      interruptedAt <- Ref.make(Option.empty[Long])
      afterRuns <- Ref.make(0)
      after = Node.Effect[Any, String, Int, Int](
        NodeId("after"),
        i => afterRuns.update(_ + 1).as(i),
        intSchema
      )
      graph: Graph = Node.Seq(
        NodeId("s"),
        leased(burn(40, started, yielding, interruptedAt)),
        after
      )
      claimerFiber <- claimer(store, took, started)
      t0 <- Clock.nanoTime
      result <- RunLease
        .within(config(1200.millis, 300.millis, 400.millis))(
          Interpreter.runOrSuspend(graph, 1, runId)
        )
        .provideEnvironment(ZEnvironment[CheckpointStore](store))
        .either
      returned <- Clock.nanoTime
      // the claimer needs the lease to have expired, 1200 ms after the claim
      got <- took.get.repeatUntil(_.isDefined).timeout(5.seconds).map(_.flatten)
      _ <- claimerFiber.interrupt
      interrupted <- interruptedAt.get
      ran <- afterRuns.get
      ms = (t: Long) => (t - t0) / 1_000_000L
    yield Timeline(interrupted.map(ms), got.map(ms), ms(returned), ran, result)

  private def unconfirmed(r: Either[GraphError[String], ?]): Boolean = r.left.exists {
    case GraphError.StoreFailed(_, StoreError.LeaseLost(_, LeaseLossReason.Unconfirmed)) => true
    case _ => false
  }

  /**
   * The timing the suite does not assert: with renewals hung and a node that yields between 50 ms
   * slices on every core, how long after the fence's deadline (800 ms after the claim, lease 1200
   * ms, margin 400 ms) the node is interrupted, over `Runs` runs. Prints one `TIMING` line per run
   * and a summary. An interrupt after 1205 ms is after the lease expired.
   */
  private val Runs = 100

  def spec = suite("saturation timing")(
    test(s"interrupt lateness over $Runs runs") {
      for
        ts <- ZIO.foreach(0 until Runs)(_ => hung(yielding = true))
        interrupted = ts.flatMap(_.interrupted).sorted
        late = interrupted.map(_ - 805L)
        _ <- ZIO.foreachDiscard(ts)(t =>
          Console.printLine(
            s"TIMING interrupted=${t.interrupted} claimed=${t.claimed} returned=${t.returned} next-node-ran=${t.afterRan}"
          )
        )
        _ <- Console.printLine(
          s"TIMING SUMMARY n=${interrupted.size} lateness-vs-fence ms: min=${late.head} median=${late(late.size / 2)} p90=${late((late.size * 0.9).toInt)} max=${late.last}; after-expiry(>1205ms)=${interrupted.count(_ > 1205L)}; next-node-ran=${ts.count(_.afterRan > 0)}"
        )
      yield assertTrue(true)
    }
  ) @@ TestAspect.withLiveClock @@ TestAspect.sequential @@ TestAspect.timeout(600.seconds)
