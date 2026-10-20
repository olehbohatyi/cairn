package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

import java.util.concurrent.Executors

/**
 * The fence's stop under an oversubscribed default executor: more yielding burners than workers.
 * The fence and its signal run on the heartbeat executor and are prompt; the fiber that acts on the
 * signal is resumed on the default executor, behind the burners, and on a hosted runner it was
 * resumed only when the burners finished (CLAUDE.md, CI paragraph). Locally the delay is
 * intermittent (3 of 8 trials at 6 burners on 2 workers), so one trial proves nothing: this runs
 * several and requires every one to be interrupted before the lease expires.
 */
object OversubscribedFenceSpec extends ZIOSpecDefault:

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
            .foreachParDiscard(0 until (cores * 3))(_ =>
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
        leased(burn(20, started, yielding, interruptedAt)),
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

  def spec = suite("a leased run on an oversubscribed default executor")(
    test("a yielding node is interrupted before the lease expires, in every trial") {
      ZIO.foreach(1 to 8)(_ => hung(yielding = true)).flatMap { ts =>
        val late = ts.filterNot(t => t.interrupted.exists(_ < 1200L) && t.afterRan == 0)
        Console
          .printLine(s"OVERSUBSCRIBED interrupted ms: ${ts.map(_.interrupted).mkString(", ")}")
          .as(assertTrue(late.isEmpty))
      }
    }
  ) @@ TestAspect.withLiveClock @@ TestAspect.sequential @@ TestAspect.timeout(120.seconds) @@
    // one core cannot be both saturated and scheduled around: ignored loudly, never weakened
    (if cores >= 2 then TestAspect.identity else TestAspect.ignore)
