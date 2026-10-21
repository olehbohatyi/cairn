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
 * and the lease is lost (first test). The other tests run a hung-renewal run and assert what the
 * code guarantees: the fence completes its signal at `lease - margin` after the claim, observed
 * through `LeaseProbe`, exactly once, even while the default executor is saturated or
 * oversubscribed; and the run ends in one of the outcomes the code allows. When the node stops is
 * printed, not asserted: the fiber that acts on the signal is woken through the default executor
 * and on hosted runners that wake-up waited up to seconds (CLAUDE.md, CI paragraph). A claimer that
 * acquires after the holder's release says nothing about overlap; only a claim before it does. Real
 * clock, real threads: a claimer on a third executor takes the lease the moment it can.
 */
object SaturationSpec extends ZIOSpecDefault:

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
      interruptedAt: Ref[Option[Long]],
      burners: Int = cores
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
            .foreachParDiscard(0 until burners)(_ =>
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
      result: Either[GraphError[String], Either[Suspended, Int]],
      fires: List[Long]
  )

  private def hung(yielding: Boolean, burners: Int = cores, slices: Int = 40): UIO[Timeline] =
    for
      store <- ControlledStore.make(fallback = Renew.Hang)
      started <- Promise.make[Nothing, Unit]
      took <- Ref.make(Option.empty[Long])
      interruptedAt <- Ref.make(Option.empty[Long])
      afterRuns <- Ref.make(0)
      fired <- Ref.make(List.empty[Long])
      after = Node.Effect[Any, String, Int, Int](
        NodeId("after"),
        i => afterRuns.update(_ + 1).as(i),
        intSchema
      )
      graph: Graph = Node.Seq(
        NodeId("s"),
        leased(burn(slices, started, yielding, interruptedAt, burners)),
        after
      )
      claimerFiber <- claimer(store, took, started)
      t0 <- Clock.nanoTime
      result <- LeaseProbe
        .within(e => fired.update(_ :+ (if e.signalCompleted then e.offsetMillis else -1L)))(
          RunLease.within(config(1200.millis, 300.millis, 400.millis))(
            Interpreter.runOrSuspend(graph, 1, runId)
          )
        )
        .provideEnvironment(ZEnvironment[CheckpointStore](store))
        .either
      returned <- Clock.nanoTime
      // the claimer needs the lease to have expired, 1200 ms after the claim
      got <- took.get.repeatUntil(_.isDefined).timeout(5.seconds).map(_.flatten)
      _ <- claimerFiber.interrupt
      interrupted <- interruptedAt.get
      ran <- afterRuns.get
      fires <- fired.get
      ms = (t: Long) => (t - t0) / 1_000_000L
    yield Timeline(interrupted.map(ms), got.map(ms), ms(returned), ran, result, fires)

  private def unconfirmed(r: Either[GraphError[String], ?]): Boolean = r.left.exists {
    case GraphError.StoreFailed(_, StoreError.LeaseLost(_, LeaseLossReason.Unconfirmed)) => true
    case _ => false
  }

  /**
   * The fence completed its signal once, at `lease - margin` (800 ms) after the claim, within a
   * generous window. An event whose signal was not complete is recorded as -1 and fails the window.
   */
  private def signalOnTime(t: Timeline): Boolean =
    t.fires.size == 1 && t.fires.forall(o => o >= 790L && o <= 950L)

  /**
   * The outcomes the code allows: stopped as `Unconfirmed` (the next node may or may not have
   * started, which `Unconfirmed` does not rule out), or ran on to its end. Never another error.
   */
  private def outcomeAllowed(t: Timeline): Boolean =
    unconfirmed(t.result) || (t.result == Right(Right(1)) && t.afterRan == 1)

  def spec = suite("a leased run under CPU saturation")(
    test("a healthy run keeps its lease while every default thread is busy") {
      for
        store <- InMemoryStore.make
        started <- Promise.make[Nothing, Unit]
        took <- Ref.make(Option.empty[Long])
        tookWhileHolding <- Ref.make(Option.empty[Long])
        interruptedAt <- Ref.make(Option.empty[Long])
        after = Node.Effect[Any, String, Int, Int](
          NodeId("after"),
          i => ZIO.sleep(300.millis) *> took.get.flatMap(tookWhileHolding.set).as(i),
          intSchema
        )
        graph: Graph = Node.Seq(
          NodeId("s"),
          leased(burn(40, started, yielding = false, interruptedAt)),
          after
        )
        claimerFiber <- claimer(store, took, started)
        result <- RunLease
          .within(config(900.millis, 250.millis, 150.millis))(
            Interpreter.runOrSuspend(graph, 1, runId)
          )
          .provideEnvironment(ZEnvironment[CheckpointStore](store))
          .either
        stolen <- tookWhileHolding.get
        _ <- claimerFiber.interrupt
      yield assertTrue(result == Right(Right(1)), stolen.isEmpty)
    },
    test(
      "renewals hang, the node yields between 50 ms slices: the fence signals on time"
    ) {
      hung(yielding = true).flatMap { t =>
        Console
          .printLine(s"SATURATION yielding $t")
          .as(assertTrue(signalOnTime(t), outcomeAllowed(t)))
      }
    },
    test(
      "renewals hang, 3 x cores yielding burners: the fence signals on time in every trial"
    ) {
      ZIO.foreach(1 to 5)(_ => hung(yielding = true, burners = cores * 3, slices = 20)).flatMap {
        ts =>
          Console
            .printLine(
              s"SATURATION oversubscribed fires ${ts.map(_.fires)} interrupted ${ts.map(_.interrupted)}"
            )
            .as(assertTrue(ts.forall(signalOnTime), ts.forall(outcomeAllowed)))
      }
    },
    // The limit this test pins: a node that never yields runs on past the takeover, whether or not the stop
    // then lands before the next node starts (a race on a saturated default executor, so not asserted). What
    // is asserted: the takeover came before the holder returned (the overlap), the fence signalled on time,
    // and the outcome is one the code allows. This test stays green with the stop never landing; the signal
    // assertion is what fails with the fence removed.
    test(
      "renewals hang, the node never yields: it runs on past the takeover (the limit, not a guarantee)"
    ) {
      hung(yielding = false).flatMap { t =>
        Console
          .printLine(s"SATURATION non-yielding $t")
          .as(assertTrue(t.claimed.exists(_ < t.returned), signalOnTime(t), outcomeAllowed(t)))
      }
    }
  ) @@ TestAspect.withLiveClock @@ TestAspect.sequential @@ TestAspect.timeout(90.seconds) @@
    // one core cannot be both saturated and scheduled around: ignored loudly, never weakened
    (if cores >= 2 then TestAspect.identity else TestAspect.ignore)
