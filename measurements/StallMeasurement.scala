package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

/**
 * The stall measurement for run leases (CLAUDE.md, Open decisions, "Gate and suspension"): how a
 * holder behaves when its renewals are delayed, hung, or healthy, and what it overlaps with a
 * claimer that polls for the lease. Also the cost of `renewRun` on the lease pool.
 *
 * Not on any sbt source path. To run it, copy this file into
 * `store-postgres/src/test/scala/cairn/store/postgres/`, run
 * `sbt "storePostgres/testOnly cairn.store.postgres.StallMeasurement"`, read the `STALL` and
 * `RENEWCOST` lines, and remove the copy. It needs Docker (testcontainers). See README.md here.
 */
object StallMeasurement extends ZIOSpecDefault:
  private given intSchema: Schema[Int] = Schema.primitive[Int]

  enum Mode:
    case Healthy
    case LateWrite(n: Duration)
    case LateResponse(n: Duration)
    case Hang

  final class Delayed(u: CheckpointStore, mode: Mode, val renewals: AtomicInteger)
      extends CheckpointStore:
    def get(r: RunId, n: NodeId, a: Attempt) = u.get(r, n, a)
    def commit(c: Checkpoint) = u.commit(c)
    def list(r: RunId) = u.list(r)
    def delete(r: RunId) = u.delete(r)
    def bindRun(r: RunId, o: Bound) = u.bindRun(r, o)
    def runBinding(r: RunId) = u.runBinding(r)
    def rebindRun(r: RunId, e: Bound, n: Bound, why: Option[String], at: Instant) =
      u.rebindRun(r, e, n, why, at)
    def adoptOrphan(r: RunId, n: Bound, why: String, at: Instant) = u.adoptOrphan(r, n, why, at)
    def rebindHistory(r: RunId) = u.rebindHistory(r)
    def recordAttempt(a: AttemptRecord) = u.recordAttempt(a)
    def listAttempts(r: RunId) = u.listAttempts(r)
    def costs(r: RunId) = u.costs(r)
    def evaluateGate(r: RunId, g: NodeId, a: Attempt, required: Boolean, at: Instant) =
      u.evaluateGate(r, g, a, required, at)
    def gateState(r: RunId, g: NodeId, a: Attempt) = u.gateState(r, g, a)
    def pendingGates(r: RunId) = u.pendingGates(r)
    def decideGate(
        r: RunId,
        g: NodeId,
        a: Attempt,
        d: Decision,
        by: String,
        why: Option[String],
        at: Instant
    ) = u.decideGate(r, g, a, d, by, why, at)
    def gateDecisions(r: RunId) = u.gateDecisions(r)
    def claimRun(r: RunId, holder: String, lease: Duration) = u.claimRun(r, holder, lease)
    def releaseRun(r: RunId, token: Long) = u.releaseRun(r, token)
    def renewRun(r: RunId, token: Long, lease: Duration): IO[StoreError, Renewal] =
      ZIO.succeed(renewals.incrementAndGet()) *> (mode match
        case Mode.Healthy => u.renewRun(r, token, lease)
        case Mode.LateWrite(n) => ZIO.sleep(n) *> u.renewRun(r, token, lease)
        case Mode.LateResponse(n) => u.renewRun(r, token, lease) <* ZIO.sleep(n)
        case Mode.Hang => ZIO.never)

  // lease 500 ms, renewed every 167 ms, stopping 83 ms early: the fence is at 417 ms
  private val L = 500.millis
  private val config =
    RunLease
      .of(
        lease = L,
        renewEvery = Some(167.millis),
        margin = Some(83.millis),
        releaseTimeout = Some(167.millis),
        allowShortLease = true
      )
      .toOption
      .get

  private val nano: UIO[Long] = ZIO.succeed(java.lang.System.nanoTime())
  private def ms(nanos: Long): Long = nanos / 1000000L
  private def die[A](e: IO[StoreError, A]): UIO[A] =
    e.mapError(x => new RuntimeException(x.toString)).orDie

  final case class Trial(
      outcome: String,
      stopMs: Long,
      overlapMs: Long,
      tookOverBeforeStop: Boolean,
      renewals: Int
  )

  /** 20 nodes of 50 ms, or `lead` of them then a blocking node of `blockMs`. */
  private def graph(
      lead: Int,
      blockMs: Long,
      active: AtomicLong,
      started: Promise[Nothing, Unit]
  ): Node[Any, String, Int, Int] =
    def sleepNode(i: Int, blocking: Boolean, d: Long): Node[Any, String, Int, Int] =
      val first = if i == 0 then started.succeed(()).unit else ZIO.unit
      val work = if blocking then ZIO.uninterruptible(ZIO.sleep(d.millis)) else ZIO.sleep(d.millis)
      Node.Effect[Any, String, Int, Int](
        NodeId(s"n$i"),
        x => first *> work *> ZIO.succeed { active.set(java.lang.System.nanoTime()); x + 1 },
        intSchema
      )
    val nodes: List[Node[Any, String, Int, Int]] =
      if blockMs > 0 then
        (0 until lead).toList.map(sleepNode(_, false, 50)) :+ sleepNode(lead, true, blockMs)
      else (0 until 20).toList.map(sleepNode(_, false, 50))
    val chain = nodes.zipWithIndex
      .reduceRight[(Node[Any, String, Int, Int], Int)] { case ((l, _), (r, j)) =>
        (Node.Seq(NodeId(s"s$j"), l, r), j)
      }
      ._1
    Node.Gate(NodeId("g"), chain, (_: Int) => false)

  private def poll(real: CheckpointStore, run: RunId, takeover: AtomicLong): UIO[Unit] =
    die(real.claimRun(run, "claimer", 10.seconds)).flatMap {
      case Claim.Acquired(token) =>
        ZIO.succeed(takeover.compareAndSet(0L, java.lang.System.nanoTime())).unit *>
          die(real.releaseRun(run, token))
      case _ => ZIO.sleep(10.millis) *> poll(real, run, takeover)
    }

  private def trial(
      real: CheckpointStore,
      mode: Mode,
      lead: Int,
      blockMs: Long,
      i: Int
  ): Task[Trial] =
    val run = RunId(s"stall-${java.lang.System.nanoTime()}-$i")
    val active = new AtomicLong(0L)
    val takeover = new AtomicLong(0L)
    val renewals = new AtomicInteger(0)
    val delayed = new Delayed(real, mode, renewals)
    for
      started <- Promise.make[Nothing, Unit]
      g = graph(lead, blockMs, active, started)
      t0 <- nano
      holder <- RunLease
        .within(config)(Interpreter.runOrSuspend(g, 1, run))
        .provideEnvironment(ZEnvironment[CheckpointStore](delayed))
        .either
        .fork
      // the claimer starts only once the holder is running, so it can never beat the holder's claim
      _ <- started.await
      claimer <- poll(real, run, takeover).fork
      result <- holder.join.timeoutFail(new RuntimeException("holder did not finish"))(8.seconds)
      stoppedAt <- nano
      _ <- ZIO.sleep(700.millis)
      _ <- claimer.interrupt
      took = takeover.get()
      outcome = result match
        case Right(Right(_)) => "Done"
        case Right(Left(_)) => "Held"
        case Left(GraphError.StoreFailed(_, StoreError.LeaseLost(_, LeaseLossReason.Unconfirmed))) =>
          "Unconfirmed"
        case Left(GraphError.StoreFailed(_, StoreError.LeaseLost(_, LeaseLossReason.Gone))) => "Gone"
        case Left(GraphError.RunBusy(_, _, _)) => "RunBusy"
        case Left(other) => other.toString.take(40)
    yield Trial(
      outcome,
      ms(stoppedAt - t0),
      // the holder is executing until it returns (an interrupt waits for uninterruptible work), so
      // overlap runs from the claimer's acquire to the holder's return, not to its last node's end
      if took > 0 && took < stoppedAt then ms(stoppedAt - took) else 0L,
      took > 0 && took < stoppedAt,
      renewals.get()
    )

  private def median(xs: Seq[Long]): Long = xs.sorted.apply(xs.size / 2)

  private def report(
      label: String,
      real: CheckpointStore,
      mode: Mode,
      lead: Int = 0,
      blockMs: Long = 0L
  ) =
    ZIO.foreach(0 until 7)(i => trial(real, mode, lead, blockMs, i)).flatMap { ts =>
      val outcomes = ts.groupBy(_.outcome).view.mapValues(_.size).toList.sortBy(_._1)
      Console.printLine(
        s"STALL $label outcomes=${outcomes.mkString(",")} stopMs(median)=${median(ts.map(_.stopMs))} " +
          s"overlapMs(max)=${ts.map(_.overlapMs).max} " +
          s"takeoverBeforeStop=${ts.count(_.tookOverBeforeStop)}/7 " +
          s"renewals(median)=${median(ts.map(_.renewals.toLong))}"
      )
    }

  def spec = suite("stall measurement")(
    test("holder behaviour under delayed, hung and healthy renewals") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          real <- PostgresStore
            .layer(PostgresTestSupport.configFor(c).copy(maxPoolSize = 8, leasePoolSize = 4))
            .build
            .map(_.get[CheckpointStore])
          // two discarded warm-up trials: class loading, connection setup and JIT
          _ <- ZIO.foreachDiscard(0 until 2)(i => trial(real, Mode.Healthy, 0, 0L, 100 + i))
          _ <- report("healthy", real, Mode.Healthy)
          _ <- ZIO.foreachDiscard(List(100L, 167L, 250L, 333L, 500L, 1000L)) { n =>
            report(s"late-write N=${n}ms", real, Mode.LateWrite(n.millis)) *>
              report(s"late-response N=${n}ms", real, Mode.LateResponse(n.millis))
          }
          _ <- report("hung renewRun", real, Mode.Hang)
          _ <- report(
            "hung renewRun + uninterruptible 200ms node from ~370ms",
            real,
            Mode.Hang,
            lead = 7,
            blockMs = 200
          )
        yield assertTrue(true)
      }
    },
    test("renewRun cost on the lease pool, one connection, 7 trials of 300 calls") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          real <- PostgresStore
            .layer(PostgresTestSupport.configFor(c).copy(maxPoolSize = 8, leasePoolSize = 4))
            .build
            .map(_.get[CheckpointStore])
          run = RunId("renew-cost")
          claim <- die(real.claimRun(run, "pod", 600.seconds))
          token = claim match
            case Claim.Acquired(t) => t
            case _ => -1L
          _ <- ZIO.foreachDiscard(0 until 100)(_ => die(real.renewRun(run, token, 600.seconds)))
          times <- ZIO.foreach(1 to 7) { _ =>
            nano.flatMap { a =>
              ZIO.foreachDiscard(0 until 300)(_ => die(real.renewRun(run, token, 600.seconds))) *>
                nano.map(b => (b - a) / 1e6 / 300)
            }
          }
          sorted = times.sorted
          _ <- Console.printLine(
            f"RENEWCOST median=${sorted(3)}%.2f ms min=${sorted.head}%.2f max=${sorted.last}%.2f"
          )
        yield assertTrue(true)
      }
    }
  ).provideLayer(PostgresTestSupport.container) @@ TestAspect.withLiveClock @@
    TestAspect.timeout(30.minutes) @@ TestAspect.sequential
