package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.time.Instant
import java.util.concurrent.atomic.{AtomicInteger, AtomicLong}

/**
 * Three measurements behind CLAUDE.md: scheduling noise (tick lateness and `renewRun` round trip,
 * idle and under load) for the lease floor; the parts of a hung-renewal stop; and whether a burst
 * of new connections can fail the driver's SSL probe. Needs Docker. Not on the normal test path.
 */
object NoiseMeasurement extends ZIOSpecDefault:
  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private val nano: UIO[Long] = ZIO.succeed(java.lang.System.nanoTime())
  private def die[A](e: IO[StoreError, A]): UIO[A] =
    e.mapError(x => new RuntimeException(x.toString)).orDie

  private def pct(xs: Seq[Double], p: Double): Double =
    val s = xs.sorted; s(math.min(s.size - 1, (p * s.size).toInt))

  private def summary(label: String, xs: Seq[Double]): String =
    f"NOISE $label n=${xs.size} p50=${pct(xs, 0.5)}%.1f p99=${pct(xs, 0.99)}%.1f max=${xs.max}%.1f ms"

  /** How many cores the burners leave free; 0 starved the run itself (see the results file). */
  private val BurnersLeftFree = 1

  /** Eight fibers committing checkpoints, one CPU burner per core, less `BurnersLeftFree`, on the default executor. */
  private def load(real: CheckpointStore): UIO[Fiber[Nothing, Unit]] =
    def commitsFrom(w: Int, i: Int): UIO[Nothing] =
      die(
        real.commit(
          Checkpoint(
            RunId(s"load-$w"),
            NodeId(s"n$i"),
            Attempt.first,
            intSchema.toDynamic(i),
            None,
            None,
            Instant.EPOCH
          )
        )
      ) *> commitsFrom(w, i + 1)
    val commits = ZIO.foreachPar(0 until 8)(w => commitsFrom(w, 0))
    // on the default executor, where the heartbeat's ticks run: ZIO.succeed does not leave the
    // executor, so each fiber holds a worker thread for 50 ms at a time. One per core.
    val cores = math.max(1, java.lang.Runtime.getRuntime.availableProcessors() - BurnersLeftFree)
    val spin = ZIO.succeed {
      val end = java.lang.System.nanoTime() + 50000000L
      var x = 0L
      while java.lang.System.nanoTime() < end do x += 1
      x
    }
    val burn = ZIO.foreachPar(0 until cores)(_ => spin.forever)
    (commits.unit <&> burn.unit).forkDaemon

  private def ticks(n: Int, ms: Long): UIO[Seq[Double]] =
    ZIO.foreach(0 until n)(_ =>
      nano.flatMap(a => ZIO.sleep(ms.millis) *> nano.map(b => (b - a) / 1e6 - ms))
    )

  private def renewals(real: CheckpointStore, n: Int, run: RunId, token: Long): UIO[Seq[Double]] =
    ZIO.foreach(0 until n)(_ =>
      nano.flatMap(a =>
        die(real.renewRun(run, token, 600.seconds)) *> nano.map(b => (b - a) / 1e6) <* ZIO.sleep(
          167.millis
        )
      )
    )

  private def condition(label: String, real: CheckpointStore, loaded: Boolean) =
    for
      run = RunId(s"noise-$label")
      claim <- die(real.claimRun(run, "pod", 600.seconds))
      token = claim match
        case Claim.Acquired(t) => t
        case _ => -1L
      bg <- if loaded then load(real).map(Some(_)) else ZIO.none
      _ <- ZIO.sleep(2.seconds)
      late <- ticks(300, 167)
      rtt <- renewals(real, 300, run, token)
      _ <- bg.fold(ZIO.unit)(_.interrupt)
      _ <- Console.printLine(summary(s"tick-lateness $label", late))
      _ <- Console.printLine(summary(s"renewRun-roundtrip $label", rtt))
    yield ()

  /** The stamps of one hung-renewal run, relative to the moment the claim was sent. */
  final class Stamps(u: CheckpointStore) extends CheckpointStore:
    val claimSent = new AtomicLong(0); val claimBack = new AtomicLong(0)
    val renewSent = new AtomicLong(0); val interrupted = new AtomicLong(0)
    val releaseStart = new AtomicLong(0); val releaseEnd = new AtomicLong(0)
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
    def claimRun(r: RunId, holder: String, lease: Duration) =
      ZIO.succeed(claimSent.set(java.lang.System.nanoTime())) *>
        u.claimRun(r, holder, lease) <* ZIO.succeed(claimBack.set(java.lang.System.nanoTime()))
    def releaseRun(r: RunId, token: Long) =
      ZIO.succeed(releaseStart.set(java.lang.System.nanoTime())) *> u.releaseRun(r, token) <*
        ZIO.succeed(releaseEnd.set(java.lang.System.nanoTime()))
    def renewRun(r: RunId, token: Long, lease: Duration): IO[StoreError, Renewal] =
      ZIO.succeed(renewSent.compareAndSet(0, java.lang.System.nanoTime())) *> ZIO.never

  private val config =
    RunLease
      .of(
        lease = 500.millis,
        renewEvery = Some(167.millis),
        margin = Some(83.millis),
        releaseTimeout = Some(167.millis),
        allowShortLease = true,
        claimTimeout = Some(167.millis)
      )
      .toOption
      .get

  private def decomposition(real: CheckpointStore, i: Int): Task[Map[String, Double]] =
    val s = new Stamps(real)
    val run = RunId(s"decomp-${java.lang.System.nanoTime()}-$i")
    val started = new AtomicLong(0)
    val node = Node.Effect[Any, String, Int, Int](
      NodeId("n"),
      x =>
        ZIO.succeed(started.set(java.lang.System.nanoTime())) *> ZIO
          .sleep(5.seconds)
          .as(x)
          .onInterrupt(ZIO.succeed(s.interrupted.set(java.lang.System.nanoTime()))),
      intSchema
    )
    val g: Node[Any, String, Int, Int] = Node.Gate(NodeId("g"), node, (_: Int) => false)
    for
      t0 <- nano
      r <- RunLease
        .within(config)(Interpreter.runOrSuspend(g, 1, run))
        .provideEnvironment(ZEnvironment[CheckpointStore](s))
        .either
      tEnd <- nano
      base = s.claimSent.get()
      rel = (x: Long) => (x - base) / 1e6
    yield Map(
      "bind+claim-sent" -> (base - t0) / 1e6,
      "claim-roundtrip" -> rel(s.claimBack.get()),
      "first-renewal-sent" -> rel(s.renewSent.get()),
      "node-interrupted" -> rel(s.interrupted.get()),
      "release-start" -> rel(s.releaseStart.get()),
      "release-end" -> rel(s.releaseEnd.get()),
      "returned" -> rel(tEnd)
    )

  private def burst(label: String, c: PostgreSQLContainer, url: String) =
    ZIO
      .foreach(0 until 12)(_ =>
        ZIO.foreachPar(0 until 8)(_ =>
          ZIO
            .scoped(
              PostgresStore
                .layer(
                  PostgresTestSupport
                    .configFor(c)
                    .copy(jdbcUrl = url, maxPoolSize = 2, leasePoolSize = 1)
                )
                .build
            )
            .either
        )
      )
      .map(_.flatten)
      .flatMap { rs =>
        val fails = rs.collect { case Left(StoreError.Backend(m)) => m.take(110) }
        val kinds = fails.groupBy(identity).view.mapValues(_.size).toList
        Console.printLine(s"SSLBURST $label opens=${rs.size} failed=${fails.size} kinds=$kinds")
      }

  def spec = suite("noise")(
    test("scheduling noise, idle and loaded") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          real <- PostgresStore
            .layer(PostgresTestSupport.configFor(c).copy(maxPoolSize = 12, leasePoolSize = 4))
            .build
            .map(_.get[CheckpointStore])
          _ <- condition("idle", real, loaded = false)
          _ <- condition("loaded", real, loaded = true)
        yield assertTrue(true)
      }
    },
    test("the parts of a hung-renewal stop, 9 trials after 2 warm-ups") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          real <- PostgresStore
            .layer(PostgresTestSupport.configFor(c).copy(maxPoolSize = 8, leasePoolSize = 4))
            .build
            .map(_.get[CheckpointStore])
          _ <- ZIO.foreachDiscard(0 until 2)(i => decomposition(real, 100 + i))
          ts <- ZIO.foreach(0 until 9)(i => decomposition(real, i))
          _ <- ZIO.foreachDiscard(ts.head.keys.toList.sorted) { k =>
            val xs = ts.map(_(k))
            Console.printLine(
              f"DECOMP $k median=${pct(xs, 0.5)}%.1f min=${xs.min}%.1f max=${xs.max}%.1f ms"
            )
          }
        yield assertTrue(true)
      }
    },
    test("a burst of new connections, with the driver's default SSL mode and with it disabled") {
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- burst("default-sslmode", c, c.jdbcUrl)
        _ <- burst("sslmode=disable", c, PostgresTestSupport.noSsl(c.jdbcUrl))
        _ <- burst("default-sslmode", c, c.jdbcUrl)
        _ <- burst("sslmode=disable", c, PostgresTestSupport.noSsl(c.jdbcUrl))
      yield assertTrue(true)
    }
  ).provideLayer(PostgresTestSupport.container) @@ TestAspect.withLiveClock @@
    TestAspect.timeout(40.minutes) @@ TestAspect.sequential
