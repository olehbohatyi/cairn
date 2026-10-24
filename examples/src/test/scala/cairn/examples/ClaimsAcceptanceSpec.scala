package cairn.examples

import cairn.*
import cairn.examples.ClaimsExample.*
import cairn.llm.*
import cairn.store.postgres.*
import cairn.testkit.RecordingLlmClient
import com.dimafeng.testcontainers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import zio.*
import zio.test.*

import java.nio.file.{Files, Paths}
import java.time.Instant

/**
 * The claims scenario end to end against real Postgres, with the model answering from a committed
 * fixture. Predictions for every step are in `measurements/claims-predictions.md`, written before
 * this spec; the P-numbers below refer to them. No test makes a network call: the fixture is
 * replayed, and a request not in it is a typed `Rejected` (P9).
 */
object ClaimsAcceptanceSpec extends ZIOSpecDefault:

  // ---- plumbing

  private val container: ZLayer[Any, Throwable, PostgreSQLContainer] =
    ZLayer.scoped(
      ZIO.acquireRelease(
        ZIO.attemptBlocking {
          val c = PostgreSQLContainer(dockerImageNameOverride =
            DockerImageName.parse("postgres:16-alpine")
          )
          c.start()
          c
        }
      )(c => ZIO.attemptBlocking(c.stop()).ignore)
    )

  private def config(c: PostgreSQLContainer): PostgresConfig =
    val url = c.jdbcUrl
    // the container has no SSL; see PostgresTestSupport in store-postgres
    val plain = if url.contains("sslmode=") then url
    else url + (if url.contains("?") then "&" else "?") + "sslmode=disable"
    PostgresConfig(plain, c.username, c.password, maxPoolSize = 8)

  /**
   * zio-test's default clock never advances by itself, so a test that waits on real time (a lease
   * heartbeat, a retry with a sleep) hangs on it until the suite timeout. This fails the test at
   * once instead; keep it under `TestAspect.withLiveClock`. (The first version of this spec ran on
   * `TestClock`: its heartbeats never ticked.)
   */
  private val requireLiveClock: IO[Throwable, Unit] =
    for
      a <- Clock.nanoTime
      _ <- ZIO.attemptBlocking(Thread.sleep(20))
      b <- Clock.nanoTime
      _ <- ZIO
        .fail(
          new RuntimeException(
            "this spec needs TestAspect.withLiveClock: the clock did not advance"
          )
        )
        .when(b - a < 10_000_000L)
    yield ()

  /** One process: a store over its own pools, closed when the scope ends. */
  private def openStore(c: PostgreSQLContainer): ZIO[Scope, StoreError, CheckpointStore] =
    PostgresStore.layer(config(c)).build.map(_.get[CheckpointStore])

  private def fixture: Task[String] =
    ZIO.attemptBlocking {
      val start = Paths.get(java.lang.System.getProperty("user.dir")).toAbsolutePath
      Iterator
        .iterate(Option(start))(_.flatMap(d => Option(d.getParent)))
        .takeWhile(_.isDefined)
        .flatten
        .map(_.resolve("examples/fixtures/claims.json"))
        .find(Files.exists(_))
        .map(_.toString)
        .getOrElse("examples/fixtures/claims.json")
    }

  final private class CountingClient(inner: LlmClient, calls: Ref[Int]) extends LlmClient:
    def complete(request: LlmRequest): IO[LlmError, LlmResponse] =
      calls.update(_ + 1) *> inner.complete(request)

  final private case class Counts(
      llm: Ref[Int],
      fraud: Ref[Int],
      estimate: Ref[Int],
      judge: Ref[Int],
      settle: Ref[Int]
  ):
    def snapshot: UIO[(Int, Int, Int, Int, Int)] =
      for a <- llm.get; b <- fraud.get; c <- estimate.get; d <- judge.get; e <- settle.get
      yield (a, b, c, d, e)

  private val newCounts: UIO[Counts] =
    for a <- Ref.make(0); b <- Ref.make(0); c <- Ref.make(0); d <- Ref.make(0); e <- Ref.make(0)
    yield Counts(a, b, c, d, e)

  private def hooks(
      counts: Counts,
      latch: Option[(Promise[Nothing, Unit], Promise[Nothing, Unit])] = None
  ) =
    Hooks(
      onFraud = counts.fraud.update(_ + 1),
      onEstimate = counts.estimate.update(_ + 1),
      onJudge = counts.judge.update(_ + 1),
      beforeSettle =
        counts.settle.update(_ + 1) *> latch.fold(ZIO.unit) { case (started, release) =>
          started.succeed(()) *> release.await
        }
    )

  /** The replay client, counting the calls made to it. */
  private def llmEnv(counts: Counts): ZIO[Scope, LlmError, ZEnvironment[LlmClient]] =
    fixture.orDie.flatMap(path =>
      RecordingLlmClient
        .replay(path)
        .build
        .map(l => ZEnvironment[LlmClient](new CountingClient(l.get[LlmClient], counts.llm)))
    )

  private def die[A](effect: IO[StoreError, A]): UIO[A] =
    effect.mapError(e => new RuntimeException(e.toString)).orDie

  /**
   * The class path of this test JVM for a child process. Under sbt's forked runner
   * `java.class.path` is only the worker's jars and the tests are loaded by a URLClassLoader, so
   * its URLs (and its parents') are what a child needs.
   */
  private def childClasspath: String =
    Iterator
      .iterate(Option(getClass.getClassLoader))(_.flatMap(l => Option(l.getParent)))
      .takeWhile(_.isDefined)
      .flatten
      .collect { case u: java.net.URLClassLoader => u.getURLs.toList }
      .flatten
      .map(u => java.nio.file.Paths.get(u.toURI).toString)
      .++(java.lang.System.getProperty("java.class.path").split(java.io.File.pathSeparator))
      .toList
      .distinct
      .mkString(java.io.File.pathSeparator)

  /**
   * A second JVM running `KillableRun` against the same Postgres, with this test's class path. It
   * is killed when the enclosing scope closes, however the test ends (a failed assertion, a
   * timeout), so no JVM is left holding connections and a lease. Returns once the child has printed
   * `ready`; fails, with everything it printed, if it exits first or says nothing for 90 s. Its
   * output is drained by a daemon thread into a queue, so the wait can time out.
   */
  private def startChild(
      mode: String,
      runId: RunId,
      fixturePath: String,
      cfg: PostgresConfig,
      leaseMillis: Long,
      ready: String
  ): ZIO[Scope, Throwable, Process] =
    startChildSeeing(mode, runId, fixturePath, cfg, leaseMillis, ready).map(_._1)

  /** [[startChild]], also returning the lines the child printed before `ready`. */
  private def startChildSeeing(
      mode: String,
      runId: RunId,
      fixturePath: String,
      cfg: PostgresConfig,
      leaseMillis: Long,
      ready: String
  ): ZIO[Scope, Throwable, (Process, List[String])] =
    for
      process <- ZIO.acquireRelease(ZIO.attemptBlocking {
        val javaBin = java.nio.file.Paths
          .get(java.lang.System.getProperty("java.home"), "bin", "java")
          .toString
        new ProcessBuilder(
          javaBin,
          "-cp",
          childClasspath,
          "cairn.examples.KillableRun",
          cfg.jdbcUrl,
          cfg.user,
          cfg.password,
          runId.value,
          fixturePath,
          leaseMillis.toString,
          mode
        ).redirectErrorStream(true).start()
      })(p => ZIO.succeed(p.destroyForcibly()).unit)
      lines = new java.util.concurrent.LinkedBlockingQueue[Option[String]]()
      _ <- ZIO.succeed {
        val t = new Thread(() =>
          val reader =
            new java.io.BufferedReader(new java.io.InputStreamReader(process.getInputStream))
          Iterator
            .continually(Option(reader.readLine()))
            .takeWhile(_.isDefined)
            .foreach(l => lines.put(l))
          lines.put(None)
        )
        t.setDaemon(true)
        t.start()
      }
      result <- ZIO
        .attemptBlocking {
          val deadline = java.lang.System.nanoTime() + 90_000_000_000L
          @scala.annotation.tailrec
          def await(seen: List[String]): Either[String, List[String]] =
            val left = deadline - java.lang.System.nanoTime()
            if left <= 0 then
              Left(s"no $ready in 90 s; the child printed:\n${seen.reverse.mkString("\n")}")
            else
              Option(lines.poll(left, java.util.concurrent.TimeUnit.NANOSECONDS)) match
                case None => await(seen)
                case Some(None) =>
                  Left(
                    s"the child exited before $ready; its output:\n${seen.reverse.mkString("\n")}"
                  )
                case Some(Some(line)) if line == ready => Right(seen.reverse)
                case Some(Some(other)) => await(other :: seen)
          await(Nil)
        }
        .flatMap {
          case Right(before) => ZIO.succeed(before)
          case Left(why) => ZIO.fail(new RuntimeException(why))
        }
        .map(before => (process, before))
    yield result

  private def lease(holder: String): RunLease = RunLease.of(holder = holder).toOption.get

  private def total(costs: Chunk[Money]): Long = costs.map(_.micros).sum

  private def checkpointsOf(store: CheckpointStore, runId: RunId): UIO[Int] =
    die(store.list(runId)).map(_.size)

  private def leaseFree(store: CheckpointStore, runId: RunId): UIO[Boolean] =
    die(store.claimRun(runId, "probe", 10.seconds)).flatMap {
      case Claim.Acquired(token) => die(store.releaseRun(runId, token)).as(true)
      case _ => ZIO.succeed(false)
    }

  private def firstGate(r: Either[Suspended, ClaimDecision]): Option[PendingGate] =
    r.left.toOption.map(_.pending.head)

  // ---- the scenario

  def spec = suite("claims, end to end")(
    test("P1-P3 BIG: hold at the gate, restart the pool, resume and settle") {
      val runId = RunId("claims-big-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        // first process
        first <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            r <- RunLease
              .within(lease("pod-1"))(
                Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
              )
              .provideEnvironment(env)
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            pending <- die(store.pendingGates(runId))
            free <- leaseFree(store, runId)
          yield (r, n, total(spent), pending.size, free)
        }
        (r1, n1, spent1, pending1, free1) = first
        afterFirst <- counts.snapshot
        // second process, new pools over the same database
        second <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            listed <- GateDecisions.pending(runId).provideEnvironment(ZEnvironment(store))
            gate <- listed match
              case PendingResult.Listed(live, stale) => ZIO.succeed((live, stale))
              case PendingResult.RunNotBound => ZIO.dieMessage("run not bound after restart")
            resumed <- RunLease
              .within(lease("pod-2"))(
                Interpreter.resume(
                  build(hooks(counts)),
                  big,
                  runId,
                  gate._1.head,
                  Decision.Grant,
                  "alice",
                  None
                )
              )
              .provideEnvironment(env)
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            audit <- die(store.gateDecisions(runId))
            free <- leaseFree(store, runId)
          yield (gate._1.size, gate._2.size, resumed, n, total(spent), audit.size, free)
        }
        (live, stale, resumed, n2, spent2, audits, free2) = second
        afterSecond <- counts.snapshot
      yield assertTrue(
        // P1: suspended at exactly one gate; one call to the model and one of each other node; 4 checkpoints
        firstGate(r1).exists(_.key.value.endsWith("approve")),
        afterFirst == (1, 1, 1, 1, 0),
        n1 == 4,
        spent1 == 4650L,
        pending1 == 1,
        free1,
        // P2: after the restart the one gate is live and nothing is stale
        live == 1,
        stale == 0,
        // P3: resumed to the end; nothing re-run except settle; spend unchanged
        resumed.isInstanceOf[Resumed.Ran[?, ?]],
        resumed match
          case Resumed.Ran(Right(d)) => d.approved && d.amount == 7560
          case _ => false,
        afterSecond == (1, 1, 1, 1, 1),
        n2 == 5,
        spent2 == 4650L,
        audits == 1,
        free2
      )
    },
    test("P4 SMALL: the gate does not hold") {
      val runId = RunId("claims-small-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            r <- RunLease
              .within(lease("pod-1"))(
                Interpreter.runOrSuspend(build(hooks(counts)), small, runId)
              )
              .provideEnvironment(env)
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            state <- die(store.gateState(runId, NodeId("claim#0/review#1/approve"), Attempt.first))
            pending <- die(store.pendingGates(runId))
          yield (r, n, total(spent), pending.size, state.map(_.status))
        }
        (r, n, spent, pending, state) = out
        snap <- counts.snapshot
      yield assertTrue(
        r.isRight,
        n == 5,
        spent == 4650L,
        pending == 0,
        state.contains(GateStatus.NotRequired),
        snap == (1, 1, 1, 1, 1)
      )
    },
    test("P5 P6: two resumes of one decision at once, then the opposite decision") {
      val runId = RunId("claims-big-contend")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        out <- ZIO.scoped {
          for
            storeA <- openStore(c)
            storeB <- openStore(c)
            llm <- llmEnv(counts)
            envA = llm ++ ZEnvironment(storeA)
            envB = llm ++ ZEnvironment(storeB)
            _ <- RunLease
              .within(lease("pod-1"))(
                Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
              )
              .provideEnvironment(envA)
            gate <- GateDecisions.pending(runId).provideEnvironment(ZEnvironment(storeA)).flatMap {
              case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
              case PendingResult.RunNotBound => ZIO.dieMessage("run not bound")
            }
            // pod-1 resumes and is held inside settle
            a <- RunLease
              .within(lease("pod-1"))(
                Interpreter.resume(
                  build(hooks(counts, Some((started, release)))),
                  big,
                  runId,
                  gate,
                  Decision.Grant,
                  "alice",
                  None
                )
              )
              .provideEnvironment(envA)
              .fork
            _ <- started.await
            // pod-2 resumes the same decision while pod-1 holds the run
            b <- RunLease
              .within(lease("pod-2"))(
                Interpreter
                  .resume(build(hooks(counts)), big, runId, gate, Decision.Grant, "alice", None)
              )
              .provideEnvironment(envB)
            _ <- release.succeed(())
            aResult <- a.join
            // the opposite decision after the grant
            opposite <- RunLease
              .within(lease("pod-2"))(
                Interpreter
                  .resume(build(hooks(counts)), big, runId, gate, Decision.Deny, "bob", None)
              )
              .provideEnvironment(envB)
            n <- checkpointsOf(storeA, runId)
            audit <- die(storeA.gateDecisions(runId))
          yield (aResult, b, opposite, n, audit.size)
        }
        (aResult, bResult, opposite, n, audits) = out
        snap <- counts.snapshot
      yield assertTrue(
        // P5
        aResult match
          case Resumed.Ran(Right(_)) => true
          case _ => false,
        bResult match
          case Resumed.DecidedButBusy("pod-1", _, false) => true
          case _ => false,
        snap == (1, 1, 1, 1, 1),
        n == 5,
        audits == 1,
        // P6
        opposite match
          case Resumed.NotApplied(DecideResult.AlreadyDecided(s)) => s.status == GateStatus.Granted
          case _ => false
      )
    },
    test("P7 BUDGET: a ceiling crossed after extract commits, then raised") {
      val runId = RunId("claims-budget-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            first <- Budget
              .within(Budget.usd(0.003))(
                RunLease.within(lease("pod-1"))(
                  Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
                )
              )
              .provideEnvironment(env)
              .either
            n1 <- checkpointsOf(store, runId)
            snap1 <- counts.snapshot
            second <- Budget
              .within(Budget.usd(0.01))(
                RunLease.within(lease("pod-1"))(
                  Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
                )
              )
              .provideEnvironment(env)
              .either
            n2 <- checkpointsOf(store, runId)
          yield (first, n1, snap1, second, n2)
        }
        (first, n1, snap1, second, n2) = out
        snap2 <- counts.snapshot
      yield assertTrue(
        first match
          case Left(GraphError.BudgetExceeded(spent, ceiling)) =>
            spent.micros == 4650L && ceiling.micros == 3000L
          case _ => false,
        n1 == 1,
        snap1 == (1, 0, 0, 0, 0),
        second.exists(_.isLeft),
        n2 == 4,
        snap2._1 == 1
      )
    },
    test("P8 BUDGET: refused before the call when the worst case cannot fit") {
      val runId = RunId("claims-budget-2")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            r <- Budget
              .within(Budget.usd(0.002))(
                RunLease.within(lease("pod-1"))(
                  Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
                )
              )
              .provideEnvironment(env)
              .either
            n <- checkpointsOf(store, runId)
          yield (r, n)
        }
        (r, n) = out
        snap <- counts.snapshot
      yield assertTrue(
        r match
          case Left(GraphError.NodeFailed(_, LlmError.WouldExceedBudget(worst, room))) =>
            worst.micros == 2560L && room.micros == 2000L
          case _ => false,
        n == 0,
        snap._1 == 0
      )
    },
    test(
      "P11 P12 ZERO: the judge rejects the decision, the gate never evaluates, and a rerun fails the same way"
    ) {
      val runId = RunId("claims-zero-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            run = RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(hooks(counts)), zero, runId))
              .provideEnvironment(env)
              .either
            first <- run
            n1 <- checkpointsOf(store, runId)
            snap1 <- counts.snapshot
            spent <- die(store.costs(runId))
            pending <- die(store.pendingGates(runId))
            gate <- die(
              store.gateState(runId, NodeId("claim#0/review#1/approve"), Attempt.first)
            )
            free <- leaseFree(store, runId)
            second <- run
            n2 <- checkpointsOf(store, runId)
            snap2 <- counts.snapshot
          yield (first, n1, snap1, total(spent), pending.size, gate, free, second, n2, snap2)
        }
        (first, n1, snap1, spent, pending, gate, free, second, n2, snap2) = out
      yield assertTrue(
        // P11
        first match
          case Left(GraphError.VerificationFailed(id, _)) => id.value == "audit"
          case _ => false,
        snap1 == (1, 1, 1, 1, 0),
        n1 == 4,
        pending == 0,
        gate.isEmpty,
        spent == 4650L,
        free,
        // P12: the failed verdict replays as a failure; the judge is not called again
        second match
          case Left(GraphError.VerificationFailed(id, _)) => id.value == "audit"
          case _ => false,
        snap2 == (1, 1, 1, 1, 0),
        n2 == 4
      )
    },
    test(
      "P13 REPAIR: a Loop asks again with the rejection fed back until code accepts the answer"
    ) {
      val runId = RunId("claims-repair-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            r <- Interpreter.run(repairGraph, repair, runId).provideEnvironment(env).either
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
          yield (r, n, total(spent))
        }
        (r, n, spent) = out
        snap <- counts.snapshot
      yield assertTrue(
        r.exists(_.amount == 700),
        snap._1 == 2,
        n == 4,
        spent == 9300L
      )
    },
    test("P14 HOPELESS: the Loop gives up after three attempts, and a rerun makes no new call") {
      val runId = RunId("claims-hopeless-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            first <- Interpreter.run(repairGraph, hopeless, runId).provideEnvironment(env).either
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            second <- Interpreter.run(repairGraph, hopeless, runId).provideEnvironment(env).either
          yield (first, n, total(spent), second)
        }
        (first, n, spent, second) = out
        snap <- counts.snapshot
      yield assertTrue(
        first match
          case Left(GraphError.Exhausted(id, 3)) => id.value == "repair"
          case _ => false,
        n == 6,
        spent == 13950L,
        second match
          case Left(GraphError.Exhausted(id, 3)) => id.value == "repair"
          case _ => false,
        snap._1 == 3
      )
    },
    test(
      "P15 an interrupted run: the node that was in flight runs again, committed work does not"
    ) {
      val runId = RunId("claims-interrupted-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        estimateStarted <- Promise.make[Nothing, Unit]
        // first process: `estimate` never returns; once fraud has committed the run is interrupted and
        // the store's pools are closed
        crashed <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            hung = hooks(counts).copy(onEstimate =
              counts.estimate.update(_ + 1) *> estimateStarted.succeed(()) *> ZIO.never
            )
            fiber <- RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(hung), big, runId))
              .provideEnvironment(env)
              .fork
            _ <- estimateStarted.await
            _ <- die(store.list(runId)).repeatUntil(_.size == 2).timeout(30.seconds)
            _ <- fiber.interrupt
            n <- checkpointsOf(store, runId)
          yield n
        }
        afterCrash <- counts.snapshot
        // second process: new pools, same RunId, plain hooks
        second <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            r <- RunLease
              .within(lease("pod-2"))(Interpreter.runOrSuspend(build(hooks(counts)), big, runId))
              .provideEnvironment(env)
              .either
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            free <- leaseFree(store, runId)
          yield (r, n, total(spent), free)
        }
        (r, n, spent, free) = second
        afterSecond <- counts.snapshot
      yield assertTrue(
        crashed == 2,
        afterCrash == (1, 1, 1, 0, 0),
        r.exists(_.isLeft),
        afterSecond == (1, 1, 2, 1, 0),
        n == 4,
        spent == 4650L,
        free
      )
    },
    test(
      "P16 P17 a failing fan-out branch: the failure is typed, the rerun does only what is missing"
    ) {
      val runId = RunId("claims-fraud-down-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            down = hooks(counts).copy(onFraud =
              counts.fraud.update(_ + 1) *> ZIO.fail(LlmError.Rejected("fraud service down"))
            )
            first <- RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(down), big, runId))
              .provideEnvironment(env)
              .either
            n1 <- checkpointsOf(store, runId)
            snap1 <- counts.snapshot
            attempts <- die(store.listAttempts(runId))
            gate <- die(store.gateState(runId, NodeId("claim#0/review#1/approve"), Attempt.first))
            free <- leaseFree(store, runId)
            second <- RunLease
              .within(lease("pod-1"))(
                Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
              )
              .provideEnvironment(env)
              .either
            n2 <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
          yield (first, n1, snap1, attempts, gate, free, second, n2, total(spent))
        }
        (first, n1, snap1, attempts, gate, free, second, n2, spent) = out
        snap2 <- counts.snapshot
      yield assertTrue(
        // P16
        first match
          case Left(GraphError.NodeFailed(id, LlmError.Rejected("fraud service down"))) =>
            id.value.contains("fraud")
          case _ => false,
        n1 == 1 || n1 == 2,
        snap1._1 == 1 && snap1._2 == 1 && snap1._4 == 0 && snap1._5 == 0,
        attempts.size == 1 && attempts.head.nodeId.value.contains("fraud"),
        gate.isEmpty,
        free,
        // P17
        second.exists(_.isLeft),
        snap2._1 == 1 && snap2._2 == 2 && snap2._4 == 1 && snap2._5 == 0,
        // the exact relation behind the range: `estimate` ran once in the first run (or not at all if the
        // failure landed first) and ran again only if it had not committed
        snap2._3 == snap1._3 + (if n1 == 2 then 0 else 1),
        n2 == 4,
        spent == 4650L
      )
    },
    test("P18 P19 a Deny stops the run and is terminal: a later Grant changes nothing") {
      val runId = RunId("claims-denied-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            _ <- RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(hooks(counts)), big, runId))
              .provideEnvironment(env)
            gate <- GateDecisions.pending(runId).provideEnvironment(ZEnvironment(store)).flatMap {
              case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
              case PendingResult.RunNotBound => ZIO.dieMessage("run not bound")
            }
            denied <- RunLease
              .within(lease("pod-1"))(
                Interpreter.resume(
                  build(hooks(counts)),
                  big,
                  runId,
                  gate,
                  Decision.Deny,
                  "bob",
                  Some("fraud suspected")
                )
              )
              .provideEnvironment(env)
            state <- die(store.gateState(runId, gate.key, gate.attempt))
            audit1 <- die(store.gateDecisions(runId))
            granted <- RunLease
              .within(lease("pod-1"))(
                Interpreter
                  .resume(build(hooks(counts)), big, runId, gate, Decision.Grant, "alice", None)
              )
              .provideEnvironment(env)
            audit2 <- die(store.gateDecisions(runId))
          yield (denied, state, audit1, granted, audit2)
        }
        (denied, state, audit1, granted, audit2) = out
        snap <- counts.snapshot
      yield assertTrue(
        // P18
        denied match
          case Resumed.DecidedButFailed(
                GraphError.ApprovalDenied(_, "bob", Some("fraud suspected"))
              ) =>
            true
          case _ => false,
        state.exists(_.status == GateStatus.Denied),
        audit1.size == 1 && audit1.head.decision == Decision.Deny && audit1.head.decidedBy == "bob",
        // P19
        granted match
          case Resumed.NotApplied(DecideResult.AlreadyDecided(s)) => s.status == GateStatus.Denied
          case _ => false,
        audit2.size == 1,
        snap._5 == 0
      )
    },
    test(
      "P20 P21 P22 GraphVersion: a closure change is caught by the version, a structure change by the fingerprint"
    ) {
      val runId = RunId("claims-version-1")
      val v1 = GraphVersion.of("claims", "1").toOption.get
      val v2 = GraphVersion.of("claims", "2").toOption.get
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            first <- GraphVersion
              .within(v1)(
                RunLease.within(lease("pod-1"))(
                  Interpreter.runOrSuspend(build(hooks(counts)), big, runId)
                )
              )
              .provideEnvironment(env)
            bound <- die(store.runBinding(runId))
            gate <- GateDecisions.pending(runId).provideEnvironment(ZEnvironment(store)).flatMap {
              case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
              case PendingResult.RunNotBound => ZIO.dieMessage("run not bound")
            }
            grant = (graph: Claims) =>
              Interpreter.resume(graph, big, runId, gate, Decision.Grant, "alice", None)
            underV2 <- GraphVersion
              .within(v2)(RunLease.within(lease("pod-1"))(grant(build(hooks(counts)))))
              .provideEnvironment(env)
            audit1 <- die(store.gateDecisions(runId))
            snap1 <- counts.snapshot
            noVersion <- RunLease
              .within(lease("pod-1"))(grant(build(hooks(counts))))
              .provideEnvironment(env)
            audit2 <- die(store.gateDecisions(runId))
            renamed <- GraphVersion
              .within(v1)(RunLease.within(lease("pod-1"))(grant(build(hooks(counts), "payout"))))
              .provideEnvironment(env)
            ok <- GraphVersion
              .within(v1)(RunLease.within(lease("pod-1"))(grant(build(hooks(counts)))))
              .provideEnvironment(env)
            n <- checkpointsOf(store, runId)
          yield (first, bound, underV2, audit1, snap1, noVersion, audit2, renamed, ok, n)
        }
        (first, bound, underV2, audit1, snap1, noVersion, audit2, renamed, ok, n) = out
        snap <- counts.snapshot
      yield assertTrue(
        // P20
        first.isLeft,
        bound.flatMap(_.version) == Some(v1),
        // P21
        underV2 match
          case Resumed.DecidedButFailed(
                GraphError.StoreFailed(
                  _,
                  StoreError.VersionMismatch(_, Some(a), Some(b), Fingerprint.Comparison.Same)
                )
              ) =>
            a == v1 && b == v2
          case _ => false,
        audit1.size == 1,
        snap1._5 == 0,
        noVersion match
          case Resumed.DecidedButFailed(
                GraphError.StoreFailed(
                  _,
                  StoreError.VersionMismatch(_, Some(a), None, Fingerprint.Comparison.Same)
                )
              ) =>
            a == v1
          case _ => false,
        audit2.size == 1,
        // P22: the same version with another structure is a graph mismatch, not a version mismatch
        renamed match
          case Resumed.DecidedButFailed(
                GraphError.StoreFailed(
                  _,
                  StoreError.GraphMismatch(_, Fingerprint.Comparison.Different(shown, _))
                )
              ) =>
            shown.exists {
              case Fingerprint.Difference.Missing(p) => p.contains("settle")
              case _ => false
            } && shown.exists {
              case Fingerprint.Difference.Extra(p) => p.contains("payout")
              case _ => false
            }
          case _ => false,
        // and the same decision under the right version proceeds
        ok match
          case Resumed.Ran(Right(_)) => true
          case _ => false,
        snap == (1, 1, 1, 1, 1),
        n == 5
      )
    },
    test("P23 REBIND: an operator moves the binding after a deploy; committed work is not redone") {
      val runId = RunId("claims-rebind-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            _ <- RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(hooks(counts)), big, runId))
              .provideEnvironment(env)
            gate <- GateDecisions.pending(runId).provideEnvironment(ZEnvironment(store)).flatMap {
              case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
              case PendingResult.RunNotBound => ZIO.dieMessage("run not bound")
            }
            renamedGraph = build(hooks(counts), "payout")
            grant = RunLease
              .within(lease("pod-2"))(
                Interpreter.resume(renamedGraph, big, runId, gate, Decision.Grant, "alice", None)
              )
              .provideEnvironment(env)
            refused <- grant
            audit <- die(store.gateDecisions(runId))
            snap1 <- counts.snapshot
            old <- GraphBinding.current(runId).provideEnvironment(ZEnvironment(store))
            rebound <- GraphBinding
              .rebind(runId, renamedGraph, old.get, Some("deploy renamed settle to payout"))
              .provideEnvironment(ZEnvironment(store))
            resumed <- grant
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            history <- die(store.rebindHistory(runId))
            stale <- GraphBinding
              .rebind(runId, renamedGraph, old.get, None)
              .provideEnvironment(ZEnvironment(store))
            history2 <- die(store.rebindHistory(runId))
          yield (
            refused,
            audit,
            snap1,
            old,
            rebound,
            resumed,
            n,
            total(spent),
            history,
            stale,
            history2
          )
        }
        (refused, audit, snap1, old, rebound, resumed, n, spent, history, stale, history2) = out
        snap <- counts.snapshot
      yield assertTrue(
        refused match
          case Resumed.DecidedButFailed(
                GraphError.StoreFailed(
                  _,
                  StoreError.GraphMismatch(_, Fingerprint.Comparison.Different(_, _))
                )
              ) =>
            true
          case _ => false,
        audit.size == 1,
        snap1._5 == 0,
        rebound match
          case GraphBinding.RebindResult
                .Rebound(Fingerprint.Comparison.Different(shown, _), written) =>
            shown.exists {
              case Fingerprint.Difference.Missing(p) => p.contains("settle")
              case _ => false
            } && shown.exists {
              case Fingerprint.Difference.Extra(p) => p.contains("payout")
              case _ => false
            } && written.version.isEmpty && Some(written) != old
          case _ => false,
        resumed match
          case Resumed.Ran(Right(_)) => true
          case _ => false,
        snap == (1, 1, 1, 1, 1),
        n == 5,
        spent == 4650L,
        history.size == 1,
        history.head.kind == RebindKind.Rebind,
        history.head.reason.contains("deploy renamed settle to payout"),
        history.head.old.exists(_.fingerprint != history.head.replacement.fingerprint),
        stale match
          case GraphBinding.RebindResult.Stale(Some(_)) => true
          case _ => false,
        history2.size == 1
      )
    },
    test(
      "P24 ADOPT: a run with checkpoints and no binding is refused until an operator vouches for it"
    ) {
      val runId = RunId("claims-adopt-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            // a checkpoint this graph never wrote, as after a restore from a backup
            _ <- die(
              store.commit(
                Checkpoint(
                  runId,
                  NodeId("claim#0/review#0/extract"),
                  Attempt.first,
                  ClaimsExample.given_Schema_ClaimData.toDynamic(ClaimData("P-1", 8400, "hail")),
                  None,
                  None,
                  Instant.now()
                )
              )
            )
            run = RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(hooks(counts)), big, runId))
              .provideEnvironment(env)
              .either
            refused <- run
            snap1 <- counts.snapshot
            adopted <- GraphBinding
              .adoptOrphan(runId, graph, "restored from a backup")
              .provideEnvironment(ZEnvironment(store))
            after <- run
            n <- checkpointsOf(store, runId)
            spent <- die(store.costs(runId))
            again <- GraphBinding
              .adoptOrphan(runId, graph, "again")
              .provideEnvironment(ZEnvironment(store))
            history <- die(store.rebindHistory(runId))
          yield (refused, snap1, adopted, after, n, total(spent), again, history)
        }
        (refused, snap1, adopted, after, n, spent, again, history) = out
        snap <- counts.snapshot
      yield assertTrue(
        refused match
          case Left(GraphError.StoreFailed(_, StoreError.BindingMissing(_))) => true
          case _ => false,
        snap1 == (0, 0, 0, 0, 0),
        adopted == Adoption.Adopted,
        after.exists(_.isLeft),
        snap == (0, 1, 1, 1, 0),
        n == 4,
        spent == 0L,
        again match
          case Adoption.NotOrphaned(Some(_)) => true
          case _ => false,
        history.size == 1 && history.head.kind == RebindKind.Adopt &&
          history.head.reason.contains("restored from a backup")
      )
    },
    test(
      "P25-P29 a killed process: the dead holder's lease expires, the survivor does only the unfinished node"
    ) {
      val runId = RunId("claims-killed-1")
      val leaseMillis = 3000L
      ZIO.scoped(
        for
          c <- ZIO.service[PostgreSQLContainer]
          counts <- newCounts
          path <- fixture
          cfg = config(c)
          // the child JVM, killed with SIGKILL once it says READY; startChild kills it when the scope closes
          process <- startChild("settle", runId, path, cfg, leaseMillis, "READY")
          out <- ZIO.scoped {
            for
              store <- openStore(c)
              llm <- llmEnv(counts)
              env = llm ++ ZEnvironment(store)
              // P25: observed just before the kill
              n0 <- checkpointsOf(store, runId)
              spent0 <- die(store.costs(runId))
              pending0 <- die(store.pendingGates(runId))
              killed <- Clock.nanoTime
              _ <- ZIO.attemptBlocking {
                process.destroyForcibly()
                process.waitFor()
              }
              exitedAt <- Clock.nanoTime
              attempt = RunLease
                .within(lease("survivor"))(
                  Interpreter.runOrSuspend(build(hooks(counts)), small, runId)
                )
                .provideEnvironment(env)
                .either
              first <- attempt
              snapAfterFirst <- counts.snapshot
              // P27: retry every 100 ms until it succeeds, timing from the kill
              second <- attempt
                .repeat(
                  Schedule.spaced(100.millis) && Schedule
                    .recurWhile[Either[GraphError[LlmError], Either[Suspended, ClaimDecision]]](
                      _.left.exists(_.isInstanceOf[GraphError.RunBusy[?]])
                    )
                )
                .map(_._2)
                .timeoutFail(new RuntimeException("the lease never expired"))(60.seconds)
              tookOver <- Clock.nanoTime
              n1 <- checkpointsOf(store, runId)
              spent1 <- die(store.costs(runId))
              free <- leaseFree(store, runId)
            yield (
              n0,
              total(spent0),
              pending0.size,
              first,
              snapAfterFirst,
              second,
              (tookOver - killed) / 1000000L,
              (exitedAt - killed) / 1000000L,
              n1,
              total(spent1),
              free
            )
          }
          (n0, spent0, pending0, first, snapFirst, second, gapMs, exitMs, n1, spent1, free) = out
          snap <- counts.snapshot
          _ <- Console.printLine(
            s"KILL gap-to-takeover-ms=$gapMs exit-ms=$exitMs lease-ms=$leaseMillis"
          )
        yield assertTrue(
          // P25
          n0 == 4,
          spent0 == 4650L,
          pending0 == 0,
          // P26
          first match
            case Left(GraphError.RunBusy(_, "child", _, false)) => true
            case _ => false,
          snapFirst == (0, 0, 0, 0, 0),
          // P27
          gapMs >= 1800L && gapMs <= 3600L,
          // P28
          second.exists(_.isRight),
          snap == (0, 0, 0, 0, 1),
          n1 == 5,
          spent1 == 4650L,
          // P29
          free
        )
      )
    },
    test(
      "P35 a killed process: the key the dead holder's body saw is the key the survivor's body sees"
    ) {
      // 1 by default; set -Dcairn.keykill.reps=10 to repeat the whole kill-and-resume ten times
      val reps = java.lang.Integer.getInteger("cairn.keykill.reps", 1).intValue
      def round(i: Int): ZIO[
        PostgreSQLContainer,
        Any,
        (Option[String], List[Option[IdempotencyKey]], Boolean)
      ] =
        val runId = RunId(s"claims-key-killed-$i")
        ZIO.scoped(
          for
            c <- ZIO.service[PostgreSQLContainer]
            path <- fixture
            cfg = config(c)
            started <- startChildSeeing("key", runId, path, cfg, 3000L, "READY")
            (process, before) = started
            childKey = before.collectFirst {
              case l if l.startsWith("KEY ") => l.stripPrefix("KEY ")
            }
            _ <- ZIO.attemptBlocking {
              process.destroyForcibly()
              process.waitFor()
            }
            keys <- Ref.make(List.empty[Option[IdempotencyKey]])
            counts <- newCounts
            finished <- ZIO.scoped {
              for
                store <- openStore(c)
                llm <- llmEnv(counts)
                env = llm ++ ZEnvironment(store)
                survivor = Hooks.none.copy(beforeSettle =
                  IdempotencyKey.current.flatMap(k => keys.update(_ :+ k))
                )
                attempt = RunLease
                  .within(lease("survivor"))(
                    Interpreter.runOrSuspend(build(survivor), small, runId)
                  )
                  .provideEnvironment(env)
                  .either
                done <- attempt
                  .repeat(
                    Schedule.spaced(100.millis) && Schedule
                      .recurWhile[Either[GraphError[LlmError], Either[Suspended, ClaimDecision]]](
                        _.left.exists(_.isInstanceOf[GraphError.RunBusy[?]])
                      )
                  )
                  .map(_._2)
                  .timeoutFail(new RuntimeException("the lease never expired"))(60.seconds)
              yield done.exists(_.isRight)
            }
            seen <- keys.get
          yield (childKey, seen, finished)
        )
      for
        rounds <- ZIO.foreach(1 to reps)(round)
        _ <- Console.printLine(
          s"KEYKILL rounds=$reps equal=${rounds
              .count { case (child, seen, _) => seen.flatten.map(_.value) == child.toList }}"
        )
      yield assertTrue(
        rounds.forall { case (child, seen, finished) =>
          finished &&
          child.exists(_.startsWith(IdempotencyKey.Version + "-")) &&
          seen.size == 1 &&
          seen.flatten.map(_.value) == child.toList
        }
      )
    },
    test(
      "P30 P31 a kill with a gate pending: a suspended run holds nothing, the next process resumes at once"
    ) {
      val runId = RunId("claims-pending-kill-1")
      ZIO.scoped(
        for
          c <- ZIO.service[PostgreSQLContainer]
          counts <- newCounts
          path <- fixture
          cfg = config(c)
          process <- startChild("suspended", runId, path, cfg, 3000L, "SUSPENDED")
          out <- ZIO.scoped {
            for
              store <- openStore(c)
              llm <- llmEnv(counts)
              env = llm ++ ZEnvironment(store)
              n0 <- checkpointsOf(store, runId)
              spent0 <- die(store.costs(runId))
              pending0 <- die(store.pendingGates(runId))
              killed <- Clock.nanoTime
              _ <- ZIO.attemptBlocking {
                process.destroyForcibly()
                process.waitFor()
              }
              free <- leaseFree(store, runId)
              listed <- GateDecisions.pending(runId).provideEnvironment(ZEnvironment(store))
              gate <- listed match
                case PendingResult.Listed(live, stale) => ZIO.succeed((live, stale))
                case PendingResult.RunNotBound => ZIO.dieMessage("run not bound")
              resumed <- RunLease
                .within(lease("survivor"))(
                  Interpreter
                    .resume(
                      build(hooks(counts)),
                      big,
                      runId,
                      gate._1.head,
                      Decision.Grant,
                      "alice",
                      None
                    )
                )
                .provideEnvironment(env)
              done <- Clock.nanoTime
              n1 <- checkpointsOf(store, runId)
              spent1 <- die(store.costs(runId))
            yield (
              n0,
              total(spent0),
              pending0.size,
              free,
              gate._1.size,
              gate._2.size,
              resumed,
              (done - killed) / 1000000L,
              n1,
              total(spent1)
            )
          }
          (n0, spent0, pending0, free, live, stale, resumed, elapsedMs, n1, spent1) = out
          snap <- counts.snapshot
          _ <- Console.printLine(s"PENDINGKILL kill-to-resumed-ms=$elapsedMs")
        yield assertTrue(
          // P30
          n0 == 4,
          spent0 == 4650L,
          pending0 == 1,
          free,
          // P31
          live == 1 && stale == 0,
          resumed match
            case Resumed.Ran(Right(_)) => true
            case _ => false,
          snap == (0, 0, 0, 0, 1),
          n1 == 5,
          spent1 == 4650L,
          elapsedMs < 3000L
        )
      )
    },
    test(
      "P32 P33 P34 a denial is recovered by delete: the run starts over, the audit keeps both decisions"
    ) {
      val runId = RunId("claims-denied-delete-1")
      for
        c <- ZIO.service[PostgreSQLContainer]
        counts <- newCounts
        out <- ZIO.scoped {
          for
            store <- openStore(c)
            llm <- llmEnv(counts)
            env = llm ++ ZEnvironment(store)
            suspend = RunLease
              .within(lease("pod-1"))(Interpreter.runOrSuspend(build(hooks(counts)), big, runId))
              .provideEnvironment(env)
            pendingGate = GateDecisions
              .pending(runId)
              .provideEnvironment(ZEnvironment(store))
              .flatMap {
                case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
                case PendingResult.RunNotBound => ZIO.dieMessage("run not bound")
              }
            decide = (gate: PendingGate, d: Decision, by: String) =>
              RunLease
                .within(lease("pod-1"))(
                  Interpreter.resume(build(hooks(counts)), big, runId, gate, d, by, None)
                )
                .provideEnvironment(env)
            _ <- suspend
            gate1 <- pendingGate
            denied <- decide(gate1, Decision.Deny, "bob")
            // P32
            _ <- die(store.delete(runId))
            n0 <- checkpointsOf(store, runId)
            bound <- die(store.runBinding(runId))
            pending0 <- die(store.pendingGates(runId))
            free <- leaseFree(store, runId)
            audit0 <- die(store.gateDecisions(runId))
            // P33
            again <- suspend
            n1 <- checkpointsOf(store, runId)
            spent1 <- die(store.costs(runId))
            snap1 <- counts.snapshot
            // P34
            gate2 <- pendingGate
            granted <- decide(gate2, Decision.Grant, "alice")
            audit2 <- die(store.gateDecisions(runId))
          yield (
            denied,
            n0,
            bound,
            pending0.size,
            free,
            audit0.size,
            again,
            n1,
            total(spent1),
            snap1,
            granted,
            audit2
          )
        }
        (denied, n0, bound, pending0, free, audit0, again, n1, spent1, snap1, granted, audit2) = out
        snap <- counts.snapshot
      yield assertTrue(
        // P32
        denied match
          case Resumed.DecidedButFailed(GraphError.ApprovalDenied(_, "bob", _)) => true
          case _ => false,
        n0 == 0,
        bound.isEmpty,
        pending0 == 0,
        free,
        audit0 == 1,
        // P33: the denial is not inherited; the model is asked again (the fixture holds a second answer)
        again.isLeft,
        n1 == 4,
        spent1 == 4650L,
        snap1 == (2, 2, 2, 2, 0),
        // P34
        granted match
          case Resumed.Ran(Right(_)) => true
          case _ => false,
        snap == (2, 2, 2, 2, 1),
        audit2.sortBy(_.at).map(r => (r.decidedBy, r.decision)) ==
          Chunk(("bob", Decision.Deny), ("alice", Decision.Grant))
      )
    },
    test("P9 a request that is not in the fixture is refused, not sent") {
      for
        counts <- newCounts
        result <- ZIO.scoped {
          llmEnv(counts).flatMap(llm =>
            extract.run(ClaimRequest("other", "an unrecorded claim")).provideEnvironment(llm).either
          )
        }
        snap <- counts.snapshot
      yield assertTrue(
        result.left.exists(_.isInstanceOf[LlmError.Rejected]),
        snap._1 == 1
      )
    }
  ).provideLayerShared(container) @@ TestAspect.sequential @@
    TestAspect.before(requireLiveClock) @@ TestAspect.withLiveClock @@ TestAspect.timeout(
      10.minutes
    )
