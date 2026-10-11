package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.sql.{Connection, DriverManager}
import java.time.Instant

/**
 * Lease operations have their own connection pool, so node commits queueing on a busy main pool
 * cannot starve a heartbeat into looking like a lost lease. The starvation test holds every main
 * connection hostage on a per-run advisory lock, proves the main pool is exhausted, and then
 * requires claim, renew and release to complete anyway.
 */
object PostgresLeasePoolSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private val t0 = Instant.parse("2026-10-07T08:00:00Z")

  private def stored[A](effect: IO[StoreError, A]): Task[A] =
    effect.mapError(e => new RuntimeException(e.toString))

  /** Takes the per-run advisory lock `delete`, `bind` and the gate operations queue on. */
  private def takeLock(c: PostgreSQLContainer, run: String): Task[Connection] =
    ZIO.attemptBlocking {
      val conn =
        DriverManager.getConnection(PostgresTestSupport.noSsl(c.jdbcUrl), c.username, c.password)
      conn.setAutoCommit(false)
      val st = conn.prepareStatement("SELECT pg_advisory_xact_lock(727275, hashtext(?))")
      st.setString(1, run)
      st.execute()
      conn
    }

  /** Waits until `n` backends are queued on an advisory lock, asked of the database itself. */
  private def awaitWaiters(conn: Connection, n: Int): Task[Unit] =
    ZIO
      .attemptBlocking {
        val st = conn.createStatement()
        val rs = st.executeQuery(
          "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
        )
        rs.next()
        rs.getInt(1)
      }
      .repeat(Schedule.spaced(50.millis) && Schedule.recurUntil((count: Int) => count >= n))
      .timeoutFail(new RuntimeException(s"fewer than $n backends queued on the lock"))(10.seconds)
      .unit

  private def dropLock(conn: Connection): UIO[Unit] =
    ZIO.attemptBlocking { conn.rollback(); conn.close() }.ignore

  private def openWith(c: PostgreSQLContainer, main: Int, lease: Int) =
    PostgresStore
      .layer(PostgresTestSupport.configFor(c).copy(maxPoolSize = main, leasePoolSize = lease))
      .build
      .map(_.get[CheckpointStore])

  def spec = suite("the reserved lease pool")(
    test("a lease pool of fewer than one connection is refused when the store opens") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          result <- PostgresStore
            .layer(PostgresTestSupport.configFor(c).copy(leasePoolSize = 0))
            .build
            .either
        yield assertTrue(result.left.exists {
          case StoreError.Backend(message) => message.contains("leasePoolSize")
          case _ => false
        })
      }
    },
    test("with every main connection held hostage, claim, renew and release still complete") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          store <- openWith(c, main = 2, lease = 2)
          run = RunId("starve")
          lock <- takeLock(c, run.value)
          // two operations on the starved run each take a main connection and queue on the lock
          hostages <- ZIO
            .foreach(0 until 2)(i =>
              stored(store.evaluateGate(run, NodeId(s"g$i"), Attempt.first, true, t0)).fork
            )
          // both hostage calls are queued on the lock, each holding a main connection
          _ <- awaitWaiters(lock, 2)
          // proof the main pool is exhausted: a plain read cannot get a connection
          starved <- stored(store.gateState(RunId("other"), NodeId("g"), Attempt.first))
            .timeout(1.second)
          claim <- stored(store.claimRun(RunId("leased"), "pod", 10.seconds)).timeout(3.seconds)
          token = claim match
            case Some(Claim.Acquired(t)) => t
            case _ => -1L
          renewed <- stored(store.renewRun(RunId("leased"), token, 10.seconds)).timeout(3.seconds)
          released <- stored(store.releaseRun(RunId("leased"), token)).timeout(3.seconds)
          // free the lock first: the hostage calls are blocked in JDBC and cannot be interrupted
          _ <- dropLock(lock)
          _ <- ZIO.foreachDiscard(hostages)(_.join)
        yield assertTrue(
          starved.isEmpty,
          claim.exists(_.isInstanceOf[Claim.Acquired]),
          renewed.contains(Renewal.Renewed),
          released.isDefined
        )
      }
    },
    test("a lease call to a stalled server fails inside the socket timeout instead of hanging") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          store <- PostgresStore
            .layer(
              PostgresTestSupport
                .configFor(c)
                .copy(leasePoolSize = 2, leaseSocketTimeoutSeconds = 1)
            )
            .build
            .map(_.get[CheckpointStore])
          run = RunId("stalled")
          // a first claim, so a connection is open and the stall hits the query, not the connect
          first <- stored(store.claimRun(run, "pod", 10.seconds))
          id = c.containerId
          docker = c.container.getDockerClient
          // paused for exactly as long as the scope lasts, so a failure in between cannot leave the
          // container paused for the tests that follow
          timed <- ZIO.scoped {
            ZIO.acquireRelease(ZIO.attemptBlocking(docker.pauseContainerCmd(id).exec()))(_ =>
              ZIO.attemptBlocking(docker.unpauseContainerCmd(id).exec()).ignore
            ) *> (for
              started <- Clock.nanoTime
              result <- stored(store.claimRun(RunId("stalled-2"), "pod", 10.seconds)).either
                .timeout(10.seconds)
              took <- Clock.nanoTime.map(t => (t - started) / 1000000L)
            yield (result, took))
          }
          (result, took) = timed
          // and the store works again once the server is back
          after <- stored(store.claimRun(RunId("stalled-3"), "pod", 10.seconds)).retry(
            Schedule.spaced(500.millis) && Schedule.recurs(20)
          )
        yield assertTrue(
          first.isInstanceOf[Claim.Acquired],
          // an answer, a failure, inside 10 s: not a hang
          result.exists(_.isLeft),
          took < 8000L,
          after.isInstanceOf[Claim.Acquired]
        )
      }
    },
    test("a lease socket timeout of less than one second is refused when the store opens") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          result <- PostgresStore
            .layer(PostgresTestSupport.configFor(c).copy(leaseSocketTimeoutSeconds = 0))
            .build
            .either
        yield assertTrue(result.left.exists {
          case StoreError.Backend(message) => message.contains("leaseSocketTimeoutSeconds")
          case _ => false
        })
      }
    },
    test("a gate-bearing run renews its lease against real Postgres, and frees it afterwards") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          store <- openWith(c, main = 4, lease = 2)
          run = RunId("real-lease")
          // a 2 s lease renewed every 0.67 s, held by a node that takes 3.5 s
          config = RunLease.of(lease = 2.seconds, allowShortLease = true).toOption.get
          node: Node[Any, String, Int, Int] = Node.Gate(
            NodeId("g"),
            Node.Effect[Any, String, Int, Int](
              NodeId("n"),
              i => ZIO.sleep(3500.millis).as(i + 1),
              intSchema
            ),
            (_: Int) => false
          )
          fiber <- RunLease
            .within(config)(Interpreter.runOrSuspend(node, 1, run))
            .provideEnvironment(ZEnvironment(store))
            .fork
          // past the first term: without renewals the lease would be free by now
          _ <- ZIO.sleep(2500.millis)
          during <- stored(store.claimRun(run, "probe", 10.seconds))
          result <- fiber.join
          after <- stored(store.claimRun(run, "probe", 10.seconds))
        yield assertTrue(
          during.isInstanceOf[Claim.Busy],
          result == Right(2),
          after.isInstanceOf[Claim.Acquired]
        )
      }
    },
    test("a fan-out far wider than the main pool completes without losing the lease") {
      ZIO.scoped {
        for
          c <- ZIO.service[PostgreSQLContainer]
          store <- openWith(c, main = 2, lease = 2)
          run = RunId("wide")
          config = RunLease.of(lease = 2.seconds, allowShortLease = true).toOption.get
          branch = (i: Int) =>
            Node.Effect[Any, String, Int, Int](
              NodeId(s"b$i"),
              x => ZIO.sleep(50.millis).as(x + i),
              intSchema
            )
          wide = Node.FanOut[Any, String, Int, Int](
            NodeId("f"),
            NonEmptyChunk(branch(0), (1 until 48).map(branch)*),
            rs => rs.length
          )
          graph: Node[Any, String, Int, Int] = Node.Gate(NodeId("g"), wide, (_: Int) => false)
          result <- RunLease
            .within(config)(Interpreter.runOrSuspend(graph, 1, run))
            .provideEnvironment(ZEnvironment(store))
          after <- stored(store.claimRun(run, "probe", 10.seconds))
        yield assertTrue(result == Right(48), after.isInstanceOf[Claim.Acquired])
      }
    }
  ).provideLayer(PostgresTestSupport.container) @@ TestAspect.withLiveClock @@
    TestAspect.timeout(5.minutes) @@ TestAspect.sequential
