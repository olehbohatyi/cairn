package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import zio.*
import zio.test.*

import java.sql.DriverManager

/**
 * Run binding behaviour that only a real Postgres can show: the row's `bound_at` is written once,
 * by the bind that took effect, and later binds never touch it. Requires Docker. The shared
 * contract (`RunBindingContract`) is run against Postgres by `PostgresContractSpec`.
 */
object PostgresRunBindingSpec extends ZIOSpecDefault:

  private def scalar(c: PostgreSQLContainer, sql: String): Task[Option[String]] =
    ZIO.attemptBlocking {
      val conn = DriverManager.getConnection(c.jdbcUrl, c.username, c.password)
      try
        val rs = conn.createStatement().executeQuery(sql)
        if rs.next() then Option(rs.getString(1)) else None
      finally conn.close()
    }

  def spec = suite("run bindings over Postgres")(
    test("bound_at is written by the first bind and unchanged by later binds") {
      val run = RunId("pg-bound-at")
      for
        c <- ZIO.service[PostgreSQLContainer]
        result <- ZIO.scoped(
          for
            store <- PostgresTestSupport.openStore(c)
            _ <- store.bindRun(run, "fp-a")
            before <- scalar(c, "SELECT bound_at::text FROM cairn_run WHERE run_id = 'pg-bound-at'")
            same <- store.bindRun(run, "fp-a")
            other <- store.bindRun(run, "fp-b")
            after <- scalar(c, "SELECT bound_at::text FROM cairn_run WHERE run_id = 'pg-bound-at'")
            text <- scalar(c, "SELECT fingerprint FROM cairn_run WHERE run_id = 'pg-bound-at'")
          yield (before, after, same, other, text)
        )
      yield assertTrue(
        result._1.isDefined,
        result._1 == result._2,
        result._3 == Binding.Existing("fp-a"),
        result._4 == Binding.Existing("fp-a"),
        result._5 == Some("fp-a")
      )
    },
    test("a binding survives a new pool: it is on disk, not in the JVM") {
      val run = RunId("pg-binding-persists")
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- ZIO.scoped(PostgresTestSupport.openStore(c).flatMap(_.bindRun(run, "fp-a")))
        again <- ZIO.scoped(PostgresTestSupport.openStore(c).flatMap(_.bindRun(run, "fp-b")))
      yield assertTrue(again == Binding.Existing("fp-a"))
    },
    test("the per-run advisory lock does not share a key space with the migration lock") {
      // `migrate` holds pg_advisory_xact_lock(727274), the one-bigint form. The run lock is the
      // two-int form. If the spaces overlapped, a run whose hash collided with the migration key
      // could stall a bind during startup. The bigint 727274 would alias the pair (0, 727274), so
      // that pair is tried too. The control shows the first connection really holds its lock.
      for
        c <- ZIO.service[PostgreSQLContainer]
        tried <- ZIO.attemptBlocking {
          def open() =
            val conn = DriverManager.getConnection(c.jdbcUrl, c.username, c.password)
            conn.setAutoCommit(false)
            conn
          def tryLock(conn: java.sql.Connection, sql: String): Boolean =
            val rs = conn.createStatement().executeQuery(sql)
            rs.next() && rs.getBoolean(1)
          val holder = open()
          val other = open()
          try
            holder.createStatement().execute("SELECT pg_advisory_xact_lock(727274)")
            (
              tryLock(other, "SELECT pg_try_advisory_xact_lock(727274)"),
              tryLock(other, "SELECT pg_try_advisory_xact_lock(0, 727274)"),
              tryLock(other, "SELECT pg_try_advisory_xact_lock(727275, hashtext('x'))")
            )
          finally
            holder.rollback()
            other.rollback()
            holder.close()
            other.close()
        }
      yield assertTrue(!tried._1, tried._2, tried._3)
    },
    test(
      "a renamed node under the same RunId is refused across a pool restart; the graph itself resumes"
    ) {
      // The binding is on disk. A second pool, a different graph: refused before any node runs, and
      // nothing is billed again. A third pool, the original graph: resumes and replays.
      val intSchema = zio.schema.Schema.primitive[Int]
      def counted(id: String, calls: Ref[Int]): Node.Effect[Any, Nothing, Int, Int] =
        Node.Effect(NodeId(id), i => calls.update(_ + 1).as(i * 2), intSchema)
      def graph(second: String, calls: Ref[Int]): Node[Any, Nothing, Int, Int] =
        Node.Seq(NodeId("s"), counted("a", calls), counted(second, calls))
      def runOn(c: PostgreSQLContainer, g: Node[Any, Nothing, Int, Int]) =
        ZIO.scoped(
          PostgresTestSupport
            .openStore(c)
            .flatMap(store =>
              Interpreter
                .run(g, 1, RunId("pg-renamed"))
                .provideEnvironment(ZEnvironment(store))
                .either
            )
        )
      for
        c <- ZIO.service[PostgreSQLContainer]
        calls <- Ref.make(0)
        first <- runOn(c, graph("b", calls))
        afterFirst <- calls.get
        renamed <- runOn(c, graph("b2", calls))
        afterRenamed <- calls.get
        resumed <- runOn(c, graph("b", calls))
        afterResumed <- calls.get
      yield assertTrue(
        first == Right(4),
        afterFirst == 2,
        renamed.left.exists {
          case GraphError.StoreFailed(_, StoreError.GraphMismatch(_, _)) => true
          case _ => false
        },
        afterRenamed == 2,
        resumed == Right(4),
        afterResumed == 2
      )
    },
    test("the test pool is at least as large as the 8 fibers the concurrency tests start") {
      for c <- ZIO.service[PostgreSQLContainer]
      yield assertTrue(PostgresTestSupport.configFor(c).maxPoolSize >= 8)
    }
  ).provideShared(PostgresTestSupport.container)
