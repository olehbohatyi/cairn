package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import zio.*
import zio.test.*

import java.sql.DriverManager

/**
 * The storage-schema stamp against a real Postgres, one database per test so none sees another's
 * tables. The case that motivated it is the old `cost_cents` shape (CLAUDE.md, Open decisions, cost
 * precision): before the stamp, opening a store over it succeeded and the first commit failed with
 * a driver error. Requires Docker.
 */
object PostgresSchemaStampSpec extends ZIOSpecDefault:

  private def urlFor(c: PostgreSQLContainer, db: String): String =
    c.jdbcUrl.replace(s"/${c.databaseName}", s"/$db")

  private def exec(c: PostgreSQLContainer, db: String, sql: String): Task[Unit] =
    ZIO.attemptBlocking {
      val conn = DriverManager.getConnection(urlFor(c, db), c.username, c.password)
      try conn.createStatement().execute(sql)
      finally conn.close()
      ()
    }

  /** First column of the first row, as text. */
  private def scalar(c: PostgreSQLContainer, db: String, sql: String): Task[Option[String]] =
    ZIO.attemptBlocking {
      val conn = DriverManager.getConnection(urlFor(c, db), c.username, c.password)
      try
        val rs = conn.createStatement().executeQuery(sql)
        if rs.next() then Option(rs.getString(1)) else None
      finally conn.close()
    }

  private def open(c: PostgreSQLContainer, db: String) =
    ZIO
      .scoped(
        PostgresStore.layer(PostgresTestSupport.configFor(c).copy(jdbcUrl = urlFor(c, db))).build
      )
      .either

  private def freshDb(c: PostgreSQLContainer, db: String): Task[Unit] =
    exec(c, c.databaseName, s"CREATE DATABASE $db")

  private def exists(c: PostgreSQLContainer, db: String, table: String) =
    // Not `IS NOT NULL` read with getString: the driver renders a boolean as "t"/"f".
    scalar(c, db, s"SELECT CASE WHEN to_regclass('$table') IS NULL THEN 'no' ELSE 'yes' END")
      .map(_.contains("yes"))

  // The shape before the micro-unit fix: opening a store over this used to succeed.
  private val OldCheckpointShape =
    """CREATE TABLE cairn_checkpoint (
      |  run_id TEXT NOT NULL, node_id TEXT NOT NULL, attempt INTEGER NOT NULL,
      |  value JSON NOT NULL, cost_cents BIGINT, currency VARCHAR(3),
      |  input_tokens BIGINT, output_tokens BIGINT, committed_at TIMESTAMPTZ NOT NULL,
      |  PRIMARY KEY (run_id, node_id, attempt))""".stripMargin

  def spec = suite("schema stamp over Postgres")(
    test("a fresh database is stamped, and a second store over it opens") {
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- freshDb(c, "stamp_fresh")
        first <- open(c, "stamp_fresh")
        stamp <- scalar(c, "stamp_fresh", "SELECT version FROM cairn_schema_version")
        second <- open(c, "stamp_fresh")
      yield assertTrue(first.isRight, stamp.contains("5"), second.isRight)
    },
    test("the old cost_cents shape is rejected at startup and left as found") {
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- freshDb(c, "stamp_old_shape")
        _ <- exec(c, "stamp_old_shape", OldCheckpointShape)
        result <- open(c, "stamp_old_shape")
        stampTable <- exists(c, "stamp_old_shape", "cairn_schema_version")
        attemptTable <- exists(c, "stamp_old_shape", "cairn_attempt")
        column <- scalar(
          c,
          "stamp_old_shape",
          "SELECT column_name FROM information_schema.columns " +
            "WHERE table_name = 'cairn_checkpoint' AND column_name LIKE 'cost_%'"
        )
      yield assertTrue(
        result.left.exists(_ == StoreError.SchemaMismatch(None, 5)),
        // detection only: no stamp written, no table created, the old column still there
        !stampTable,
        !attemptTable,
        column.contains("cost_cents")
      )
    },
    test("a lone cairn_attempt table with no stamp is rejected too") {
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- freshDb(c, "stamp_attempt_only")
        _ <- exec(c, "stamp_attempt_only", "CREATE TABLE cairn_attempt (id BIGSERIAL PRIMARY KEY)")
        result <- open(c, "stamp_attempt_only")
        checkpointTable <- exists(c, "stamp_attempt_only", "cairn_checkpoint")
      yield assertTrue(
        result.left.exists(_ == StoreError.SchemaMismatch(None, 5)),
        !checkpointTable
      )
    },
    test("a stamp from another version is rejected and not rewritten") {
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- freshDb(c, "stamp_other_version")
        _ <- open(c, "stamp_other_version")
        _ <- exec(
          c,
          "stamp_other_version",
          s"UPDATE cairn_schema_version SET version = ${PostgresStore.SchemaVersion + 1}"
        )
        result <- open(c, "stamp_other_version")
        stamp <- scalar(c, "stamp_other_version", "SELECT version FROM cairn_schema_version")
      yield assertTrue(
        result.left.exists(
          _ == StoreError.SchemaMismatch(
            Some(PostgresStore.SchemaVersion + 1),
            PostgresStore.SchemaVersion
          )
        ),
        stamp.contains((PostgresStore.SchemaVersion + 1).toString)
      )
    },
    // What a database written by the previous build looks like: stamped one version back, holding a
    // verdict row spelled the old way. The stamp is the only protection, since a resumed run under
    // the new spelling would not find that row and would run the node again.
    test(
      "a database stamped by the previous version, rows and all, is rejected and left as found"
    ) {
      val previous = PostgresStore.SchemaVersion - 1
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- freshDb(c, "stamp_previous")
        _ <- open(c, "stamp_previous")
        _ <- exec(
          c,
          "stamp_previous",
          "INSERT INTO cairn_checkpoint (run_id, node_id, attempt, value, committed_at) " +
            "VALUES ('r', 'v/judge', 0, '{}', now())"
        )
        _ <- exec(c, "stamp_previous", s"UPDATE cairn_schema_version SET version = $previous")
        result <- open(c, "stamp_previous")
        stamp <- scalar(c, "stamp_previous", "SELECT version FROM cairn_schema_version")
        rows <- scalar(c, "stamp_previous", "SELECT count(*) FROM cairn_checkpoint")
        key <- scalar(c, "stamp_previous", "SELECT node_id FROM cairn_checkpoint")
      yield assertTrue(
        result.left.exists(
          _ == StoreError.SchemaMismatch(Some(previous), PostgresStore.SchemaVersion)
        ),
        stamp.contains(previous.toString),
        rows.contains("1"),
        key.contains("v/judge")
      )
    },
    test("the stamp table holds at most one row") {
      for
        c <- ZIO.service[PostgreSQLContainer]
        _ <- freshDb(c, "stamp_one_row")
        _ <- open(c, "stamp_one_row")
        second <- exec(
          c,
          "stamp_one_row",
          "INSERT INTO cairn_schema_version (version) VALUES (1)"
        ).either
      yield assertTrue(second.isLeft)
    }
  ).provideShared(PostgresTestSupport.container)
