package cairn.store.postgres

import cairn.*
import com.zaxxer.hikari.{HikariConfig, HikariDataSource}
import zio.*

import java.sql.{Connection, PreparedStatement, ResultSet, SQLException, Statement, Types}
import java.time.{Instant, OffsetDateTime, ZoneOffset}
import javax.sql.DataSource
import scala.util.Using

/**
 * Connection settings for [[PostgresStore.layer]]. Ours, not Hikari's - no pool type leaks out.
 *
 * A process holds up to `maxPoolSize + leasePoolSize` connections, 14 by default. The lease pool
 * has a socket timeout, `leaseSocketTimeoutSeconds`, so a lease call to a stalled server fails
 * instead of occupying a connection and an uninterruptible claim forever; Hikari's own connection
 * timeout bounds only the wait for a connection, not a query. The main pool has none, because a
 * node's commit may legitimately take long.
 */
final case class PostgresConfig(
    jdbcUrl: String,
    user: String,
    password: String,
    maxPoolSize: Int = 10,
    leasePoolSize: Int = 4,
    leaseSocketTimeoutSeconds: Int = 20
)

/**
 * [[CheckpointStore]] over plain JDBC and a HikariCP pool (CLAUDE.md, Stack: no `zio-jdbc`, no
 * `zio-sql`).
 *
 * Write-once is the primary key, not a read-then-write: `commit` is a plain `INSERT`, and a unique
 * violation (SQLState `23505`) is what becomes [[StoreError.AlreadyCommitted]]. Never
 * `ON CONFLICT DO NOTHING` - that would let a losing worker believe it had committed.
 *
 * `Money` is stored as `(cost_micros BIGINT, currency VARCHAR(3))`, not a fixed-currency column, so
 * a second currency later is not a migration. `VARCHAR`, not `CHAR`: `CHAR(3)` would hand back a
 * shorter code space-padded. The bound is three characters (ISO 4217); a longer code is rejected by
 * the database and surfaces as [[StoreError.Backend]].
 *
 * `value` is `JSON`, not `JSONB`: replay must get back exactly what was committed, and `JSONB`
 * normalises text and rejects the NUL character in strings. Nothing here queries into the value.
 *
 * `committed_at` is `TIMESTAMPTZ`, which keeps microseconds; `InMemoryStore` keeps nanoseconds.
 * Nothing reads `committedAt` for anything but ordering.
 *
 * Failures never carry a `Throwable` (invariant #3): SQL errors are logged with their cause at the
 * boundary and surface as a structured [[StoreError]].
 */
final class PostgresStore private (ds: DataSource, leaseDs: DataSource) extends CheckpointStore:
  import PostgresStore.*

  def get(runId: RunId, nodeId: NodeId, attempt: Attempt): IO[StoreError, Option[Checkpoint]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectOne)) { ps =>
        ps.setString(1, runId.value)
        ps.setString(2, nodeId.value)
        ps.setInt(3, attempt.value)
        Using.resource(ps.executeQuery())(rs => if rs.next() then Some(readRow(rs)) else None)
      }
    }().flatMap {
      case None => ZIO.none
      case Some(row) => toCheckpoint(row).map(Some(_))
    }

  def commit(checkpoint: Checkpoint): IO[StoreError, Unit] =
    io { conn =>
      Using.resource(conn.prepareStatement(InsertCheckpoint)) { ps =>
        ps.setString(1, checkpoint.runId.value)
        ps.setString(2, checkpoint.nodeId.value)
        ps.setInt(3, checkpoint.attempt.value)
        ps.setString(4, DynamicValueJson.encode(checkpoint.value))
        setOptLong(ps, 5, checkpoint.cost.map(_.micros))
        setOptString(ps, 6, checkpoint.cost.map(_.currency))
        setOptLong(ps, 7, checkpoint.tokens.map(_.input))
        setOptLong(ps, 8, checkpoint.tokens.map(_.output))
        ps.setObject(9, toOffset(checkpoint.committedAt))
        ps.executeUpdate()
        ()
      }
    } {
      case e: SQLException if e.getSQLState == UniqueViolation =>
        StoreError.AlreadyCommitted(checkpoint.runId, checkpoint.nodeId, checkpoint.attempt)
    }

  def list(runId: RunId): IO[StoreError, Chunk[Checkpoint]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectRun)) { ps =>
        ps.setString(1, runId.value)
        Using.resource(ps.executeQuery()) { rs =>
          val rows = Chunk.newBuilder[Row]
          while rs.next() do rows += readRow(rs)
          rows.result()
        }
      }
    }().flatMap(ZIO.foreach(_)(toCheckpoint))

  def delete(runId: RunId): IO[StoreError, Unit] =
    transaction { conn =>
      lockRun(conn, runId)
      update(conn, "DELETE FROM cairn_checkpoint WHERE run_id = ?", runId.value)
      update(conn, "DELETE FROM cairn_attempt WHERE run_id = ?", runId.value)
      update(conn, "DELETE FROM cairn_run WHERE run_id = ?", runId.value)
      update(conn, "DELETE FROM cairn_gate WHERE run_id = ?", runId.value)
      update(conn, "DELETE FROM cairn_run_lease WHERE run_id = ?", runId.value)
    }

  /**
   * One transaction. `BindRun` is a single conditional insert: it writes the binding only if the
   * run has no checkpoint and no attempt record (so an orphaned run is never bound) and only if
   * there is no binding already (`ON CONFLICT DO NOTHING`, which waits for a concurrent uncommitted
   * binder to finish). That the insert took effect is the update count, 1 or 0, not a second query:
   * it is what makes exactly one of several concurrent binders see `Fresh`. When it did not, one
   * more statement reads the winner's text; no row there means the insert was refused for an
   * orphaned run.
   *
   * The first statement takes a transaction-scoped advisory lock on the run, and `delete` takes the
   * same one. Without it the two statements of a bind can read different snapshots: measured
   * against real Postgres, a bind racing a `delete` returned `Orphaned` for a run that was never
   * orphaned in any single moment, in about 0.1% of races (5 of 4000), because the insert saw the
   * old binding and checkpoint and the following select saw them deleted. The lock is a separate
   * statement on purpose: in `READ COMMITTED` each statement takes its snapshot when it starts, so
   * only a statement that begins after the lock is held sees everything committed before it.
   * Concurrent checkpoint commits do not take the lock: a commit overlapping the first bind is
   * either before it (`Orphaned`) or after it (`Fresh`), and both are valid.
   */
  def bindRun(runId: RunId, offer: Bound): IO[StoreError, Binding] =
    transaction { conn =>
      lockRun(conn, runId)
      val inserted = Using.resource(conn.prepareStatement(BindRun)) { ps =>
        ps.setString(1, runId.value)
        ps.setString(2, offer.fingerprint)
        setOptString(ps, 3, offer.version.map(_.name))
        setOptString(ps, 4, offer.version.map(_.version))
        ps.setString(5, runId.value)
        ps.setString(6, runId.value)
        ps.setString(7, runId.value)
        ps.executeUpdate()
      }
      if inserted == 1 then Right(Binding.Fresh)
      else selectBinding(conn, runId).map(_.fold(Binding.Orphaned)(Binding.Existing(_)))
    }.flatMap(ZIO.fromEither(_))

  def runBinding(runId: RunId): IO[StoreError, Option[Bound]] =
    io(conn => selectBinding(conn, runId))().flatMap(ZIO.fromEither(_))

  /**
   * One transaction: an `UPDATE` that matches only if the binding is exactly `expected` (text and
   * version, nulls compared as equal), and, if it matched, the audit row. Its update count is the
   * answer. A stale expectation matches nothing, writes nothing, and reads back what the binding
   * is.
   *
   * Takes the same per-run lock as bind and delete. Measured against real Postgres without it, 5000
   * races each: against delete only the rebind-first order occurred, so it could not have shown a
   * delete-first anomaly; against another rebind (2505 / 2495) both orders occurred in numbers and
   * there were no anomalies (95% upper bound about 0.06%); against a bind the second order occurred
   * only 3 times, so no useful bound holds for an anomaly that needs it; against `Interpreter.run`
   * (3000) the guard held across a rebind, which does not show the lock is needed. The lock is kept
   * for consistency with the one race that did go wrong (see `adoptOrphan`), not because one was
   * shown here.
   */
  def rebindRun(
      runId: RunId,
      expected: Bound,
      replacement: Bound,
      reason: Option[String],
      at: Instant
  ): IO[StoreError, Rebind] =
    transaction { conn =>
      lockRun(conn, runId)
      val updated = Using.resource(conn.prepareStatement(RebindUpdate)) { ps =>
        ps.setString(1, replacement.fingerprint)
        setOptString(ps, 2, replacement.version.map(_.name))
        setOptString(ps, 3, replacement.version.map(_.version))
        ps.setString(4, runId.value)
        ps.setString(5, expected.fingerprint)
        setOptString(ps, 6, expected.version.map(_.name))
        setOptString(ps, 7, expected.version.map(_.version))
        ps.executeUpdate()
      }
      if updated == 1 then
        insertRebindRecord(
          conn,
          RebindRecord(runId, RebindKind.Rebind, Some(expected), replacement, reason, at)
        )
        Right(Rebind.Rebound)
      else selectBinding(conn, runId).map(Rebind.Stale(_))
    }.flatMap(ZIO.fromEither(_))

  /**
   * One transaction: an insert that takes effect only for a run that has a checkpoint or an attempt
   * and no binding, and, if it did, the audit row. Not a case of `rebindRun`: it binds over
   * checkpoints the graph may not have written, so it has its own method and a required reason.
   *
   * Takes the per-run lock, and needs it: without it, 223 of 5000 adopt-versus-delete races against
   * real Postgres ended with a binding and no checkpoints, a state neither serial order produces.
   * The insert saw the checkpoint in its snapshot while the delete's `DELETE FROM cairn_run` ran
   * before the insert was visible to it, so the delete left behind the binding the adopt then
   * wrote. With the lock, 0 of 5000 did.
   */
  def adoptOrphan(
      runId: RunId,
      replacement: Bound,
      reason: String,
      at: Instant
  ): IO[StoreError, Adoption] =
    transaction { conn =>
      lockRun(conn, runId)
      val inserted = Using.resource(conn.prepareStatement(AdoptInsert)) { ps =>
        ps.setString(1, runId.value)
        ps.setString(2, replacement.fingerprint)
        setOptString(ps, 3, replacement.version.map(_.name))
        setOptString(ps, 4, replacement.version.map(_.version))
        ps.setString(5, runId.value)
        ps.setString(6, runId.value)
        ps.setString(7, runId.value)
        ps.executeUpdate()
      }
      if inserted == 1 then
        insertRebindRecord(
          conn,
          RebindRecord(runId, RebindKind.Adopt, None, replacement, Some(reason), at)
        )
        Right(Adoption.Adopted)
      else selectBinding(conn, runId).map(Adoption.NotOrphaned(_))
    }.flatMap(ZIO.fromEither(_))

  def rebindHistory(runId: RunId): IO[StoreError, Chunk[RebindRecord]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectRebinds)) { ps =>
        ps.setString(1, runId.value)
        Using.resource(ps.executeQuery()) { rs =>
          val rows = Chunk.newBuilder[Either[StoreError, RebindRecord]]
          while rs.next() do
            rows += (for
              old <- boundOf(rs, "old_fingerprint", "old_graph_name", "old_graph_version")
              replacement <- boundOf(rs, "new_fingerprint", "new_graph_name", "new_graph_version")
                .flatMap(
                  _.toRight(StoreError.Backend("a rebind row has no new fingerprint"))
                )
            yield RebindRecord(
              runId,
              RebindKind.valueOf(rs.getString("kind")),
              old,
              replacement,
              Option(rs.getString("reason")),
              rs.getObject("rebound_at", classOf[OffsetDateTime]).toInstant
            ))
          rows.result()
        }
      }
    }().flatMap(rows =>
      ZIO.fromEither(rows.foldLeft[Either[StoreError, Chunk[RebindRecord]]](Right(Chunk.empty)) {
        (acc, row) => acc.flatMap(done => row.map(done :+ _))
      })
    )

  /**
   * A plain insert that does nothing on a conflict, then (only when it did nothing) a read of what
   * is stored, which is the answer: the first evaluation is authoritative.
   *
   * Takes the per-run lock, and needs it together with `decideGate`: removing it from either one is
   * enough to expose the race. Measured against real Postgres without it, 699 of 5000
   * evaluate-versus-decide races with 1 to 8 ms of jitter (1173 with 1 ms, and 1777, 1694 and 1750
   * with none, in three runs) made `decideGate` return `AlreadyDecided` for a gate that was still
   * `Pending`: its `UPDATE` ran before the evaluation committed and its following `SELECT` after.
   * With the lock, 0 of 5000, both orders occurring evenly. No other gate or lease pair showed an
   * anomaly without a lock (see CLAUDE.md), so `claimRun`, `renewRun` and `releaseRun` take none,
   * which saves a round trip per heartbeat.
   */
  def evaluateGate(
      runId: RunId,
      gate: NodeId,
      attempt: Attempt,
      required: Boolean,
      at: Instant
  ): IO[StoreError, GateState] =
    transaction { conn =>
      lockRun(conn, runId)
      val proposed = GateState(
        runId,
        gate,
        attempt,
        if required then GateStatus.Pending else GateStatus.NotRequired,
        at,
        None,
        None,
        None
      )
      val inserted = Using.resource(conn.prepareStatement(InsertGate)) { ps =>
        ps.setString(1, runId.value)
        ps.setString(2, gate.value)
        ps.setInt(3, attempt.value)
        ps.setString(4, statusText(proposed.status))
        ps.setObject(5, toOffset(at))
        ps.executeUpdate()
      }
      if inserted == 1 then Right(proposed)
      // The stored row is the answer. `delete` takes the same lock, so a conflicting row cannot
      // be gone by now; if it is, something else is wrong and the proposal must not stand in.
      else
        selectGate(conn, runId, gate, attempt).flatMap(
          _.toRight(StoreError.Backend("gate row missing after a conflicting insert"))
        )
    }.flatMap(ZIO.fromEither(_))

  def gateState(runId: RunId, gate: NodeId, attempt: Attempt): IO[StoreError, Option[GateState]] =
    io(conn => selectGate(conn, runId, gate, attempt))().flatMap(ZIO.fromEither(_))

  def pendingGates(runId: RunId): IO[StoreError, Chunk[GateState]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectPendingGates)) { ps =>
        ps.setString(1, runId.value)
        Using.resource(ps.executeQuery()) { rs =>
          val rows = Chunk.newBuilder[Either[StoreError, GateState]]
          while rs.next() do rows += readGate(rs)
          rows.result()
        }
      }
    }().flatMap(rows =>
      ZIO.fromEither(rows.foldLeft[Either[StoreError, Chunk[GateState]]](Right(Chunk.empty)) {
        (acc, row) => acc.flatMap(done => row.map(done :+ _))
      })
    )

  /**
   * One transaction: an `UPDATE` that matches only a `pending` row, whose update count is the
   * answer, and, if it matched, the audit row. Of two concurrent decisions on one gate the row lock
   * lets exactly one match. When it matched nothing, what is stored is read back. Takes the per-run
   * lock: see `evaluateGate` for why that is what keeps the read-back from contradicting the
   * update.
   */
  def decideGate(
      runId: RunId,
      gate: NodeId,
      attempt: Attempt,
      decision: Decision,
      decidedBy: String,
      reason: Option[String],
      at: Instant
  ): IO[StoreError, Decide] =
    transaction { conn =>
      lockRun(conn, runId)
      val decided = Using.resource(conn.prepareStatement(DecideGate)) { ps =>
        ps.setString(1, if decision == Decision.Grant then "granted" else "denied")
        ps.setObject(2, toOffset(at))
        ps.setString(3, decidedBy)
        setOptString(ps, 4, reason)
        ps.setString(5, runId.value)
        ps.setString(6, gate.value)
        ps.setInt(7, attempt.value)
        ps.executeUpdate()
      }
      if decided == 1 then
        Using.resource(conn.prepareStatement(InsertGateDecision)) { ps =>
          ps.setString(1, runId.value)
          ps.setString(2, gate.value)
          ps.setInt(3, attempt.value)
          ps.setString(4, decision.toString)
          ps.setString(5, decidedBy)
          setOptString(ps, 6, reason)
          ps.setObject(7, toOffset(at))
          ps.executeUpdate()
        }
        Right(Decide.Decided)
      else
        selectGate(conn, runId, gate, attempt).map(
          _.fold(Decide.NoSuchGate)(Decide.AlreadyDecided(_))
        )
    }.flatMap(ZIO.fromEither(_))

  def gateDecisions(runId: RunId): IO[StoreError, Chunk[GateDecisionRecord]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectGateDecisions)) { ps =>
        ps.setString(1, runId.value)
        Using.resource(ps.executeQuery()) { rs =>
          val rows = Chunk.newBuilder[GateDecisionRecord]
          while rs.next() do
            rows += GateDecisionRecord(
              runId,
              NodeId(rs.getString("gate_key")),
              Attempt(rs.getInt("attempt")),
              Decision.valueOf(rs.getString("decision")),
              rs.getString("decided_by"),
              Option(rs.getString("reason")),
              rs.getObject("at", classOf[OffsetDateTime]).toInstant
            )
          rows.result()
        }
      }
    }()

  /**
   * One upsert that takes the lease only when there is none or the held one has expired by
   * Postgres's `clock_timestamp()`, and returns the new token; no row back means someone holds it,
   * and that holder is read. The token is `nextval` of one sequence, so it is unique and increasing
   * across runs and survives `delete`.
   */
  def claimRun(runId: RunId, holder: String, lease: Duration): IO[StoreError, Claim] =
    transactionOn(leaseDs) { conn =>
      def tryClaim(retries: Int): Either[StoreError, Claim] =
        val token = Using.resource(conn.prepareStatement(ClaimLease)) { ps =>
          ps.setString(1, runId.value)
          ps.setString(2, holder)
          ps.setLong(3, lease.toMillis)
          Using.resource(ps.executeQuery())(rs => if rs.next() then Some(rs.getLong(1)) else None)
        }
        token match
          case Some(t) => Right(Claim.Acquired(t))
          case None =>
            val held = Using.resource(conn.prepareStatement(SelectLease)) { ps =>
              ps.setString(1, runId.value)
              Using.resource(ps.executeQuery()) { rs =>
                if rs.next() then
                  Some(
                    Claim.Busy(
                      rs.getString("holder"),
                      rs.getObject("expires_at", classOf[OffsetDateTime]).toInstant
                    )
                  )
                else None
              }
            }
            held match
              case Some(busy) => Right(busy)
              // Released or deleted between the upsert and the read: ask again.
              case None if retries > 0 => tryClaim(retries - 1)
              case None => Left(StoreError.Backend("a lease row vanished while it was claimed"))
      tryClaim(3)
    }.flatMap(ZIO.fromEither(_))

  /**
   * An `UPDATE` that matches only the lease the token names, in autocommit: one round trip when the
   * lease is still the caller's, which is every heartbeat that matters. When it matches nothing,
   * the lease that exists now is read on the same connection, so a caller that lost the lease
   * learns who has it, or that there is none. That reading is its own statement, a point in time
   * taken after the update in `READ COMMITTED` (a transaction would not change that), and says
   * nothing about whether that holder still holds. Measured: a transaction around the update
   * tripled the cost of a renewal, 1.0 to 2.8 ms, for no gain.
   */
  def renewRun(runId: RunId, token: Long, lease: Duration): IO[StoreError, Renewal] =
    ioOn(leaseDs) { conn =>
      val renewed = Using.resource(conn.prepareStatement(RenewLease)) { ps =>
        ps.setLong(1, lease.toMillis)
        ps.setString(2, runId.value)
        ps.setLong(3, token)
        ps.executeUpdate()
      }
      if renewed == 1 then Renewal.Renewed
      else
        Renewal.Lost(Using.resource(conn.prepareStatement(SelectLease)) { ps =>
          ps.setString(1, runId.value)
          Using.resource(ps.executeQuery()) { rs =>
            if rs.next() then
              Some(
                LeaseHolder(
                  rs.getString("holder"),
                  rs.getObject("expires_at", classOf[OffsetDateTime]).toInstant
                )
              )
            else None
          }
        })
    }()

  def releaseRun(runId: RunId, token: Long): IO[StoreError, Unit] =
    ioOn(leaseDs) { conn =>
      Using.resource(conn.prepareStatement(ReleaseLease)) { ps =>
        ps.setString(1, runId.value)
        ps.setLong(2, token)
        ps.executeUpdate()
        ()
      }
    }()

  def recordAttempt(record: AttemptRecord): IO[StoreError, Unit] =
    io { conn =>
      Using.resource(conn.prepareStatement(InsertAttempt)) { ps =>
        ps.setString(1, record.runId.value)
        ps.setString(2, record.nodeId.value)
        ps.setInt(3, record.attempt.value)
        ps.setString(4, record.outcome.toString)
        setOptLong(ps, 5, record.cost.map(_.micros))
        setOptString(ps, 6, record.cost.map(_.currency))
        setOptLong(ps, 7, record.tokens.map(_.input))
        setOptLong(ps, 8, record.tokens.map(_.output))
        ps.setObject(9, toOffset(record.recordedAt))
        ps.executeUpdate()
        ()
      }
    }()

  def listAttempts(runId: RunId): IO[StoreError, Chunk[AttemptRecord]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectAttempts)) { ps =>
        ps.setString(1, runId.value)
        Using.resource(ps.executeQuery()) { rs =>
          val records = Chunk.newBuilder[AttemptRecord]
          while rs.next() do
            records += AttemptRecord(
              RunId(rs.getString("run_id")),
              NodeId(rs.getString("node_id")),
              Attempt(rs.getInt("attempt")),
              AttemptRecord.Outcome.valueOf(rs.getString("outcome")),
              readMoney(rs),
              readTokens(rs),
              rs.getObject("recorded_at", classOf[OffsetDateTime]).toInstant
            )
          records.result()
        }
      }
    }()

  def costs(runId: RunId): IO[StoreError, Chunk[Money]] =
    io { conn =>
      Using.resource(conn.prepareStatement(SelectCosts)) { ps =>
        ps.setString(1, runId.value)
        ps.setString(2, runId.value)
        Using.resource(ps.executeQuery()) { rs =>
          val found = Chunk.newBuilder[Money]
          while rs.next() do found += Money(rs.getLong("cost_micros"), rs.getString("currency"))
          found.result()
        }
      }
    }()

  /**
   * Runs `f` on a pooled connection on the blocking pool. `recover` claims the errors this call
   * knows how to type; anything else is logged with its cause and becomes [[StoreError.Backend]].
   */
  private def io[A](f: Connection => A)(
      recover: PartialFunction[Throwable, StoreError] = PartialFunction.empty
  ): IO[StoreError, A] =
    ioOn(ds)(f)(recover)

  private def ioOn[A](source: DataSource)(f: Connection => A)(
      recover: PartialFunction[Throwable, StoreError] = PartialFunction.empty
  ): IO[StoreError, A] =
    typed(ZIO.attemptBlocking(Using.resource(source.getConnection)(f)))(recover)

  /**
   * Like [[io]], but `f` runs in one transaction: committed if it returns, rolled back if it fails
   * or is interrupted. Nothing is rethrown by hand - the failure stays in the ZIO error channel.
   */
  private def transaction[A](f: Connection => A): IO[StoreError, A] = transactionOn(ds)(f)

  private def transactionOn[A](source: DataSource)(f: Connection => A): IO[StoreError, A] =
    typed(
      ZIO.acquireReleaseWith(ZIO.attemptBlocking(source.getConnection))(conn =>
        ZIO.attemptBlocking(conn.close()).ignore
      ) { conn =>
        ZIO
          .attemptBlocking {
            conn.setAutoCommit(false)
            val result = f(conn)
            conn.commit()
            result
          }
          .onError(_ => ZIO.attemptBlocking(conn.rollback()).ignore)
      }
    )(PartialFunction.empty)

  private def typed[A](effect: Task[A])(
      recover: PartialFunction[Throwable, StoreError]
  ): IO[StoreError, A] =
    effect.catchAll { t =>
      recover.lift(t) match
        case Some(known) => ZIO.fail(known)
        case None =>
          ZIO.logWarningCause("checkpoint store backend failure", Cause.fail(t)) *>
            ZIO.fail(StoreError.Backend(s"${t.getClass.getSimpleName}: ${t.getMessage}"))
    }

  private def toCheckpoint(row: Row): IO[StoreError, Checkpoint] =
    ZIO
      .fromEither(DynamicValueJson.decode(row.json))
      .mapError(reason => StoreError.DecodeFailed(RunId(row.runId), NodeId(row.nodeId), reason))
      .map(value =>
        Checkpoint(
          RunId(row.runId),
          NodeId(row.nodeId),
          Attempt(row.attempt),
          value,
          row.cost,
          row.tokens,
          row.committedAt
        )
      )

  private def migrate: IO[StoreError, Unit] =
    transaction { conn =>
      Using.resource(conn.createStatement()) { st =>
        // Serialises concurrent pods starting together: CREATE TABLE IF NOT EXISTS is not
        // race-free in Postgres on its own. Advisory locks are local to each database
        // (PostgreSQL docs, pg_locks), so this contends only with another user of the same
        // key in the same database, not with other databases on the server.
        st.execute(s"SELECT pg_advisory_xact_lock($MigrationLockKey)")
        decide(readStamp(st), tablesExist(st)) match
          case Migration.Mismatch(found) =>
            // Decided before any DDL runs: a rejected database is left exactly as found.
            Left(StoreError.SchemaMismatch(found, SchemaVersion))
          case Migration.Existing =>
            Ddl.foreach(st.execute)
            Right(())
          case Migration.Fresh =>
            Ddl.foreach(st.execute)
            st.execute(StampDdl)
            st.execute(s"INSERT INTO cairn_schema_version (version) VALUES ($SchemaVersion)")
            Right(())
      }
    }.flatMap(ZIO.fromEither(_))

  /** The stamped version, or `None` if there is no stamp table or it holds no row. */
  private def readStamp(st: Statement): Option[Int] =
    val exists = Using.resource(
      st.executeQuery("SELECT to_regclass('cairn_schema_version') IS NOT NULL")
    )(rs => rs.next() && rs.getBoolean(1))
    if !exists then None
    else
      Using.resource(st.executeQuery("SELECT version FROM cairn_schema_version"))(rs =>
        if rs.next() then Some(rs.getInt(1)) else None
      )

  private def tablesExist(st: Statement): Boolean =
    Using.resource(
      st.executeQuery(
        "SELECT to_regclass('cairn_checkpoint') IS NOT NULL " +
          "OR to_regclass('cairn_attempt') IS NOT NULL"
      )
    )(rs => rs.next() && rs.getBoolean(1))

object PostgresStore:

  /** A pooled store; the pool is closed when the layer's scope ends. Runs the migration first. */
  def layer(config: PostgresConfig): ZLayer[Any, StoreError, CheckpointStore] =
    ZLayer.scoped(
      if config.leasePoolSize < 1 then
        ZIO.fail(StoreError.Backend("leasePoolSize must be at least 1"))
      else if config.leaseSocketTimeoutSeconds < 1 then
        ZIO.fail(StoreError.Backend("leaseSocketTimeoutSeconds must be at least 1"))
      else
        for
          main <- pool(config, config.maxPoolSize, minimumIdle = None, socketTimeoutSeconds = None)
          // Lease operations get their own connections: a heartbeat that queued behind node
          // commits on a busy pool would be read as a lost lease and stop a healthy run. Size it
          // to the number of gate-bearing runs a process executes at once; a renewal that cannot
          // get a connection within the fence is an `Unconfirmed` stop.
          // one idle connection is enough: lease calls are infrequent, and Hikari would otherwise
          // open the whole pool up front, which adds up when many stores start at once
          lease <- pool(
            config,
            config.leasePoolSize,
            minimumIdle = Some(1),
            socketTimeoutSeconds = Some(config.leaseSocketTimeoutSeconds)
          )
          store <- make(main, lease)
        yield store
    )

  /**
   * Over a caller-owned `DataSource`, which the caller closes, used for lease operations too. Runs
   * the migration first.
   */
  def make(ds: DataSource): IO[StoreError, CheckpointStore] = make(ds, ds)

  /** Over two caller-owned `DataSource`s: one for everything, one for lease operations only. */
  def make(ds: DataSource, leaseDs: DataSource): IO[StoreError, CheckpointStore] =
    val store = new PostgresStore(ds, leaseDs)
    store.migrate.as(store)

  private def pool(
      config: PostgresConfig,
      size: Int,
      minimumIdle: Option[Int],
      socketTimeoutSeconds: Option[Int]
  ): ZIO[Scope, StoreError, HikariDataSource] =
    ZIO.acquireRelease(
      ZIO
        .attemptBlocking {
          val hc = new HikariConfig()
          hc.setJdbcUrl(config.jdbcUrl)
          hc.setUsername(config.user)
          hc.setPassword(config.password)
          hc.setMaximumPoolSize(size)
          minimumIdle.foreach(n => hc.setMinimumIdle(math.min(n, size)))
          socketTimeoutSeconds.foreach(n => hc.addDataSourceProperty("socketTimeout", n.toString))
          new HikariDataSource(hc)
        }
        .mapError(t => StoreError.Backend(s"could not open connection pool: ${t.getMessage}"))
    )(ds => ZIO.attemptBlocking(ds.close()).ignore)

  private val UniqueViolation = "23505"
  private val MigrationLockKey = 727274L
  private val RunLockClass = 727275

  /**
   * The storage schema this build writes: the two tables below, `cost_micros`, `JSON` values. Bump
   * it on any change `CREATE TABLE IF NOT EXISTS` cannot apply to a database that already has the
   * old shape, which is every column change, and on any change to how a node's `node_id` key is
   * spelled. A bump with no migration step means a database written by the previous version is
   * rejected at startup; migration is not automatic.
   *
   * 2: `Path`'s injective key encoding. The tables are unchanged, but a verdict key moved from
   * `<id>/judge` to `<id>/~judge` (and `accept`), and ids containing a backslash, `/` or `~` are
   * escaped, so rows written under 1 would no longer match the keys a resumed run computes and
   * would silently re-execute, re-billing any LLM-backed node or judge.
   *
   * 3: run bindings (`cairn_run`). A database written under 2 has runs with checkpoints and no
   * binding, which `bindRun` reports as `Orphaned`, so it is rejected at startup and not left to
   * fail on its first run.
   *
   * 4: graph versions and the rebind audit. `cairn_run` gained `graph_name` and `graph_version`,
   * which `CREATE TABLE IF NOT EXISTS` cannot add to a table that already exists, and
   * `cairn_run_rebind` was added; a database written under 3 is rejected at startup.
   *
   * 5: gates and leases. `cairn_gate`, `cairn_gate_decision`, `cairn_run_lease` and the
   * `cairn_lease_token` sequence were added, and `delete` now clears the first and third. A
   * database written under 4 is rejected at startup, not left to fail on its first gate.
   */
  private[postgres] val SchemaVersion = 5

  /** What `migrate` does, given what it found. Pure, so the whole table is testable offline. */
  private[postgres] enum Migration:
    /** No stamp and no tables: create everything and stamp it. */
    case Fresh

    /** Stamped with this build's version: run the idempotent DDL as before. */
    case Existing

    /** Stamped with another version, or tables with no stamp. Nothing is touched. */
    case Mismatch(found: Option[Int])

  private[postgres] def decide(stamp: Option[Int], tables: Boolean): Migration =
    stamp match
      case Some(v) if v == SchemaVersion => Migration.Existing
      case Some(v) => Migration.Mismatch(Some(v))
      case None if tables => Migration.Mismatch(None)
      case None => Migration.Fresh

  /** One row, enforced: `singleton` can only be `TRUE` and is the primary key. */
  private val StampDdl =
    """CREATE TABLE IF NOT EXISTS cairn_schema_version (
      |  singleton BOOLEAN PRIMARY KEY DEFAULT TRUE CHECK (singleton),
      |  version   INTEGER NOT NULL
      |)""".stripMargin

  private val Ddl = List(
    """CREATE TABLE IF NOT EXISTS cairn_checkpoint (
      |  run_id        TEXT        NOT NULL,
      |  node_id       TEXT        NOT NULL,
      |  attempt       INTEGER     NOT NULL,
      |  value         JSON        NOT NULL,
      |  cost_micros   BIGINT,
      |  currency      VARCHAR(3),
      |  input_tokens  BIGINT,
      |  output_tokens BIGINT,
      |  committed_at  TIMESTAMPTZ NOT NULL,
      |  PRIMARY KEY (run_id, node_id, attempt)
      |)""".stripMargin,
    """CREATE TABLE IF NOT EXISTS cairn_attempt (
      |  id            BIGSERIAL   PRIMARY KEY,
      |  run_id        TEXT        NOT NULL,
      |  node_id       TEXT        NOT NULL,
      |  attempt       INTEGER     NOT NULL,
      |  outcome       TEXT        NOT NULL,
      |  cost_micros   BIGINT,
      |  currency      VARCHAR(3),
      |  input_tokens  BIGINT,
      |  output_tokens BIGINT,
      |  recorded_at   TIMESTAMPTZ NOT NULL
      |)""".stripMargin,
    "CREATE INDEX IF NOT EXISTS cairn_attempt_run ON cairn_attempt (run_id)",
    """CREATE TABLE IF NOT EXISTS cairn_run (
      |  run_id        TEXT        PRIMARY KEY,
      |  fingerprint   TEXT        NOT NULL,
      |  graph_name    TEXT,
      |  graph_version TEXT,
      |  bound_at      TIMESTAMPTZ NOT NULL,
      |  CHECK ((graph_name IS NULL) = (graph_version IS NULL))
      |)""".stripMargin,
    // No foreign key to cairn_run, and `delete` does not touch it: the audit outlives the run.
    """CREATE TABLE IF NOT EXISTS cairn_run_rebind (
      |  id                BIGSERIAL   PRIMARY KEY,
      |  run_id            TEXT        NOT NULL,
      |  kind              TEXT        NOT NULL,
      |  old_fingerprint   TEXT,
      |  old_graph_name    TEXT,
      |  old_graph_version TEXT,
      |  new_fingerprint   TEXT        NOT NULL,
      |  new_graph_name    TEXT,
      |  new_graph_version TEXT,
      |  reason            TEXT,
      |  rebound_at        TIMESTAMPTZ NOT NULL
      |)""".stripMargin,
    "CREATE INDEX IF NOT EXISTS cairn_run_rebind_run ON cairn_run_rebind (run_id)",
    // State: `delete` removes it with the run.
    """CREATE TABLE IF NOT EXISTS cairn_gate (
      |  run_id       TEXT        NOT NULL,
      |  gate_key     TEXT        NOT NULL,
      |  attempt      INTEGER     NOT NULL,
      |  status       TEXT        NOT NULL,
      |  evaluated_at TIMESTAMPTZ NOT NULL,
      |  decided_at   TIMESTAMPTZ,
      |  decided_by   TEXT,
      |  reason       TEXT,
      |  PRIMARY KEY (run_id, gate_key, attempt),
      |  CHECK (
      |    (status IN ('granted', 'denied') AND decided_at IS NOT NULL AND decided_by IS NOT NULL)
      |    OR (status IN ('not_required', 'pending') AND decided_at IS NULL AND decided_by IS NULL)
      |  )
      |)""".stripMargin,
    // Audit: no foreign key, and `delete` does not touch it.
    """CREATE TABLE IF NOT EXISTS cairn_gate_decision (
      |  id         BIGSERIAL   PRIMARY KEY,
      |  run_id     TEXT        NOT NULL,
      |  gate_key   TEXT        NOT NULL,
      |  attempt    INTEGER     NOT NULL,
      |  decision   TEXT        NOT NULL,
      |  decided_by TEXT        NOT NULL,
      |  reason     TEXT,
      |  at         TIMESTAMPTZ NOT NULL
      |)""".stripMargin,
    "CREATE INDEX IF NOT EXISTS cairn_gate_decision_run ON cairn_gate_decision (run_id)",
    "CREATE SEQUENCE IF NOT EXISTS cairn_lease_token",
    """CREATE TABLE IF NOT EXISTS cairn_run_lease (
      |  run_id     TEXT        PRIMARY KEY,
      |  holder     TEXT        NOT NULL,
      |  token      BIGINT      NOT NULL,
      |  expires_at TIMESTAMPTZ NOT NULL
      |)""".stripMargin
  )

  private val Columns =
    "run_id, node_id, attempt, value::text AS value, cost_micros, currency, " +
      "input_tokens, output_tokens, committed_at"

  private val SelectOne =
    s"SELECT $Columns FROM cairn_checkpoint WHERE run_id = ? AND node_id = ? AND attempt = ?"

  private val SelectRun =
    s"SELECT $Columns FROM cairn_checkpoint WHERE run_id = ? " +
      "ORDER BY committed_at, node_id COLLATE \"C\", attempt"

  private val InsertCheckpoint =
    "INSERT INTO cairn_checkpoint (run_id, node_id, attempt, value, cost_micros, currency, " +
      "input_tokens, output_tokens, committed_at) VALUES (?, ?, ?, ?::json, ?, ?, ?, ?, ?)"

  private val InsertAttempt =
    "INSERT INTO cairn_attempt (run_id, node_id, attempt, outcome, cost_micros, currency, " +
      "input_tokens, output_tokens, recorded_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)"

  // Money columns only: no `value`, so nothing is JSON-decoded and large values are never read.
  private val SelectCosts =
    "SELECT cost_micros, currency FROM cairn_checkpoint WHERE run_id = ? " +
      "AND cost_micros IS NOT NULL AND currency IS NOT NULL " +
      "UNION ALL SELECT cost_micros, currency FROM cairn_attempt WHERE run_id = ? " +
      "AND cost_micros IS NOT NULL AND currency IS NOT NULL"

  private val BindRun =
    "INSERT INTO cairn_run (run_id, fingerprint, graph_name, graph_version, bound_at) " +
      "SELECT ?, ?, ?, ?, now() " +
      "WHERE NOT EXISTS (SELECT 1 FROM cairn_checkpoint WHERE run_id = ?) " +
      "AND NOT EXISTS (SELECT 1 FROM cairn_attempt WHERE run_id = ?) " +
      "AND NOT EXISTS (SELECT 1 FROM cairn_gate WHERE run_id = ?) " +
      "ON CONFLICT (run_id) DO NOTHING"

  private val AdoptInsert =
    "INSERT INTO cairn_run (run_id, fingerprint, graph_name, graph_version, bound_at) " +
      "SELECT ?, ?, ?, ?, now() " +
      "WHERE (EXISTS (SELECT 1 FROM cairn_checkpoint WHERE run_id = ?) " +
      "OR EXISTS (SELECT 1 FROM cairn_attempt WHERE run_id = ?) " +
      "OR EXISTS (SELECT 1 FROM cairn_gate WHERE run_id = ?)) " +
      "ON CONFLICT (run_id) DO NOTHING"

  private val RebindUpdate =
    "UPDATE cairn_run SET fingerprint = ?, graph_name = ?, graph_version = ? " +
      "WHERE run_id = ? AND fingerprint = ? " +
      "AND graph_name IS NOT DISTINCT FROM ? AND graph_version IS NOT DISTINCT FROM ?"

  private val SelectBinding =
    "SELECT fingerprint, graph_name, graph_version FROM cairn_run WHERE run_id = ?"

  private val InsertRebind =
    "INSERT INTO cairn_run_rebind (run_id, kind, old_fingerprint, old_graph_name, " +
      "old_graph_version, new_fingerprint, new_graph_name, new_graph_version, reason, rebound_at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

  private val SelectRebinds =
    "SELECT kind, old_fingerprint, old_graph_name, old_graph_version, new_fingerprint, " +
      "new_graph_name, new_graph_version, reason, rebound_at FROM cairn_run_rebind " +
      "WHERE run_id = ? ORDER BY id"

  private val InsertGate =
    "INSERT INTO cairn_gate (run_id, gate_key, attempt, status, evaluated_at) " +
      "VALUES (?, ?, ?, ?, ?) ON CONFLICT (run_id, gate_key, attempt) DO NOTHING"

  private val GateColumns =
    "run_id, gate_key, attempt, status, evaluated_at, decided_at, decided_by, reason"

  private val SelectGate =
    s"SELECT $GateColumns FROM cairn_gate WHERE run_id = ? AND gate_key = ? AND attempt = ?"

  private val SelectPendingGates =
    s"SELECT $GateColumns FROM cairn_gate WHERE run_id = ? AND status = 'pending' " +
      "ORDER BY gate_key COLLATE \"C\", attempt"

  private val DecideGate =
    "UPDATE cairn_gate SET status = ?, decided_at = ?, decided_by = ?, reason = ? " +
      "WHERE run_id = ? AND gate_key = ? AND attempt = ? AND status = 'pending'"

  private val InsertGateDecision =
    "INSERT INTO cairn_gate_decision (run_id, gate_key, attempt, decision, decided_by, reason, at) " +
      "VALUES (?, ?, ?, ?, ?, ?, ?)"

  private val SelectGateDecisions =
    "SELECT gate_key, attempt, decision, decided_by, reason, at FROM cairn_gate_decision " +
      "WHERE run_id = ? ORDER BY id"

  private val ClaimLease =
    "INSERT INTO cairn_run_lease (run_id, holder, token, expires_at) " +
      "VALUES (?, ?, nextval('cairn_lease_token'), " +
      "clock_timestamp() + (? * interval '1 millisecond')) " +
      "ON CONFLICT (run_id) DO UPDATE SET holder = EXCLUDED.holder, token = EXCLUDED.token, " +
      "expires_at = EXCLUDED.expires_at WHERE cairn_run_lease.expires_at <= clock_timestamp() " +
      "RETURNING token"

  private val SelectLease = "SELECT holder, expires_at FROM cairn_run_lease WHERE run_id = ?"

  private val RenewLease =
    "UPDATE cairn_run_lease SET expires_at = clock_timestamp() + (? * interval '1 millisecond') " +
      "WHERE run_id = ? AND token = ?"

  private val ReleaseLease = "DELETE FROM cairn_run_lease WHERE run_id = ? AND token = ?"

  private val SelectAttempts =
    "SELECT run_id, node_id, attempt, outcome, cost_micros, currency, input_tokens, " +
      "output_tokens, recorded_at FROM cairn_attempt WHERE run_id = ? ORDER BY id"

  final private case class Row(
      runId: String,
      nodeId: String,
      attempt: Int,
      json: String,
      cost: Option[Money],
      tokens: Option[TokenCount],
      committedAt: Instant
  )

  private def readRow(rs: ResultSet): Row =
    Row(
      rs.getString("run_id"),
      rs.getString("node_id"),
      rs.getInt("attempt"),
      rs.getString("value"),
      readMoney(rs),
      readTokens(rs),
      rs.getObject("committed_at", classOf[OffsetDateTime]).toInstant
    )

  private def readMoney(rs: ResultSet): Option[Money] =
    for
      micros <- optLong(rs, "cost_micros")
      currency <- Option(rs.getString("currency"))
    yield Money(micros, currency)

  private def readTokens(rs: ResultSet): Option[TokenCount] =
    for
      in <- optLong(rs, "input_tokens")
      out <- optLong(rs, "output_tokens")
    yield TokenCount(in, out)

  private def optLong(rs: ResultSet, column: String): Option[Long] =
    val v = rs.getLong(column)
    if rs.wasNull() then None else Some(v)

  private def setOptLong(ps: PreparedStatement, index: Int, value: Option[Long]): Unit =
    value match
      case Some(v) => ps.setLong(index, v)
      case None => ps.setNull(index, Types.BIGINT)

  private def setOptString(ps: PreparedStatement, index: Int, value: Option[String]): Unit =
    value match
      case Some(v) => ps.setString(index, v)
      case None => ps.setNull(index, Types.VARCHAR)

  private def toOffset(instant: Instant): OffsetDateTime =
    OffsetDateTime.ofInstant(instant, ZoneOffset.UTC)

  /**
   * Serialises the transactions that bind, rebind, adopt or delete one run. Keyed on a class
   * constant and the run's hash, in the two-int form of the advisory lock, which has its own key
   * space apart from the one-bigint form `migrate` uses (checked against real Postgres in
   * `PostgresRunBindingSpec`, including the pair that would alias the migration key). A hash
   * collision between two runs only makes them wait for each other.
   */
  private def lockRun(conn: Connection, runId: RunId): Unit =
    Using.resource(conn.prepareStatement("SELECT pg_advisory_xact_lock(?, hashtext(?))")) { ps =>
      ps.setInt(1, RunLockClass)
      ps.setString(2, runId.value)
      Using.resource(ps.executeQuery())(_.next())
      ()
    }

  private def statusText(status: GateStatus): String = status match
    case GateStatus.NotRequired => "not_required"
    case GateStatus.Pending => "pending"
    case GateStatus.Granted => "granted"
    case GateStatus.Denied => "denied"

  private def readGate(rs: ResultSet): Either[StoreError, GateState] =
    val status = rs.getString("status") match
      case "not_required" => Right(GateStatus.NotRequired)
      case "pending" => Right(GateStatus.Pending)
      case "granted" => Right(GateStatus.Granted)
      case "denied" => Right(GateStatus.Denied)
      case other => Left(StoreError.Backend(s"unknown gate status: $other"))
    status.map { s =>
      GateState(
        RunId(rs.getString("run_id")),
        NodeId(rs.getString("gate_key")),
        Attempt(rs.getInt("attempt")),
        s,
        rs.getObject("evaluated_at", classOf[OffsetDateTime]).toInstant,
        Option(rs.getObject("decided_at", classOf[OffsetDateTime])).map(_.toInstant),
        Option(rs.getString("decided_by")),
        Option(rs.getString("reason"))
      )
    }

  private def selectGate(
      conn: Connection,
      runId: RunId,
      gate: NodeId,
      attempt: Attempt
  ): Either[StoreError, Option[GateState]] =
    Using.resource(conn.prepareStatement(SelectGate)) { ps =>
      ps.setString(1, runId.value)
      ps.setString(2, gate.value)
      ps.setInt(3, attempt.value)
      Using.resource(ps.executeQuery())(rs =>
        if rs.next() then readGate(rs).map(Some(_)) else Right(None)
      )
    }

  private def selectBinding(conn: Connection, runId: RunId): Either[StoreError, Option[Bound]] =
    Using.resource(conn.prepareStatement(SelectBinding)) { ps =>
      ps.setString(1, runId.value)
      Using.resource(ps.executeQuery())(rs =>
        if rs.next() then boundOf(rs, "fingerprint", "graph_name", "graph_version")
        else Right(None)
      )
    }

  /**
   * A bound value from three columns; the first being null means no value at all. A stored version
   * that no longer passes `GraphVersion.of` is a corrupt row, reported as a `Backend` error and not
   * thrown.
   */
  private def boundOf(
      rs: ResultSet,
      fingerprint: String,
      name: String,
      version: String
  ): Either[StoreError, Option[Bound]] =
    Option(rs.getString(fingerprint)) match
      case None => Right(None)
      case Some(text) =>
        (Option(rs.getString(name)), Option(rs.getString(version))) match
          case (Some(n), Some(v)) =>
            GraphVersion
              .of(n, v)
              .left
              .map(why => StoreError.Backend(s"a stored graph version is invalid: $why"))
              .map(gv => Some(Bound(text, Some(gv))))
          case _ => Right(Some(Bound(text, None)))

  private def insertRebindRecord(conn: Connection, record: RebindRecord): Unit =
    Using.resource(conn.prepareStatement(InsertRebind)) { ps =>
      ps.setString(1, record.runId.value)
      ps.setString(2, record.kind.toString)
      setOptString(ps, 3, record.old.map(_.fingerprint))
      setOptString(ps, 4, record.old.flatMap(_.version).map(_.name))
      setOptString(ps, 5, record.old.flatMap(_.version).map(_.version))
      ps.setString(6, record.replacement.fingerprint)
      setOptString(ps, 7, record.replacement.version.map(_.name))
      setOptString(ps, 8, record.replacement.version.map(_.version))
      setOptString(ps, 9, record.reason)
      ps.setObject(10, toOffset(record.at))
      ps.executeUpdate()
      ()
    }

  private def update(conn: Connection, sql: String, param: String): Unit =
    Using.resource(conn.prepareStatement(sql)) { ps =>
      ps.setString(1, param)
      ps.executeUpdate()
      ()
    }
