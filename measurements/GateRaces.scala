package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.time.Instant

/**
 * The gate and lease race measurements (CLAUDE.md, Open decisions, "Gate and suspension"): 5000
 * races per pair (1000 where a lease must expire), one side delayed 1 to 8 ms in two of three
 * runs so both orders occur, and for each pair the split of orders and the anomalies.
 *
 * Not on any sbt source path. To run it, copy this file into
 * `store-postgres/src/test/scala/cairn/store/postgres/`, run
 * `sbt "storePostgres/testOnly cairn.store.postgres.GateRaces"` and read the `RACE` lines. Run as
 * is, it measures the store with its locks (results/gate-races-locked.txt). To reproduce the
 * unlocked rates, remove `lockRun(conn, runId)` from `evaluateGate` and `decideGate` in
 * `PostgresStore` first (results/gate-races-unlocked-1to8ms.txt). Needs Docker.
 */
object GateRaces extends ZIOSpecDefault:
  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private val t0 = Instant.parse("2026-10-06T10:15:30.123456Z")
  private val g = NodeId("gate")
  private val g2 = NodeId("gate2")
  private val a0 = Attempt.first
  private val N = 5000
  private val NExpiry = 1000

  private def tok(c: Claim): Long = c match
    case Claim.Acquired(t) => t
    case _ => -1L

  /** Races a and b, delaying one side by 1 to 8 ms in two of three runs so both orders show. */
  private def pair[A, B](a: ZIO[Any, Any, A], b: ZIO[Any, Any, B]) =
    for
      mode <- Random.nextIntBounded(3)
      d <- Random.nextIntBounded(8).map(_ + 1)
      out <- mode match
        case 1 => (ZIO.sleep(d.millis) *> a).zipPar(b)
        case 2 => a.zipPar(ZIO.sleep(d.millis) *> b)
        case _ => a.zipPar(b)
    yield out

  private def report(name: String, n: Int)(race: Int => ZIO[Any, Any, (String, Boolean)]) =
    ZIO.foreach(0 until n)(race).flatMap { rs =>
      val orders = rs.groupBy(_._1).view.mapValues(_.size).toList.sortBy(_._1)
      val anomalies = rs.count(_._2)
      Console.printLine(s"RACE $name n=$n anomalies=$anomalies orders=${orders.mkString(" ")}")
    }

  private def dName(d: Decide): String = d match
    case Decide.Decided => "Decided"
    case Decide.NoSuchGate => "NoSuchGate"
    case Decide.AlreadyDecided(c) => s"AlreadyDecided(${c.status})"

  def spec = test("gate races") {
    ZIO.scoped {
      for
        c <- ZIO.service[PostgreSQLContainer]
        s <- PostgresTestSupport.openStore(c)
        _ <- report("R1 decide-vs-decide", N) { i =>
          val r = RunId(s"r1-$i")
          for
            _ <- s.evaluateGate(r, g, a0, true, t0)
            x <- pair(
              s.decideGate(r, g, a0, Decision.Grant, "A", None, t0),
              s.decideGate(r, g, a0, Decision.Deny, "B", None, t0)
            )
            st <- s.gateState(r, g, a0)
            au <- s.gateDecisions(r)
            decided = Seq(x._1, x._2).count(_ == Decide.Decided)
            pendingReported = Seq(x._1, x._2).exists {
              case Decide.AlreadyDecided(c) => c.status == GateStatus.Pending
              case _ => false
            }
            ok = decided == 1 && au.size == 1 && !pendingReported &&
              st.flatMap(_.decidedBy) == Some(au.head.decidedBy)
          yield ((if x._1 == Decide.Decided then "A-won" else "B-won"), !ok)
        }
        _ <- report("R2 decide-vs-delete", N) { i =>
          val r = RunId(s"r2-$i")
          for
            _ <- s.evaluateGate(r, g, a0, true, t0)
            x0 <- pair(s.decideGate(r, g, a0, Decision.Grant, "A", None, t0), s.delete(r))
            x = x0._1
            st <- s.gateState(r, g, a0)
            au <- s.gateDecisions(r)
            ok = st.isEmpty && (
              (x == Decide.Decided && au.size == 1) || (x == Decide.NoSuchGate && au.isEmpty)
            )
          yield (dName(x), !ok)
        }
        _ <- report("R3 decide-vs-claim", N) { i =>
          val r = RunId(s"r3-$i")
          for
            _ <- s.evaluateGate(r, g, a0, true, t0)
            x <- pair(
              s.decideGate(r, g, a0, Decision.Grant, "A", None, t0),
              s.claimRun(r, "p", 10.seconds)
            )
            st <- s.gateState(r, g, a0)
            ok = x._1 == Decide.Decided && x._2.isInstanceOf[Claim.Acquired] &&
              st.map(_.status) == Some(GateStatus.Granted)
          yield ("independent", !ok)
        }
        _ <- report("R4a claim-vs-claim fresh", N) { i =>
          val r = RunId(s"r4-$i")
          for
            x <- pair(s.claimRun(r, "A", 10.seconds), s.claimRun(r, "B", 10.seconds))
            ok = Seq(x._1, x._2).count(_.isInstanceOf[Claim.Acquired]) == 1
          yield ((if x._1.isInstanceOf[Claim.Acquired] then "A-won" else "B-won"), !ok)
        }
        _ <- report("R4b claim-vs-claim over an expired lease", NExpiry) { i =>
          val r = RunId(s"r4b-$i")
          for
            _ <- s.claimRun(r, "old", 30.millis)
            _ <- ZIO.sleep(40.millis)
            x <- pair(s.claimRun(r, "A", 10.seconds), s.claimRun(r, "B", 10.seconds))
            ok = Seq(x._1, x._2).count(_.isInstanceOf[Claim.Acquired]) == 1
          yield ((if x._1.isInstanceOf[Claim.Acquired] then "A-won" else "B-won"), !ok)
        }
        _ <- report("R6 evaluate-vs-delete", N) { i =>
          val r = RunId(s"r6-$i")
          for
            _ <- s.commit(Checkpoint(r, NodeId("n"), a0, intSchema.toDynamic(1), None, None, t0))
            _ <- s.evaluateGate(r, g, a0, true, t0)
            _ <- pair(s.evaluateGate(r, g2, a0, true, t0), s.delete(r))
            first <- s.gateState(r, g, a0)
            second <- s.gateState(r, g2, a0)
            cps <- s.list(r)
          yield (
            (if second.isDefined then "delete-first(row kept)" else "evaluate-first"),
            first.isDefined || cps.nonEmpty
          )
        }
        _ <- report("R7 evaluate-vs-evaluate", N) { i =>
          val r = RunId(s"r7-$i")
          for
            x <- pair(s.evaluateGate(r, g, a0, true, t0), s.evaluateGate(r, g, a0, false, t0))
            st <- s.gateState(r, g, a0)
            ok = x._1 == x._2 && st.contains(x._1)
          yield ((if x._1.status == GateStatus.Pending then "required-won" else "not-required-won"), !ok)
        }
        _ <- report("R8 evaluate-vs-decide", N) { i =>
          val r = RunId(s"r8-$i")
          for
            x <- pair(
              s.evaluateGate(r, g, a0, true, t0),
              s.decideGate(r, g, a0, Decision.Grant, "A", None, t0)
            )
            st <- s.gateState(r, g, a0)
            d = x._2
            ok = (d == Decide.Decided && st.map(_.status) == Some(GateStatus.Granted)) ||
              (d == Decide.NoSuchGate && st.map(_.status) == Some(GateStatus.Pending))
          yield (dName(d) + "/final=" + st.map(_.status).toString, !ok)
        }
        _ <- report("R9 renew-vs-takeover of an expired lease", NExpiry) { i =>
          val r = RunId(s"r9-$i")
          for
            first <- s.claimRun(r, "old", 30.millis)
            _ <- ZIO.sleep(40.millis)
            x <- pair(s.renewRun(r, tok(first), 10.seconds), s.claimRun(r, "new", 10.seconds))
            ok = x match
              case (Renewal.Renewed, Claim.Busy(_, _)) => true
              case (Renewal.Lost(_), Claim.Acquired(_)) => true
              case _ => false
          yield ((if x._1 == Renewal.Renewed then "renew-first" else "claim-first"), !ok)
        }
        _ <- report("R10 delete-vs-claim", N) { i =>
          val r = RunId(s"r10-$i")
          for
            cl0 <- pair(s.claimRun(r, "pod", 10.seconds), s.delete(r))
            cl = cl0._1
            alive <- s.renewRun(r, tok(cl), 10.seconds)
            probe <- s.claimRun(r, "probe", 10.seconds)
            ok = (alive, probe) match
              case (Renewal.Renewed, Claim.Busy(_, _)) => true
              case (Renewal.Lost(_), Claim.Acquired(_)) => true
              case _ => false
          yield ((if alive == Renewal.Renewed then "delete-first" else "claim-first"), !ok)
        }
        _ <- report("R11 delete-vs-renew", N) { i =>
          val r = RunId(s"r11-$i")
          for
            cl <- s.claimRun(r, "pod", 10.seconds)
            x0 <- pair(s.renewRun(r, tok(cl), 10.seconds), s.delete(r))
            x = x0._1
            again <- s.renewRun(r, tok(cl), 10.seconds)
          yield (
            (if x == Renewal.Renewed then "renew-first" else "delete-first"),
            again != Renewal.Lost(None)
          )
        }
      yield assertTrue(true)
    }
  }.provideLayer(PostgresTestSupport.container) @@ TestAspect.withLiveClock @@
    TestAspect.timeout(60.minutes)
