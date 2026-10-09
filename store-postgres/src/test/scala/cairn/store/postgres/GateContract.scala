package cairn.store.postgres

import cairn.*
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.time.Instant

/**
 * What every [[CheckpointStore]] must do about gate evaluations, decisions and run leases, written
 * once against the trait. `InMemoryContractSpec` runs it against `InMemoryStore`,
 * `PostgresContractSpec` against real Postgres.
 *
 * An evaluation is write-once and authoritative; a decision is a compare-and-swap from `Pending`
 * with an audit row; `delete` removes gate state and leases and keeps the audit. A lease is taken
 * by the store's own clock, so the lease tests sleep for real, on short leases. The races are
 * tripwires: they can miss a missing lock, and the evidence for or against one is
 * `PostgresGateRaces`. Each test uses its own `RunId`. No network calls - invariant #4.
 */
object GateContract:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private val t0 = Instant.parse("2026-10-06T10:15:30.123456Z")
  private val t1 = Instant.parse("2026-10-07T08:00:00.000001Z")
  private val g = NodeId("gate")
  private val a0 = Attempt.first

  private def withStore[A](f: CheckpointStore => ZIO[CheckpointStore, Any, A]) =
    ZIO.serviceWithZIO[CheckpointStore](store => f(store))

  private def checkpoint(runId: RunId, nodeId: String): Checkpoint =
    Checkpoint(runId, NodeId(nodeId), Attempt.first, intSchema.toDynamic(1), None, None, t0)

  private def bound(text: String): Bound = Bound(text, None)

  /** Races a and b, delaying one side by up to 4 ms in two of three runs so both orders occur. */
  private def racing[A, B](a: ZIO[Any, Any, A], b: ZIO[Any, Any, B]) =
    for
      mode <- Random.nextIntBounded(3)
      d <- Random.nextIntBounded(4).map(_ + 1)
      out <- mode match
        case 1 => (ZIO.sleep(d.millis) *> a).zipPar(b)
        case 2 => a.zipPar(ZIO.sleep(d.millis) *> b)
        case _ => a.zipPar(b)
    yield out

  private val Races = 1000
  private val Lease = 150.millis
  private val PastLease = 300.millis

  val tests: Spec[CheckpointStore, Any] = suite("gate contract")(
    suite("evaluateGate")(
      test("a required gate is stored Pending and read back") {
        val run = RunId("g-pending")
        withStore { store =>
          for
            made <- store.evaluateGate(run, g, a0, required = true, t0)
            read <- store.gateState(run, g, a0)
          yield assertTrue(
            made.status == GateStatus.Pending,
            made.evaluatedAt == t0,
            made.decidedAt.isEmpty,
            made.decidedBy.isEmpty,
            read == Some(made)
          )
        }
      },
      test("a gate that is not required is stored NotRequired, as state") {
        val run = RunId("g-notreq")
        withStore { store =>
          for
            made <- store.evaluateGate(run, g, a0, required = false, t0)
            read <- store.gateState(run, g, a0)
          yield assertTrue(made.status == GateStatus.NotRequired, read == Some(made))
        }
      },
      test("the first evaluation is authoritative: a later one with another answer reads it back") {
        val run = RunId("g-first")
        withStore { store =>
          for
            first <- store.evaluateGate(run, g, a0, required = true, t0)
            second <- store.evaluateGate(run, g, a0, required = false, t1)
            stored <- store.gateState(run, g, a0)
          yield assertTrue(second == first, stored == Some(first), second.evaluatedAt == t0)
        }
      },
      test("the same gate at another attempt is another gate") {
        val run = RunId("g-attempts")
        withStore { store =>
          for
            zero <- store.evaluateGate(run, g, a0, required = true, t0)
            one <- store.evaluateGate(run, g, a0.next, required = false, t0)
            pending <- store.pendingGates(run)
          yield assertTrue(
            zero.status == GateStatus.Pending,
            one.status == GateStatus.NotRequired,
            pending == Chunk(zero)
          )
        }
      },
      test("an unevaluated gate has no state") {
        withStore { store =>
          store.gateState(RunId("g-none"), g, a0).map(read => assertTrue(read.isEmpty))
        }
      }
    ),
    suite("decideGate")(
      test("a pending gate takes the decision, with who, when and why, and one audit row") {
        val run = RunId("d-grant")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            result <- store.decideGate(run, g, a0, Decision.Grant, "ana", Some("ok"), t1)
            state <- store.gateState(run, g, a0)
            audit <- store.gateDecisions(run)
            pending <- store.pendingGates(run)
          yield assertTrue(
            result == Decide.Decided,
            state.map(_.status) == Some(GateStatus.Granted),
            state.flatMap(_.decidedBy) == Some("ana"),
            state.flatMap(_.decidedAt) == Some(t1),
            state.flatMap(_.reason) == Some("ok"),
            audit == Chunk(GateDecisionRecord(run, g, a0, Decision.Grant, "ana", Some("ok"), t1)),
            pending.isEmpty
          )
        }
      },
      test("a denial is stored as Denied") {
        val run = RunId("d-deny")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            result <- store.decideGate(run, g, a0, Decision.Deny, "bo", None, t1)
            state <- store.gateState(run, g, a0)
          yield assertTrue(result == Decide.Decided, state.map(_.status) == Some(GateStatus.Denied))
        }
      },
      test("deciding again, the same or the opposite, changes nothing and records nothing") {
        val run = RunId("d-twice")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            _ <- store.decideGate(run, g, a0, Decision.Grant, "ana", None, t0)
            before <- store.gateState(run, g, a0)
            same <- store.decideGate(run, g, a0, Decision.Grant, "ana", None, t1)
            opposite <- store.decideGate(run, g, a0, Decision.Deny, "bo", Some("no"), t1)
            after <- store.gateState(run, g, a0)
            audit <- store.gateDecisions(run)
          yield assertTrue(
            same == Decide.AlreadyDecided(before.get),
            opposite == Decide.AlreadyDecided(before.get),
            after == before,
            audit.size == 1
          )
        }
      },
      test("a gate that was not required cannot be decided") {
        val run = RunId("d-notreq")
        withStore { store =>
          for
            made <- store.evaluateGate(run, g, a0, required = false, t0)
            result <- store.decideGate(run, g, a0, Decision.Grant, "ana", None, t1)
            audit <- store.gateDecisions(run)
          yield assertTrue(result == Decide.AlreadyDecided(made), audit.isEmpty)
        }
      },
      test("a gate that was never evaluated is NoSuchGate, and records nothing") {
        val run = RunId("d-nosuch")
        withStore { store =>
          for
            result <- store.decideGate(run, g, a0, Decision.Grant, "ana", None, t1)
            audit <- store.gateDecisions(run)
            state <- store.gateState(run, g, a0)
          yield assertTrue(result == Decide.NoSuchGate, audit.isEmpty, state.isEmpty)
        }
      },
      test("a decision for one attempt does not decide another") {
        val run = RunId("d-attempt")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            _ <- store.evaluateGate(run, g, a0.next, required = true, t0)
            _ <- store.decideGate(run, g, a0, Decision.Grant, "ana", None, t1)
            pending <- store.pendingGates(run)
          yield assertTrue(pending.map(_.attempt) == Chunk(a0.next))
        }
      },
      test("evaluating racing deciding: a gate that is Pending is never reported AlreadyDecided") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"e-race-decide-$i")
              for
                raced <- store
                  .evaluateGate(run, g, a0, required = true, t0)
                  .zipPar(store.decideGate(run, g, a0, Decision.Grant, "ana", None, t1))
                state <- store.gateState(run, g, a0)
              yield raced._2 match
                // decided after the evaluation
                case Decide.Decided => state.map(_.status).contains(GateStatus.Granted)
                // decided before the evaluation: nothing to decide yet, and the gate is Pending
                case Decide.NoSuchGate => state.map(_.status).contains(GateStatus.Pending)
                case Decide.AlreadyDecided(_) => false
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("8 fibers deciding one gate: exactly one is Decided, one audit row, one final state") {
        withStore { store =>
          ZIO
            .foreach(0 until 100) { i =>
              val run = RunId(s"d-many-$i")
              for
                _ <- store.evaluateGate(run, g, a0, required = true, t0)
                results <- ZIO.foreachPar(0 until 8) { n =>
                  store.decideGate(
                    run,
                    g,
                    a0,
                    if n % 2 == 0 then Decision.Grant else Decision.Deny,
                    s"who-$n",
                    None,
                    t1
                  )
                }
                state <- store.gateState(run, g, a0)
                audit <- store.gateDecisions(run)
              yield results.count(_ == Decide.Decided) == 1 &&
                results.forall {
                  case Decide.Decided => true
                  case Decide.AlreadyDecided(current) => state.contains(current)
                  case Decide.NoSuchGate => false
                } &&
                audit.size == 1 &&
                state.flatMap(_.decidedBy) == Some(audit.head.decidedBy)
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("8 fibers evaluating one gate with different answers all read the same state") {
        withStore { store =>
          ZIO
            .foreach(0 until 100) { i =>
              val run = RunId(s"e-many-$i")
              for
                states <- ZIO.foreachPar(0 until 8)(n =>
                  store.evaluateGate(run, g, a0, required = n % 2 == 0, t0)
                )
                stored <- store.gateState(run, g, a0)
              yield states.toSet.size == 1 && stored == states.headOption
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ),
    suite("delete")(
      test("removes gate state and the lease, keeps the decision audit, and starts a fresh run") {
        val run = RunId("x-delete")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            _ <- store.decideGate(run, g, a0, Decision.Grant, "ana", None, t1)
            claim <- store.claimRun(run, "pod", 10.seconds)
            _ <- store.delete(run)
            state <- store.gateState(run, g, a0)
            audit <- store.gateDecisions(run)
            again <- store.evaluateGate(run, g, a0, required = true, t1)
            reclaim <- store.claimRun(run, "pod-2", 10.seconds)
          yield assertTrue(
            claim.isInstanceOf[Claim.Acquired],
            state.isEmpty,
            audit.size == 1,
            // an approval given before the delete is not inherited by the restarted run
            again.status == GateStatus.Pending,
            reclaim.isInstanceOf[Claim.Acquired]
          )
        }
      },
      test("deleting one run leaves another run's gates and lease alone") {
        val keep = RunId("x-keep")
        val drop = RunId("x-drop")
        withStore { store =>
          for
            _ <- store.evaluateGate(keep, g, a0, required = true, t0)
            _ <- store.evaluateGate(drop, g, a0, required = true, t0)
            kept <- store.claimRun(keep, "pod", 10.seconds)
            _ <- store.delete(drop)
            state <- store.gateState(keep, g, a0)
            busy <- store.claimRun(keep, "other", 10.seconds)
          yield assertTrue(
            state.map(_.status) == Some(GateStatus.Pending),
            kept.isInstanceOf[Claim.Acquired],
            busy.isInstanceOf[Claim.Busy]
          )
        }
      },
      test(
        "deciding racing delete: decide then delete leaves one audit row, delete then decide none"
      ) {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"x-race-decide-$i")
              for
                _ <- store.evaluateGate(run, g, a0, required = true, t0)
                raced <- store
                  .decideGate(run, g, a0, Decision.Grant, "ana", None, t1)
                  .zipPar(store.delete(run))
                state <- store.gateState(run, g, a0)
                audit <- store.gateDecisions(run)
              yield state.isEmpty && (
                (raced == Decide.Decided && audit.size == 1) ||
                  (raced == Decide.NoSuchGate && audit.isEmpty)
              )
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("evaluating racing delete leaves a gate row only if it came after the delete") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"x-race-eval-$i")
              for
                _ <- store.commit(checkpoint(run, "n"))
                _ <- store.evaluateGate(run, g, a0, required = true, t0)
                _ <- ZIO.unit
                raced <- store
                  .evaluateGate(run, NodeId("other"), a0, required = true, t0)
                  .zipPar(store.delete(run))
                survivors <- ZIO.foreach(Chunk(g, NodeId("other")))(store.gateState(run, _, a0))
                checkpoints <- store.list(run)
              yield
                // the checkpoint is always gone; the first gate is always gone; the second
                // survives only when its evaluation ran after the delete
                checkpoints.isEmpty && survivors(0).isEmpty &&
                  (survivors(1).isEmpty || survivors(1).contains(raced))
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ),
    suite("orphans")(
      test("a run that has only a gate row is Orphaned, and nothing is bound") {
        val run = RunId("o-gate-only")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = false, t0)
            result <- store.bindRun(run, bound("fp"))
            binding <- store.runBinding(run)
          yield assertTrue(result == Binding.Orphaned, binding.isEmpty)
        }
      },
      test("adoptOrphan adopts a run that has only a gate row") {
        val run = RunId("o-adopt")
        withStore { store =>
          for
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            result <- store.adoptOrphan(run, bound("fp"), "operator", t1)
          yield assertTrue(result == Adoption.Adopted)
        }
      },
      test("a gate evaluated after its run was deleted blocks a restart until deleted again") {
        val run = RunId("o-zombie")
        withStore { store =>
          for
            _ <- store.bindRun(run, bound("fp"))
            _ <- store.evaluateGate(run, g, a0, required = true, t0)
            _ <- store.delete(run)
            // the zombie, still executing the deleted run, reaches its gate and says "not required"
            _ <- store.evaluateGate(run, g, a0, required = false, t0)
            restart <- store.bindRun(run, bound("fp"))
            _ <- store.delete(run)
            fresh <- store.bindRun(run, bound("fp"))
            evaluated <- store.evaluateGate(run, g, a0, required = true, t1)
          yield assertTrue(
            // refused, not Fresh: the restarted run would otherwise inherit NotRequired
            restart == Binding.Orphaned,
            fresh == Binding.Fresh,
            evaluated.status == GateStatus.Pending
          )
        }
      },
      test("evaluating racing delete, then binding: Orphaned exactly when the gate row survived") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"o-race-$i")
              for
                _ <- store.bindRun(run, bound("fp"))
                _ <- store.evaluateGate(run, g, a0, required = true, t0)
                _ <- racing(
                  store.evaluateGate(run, NodeId("late"), a0, required = false, t0),
                  store.delete(run)
                )
                row <- store.gateState(run, NodeId("late"), a0)
                result <- store.bindRun(run, bound("fp"))
                old <- store.gateState(run, g, a0)
              yield old.isEmpty && (
                (row.isDefined && result == Binding.Orphaned) ||
                  (row.isEmpty && result == Binding.Fresh)
              )
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ) @@ TestAspect.withLiveClock,
    suite("leases")(
      test("a second claim under the same holder name is still Busy: only the token is liveness") {
        val run = RunId("l-same-holder")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod", 10.seconds)
            second <- store.claimRun(run, "pod", 10.seconds)
          yield assertTrue(first.isInstanceOf[Claim.Acquired], second.isInstanceOf[Claim.Busy])
        }
      },
      test("a free run is claimed, and a second claim is Busy with the holder and expiry") {
        val run = RunId("l-busy")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod-a", 10.seconds)
            second <- store.claimRun(run, "pod-b", 10.seconds)
          yield assertTrue(first.isInstanceOf[Claim.Acquired]) && (second match
            case Claim.Busy(holder, _) => assertTrue(holder == "pod-a")
            case _ => assertNever("expected Busy"))
        }
      },
      test("an expired lease is taken over with a larger token") {
        val run = RunId("l-expire")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod-a", Lease)
            _ <- ZIO.sleep(PastLease)
            second <- store.claimRun(run, "pod-b", 10.seconds)
          yield (first, second) match
            case (Claim.Acquired(t1), Claim.Acquired(t2)) => assertTrue(t2 > t1)
            case _ => assertNever(s"expected two claims, got $first and $second")
        }
      },
      test("renewing keeps the lease past its first expiry") {
        val run = RunId("l-renew")
        withStore { store =>
          for
            claim <- store.claimRun(run, "pod-a", Lease)
            token = claim match
              case Claim.Acquired(t) => t
              case _ => -1L
            renewed <- store.renewRun(run, token, 10.seconds)
            _ <- ZIO.sleep(PastLease)
            other <- store.claimRun(run, "pod-b", 10.seconds)
          yield assertTrue(renewed == Renewal.Renewed, other.isInstanceOf[Claim.Busy])
        }
      },
      test("a token that was taken over cannot renew or release the new lease") {
        val run = RunId("l-stale")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod-a", Lease)
            _ <- ZIO.sleep(PastLease)
            second <- store.claimRun(run, "pod-b", 10.seconds)
            old = first match
              case Claim.Acquired(t) => t
              case _ => -1L
            renewed <- store.renewRun(run, old, 10.seconds)
            _ <- store.releaseRun(run, old)
            stillHeld <- store.claimRun(run, "pod-c", 10.seconds)
          yield assertTrue(
            second.isInstanceOf[Claim.Acquired],
            // the stale holder is told who has the lease now
            renewed.isInstanceOf[Renewal.Lost],
            holderOf(renewed) == Some("pod-b"),
            stillHeld.isInstanceOf[Claim.Busy]
          )
        }
      },
      test("releasing frees the run for the next claim") {
        val run = RunId("l-release")
        withStore { store =>
          for
            claim <- store.claimRun(run, "pod-a", 10.seconds)
            token = claim match
              case Claim.Acquired(t) => t
              case _ => -1L
            _ <- store.releaseRun(run, token)
            next <- store.claimRun(run, "pod-b", 10.seconds)
          yield assertTrue(next.isInstanceOf[Claim.Acquired])
        }
      },
      test("claim, delete, claim: the first token cannot renew the second lease") {
        val run = RunId("l-delete-token")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod-a", 10.seconds)
            _ <- store.delete(run)
            second <- store.claimRun(run, "pod-b", 10.seconds)
            renewed <- store.renewRun(run, tokenOf(first), 10.seconds)
          yield assertTrue(
            tokenOf(second) > tokenOf(first),
            // the second lease exists, so the first token is told it belongs to pod-b
            renewed.isInstanceOf[Renewal.Lost],
            holderOf(renewed) == Some("pod-b")
          )
        }
      },
      test("a lease deleted with its run: the old token is Lost with no holder to name") {
        val run = RunId("l-lost-deleted")
        withStore { store =>
          for
            claim <- store.claimRun(run, "pod-a", 10.seconds)
            _ <- store.delete(run)
            renewed <- store.renewRun(run, tokenOf(claim), 10.seconds)
          yield assertTrue(renewed == Renewal.Lost(None))
        }
      },
      test("a released lease: the old token is Lost with no holder to name") {
        val run = RunId("l-lost-released")
        withStore { store =>
          for
            claim <- store.claimRun(run, "pod-a", 10.seconds)
            _ <- store.releaseRun(run, tokenOf(claim))
            renewed <- store.renewRun(run, tokenOf(claim), 10.seconds)
          yield assertTrue(renewed == Renewal.Lost(None))
        }
      },
      test(
        "taken over and then released: the first token is Lost with no holder, same as a delete"
      ) {
        val run = RunId("l-lost-takeover-released")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod-a", Lease)
            _ <- ZIO.sleep(PastLease)
            second <- store.claimRun(run, "pod-b", 10.seconds)
            _ <- store.releaseRun(run, tokenOf(second))
            renewed <- store.renewRun(run, tokenOf(first), 10.seconds)
          yield assertTrue(second.isInstanceOf[Claim.Acquired], renewed == Renewal.Lost(None))
        }
      },
      test("a lease taken over: the old token is Lost and names the new holder and its expiry") {
        val run = RunId("l-lost-takeover")
        withStore { store =>
          for
            first <- store.claimRun(run, "pod-a", Lease)
            _ <- ZIO.sleep(PastLease)
            second <- store.claimRun(run, "pod-b", 10.seconds)
            busy <- store.claimRun(run, "pod-c", 10.seconds)
            renewed <- store.renewRun(run, tokenOf(first), 10.seconds)
          yield (renewed, busy) match
            case (Renewal.Lost(Some(now)), Claim.Busy(_, expiresAt)) =>
              assertTrue(
                second.isInstanceOf[Claim.Acquired],
                now.holder == "pod-b",
                now.expiresAt == expiresAt
              )
            case other => assertNever(s"expected Lost(Some) and Busy, got $other")
        }
      },
      test("tokens increase across runs") {
        withStore { store =>
          for
            a <- store.claimRun(RunId("l-tok-a"), "pod", 10.seconds)
            b <- store.claimRun(RunId("l-tok-b"), "pod", 10.seconds)
          yield assertTrue(tokenOf(b) > tokenOf(a))
        }
      },
      test("8 fibers claiming one free run: exactly one Acquired") {
        withStore { store =>
          ZIO
            .foreach(0 until 100) { i =>
              val run = RunId(s"l-many-$i")
              ZIO
                .foreachPar(0 until 8)(n => store.claimRun(run, s"pod-$n", 10.seconds))
                .map(rs => rs.count(_.isInstanceOf[Claim.Acquired]) == 1)
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("8 fibers claiming one expired lease: exactly one Acquired") {
        withStore { store =>
          ZIO
            .foreach(0 until 20) { i =>
              val run = RunId(s"l-many-expired-$i")
              for
                _ <- store.claimRun(run, "old", Lease)
                _ <- ZIO.sleep(PastLease)
                rs <- ZIO.foreachPar(0 until 8)(n => store.claimRun(run, s"pod-$n", 10.seconds))
              yield rs.count(_.isInstanceOf[Claim.Acquired]) == 1
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("renewing racing a takeover of an expired lease: exactly one side wins") {
        withStore { store =>
          ZIO
            .foreach(0 until 20) { i =>
              val run = RunId(s"l-renew-race-$i")
              for
                first <- store.claimRun(run, "old", Lease)
                _ <- ZIO.sleep(PastLease)
                raced <- store
                  .renewRun(run, tokenOf(first), 10.seconds)
                  .zipPar(store.claimRun(run, "new", 10.seconds))
              yield raced match
                case (Renewal.Renewed, Claim.Busy(_, _)) => true
                case (Renewal.Lost(Some(_)), Claim.Acquired(_)) => true
                case _ => false
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("deleting racing a renew leaves no lease, whichever came first") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"l-delete-renew-$i")
              for
                claim <- store.claimRun(run, "pod", 10.seconds)
                _ <- store.renewRun(run, tokenOf(claim), 10.seconds).zipPar(store.delete(run))
                again <- store.renewRun(run, tokenOf(claim), 10.seconds)
                free <- store.claimRun(run, "next", 10.seconds)
              yield again == Renewal.Lost(None) && free.isInstanceOf[Claim.Acquired]
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("deleting racing a claim: the lease exists exactly when the claim came after") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"l-delete-claim-$i")
              for
                claimed <- store.claimRun(run, "pod", 10.seconds).zipPar(store.delete(run))
                alive <- store.renewRun(run, tokenOf(claimed), 10.seconds)
                probe <- store.claimRun(run, "probe", 10.seconds)
              yield (alive, probe) match
                case (Renewal.Renewed, Claim.Busy(_, _)) => true
                case (Renewal.Lost(None), Claim.Acquired(_)) => true
                case _ => false
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ) @@ TestAspect.withLiveClock
  )

  private def holderOf(renewal: Renewal): Option[String] = renewal match
    case Renewal.Lost(Some(h)) => Some(h.holder)
    case _ => None

  private def tokenOf(claim: Claim): Long = claim match
    case Claim.Acquired(t) => t
    case _ => -1L
