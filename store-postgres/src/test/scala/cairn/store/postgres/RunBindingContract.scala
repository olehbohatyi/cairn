package cairn.store.postgres

import cairn.*
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.time.Instant

/**
 * What every [[CheckpointStore]] must do about run bindings, written once against the trait, like
 * `CheckpointStoreContract`. `InMemoryContractSpec` runs it against `InMemoryStore`;
 * `PostgresContractSpec` runs it against a real Postgres under testcontainers.
 *
 * `bindRun` is one atomic decision: of several concurrent binds of a fresh run exactly one sees
 * `Fresh`, the rest see the winner's binding, and the first binding is never overwritten.
 * `rebindRun` is a compare-and-swap, `adoptOrphan` is the explicit and audited way past `Orphaned`,
 * and `delete` is one atomic step that leaves the audit rows. The races below are tripwires, not
 * the evidence for any lock: they can miss a missing one. Each test uses its own `RunId`. No
 * network calls - CLAUDE.md invariant #4.
 */
object RunBindingContract:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private val t0 = Instant.parse("2026-10-06T10:15:30.123456Z")
  private val t1 = Instant.parse("2026-10-07T08:00:00.000001Z")

  private def b(text: String): Bound = Bound(text, None)

  private def v(name: String, version: String): GraphVersion =
    GraphVersion.of(name, version).toOption.get

  private def bv(text: String, name: String, version: String): Bound =
    Bound(text, Some(v(name, version)))

  private def checkpoint(runId: RunId, nodeId: String): Checkpoint =
    Checkpoint(runId, NodeId(nodeId), Attempt.first, intSchema.toDynamic(1), None, None, t0)

  private def attemptRecord(runId: RunId): AttemptRecord =
    AttemptRecord(runId, NodeId("n"), Attempt.first, AttemptRecord.Outcome.Failed, None, None, t0)

  private def withStore[A](f: CheckpointStore => ZIO[CheckpointStore, Any, A]) =
    ZIO.serviceWithZIO[CheckpointStore](store => f(store))

  /** Races per tripwire test below. */
  private val Races = 1000

  val tests: Spec[CheckpointStore, Any] = suite("run binding contract")(
    suite("bindRun")(
      test("the first bind of an empty run is Fresh and is what the run is bound to") {
        val run = RunId("b-fresh")
        withStore { store =>
          for
            first <- store.bindRun(run, b("fp-a"))
            bound <- store.runBinding(run)
          yield assertTrue(first == Binding.Fresh, bound == Some(b("fp-a")))
        }
      },
      test("binding again with the same offer finds it Existing, unchanged") {
        val run = RunId("b-same")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            again <- store.bindRun(run, b("fp-a"))
            bound <- store.runBinding(run)
          yield assertTrue(again == Binding.Existing(b("fp-a")), bound == Some(b("fp-a")))
        }
      },
      test("binding with another text returns the first binding and never overwrites it") {
        val run = RunId("b-other")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            other <- store.bindRun(run, b("fp-b"))
            bound <- store.runBinding(run)
          yield assertTrue(other == Binding.Existing(b("fp-a")), bound == Some(b("fp-a")))
        }
      },
      test(
        "a version is part of what is bound: it round trips, and another offer never overwrites it"
      ) {
        val run = RunId("b-versioned")
        withStore { store =>
          for
            first <- store.bindRun(run, bv("fp-a", "claims", "3"))
            sameText <- store.bindRun(run, bv("fp-a", "claims", "4"))
            noVersion <- store.bindRun(run, b("fp-a"))
            bound <- store.runBinding(run)
          yield assertTrue(
            first == Binding.Fresh,
            sameText == Binding.Existing(bv("fp-a", "claims", "3")),
            noVersion == Binding.Existing(bv("fp-a", "claims", "3")),
            bound == Some(bv("fp-a", "claims", "3"))
          )
        }
      },
      test("a run with a checkpoint and no binding is Orphaned, and nothing is written") {
        val run = RunId("b-orphan-checkpoint")
        withStore { store =>
          for
            _ <- store.commit(checkpoint(run, "n"))
            result <- store.bindRun(run, b("fp-a"))
            bound <- store.runBinding(run)
          yield assertTrue(result == Binding.Orphaned, bound.isEmpty)
        }
      },
      test("a run with only an attempt record and no binding is Orphaned too") {
        val run = RunId("b-orphan-attempt")
        withStore { store =>
          for
            _ <- store.recordAttempt(attemptRecord(run))
            result <- store.bindRun(run, b("fp-a"))
            bound <- store.runBinding(run)
          yield assertTrue(result == Binding.Orphaned, bound.isEmpty)
        }
      },
      test("a bound run that has gained checkpoints and attempts is still Existing, not Orphaned") {
        val run = RunId("b-bound-then-work")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            _ <- store.commit(checkpoint(run, "n"))
            _ <- store.recordAttempt(attemptRecord(run))
            again <- store.bindRun(run, b("fp-a"))
          yield assertTrue(again == Binding.Existing(b("fp-a")))
        }
      },
      test("bindings are per RunId") {
        val (r1, r2) = (RunId("b-per-run-1"), RunId("b-per-run-2"))
        withStore { store =>
          for
            a <- store.bindRun(r1, b("fp-a"))
            c <- store.bindRun(r2, b("fp-b"))
            b1 <- store.runBinding(r1)
            b2 <- store.runBinding(r2)
          yield assertTrue(
            a == Binding.Fresh,
            c == Binding.Fresh,
            b1 == Some(b("fp-a")),
            b2 == Some(b("fp-b"))
          )
        }
      },
      test(
        "delete removes the binding with the checkpoints and attempts, so the run is Fresh again"
      ) {
        val run = RunId("b-delete")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            _ <- store.commit(checkpoint(run, "n"))
            _ <- store.recordAttempt(attemptRecord(run))
            _ <- store.delete(run)
            bound <- store.runBinding(run)
            checkpoints <- store.list(run)
            attempts <- store.listAttempts(run)
            rebound <- store.bindRun(run, b("fp-b"))
          yield assertTrue(
            bound.isEmpty,
            checkpoints.isEmpty,
            attempts.isEmpty,
            rebound == Binding.Fresh
          )
        }
      },
      test("8 concurrent binds of different offers: one sees Fresh, the rest see its binding") {
        val run = RunId("b-concurrent-different")
        withStore { store =>
          for
            results <- ZIO.foreachPar(0 until 8)(i => store.bindRun(run, b(s"fp-$i")).map(i -> _))
            bound <- store.runBinding(run)
            fresh = results.filter(_._2 == Binding.Fresh)
            winner = fresh.headOption.map(w => b(s"fp-${w._1}"))
          yield assertTrue(
            fresh.size == 1,
            // the loser's answer is the stored binding, not the one it offered
            bound == winner,
            results
              .filterNot(_._2 == Binding.Fresh)
              .forall(r => winner.map(Binding.Existing(_)).contains(r._2)),
            results.size == 8
          )
        }
      },
      test("8 concurrent binds of the same offer: one sees Fresh, seven see it Existing") {
        val run = RunId("b-concurrent-same")
        withStore { store =>
          for results <- ZIO.foreachPar(0 until 8)(_ => store.bindRun(run, b("fp-same")))
          yield assertTrue(
            results.count(_ == Binding.Fresh) == 1,
            results.count(_ == Binding.Existing(b("fp-same"))) == 7
          )
        }
      },
      test(
        "a checkpoint committed while the first bind runs: bind then work, or work then Orphaned"
      ) {
        // The bind and the commit overlap. Either order is a valid serialization, and nothing else is:
        //  - bind first:   Fresh, the run ends bound and holding the checkpoint.
        //  - commit first: Orphaned, the run ends holding the checkpoint and no binding.
        // A Fresh with no checkpoint, or an Orphaned with a binding, would be a half-applied step.
        withStore { store =>
          ZIO
            .foreach(0 until 300) { i =>
              val run = RunId(s"b-commit-race-$i")
              for
                raced <- store.commit(checkpoint(run, "n")).zipPar(store.bindRun(run, b("fp")))
                bound <- store.runBinding(run)
                checkpoints <- store.list(run)
              yield checkpoints.size == 1 && (
                (raced == Binding.Fresh && bound == Some(b("fp"))) ||
                  (raced == Binding.Orphaned && bound.isEmpty)
              )
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test(
        "delete racing bindRun is wholly before or wholly after, never half-applied: 3000 races"
      ) {
        // Start: a bound run with a checkpoint and an attempt. Then delete races a bind of a new offer.
        //  - bind first:  it finds Existing("old"), and delete then leaves nothing.
        //  - delete first: bind finds a run that is gone, Fresh, leaving only the new binding.
        // Anything else (Orphaned, a surviving checkpoint, a binding that does not match) is a
        // half-applied delete. This test is a tripwire, not the evidence for the lock: with the lock
        // removed from `PostgresStore` it failed in 3 of 5 runs, so it can miss a missing lock. The
        // evidence is a separate measurement against real Postgres, outside the suite: without the
        // lock 5 of 4000 races went wrong (about 1 in 800), and with it 0 of 20000 did.
        withStore { store =>
          ZIO
            .foreach(0 until 3000) { i =>
              val run = RunId(s"b-race-$i")
              for
                _ <- store.bindRun(run, b("old"))
                _ <- store.commit(checkpoint(run, "n"))
                _ <- store.recordAttempt(attemptRecord(run))
                raced <- store.delete(run).zipPar(store.bindRun(run, b("new")))
                bound <- store.runBinding(run)
                checkpoints <- store.list(run)
                attempts <- store.listAttempts(run)
                result = raced
                consistent =
                  checkpoints.isEmpty && attempts.isEmpty && (
                    (result == Binding.Existing(b("old")) && bound.isEmpty) ||
                      (result == Binding.Fresh && bound == Some(b("new")))
                  )
              yield consistent
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ),
    suite("rebindRun")(
      test(
        "the expected binding becomes the replacement, with an audit row, and checkpoints are untouched"
      ) {
        val run = RunId("rb-ok")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            _ <- store.commit(checkpoint(run, "n"))
            before <- store.list(run)
            result <- store.rebindRun(run, b("fp-a"), b("fp-b"), Some("added a node"), t1)
            bound <- store.runBinding(run)
            history <- store.rebindHistory(run)
            after <- store.list(run)
          yield assertTrue(
            result == Rebind.Rebound,
            bound == Some(b("fp-b")),
            history == Chunk(
              RebindRecord(
                run,
                RebindKind.Rebind,
                Some(b("fp-a")),
                b("fp-b"),
                Some("added a node"),
                t1
              )
            ),
            after == before
          )
        }
      },
      test(
        "a replacement that differs only by version, and one that differs only by text, are both recorded whole"
      ) {
        val (r1, r2) = (RunId("rb-version-only"), RunId("rb-text-only"))
        withStore { store =>
          for
            _ <- store.bindRun(r1, bv("fp-a", "claims", "3"))
            _ <- store.rebindRun(r1, bv("fp-a", "claims", "3"), bv("fp-a", "claims", "4"), None, t1)
            _ <- store.bindRun(r2, bv("fp-a", "claims", "3"))
            _ <- store.rebindRun(r2, bv("fp-a", "claims", "3"), bv("fp-b", "claims", "3"), None, t1)
            h1 <- store.rebindHistory(r1)
            h2 <- store.rebindHistory(r2)
            b1 <- store.runBinding(r1)
            b2 <- store.runBinding(r2)
          yield assertTrue(
            h1.map(r => (r.old, r.replacement)) ==
              Chunk((Some(bv("fp-a", "claims", "3")), bv("fp-a", "claims", "4"))),
            h2.map(r => (r.old, r.replacement)) ==
              Chunk((Some(bv("fp-a", "claims", "3")), bv("fp-b", "claims", "3"))),
            b1 == Some(bv("fp-a", "claims", "4")),
            b2 == Some(bv("fp-b", "claims", "3"))
          )
        }
      },
      test("two rebinds in turn leave two audit rows, oldest first") {
        val run = RunId("rb-two")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            _ <- store.rebindRun(run, b("fp-a"), b("fp-b"), None, t0)
            _ <- store.rebindRun(run, b("fp-b"), b("fp-c"), Some("again"), t1)
            history <- store.rebindHistory(run)
          yield assertTrue(
            history.map(r => (r.old, r.replacement, r.at)) ==
              Chunk((Some(b("fp-a")), b("fp-b"), t0), (Some(b("fp-b")), b("fp-c"), t1))
          )
        }
      },
      test(
        "a stale expectation changes nothing and records nothing: binding and audit are as they were"
      ) {
        val run = RunId("rb-stale")
        withStore { store =>
          for
            _ <- store.bindRun(run, bv("fp-a", "claims", "3"))
            _ <- store.rebindRun(
              run,
              bv("fp-a", "claims", "3"),
              bv("fp-b", "claims", "3"),
              None,
              t0
            )
            bindingBefore <- store.runBinding(run)
            historyBefore <- store.rebindHistory(run)
            wrongText <- store.rebindRun(run, bv("fp-a", "claims", "3"), b("fp-x"), None, t1)
            noVersion <- store.rebindRun(run, b("fp-b"), b("fp-x"), None, t1)
            wrongVersion <- store.rebindRun(run, bv("fp-b", "claims", "9"), b("fp-x"), None, t1)
            bindingAfter <- store.runBinding(run)
            historyAfter <- store.rebindHistory(run)
          yield assertTrue(
            wrongText == Rebind.Stale(Some(bv("fp-b", "claims", "3"))),
            noVersion == Rebind.Stale(Some(bv("fp-b", "claims", "3"))),
            wrongVersion == Rebind.Stale(Some(bv("fp-b", "claims", "3"))),
            bindingAfter == bindingBefore,
            historyAfter == historyBefore
          )
        }
      },
      test("rebinding a run that is not bound is Stale(None) and records nothing") {
        val run = RunId("rb-unbound")
        withStore { store =>
          for
            result <- store.rebindRun(run, b("fp-a"), b("fp-b"), None, t1)
            bound <- store.runBinding(run)
            history <- store.rebindHistory(run)
          yield assertTrue(result == Rebind.Stale(None), bound.isEmpty, history.isEmpty)
        }
      },
      test("delete leaves the audit rows, though it removes the binding and the checkpoints") {
        val run = RunId("rb-delete")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            _ <- store.commit(checkpoint(run, "n"))
            _ <- store.rebindRun(run, b("fp-a"), b("fp-b"), None, t1)
            _ <- store.delete(run)
            bound <- store.runBinding(run)
            checkpoints <- store.list(run)
            history <- store.rebindHistory(run)
          yield assertTrue(bound.isEmpty, checkpoints.isEmpty, history.size == 1)
        }
      },
      test(
        "rebind racing delete: rebind then delete leaves one audit row, delete then rebind leaves none"
      ) {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"rb-race-delete-$i")
              for
                _ <- store.bindRun(run, b("a"))
                _ <- store.commit(checkpoint(run, "n"))
                raced <- store.rebindRun(run, b("a"), b("b"), None, t1).zipPar(store.delete(run))
                bound <- store.runBinding(run)
                checkpoints <- store.list(run)
                history <- store.rebindHistory(run)
              yield bound.isEmpty && checkpoints.isEmpty && (
                (raced == Rebind.Rebound && history.size == 1) ||
                  (raced == Rebind.Stale(None) && history.isEmpty)
              )
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test(
        "two rebinds from the same expectation: exactly one wins, the other sees its binding, one audit row"
      ) {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"rb-race-two-$i")
              for
                _ <- store.bindRun(run, b("a"))
                raced <- store
                  .rebindRun(run, b("a"), b("b"), None, t1)
                  .zipPar(store.rebindRun(run, b("a"), b("c"), None, t1))
                bound <- store.runBinding(run)
                history <- store.rebindHistory(run)
              yield
                val (first, second) = raced
                val oneWins =
                  (first == Rebind.Rebound && second == Rebind.Stale(Some(b("b"))) && bound == Some(
                    b("b")
                  )) ||
                    (second == Rebind.Rebound && first == Rebind
                      .Stale(Some(b("c"))) && bound == Some(b("c")))
                oneWins && history.size == 1 && Some(history.head.replacement) == bound
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test("rebind racing a bind: the bind sees the old or the new binding, never anything else") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"rb-race-bind-$i")
              for
                _ <- store.bindRun(run, b("a"))
                raced <- store
                  .rebindRun(run, b("a"), b("b"), None, t1)
                  .zipPar(store.bindRun(run, b("c")))
                bound <- store.runBinding(run)
                history <- store.rebindHistory(run)
              yield
                val (rebind, bind) = raced
                rebind == Rebind.Rebound &&
                (bind == Binding.Existing(b("a")) || bind == Binding.Existing(b("b"))) &&
                bound == Some(b("b")) && history.size == 1
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ),
    suite("adoptOrphan")(
      test(
        "an orphaned run is bound, with a required reason on an audit row, and checkpoints are untouched"
      ) {
        val run = RunId("ad-ok")
        withStore { store =>
          for
            _ <- store.commit(checkpoint(run, "n"))
            before <- store.list(run)
            result <- store.adoptOrphan(run, b("fp-a"), "binding row lost in a restore", t1)
            bound <- store.runBinding(run)
            history <- store.rebindHistory(run)
            after <- store.list(run)
            again <- store.bindRun(run, b("fp-z"))
          yield assertTrue(
            result == Adoption.Adopted,
            bound == Some(b("fp-a")),
            history == Chunk(
              RebindRecord(
                run,
                RebindKind.Adopt,
                None,
                b("fp-a"),
                Some("binding row lost in a restore"),
                t1
              )
            ),
            after == before,
            again == Binding.Existing(b("fp-a"))
          )
        }
      },
      test("an orphan with only an attempt record can be adopted too") {
        val run = RunId("ad-attempt")
        withStore { store =>
          for
            _ <- store.recordAttempt(attemptRecord(run))
            result <- store.adoptOrphan(run, b("fp-a"), "reason", t1)
          yield assertTrue(result == Adoption.Adopted)
        }
      },
      test("an empty run is not an orphan: refused, and nothing is written") {
        val run = RunId("ad-empty")
        withStore { store =>
          for
            result <- store.adoptOrphan(run, b("fp-a"), "reason", t1)
            bound <- store.runBinding(run)
            history <- store.rebindHistory(run)
          yield assertTrue(result == Adoption.NotOrphaned(None), bound.isEmpty, history.isEmpty)
        }
      },
      test("a bound run is not an orphan: refused, binding and audit unchanged") {
        val run = RunId("ad-bound")
        withStore { store =>
          for
            _ <- store.bindRun(run, b("fp-a"))
            _ <- store.commit(checkpoint(run, "n"))
            result <- store.adoptOrphan(run, b("fp-b"), "reason", t1)
            bound <- store.runBinding(run)
            history <- store.rebindHistory(run)
          yield assertTrue(
            result == Adoption.NotOrphaned(Some(b("fp-a"))),
            bound == Some(b("fp-a")),
            history.isEmpty
          )
        }
      },
      test("adopting racing a bind: the bind is refused as Orphaned or sees the adoption") {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"ad-race-bind-$i")
              for
                _ <- store.commit(checkpoint(run, "n"))
                raced <- store
                  .adoptOrphan(run, b("b"), "reason", t1)
                  .zipPar(store.bindRun(run, b("c")))
                bound <- store.runBinding(run)
                history <- store.rebindHistory(run)
              yield
                val (adopt, bind) = raced
                adopt == Adoption.Adopted &&
                (bind == Binding.Orphaned || bind == Binding.Existing(b("b"))) &&
                bound == Some(b("b")) && history.size == 1
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      },
      test(
        "adopting racing delete: adopt then delete leaves one audit row, delete then adopt none"
      ) {
        withStore { store =>
          ZIO
            .foreach(0 until Races) { i =>
              val run = RunId(s"ad-race-delete-$i")
              for
                _ <- store.commit(checkpoint(run, "n"))
                raced <- store.adoptOrphan(run, b("b"), "reason", t1).zipPar(store.delete(run))
                bound <- store.runBinding(run)
                checkpoints <- store.list(run)
                history <- store.rebindHistory(run)
              yield bound.isEmpty && checkpoints.isEmpty && (
                (raced == Adoption.Adopted && history.size == 1) ||
                  (raced == Adoption.NotOrphaned(None) && history.isEmpty)
              )
            }
            .map(all => assertTrue(all.forall(identity)))
        }
      }
    ),
    suite("all operations together")(
      test("a mix of every operation over a few runs, from 12 fibers, completes with no error") {
        // 12 fibers, 150 operations each, over 3 runs, drawing from bind, read, rebind, adopt, delete,
        // commit, history, and every gate and lease operation. Every operation takes the same
        // per-run lock at most once and never
        // calls another locked operation, so none should wait on another it holds. A deadlock would
        // surface as a store error (Postgres aborts one side) or as the timeout. `AlreadyCommitted`
        // is the one expected error: two fibers committing the same key.
        val runs = Vector(RunId("mix-0"), RunId("mix-1"), RunId("mix-2"))
        withStore { store =>
          def operation: UIO[Option[StoreError]] =
            for
              r <- Random.nextIntBounded(runs.size)
              kind <- Random.nextIntBounded(15)
              t <- Random.nextIntBounded(4)
              run = runs(r)
              result <- (kind match
                case 0 => store.bindRun(run, b(s"t$t")).unit
                case 1 => store.runBinding(run).unit
                case 2 => store.rebindRun(run, b(s"t$t"), b(s"t${(t + 1) % 4}"), None, t1).unit
                case 3 => store.adoptOrphan(run, b(s"t$t"), "mix", t1).unit
                case 4 => store.delete(run)
                case 5 =>
                  store.commit(checkpoint(run, s"n$t")).catchSome {
                    case _: StoreError.AlreadyCommitted => ZIO.unit
                  }
                case 6 => store.rebindHistory(run).unit
                case 7 =>
                  store.evaluateGate(run, NodeId(s"g$t"), Attempt.first, t % 2 == 0, t1).unit
                case 8 =>
                  store
                    .decideGate(run, NodeId(s"g$t"), Attempt.first, Decision.Grant, "mix", None, t1)
                    .unit
                case 9 => store.pendingGates(run).unit
                case 10 => store.gateDecisions(run).unit
                case 11 => store.claimRun(run, s"pod-$t", 1.second).unit
                case 12 => store.renewRun(run, t.toLong, 1.second).unit
                case 13 => store.releaseRun(run, t.toLong)
                case _ => store.gateState(run, NodeId(s"g$t"), Attempt.first).unit
              ).either
            yield result.left.toOption
          ZIO
            .foreachPar(0 until 12)(_ => ZIO.foreach(0 until 150)(_ => operation))
            .map(all => assertTrue(all.flatten.flatten.isEmpty, all.map(_.size).sum == 1800))
        }
      } @@ TestAspect.timeout(2.minutes)
    )
  )
