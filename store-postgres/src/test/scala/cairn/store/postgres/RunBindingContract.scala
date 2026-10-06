package cairn.store.postgres

import cairn.*
import zio.schema.Schema
import zio.test.*
import zio.{test as _, *}

import java.time.Instant

/**
 * What every [[CheckpointStore]] must do about run bindings, written once against the trait, like
 * `CheckpointStoreContract`. `InMemoryContractSpec` runs it against `InMemoryStore`; the Postgres
 * side runs it under testcontainers once that store implements `bindRun`.
 *
 * `bindRun` is one atomic decision: of several concurrent binds of a fresh run exactly one sees
 * `Fresh`, the rest see the winner's text, and the first text is never overwritten. `delete` is one
 * atomic step too, so a `bindRun` racing it is wholly before or wholly after. Each test uses its
 * own `RunId`. No network calls - CLAUDE.md invariant #4.
 */
object RunBindingContract:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private val t0 = Instant.parse("2026-10-06T10:15:30.123456Z")

  private def checkpoint(runId: RunId, nodeId: String): Checkpoint =
    Checkpoint(runId, NodeId(nodeId), Attempt.first, intSchema.toDynamic(1), None, None, t0)

  private def attemptRecord(runId: RunId): AttemptRecord =
    AttemptRecord(runId, NodeId("n"), Attempt.first, AttemptRecord.Outcome.Failed, None, None, t0)

  private def withStore[A](f: CheckpointStore => ZIO[CheckpointStore, Any, A]) =
    ZIO.serviceWithZIO[CheckpointStore](store => f(store))

  val tests: Spec[CheckpointStore, Any] = suite("run binding contract")(
    test("the first bind of an empty run is Fresh and is what the run is bound to") {
      val run = RunId("b-fresh")
      withStore { store =>
        for
          first <- store.bindRun(run, "fp-a")
          bound <- store.runBinding(run)
        yield assertTrue(first == Binding.Fresh, bound == Some("fp-a"))
      }
    },
    test("binding again with the same text finds it Existing, unchanged") {
      val run = RunId("b-same")
      withStore { store =>
        for
          _ <- store.bindRun(run, "fp-a")
          again <- store.bindRun(run, "fp-a")
          bound <- store.runBinding(run)
        yield assertTrue(again == Binding.Existing("fp-a"), bound == Some("fp-a"))
      }
    },
    test("binding with another text returns the first text and never overwrites it") {
      val run = RunId("b-other")
      withStore { store =>
        for
          _ <- store.bindRun(run, "fp-a")
          other <- store.bindRun(run, "fp-b")
          bound <- store.runBinding(run)
        yield assertTrue(other == Binding.Existing("fp-a"), bound == Some("fp-a"))
      }
    },
    test("a run with a checkpoint and no binding is Orphaned, and nothing is written") {
      val run = RunId("b-orphan-checkpoint")
      withStore { store =>
        for
          _ <- store.commit(checkpoint(run, "n"))
          result <- store.bindRun(run, "fp-a")
          bound <- store.runBinding(run)
        yield assertTrue(result == Binding.Orphaned, bound.isEmpty)
      }
    },
    test("a run with only an attempt record and no binding is Orphaned too") {
      val run = RunId("b-orphan-attempt")
      withStore { store =>
        for
          _ <- store.recordAttempt(attemptRecord(run))
          result <- store.bindRun(run, "fp-a")
          bound <- store.runBinding(run)
        yield assertTrue(result == Binding.Orphaned, bound.isEmpty)
      }
    },
    test("a bound run that has gained checkpoints and attempts is still Existing, not Orphaned") {
      val run = RunId("b-bound-then-work")
      withStore { store =>
        for
          _ <- store.bindRun(run, "fp-a")
          _ <- store.commit(checkpoint(run, "n"))
          _ <- store.recordAttempt(attemptRecord(run))
          again <- store.bindRun(run, "fp-a")
        yield assertTrue(again == Binding.Existing("fp-a"))
      }
    },
    test("bindings are per RunId") {
      val (r1, r2) = (RunId("b-per-run-1"), RunId("b-per-run-2"))
      withStore { store =>
        for
          a <- store.bindRun(r1, "fp-a")
          b <- store.bindRun(r2, "fp-b")
          b1 <- store.runBinding(r1)
          b2 <- store.runBinding(r2)
        yield assertTrue(
          a == Binding.Fresh,
          b == Binding.Fresh,
          b1 == Some("fp-a"),
          b2 == Some("fp-b")
        )
      }
    },
    test(
      "delete removes the binding with the checkpoints and attempts, so the run is Fresh again"
    ) {
      val run = RunId("b-delete")
      withStore { store =>
        for
          _ <- store.bindRun(run, "fp-a")
          _ <- store.commit(checkpoint(run, "n"))
          _ <- store.recordAttempt(attemptRecord(run))
          _ <- store.delete(run)
          bound <- store.runBinding(run)
          checkpoints <- store.list(run)
          attempts <- store.listAttempts(run)
          rebound <- store.bindRun(run, "fp-b")
        yield assertTrue(
          bound.isEmpty,
          checkpoints.isEmpty,
          attempts.isEmpty,
          rebound == Binding.Fresh
        )
      }
    },
    test("8 concurrent binds of different texts: one sees Fresh, the rest see its text") {
      val run = RunId("b-concurrent-different")
      withStore { store =>
        for
          results <- ZIO.foreachPar(0 until 8)(i => store.bindRun(run, s"fp-$i").map(i -> _))
          bound <- store.runBinding(run)
          fresh = results.filter(_._2 == Binding.Fresh)
          winner = fresh.headOption.map(w => s"fp-${w._1}")
        yield assertTrue(
          fresh.size == 1,
          // the loser's answer is the stored text, not the one it offered
          bound == winner,
          results
            .filterNot(_._2 == Binding.Fresh)
            .forall(r => winner.map(Binding.Existing(_)).contains(r._2)),
          results.size == 8
        )
      }
    },
    test("8 concurrent binds of the same text: one sees Fresh, seven see it Existing") {
      val run = RunId("b-concurrent-same")
      withStore { store =>
        for results <- ZIO.foreachPar(0 until 8)(_ => store.bindRun(run, "fp-same"))
        yield assertTrue(
          results.count(_ == Binding.Fresh) == 1,
          results.count(_ == Binding.Existing("fp-same")) == 7
        )
      }
    },
    test("a checkpoint committed while the first bind runs: bind then work, or work then Orphaned") {
      // The bind and the commit overlap. Either order is a valid serialization, and nothing else is:
      //  - bind first:   Fresh, the run ends bound and holding the checkpoint.
      //  - commit first: Orphaned, the run ends holding the checkpoint and no binding.
      // A Fresh with no checkpoint, or an Orphaned with a binding, would be a half-applied step.
      withStore { store =>
        ZIO
          .foreach(0 until 300) { i =>
            val run = RunId(s"b-commit-race-$i")
            for
              raced <- store.commit(checkpoint(run, "n")).zipPar(store.bindRun(run, "fp"))
              bound <- store.runBinding(run)
              checkpoints <- store.list(run)
            yield checkpoints.size == 1 && (
              (raced == Binding.Fresh && bound == Some("fp")) ||
                (raced == Binding.Orphaned && bound.isEmpty)
            )
          }
          .map(all => assertTrue(all.forall(identity)))
      }
    },
    test("delete racing bindRun is wholly before or wholly after, never half-applied: 3000 races") {
      // Start: a bound run with a checkpoint and an attempt. Then delete races a bind of a new text.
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
              _ <- store.bindRun(run, "old")
              _ <- store.commit(checkpoint(run, "n"))
              _ <- store.recordAttempt(attemptRecord(run))
              raced <- store.delete(run).zipPar(store.bindRun(run, "new"))
              bound <- store.runBinding(run)
              checkpoints <- store.list(run)
              attempts <- store.listAttempts(run)
              result = raced
              consistent =
                checkpoints.isEmpty && attempts.isEmpty && (
                  (result == Binding.Existing("old") && bound.isEmpty) ||
                    (result == Binding.Fresh && bound == Some("new"))
                )
            yield consistent
          }
          .map(all => assertTrue(all.forall(identity)))
      }
    }
  )
