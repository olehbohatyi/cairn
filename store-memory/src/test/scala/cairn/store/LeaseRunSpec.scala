package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * The lease around a gate-bearing run, under a controlled clock: taken after bind, renewed while
 * the run is alive, released however it ends, and enforced by a fence on the holder's own monotonic
 * clock. The default lease is 30 s, renewed every 10 s, with the holder stopping itself at 25 s
 * after the last renewal it knows was confirmed.
 */
object LeaseRunSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private type Graph = Node[Any, String, Int, Int]
  private val runId = RunId("leased")

  /** Lets the forked daemons run after the clock moves. */
  private val settle: UIO[Unit] = ZIO.yieldNow.repeatN(40)

  private def advance(d: Duration): UIO[Unit] = TestClock.adjust(d) *> settle

  /** A node that signals it started, then waits to be released; records being interrupted. */
  private def waiting(
      started: Promise[Nothing, Unit],
      release: Promise[Nothing, Unit],
      interrupted: Ref[Boolean]
  ): Graph =
    Node.Effect[Any, String, Int, Int](
      NodeId("n"),
      i => (started.succeed(()) *> release.await.as(i + 1)).onInterrupt(interrupted.set(true)),
      intSchema
    )

  private def gate(inner: Graph, required: Boolean = false): Graph =
    Node.Gate(NodeId("g"), inner, _ => required)

  private def run(store: CheckpointStore, graph: Graph) =
    Interpreter.runOrSuspend(graph, 1, runId).provideEnvironment(ZEnvironment(store))

  private def stored[A](effect: IO[StoreError, A]): UIO[A] =
    effect.mapError(e => new RuntimeException(e.toString)).orDie

  private def probe(store: CheckpointStore, holder: String = "probe") =
    stored(store.claimRun(runId, holder, 10.seconds))

  private def acquired(c: Claim): Boolean = c.isInstanceOf[Claim.Acquired]
  private def busy(c: Claim): Boolean = c.isInstanceOf[Claim.Busy]

  def spec = suite("the lease around a gate-bearing run")(
    test("held while the run runs, and free once it finishes") {
      for
        store <- ControlledStore.make()
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        during <- probe(store)
        _ <- release.succeed(())
        done <- fiber.join
        after <- probe(store)
      yield assertTrue(busy(during), done == Right(2), acquired(after))
    },
    test("free after the run is held at a gate") {
      for
        store <- ControlledStore.make()
        node = Node.Effect[Any, String, Int, Int](NodeId("n"), i => ZIO.succeed(i), intSchema)
        held <- run(store, gate(node, required = true))
        after <- probe(store)
      yield assertTrue(held.isLeft, acquired(after))
    },
    test("free after the run fails") {
      for
        store <- ControlledStore.make()
        failing = Node.Effect[Any, String, Int, Int](NodeId("n"), _ => ZIO.fail("boom"), intSchema)
        failed <- run(store, gate(failing)).either
        after <- probe(store)
      yield assertTrue(failed == Left(GraphError.NodeFailed(NodeId("n"), "boom")), acquired(after))
    },
    test("free after the run is interrupted") {
      for
        store <- ControlledStore.make()
        started <- Promise.make[Nothing, Unit]
        never <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, never, interrupted))).fork
        _ <- started.await
        _ <- fiber.interrupt
        after <- probe(store)
      yield assertTrue(acquired(after))
    },
    test("a release that hangs is bounded, and the heartbeat was already stopped") {
      for
        store <- ControlledStore.make()
        _ <- store.hangRelease.set(true)
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        // 5 s in: the next tick is at 10 s, inside the release window that is about to open
        _ <- advance(5.seconds)
        _ <- release.succeed(())
        _ <- settle
        stillReleasing <- fiber.poll
        before <- store.renewals.get
        // past the tick, short of the release timeout (10 s): no renewal may be sent now
        _ <- advance(6.seconds)
        during <- store.renewals.get
        _ <- advance(5.seconds)
        done <- fiber.join
      yield assertTrue(stillReleasing.isEmpty, before == during, done == Right(2))
    },
    test("a graph with no gate takes no lease") {
      for
        store <- ControlledStore.make()
        inside <- Ref.make(Option.empty[Claim])
        node = Node.Effect[Any, String, Int, Int](
          NodeId("n"),
          i =>
            stored(store.claimRun(runId, "probe", 10.seconds))
              .flatMap(c => inside.set(Some(c)))
              .as(i),
          intSchema
        )
        _ <- run(store, node)
        probed <- inside.get
        claims <- store.claims.get
      yield assertTrue(probed.exists(acquired), claims == 1)
    },
    test("a gate nested in a FanOut and in a Loop makes the run leased too") {
      for
        store <- ControlledStore.make()
        fanned <- {
          val inner =
            Node.Effect[Any, String, Int, Int](NodeId("n"), i => ZIO.succeed(i), intSchema)
          val fan = Node.FanOut[Any, String, Int, Int](
            NodeId("f"),
            NonEmptyChunk(inner, gate(inner)),
            _ => 0
          )
          run(store, fan)
        }
        afterFan <- store.claims.get
        _ <- store.delete(runId)
        looped <- {
          val body = Node.Effect[Any, String, (Int, Option[Node.Loop.Feedback]), Int](
            NodeId("l"),
            { case (i, _) => ZIO.succeed(i) },
            intSchema
          )
          val loop: Graph = Node.Loop[Any, String, Int, Int](
            NodeId("loop"),
            Node.Gate(NodeId("g"), body, _ => false),
            _ => ZIO.succeed(true),
            max = 2
          )
          run(store, loop)
        }
        afterLoop <- store.claims.get
      yield assertTrue(fanned.isRight, looped.isRight, afterFan == 1, afterLoop == 2)
    },
    test("a graph the run is not bound to is refused before any lease is claimed") {
      for
        store <- ControlledStore.make()
        first <- run(
          store,
          gate(Node.Effect[Any, String, Int, Int](NodeId("a"), i => ZIO.succeed(i), intSchema))
        )
        before <- store.claims.get
        other = gate(
          Node.Effect[Any, String, Int, Int](NodeId("renamed"), i => ZIO.succeed(i), intSchema)
        )
        refused <- run(store, other).either
        after <- store.claims.get
      yield assertTrue(
        first.isRight,
        refused.left.exists {
          case GraphError.StoreFailed(_, _: StoreError.GraphMismatch) => true
          case _ => false
        },
        before == 1,
        after == 1
      )
    },
    test("a run that finds the lease held fails RunBusy and executes nothing") {
      for
        store <- ControlledStore.make()
        _ <- store.claimRun(runId, "other-pod", 10.seconds)
        calls <- Ref.make(0)
        node = Node.Effect[Any, String, Int, Int](
          NodeId("n"),
          i => calls.update(_ + 1).as(i),
          intSchema
        )
        result <- run(store, gate(node)).either
        ran <- calls.get
      yield assertTrue(
        result.left.exists {
          case GraphError.RunBusy(`runId`, "other-pod", _) => true
          case _ => false
        },
        ran == 0
      )
    },
    test("the heartbeat renews, so the lease outlives its first term") {
      for
        store <- ControlledStore.make()
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(10.seconds).repeatN(5)
        renewals <- store.renewals.get
        stillHeld <- probe(store)
        _ <- release.succeed(())
        done <- fiber.join
      yield assertTrue(renewals >= 5, busy(stillHeld), done == Right(2))
    },
    test("a renewal that says Lost to another holder interrupts the run and fails RunBusy") {
      for
        store <- ControlledStore.make(fallback = Renew.LostTo("pod-x"))
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(10.seconds)
        result <- fiber.join.either
        wasInterrupted <- interrupted.get
      yield assertTrue(
        result.left.exists {
          case GraphError.RunBusy(`runId`, "pod-x", _) => true
          case _ => false
        },
        wasInterrupted
      )
    },
    test("a renewal that says Lost with no holder fails LeaseLost, Gone") {
      for
        store <- ControlledStore.make(fallback = Renew.LostNone)
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(10.seconds)
        result <- fiber.join.either
      yield assertTrue(
        result.left.exists {
          case GraphError.StoreFailed(_, StoreError.LeaseLost(`runId`, LeaseLossReason.Gone)) =>
            true
          case _ => false
        }
      )
    },
    test("one failed renewal is tolerated; two in a row stop the run with StoreFailed") {
      for
        tolerant <- ControlledStore.make(script = List(Renew.Fail), fallback = Renew.Normal)
        started1 <- Promise.make[Nothing, Unit]
        release1 <- Promise.make[Nothing, Unit]
        flag1 <- Ref.make(false)
        f1 <- run(tolerant, gate(waiting(started1, release1, flag1))).fork
        _ <- started1.await
        _ <- advance(10.seconds).repeatN(3)
        _ <- release1.succeed(())
        ok <- f1.join
        strict <- ControlledStore.make(fallback = Renew.Fail)
        started2 <- Promise.make[Nothing, Unit]
        release2 <- Promise.make[Nothing, Unit]
        flag2 <- Ref.make(false)
        f2 <- run(strict, gate(waiting(started2, release2, flag2))).fork
        _ <- started2.await
        _ <- advance(10.seconds).repeatN(2)
        stopped <- f2.join.either
        wasInterrupted <- flag2.get
      yield assertTrue(
        ok == Right(2),
        stopped.left.exists {
          case GraphError.StoreFailed(_, _: StoreError.Backend) => true
          case _ => false
        },
        wasInterrupted
      )
    },
    test("a renewal that hangs: the fence stops the run at lease minus margin, with one call sent") {
      for
        store <- ControlledStore.make(fallback = Renew.Hang)
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        // 24 s after the claim: before the fence at 25 s, so the run is still going
        _ <- advance(24.seconds)
        before <- fiber.poll
        stillInterrupted <- interrupted.get
        _ <- advance(2.seconds)
        result <- fiber.join.either
        wasInterrupted <- interrupted.get
        renewals <- store.renewals.get
      yield assertTrue(
        before.isEmpty,
        !stillInterrupted,
        result.left.exists {
          case GraphError
                .StoreFailed(_, StoreError.LeaseLost(`runId`, LeaseLossReason.Unconfirmed)) =>
            true
          case _ => false
        },
        wasInterrupted,
        // the abandoned call is still outstanding, so later ticks were skipped, not stacked
        renewals == 1
      )
    },
    test("the fence counts from when the last confirmed renewal was sent, not when it returned") {
      // tick at 10 s confirmed at once; tick at 20 s sent at 20 s, returns at 29 s; then every
      // renewal hangs. The last confirmed send is 20 s, so the fence is at 45 s; stamping the
      // reply instead (29 s) would put it at 54 s.
      for
        store <- ControlledStore.make(
          script = List(Renew.Normal, Renew.Slow(9.seconds)),
          fallback = Renew.Hang
        )
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(44.seconds)
        before <- fiber.poll
        _ <- advance(2.seconds)
        result <- fiber.join.either
      yield assertTrue(
        before.isEmpty,
        result.left.exists {
          case GraphError
                .StoreFailed(_, StoreError.LeaseLost(`runId`, LeaseLossReason.Unconfirmed)) =>
            true
          case _ => false
        }
      )
    },
    test("a slow renewal does not stretch the tick cadence") {
      // each renewal takes 9 s; ticks stay 10 s apart, so 60 s sees about 5, not about 3
      for
        store <- ControlledStore.make(fallback = Renew.Slow(9.seconds))
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(1.second).repeatN(59)
        renewals <- store.renewals.get
        _ <- release.succeed(())
        done <- fiber.join
      yield assertTrue(renewals >= 5, done == Right(2))
    },
    test("the fence does not fire while renewals are confirmed, however long the run") {
      for
        store <- ControlledStore.make()
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(10.seconds).repeatN(30)
        running <- fiber.poll
        _ <- release.succeed(())
        done <- fiber.join
      yield assertTrue(running.isEmpty, done == Right(2))
    },
    test("no renewal is sent once the run has ended") {
      for
        store <- ControlledStore.make()
        started <- Promise.make[Nothing, Unit]
        release <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        fiber <- run(store, gate(waiting(started, release, interrupted))).fork
        _ <- started.await
        _ <- advance(10.seconds)
        _ <- release.succeed(())
        _ <- fiber.join
        sent <- store.renewals.get
        _ <- advance(60.seconds)
        later <- store.renewals.get
        released <- store.releases.get
      yield assertTrue(sent == later, released == 1)
    }
  ) @@ TestAspect.timeout(20.seconds)
