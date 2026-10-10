package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * `resume` decides and runs again. A decision made the same way before is a retried request and
 * proceeds; the opposite decision, a missing gate or an unbound run runs nothing.
 */
object ResumeSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private type Graph = Node[Any, String, Int, Int]
  private val runId = RunId("resume")

  private def counted(id: String, calls: Ref[Int]): Graph =
    Node.Effect[Any, String, Int, Int](NodeId(id), i => calls.update(_ + 1).as(i + 1), intSchema)

  private def gated(id: String, inner: Graph): Graph = Node.Gate(NodeId(id), inner, _ => true)

  private def graph(before: Ref[Int], after: Ref[Int]): Graph =
    Node.Seq(NodeId("s"), gated("g", counted("pre", before)), counted("post", after))

  private def firstGate(store: CheckpointStore, g: Graph): IO[GraphError[String], PendingGate] =
    Interpreter.runOrSuspend(g, 1, runId).provideEnvironment(ZEnvironment(store)).flatMap {
      case Left(suspended) => ZIO.succeed(suspended.pending.head)
      case Right(_) => ZIO.dieMessage("expected the run to hold")
    }

  private def resume(
      store: CheckpointStore,
      g: Graph,
      gate: PendingGate,
      decision: Decision,
      by: String = "ana"
  ) =
    Interpreter
      .resume(g, 1, runId, gate, decision, by, None)
      .provideEnvironment(ZEnvironment(store))

  def spec = suite("resume")(
    test("a grant decides the gate and runs the rest, once") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        resumed <- resume(store, g, gate, Decision.Grant)
        pre <- before.get
        post <- after.get
      yield assertTrue(resumed == Resumed.Ran(Right(3)), pre == 1, post == 1)
    },
    test("a denial decides the gate and the run fails with ApprovalDenied, running nothing after") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        result <- resume(store, g, gate, Decision.Deny, by = "bo")
        post <- after.get
      yield assertTrue(
        // after a recorded denial the run's failure is a value, so it cannot read as a refusal
        result == Resumed.DecidedButFailed(GraphError.ApprovalDenied(NodeId("g"), "bo", None)),
        post == 0
      )
    },
    test("a crash between the decision and the run leaves a decided gate that a retry resumes") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        // the decision is recorded, then the process dies before it can run
        decided <- GateDecisions
          .decide(runId, gate, Decision.Grant, "ana", None)
          .provideEnvironment(ZEnvironment(store))
        ranBefore <- after.get
        retried <- resume(store, g, gate, Decision.Grant)
        post <- after.get
      yield assertTrue(
        decided == DecideResult.Decided,
        ranBefore == 0,
        retried == Resumed.Ran(Right(3)),
        post == 1
      )
    },
    test("a retry by someone else, the same decision, proceeds; the audit shows only the first") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        _ <- resume(store, g, gate, Decision.Grant, by = "ana")
        again <- resume(store, g, gate, Decision.Grant, by = "bo")
        audit <- store.gateDecisions(runId)
        post <- after.get
      yield assertTrue(
        again == Resumed.Ran(Right(3)),
        audit.map(_.decidedBy) == Chunk("ana"),
        // replayed, not run again
        post == 1
      )
    },
    test("the opposite decision to one already made runs nothing") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        _ <- GateDecisions
          .decide(runId, gate, Decision.Grant, "ana", None)
          .provideEnvironment(ZEnvironment(store))
        opposite <- resume(store, g, gate, Decision.Deny, by = "bo")
        post <- after.get
        state <- store.gateState(runId, gate.key, gate.attempt)
      yield opposite match
        case Resumed.NotApplied(DecideResult.AlreadyDecided(current)) =>
          assertTrue(
            current.status == GateStatus.Granted,
            post == 0,
            state.map(_.status) == Some(GateStatus.Granted)
          )
        case other => assertNever(s"expected NotApplied(AlreadyDecided), got $other")
    },
    test("a position that is not a gate, and an unbound run, run nothing") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        notAGate <- resume(store, g, gate.copy(segments = List("s#1", "post")), Decision.Grant)
        fresh <- InMemoryStore.make
        unbound <- Interpreter
          .resume(g, 1, runId, gate, Decision.Grant, "ana", None)
          .provideEnvironment(ZEnvironment(fresh))
        post <- after.get
      yield assertTrue(
        notAGate == Resumed.NotApplied(DecideResult.NotAGate),
        unbound == Resumed.NotApplied(DecideResult.RunNotBound),
        post == 0
      )
    },
    test("a resume that finds the lease held records the decision and says so as a value") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        // another process, still running the first resume, holds the lease
        taken <- store.claimRun(runId, "first-resume", 60.seconds)
        busy <- resume(store, g, gate, Decision.Grant)
        state <- store.gateState(runId, gate.key, gate.attempt)
        ranMeanwhile <- after.get
        _ <- store.releaseRun(
          runId,
          taken match
            case Claim.Acquired(t) => t
            case _ => -1L
        )
        retried <- resume(store, g, gate, Decision.Grant)
      yield busy match
        case Resumed.DecidedButBusy(holder, _, partly) =>
          assertTrue(
            holder == "first-resume",
            // the lease was already held at the claim: nothing ran
            !partly,
            state.map(_.status) == Some(GateStatus.Granted),
            ranMeanwhile == 0,
            // the retry of the same call proceeds: the decision stands
            retried == Resumed.Ran(Right(3))
          )
        case other => assertNever(s"expected DecidedButBusy, got $other")
    },
    test("a resume that loses its lease to a takeover mid-run says it may have partly run") {
      for
        store <- ControlledStore.make(fallback = Renew.LostTo("pod-x"))
        before <- Ref.make(0)
        started <- Promise.make[Nothing, Unit]
        never <- Promise.make[Nothing, Unit]
        interrupted <- Ref.make(false)
        post = Node.Effect[Any, String, Int, Int](
          NodeId("post"),
          i => (started.succeed(()) *> never.await.as(i)).onInterrupt(interrupted.set(true)),
          intSchema
        )
        g: Graph = Node.Seq(NodeId("s"), gated("g", counted("pre", before)), post)
        gate <- firstGate(store, g)
        fiber <- resume(store, g, gate, Decision.Grant).fork
        // the run is past the gate and inside `post` when its heartbeat learns of the takeover
        _ <- started.await
        _ <- TestClock.adjust(10.seconds)
        _ <- ZIO.yieldNow.repeatN(40)
        result <- fiber.join
        wasInterrupted <- interrupted.get
        state <- store.gateState(runId, gate.key, gate.attempt)
      yield result match
        case Resumed.DecidedButBusy(holder, _, partly) =>
          assertTrue(
            holder == "pod-x",
            // `post` had started: this is not "nothing ran"
            partly,
            wasInterrupted,
            state.map(_.status) == Some(GateStatus.Granted)
          )
        case other => assertNever(s"expected DecidedButBusy, got $other")
    },
    test("a failure after the decision is recorded comes back as a value, and the decision stands") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        failing = Node.Effect[Any, String, Int, Int](
          NodeId("post"),
          _ => ZIO.fail("boom"),
          intSchema
        )
        g: Graph = Node.Seq(NodeId("s"), gated("g", counted("pre", before)), failing)
        gate <- firstGate(store, g)
        result <- resume(store, g, gate, Decision.Grant)
        state <- store.gateState(runId, gate.key, gate.attempt)
        // the same call again proceeds from the checkpoints and fails the same way
        again <- resume(store, g, gate, Decision.Grant)
        pre <- before.get
      yield assertTrue(
        result == Resumed.DecidedButFailed(GraphError.NodeFailed(NodeId("post"), "boom")),
        state.map(_.status) == Some(GateStatus.Granted),
        again == result,
        pre == 1
      )
    },
    test(
      "a failure of the decision step itself stays in the error channel: it may not be recorded"
    ) {
      for
        store <- ControlledStore.make()
        before <- Ref.make(0)
        after <- Ref.make(0)
        g = graph(before, after)
        gate <- firstGate(store, g)
        _ <- store.failDecide.set(true)
        failed <- resume(store, g, gate, Decision.Grant).either
        state <- store.gateState(runId, gate.key, gate.attempt)
        // a retry of the same call, once the store is back, decides and runs
        _ <- store.failDecide.set(false)
        retried <- resume(store, g, gate, Decision.Grant)
        post <- after.get
      yield assertTrue(
        failed.left.exists {
          case GraphError.StoreFailed(_, _: StoreError.Backend) => true
          case _ => false
        },
        // here it was not recorded; the channel does not say which, only that it may not be
        state.map(_.status) == Some(GateStatus.Pending),
        retried == Resumed.Ran(Right(3)),
        post == 1
      )
    },
    test("after the grant the run can hold again at the next gate") {
      for
        store <- InMemoryStore.make
        before <- Ref.make(0)
        after <- Ref.make(0)
        second <- Ref.make(0)
        g: Graph = Node.Seq(
          NodeId("s"),
          gated("g", counted("pre", before)),
          gated("h", counted("post", after))
        )
        gate <- firstGate(store, g)
        resumed <- resume(store, g, gate, Decision.Grant)
      yield resumed match
        case Resumed.Ran(Left(suspended)) =>
          assertTrue(
            suspended.pending.size == 1,
            suspended.pending.head.segments == List("s#1", "h")
          )
        case other => assertNever(s"expected a hold at the second gate, got $other")
    }
  )
