package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * `Seq`'s two children now descend a positional `Path` segment, the same scheme `FanOut` already
 * used - this is the fix for the one collision shape `Path`'s doc comment named as still open after
 * Week 4: two children of one `Seq` sharing a literal id. Mirrors `Week4Spec`'s "duplicate branch
 * id" test and `NestedPathSpec`'s nested-composition test, applied to `Seq` instead of `FanOut`.
 *
 * No network calls - CLAUDE.md invariant #4.
 */
object SeqPathSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private def counting(id: String, calls: Ref[Int]): Node.Effect[Any, Nothing, Int, Int] =
    Node.Effect(NodeId(id), i => calls.update(_ + 1).as(i * 2), intSchema)

  def spec = suite("Seq path qualification")(
    test("Seq's left and right children sharing a literal id do not collide") {
      val runId = RunId("seq-collision")
      for
        left <- Ref.make(0)
        right <- Ref.make(0)
        store <- InMemoryStore.make
        node = Node.Seq(NodeId("s"), counting("same", left), counting("same", right))
        first <- Interpreter.run(node, 5, runId).provideEnvironment(ZEnvironment(store))
        second <- Interpreter.run(node, 5, runId).provideEnvironment(ZEnvironment(store))
        leftRuns <- left.get
        rightRuns <- right.get
      yield assertTrue(
        first == 20, // (5*2)*2
        second == 20,
        // Before path qualification, both children shared the bare id "same" as their store key:
        // whichever committed first would have made the second replay its output instead of
        // running - one of these counters would have stayed 0 and the result would have been 10,
        // not 20.
        leftRuns == 1,
        rightRuns == 1
      )
    },
    test(
      "a crash between two Seq siblings sharing a literal id resumes at the second, not a replay of the first"
    ) {
      val runId = RunId("seq-collision-crash")
      for
        left <- Ref.make(0)
        right <- Ref.make(0)
        shouldFail <- Ref.make(true)
        store <- InMemoryStore.make
        leftNode = Node.Effect[Any, String, Int, Int](
          NodeId("same"),
          i => left.update(_ + 1).as(i + 1),
          intSchema
        )
        rightNode = Node.Effect[Any, String, Int, Int](
          NodeId("same"),
          i =>
            right.update(_ + 1) *>
              shouldFail.get.flatMap(f => if f then ZIO.fail("boom") else ZIO.succeed(i * 10)),
          intSchema
        )
        node = Node.Seq(NodeId("s"), leftNode, rightNode)
        crashed <- Interpreter.run(node, 5, runId).provideEnvironment(ZEnvironment(store)).either
        _ <- shouldFail.set(false)
        resumed <- Interpreter.run(node, 5, runId).provideEnvironment(ZEnvironment(store))
        leftRuns <- left.get
        rightRuns <- right.get
      yield assertTrue(
        crashed.isLeft,
        resumed == 60, // (5+1)*10
        leftRuns == 1, // committed before the crash; replayed on resume, not re-run
        rightRuns == 2 // never committed; genuinely retried, not served left's checkpoint
      )
    },
    // This tree does NOT independently require Seq's own fix - every position sharing the literal
    // id "x" also sits under a FanOut/Loop/Verify ancestor that already adds its own qualifying
    // segment, so no two positions land on the exact same key even with Seq's fix reverted (checked:
    // mutating runSeq back to not descend leaves this test passing, unlike the two above it). Its
    // job is proving composition, not proving Seq's fix is load-bearing - the first two tests do that.
    test(
      "a stress tree of Seq, FanOut, Loop and Verify, every node sharing one literal id, replays every position independently on a second run"
    ) {
      val runId = RunId("seq-stress")
      val id = "x"
      def leaf(calls: Ref[Int]): Node.Effect[Any, Nothing, Int, Int] =
        Node.Effect(NodeId(id), i => calls.update(_ + 1).as(i + 1), intSchema)
      def verified(calls: Ref[Int], judgeCalls: Ref[Int]): Node.Verify[Any, Nothing, Int, Int] =
        val judge = new Node.Verify.Judge[Any, Nothing, Int]:
          def check(output: Int): UIO[Boolean] = judgeCalls.update(_ + 1).as(true)
        Node.Verify(NodeId(id), leaf(calls), judge)
      def looped(calls: Ref[Int], acceptCalls: Ref[Int]): Node.Loop[Any, Nothing, Int, Int] =
        val body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
          NodeId(id),
          { case (i, _) => calls.update(_ + 1).as(i + 1) },
          intSchema
        )
        Node.Loop(NodeId(id), body, (_: Int) => acceptCalls.update(_ + 1).as(true), max = 3)

      for
        seqLeftCalls <- Ref.make(0)
        fanACalls <- Ref.make(0)
        fanBCalls <- Ref.make(0)
        fanBJudgeCalls <- Ref.make(0)
        loopBodyCalls <- Ref.make(0)
        loopAcceptCalls <- Ref.make(0)
        store <- InMemoryStore.make

        // Seq(id="x") . [ left = FanOut(id="x") . [ leaf(id="x"), Verify(id="x")(leaf(id="x")) ],
        //                 right = Loop(id="x") ]
        fanOut = Node.FanOut[Any, Nothing, Int, Int](
          NodeId(id),
          NonEmptyChunk(leaf(fanACalls), verified(fanBCalls, fanBJudgeCalls)),
          rs => rs.map(_.asInstanceOf[Int]).sum
        )
        node = Node.Seq(
          NodeId(id),
          Node.Seq(NodeId(id), leaf(seqLeftCalls), fanOut),
          looped(loopBodyCalls, loopAcceptCalls)
        )

        first <- Interpreter.run(node, 1, runId).provideEnvironment(ZEnvironment(store))
        second <- Interpreter.run(node, 1, runId).provideEnvironment(ZEnvironment(store))

        allCalls <- ZIO.collectAll(
          List(seqLeftCalls, fanACalls, fanBCalls, fanBJudgeCalls, loopBodyCalls, loopAcceptCalls)
            .map(_.get)
        )
      yield assertTrue(
        first == second,
        // every position ran exactly once across both Interpreter.run calls: the second run
        // replayed every checkpoint rather than colliding with a sibling's or re-running.
        allCalls == List(1, 1, 1, 1, 1, 1)
      )
    }
  )
