package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * A verdict's checkpoint key must never equal an ordinary node's. These graphs name an inner or
 * body node `judge`, `accept` or `~judge`. Verdicts used to be stored at `<verifyId>/judge` and
 * `<loopId>/accept`, the same string an inner or body node with that name got from `Path.qualify`:
 * the node's committed value was read back as the verdict and the judge never ran (CLAUDE.md
 * invariant #5: there must be no path to success that skips a `Verify`). The first three tests
 * failed against that code, with `Right(true)` and zero judge calls, a `DecodeFailed`, and
 * `Right(true)` and zero accept calls; the fourth pins the `~` boundary of the fixed encoding. No
 * slash in any id is needed. No network calls - invariant #4.
 */
object KeyCollisionSpec extends ZIOSpecDefault:

  private given boolSchema: Schema[Boolean] = Schema.primitive[Boolean]
  private given intSchema: Schema[Int] = Schema.primitive[Int]

  private def judgeThat(verdict: Boolean, calls: Ref[Int]) =
    new Node.Verify.Judge[Any, Nothing, Boolean]:
      def check(output: Boolean): UIO[Boolean] = calls.update(_ + 1).as(verdict)

  def spec = suite("verdict keys cannot collide with node keys")(
    test("a Verify whose inner node is named `judge` and returns a Boolean still runs its judge") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        inner = Node.Effect[Any, Nothing, Int, Boolean](
          NodeId("judge"),
          _ => ZIO.succeed(true),
          boolSchema
        )
        graph = Node.Verify(NodeId("v"), inner, judgeThat(verdict = false, calls))
        result <- Interpreter
          .run(graph, 0, RunId("r"))
          .provideEnvironment(ZEnvironment(store))
          .either
        judgeCalls <- calls.get
      yield assertTrue(
        // the judge says no, so a correct run fails closed; and it must actually have run
        result.left.exists {
          case GraphError.VerificationFailed(id, _) => id == NodeId("v")
          case _ => false
        },
        judgeCalls == 1
      )
    },
    test("a Verify whose inner node is named `judge` and returns an Int is not a decode failure") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        inner = Node.Effect[Any, Nothing, Int, Int](NodeId("judge"), _ => ZIO.succeed(5), intSchema)
        judge = new Node.Verify.Judge[Any, Nothing, Int]:
          def check(output: Int): UIO[Boolean] = calls.update(_ + 1).as(true)
        graph = Node.Verify(NodeId("v"), inner, judge)
        result <- Interpreter
          .run(graph, 0, RunId("r"))
          .provideEnvironment(ZEnvironment(store))
          .either
        judgeCalls <- calls.get
      yield assertTrue(result == Right(5), judgeCalls == 1)
    },
    test("a Loop whose body is named `accept` and returns a Boolean still runs its accept") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Boolean](
          NodeId("accept"),
          _ => ZIO.succeed(true),
          boolSchema
        )
        graph = Node.Loop[Any, Nothing, Int, Boolean](
          NodeId("l"),
          body,
          (_: Boolean) => calls.update(_ + 1).as(false),
          max = 2
        )
        result <- Interpreter
          .run(graph, 0, RunId("r"))
          .provideEnvironment(ZEnvironment(store))
          .either
        acceptCalls <- calls.get
      yield assertTrue(
        // accept always says no: a correct run exhausts its two attempts, calling accept each time
        result.left.exists {
          case GraphError.Exhausted(id, attempts) => id == NodeId("l") && attempts == 2
          case _ => false
        },
        acceptCalls == 2
      )
    },
    test("a Verify whose inner node is named `~judge` is not mistaken for the verdict either") {
      for
        calls <- Ref.make(0)
        store <- InMemoryStore.make
        inner = Node.Effect[Any, Nothing, Int, Boolean](
          NodeId("~judge"),
          _ => ZIO.succeed(true),
          boolSchema
        )
        graph = Node.Verify(NodeId("v"), inner, judgeThat(verdict = false, calls))
        result <- Interpreter
          .run(graph, 0, RunId("r"))
          .provideEnvironment(ZEnvironment(store))
          .either
        judgeCalls <- calls.get
      yield assertTrue(
        result.left.exists {
          case GraphError.VerificationFailed(id, _) => id == NodeId("v")
          case _ => false
        },
        judgeCalls == 1
      )
    }
  )
