package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * `Path.walk` and the interpreter must agree on every node's position. The expected keys are
 * computed from `Path.walk` through the same encoder (`qualify`, `verdictKey`); the actual keys are
 * what a real run committed. A second spelling of a segment, in either place, makes these differ.
 * The graph fingerprint is built on `Path.walk`, so this is what stops its positions drifting from
 * the keys the store actually holds.
 */
object PositionDriftSpec extends ZIOSpecDefault:

  private given Schema[Int] = Schema.primitive[Int]

  private def leaf(id: String): Node.Effect[Any, Nothing, Int, Int] =
    Node.Effect(NodeId(id), i => ZIO.succeed(i + 1), summon[Schema[Int]])

  private def accepting(id: String): Node.Verify[Any, Nothing, Int, Int] =
    val judge = new Node.Verify.Judge[Any, Nothing, Int]:
      def check(output: Int): UIO[Boolean] = ZIO.succeed(true)
    Node.Verify(NodeId(id), leaf(id), judge)

  private def looping(id: String): Node.Loop[Any, Nothing, Int, Int] =
    val body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
      NodeId(id),
      { case (i, _) => ZIO.succeed(i + 1) },
      summon[Schema[Int]]
    )
    Node.Loop(NodeId(id), body, (_: Int) => ZIO.succeed(true), max = 3)

  /** The keys a run of `graph` should commit, derived from `Path.walk` alone. */
  private def expectedKeys(graph: Node[?, ?, ?, ?]): Chunk[NodeId] =
    Path.walk(graph).flatMap { positioned =>
      val (path, node) = (positioned.path, positioned.node)
      node match
        case _: Node.Effect[?, ?, ?, ?] => Chunk.single(path.qualify(node.id))
        case _: Node.Verify[?, ?, ?, ?] =>
          Chunk.single(path.verdictKey(node.id, Path.Verdict.Judge))
        case _: Node.Loop[?, ?, ?, ?] =>
          Chunk.single(path.verdictKey(node.id, Path.Verdict.Accept))
        case _ => Chunk.empty
    }

  private def committedMatchesWalk(graph: Node[Any, Nothing, Int, Int], run: String) =
    for
      store <- InMemoryStore.make
      _ <- Interpreter.run(graph, 1, RunId(run)).provideEnvironment(ZEnvironment(store))
      committed <- store.list(RunId(run))
      expected = expectedKeys(graph)
    yield assertTrue(
      committed.map(_.nodeId).toSet == expected.toSet,
      committed.size == expected.size,
      expected.toSet.size == expected.size
    )

  private def gated(id: String, inner: Node[Any, Nothing, Int, Int], required: Boolean) =
    Node.Gate[Any, Nothing, Int, Int](NodeId(id), inner, (_: Int) => required)

  /** The gate keys a run of `graph` should evaluate, derived from `Path.walk` alone. */
  private def expectedGateKeys(graph: Node[?, ?, ?, ?]): Chunk[NodeId] =
    Path.walk(graph).collect {
      case p if p.node.isInstanceOf[Node.Gate[?, ?, ?, ?]] =>
        p.path.qualify(p.node.id)
    }

  def spec = suite("walk and interpreter agree on positions")(
    test("a Gate's inner sits under the gate's id, and every gate is evaluated at its walk key") {
      // every node named x, gates not required so the run completes
      val fanOut = Node.FanOut[Any, Nothing, Int, Int](
        NodeId("x"),
        NonEmptyChunk(gated("x", leaf("x"), required = false), leaf("x")),
        rs => rs.map(_.asInstanceOf[Int]).sum
      )
      val graph: Node[Any, Nothing, Int, Int] =
        Node.Seq(NodeId("x"), gated("x", fanOut, required = false), gated("x", leaf("x"), false))
      val run = RunId("drift-gate")
      for
        store <- InMemoryStore.make
        _ <- Interpreter.run(graph, 1, run).provideEnvironment(ZEnvironment(store))
        committed <- store.list(run)
        states <- ZIO.foreach(expectedGateKeys(graph))(key =>
          store.gateState(run, key, Attempt.first)
        )
        expected = expectedKeys(graph)
      yield assertTrue(
        // three gates, three distinct keys, each evaluated where walk says
        expectedGateKeys(graph).toSet.size == 3,
        states.forall(_.isDefined),
        // and the inner nodes committed at the keys walk implies, which include the gate's id
        committed.map(_.nodeId).toSet == expected.toSet,
        committed.size == expected.size
      )
    },
    test("a held gate's segments are the position its line in the fingerprint carries") {
      val inner = gated("g", leaf("n"), required = true)
      val graph: Node[Any, Nothing, Int, Int] =
        Node.Seq(
          NodeId("s"),
          leaf("a"),
          Node.FanOut[Any, Nothing, Int, Int](
            NodeId("f"),
            NonEmptyChunk(leaf("b"), inner),
            rs => rs.map(_.asInstanceOf[Int]).sum
          )
        )
      for
        store <- InMemoryStore.make
        result <- Interpreter
          .runOrSuspend(graph, 1, RunId("drift-fingerprint"))
          .provideEnvironment(ZEnvironment(store))
        text = Fingerprint.of(graph).text
      yield result match
        case Left(suspended) =>
          val segments = suspended.pending.head.segments
          assertTrue(
            segments == List("s#1", "f#1", "g"),
            text.linesIterator.contains(s"${Fingerprint.positionText(segments)}\tgate")
          )
        case Right(_) => assertNever("expected a suspension")
    },
    test("a tree of Seq, FanOut, Loop and Verify where every node is named x") {
      val fanOut = Node.FanOut[Any, Nothing, Int, Int](
        NodeId("x"),
        NonEmptyChunk(leaf("x"), accepting("x")),
        rs => rs.map(_.asInstanceOf[Int]).sum
      )
      committedMatchesWalk(
        Node.Seq(NodeId("x"), Node.Seq(NodeId("x"), leaf("x"), fanOut), looping("x")),
        "drift-x"
      )
    },
    test("a Verify over an inner named `judge` and a Loop over a body named `accept`") {
      val inner = Node.Effect[Any, Nothing, Int, Int](
        NodeId("judge"),
        i => ZIO.succeed(i + 1),
        summon[Schema[Int]]
      )
      val judge = new Node.Verify.Judge[Any, Nothing, Int]:
        def check(output: Int): UIO[Boolean] = ZIO.succeed(true)
      val body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
        NodeId("accept"),
        { case (i, _) => ZIO.succeed(i + 1) },
        summon[Schema[Int]]
      )
      committedMatchesWalk(
        Node.Seq(
          NodeId("s"),
          Node.Verify(NodeId("v"), inner, judge),
          Node.Loop(NodeId("l"), body, (_: Int) => ZIO.succeed(true), max = 2)
        ),
        "drift-names"
      )
    }
  )
