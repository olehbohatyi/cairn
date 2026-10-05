package cairn

import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * The canonical text is the definition of the format, so its first tests are literals: the two
 * hand-derived examples from the design, character for character. A mismatch is reported at the
 * level of positions only (`Missing`, `Extra`, `Changed`), shown in the segment-array form of the
 * text and not as an encoded store key, and capped at `Fingerprint.MaxShown`. The product-schema
 * example, with its `\u000a` escape, is in `llm` (`FingerprintSchemaSpec`): `core` has no schema
 * derivation on its classpath.
 *
 * The last tests state what the fingerprint cannot see: tuning knobs it deliberately leaves out,
 * and anything inside a closure.
 */
object FingerprintSpec extends ZIOSpecDefault:

  private given intSchema: Schema[Int] = Schema.primitive[Int]
  private given stringSchema: Schema[String] = Schema.primitive[String]

  private def leaf(id: String): Node.Effect[Any, Nothing, Int, Int] =
    Node.Effect(NodeId(id), i => ZIO.succeed(i), intSchema)

  private def textOf(graph: Node[?, ?, ?, ?]): String = Fingerprint.of(graph).text

  private def looping(id: String, max: Int): Node.Loop[Any, Nothing, Int, Int] =
    val body = Node.Effect[Any, Nothing, (Int, Option[Node.Loop.Feedback]), Int](
      NodeId(id),
      { case (i, _) => ZIO.succeed(i) },
      intSchema
    )
    Node.Loop(NodeId(id), body, (_: Int) => ZIO.succeed(true), max)

  private def verified(id: String, timeout: Option[Duration]): Node.Verify[Any, Nothing, Int, Int] =
    val judge = new Node.Verify.Judge[Any, Nothing, Int]:
      def check(output: Int): UIO[Boolean] = ZIO.succeed(true)
    Node.Verify(NodeId(id), leaf(id), judge, timeout)

  private def stressTree: Node[Any, Nothing, Int, Int] =
    Node.Seq(
      NodeId("x"),
      Node.Seq(
        NodeId("x"),
        leaf("x"),
        Node.FanOut[Any, Nothing, Int, Int](
          NodeId("x"),
          NonEmptyChunk(leaf("x"), verified("x", None)),
          rs => rs.length
        )
      ),
      looping("x", max = 3)
    )

  private def fan(id: String, branchIds: Seq[String]): Node.FanOut[Any, Nothing, Int, Int] =
    Node.FanOut(
      NodeId(id),
      NonEmptyChunk(leaf(branchIds.head), branchIds.tail.map(leaf)*),
      rs => rs.length
    )

  def spec = suite("graph fingerprint")(
    suite("the canonical text, as literals")(
      test("a Seq of two Effects") {
        val graph = Node.Seq(NodeId("s"), leaf("flaky"), leaf("quiet"))
        assertTrue(
          textOf(graph) ==
            "cairn-graph-fingerprint 1\n" +
            "[\"s\"]\tseq\n" +
            "[\"s#0\",\"flaky\"]\teffect\t\"int\"\n" +
            "[\"s#1\",\"quiet\"]\teffect\t\"int\"\n"
        )
      },
      test("a tree of Seq, FanOut, Verify and Loop where every node is named x") {
        val graph = stressTree
        assertTrue(
          textOf(graph) ==
            "cairn-graph-fingerprint 1\n" +
            "[\"x\"]\tseq\n" +
            "[\"x#0\",\"x\"]\tseq\n" +
            "[\"x#0\",\"x#0\",\"x\"]\teffect\t\"int\"\n" +
            "[\"x#0\",\"x#1\",\"x\"]\tfanout\n" +
            "[\"x#0\",\"x#1\",\"x#0\",\"x\"]\teffect\t\"int\"\n" +
            "[\"x#0\",\"x#1\",\"x#1\",\"x\"]\tverify\n" +
            "[\"x#0\",\"x#1\",\"x#1\",\"x\",\"x\"]\teffect\t\"int\"\n" +
            "[\"x#1\",\"x\"]\tloop\n" +
            "[\"x#1\",\"x\",\"x\"]\teffect\t\"int\"\n"
        )
      },
      test("an id with a quote, a backslash, a tab, a newline, a NUL and a non-ASCII letter") {
        val graph = Node.Effect[Any, Nothing, Int, String](
          NodeId("a\"b\\c\td\ne\u0000é"),
          _ => ZIO.succeed(""),
          stringSchema
        )
        assertTrue(
          textOf(graph) ==
            "cairn-graph-fingerprint 1\n" +
            "[\"a\\\"b\\\\c\\u0009d\\u000ae\\u0000é\"]\teffect\t\"string\"\n"
        )
      },
      test("a Gate, its inner placed under the gate's own id") {
        val graph = Node.Gate[Any, Nothing, Int, Int](NodeId("g"), leaf("e"), _ => true)
        assertTrue(
          textOf(graph) ==
            "cairn-graph-fingerprint 1\n" +
            "[\"g\"]\tgate\n" +
            "[\"g\",\"e\"]\teffect\t\"int\"\n"
        )
      },
      test("every position in the text is distinct, though every node is named x") {
        val positions = textOf(stressTree).split("\n").toList.drop(1).map(_.takeWhile(_ != '\t'))
        val keys = Path.walk(stressTree).map(p => p.path.qualify(p.node.id).value)
        assertTrue(
          positions.size == 9,
          positions.toSet.size == 9,
          keys.size == 9,
          keys.toSet.size == 9
        )
      },
      test("the same graph twice gives the same text") {
        val graph = Node.Seq(NodeId("s"), leaf("a"), leaf("b"))
        assertTrue(textOf(graph) == textOf(graph))
      }
    ),
    suite("comparing a stored text with the current graph")(
      test("the same graph is Same") {
        val graph = Node.Seq(NodeId("s"), leaf("a"), leaf("b"))
        assertTrue(
          Fingerprint.compare(textOf(graph), Fingerprint.of(graph)) == Fingerprint.Comparison.Same
        )
      },
      test("a node that is gone is Missing, shown as its segment array") {
        val stored = Node.Seq(NodeId("s"), leaf("flaky"), leaf("quiet"))
        val current = Node.Seq(NodeId("s"), leaf("flaky"), leaf("quiet2"))
        assertTrue(
          Fingerprint.compare(textOf(stored), Fingerprint.of(current)) ==
            Fingerprint.Comparison.Different(
              Chunk(
                Fingerprint.Difference.Missing("[\"s#1\",\"quiet\"]"),
                Fingerprint.Difference.Extra("[\"s#1\",\"quiet2\"]")
              ),
              hidden = 0
            )
        )
      },
      test("a node that is new is Extra") {
        val stored = Node.Seq(NodeId("s"), leaf("a"), leaf("b"))
        val current = Node.Seq(NodeId("s"), leaf("a"), Node.Seq(NodeId("b"), leaf("c"), leaf("d")))
        val result = Fingerprint.compare(textOf(stored), Fingerprint.of(current))
        assertTrue(
          result match
            case Fingerprint.Comparison.Different(shown, 0) =>
              shown.contains(Fingerprint.Difference.Extra("[\"s#1\",\"b#0\",\"c\"]")) &&
              shown.contains(Fingerprint.Difference.Extra("[\"s#1\",\"b#1\",\"d\"]"))
            case _ => false
        )
      },
      test("another kind at the same position is reported on `kind` only, then the new children") {
        // The Effect's schema "int" against the Seq's none is a consequence of the kind change and
        // takes no slot of its own. `Changed` comes before `Extra`.
        val stored = leaf("x")
        val current = Node.Seq(NodeId("x"), leaf("a"), leaf("b"))
        assertTrue(
          Fingerprint.compare(textOf(stored), Fingerprint.of(current)) ==
            Fingerprint.Comparison.Different(
              Chunk(
                Fingerprint.Difference.Changed("[\"x\"]", "kind", "effect", "seq"),
                Fingerprint.Difference.Extra("[\"x#0\",\"a\"]"),
                Fingerprint.Difference.Extra("[\"x#1\",\"b\"]")
              ),
              hidden = 0
            )
        )
      },
      test("an Effect with another output schema is Changed on `schema`, text as stored") {
        val stored = leaf("a")
        val current =
          Node.Effect[Any, Nothing, Int, String](NodeId("a"), _ => ZIO.succeed(""), stringSchema)
        assertTrue(
          Fingerprint.compare(textOf(stored), Fingerprint.of(current)) ==
            Fingerprint.Comparison.Different(
              Chunk(Fingerprint.Difference.Changed("[\"a\"]", "schema", "\"int\"", "\"string\"")),
              hidden = 0
            )
        )
      },
      test("a stored text of another format version is FormatChanged, older or newer") {
        val current = Fingerprint.of(leaf("a"))
        assertTrue(
          Fingerprint.compare("cairn-graph-fingerprint 0\n[\"a\"]\teffect\t\"int\"\n", current) ==
            Fingerprint.Comparison.FormatChanged(0, 1),
          Fingerprint.compare("cairn-graph-fingerprint 2\n[\"a\"]\teffect\t\"int\"\n", current) ==
            Fingerprint.Comparison.FormatChanged(2, 1)
        )
      },
      test("another version whose lines this code cannot read is still FormatChanged") {
        val current = Fingerprint.of(leaf("a"))
        assertTrue(
          // a version 2 that added a field to node lines: not a valid version 1 line
          Fingerprint.compare(
            "cairn-graph-fingerprint 2\n[\"a\"]\teffect\t\"int\"\textra\n",
            current
          ) == Fingerprint.Comparison.FormatChanged(2, 1),
          // and one whose body is not lines at all
          Fingerprint.compare("cairn-graph-fingerprint 3\n\u0000\u0001\n", current) ==
            Fingerprint.Comparison.FormatChanged(3, 1)
        )
      },
      test("a stored text with a duplicate position is Unreadable, not silently collapsed") {
        val current = Fingerprint.of(leaf("a"))
        val duplicated =
          "cairn-graph-fingerprint 1\n[\"a\"]\teffect\t\"int\"\n[\"a\"]\teffect\t\"int\"\n"
        assertTrue(
          Fingerprint.compare(duplicated, current) match
            case Fingerprint.Comparison.Unreadable(reason) =>
              reason.startsWith("duplicate position")
            case _ => false
        )
      },
      test("text that is not a fingerprint is Unreadable, not a silent Same or Different") {
        val current = Fingerprint.of(leaf("a"))
        assertTrue(
          Fingerprint.compare("", current).isInstanceOf[Fingerprint.Comparison.Unreadable],
          Fingerprint.compare("garbage\n", current).isInstanceOf[Fingerprint.Comparison.Unreadable],
          Fingerprint
            .compare("cairn-graph-fingerprint 1\nnot a node line\n", current)
            .isInstanceOf[Fingerprint.Comparison.Unreadable]
        )
      }
    ),
    suite("the cap on shown differences")(
      test("MaxShown is 10") {
        assertTrue(Fingerprint.MaxShown == 10)
      },
      test("24 differences show 10 and report 14 hidden") {
        val stored = fan("f", (0 until 12).map(i => s"b$i"))
        val current = fan("f", (0 until 12).map(i => s"c$i"))
        val result = Fingerprint.compare(textOf(stored), Fingerprint.of(current))
        assertTrue(
          result match
            case Fingerprint.Comparison.Different(shown, hidden) => shown.size == 10 && hidden == 14
            case _ => false
        )
      },
      test("exactly 10 differences hide none, 11 hide one") {
        val stored = fan("f", (0 until 5).map(i => s"b$i"))
        val tenDifferent = fan("f", (0 until 5).map(i => s"c$i"))
        val stored6 = fan("f", (0 until 6).map(i => s"b$i"))
        val result10 = Fingerprint.compare(textOf(stored), Fingerprint.of(tenDifferent))
        val result11 = Fingerprint.compare(textOf(stored6), Fingerprint.of(tenDifferent))
        assertTrue(
          result10 match
            case Fingerprint.Comparison.Different(shown, hidden) => shown.size == 10 && hidden == 0
            case _ => false,
          result11 match
            case Fingerprint.Comparison.Different(shown, hidden) => shown.size == 10 && hidden == 1
            case _ => false
        )
      }
    ),
    suite("what the fingerprint deliberately leaves out, and what it cannot see")(
      test("Loop.max and Verify.timeout do not change the text: tuning, not meaning") {
        assertTrue(
          textOf(looping("l", max = 2)) == textOf(looping("l", max = 50)),
          textOf(verified("v", None)) == textOf(verified("v", Some(Duration.fromSeconds(30))))
        )
      },
      test("LIMIT: two graphs that differ only in a closure have the same text") {
        val a = Node.Effect[Any, Nothing, Int, Int](NodeId("a"), i => ZIO.succeed(i + 1), intSchema)
        val b =
          Node.Effect[Any, Nothing, Int, Int](NodeId("a"), i => ZIO.succeed(i * 500), intSchema)
        val acceptsAll =
          Node.Loop(NodeId("l"), looping("l", 2).body, (_: Int) => ZIO.succeed(true), 2)
        val acceptsNone =
          Node.Loop(NodeId("l"), looping("l", 2).body, (_: Int) => ZIO.succeed(false), 2)
        val joinA =
          Node.FanOut[Any, Nothing, Int, Int](NodeId("f"), NonEmptyChunk(leaf("x")), _ => 1)
        val joinB =
          Node.FanOut[Any, Nothing, Int, Int](NodeId("f"), NonEmptyChunk(leaf("x")), _ => 2)
        assertTrue(
          textOf(a) == textOf(b),
          textOf(acceptsAll) == textOf(acceptsNone),
          textOf(joinA) == textOf(joinB)
        )
      }
    )
  )
