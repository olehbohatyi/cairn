package cairn

import zio.*
import zio.schema.Schema
import zio.test.*

/**
 * The store-key encoding is injective, proved by enumeration and not by sampling: every segment
 * list of length 1 to 3 over twelve awkward atoms, as an ordinary node and as each kind of verdict,
 * must encode to pairwise distinct keys. 12 + 144 + 1728 lists, times three kinds, is 5652 keys.
 *
 * The atoms include the two verdict markers' own spellings, `~accept` and `~judge`. Without them
 * the enumeration cannot see the collision that an unescaped `~` allows (an ordinary segment
 * spelled like a marker), because `~` and `accept` never combine into one segment: checked by
 * mutation, the spec passed with `~` left unescaped until they were added.
 *
 * Injectivity is a property of `Path`'s encoder only (see its doc comment): a key built by hand,
 * such as `NodeId("x")` handed straight to a store, can still collide.
 */
object PathEncodingSpec extends ZIOSpecDefault:

  private val atoms =
    Vector("", "a", "b", "a/b", "/", "\\", "~", "#", "accept", "judge", "~accept", "~judge")

  private def listsOfLength(n: Int): Vector[Vector[String]] =
    if n == 0 then Vector(Vector.empty)
    else for rest <- listsOfLength(n - 1); a <- atoms yield rest :+ a

  private val lists: Vector[Chunk[String]] =
    (1 to 3).toVector.flatMap(listsOfLength).map(Chunk.fromIterable)

  private val keys: Vector[String] =
    lists.flatMap { segments =>
      Vector(
        Path.encode(segments).value,
        Path.encodeVerdict(segments, Path.Verdict.Accept).value,
        Path.encodeVerdict(segments, Path.Verdict.Judge).value
      )
    }

  private given Schema[Int] = Schema.primitive[Int]

  private def leaf(id: String): Node.Effect[Any, Nothing, Int, Int] =
    Node.Effect(NodeId(id), i => ZIO.succeed(i), summon[Schema[Int]])

  def spec = suite("store-key encoding")(
    test("every segment list of length 1 to 3 over the awkward atoms, in three kinds, is distinct") {
      assertTrue(
        lists.size == 1884,
        keys.size == 5652,
        keys.toSet.size == 5652
      )
    },
    test("decode inverts encode for every ordinary key in the enumeration") {
      val undone = lists.map(segments => Path.decode(Path.encode(segments).value))
      assertTrue(
        lists.size == 1884,
        undone == lists.map(segments => Some(segments.toList))
      )
    },
    test("decode is partial: a verdict key and malformed text decode to nothing") {
      val verdicts = lists.flatMap(segments =>
        Vector(
          Path.encodeVerdict(segments, Path.Verdict.Accept).value,
          Path.encodeVerdict(segments, Path.Verdict.Judge).value
        )
      )
      assertTrue(
        verdicts.forall(key => Path.decode(key).isEmpty),
        Path.decode("a\\x").isEmpty,
        Path.decode("a\\").isEmpty,
        Path.decode("a~b").isEmpty,
        // an escaped slash is part of one segment, not a separator
        Path.decode("a\\/b") == Some(List("a/b")),
        Path.decode("a/b") == Some(List("a", "b"))
      )
    },
    test("a verdict can never be spelled as a path plus an ordinary id") {
      assertTrue(
        Path.encodeVerdict(Chunk("l"), Path.Verdict.Accept) == NodeId("l/~accept"),
        Path.encode(Chunk("l", "~accept")) == NodeId("l/\\~accept"),
        Path.encode(Chunk("l", "accept")) == NodeId("l/accept"),
        Path.encodeVerdict(Chunk("v"), Path.Verdict.Judge) != Path.encode(Chunk("v", "judge"))
      )
    },
    test("`a/b` as one id and `a`, `b` as two segments encode differently") {
      assertTrue(
        Path.encode(Chunk("a/b")) == NodeId("a\\/b"),
        Path.encode(Chunk("a", "b")) == NodeId("a/b"),
        Path.encode(Chunk("a/b")) != Path.encode(Chunk("a", "b"))
      )
    },
    test("ids with nothing to escape keep their plain spelling, at the root and nested") {
      assertTrue(
        Path.root.qualify(NodeId("extract")) == NodeId("extract"),
        Path.root.seqLeft(NodeId("s")).qualify(NodeId("x")) == NodeId("s#0/x"),
        Path.root.fanOutBranch(NodeId("f"), 2).underOwner(NodeId("v")).qualify(NodeId("x")) ==
          NodeId("f#2/v/x"),
        Path.root.verdictKey(NodeId("audit"), Path.Verdict.Judge) == NodeId("audit/~judge")
      )
    },
    test("walk lists every node parents first, children in position order") {
      val graph = Node.Seq(
        NodeId("s"),
        leaf("a"),
        Node.FanOut[Any, Nothing, Int, Int](
          NodeId("f"),
          NonEmptyChunk(leaf("b"), leaf("c")),
          rs => rs.length
        )
      )
      val keysInOrder = Path.walk(graph).map(p => p.path.qualify(p.node.id).value)
      assertTrue(
        keysInOrder == Chunk("s", "s#0/a", "s#1/f", "s#1/f#0/b", "s#1/f#1/c")
      )
    }
  )
