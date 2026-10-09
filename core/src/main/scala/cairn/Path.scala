package cairn

import zio.Chunk

/**
 * A chain of ancestor node ids leading to (but not including) the current node. Used ONLY to
 * qualify checkpoint *store keys* - it never appears in a `GraphError`, which always carries the
 * plain id the graph author wrote. Error attribution and storage-key qualification are deliberately
 * separate concerns; conflating them would mean a nested node's failure gets reported to the user
 * as a compound path string instead of the id they actually wrote in their graph.
 *
 * Fixes the node id collision gap (CLAUDE.md, Open decisions): two `FanOut` branches sharing a
 * stated id, two children of one `Seq` sharing a literal id, or a sub-graph reused under two
 * differently named wrapper nodes, all now land at distinct store keys instead of silently
 * replaying each other's output. `FanOut` and `Seq` both use positional (index-based) qualification -
 * `"<id>#<index>"` - since a wrapper's own id is not enough to tell two same-named children apart;
 * `Loop` and `Verify` descend their own id instead, since they have exactly one child position, so
 * nothing there needs telling apart from a sibling.
 *
 * Every reachable position in one graph is qualified by the chain of `Seq`/`FanOut`/`Loop`/`Verify`
 * ancestors that leads to it, so two nodes sharing a literal id collide only if nothing on the path
 * from the graph's root to each of them ever descends - which happens only at the root position
 * itself (`qualify` adds no segment there, see below). Two *separate* `Interpreter.run` calls given
 * the same `RunId` and root nodes that happen to share a literal id still collide at that root
 * position, and nothing enforces that a `RunId` is used for one graph only: with the same output
 * type the second call silently replays the first graph's value. See CLAUDE.md, Open decisions,
 * node id collisions.
 *
 * `qualify` adds no segment when the path is root, so a top-level node's key is its own id, escaped
 * (see "Key encoding" below): unchanged for any id with no backslash, `/` or `~` in it.
 *
 * Key encoding. A store key is the encoding of a segment list, and the encoding is injective: two
 * different (segment list, kind) pairs never produce the same string. In every segment a backslash
 * is written as two backslashes, `/` as a backslash then `/`, and `~` as a backslash then `~`; the
 * segments are then joined with `/`. A verdict key (`Loop`'s accept, `Verify`'s judge) is its
 * owner's segment list plus a final marker segment, `~accept` or `~judge`, whose `~` is the one
 * unescaped tilde the encoding can produce, so a verdict can never be spelled as a path plus an
 * ordinary id. Before this, a verdict key was `<id>/judge`, which is also the key of an inner node
 * simply named `judge` under that `Verify`: the inner's committed value was read back as the
 * judge's verdict and the judge never ran (KeyCollisionSpec). `#` needs no escaping: positions that
 * differ do so at a `Seq`/`FanOut` node, whose children carry different `#<index>` suffixes after
 * the same prefix.
 *
 * Injectivity is a property of this encoder only. Nothing stops other code, such as a test calling
 * `NodeId("x")` on a store directly, from building a key by hand that collides with one of these.
 *
 * One field name, two different meanings depending on which enum you're reading: `StoreError`'s
 * `nodeId` field always holds the qualified store key this type produces (what `qualify` returned),
 * while `GraphError`'s `nodeId` field always holds the plain, unqualified id the graph author wrote
 * (the split described in the first paragraph). Both are called `nodeId`. A future reader skimming
 * past one and assuming it matches the other's meaning will get it wrong; there is no shortcut but
 * to check which enum you're in.
 */
opaque type Path = Chunk[String]

object Path:
  val root: Path = Chunk.empty

  /** A kind of verdict checkpoint, spelled as a marker segment no ordinary segment can equal. */
  enum Verdict(val marker: String):
    case Accept extends Verdict("~accept")
    case Judge extends Verdict("~judge")

  private def escape(segment: String): String =
    val out = new StringBuilder(segment.length)
    segment.foreach {
      case c @ ('\\' | '/' | '~') => out.append('\\').append(c)
      case c => out.append(c)
    }
    out.toString

  /**
   * The segment list an ordinary key was encoded from, or `None` for a key no ordinary segment list
   * encodes to: a verdict key (its marker is an unescaped `~`, which `escape` never produces), or
   * text with a stray or dangling backslash. Partial on purpose; the inverse of [[encode]] on its
   * image, which `PathEncodingSpec` checks over the whole enumeration. The empty segment list and
   * the one-segment list `[""]` both encode to the empty key and decode to the latter; that never
   * matters, because `qualify` always yields at least one segment.
   */
  private[cairn] def decode(key: String): Option[List[String]] =
    @scala.annotation.tailrec
    def loop(rest: List[Char], current: List[Char], done: List[String]): Option[List[String]] =
      rest match
        case Nil => Some((current.reverse.mkString :: done).reverse)
        case '\\' :: c :: tail if c == '\\' || c == '/' || c == '~' =>
          loop(tail, c :: current, done)
        case '\\' :: _ => None
        case '/' :: tail => loop(tail, Nil, current.reverse.mkString :: done)
        case '~' :: _ => None
        case c :: tail => loop(tail, c :: current, done)
    loop(key.toList, Nil, Nil)

  /** The store key of an ordinary node at this segment list. */
  private[cairn] def encode(segments: Chunk[String]): NodeId =
    NodeId(segments.map(escape).mkString("/"))

  /** The store key of `owner`'s verdict: the owner's segment list plus an unescaped marker. */
  private[cairn] def encodeVerdict(owner: Chunk[String], verdict: Verdict): NodeId =
    NodeId(owner.map(escape).mkString("/") + "/" + verdict.marker)

  /**
   * A node and the path the interpreter reaches it at (its parent's path, not including itself).
   */
  final private[cairn] case class Positioned(path: Path, node: Node[?, ?, ?, ?])

  /**
   * Every node of `graph` with its path, parents before children, children in position order. Built
   * from the same constructors the interpreter descends with, so what a graph's positions are has
   * one definition. A `Gate`'s inner is placed with `underOwner`, like `Loop` and `Verify`: the
   * interpreter does not run a `Gate` yet, and when it does it must descend the same way.
   */
  private[cairn] def walk(graph: Node[?, ?, ?, ?]): Chunk[Positioned] =
    def go(node: Node[?, ?, ?, ?], path: Path): Chunk[Positioned] =
      val here = Chunk.single(Positioned(path, node))
      node match
        case _: Node.Effect[?, ?, ?, ?] => here
        case n: Node.Seq[?, ?, ?, ?, ?] =>
          here ++ go(n.left, path.seqLeft(n.id)) ++ go(n.right, path.seqRight(n.id))
        case n: Node.FanOut[?, ?, ?, ?] =>
          here ++ Chunk
            .fromIterable(n.branches)
            .zipWithIndex
            .flatMap((branch, i) => go(branch, path.fanOutBranch(n.id, i)))
        case n: Node.Loop[?, ?, ?, ?] => here ++ go(n.body, path.underOwner(n.id))
        case n: Node.Verify[?, ?, ?, ?] => here ++ go(n.inner, path.underOwner(n.id))
        case n: Node.Gate[?, ?, ?, ?] => here ++ go(n.inner, path.underOwner(n.id))
    go(graph, root)

  extension (p: Path)
    /** The ancestor ids and positional tags, unescaped: what `Fingerprint` writes as a position. */
    private[cairn] def segments: Chunk[String] = p

    private def descend(segment: String): Path = p :+ segment

    /**
     * The child positions: the one place each segment's spelling is decided, so the interpreter and
     * anything else that walks a graph's positions cannot drift apart. `Seq` and `FanOut` children
     * are tagged `"<id>#<index>"`; a `Loop` body, `Verify` inner or `Gate` inner, which have one
     * child position each, are tagged with the owner's own id.
     */
    def seqLeft(owner: NodeId): Path = descend(s"${owner.value}#0")
    def seqRight(owner: NodeId): Path = descend(s"${owner.value}#1")
    def fanOutBranch(owner: NodeId, index: Int): Path = descend(s"${owner.value}#$index")
    def underOwner(owner: NodeId): Path = descend(owner.value)

    def qualify(id: NodeId): NodeId = encode(p :+ id.value)

    /** The store key of `owner`'s verdict at this path; `owner` is the `Loop` or `Verify`. */
    def verdictKey(owner: NodeId, verdict: Verdict): NodeId =
      encodeVerdict(p :+ owner.value, verdict)
