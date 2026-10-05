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
 * itself (`qualify` is the identity there, see below). Two *separate* `Interpreter.run` calls given
 * the same `RunId` and root nodes that happen to share a literal id still collide at that root
 * position, and nothing enforces that a `RunId` is used for one graph only: with the same output
 * type the second call silently replays the first graph's value. See CLAUDE.md, Open decisions,
 * node id collisions.
 *
 * `qualify` is the identity when the path is root - every checkpoint key for a top-level,
 * non-nested node is completely unchanged by this type's introduction, which is what keeps every
 * existing test's assertions valid.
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

  extension (p: Path)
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

    def qualify(id: NodeId): NodeId =
      if p.isEmpty then id else NodeId((p :+ id.value).mkString("/"))
