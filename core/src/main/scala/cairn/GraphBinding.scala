package cairn

import zio.*

/**
 * The operator surface for a run's binding to its graph: reading it, moving it, and adopting a run
 * that has lost it. `Interpreter` never calls any of this. Moving a binding is the one supported
 * way past the guard that refuses a graph which is not the run's own, and it is an assertion by the
 * caller, not a check: checkpoints already committed are not touched, and nothing here looks at
 * whether the new graph is compatible with them.
 *
 * What a graph is bound as is its [[Fingerprint]] text and the ambient [[GraphVersion]], so a
 * rebind to a new version is written `GraphVersion.within(newVersion)(GraphBinding.rebind(...))`.
 */
object GraphBinding:

  /** What `rebind` did. */
  enum RebindResult:
    /**
     * The binding is now the new graph's. `overridden` is what `Fingerprint.compare` says about the
     * old structure against the new one: what the caller vouched for. It is `Same` when only the
     * version moved. `written` is the `Bound` now stored: the new fingerprint and the ambient
     * version, which is `None` for a rebind made outside `GraphVersion.within`. Check it, since
     * `overridden` cannot show a version that was dropped.
     */
    case Rebound(overridden: Fingerprint.Comparison, written: Bound)

    /** The binding was not `expected`; nothing changed. `actual` is what it is. */
    case Stale(actual: Option[Bound])

  /** What `graph` would be bound as now: its fingerprint, and the ambient version. */
  def boundFor(graph: Node[?, ?, ?, ?]): UIO[Bound] =
    GraphVersion.ref.get.map(version => Bound(Fingerprint.of(graph).text, version))

  /** The run's binding, to read the `expected` that `rebind` needs. */
  def current(runId: RunId): ZIO[CheckpointStore, StoreError, Option[Bound]] =
    ZIO.serviceWithZIO[CheckpointStore](_.runBinding(runId))

  /**
   * Compare-and-swap: bind `runId` to `graph` if, and only if, it is bound to exactly `expected`.
   * Otherwise nothing changes and nothing is recorded. An audit row is written on success, and
   * outlives `delete`.
   */
  def rebind(
      runId: RunId,
      graph: Node[?, ?, ?, ?],
      expected: Bound,
      reason: Option[String] = None
  ): ZIO[CheckpointStore, StoreError, RebindResult] =
    for
      replacement <- boundFor(graph)
      at <- Clock.instant
      result <- ZIO.serviceWithZIO[CheckpointStore](
        _.rebindRun(runId, expected, replacement, reason, at)
      )
    yield result match
      case Rebind.Rebound =>
        RebindResult.Rebound(
          Fingerprint.compare(expected.fingerprint, Fingerprint(replacement.fingerprint)),
          replacement
        )
      case Rebind.Stale(actual) => RebindResult.Stale(actual)

  /**
   * Bind a run that has checkpoints or attempts and no binding to `graph`, over checkpoints this
   * graph may not have written. A `reason` is required and recorded. Refuses a bound run, and an
   * empty one (for that, just run it).
   */
  def adoptOrphan(
      runId: RunId,
      graph: Node[?, ?, ?, ?],
      reason: String
  ): ZIO[CheckpointStore, StoreError, Adoption] =
    for
      replacement <- boundFor(graph)
      at <- Clock.instant
      result <- ZIO.serviceWithZIO[CheckpointStore](_.adoptOrphan(runId, replacement, reason, at))
    yield result
