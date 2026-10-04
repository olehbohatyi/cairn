package cairn

import zio.*

/**
 * A spend ceiling for one run, in the currency the models are priced in. cairn does no currency
 * conversion: a ceiling and a spend in different currencies is a typed
 * [[GraphError.BudgetCurrencyMismatch]], not a silent pass.
 *
 * Applied with [[Budget.within]] around `Interpreter.run`; see CLAUDE.md, "What wraps the graph at
 * run time", for the decision and its limits.
 */
final case class Budget(ceiling: Money)

object Budget:
  def usd(amount: Double): Budget = Budget(Money.usd(amount))
  def eur(amount: Double): Budget = Budget(Money.eur(amount))

  /**
   * Read-only configuration, set only through [[within]]'s `locally`, which restores it. Forked
   * `FanOut` branches inherit the value at fork time. Plain `FiberRef` semantics would also copy a
   * child's own `set` back to its parent on `join`; nothing here ever sets it that way. Not cost
   * aggregation: the total is always re-summed from the store (CLAUDE.md invariant #8).
   */
  private[cairn] val ref: FiberRef[Option[Budget]] =
    Unsafe.unsafely(FiberRef.unsafe.make(Option.empty[Budget]))

  /** Run `run` with `budget` enforced; without this, no budget is applied. */
  def within[R, E, A](budget: Budget)(run: ZIO[R, E, A]): ZIO[R, E, A] =
    ref.locally(Some(budget))(run)

  /**
   * What is left under the ceiling, published for the duration of one `spending` body: `ceiling -
   * spent`, as read by that body's own pre-check. A snapshot at node start, not a running total -
   * `FanOut` branches each see the same value at fork time - and set only by `spending`'s
   * `locally`, which restores it, so it is read-only configuration and invariant #8 holds. `None`
   * outside a budgeted `spending` body.
   *
   * Exists so a body can refuse to start a call whose worst case cannot fit (`Llm.node`, the first
   * consumer). Because `spending` publishes it, every path that commits spend gets it, an `Effect`
   * and the shared verdict path (`Loop.accept`, `Verify.judge`) alike: an LLM-backed judge is
   * bounded by the same mechanism the moment it calls `Llm.node`, with nothing wired per call site.
   */
  private[cairn] val headroom: FiberRef[Option[Money]] =
    Unsafe.unsafely(FiberRef.unsafe.make(Option.empty[Money]))

  /**
   * The one place a budget is enforced, called by every code path that commits new spend: an
   * `Effect`, a `Loop`'s `accept`, a `Verify`'s `judge`. `body` is the cache-miss branch only, so
   * replaying a committed value is never gated - it costs nothing new, and gating it would strand a
   * resumed run that already reached its ceiling.
   *
   *   - Before `body`: refuse to start if spend has already reached the ceiling (`>=`). Exact: it
   *     uses committed history, no estimate. Otherwise publish the remaining [[headroom]] to
   *     `body`.
   *   - After `body` (which commits): fail if spend now exceeds the ceiling (`>`). The node's own
   *     cost is only known after it has run, so this is a soft bound checked between nodes,
   *     tightened inside a node only by a body that consults [[headroom]].
   *
   * With no budget set this is `body`, with no store reads.
   */
  private[cairn] def spending[R, E, A](store: CheckpointStore, runId: RunId, nodeId: NodeId)(
      body: ZIO[R, GraphError[E], A]
  ): ZIO[R, GraphError[E], A] =
    ref.get.flatMap {
      case None => body
      case Some(budget) =>
        for
          room <- check(store, runId, nodeId, budget, atCeiling = true)
          result <- headroom.locally(Some(room))(body)
          _ <- check(store, runId, nodeId, budget, atCeiling = false)
        yield result
    }

  /** Fails when over (or, `atCeiling`, at) the ceiling; otherwise returns what is left. */
  private def check(
      store: CheckpointStore,
      runId: RunId,
      nodeId: NodeId,
      budget: Budget,
      atCeiling: Boolean
  ): IO[GraphError[Nothing], Money] =
    for
      spent <- spentSoFar(store, runId, nodeId, budget.ceiling.currency)
      order <- ZIO
        .fromEither(spent.compare(budget.ceiling))
        .mapError(GraphError.BudgetCurrencyMismatch(nodeId, _))
      _ <- ZIO.when(if atCeiling then order >= 0 else order > 0)(
        ZIO.fail(GraphError.BudgetExceeded(spent, budget.ceiling))
      )
      room <- ZIO
        .fromEither(budget.ceiling - spent)
        .mapError(GraphError.BudgetCurrencyMismatch(nodeId, _))
    yield room

  /**
   * Everything this run has spent, from the store: committed checkpoints plus the attempt records
   * of failed executions. Summed fresh each time, so it is correct after a crash and restart with
   * no counter to rebuild. Reads costs only (`CheckpointStore.costs`), never committed values.
   */
  private def spentSoFar(
      store: CheckpointStore,
      runId: RunId,
      nodeId: NodeId,
      currency: String
  ): IO[GraphError[Nothing], Money] =
    for
      costs <- store.costs(runId).mapError(GraphError.StoreFailed(nodeId, _))
      total <- ZIO
        .fromEither(
          costs.foldLeft[Either[CurrencyMismatch, Option[Money]]](Right(None)) { (acc, m) =>
            acc.flatMap {
              case None => Right(Some(m))
              case Some(sum) => (sum + m).map(Some(_))
            }
          }
        )
        .mapError(GraphError.BudgetCurrencyMismatch(nodeId, _))
    yield total.getOrElse(Money(0, currency))
