package cairn

import zio.Duration

/**
 * The closed failure channel for a graph run. No `Throwable` escapes here — see CLAUDE.md invariant
 * #3. A node's own domain error is carried in `E`.
 */
enum GraphError[+E]:
  case NodeFailed(nodeId: NodeId, error: E)
  case BudgetExceeded(spent: Money, ceiling: Money)
  case VerificationFailed(nodeId: NodeId, reason: String)
  case Exhausted(nodeId: NodeId, attempts: Int)

  /**
   * The checkpoint backend failed, or a committed value would not decode.
   *
   * Fifth case, added when checkpointing landed. A store failure is genuinely not a node failure:
   * the node may never have run, or may have run and succeeded. Collapsing it into `NodeFailed`
   * would tell the caller something untrue.
   */
  case StoreFailed(nodeId: NodeId, error: StoreError)

  /**
   * A `Verify` node's `judge` did not answer within its configured `timeout`. Sixth case, added
   * when `Verify` gained an optional `timeout` (Week 4). Distinct from `NodeFailed` because the
   * judge's own effect never actually failed - it simply didn't finish - so there is no `E` value
   * to carry.
   */
  case JudgeTimedOut(nodeId: NodeId, timeout: Duration)

  /**
   * A [[Budget]] check could not compare the run's spend to its ceiling because they are priced in
   * different currencies (or the spend itself mixed currencies). Seventh case, added with the
   * budget check. Not folded into `BudgetExceeded`, which would claim a ceiling was crossed when
   * nothing was compared, and not a `NodeFailed`, since no node's effect failed. `nodeId` is the
   * node whose check found it; `mismatch.a` is the spend's currency and `mismatch.b` the ceiling's.
   */
  case BudgetCurrencyMismatch(nodeId: NodeId, mismatch: CurrencyMismatch)

/**
 * `Suspended` is a *success* value, not an error — see CLAUDE.md, "Error model". A run that hits an
 * approval gate returns `Either[Suspended, O]`, never a `GraphError`.
 */
final case class Suspended(runId: RunId, pendingNodeId: NodeId, reason: String)

/**
 * Placeholder pending the budget interpreter (CLAUDE.md roadmap, Week 2). Deliberately minimal —
 * enough to compile `GraphError`, not a finished money type. Do not build currency conversion or
 * rounding logic on top of this until the budget interpreter actually needs it.
 */
final case class Money(cents: Long, currency: String):
  def +(other: Money): Either[CurrencyMismatch, Money] =
    if currency == other.currency then Right(Money(cents + other.cents, currency))
    else Left(CurrencyMismatch(currency, other.currency))

  /** Total ordering that reports a currency mismatch as a value; the budget check uses this. */
  def compare(other: Money): Either[CurrencyMismatch, Int] =
    if currency == other.currency then Right(java.lang.Long.compare(cents, other.cents))
    else Left(CurrencyMismatch(currency, other.currency))

  /**
   * Still `require`s matching currencies and throws on mismatch. Left that way on purpose:
   * returning `false` on a mismatch would turn a comparison meant to stop a spend into a silent
   * pass. Anything enforcing a limit must use [[compare]], which is what [[Budget]] does; nothing
   * else calls this. See CLAUDE.md, Open decisions, `Spend` accumulation.
   */
  def >(other: Money): Boolean =
    require(currency == other.currency, s"currency mismatch: $currency vs ${other.currency}")
    cents > other.cents

object Money:
  def eur(amount: Double): Money = Money(math.round(amount * 100), "EUR")
  def usd(amount: Double): Money = Money(math.round(amount * 100), "USD")

/** Two amounts in different currencies were combined. cairn does no currency conversion. */
final case class CurrencyMismatch(a: String, b: String)
