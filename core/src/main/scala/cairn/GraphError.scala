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
   * Added when checkpointing landed. A store failure is genuinely not a node failure: the node may
   * never have run, or may have run and succeeded. Collapsing it into `NodeFailed` would tell the
   * caller something untrue.
   */
  case StoreFailed(nodeId: NodeId, error: StoreError)

  /**
   * A `Verify` node's `judge` did not answer within its configured `timeout`. Added when `Verify`
   * gained an optional `timeout` (Week 4). Distinct from `NodeFailed` because the judge's own
   * effect never actually failed - it simply didn't finish - so there is no `E` value to carry.
   */
  case JudgeTimedOut(nodeId: NodeId, timeout: Duration)

  /**
   * A [[Budget]] check could not compare the run's spend to its ceiling because they are priced in
   * different currencies (or the spend itself mixed currencies). Added with the budget check. Not
   * folded into `BudgetExceeded`, which would claim a ceiling was crossed when nothing was
   * compared, and not a `NodeFailed`, since no node's effect failed. `nodeId` is the node whose
   * check found it; `mismatch.a` is the spend's currency and `mismatch.b` the ceiling's.
   */
  case BudgetCurrencyMismatch(nodeId: NodeId, mismatch: CurrencyMismatch)

  /**
   * `Interpreter.run` reached a gate it may not pass yet. Added with the gate interpreter. It is
   * the same condition `runOrSuspend` reports as a success value, `Left(Suspended)`; `run` returns
   * `O` and has no value to give, so here it is a typed failure carrying the same data. Not a store
   * failure and not a node failure: nothing failed.
   */
  case AwaitingApproval(suspended: Suspended)

  /**
   * A gate was decided `Deny`. Added after `AwaitingApproval`. Terminal: a caller stops on it,
   * where it retries a busy run. `decidedBy` is whoever recorded the decision, not verified.
   */
  case ApprovalDenied(nodeId: NodeId, decidedBy: String, reason: Option[String])

  /**
   * Another process holds the run's lease. Added after `ApprovalDenied`. A caller retries later,
   * unlike a denial: the same decision sent again is idempotent. Raised only for graphs that have a
   * gate. `holder` is informational, a name and not an identity; only the lease token is liveness.
   *
   * It has two origins, told apart by `mayHavePartlyRun`. False: the lease was already held at the
   * claim, so this call ran nothing. True: this call took the lease and then lost it to a takeover
   * while it executed, so nodes may have run (their checkpoints are committed, and the next holder
   * replays them) and a node that was in flight is run again, and billed again, by that holder.
   */
  case RunBusy(
      runId: RunId,
      holder: String,
      expiresAt: java.time.Instant,
      mayHavePartlyRun: Boolean
  )

/**
 * `micros` is a millionth of one unit of `currency` - a micro-dollar for `"USD"`, a micro-euro for
 * `"EUR"`. Not cents: cents could not represent a real per-token model price exactly (CLAUDE.md,
 * Open decisions, cost precision - a $0.0000001/token-scale price truncated to whole cents records
 * as zero). Micro-units are exact for every price in `Model`'s table today. Changing the minor unit
 * is free only because nothing is deployed yet; once `store-postgres` holds real rows,
 * reinterpreting every persisted `cost_micros` integer would be a real data migration, not a
 * rename.
 */
final case class Money(micros: Long, currency: String):
  def +(other: Money): Either[CurrencyMismatch, Money] =
    if currency == other.currency then Right(Money(micros + other.micros, currency))
    else Left(CurrencyMismatch(currency, other.currency))

  /** Same typed-`Either` precedent as [[+]]; may be negative. The budget headroom uses this. */
  def -(other: Money): Either[CurrencyMismatch, Money] =
    if currency == other.currency then Right(Money(micros - other.micros, currency))
    else Left(CurrencyMismatch(currency, other.currency))

  /** Total ordering that reports a currency mismatch as a value; the budget check uses this. */
  def compare(other: Money): Either[CurrencyMismatch, Int] =
    if currency == other.currency then Right(java.lang.Long.compare(micros, other.micros))
    else Left(CurrencyMismatch(currency, other.currency))

  /**
   * Still `require`s matching currencies and throws on mismatch. Left that way on purpose:
   * returning `false` on a mismatch would turn a comparison meant to stop a spend into a silent
   * pass. Anything enforcing a limit must use [[compare]], which is what [[Budget]] does; nothing
   * else calls this. See CLAUDE.md, Open decisions, `Spend` accumulation.
   */
  def >(other: Money): Boolean =
    require(currency == other.currency, s"currency mismatch: $currency vs ${other.currency}")
    micros > other.micros

object Money:
  def eur(amount: Double): Money = Money(math.round(amount * 1_000_000), "EUR")
  def usd(amount: Double): Money = Money(math.round(amount * 1_000_000), "USD")

/** Two amounts in different currencies were combined. cairn does no currency conversion. */
final case class CurrencyMismatch(a: String, b: String)
