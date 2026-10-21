package cairn

import zio.*

/**
 * How a run that has a gate holds its lease. A run is leased only if its graph has a `Gate`, so a
 * second process resuming it does not execute and bill the same uncommitted nodes at once.
 *
 * The holder renews every `renewEvery`. A renewal is stamped with the holder's monotonic clock when
 * it is *sent*, and the store's expiry is at least that stamp plus `lease`, so the stamp of the
 * last confirmed renewal is a conservative local deadline. The holder stops itself `margin` before
 * that deadline whether or not a renewal has come back: a renewal that hangs, or a partition that
 * returns no error at all, cannot stop the interrupt from being sent. What is bounded is when the
 * interrupt is sent, not when the run stops: interruption waits for the node that is running, so
 * uninterruptible work (a JDBC commit already in flight, a blocking call) runs on to its end and
 * extends the overlap by that long. The fence also needs its fiber to be scheduled, and the fiber
 * that acts on its signal is woken from outside ZIO's scheduler: on a saturated default executor
 * that wake-up waited up to seconds on hosted runners (CLAUDE.md, CI paragraph). A run reported as
 * `Unconfirmed` may therefore have started a node after the lease expired. Keep CPU slices below
 * the margin divided by 64, or run CPU-bound work off the default executor (README, Leases).
 *
 * Assumes the holder's monotonic clock and the store's clock tick at the same rate. On Linux
 * `nanoTime` may not count a host suspend, so after one the holder cannot see the gap, and only its
 * next renewal reveals the loss. `holder` is informational, a name and not an identity; only the
 * lease token is liveness. The default holder is one random name per JVM, so every user of
 * `RunLease.default` in a process shares it, which is why a second claim under the same name is
 * still refused.
 */
final case class RunLease private (
    lease: Duration,
    renewEvery: Duration,
    margin: Duration,
    releaseTimeout: Duration,
    claimTimeout: Duration,
    holder: String
)

object RunLease:

  /**
   * The shortest lease `of` accepts without `allowShortLease`. The renewal interval is a third of
   * it, 1 s, against a worst measured `renewRun` round trip of 308 ms.
   */
  val MinLease: Duration = 3.seconds

  /**
   * Defaults: a lease of 30 s renewed every third of it, stopping a sixth before the deadline, with
   * release and the claim each bounded by the renewal interval. Rejects a non-positive lease, a
   * blank holder, a renewal interval at or above half the lease, a non-positive margin, and a
   * margin that leaves no room for two renewal rounds (`2 * renewEvery` must be less than
   * `lease - margin`), and a lease under [[MinLease]] unless `allowShortLease` is set: with the
   * default ratios a renewal is sent every third of the lease and abandoned after that long, and a
   * `renewRun` round trip of up to 308 ms was measured on an idle local Postgres (tick lateness up
   * to 51 ms), so a 500 ms lease false-stopped healthy runs. See CLAUDE.md, "The lease floor".
   */
  def of(
      lease: Duration = 30.seconds,
      holder: String = defaultHolder,
      renewEvery: Option[Duration] = None,
      margin: Option[Duration] = None,
      releaseTimeout: Option[Duration] = None,
      claimTimeout: Option[Duration] = None,
      allowShortLease: Boolean = false
  ): Either[String, RunLease] =
    val every = renewEvery.getOrElse(lease.dividedBy(3))
    val back = margin.getOrElse(lease.dividedBy(6))
    val release = releaseTimeout.getOrElse(every)
    val claim = claimTimeout.getOrElse(every)
    if lease.isZero || lease.isNegative then Left("a lease must be positive")
    else if !allowShortLease && lease.compareTo(MinLease) < 0 then
      Left(
        s"a lease under ${MinLease.getSeconds} s is within measured scheduling noise and " +
          "stops healthy runs; pass allowShortLease = true to accept that"
      )
    else if holder.isBlank then Left("a lease holder must not be blank")
    else if every.isZero || every.isNegative then Left("the renewal interval must be positive")
    else if every.multipliedBy(2).compareTo(lease) >= 0 then
      Left("the renewal interval must be less than half the lease")
    else if back.isZero || back.isNegative then Left("the margin must be positive")
    else if every.multipliedBy(2).compareTo(lease.minus(back)) >= 0 then
      Left("the margin leaves no room for two renewal rounds before the deadline")
    else if release.isZero || release.isNegative then Left("the release timeout must be positive")
    else if claim.isZero || claim.isNegative then Left("the claim timeout must be positive")
    else if claim.compareTo(lease) >= 0 then
      Left("the claim timeout must be less than the lease: a claim that outlasts it is useless")
    else Right(new RunLease(lease, every, back, release, claim, holder))

  /** A name for this process, random per start. Informational. */
  lazy val defaultHolder: String = s"cairn-${java.util.UUID.randomUUID()}"

  /** The default configuration; `of` with no arguments cannot fail. */
  lazy val default: RunLease =
    new RunLease(30.seconds, 10.seconds, 5.seconds, 10.seconds, 10.seconds, defaultHolder)

  /** Read-only configuration, set only through [[within]]; the same shape as `Budget.ref`. */
  private[cairn] val ref: FiberRef[RunLease] =
    Unsafe.unsafely(FiberRef.unsafe.make(default))

  /** Run `run` with `config` as the lease every gate-bearing `Interpreter.run` inside takes. */
  def within[R, E, A](config: RunLease)(run: ZIO[R, E, A]): ZIO[R, E, A] =
    ref.locally(config)(run)
