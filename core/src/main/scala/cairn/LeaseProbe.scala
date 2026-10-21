package cairn

import zio.*

/**
 * A test seam: lets a test observe when the lease fence completed its signal. What the lease code
 * guarantees is that signal, at `lease - margin` after the last confirmed renewal was sent. When
 * the run actually stops depends on waking fibers on the default executor and is not guaranteed
 * (see [[RunLease]]), so a test of the guarantee has to look at the signal, not the stop.
 *
 * `private[cairn]` on purpose: nothing here is API, and a test outside `cairn` checks that it does
 * not compile (`LeaseProbeVisibilitySpec`). The observer is captured once, when the heartbeat
 * starts, and called from the fence after `signal.succeed` has returned, so a slow observer cannot
 * delay the signal. It runs on a heartbeat thread, so an observer must not block: a blocking
 * observer stalls every leased run's renewals. Only the fence's own branch calls it; a lost lease
 * or store errors, which also end a run, do not.
 */
private[cairn] object LeaseProbe:

  /**
   * The fence ran its signal step: when the claim was sent and when `signal.succeed` returned, in
   * nanoseconds, and whether the signal is in fact complete, read from the promise itself so that a
   * fence that fires without completing it is not mistaken for one that does.
   */
  final case class FenceFired(claimSentAt: Long, signalledAt: Long, signalCompleted: Boolean):
    def offsetMillis: Long = (signalledAt - claimSentAt) / 1_000_000L

  type Observer = FenceFired => UIO[Unit]

  /**
   * Read-only configuration, set only through [[within]]; the same shape as `Budget.ref` and
   * `RunLease.ref`.
   */
  val ref: FiberRef[Option[Observer]] =
    Unsafe.unsafely(FiberRef.unsafe.make(Option.empty[Observer]))

  def within[R, E, A](observer: Observer)(run: ZIO[R, E, A]): ZIO[R, E, A] =
    ref.locally(Some(observer))(run)
