package cairn.store

import cairn.*
import zio.*

import java.time.Instant

/** What `claimRun` does: delegate, never return, or return after a delay. */
enum ClaimMode:
  case Normal
  case Hang
  case Late(by: Duration)

/** What a scripted `renewRun` does instead of delegating. */
enum Renew:
  case Normal
  case Fail
  case Hang
  case LostTo(holder: String)
  case LostNone
  case Slow(by: Duration)
  case Uninterruptible(by: Duration)
  case SlowLost(by: Duration)

/**
 * A store over another one that counts lease calls and lets a test script what `renewRun` does: the
 * next outcomes in order, then `fallback`. Everything else delegates.
 */
final class ControlledStore(
    underlying: CheckpointStore,
    script: Ref[List[Renew]],
    fallback: Renew,
    val claims: Ref[Int],
    val renewals: Ref[Int],
    val releases: Ref[Int],
    val hangRelease: Ref[Boolean],
    val afterClaim: Ref[UIO[Unit]],
    val renewTimes: Ref[Chunk[Long]],
    val failDecide: Ref[Boolean],
    val claimMode: Ref[ClaimMode]
) extends CheckpointStore:
  def get(r: RunId, n: NodeId, a: Attempt) = underlying.get(r, n, a)
  def commit(c: Checkpoint) = underlying.commit(c)
  def list(r: RunId) = underlying.list(r)
  def delete(r: RunId) = underlying.delete(r)
  def bindRun(r: RunId, o: Bound) = underlying.bindRun(r, o)
  def runBinding(r: RunId) = underlying.runBinding(r)
  def rebindRun(r: RunId, e: Bound, n: Bound, why: Option[String], at: Instant) =
    underlying.rebindRun(r, e, n, why, at)
  def adoptOrphan(r: RunId, n: Bound, why: String, at: Instant) =
    underlying.adoptOrphan(r, n, why, at)
  def rebindHistory(r: RunId) = underlying.rebindHistory(r)
  def recordAttempt(a: AttemptRecord) = underlying.recordAttempt(a)
  def listAttempts(r: RunId) = underlying.listAttempts(r)
  def costs(r: RunId) = underlying.costs(r)
  def evaluateGate(r: RunId, g: NodeId, a: Attempt, required: Boolean, at: Instant) =
    underlying.evaluateGate(r, g, a, required, at)
  def gateState(r: RunId, g: NodeId, a: Attempt) = underlying.gateState(r, g, a)
  def pendingGates(r: RunId) = underlying.pendingGates(r)
  def decideGate(
      r: RunId,
      g: NodeId,
      a: Attempt,
      d: Decision,
      by: String,
      why: Option[String],
      at: Instant
  ) =
    failDecide.get.flatMap(fail =>
      if fail then ZIO.fail(StoreError.Backend("decide failed"))
      else underlying.decideGate(r, g, a, d, by, why, at)
    )
  def gateDecisions(r: RunId) = underlying.gateDecisions(r)

  def claimRun(r: RunId, holder: String, lease: Duration) =
    claims.update(_ + 1) *>
      claimMode.get.flatMap {
        case ClaimMode.Hang => ZIO.never
        case ClaimMode.Late(by) =>
          ZIO.sleep(by) *> underlying.claimRun(r, holder, lease)
        case ClaimMode.Normal =>
          underlying.claimRun(r, holder, lease).tap(_ => afterClaim.get.flatten)
      }

  def releaseRun(r: RunId, token: Long) =
    releases.update(_ + 1) *>
      hangRelease.get.flatMap(hang => if hang then ZIO.never else underlying.releaseRun(r, token))

  def renewRun(r: RunId, token: Long, lease: Duration): IO[StoreError, Renewal] =
    renewals.update(_ + 1) *>
      Clock.nanoTime.flatMap(t => renewTimes.update(_ :+ t)) *>
      script
        .modify {
          case head :: tail => (head, tail)
          case Nil => (fallback, Nil)
        }
        .flatMap {
          case Renew.Normal => underlying.renewRun(r, token, lease)
          case Renew.Fail => ZIO.fail(StoreError.Backend("renew failed"))
          case Renew.Hang => ZIO.never
          case Renew.LostTo(holder) =>
            ZIO.succeed(Renewal.Lost(Some(LeaseHolder(holder, Instant.EPOCH))))
          case Renew.LostNone => ZIO.succeed(Renewal.Lost(None))
          case Renew.Slow(by) => ZIO.sleep(by) *> underlying.renewRun(r, token, lease)
          case Renew.Uninterruptible(by) =>
            ZIO.uninterruptible(ZIO.sleep(by)) *> underlying.renewRun(r, token, lease)
          case Renew.SlowLost(by) => ZIO.sleep(by) *> ZIO.succeed(Renewal.Lost(None))
        }

object ControlledStore:
  def make(script: List[Renew] = Nil, fallback: Renew = Renew.Normal): UIO[ControlledStore] =
    for
      inner <- InMemoryStore.make
      s <- Ref.make(script)
      claims <- Ref.make(0)
      renewals <- Ref.make(0)
      releases <- Ref.make(0)
      hang <- Ref.make(false)
      hook <- Ref.make[UIO[Unit]](ZIO.unit)
      times <- Ref.make(Chunk.empty[Long])
      failDecide <- Ref.make(false)
      claimMode <- Ref.make[ClaimMode](ClaimMode.Normal)
    yield new ControlledStore(
      inner,
      s,
      fallback,
      claims,
      renewals,
      releases,
      hang,
      hook,
      times,
      failDecide,
      claimMode
    )
