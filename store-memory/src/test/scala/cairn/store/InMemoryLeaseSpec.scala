package cairn.store

import cairn.*
import zio.*
import zio.test.*

/**
 * The expiry boundary of a lease, which a real clock can never land on exactly. `InMemoryStore`
 * reads ZIO's `Clock`, so `TestClock` pins it. Postgres compares `expires_at <= clock_timestamp()`
 * and its boundary cannot be tested this way: that comparison rests on the SQL text alone.
 */
object InMemoryLeaseSpec extends ZIOSpecDefault:
  private val leased = RunId("lease")

  def spec = suite("InMemoryStore leases against a controlled clock")(
    test("a lease is held until the instant it expires, and free at that instant") {
      for
        store <- InMemoryStore.make
        _ <- store.claimRun(leased, "a", 10.seconds)
        _ <- TestClock.adjust(9999.millis)
        justBefore <- store.claimRun(leased, "b", 10.seconds)
        _ <- TestClock.adjust(1.millis)
        atExpiry <- store.claimRun(leased, "b", 10.seconds)
      yield assertTrue(justBefore.isInstanceOf[Claim.Busy], atExpiry.isInstanceOf[Claim.Acquired])
    },
    test("renewing pushes the expiry out from now, not from the old expiry") {
      for
        store <- InMemoryStore.make
        claim <- store.claimRun(leased, "a", 10.seconds)
        token = claim match
          case Claim.Acquired(t) => t
          case _ => -1L
        _ <- TestClock.adjust(6.seconds)
        _ <- store.renewRun(leased, token, 10.seconds)
        _ <- TestClock.adjust(9.seconds)
        stillHeld <- store.claimRun(leased, "b", 10.seconds)
        _ <- TestClock.adjust(1.second)
        free <- store.claimRun(leased, "b", 10.seconds)
      yield assertTrue(stillHeld.isInstanceOf[Claim.Busy], free.isInstanceOf[Claim.Acquired])
    }
  )
