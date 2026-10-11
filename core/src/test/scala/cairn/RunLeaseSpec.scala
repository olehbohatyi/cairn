package cairn

import zio.*
import zio.test.*

/** `RunLease` is validated at construction, like `GraphVersion.of`. */
object RunLeaseSpec extends ZIOSpecDefault:
  def spec = suite("RunLease.of")(
    test("the defaults are valid and are a third, a sixth and the interval") {
      val lease = RunLease.of()
      assertTrue(
        lease.exists(l => l.lease == 30.seconds && l.renewEvery == 10.seconds),
        lease.exists(l => l.margin == 5.seconds && l.releaseTimeout == 10.seconds),
        // `default` is the same values without going through validation
        lease.exists(l =>
          l.lease == RunLease.default.lease &&
            l.renewEvery == RunLease.default.renewEvery &&
            l.margin == RunLease.default.margin &&
            l.releaseTimeout == RunLease.default.releaseTimeout
        )
      )
    },
    test("a non-positive lease, a blank holder and a non-positive interval are refused") {
      assertTrue(
        RunLease.of(lease = Duration.Zero).isLeft,
        RunLease.of(lease = (-1).seconds).isLeft,
        RunLease.of(holder = "  ").isLeft,
        RunLease.of(renewEvery = Some(Duration.Zero)).isLeft,
        RunLease.of(renewEvery = Some((-1).seconds)).isLeft
      )
    },
    test("an interval at or above half the lease is refused, just below is not") {
      assertTrue(
        RunLease.of(lease = 30.seconds, renewEvery = Some(15.seconds)).isLeft,
        RunLease.of(lease = 30.seconds, renewEvery = Some(20.seconds)).isLeft,
        RunLease
          .of(lease = 30.seconds, renewEvery = Some(14.seconds), margin = Some(1.second))
          .isRight
      )
    },
    test("a margin that is non-positive, or leaves no room for two renewal rounds, is refused") {
      assertTrue(
        RunLease.of(margin = Some(Duration.Zero)).isLeft,
        // two rounds of 10 s need less than lease - margin: 30 - 10 = 20 is not more than 20
        RunLease.of(margin = Some(10.seconds)).isLeft,
        RunLease.of(margin = Some(9.seconds)).isRight
      )
    },
    test("a non-positive release timeout is refused") {
      assertTrue(RunLease.of(releaseTimeout = Some(Duration.Zero)).isLeft)
    },
    test("a non-positive claim timeout is refused, and the default is the renewal interval") {
      assertTrue(
        RunLease.of(claimTimeout = Some(Duration.Zero)).isLeft,
        RunLease.of(claimTimeout = Some((-1).seconds)).isLeft,
        RunLease.of().exists(_.claimTimeout == 10.seconds)
      )
    },
    test("a lease under the floor is refused unless allowed; the floor itself is accepted") {
      assertTrue(
        RunLease.of(lease = 2999.millis).isLeft,
        RunLease.of(lease = 2999.millis, allowShortLease = true).isRight,
        RunLease.of(lease = RunLease.MinLease).isRight
      )
    },
    test("a claim timeout at or above the lease is refused") {
      assertTrue(
        RunLease.of(lease = 30.seconds, claimTimeout = Some(30.seconds)).isLeft,
        RunLease.of(lease = 30.seconds, claimTimeout = Some(31.seconds)).isLeft,
        RunLease.of(lease = 30.seconds, claimTimeout = Some(29.seconds)).isRight
      )
    }
  )
