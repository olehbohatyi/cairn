package outside

import zio.test.*

/**
 * `LeaseProbe` is a test seam and must not become API. This lives outside package `cairn` on
 * purpose: from here `private[cairn]` members must not compile. The control line proves the check
 * is not vacuous: a public member of `cairn` compiles from the same place.
 */
object LeaseProbeVisibilitySpec extends ZIOSpecDefault:

  def spec = suite("LeaseProbe visibility")(
    test("a public member of cairn compiles from outside the package (control)") {
      typeCheck("cairn.Budget").map(r => assertTrue(r.isRight))
    },
    test("LeaseProbe does not compile from outside the package") {
      typeCheck("cairn.LeaseProbe.ref").map(r => assertTrue(r.isLeft))
    },
    test("its event type does not compile from outside the package either") {
      typeCheck("cairn.LeaseProbe.FenceFired(0L, 0L)").map(r => assertTrue(r.isLeft))
    }
  )
