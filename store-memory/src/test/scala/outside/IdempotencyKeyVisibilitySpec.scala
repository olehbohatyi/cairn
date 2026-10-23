package outside

import zio.test.*

/**
 * `IdempotencyKey` and `IdempotencyKey.current` are the whole public surface of the feature. The
 * setter, the `FiberRef` and the derivation stay `private[cairn]`, and the constructor is closed,
 * so a caller cannot forge a key or set one. This lives outside package `cairn` on purpose, with
 * the public accessor as the control that the check is not vacuous.
 */
object IdempotencyKeyVisibilitySpec extends ZIOSpecDefault:

  def spec = suite("IdempotencyKey visibility")(
    test("the accessor and the type compile from outside the package (control)") {
      typeCheck("cairn.IdempotencyKey.current").map(r => assertTrue(r.isRight)) &&
      typeCheck("(k: cairn.IdempotencyKey) => k.value").map(r => assertTrue(r.isRight))
    },
    test("the setter does not compile from outside the package") {
      typeCheck("cairn.IdempotencyKey.within(null)(zio.ZIO.unit)").map(r => assertTrue(r.isLeft))
    },
    test("the FiberRef does not compile from outside the package") {
      typeCheck("cairn.IdempotencyKey.ref").map(r => assertTrue(r.isLeft))
    },
    test("the derivation does not compile from outside the package") {
      typeCheck("cairn.IdempotencyKey.derive(null, null, null)").map(r => assertTrue(r.isLeft))
    },
    test("a key cannot be forged: the constructor is closed") {
      typeCheck("cairn.IdempotencyKey(\"cairn1-fake\")").map(r => assertTrue(r.isLeft))
    }
  )
