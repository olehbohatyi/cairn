package cairn

import zio.test.*

/**
 * The derivation of an `IdempotencyKey`: its format, that it is injective over the parts, and a few
 * literals pinned so that a change to the format fails here and cannot pass unnoticed (a change
 * makes every run in flight produce keys a provider has not seen). The literals were computed by an
 * independent implementation (Python's `hashlib` and `struct`: big-endian 32-bit length, UTF-8
 * bytes, per text part, then the 32-bit attempt), not by this code.
 */
object IdempotencyKeyDerivationSpec extends ZIOSpecDefault:

  private def key(run: String, storeKey: String, attempt: Int): String =
    IdempotencyKey.derive(RunId(run), NodeId(storeKey), Attempt(attempt)).value

  def spec = suite("IdempotencyKey derivation")(
    test("pinned literals, computed outside this code base") {
      assertTrue(
        key("run-1", "claim#0/review#1/approve", 2) ==
          "cairn1-82b1ec9a93d38dc095b4d21af7ea7860b68788fc82965af2a688a0eb7d88793f",
        key("run-1", "a/b~c", 0) ==
          "cairn1-63d1721a70a6bba91e20c6c3e6af027e8b561e7c77efed88e23abdb3077ad0be",
        key("", "", 0) ==
          "cairn1-15ec7bf0b50732b49f8228e07d24365338f9e3ab994b00af08e5a3bffe55fd8b",
        key("é", "x", 1) ==
          "cairn1-cda74728b717bc8dcc15e1d39f9244e68f2c2de2833ec37f5f132495b427a6db"
      )
    },
    test("the shape: the version prefix and 64 lowercase hex characters") {
      val k = key("r", "n", 0)
      assertTrue(
        k.startsWith(IdempotencyKey.Version + "-"),
        k.length == IdempotencyKey.Version.length + 1 + 64,
        k.drop(IdempotencyKey.Version.length + 1).forall(c => "0123456789abcdef".contains(c))
      )
    },
    test("injective over the parts, including text that tries to forge a neighbouring triple") {
      val texts = List("", "a", "a/b", "a\u0000", "é", "ab", "b", "/", "~judge", "0")
      val keys =
        for
          run <- texts
          storeKey <- texts
          attempt <- List(0, 1, 2)
        yield (run, storeKey, attempt) -> key(run, storeKey, attempt)
      assertTrue(keys.map(_._2).distinct.size == keys.size, keys.size == 300)
    },
    test("the same triple gives the same key, each time") {
      assertTrue(key("r", "n", 3) == key("r", "n", 3))
    },
    test(
      "it carries nothing a caller could read back: the value is not a function of the text's length alone"
    ) {
      assertTrue(key("ab", "c", 0) != key("a", "bc", 0), key("a", "bc", 0) != key("abc", "", 0))
    }
  )
