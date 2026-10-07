package cairn

import zio.*
import zio.test.*

/**
 * A `GraphVersion` is a name and a version the caller bumps. Blank parts and NUL are refused at
 * construction, so `Some(version)` cannot be confused with `None` and a Postgres `TEXT` column can
 * hold it. `within` is read-only configuration like `Budget.within`: set for the effect it wraps
 * and restored afterwards, on failure too.
 */
object GraphVersionSpec extends ZIOSpecDefault:

  private def v(name: String, version: String): GraphVersion =
    GraphVersion.of(name, version).toOption.get

  def spec = suite("GraphVersion")(
    test("a name and a version are kept as given") {
      val made = GraphVersion.of("claims", "2026-10-07")
      assertTrue(made.map(g => (g.name, g.version)) == Right(("claims", "2026-10-07")))
    },
    test("a blank or NUL-containing name or version is refused") {
      assertTrue(
        GraphVersion.of("", "1").isLeft,
        GraphVersion.of("   ", "1").isLeft,
        GraphVersion.of("claims", "").isLeft,
        GraphVersion.of("claims", " \t").isLeft,
        GraphVersion.of("cla\u0000ims", "1").isLeft,
        GraphVersion.of("claims", "1\u0000").isLeft
      )
    },
    test("within sets the version for the effect it wraps and restores it afterwards") {
      for
        before <- GraphVersion.ref.get
        inside <- GraphVersion.within(v("claims", "3"))(GraphVersion.ref.get)
        after <- GraphVersion.ref.get
      yield assertTrue(before.isEmpty, inside == Some(v("claims", "3")), after.isEmpty)
    },
    test("an inner within replaces the outer one, and the outer is back after it") {
      GraphVersion.within(v("claims", "3")) {
        for
          inner <- GraphVersion.within(v("claims", "4"))(GraphVersion.ref.get)
          outer <- GraphVersion.ref.get
        yield assertTrue(inner == Some(v("claims", "4")), outer == Some(v("claims", "3")))
      }
    },
    test("the version is restored when the wrapped effect fails") {
      for
        failed <- GraphVersion.within(v("claims", "3"))(ZIO.fail("boom")).either
        after <- GraphVersion.ref.get
      yield assertTrue(failed == Left("boom"), after.isEmpty)
    }
  )
