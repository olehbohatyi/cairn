package cairn.llm

import zio.schema.{DeriveSchema, Schema}
import zio.test.*

/**
 * Pins behaviour of zio-schema 1.8.7 that cairn leans on but does not own, so an upgrade that
 * changes it fails here instead of silently changing what a resumed run does.
 *
 * `Interpreter` replays a checkpoint with `outputSchema.fromDynamic(committed.value)`. These tests
 * record what that does when a node's output type has changed since the value was committed: today
 * every record change fails, even an added `Option` field, so a run suspended before a deploy
 * cannot resume across one (CLAUDE.md, Open decisions, graph identity under a reused `RunId`). The
 * case against fingerprinting each checkpoint rests on this strictness - if it relaxes, that case
 * needs revisiting.
 *
 * The last two tests of the second suite pin what `Schema.ast` can and cannot tell apart, which
 * bounds what a structural graph fingerprint built from it could detect. The third suite pins the
 * literal rendering of each shape a stored fingerprint would contain: the canonical text embeds
 * `ast.toString` as is, so a zio-schema change to any of these strings reads as a format change for
 * every stored run. If one of them fails after an upgrade, `Fingerprint.Version` must be bumped,
 * and a stored fingerprint of an older version is a typed `FormatChanged` rejection that needs an
 * explicit `rebind`, never a silent adoption. The renderings are not a regular tree format (see the
 * last test), so they are compared as opaque text and never parsed.
 *
 * Lives in `llm`, not `core` where `Interpreter` is, only because `DeriveSchema` is not on `core`'s
 * classpath (`core` depends on `zio-schema` alone; `zio-schema-derivation` reaches `llm` through
 * `zio-schema-json`). Checked: a `DeriveSchema.gen` in a `core` test does not compile.
 */
object SchemaStrictnessSpec extends ZIOSpecDefault:

  case class V1(name: String, age: Int)
  case class Renamed(fullName: String, age: Int)
  case class TypeChanged(name: String, age: Long)
  case class AddedOpt(name: String, age: Int, nick: Option[String])
  case class AddedReq(name: String, age: Int, nick: String)
  case class Removed(name: String)
  case class Reordered(age: Int, name: String)
  case class SameShape(name: String, age: Int)
  enum E1:
    case A, B
  enum E2:
    case A, C
  sealed trait Shape
  case class Circle(r: Double) extends Shape
  case class Rect(w: Double, h: Double) extends Shape
  case class Tree(v: Int, kids: List[Tree])
  case class RenamedTree(v: Int, kids: List[RenamedTree])
  case class Mixed(
      a: Option[Int],
      b: List[String],
      c: Map[String, Int],
      d: Either[String, Int],
      e: (Int, String)
  )

  given Schema[V1] = DeriveSchema.gen
  given Schema[Renamed] = DeriveSchema.gen
  given Schema[TypeChanged] = DeriveSchema.gen
  given Schema[AddedOpt] = DeriveSchema.gen
  given Schema[AddedReq] = DeriveSchema.gen
  given Schema[Removed] = DeriveSchema.gen
  given Schema[Reordered] = DeriveSchema.gen
  given Schema[SameShape] = DeriveSchema.gen
  given Schema[E1] = DeriveSchema.gen
  given Schema[E2] = DeriveSchema.gen
  given Schema[Shape] = DeriveSchema.gen
  given Schema[Circle] = DeriveSchema.gen
  given Schema[Rect] = DeriveSchema.gen
  given Schema[Tree] = DeriveSchema.gen
  given Schema[RenamedTree] = DeriveSchema.gen
  given Schema[Mixed] = DeriveSchema.gen

  /** `true` if a value committed under `A`'s schema still decodes through `B`'s. */
  private def decodes[A, B](a: A)(using sa: Schema[A], sb: Schema[B]): Boolean =
    sb.fromDynamic(sa.toDynamic(a)).isRight

  private def ast[A](using s: Schema[A]): String = s.ast.toString

  def spec = suite("zio-schema behaviour cairn relies on")(
    suite("a committed value, decoded through a changed schema")(
      test("a renamed field fails") {
        assertTrue(!decodes[V1, Renamed](V1("a", 1)))
      },
      test("a changed field type fails") {
        assertTrue(!decodes[V1, TypeChanged](V1("a", 1)))
      },
      test("an added Option field fails") {
        assertTrue(!decodes[V1, AddedOpt](V1("a", 1)))
      },
      test("an added required field fails") {
        assertTrue(!decodes[V1, AddedReq](V1("a", 1)))
      },
      test("a removed field fails") {
        assertTrue(!decodes[V1, Removed](V1("a", 1)))
      },
      test("reordered fields fail") {
        assertTrue(!decodes[V1, Reordered](V1("a", 1)))
      },
      test("a committed Some does not decode through Option[Option[...]], a committed None does") {
        // Measured: the fingerprint cannot tell the two schemas apart (identical text), so this is
        // all that stands between them, and it only catches a committed Some.
        assertTrue(
          !decodes[Option[Int], Option[Option[Int]]](Some(3)),
          decodes[Option[Int], Option[Option[Int]]](None)
        )
      },
      test("an enum case that still exists decodes; a renamed one fails") {
        assertTrue(decodes[E1, E2](E1.A), !decodes[E1, E2](E1.B))
      },
      test("an identical shape under another class decodes") {
        assertTrue(decodes[V1, SameShape](V1("a", 1)))
      }
    ),
    suite("Schema.ast as fingerprint input")(
      test("names, field names and field order are visible; the class name is not") {
        assertTrue(
          ast[V1] == "product\n|--name: string\n|--age: int",
          ast[V1] != ast[Renamed],
          ast[V1] != ast[Reordered],
          ast[V1] != ast[AddedOpt],
          ast[V1] == ast[SameShape]
        )
      },
      test("a transformed schema looks like its underlying one") {
        val transformed = Schema.primitive[Int].transform[Long](_.toLong, _.toInt)
        assertTrue(transformed.ast.toString == Schema.primitive[Int].ast.toString)
      }
    ),
    suite("the renderings a stored fingerprint would contain")(
      test("a product") {
        assertTrue(ast[V1] == "product\n|--name: string\n|--age: int")
      },
      test("an enum of case objects, blank lines included") {
        assertTrue(ast[E1] == "enum\n|--A: record\n\n|--B: record\n")
      },
      test("an enum whose cases carry data, nested one level deeper") {
        assertTrue(
          ast[Shape] ==
            "enum\n|--Circle: record\n|----r: double\n|--Rect: record\n|----w: double\n|----h: double"
        )
      },
      test("an Option: a prefix on a primitive, a suffix on a product") {
        assertTrue(
          ast[Option[Int]] == "?int",
          ast[Option[V1]] == "product?\n|--name: string\n|--age: int"
        )
      },
      test("a List") {
        assertTrue(ast[List[Int]] == "list\n|--item: int")
      },
      test("a Map") {
        assertTrue(ast[Map[String, Int]] == "map\n|--keys: string\n|--values: int")
      },
      test("an Either") {
        assertTrue(ast[Either[String, Int]] == "either\n|--left: string\n|--right: int")
      },
      test("a tuple") {
        assertTrue(ast[(Int, String)] == "tuple\n|--left: int\n|--right: string")
      },
      test("an Option inside a List and a List inside an Option") {
        assertTrue(
          ast[List[Option[Int]]] == "list\n|--item: ?int",
          ast[Option[List[Int]]] == "list?\n|--item: int"
        )
      },
      test("a nested Option is indistinguishable from a single one: a blind spot, pinned") {
        assertTrue(ast[Option[Option[Int]]] == ast[Option[Int]])
      },
      test("a recursive type, the self-reference rendered as a ref to the root, no class name") {
        assertTrue(
          ast[Tree] == "product\n|--v: int\nkids: list\n|--item: {ref#ROOT}",
          ast[RenamedTree] == ast[Tree]
        )
      },
      test("a record mixing them: list and map fields carry no prefix, either and tuple do") {
        assertTrue(
          ast[Mixed] ==
            "product\n|--a: ?int\nb: list\n|--item: string\nc: map\n|--keys: string\n|--values: int\n" +
            "|--d: either\n|----left: string\n|----right: int\n|--e: tuple\n|----left: int\n|----right: string"
        )
      }
    )
  )
