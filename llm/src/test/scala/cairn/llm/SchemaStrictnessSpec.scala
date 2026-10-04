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
 * The last two tests pin what `Schema.ast` can and cannot tell apart, which bounds what a
 * structural graph fingerprint built from it could detect.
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
    )
  )
