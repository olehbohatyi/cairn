package cairn.llm

import cairn.*
import zio.*
import zio.schema.{DeriveSchema, Schema}
import zio.test.*

/**
 * The product-schema example for the graph fingerprint, as a literal, so the `\u000a` escape is
 * visible. Plain JSON would write the newline in a schema's rendering as `\n`; the format writes
 * every control character as `\u00xx`, lowercase hex, and a single canonical form is easy to break
 * by accident. Lives in `llm` for the same reason `SchemaStrictnessSpec` does: `DeriveSchema` is
 * not on `core`'s classpath.
 */
object FingerprintSchemaSpec extends ZIOSpecDefault:

  case class Person(name: String, age: Int)
  given Schema[Person] = DeriveSchema.gen

  def spec = suite("graph fingerprint, product schemas")(
    test("a product schema is embedded with its newlines written as \\u000a") {
      val graph = Node.Effect[Any, Nothing, Int, Person](
        NodeId("p"),
        _ => ZIO.succeed(Person("a", 1)),
        summon[Schema[Person]]
      )
      assertTrue(
        Fingerprint.of(graph).text ==
          "cairn-graph-fingerprint 1\n" +
          "[\"p\"]\teffect\t\"product\\u000a|--name: string\\u000a|--age: int\"\n"
      )
    },
    test("a different product schema is a Changed difference whose text shows the escape") {
      case class Other(name: String, years: Int)
      given Schema[Other] = DeriveSchema.gen
      val stored = Node.Effect[Any, Nothing, Int, Person](
        NodeId("p"),
        _ => ZIO.succeed(Person("a", 1)),
        summon[Schema[Person]]
      )
      val current = Node.Effect[Any, Nothing, Int, Other](
        NodeId("p"),
        _ => ZIO.succeed(Other("a", 1)),
        summon[Schema[Other]]
      )
      assertTrue(
        Fingerprint.compare(Fingerprint.of(stored).text, Fingerprint.of(current)) ==
          Fingerprint.Comparison.Different(
            Chunk(
              Fingerprint.Difference.Changed(
                "[\"p\"]",
                "schema",
                "\"product\\u000a|--name: string\\u000a|--age: int\"",
                "\"product\\u000a|--name: string\\u000a|--years: int\""
              )
            ),
            hidden = 0
          )
      )
    }
  )
