package cairn.examples

import zio.*
import zio.test.*

import java.nio.file.{Files, Paths}

/**
 * The runnable example, offline: it runs in memory against the fixture and prints what a person
 * running it with `scala-cli` sees. It also ties the file's `scala-cli` header to the build, the
 * way `ReadmeApiSpec` ties the README: a header that names another Scala or a different cairn
 * version per module fails here.
 */
object ClaimsExampleSpec extends ZIOSpecDefault:

  private def findUp(relative: String): String =
    val start = Paths.get(java.lang.System.getProperty("user.dir")).toAbsolutePath
    Iterator
      .iterate(Option(start))(_.flatMap(d => Option(d.getParent)))
      .takeWhile(_.isDefined)
      .flatten
      .map(_.resolve(relative))
      .find(Files.exists(_))
      .map(_.toString)
      .getOrElse(relative)

  private val source = ZIO.attemptBlocking(
    new String(
      Files.readAllBytes(
        Paths.get(findUp("examples/src/main/scala/cairn/examples/ClaimsExample.scala"))
      ),
      "UTF-8"
    )
  )

  def spec = suite("the runnable claims example")(
    test("holds at the gate, then finishes once approved, in memory") {
      for
        _ <- ClaimsExample.run(Some(findUp("examples/fixtures/claims.json")))
        out <- TestConsole.output
      yield assertTrue(
        out.exists(_.startsWith("suspended at ")),
        out.exists(l => l.startsWith("resumed: ") && l.contains("ClaimDecision(true,7560"))
      )
    },
    test("without a path it reads the fixture from the classpath, so no working directory matters") {
      for
        _ <- ClaimsExample.run()
        out <- TestConsole.output
      yield assertTrue(out.exists(_.startsWith("suspended at ")))
    },
    test("its scala-cli header names the build's Scala and one cairn version") {
      for
        text <- source
        deps = text.linesIterator.filter(_.startsWith("//> using dep ")).toList
        versions = deps.map(_.split(":").last).distinct
        scalaDirective = text.linesIterator
          .find(_.startsWith("//> using scala "))
          .map(_.split(" ").last)
        build <- ZIO.attemptBlocking(
          new String(Files.readAllBytes(Paths.get(findUp("project/Dependencies.scala"))), "UTF-8")
        )
        buildScala = """scala3Version\s*=\s*"([^"]+)"""".r.findFirstMatchIn(build).map(_.group(1))
      yield assertTrue(
        deps.size == 4,
        versions == List("0.1.0-SNAPSHOT"),
        scalaDirective.nonEmpty,
        scalaDirective == buildScala
      )
    }
  )
