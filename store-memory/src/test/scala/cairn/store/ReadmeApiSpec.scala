package cairn.store

import cairn.*
import zio.*
import zio.schema.Schema
import zio.test.*

import java.nio.file.{Files, Path, Paths}

/**
 * The snippet under "What exists today" in the README, compiled. If this stops compiling, that
 * snippet is wrong and must change with it.
 */
object ReadmeApiSpec extends ZIOSpecDefault:

  private given Schema[Int] = Schema.primitive[Int]

  // --- README snippet starts
  private val estimate =
    Node.Effect[Any, String, Int, Int](NodeId("estimate"), i => ZIO.succeed(i * 100), summon)
  private val approve = Node.Gate(NodeId("approve"), estimate, _ > 5000)
  private val pay = Node.Effect[Any, String, Int, Int](NodeId("pay"), i => ZIO.succeed(i), summon)
  private val claim: Node[Any, String, Int, Int] = Node.Seq(NodeId("claim"), approve, pay)

  // first call: Left(Suspended(runId, pending)) once `approve` holds. The RunId comes from the
  // request's identity, never from a random UUID.
  private def firstRun(
      runId: RunId,
      request: Int
  ): ZIO[CheckpointStore, GraphError[String], Either[Suspended, Int]] =
    RunLease.within(RunLease.default)(Interpreter.runOrSuspend(claim, request, runId))

  // later, when a human decides:
  private def decideLater(
      runId: RunId,
      request: Int
  ): ZIO[CheckpointStore, StoreError | GraphError[String], Resumed[String, Int]] =
    for
      listed <- GateDecisions.pending(runId)
      gate <- listed match
        case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
        case PendingResult.RunNotBound => ZIO.dieMessage("not bound")
      resumed <- Interpreter.resume(claim, request, runId, gate, Decision.Grant, "alice", None)
    yield resumed
  // --- README snippet ends

  def spec = suite("README API")(
    test("runOrSuspend holds at the gate, resume grants it and the run finishes") {
      val runId = RunId("claim-1")
      for
        store <- InMemoryStore.make
        env = ZEnvironment[CheckpointStore](store)
        held <- firstRun(runId, 80).provideEnvironment(env)
        resumed <- decideLater(runId, 80).provideEnvironment(env)
      yield assertTrue(held.isLeft, resumed == Resumed.Ran(Right(8000)))
    },
    test("the README snippet is the code above, whitespace aside") {
      for
        source <- read(Paths.get("store-memory/src/test/scala/cairn/store/ReadmeApiSpec.scala"))
        readme <- read(Paths.get("README.md"))
        fromSpec = between(source, "// --- README snippet starts", "// --- README snippet ends")
        fromReadme = between(
          readme.substring(readme.indexOf("## What exists today")),
          "```scala",
          "```"
        )
      yield assertTrue(
        fromSpec.nonEmpty,
        // the README shows the definitions without the spec's `private`
        normalise(fromSpec.replace("private ", "")) == normalise(fromReadme)
      )
    }
  )

  // the project root is the working directory under sbt; walk up in case it is not
  private def read(relative: Path): Task[String] =
    ZIO.attemptBlocking {
      val start = Paths.get(java.lang.System.getProperty("user.dir")).toAbsolutePath
      val found = Iterator
        .iterate(Option(start))(_.flatMap(dir => Option(dir.getParent)))
        .takeWhile(_.isDefined)
        .flatten
        .map(_.resolve(relative))
        .find(Files.exists(_))
      new String(Files.readAllBytes(found.getOrElse(start.resolve(relative))), "UTF-8")
    }

  private def between(text: String, from: String, to: String): String =
    val start = text.indexOf(from)
    if start < 0 then ""
    else
      val body = text.substring(start + from.length).dropWhile(_ != '\n')
      body.substring(0, math.max(body.indexOf(to), 0))

  private def normalise(text: String): String = text.split("\\s+").filter(_.nonEmpty).mkString(" ")
