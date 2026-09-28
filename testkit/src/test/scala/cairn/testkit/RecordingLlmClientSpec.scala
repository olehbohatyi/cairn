package cairn.testkit

import cairn.*
import cairn.llm.*
import zio.*
import zio.json.ast.Json
import zio.schema.Schema
import zio.test.*

import java.nio.file.{Files, Paths}

/**
 * `RecordingLlmClient` against stub clients and real files in a temp directory. No network - the
 * wrapped client in every record test is a stub - CLAUDE.md invariant #4.
 */
object RecordingLlmClientSpec extends ZIOSpecDefault:

  private val request = LlmRequest(Model.haiku, None, "hello", 100, None)

  private def ok(
      text: String,
      in: Long = 10,
      out: Long = 20,
      stop: Option[String] = Some("end_turn")
  ) = LlmResponse(text, TokenCount(in, out), stop)

  /**
   * A fresh directory, removed with the scope. Yields a fixture path inside it (not yet created).
   */
  private val fixture: ZIO[Scope, Nothing, String] =
    ZIO
      .acquireRelease(ZIO.attemptBlocking(Files.createTempDirectory("cairn-fixtures")).orDie)(dir =>
        ZIO.attemptBlocking {
          val entries = Files.walk(dir)
          try entries.sorted(java.util.Comparator.reverseOrder()).forEach(p => Files.delete(p))
          finally entries.close()
        }.ignore
      )
      .map(_.resolve("fixture.json").toString)

  private def counting(calls: Ref[Int], reply: LlmRequest => IO[LlmError, LlmResponse]): LlmClient =
    new LlmClient:
      def complete(r: LlmRequest): IO[LlmError, LlmResponse] = calls.update(_ + 1) *> reply(r)

  private def recording(path: String, inner: LlmClient): ZIO[Scope, LlmError, LlmClient] =
    (ZLayer.succeed[LlmClient](inner) >>> RecordingLlmClient.record(path)).build
      .map(_.get[LlmClient])

  private def replaying(path: String): ZIO[Scope, LlmError, LlmClient] =
    RecordingLlmClient.replay(path).build.map(_.get[LlmClient])

  private def writeText(path: String, text: String) =
    ZIO.attemptBlocking(Files.writeString(Paths.get(path), text)).orDie

  private def readText(path: String) =
    ZIO.attemptBlocking(Files.readString(Paths.get(path))).orDie

  private def rejectedWith[A](result: Either[LlmError, A], fragment: String): Boolean =
    result match
      case Left(LlmError.Rejected(message)) => message.contains(fragment)
      case _ => false

  private val sayNode = Llm.haiku.text[Int]("say")(i => s"say $i")

  def spec = suite("RecordingLlmClient")(
    suite("record, then replay")(
      test("a recorded call replays with text, tokens and stop reason intact") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(
            path,
            counting(calls, _ => ZIO.succeed(ok("hi", 11, 22, Some("max_tokens"))))
          )
          live <- rec.complete(request)
          rep <- replaying(path)
          replayed <- rep.complete(request)
          innerCalls <- calls.get
        yield assertTrue(
          live == ok("hi", 11, 22, Some("max_tokens")),
          replayed == live,
          innerCalls == 1
        )
      },
      test("a response with no stop reason round trips as None") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("x", stop = None))))
          _ <- rec.complete(request)
          replayed <- replaying(path).flatMap(_.complete(request))
        yield assertTrue(replayed.stopReason.isEmpty)
      },
      test(
        "a structured request whose schema holds decimals matches after a trip through the file"
      ) {
        val schema = Json.Obj(
          Chunk(
            "type" -> Json.Str("object"),
            "minimum" -> Json.Num(1.5),
            "whole" -> Json.Num(2.0)
          )
        )
        val structured = request.copy(system = Some("be brief"), schema = Some(schema))
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("""{"a":1}"""))))
          _ <- rec.complete(structured)
          rebuilt = structured.copy()
          replayed <- replaying(path).flatMap(_.complete(rebuilt))
        yield assertTrue(replayed.text == """{"a":1}""")
      },
      test("the same request made repeatedly replays its responses in the order recorded") {
        for
          path <- fixture
          n <- Ref.make(0)
          calls <- Ref.make(0)
          inner = counting(calls, _ => n.updateAndGet(_ + 1).map(i => ok(s"answer $i")))
          rec <- recording(path, inner)
          _ <- rec.complete(request)
          _ <- rec.complete(request)
          rep <- replaying(path)
          first <- rep.complete(request)
          second <- rep.complete(request)
        yield assertTrue(first.text == "answer 1", second.text == "answer 2")
      },
      test("a model repriced under the same id still matches its fixture") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("hi"))))
          _ <- rec.complete(request)
          repriced = request.copy(model = Model(Model.haiku.id, 999, 999))
          replayed <- replaying(path).flatMap(_.complete(repriced))
        yield assertTrue(replayed.text == "hi")
      },
      test("sixteen concurrent recorded calls are all kept and all replay") {
        val requests = (1 to 16).map(i => request.copy(prompt = s"prompt $i"))
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, r => ZIO.succeed(ok(s"re: ${r.prompt}"))))
          _ <- ZIO.foreachParDiscard(requests)(rec.complete)
          rep <- replaying(path)
          replayed <- ZIO.foreach(requests)(r => rep.complete(r).map(_.text))
        yield assertTrue(replayed == requests.map(r => s"re: ${r.prompt}"))
      },
      test("a reply that does not parse replays as the same Malformed, raw text included") {
        val node = Llm.haiku.structured[Int, Int]("n")(_ => "p")(using Schema.primitive[Int])
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("not a number"))))
          live <- node.run(1).provideEnvironment(ZEnvironment(rec)).either
          rep <- replaying(path)
          replayed <- node.run(1).provideEnvironment(ZEnvironment(rep)).either
        yield assertTrue(live.isLeft, live == replayed)
      }
    ),
    suite("replay fails closed")(
      test("a request that was never recorded is Rejected, not sent anywhere") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("hi"))))
          _ <- rec.complete(request)
          result <- replaying(path).flatMap(_.complete(request.copy(prompt = "other"))).either
        yield assertTrue(rejectedWith(result, "no recorded response"))
      },
      test("a request differing in any one field is a different request") {
        val base = request.copy(
          system = Some("s"),
          schema = Some(Json.Obj(Chunk("type" -> Json.Str("object"))))
        )
        val variants = List(
          "model" -> base.copy(model = Model("other-model", 1, 1)),
          "system" -> base.copy(system = Some("t")),
          "no system" -> base.copy(system = None),
          "prompt" -> base.copy(prompt = "bye"),
          "max tokens" -> base.copy(maxTokens = 101),
          "schema" -> base.copy(schema = Some(Json.Obj(Chunk("type" -> Json.Str("array"))))),
          "no schema" -> base.copy(schema = None)
        )
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("hi"))))
          _ <- rec.complete(base)
          rep <- replaying(path)
          results <- ZIO.foreach(variants)((name, r) => rep.complete(r).either.map(name -> _))
          matchedWrongly = results.collect {
            case (name, r) if !rejectedWith(r, "no recorded response") => name
          }
        yield assertTrue(matchedWrongly == Nil)
      },
      test("a request made more times than it was recorded is Rejected") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("hi"))))
          _ <- rec.complete(request)
          rep <- replaying(path)
          _ <- rep.complete(request)
          result <- rep.complete(request).either
        yield assertTrue(rejectedWith(result, "recorded 1 time(s)"))
      },
      test("a missing fixture file fails the layer with a typed error") {
        for
          path <- fixture
          result <- replaying(path).either
        yield assertTrue(rejectedWith(result, "fixture not found"))
      },
      test("a file that is not JSON fails the layer with a typed error") {
        for
          path <- fixture
          _ <- writeText(path, "{nope")
          result <- replaying(path).either
        yield assertTrue(rejectedWith(result, "not JSON"))
      },
      test("a fixture from a different version fails the layer") {
        for
          path <- fixture
          _ <- writeText(path, """{"version":2,"calls":[]}""")
          result <- replaying(path).either
        yield assertTrue(rejectedWith(result, "version 2"))
      },
      test("a call missing its response fails the layer, naming what is missing") {
        for
          path <- fixture
          _ <- writeText(path, """{"version":1,"calls":[{"request":{}}]}""")
          result <- replaying(path).either
        yield assertTrue(rejectedWith(result, "no `response`"))
      }
    ),
    suite("what record does and does not write")(
      test("a failure from the wrapped client propagates and is not recorded") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.fail(LlmError.Retryable("blip"))))
          live <- rec.complete(request).either
          replayed <- replaying(path).flatMap(_.complete(request)).either
        yield assertTrue(
          live == Left(LlmError.Retryable("blip")),
          rejectedWith(replayed, "no recorded response")
        )
      },
      test("recording starts from an empty fixture and replaces an earlier one") {
        for
          path <- fixture
          calls <- Ref.make(0)
          first <- recording(path, counting(calls, _ => ZIO.succeed(ok("old"))))
          _ <- first.complete(request)
          _ <- recording(path, counting(calls, _ => ZIO.succeed(ok("new"))))
          result <- replaying(path).flatMap(_.complete(request)).either
        yield assertTrue(rejectedWith(result, "no recorded response"))
      }
    ),
    suite("cost, through Llm.node")(
      test("a replayed call reports spend from the recorded tokens; the fixture holds no currency") {
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("done", 100000, 200000))))
          _ <- Cost.ref.locally(Spend.empty)(sayNode.run(1)).provideEnvironment(ZEnvironment(rec))
          rep <- replaying(path)
          spend <- Cost.ref
            .locally(Spend.empty)(sayNode.run(1) *> Cost.ref.get)
            .provideEnvironment(ZEnvironment(rep))
          text <- readText(path)
        yield assertTrue(
          spend == Spend(Some(Money(1_100_000, "USD")), Some(TokenCount(100000, 200000))),
          !text.contains("USD"),
          !text.contains("cents"),
          !text.contains("cost")
        )
      },
      test("repricing the model changes the replayed spend and leaves the fixture valid") {
        // Double Haiku's real per-token rate (1, 5 micro-dollars) - same $2.20 story as before the
        // unit change, just expressed in micro-dollars instead of cents.
        val repriced = Llm(Model(Model.haiku.id, 2, 10)).text[Int]("say")(i => s"say $i")
        for
          path <- fixture
          calls <- Ref.make(0)
          rec <- recording(path, counting(calls, _ => ZIO.succeed(ok("done", 100000, 200000))))
          _ <- Cost.ref.locally(Spend.empty)(sayNode.run(1)).provideEnvironment(ZEnvironment(rec))
          rep <- replaying(path)
          spend <- Cost.ref
            .locally(Spend.empty)(repriced.run(1) *> Cost.ref.get)
            .provideEnvironment(ZEnvironment(rep))
        yield assertTrue(spend.cost == Some(Money(2_200_000, "USD")))
      }
    )
  )
