package cairn.llm

import cairn.TokenCount
import zio.*
import zio.http.*
import zio.json.ast.Json
import zio.test.*

/**
 * `Anthropic`'s transport layer against zio-http's in-memory `TestClient`: a real `Anthropic` over
 * a `Client` that answers from canned routes, so every arm of `decode`'s status match and of
 * `parse` runs against a raw `(status, body)` pair. `StructuredNodeSpec` stubs `LlmClient` above
 * this seam and cannot reach any of it. No socket is opened - CLAUDE.md invariant #4.
 *
 * Each test names the arm it closes.
 */
object AnthropicTransportSpec extends ZIOSpecDefault:

  private val plain = LlmRequest(Model.haiku, None, "hello", 100, None)
  private val structured = plain.copy(schema = Some(Json.Obj()))

  private def answering(response: Response): ZIO[TestClient & Client, Nothing, LlmClient] =
    for
      test <- ZIO.service[TestClient]
      _ <- test.addRoutes(Routes(Method.POST / "v1" / "messages" -> handler(response)))
      client <- ZIO.service[Client]
    yield new Anthropic(
      client,
      Config.Secret("test-key"),
      "https://api.anthropic.com",
      "2023-06-01"
    )

  private def answer(status: Status, body: String): Response =
    Response(status = status, body = Body.fromString(body))

  private def complete(status: Status, body: String, request: LlmRequest = plain) =
    answering(answer(status, body)).flatMap(_.complete(request).either)

  private def isMalformed(result: Either[LlmError, LlmResponse], reasonStart: String, raw: String) =
    result match
      case Left(LlmError.Malformed(reason, got)) => reason.startsWith(reasonStart) && got == raw
      case _ => false

  /**
   * A `Client` whose every request fails before any response exists, as a dropped connection does.
   */
  private def failingWith(error: Throwable): Client =
    ZClient.fromDriver(new ZClient.Driver[Any, Scope, Throwable]:
      def request(
          version: Version,
          method: Method,
          url: URL,
          headers: Headers,
          body: Body,
          sslConfig: Option[ClientSSLConfig],
          proxy: Option[Proxy]
      )(implicit trace: Trace): ZIO[Any, Throwable, Response] = ZIO.fail(error)

      def socket[Env1 <: Any](
          version: Version,
          url: URL,
          headers: Headers,
          app: WebSocketApp[Env1]
      )(implicit trace: Trace, ev: Scope =:= Scope): ZIO[Env1, Throwable, Response] =
        ZIO.fail(error))

  private def anthropicOver(client: Client) =
    new Anthropic(client, Config.Secret("k"), "https://api.anthropic.com", "2023-06-01")

  private val toolUse =
    """{"content":[{"type":"tool_use","input":{"a":1}}],"usage":{"input_tokens":7,"output_tokens":3},"stop_reason":"tool_use"}"""

  def spec = suite("Anthropic transport, over an in-memory Client")(
    suite("decode: status match")(
      test("401 -> Unauthorized (arm `401 | 403`)") {
        complete(Status.Unauthorized, "nope").map(r => assertTrue(r == Left(LlmError.Unauthorized)))
      },
      test("403 -> Unauthorized (arm `401 | 403`, second alternative)") {
        complete(Status.Forbidden, "nope").map(r => assertTrue(r == Left(LlmError.Unauthorized)))
      },
      test("400 -> Rejected carrying the response body (arm `400`)") {
        complete(Status.BadRequest, "bad schema").map(r =>
          assertTrue(r == Left(LlmError.Rejected("bad schema")))
        )
      },
      test("429 -> Retryable (arm `429`)") {
        complete(Status.TooManyRequests, "slow down").map(r =>
          assertTrue(r == Left(LlmError.Retryable("rate limited")))
        )
      },
      test("500 -> Retryable naming the status (arm `>= 500`)") {
        complete(Status.InternalServerError, "boom").map(r =>
          assertTrue(r == Left(LlmError.Retryable("provider returned 500")))
        )
      },
      test("529, the provider's own overloaded status -> Retryable (arm `>= 500`)") {
        complete(Status.Custom(529), "overloaded").map(r =>
          assertTrue(r == Left(LlmError.Retryable("provider returned 529")))
        )
      },
      test("404 -> UnexpectedStatus keeping status and body (catch-all arm)") {
        complete(Status.NotFound, "no such route").map(r =>
          assertTrue(r == Left(LlmError.UnexpectedStatus(404, "no such route")))
        )
      },
      test("418 -> UnexpectedStatus (catch-all arm, a status nothing else claims)") {
        complete(Status.Custom(418), "teapot").map(r =>
          assertTrue(r == Left(LlmError.UnexpectedStatus(418, "teapot")))
        )
      }
    ),
    suite("parse: the 200 branch")(
      test(
        "a forced tool call yields the tool_use input as the payload, with tokens and stop reason"
      ) {
        complete(Status.Ok, toolUse, structured).map(r =>
          assertTrue(
            r == Right(LlmResponse("""{"a":1}""", TokenCount(7, 3), Some("tool_use")))
          )
        )
      },
      test("an unstructured request yields the text block") {
        val body =
          """{"content":[{"type":"text","text":"hi there"}],"usage":{"input_tokens":2,"output_tokens":5},"stop_reason":"end_turn"}"""
        complete(Status.Ok, body).map(r =>
          assertTrue(r == Right(LlmResponse("hi there", TokenCount(2, 5), Some("end_turn"))))
        )
      },
      test("a truncated reply keeps stop_reason = max_tokens so the caller can tell") {
        val body =
          """{"content":[{"type":"text","text":"cut of"}],"usage":{"input_tokens":1,"output_tokens":100},"stop_reason":"max_tokens"}"""
        complete(Status.Ok, body).map(r =>
          assertTrue(r.toOption.flatMap(_.stopReason) == Some("max_tokens"))
        )
      },
      test("a body with no usage block reports zero tokens, not a failure") {
        val body = """{"content":[{"type":"text","text":"x"}]}"""
        complete(Status.Ok, body).map(r =>
          assertTrue(r == Right(LlmResponse("x", TokenCount(0, 0), None)))
        )
      },
      test("the first matching block wins when several are present") {
        val body =
          """{"content":[{"type":"thinking"},{"type":"text","text":"first"},{"type":"text","text":"second"}]}"""
        complete(Status.Ok, body).map(r => assertTrue(r.toOption.map(_.text) == Some("first")))
      },
      test("200 with a body that is not JSON -> Malformed keeping the raw body") {
        complete(Status.Ok, "<html>gateway</html>").map(r =>
          assertTrue(isMalformed(r, "response was not JSON", "<html>gateway</html>"))
        )
      },
      test("200 JSON with no content array -> Malformed, no block of the wanted kind") {
        complete(Status.Ok, """{"id":"msg_1"}""").map(r =>
          assertTrue(isMalformed(r, "no text block in response", """{"id":"msg_1"}"""))
        )
      },
      test(
        "a structured request whose reply has only a text block -> Malformed (wanted mismatch)"
      ) {
        val body = """{"content":[{"type":"text","text":"I refuse"}]}"""
        complete(Status.Ok, body, structured).map(r =>
          assertTrue(isMalformed(r, "no tool_use block in response", body))
        )
      },
      test("a tool_use block with no input -> Malformed rather than an empty payload") {
        val body = """{"content":[{"type":"tool_use"}]}"""
        complete(Status.Ok, body, structured).map(r =>
          assertTrue(isMalformed(r, "no tool_use block in response", body))
        )
      }
    ),
    suite("post: the request never produces a response")(
      test("a transport failure is Retryable, carrying the exception's message") {
        anthropicOver(failingWith(new java.io.IOException("connection refused")))
          .complete(plain)
          .either
          .map(r => assertTrue(r == Left(LlmError.Retryable("connection refused"))))
      },
      test("a transport failure with no message is Retryable, carrying the exception's toString") {
        anthropicOver(failingWith(new RuntimeException()))
          .complete(plain)
          .either
          .map(r => assertTrue(r == Left(LlmError.Retryable("java.lang.RuntimeException"))))
      }
    ),
    suite("the request that goes out")(
      test("carries the api key, the api version, and a forced tool call for a structured request") {
        for
          seen <- Ref.make(Option.empty[(Headers, String)])
          test <- ZIO.service[TestClient]
          _ <- test.addRoutes(
            Routes(
              Method.POST / "v1" / "messages" -> handler { (req: Request) =>
                req.body.asString.orDie
                  .flatMap(b => seen.set(Some(req.headers -> b)))
                  .as(
                    answer(Status.Ok, toolUse)
                  )
              }
            )
          )
          client <- ZIO.service[Client]
          llm = new Anthropic(
            client,
            Config.Secret("sk-test"),
            "https://api.anthropic.com",
            "2023-06-01"
          )
          _ <- llm.complete(structured)
          captured <- seen.get
          (headers, body) = captured.get
        yield assertTrue(
          headers.get("x-api-key").contains("sk-test"),
          headers.get("anthropic-version").contains("2023-06-01"),
          body.contains("\"tool_choice\""),
          body.contains("cairn_structured_output"),
          body.contains("\"model\":\"claude-haiku-4-5\"")
        )
      },
      test("an unstructured request sends no tools") {
        for
          seen <- Ref.make("")
          test <- ZIO.service[TestClient]
          _ <- test.addRoutes(
            Routes(
              Method.POST / "v1" / "messages" -> handler { (req: Request) =>
                req.body.asString.orDie
                  .flatMap(seen.set)
                  .as(
                    answer(Status.Ok, """{"content":[{"type":"text","text":"ok"}]}""")
                  )
              }
            )
          )
          client <- ZIO.service[Client]
          _ <- new Anthropic(client, Config.Secret("k"), "https://api.anthropic.com", "2023-06-01")
            .complete(plain)
          body <- seen.get
        yield assertTrue(!body.contains("\"tools\""), !body.contains("tool_choice"))
      },
      test("a base URL that does not parse is Rejected before any request is made") {
        for
          client <- ZIO.service[Client]
          result <- new Anthropic(client, Config.Secret("k"), "not a url", "2023-06-01")
            .complete(plain)
            .either
        yield assertTrue(
          result.left.exists {
            case LlmError.Rejected(reason) => reason.startsWith("bad base url")
            case _ => false
          }
        )
      }
    )
  ).provide(TestClient.layer)
