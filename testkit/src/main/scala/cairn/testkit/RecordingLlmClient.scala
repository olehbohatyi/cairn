package cairn.testkit

import cairn.TokenCount
import cairn.llm.*
import zio.*
import zio.json.ast.Json

import java.nio.file.{Files, NoSuchFileException, Path, Paths, StandardCopyOption}

/**
 * Record real model calls to a JSON fixture, then replay them offline.
 *
 * **Two explicit modes, no automatic switch.** [[replay]] never calls anything: a missing fixture,
 * an unrecorded request, or a request made more times than it was recorded is a typed
 * `LlmError.Rejected`, never a fall-through to a live client. An "if the file is missing, call the
 * real API" mode would make a fresh CI checkout spend money and go nondeterministic silently
 * (CLAUDE.md invariant #4). [[record]] wraps a real `LlmClient` and writes what it returns.
 *
 * **Cost is derived at replay time, not stored.** The fixture holds each response's token counts
 * and nothing money-shaped. `Llm.node` - not the client - calls `Cost.report(model.cost(tokens))`,
 * so a replayed call reports spend computed from the recorded tokens and the model's price *now*.
 * There is no currency in a fixture, so replay cannot introduce a currency mismatch; the currency
 * is whatever `Model.cost` returns. The consequence is deliberate: a test asserting an exact spend
 * follows the price table, and changes when someone updates a `Model`'s prices.
 *
 * **Matching.** A call matches on its request as sent - model id, system prompt, prompt, max tokens
 * and schema. Prices are not part of the request, so repricing a model does not invalidate a
 * fixture. The same request made repeatedly (a retry loop whose prompt does not change) gets its
 * recorded responses in the order they were recorded.
 *
 * **What is recorded.** Successful responses only. A failure from the wrapped client propagates and
 * is not written: a fixture of a transient network error would be pollution. A reply that arrives
 * but does not parse (`LlmError.Malformed`) is a *success* at this layer - the raw text is
 * recorded, and replays as the same parse failure.
 *
 * Failures reuse `LlmError.Rejected`; a sixth `LlmError` case was not added for test tooling.
 */
object RecordingLlmClient:

  private val Version = 1

  /** Replay `path`. The layer fails if the file is missing or is not a fixture this writes. */
  def replay(path: String): ZLayer[Any, LlmError, LlmClient] =
    ZLayer.fromZIO(
      load(Paths.get(path)).flatMap(calls =>
        Ref.make(Map.empty[String, Int]).map(new Replaying(group(calls), _))
      )
    )

  /**
   * Wrap the `LlmClient` in the environment and record its successful calls to `path`, starting
   * from an empty fixture: a previous fixture at `path` is replaced, so a re-record is a clean
   * slate.
   */
  def record(path: String): ZLayer[LlmClient, LlmError, LlmClient] =
    ZLayer.fromZIO(
      for
        inner <- ZIO.service[LlmClient]
        target = Paths.get(path)
        _ <- write(target, Vector.empty)
        lock <- Semaphore.make(1)
        calls <- Ref.make(Vector.empty[Call])
      yield new Recording(inner, target, lock, calls)
    )

  final private case class Call(request: Json, response: LlmResponse)

  final private class Replaying(
      recorded: Map[String, Vector[LlmResponse]],
      used: Ref[Map[String, Int]]
  ) extends LlmClient:
    def complete(request: LlmRequest): IO[LlmError, LlmResponse] =
      val key = keyOf(encodeRequest(request))
      used
        .modify { counts =>
          val n = counts.getOrElse(key, 0)
          (n, counts.updated(key, n + 1))
        }
        .flatMap { n =>
          recorded.get(key) match
            case None =>
              ZIO.fail(
                LlmError.Rejected(
                  s"no recorded response for this request (the fixture holds ${recorded.size} distinct " +
                    s"requests); re-record it, or fix the prompt. Request: ${encodeRequest(request)}"
                )
              )
            case Some(responses) =>
              ZIO
                .fromOption(responses.lift(n))
                .orElseFail(
                  LlmError.Rejected(
                    s"this request was recorded ${responses.size} time(s), but this is call number " +
                      s"${n + 1}. Request: ${encodeRequest(request)}"
                  )
                )
        }

  final private class Recording(
      inner: LlmClient,
      path: Path,
      lock: Semaphore,
      calls: Ref[Vector[Call]]
  ) extends LlmClient:
    def complete(request: LlmRequest): IO[LlmError, LlmResponse] =
      inner.complete(request).flatMap { response =>
        lock
          .withPermit(
            calls.updateAndGet(_ :+ Call(encodeRequest(request), response)).flatMap(write(path, _))
          )
          .as(response)
      }

  private def group(calls: Vector[Call]): Map[String, Vector[LlmResponse]] =
    calls.foldLeft(Map.empty[String, Vector[LlmResponse]]) { (acc, call) =>
      val key = keyOf(call.request)
      acc.updated(key, acc.getOrElse(key, Vector.empty) :+ call.response)
    }

  /** Field order is fixed, so the same request always encodes to the same text. */
  private def encodeRequest(r: LlmRequest): Json =
    Json.Obj(
      Chunk("model" -> Json.Str(r.model.id)) ++
        r.system.map(s => "system" -> Json.Str(s)) ++
        Chunk("prompt" -> Json.Str(r.prompt), "max_tokens" -> Json.Num(r.maxTokens)) ++
        r.schema.map(s => "schema" -> s)
    )

  /**
   * The matching key is the request's compact JSON text. A number matches by its printed form, so a
   * hand-edited fixture that rewrites `1.5` as `1.50` no longer matches.
   */
  private def keyOf(json: Json): String = json.toString

  private def encodeCall(call: Call): Json =
    Json.Obj(
      Chunk(
        "request" -> call.request,
        "response" -> Json.Obj(
          Chunk(
            "text" -> Json.Str(call.response.text),
            "input_tokens" -> Json.Num(call.response.tokens.input),
            "output_tokens" -> Json.Num(call.response.tokens.output)
          ) ++ call.response.stopReason.map(s => "stop_reason" -> Json.Str(s))
        )
      )
    )

  private def field(j: Json, name: String): Option[Json] = j.asObject.flatMap(_.get(name))

  private def decodeCall(j: Json): Either[String, Call] =
    for
      request <- field(j, "request").toRight("a call has no `request`")
      response <- field(j, "response").toRight("a call has no `response`")
      text <- field(response, "text").flatMap(_.asString).toRight("a response has no string `text`")
      input <- field(response, "input_tokens")
        .flatMap(_.asNumber)
        .map(_.value.longValue)
        .toRight("a response has no numeric `input_tokens`")
      output <- field(response, "output_tokens")
        .flatMap(_.asNumber)
        .map(_.value.longValue)
        .toRight("a response has no numeric `output_tokens`")
      stop = field(response, "stop_reason").flatMap(_.asString)
    yield Call(request, LlmResponse(text, TokenCount(input, output), stop))

  private def decodeFixture(text: String): Either[String, Vector[Call]] =
    for
      json <- Json.decoder.decodeJson(text).left.map(e => s"not JSON: $e")
      version <- field(json, "version")
        .flatMap(_.asNumber)
        .map(_.value.intValue)
        .toRight("no `version`")
      _ <- Either.cond(
        version == Version,
        (),
        s"fixture version $version, this reads version $Version"
      )
      calls <- field(json, "calls").flatMap(_.asArray).toRight("no `calls` array")
      decoded <- calls.foldLeft[Either[String, Vector[Call]]](Right(Vector.empty)) { (acc, j) =>
        acc.flatMap(cs => decodeCall(j).map(cs :+ _))
      }
    yield decoded

  private def load(path: Path): IO[LlmError, Vector[Call]] =
    ZIO
      .attemptBlocking(Files.readString(path))
      .mapError {
        case _: NoSuchFileException =>
          LlmError.Rejected(
            s"fixture not found: $path (record one first with RecordingLlmClient.record)"
          )
        case t => LlmError.Rejected(s"could not read fixture $path: ${t.getMessage}")
      }
      .flatMap(text =>
        ZIO.fromEither(decodeFixture(text)).mapError(e => LlmError.Rejected(s"fixture $path: $e"))
      )

  private def write(path: Path, calls: Vector[Call]): IO[LlmError, Unit] =
    val fixture = Json.Obj(
      Chunk(
        "version" -> Json.Num(Version),
        "calls" -> Json.Arr(Chunk.fromIterable(calls.map(encodeCall)))
      )
    )
    ZIO
      .attemptBlocking {
        Option(path.toAbsolutePath.getParent).foreach(Files.createDirectories(_))
        val tmp = path.resolveSibling(path.getFileName.toString + ".tmp")
        Files.writeString(tmp, Json.encoder.encodeJson(fixture, Some(2)).toString)
        Files.move(tmp, path, StandardCopyOption.ATOMIC_MOVE)
        ()
      }
      .mapError(t => LlmError.Rejected(s"could not write fixture $path: ${t.getMessage}"))
