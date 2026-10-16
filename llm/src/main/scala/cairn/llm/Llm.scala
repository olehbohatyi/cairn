package cairn.llm

import cairn.*
import zio.*
import zio.json.ast.Json
import zio.schema.Schema
import zio.schema.codec.JsonCodec

/**
 * A model and its price. Price lives with the model because the budget interpreter needs it at the
 * call site - a model whose cost we cannot compute cannot be budgeted. `inMicros`/`outMicros` are
 * micro-dollars per token, not cents per million: cents per million truncated a real per-token
 * price to zero (CLAUDE.md, Open decisions, cost precision). Micro-dollars are exact for this table -
 * no division, no truncation, ever, for these four numbers - and `Money.micros` is the same unit,
 * so `cost` is exact arithmetic, not a rounding.
 */
final case class Model(id: String, inMicros: Long, outMicros: Long):
  def cost(t: TokenCount): Money =
    Money(t.input * inMicros + t.output * outMicros, "USD")

object Model:
  // Check against current provider pricing before trusting a budget ceiling.
  val haiku = Model("claude-haiku-4-5", 1, 5)
  val sonnet = Model("claude-sonnet-5", 3, 15)
  val opus = Model("claude-opus-5", 15, 75)

/**
 * One call, one reply. No conversation history: every cairn node is a fresh call by design, and the
 * fresh-context verifier depends on it.
 */
final case class LlmRequest(
    model: Model,
    system: Option[String],
    prompt: String,
    maxTokens: Int,
    schema: Option[Json]
)

final case class LlmResponse(text: String, tokens: TokenCount, stopReason: Option[String])

/**
 * Six cases, split by what a caller can *do* about them. `Retryable` covers rate limits, overload
 * and transport blips because the response to all three is the same; keeping them apart bought
 * nothing.
 */
enum LlmError:
  case Retryable(reason: String)
  case Rejected(reason: String)

  /**
   * The call succeeded and was billed, but the reply did not fit the schema. Distinct from
   * `Rejected` because retrying may well work.
   */
  case Malformed(reason: String, raw: String)
  case Unauthorized

  /**
   * A status code none of the above classifications fit. Kept structured rather than folded into
   * `Rejected`'s prose, so a caller can still branch on `status` without parsing a message.
   */
  case UnexpectedStatus(status: Int, body: String)

  /**
   * cairn declined to call the provider: the request's worst-case output cost (`maxTokens` times
   * the model's output price) exceeds what was left under the run's budget. Nothing was sent and
   * nothing was billed, and no ceiling was crossed - so neither `Rejected` (the provider said no)
   * nor `GraphError.BudgetExceeded` (a ceiling was crossed). Structured so a caller can act on it:
   * lower `maxTokens`, escalate, alert. Output side only; input tokens are not bounded.
   */
  case WouldExceedBudget(worst: Money, headroom: Money)

  /**
   * cairn declined to call the provider: a budget is in force but its ceiling is in another
   * currency than the one this model prices in, so the worst case cannot be compared with what is
   * left. Nothing was sent and nothing was billed. `mismatch.a` is the model's currency and
   * `mismatch.b` the ceiling's. Added after `WouldExceedBudget`; before it, the call went out and
   * the mismatch was only reported after its spend had been committed (as
   * `GraphError.BudgetCurrencyMismatch`). It reaches the caller as
   * `NodeFailed(id, BudgetCurrencyMismatch(..))`, a second spelling of the condition the budget
   * check reports as a `GraphError`: this one is raised inside a node and cannot be the other. Only
   * `Llm.node` raises it; a custom node or an `accept` or `judge` that spends without going through
   * `Llm.node` is still caught only after its spend is committed.
   */
  case BudgetCurrencyMismatch(mismatch: CurrencyMismatch)

/** What cairn needs from a provider: one method. */
trait LlmClient:
  def complete(request: LlmRequest): IO[LlmError, LlmResponse]

/**
 * Builds [[Node.Effect]] values that call a model.
 *
 * The whole point of `structured`: one `Schema[A]` tells the provider what to emit, parses the
 * reply, and checkpoints the result. No DTO, no hand-written parser, and no way for checkpoint
 * format to drift from prompt format.
 */
final case class Llm(model: Model, maxTokens: Int = 4096, system: Option[String] = None):

  def withSystem(p: String): Llm = copy(system = Some(p))
  def withMaxTokens(n: Int): Llm = copy(maxTokens = n)

  /**
   * Output is `A` by parse, never by hope. A reply that does not fit fails the node - it never
   * yields a partially filled `A` and never falls through to a default.
   */
  def structured[I, A](id: String)(prompt: I => String)(using
      schema: Schema[A]
  ): Node.Effect[LlmClient, LlmError, I, A] =
    node(id, prompt, Some(JsonSchema.of[A]), schema) { (raw, _) =>
      JsonCodec
        .jsonDecoder(schema)
        .decodeJson(raw)
        .left
        .map(e => LlmError.Malformed(s"did not match schema: $e", raw))
    }

  /**
   * For output that genuinely is prose. Still checkpointed - `Schema[String]` is a schema like any
   * other.
   */
  def text[I](id: String)(prompt: I => String): Node.Effect[LlmClient, LlmError, I, String] =
    node(id, prompt, None, Schema.primitive[String])((raw, _) => Right(raw))

  /**
   * Refuses before any call when the worst-case output cost cannot fit what is left under the run's
   * budget (`Budget.headroom`, published by `Budget.spending`); a no-op with no budget. Equal is
   * allowed: a spend landing exactly on the ceiling is not over it. Input tokens are not bounded
   * (no tokenizer), so this is an output-side bound only. A ceiling in another currency than the
   * model's refuses the call (`LlmError.BudgetCurrencyMismatch`): the worst case cannot be
   * compared, and before this the call went out and its spend was committed before the budget's own
   * check reported the mismatch.
   */
  private def withinHeadroom: IO[LlmError, Unit] =
    val worst = model.cost(TokenCount(0, maxTokens))
    Budget.headroom.get.flatMap {
      case Some(room) =>
        worst.compare(room) match
          case Left(mismatch) => ZIO.fail(LlmError.BudgetCurrencyMismatch(mismatch))
          case Right(order) if order > 0 => ZIO.fail(LlmError.WouldExceedBudget(worst, room))
          case Right(_) => ZIO.unit
      case None => ZIO.unit
    }

  private def node[I, A](
      id: String,
      prompt: I => String,
      schemaJson: Option[Json],
      schema: Schema[A]
  )(decode: (String, Schema[A]) => Either[LlmError, A]): Node.Effect[LlmClient, LlmError, I, A] =
    Node.Effect(
      NodeId(id),
      input =>
        withinHeadroom *>
          ZIO
            .serviceWithZIO[LlmClient](
              _.complete(LlmRequest(model, system, prompt(input), maxTokens, schemaJson))
            )
            .flatMap { r =>
              // Unreachable today, not defensive: `Interpreter.effect` hands every body a fresh
              // empty accumulator and this body reports once, and a first report can never
              // mismatch. Becomes reachable once a node reports more than once per execution.
              Cost
                .report(Spend(Some(model.cost(r.tokens)), Some(r.tokens)))
                .mapError(m => LlmError.Rejected(s"currency mismatch: ${m.a} vs ${m.b}")) *>
                ZIO.fromEither(decode(r.text, schema)).mapError {
                  // A truncated tool-call/reply produces the same generic parse
                  // failure as any other malformed output. stop_reason is the
                  // only signal that distinguishes "the model was cut off" from
                  // "the model answered badly" - surface it in the message
                  // rather than making the caller dig through the raw response.
                  case LlmError.Malformed(reason, raw) if r.stopReason.contains("max_tokens") =>
                    LlmError.Malformed(s"response truncated at max_tokens; $reason", raw)
                  case other => other
                }
            },
      schema
    )

object Llm:
  val haiku = Llm(Model.haiku)
  val sonnet = Llm(Model.sonnet)
  val opus = Llm(Model.opus)
