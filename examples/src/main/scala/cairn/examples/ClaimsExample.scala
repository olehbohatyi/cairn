//> using scala 3.9.0
//> using dep io.github.olehbohatyi::cairn-core:0.1.0-SNAPSHOT
//> using dep io.github.olehbohatyi::cairn-llm:0.1.0-SNAPSHOT
//> using dep io.github.olehbohatyi::cairn-store-memory:0.1.0-SNAPSHOT
//> using dep io.github.olehbohatyi::cairn-testkit:0.1.0-SNAPSHOT
//> using resourceDir ../../../../../fixtures

package cairn.examples

import cairn.*
import cairn.llm.*
import cairn.store.InMemoryStore
import cairn.testkit.RecordingLlmClient
import zio.*
import zio.schema.{DeriveSchema, Schema}

/**
 * Scenario 1 from CLAUDE.md: an insurance claim. Extract the claim with a model, assess fraud and
 * the payout in parallel, have deterministic code audit the decision, hold anything above 5000 for
 * a human, then settle. The model answers from a recorded fixture, so this runs offline.
 *
 * Two things to know before copying this file. The `resourceDir` line points into this repository,
 * at the recorded model answers; supply your own fixture (record one with
 * `RecordingLlmClient.record`) or a real `LlmClient`. And `cairn-testkit` is a main dependency here
 * only because the example replays a fixture through `RecordingLlmClient`; an application with a
 * live client does not need it.
 *
 * Run it from any directory: publish the modules (`sbt publishLocal` at `0.1.0-SNAPSHOT`), then
 * `scala-cli run path/to/ClaimsExample.scala`. The recorded model answers are read from the
 * `fixtures` resource directory named in the header. `ClaimsAcceptanceSpec` runs the same graph
 * against Postgres and checks the first lines of this file.
 */
final case class ClaimRequest(id: String, text: String)
final case class ClaimData(policyId: String, amount: Int, cause: String)
final case class Fraud(score: Int)
final case class Estimate(payout: Int)
final case class ClaimDecision(approved: Boolean, amount: Int, rationale: String)

object ClaimsExample:

  given Schema[ClaimData] = DeriveSchema.gen[ClaimData]
  given Schema[Fraud] = DeriveSchema.gen[Fraud]
  given Schema[Estimate] = DeriveSchema.gen[Estimate]
  given Schema[ClaimDecision] = DeriveSchema.gen[ClaimDecision]

  /**
   * TEST SEAM, not part of the pattern: the specs hook into the nodes to count executions. The
   * example itself runs `graph`, which passes `Hooks.none`.
   */
  final case class Hooks(
      onFraud: UIO[Unit],
      onEstimate: UIO[Unit],
      onJudge: UIO[Unit],
      beforeSettle: UIO[Unit]
  )
  object Hooks:
    val none: Hooks = Hooks(ZIO.unit, ZIO.unit, ZIO.unit, ZIO.unit)

  type Claims = Node[LlmClient, LlmError, ClaimRequest, ClaimDecision]

  /** The model call. `maxTokens = 512` bounds its worst case at 512 * 5 = 2560 micro-USD. */
  val extract: Node.Effect[LlmClient, LlmError, ClaimRequest, ClaimData] =
    Llm.haiku
      .withMaxTokens(512)
      .structured[ClaimRequest, ClaimData]("extract")(r => s"Extract the claim as JSON: ${r.text}")

  /** The claims graph. */
  val graph: Claims = build(Hooks.none)

  /** `graph` with the test seam; the specs use it to count node executions. */
  private[examples] def build(hooks: Hooks): Claims =
    val fraud = Node.Effect[LlmClient, LlmError, ClaimData, Fraud](
      NodeId("fraud"),
      d => hooks.onFraud.as(Fraud(d.amount % 7)),
      summon
    )
    val estimate = Node.Effect[LlmClient, LlmError, ClaimData, Estimate](
      NodeId("estimate"),
      d => hooks.onEstimate.as(Estimate(d.amount * 9 / 10)),
      summon
    )
    val assess = Node.FanOut[LlmClient, LlmError, ClaimData, ClaimDecision](
      NodeId("assess"),
      NonEmptyChunk(fraud, estimate),
      // the two branches above are the only ones; a different shape is a bug and dies loudly
      // (a MatchError) instead of becoming a quiet decision
      parts =>
        (parts: @unchecked) match
          case Chunk(f: Fraud, e: Estimate) =>
            ClaimDecision(f.score < 5, e.payout, s"fraud score ${f.score}, payout ${e.payout}")
    )
    // deterministic, not a model: invariant 7
    val audit = Node.Verify[LlmClient, LlmError, ClaimData, ClaimDecision](
      NodeId("audit"),
      assess,
      new Node.Verify.Judge[LlmClient, LlmError, ClaimDecision]:
        def check(d: ClaimDecision) =
          hooks.onJudge.as(d.amount >= 0 && (!d.approved || d.amount > 0))
    )
    val approve = Node.Gate(NodeId("approve"), audit, (d: ClaimDecision) => d.amount > 5000)
    val settle = Node.Effect[LlmClient, LlmError, ClaimDecision, ClaimDecision](
      NodeId("settle"),
      d => hooks.beforeSettle.as(d),
      summon
    )
    Node.Seq(
      NodeId("claim"),
      Node.Seq(NodeId("review"), extract, approve),
      settle
    )

  /** The two claims in the fixture: the gate holds the first and passes the second. */
  val big =
    ClaimRequest("claim-big", "Hail damaged the roof of policy P-1; the repair is 8400 euros.")
  val small = ClaimRequest("claim-small", "A fence panel of policy P-2 blew down; 1200 euros.")

  /** Run `request` until it finishes or holds at the gate, then approve and finish it. */
  def run(fixture: Option[String] = None): ZIO[Any, Any, Unit] =
    (for
      store <- InMemoryStore.make
      env = ZEnvironment[CheckpointStore](store)
      first <- Interpreter
        .runOrSuspend(graph, big, RunId(big.id))
        .provideSomeEnvironment[LlmClient](_ ++ env)
      suspended <- ZIO.fromOption(first.left.toOption).orElseFail("expected the gate to hold")
      _ <- Console.printLine(s"suspended at ${suspended.pending.map(_.key.value).mkString(", ")}")
      pending <- GateDecisions.pending(RunId(big.id)).provideEnvironment(env)
      gate <- pending match
        case PendingResult.Listed(live, _) => ZIO.succeed(live.head)
        case PendingResult.RunNotBound => ZIO.fail("run not bound")
      resumed <- Interpreter
        .resume(graph, big, RunId(big.id), gate, Decision.Grant, "alice", None)
        .provideSomeEnvironment[LlmClient](_ ++ env)
      _ <- Console.printLine(s"resumed: $resumed")
    yield ()).provideSomeLayer(
      ZLayer.fromZIO(fixturePath(fixture)).flatMap(p => RecordingLlmClient.replay(p.get[String]))
    )

  /** The given file, or the `claims.json` resource copied to a temporary file. */
  private def fixturePath(requested: Option[String]): Task[String] =
    requested match
      case Some(path) => ZIO.succeed(path)
      case None =>
        ZIO
          .fromOption(Option(getClass.getResourceAsStream("/claims.json")))
          .orElseFail(new java.io.FileNotFoundException("the claims.json resource"))
          .flatMap(in =>
            ZIO.attemptBlocking {
              val tmp = java.nio.file.Files.createTempFile("claims", ".json")
              scala.util.Using.resource(in)(i =>
                java.nio.file.Files.copy(i, tmp, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
              )
              tmp.toString
            }
          )

@main def claims(): Unit =
  Unsafe.unsafe(implicit u =>
    Runtime.default.unsafe.run(ClaimsExample.run()).getOrThrowFiberFailure()
  )
