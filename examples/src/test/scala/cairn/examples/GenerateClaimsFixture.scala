package cairn.examples

import cairn.*
import cairn.llm.*
import cairn.store.InMemoryStore
import cairn.testkit.RecordingLlmClient
import zio.*

/**
 * Writes `examples/fixtures/claims.json`: the extract node's two responses, produced by a scripted
 * stub and recorded by `RecordingLlmClient.record`. No network. Run it from the repository root
 * with `sbt "examples/Test/runMain cairn.examples.GenerateClaimsFixture"`; the result is committed
 * and the acceptance spec replays it.
 */
object GenerateClaimsFixture extends ZIOAppDefault:

  private val stub: LlmClient = new LlmClient:
    def complete(request: LlmRequest): IO[LlmError, LlmResponse] =
      val p = request.prompt
      val text =
        if p.contains("P-1") then """{"policyId":"P-1","amount":8400,"cause":"hail"}"""
        else if p.contains("P-2") then """{"policyId":"P-2","amount":1200,"cause":"wind"}"""
        else if p.contains("P-3") then """{"policyId":"P-3","amount":0,"cause":"error"}"""
        // the repair claim: invalid first, valid once the loop's feedback is in the prompt
        else if p.contains("P-4") && p.contains("rejected") then
          """{"policyId":"P-4","amount":700,"cause":"window"}"""
        else if p.contains("P-4") then """{"policyId":"P-4","amount":-5,"cause":"window"}"""
        // the hopeless claim: never valid
        else """{"policyId":"P-5","amount":-1,"cause":"illegible"}"""
      // 4000 in and 130 out: 4000 * 1 + 130 * 5 = 4650 micro-USD, above the 2560 worst case on purpose
      ZIO.succeed(LlmResponse(text, TokenCount(4000, 130), None))

  /**
   * The requests are made by the example's own nodes, so the fixture holds exactly their prompts.
   */
  def run =
    (for
      _ <- ZIO.foreachDiscard(
        List(ClaimsExample.big, ClaimsExample.big, ClaimsExample.small, ClaimsExample.zero)
      )(r => ClaimsExample.extract.run(r))
      store <- InMemoryStore.make
      env = ZEnvironment[CheckpointStore](store)
      _ <- ZIO.foreachDiscard(List(ClaimsExample.repair, ClaimsExample.hopeless))(r =>
        Interpreter
          .run(ClaimsExample.repairGraph, r, RunId(r.id))
          .provideSomeEnvironment[LlmClient](_ ++ env)
          .ignore
      )
    yield ()).provideLayer(
      ZLayer.succeed(stub) >>> RecordingLlmClient.record("examples/fixtures/claims.json")
    )
