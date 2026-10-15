package cairn.examples

import cairn.*
import cairn.llm.*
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
      val text =
        if request.prompt.contains("8400") then
          """{"policyId":"P-1","amount":8400,"cause":"hail"}"""
        else """{"policyId":"P-2","amount":1200,"cause":"wind"}"""
      // 4000 in and 130 out: 4000 * 1 + 130 * 5 = 4650 micro-USD, above the 2560 worst case on purpose
      ZIO.succeed(LlmResponse(text, TokenCount(4000, 130), None))

  def run =
    ZIO
      .foreachDiscard(List(ClaimsExample.big, ClaimsExample.small))(r =>
        ClaimsExample.extract.run(r)
      )
      .provideLayer(
        ZLayer.succeed(stub) >>> RecordingLlmClient.record("examples/fixtures/claims.json")
      )
