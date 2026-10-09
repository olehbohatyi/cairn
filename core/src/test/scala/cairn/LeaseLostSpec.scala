package cairn

import zio.test.*

/** The two ways a run loses its lease read differently, because an operator acts differently. */
object LeaseLostSpec extends ZIOSpecDefault:
  private val runId = RunId("r")

  def spec = suite("StoreError.LeaseLost")(
    test("a deleted run and an unconfirmed renewal are described as what they are") {
      val deleted = StoreError.LeaseLost(runId, LeaseLossReason.Deleted).describe
      val unconfirmed = StoreError.LeaseLost(runId, LeaseLossReason.Unconfirmed).describe
      assertTrue(
        deleted.contains("deleted"),
        !deleted.contains("slow"),
        unconfirmed.contains("slow"),
        !unconfirmed.contains("deleted"),
        deleted != unconfirmed
      )
    }
  )
