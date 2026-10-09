package cairn

import zio.test.*

/**
 * The two ways a run loses its lease read differently, because an operator acts differently. The
 * first reason is `Gone`, not `Deleted`: a takeover that finished and released leaves the same
 * empty row a delete does.
 */
object LeaseLostSpec extends ZIOSpecDefault:
  private val runId = RunId("r")

  def spec = suite("StoreError.LeaseLost")(
    test("a deleted run and an unconfirmed renewal are described as what they are") {
      val gone = StoreError.LeaseLost(runId, LeaseLossReason.Gone).describe
      val unconfirmed = StoreError.LeaseLost(runId, LeaseLossReason.Unconfirmed).describe
      assertTrue(
        // both causes of a gone lease are named, so nobody hunts for a delete that never happened
        gone.contains("deleted"),
        gone.contains("took it over"),
        !gone.contains("slow"),
        unconfirmed.contains("slow"),
        !unconfirmed.contains("deleted"),
        gone != unconfirmed
      )
    }
  )
