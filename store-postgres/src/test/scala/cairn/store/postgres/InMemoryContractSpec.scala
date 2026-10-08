package cairn.store.postgres

import cairn.store.InMemoryStore
import zio.test.*

/**
 * The contracts run against `InMemoryStore`. Offline. This is what validates the contracts' own
 * assertions: a failure here is a bad test, not a bad Postgres store.
 */
object InMemoryContractSpec extends ZIOSpecDefault:
  def spec =
    (CheckpointStoreContract.tests + RunBindingContract.tests + GateContract.tests)
      .provideShared(InMemoryStore.layer)
