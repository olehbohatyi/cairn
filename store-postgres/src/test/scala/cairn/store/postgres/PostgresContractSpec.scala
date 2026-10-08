package cairn.store.postgres

import zio.test.*

/**
 * The shared `CheckpointStore` contracts against a real Postgres under testcontainers. Needs a
 * Docker daemon. The same assertions run against `InMemoryStore` (`InMemoryContractSpec`), so a
 * failure here points at the SQL or the codec-through-Postgres path, not at the test logic.
 *
 * The store is built over a pool of `PostgresTestSupport.PoolSize` (16) connections, at least the 8
 * fibers the concurrency tests start, so those races really happen.
 */
object PostgresContractSpec extends ZIOSpecDefault:
  def spec =
    (CheckpointStoreContract.tests + RunBindingContract.tests + GateContract.tests)
      .provideShared(PostgresTestSupport.containerAndStore)
