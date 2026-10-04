package cairn.store.postgres

import zio.test.*

/**
 * The shared `CheckpointStore` contract against a real Postgres under testcontainers.
 *
 * Needs a Docker daemon. The same assertions run against `InMemoryStore` (`InMemoryContractSpec`),
 * so a failure here points at the SQL or the codec-through-Postgres path, not at the test logic.
 */
object PostgresContractSpec extends ZIOSpecDefault:
  def spec = CheckpointStoreContract.tests.provideShared(PostgresTestSupport.containerAndStore)
