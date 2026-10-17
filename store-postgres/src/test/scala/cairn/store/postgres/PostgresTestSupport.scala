package cairn.store.postgres

import cairn.*
import com.dimafeng.testcontainers.PostgreSQLContainer
import org.testcontainers.utility.DockerImageName
import zio.*

/**
 * Shared plumbing for the specs that need a real Postgres. Requires Docker.
 *
 * Clock: zio-test's default clock never advances on its own. A spec here that waits on real time (a
 * lease heartbeat, a retry with a sleep, a poll) must run under `TestAspect.withLiveClock`, or it
 * hangs until the suite timeout and any run lease it takes never renews. `PostgresLeasePoolSpec`,
 * `PostgresRunBindingSpec` and `GateContract` do; a spec that only commits and reads needs nothing.
 */
object PostgresTestSupport:

  private val image = DockerImageName.parse("postgres:16-alpine")

  val container: ZLayer[Any, Throwable, PostgreSQLContainer] =
    ZLayer.scoped(
      ZIO.acquireRelease(
        ZIO.attemptBlocking {
          val c = PostgreSQLContainer(dockerImageNameOverride = image)
          c.start()
          c
        }
      )(c => ZIO.attemptBlocking(c.stop()).ignore)
    )

  /** At least 8, so the 8-fiber concurrency tests really hold 8 connections and race. */
  val PoolSize = 16

  def configFor(c: PostgreSQLContainer): PostgresConfig =
    // The container has no SSL; the driver's SSL probe failed intermittently during bursts of new
    // connections ("An error occurred while setting up the SSL connection"), so tests skip it.
    PostgresConfig(noSsl(c.jdbcUrl), c.username, c.password, maxPoolSize = PoolSize)

  def noSsl(jdbcUrl: String): String =
    if jdbcUrl.contains("sslmode=") then jdbcUrl
    else jdbcUrl + (if jdbcUrl.contains("?") then "&" else "?") + "sslmode=disable"

  /** A store over its own connection pool; the pool closes when `Scope` does. */
  def openStore(c: PostgreSQLContainer): ZIO[Scope, StoreError, CheckpointStore] =
    PostgresStore.layer(configFor(c)).build.map(_.get[CheckpointStore])

  val store: ZLayer[PostgreSQLContainer, StoreError, CheckpointStore] =
    ZLayer.scoped(ZIO.serviceWithZIO[PostgreSQLContainer](openStore))

  /** Container plus a store over it - the shared layer for the contract spec. */
  val containerAndStore: ZLayer[Any, Any, CheckpointStore] = container >>> store
