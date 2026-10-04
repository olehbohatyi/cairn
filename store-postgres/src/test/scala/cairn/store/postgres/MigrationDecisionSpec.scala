package cairn.store.postgres

import zio.test.*

import PostgresStore.{decide, Migration, SchemaVersion}

/**
 * The whole decision table behind `PostgresStore.migrate`, offline: what it does for every
 * combination of (stamp, tables present). No Docker; the end-to-end behaviour is in
 * `PostgresSchemaStampSpec`.
 */
object MigrationDecisionSpec extends ZIOSpecDefault:
  def spec = suite("migration decision")(
    test("an empty database is created and stamped") {
      assertTrue(decide(None, tables = false) == Migration.Fresh)
    },
    test("tables with no stamp are rejected, not adopted") {
      assertTrue(decide(None, tables = true) == Migration.Mismatch(None))
    },
    test("this build's stamp proceeds, with or without tables") {
      assertTrue(
        decide(Some(SchemaVersion), tables = true) == Migration.Existing,
        decide(Some(SchemaVersion), tables = false) == Migration.Existing
      )
    },
    test("any other stamp is rejected, older or newer") {
      assertTrue(
        decide(Some(SchemaVersion + 1), tables = true) == Migration.Mismatch(
          Some(SchemaVersion + 1)
        ),
        decide(Some(SchemaVersion - 1), tables = true) == Migration.Mismatch(
          Some(SchemaVersion - 1)
        ),
        decide(Some(SchemaVersion + 1), tables = false) == Migration.Mismatch(
          Some(SchemaVersion + 1)
        )
      )
    }
  )
