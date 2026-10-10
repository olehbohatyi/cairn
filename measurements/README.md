# Measurements

The harnesses and raw outputs behind the numbers in `CLAUDE.md`. Nothing here is on an sbt source
path, so nothing here runs in `sbt test`. They need Docker (testcontainers) and are meant to be
rerun, not trusted: the numbers in `CLAUDE.md` came from one machine, one container image
(`postgres:16-alpine`), and small samples.

| File | What it measures |
|---|---|
| `StallMeasurement.scala` | A lease holder's behaviour under late, hung and healthy renewals, against a claimer polling for the lease; and the cost of `renewRun` on the lease pool. |
| `NoiseMeasurement.scala` | Tick lateness and `renewRun` round trip, idle and under load (the basis of the lease floor); the parts of a hung-renewal stop; a burst of new connections with and without `sslmode=disable`. |
| `GateRaces.scala` | The gate and lease race pairs, 5000 each (1000 where a lease must expire), both orders sampled with 1 to 8 ms of jitter. |
| `results/` | The `STALL`, `RACE` and `RENEWCOST` lines from the runs quoted in `CLAUDE.md`, each with a header saying which tree and harness version produced it. |
| `results/older/` | Raw outputs of earlier measurements (graph guard cost, rebind and adopt races, resume cost). **Their harnesses were not kept**; only the outputs are. |
| `mutations/` | The scripts that applied each content mutation, ran the spec, restored the file and printed the failing tests. They match source text as it was when they ran, so most will report `SKIPPED, pattern count 0` against today's code: they are a record of method, not a runnable suite. |

## Running a harness

Copy the `.scala` file into `store-postgres/src/test/scala/cairn/store/postgres/`, run it with
`sbt "storePostgres/testOnly cairn.store.postgres.StallMeasurement"` (or `GateRaces`), read the
output lines, and delete the copy. `GateRaces` as shipped measures the store with its locks. To
reproduce the unlocked table, remove `lockRun(conn, runId)` from `evaluateGate` and `decideGate`
in `PostgresStore` first.

## What is not here

- The unjittered R8 counts (1777, 1694 and 1750 of 5000 without a lock) were printed in the session
  and not saved; `CLAUDE.md` says so.
- The first stall run (`results/stall-run1-discarded.txt`) is kept because it was wrong, and why.
- `StallMeasurement` and `GateRaces` were reconstructed from the versions that ran, after the
  originals were deleted uncommitted. They compile against the current code and were rerun against
  it: `results/stall-rerun-of-reconstructed-harness.txt` and
  `results/gate-races-locked-rerun-of-reconstructed-harness.txt` show the same pattern as the
  originals (the blocking-node overlap was 106 ms against 112 ms, the hung run stopped at 435 ms
  against 433 to 438 ms, the locked races had 0 anomalies in every pair with both orders sampled).
  The `Lost(_)` patterns in `GateRaces` differ from the original, which predates `Renewal.Lost`
  carrying a holder.
