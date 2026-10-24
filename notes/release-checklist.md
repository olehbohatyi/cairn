# 0.1.0 release checklist

Facts are from the repository as of this note; items marked "to verify" were not checked.

1. **Artifact names.** The build publishes `cairn-core`, `cairn-llm`, `cairn-store-memory`, `cairn-store-postgres`,
   `cairn-store-dbos`, `cairn-testkit` under `io.github.olehbohatyi` (README dependency block already uses them). The
   old question "`cairn-core` or `cairn`" is settled by the build in favour of the suffixed names; confirm that is the
   decision and no umbrella `cairn` artifact is wanted.
2. **Scala 3.9 reach.** Decided for 0.x (CLAUDE.md, "Publishing reach"): 3.9 artifacts cannot be consumed from Scala
   3.3 LTS. The revisit trigger written there is "before 1.0". Make it concrete: revisit when the first user on 3.3
   asks, or at 0.3, whichever is first. Measured: `core`, `llm`, `storeMemory`, `storePostgres` and `testkit` all
   compile (main code only; no tests were run) on Scala 3.3.8 (`sbt "++ 3.3.8!; core/compile; ..."`), so publishing
   from 3.3.8, which 3.3 through 3.9 consumers can read, looks possible. Beyond compilation, `core`'s own 71 tests pass on
   3.3.8 (`++ 3.3.8!; core/testOnly cairn.*`). Not run on 3.3.8: the tests of `llm` (structured-output derivation),
   `storeMemory`, `storePostgres`, `testkit` and `examples`.
3. **Version scheme.** `sbt-ci-release` with dynver: a tag `v0.1.0` yields `0.1.0`; untagged builds are
   `0.0.0+N-<sha>+<date>-SNAPSHOT`. That is why the example needs a manual `0.1.0-SNAPSHOT` override today. Decide
   explicit tags (recommended: it is what `sbt-ci-release` does) and say so in CLAUDE.md.
4. **The example's pin.** `examples/src/main/scala/cairn/examples/ClaimsExample.scala` pins `0.1.0-SNAPSHOT`, and
   `ClaimsExampleSpec` asserts exactly that. At release both change to `0.1.0`: the header and the spec's
   expected value. After the first publish the example should run from a clean checkout with no `publishLocal`.
5. **License.** Done: `LICENSE` is the standard Apache-2.0 text (11358 bytes, downloaded from
   https://www.apache.org/licenses/LICENSE-2.0.txt), matching the README and `build.sbt`. Source headers are not
   required by the license and are not proposed.
6. **Publishing credentials** (`sbt-ci-release`). Checked against the plugin's own README today: Sonatype's legacy
   OSSRH endpoint was sunset on 2025-06-30; publishing goes through the Central Portal, which needs sbt 1.11.x or
   later and sbt-ci-release 1.11.0 or later (the build has 1.11.2). CI secrets: `PGP_SECRET`, `PGP_PASSPHRASE`,
   `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`, the last two being the parts of a Central Portal user token and not
   the account password. Still to verify: that the plugin publishes from sbt 2 as the build uses it, which only a
   real tag push shows. Namespace: per Central's documentation a portal account created through GitHub gets a
   verified `io.github.<username>` automatically; whether yours was is only visible on the portal. The release
   path is in `notes/release-workflow.md`. `ci.yml` ran green on its first three
   pushes (JDK 17 and 21); there is no release workflow.
6a. **Pre-release first (decided, awaiting your sign-off).** Central releases cannot be deleted, and two things are
   unproven until a real publish: `sbt-ci-release` 1.11.2 on sbt 2, and namespace verification. Publish `v0.1.0-RC1`
   first and make `v0.1.0` the second tag. The example's pin and `ClaimsExampleSpec`'s expected version follow
   whichever version is published; the README status line changes at the same time.
6b. **POM metadata.** Central needs `homepage`, `licenses`, `developers` and `scmInfo`. `build.sbt` now sets all four.
6c. **Which projects publish.** By `publish / skip`: `root`, `cairn-store-dbos`, `cairn-examples` and `cairn-docs`
   skip; `cairn-core`, `cairn-llm`, `cairn-store-memory`, `cairn-store-postgres` and `cairn-testkit` publish.
   `testkit` should publish (the README promises `RecordingLlmClient`); `examples` should not. `cairn-testkit`
   is also a main dependency of `examples`, which is why the example's header names it.
7. **Docs build.** `sbt docs/mdoc` has not been run in this work; `docs/index.md` is the only page. Run it, and
   decide whether the README snippets that `ReadmeApiSpec` ties should instead be mdoc (CLAUDE.md names mdoc for
   this).
8. **README status.** The status line now says nothing is published, the API is unstable through 0.x, the builder
   example is the target and "What exists today" is what can be called. At release change "Nothing is published yet"
   to the published version and update the dependency block's version.
9. **`cairn-store-dbos`.** No implementation: its only file is an 8-line scaffold spec. Done: its build project now has
   `publish / skip := true`, so 0.1.0 cannot publish an empty artifact. Also done: the README module table says "planned, not built" and the
   "Relationship to other tools" paragraph says "planned". Not verifiable to this project's standard without a DBOS setup, and nothing in 0.1.0 depends on
   it. The positioning question (why not Temporal's SDK) stays open and is independent.
9b. **The example's mutation evidence.** The "committed nodes re-executed (replay ignored)" mutation is caught by
    `ClaimsAcceptanceSpec` (P1-P3, P5-P6, P7); the full table is in `measurements/claims-predictions.md`.
10. **The `Node.Effect` currency field.** See `notes/currency-field.md`. Decide before 0.1.0 if at all: a later bump
    strands any suspended run that exists by then.
11. **CI and Docker.** `.github/workflows/ci.yml` runs `sbt lint` and `testFast` (offline; for `examples` only
    `ClaimsExampleSpec`) on push and pull request, and `testAll` only when started by hand with the `all` input
    (ubuntu runners have Docker; to verify). The workflow is untested: the first push is its test. `testAll`
    (`;test` over the root aggregate) needs Docker (`storePostgres`, `ClaimsAcceptanceSpec`) and is run by hand
    before any tag.
12. **Known limits to put in front of users.** Done in the README ("Known limits"): the open window around a side effect (`IdempotencyKey.current` since 2026-10-24),
    the single-currency assumption, `FanOut` budget overshoot, graph changes under a live `RunId`, and leases.
    That section is not tied to any test.
13. **Unverified until a real tag push:** publishing from sbt 2 with `sbt-ci-release`, and namespace verification.
