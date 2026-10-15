# 0.1.0 release checklist

Facts are from the repository as of this note; items marked "to verify" were not checked.

1. **Artifact names.** The build publishes `cairn-core`, `cairn-llm`, `cairn-store-memory`, `cairn-store-postgres`,
   `cairn-store-dbos`, `cairn-testkit` under `io.github.olehbohatyi` (README dependency block already uses them). The
   old question "`cairn-core` or `cairn`" is settled by the build in favour of the suffixed names; confirm that is the
   decision and no umbrella `cairn` artifact is wanted.
2. **Scala 3.9 reach.** Decided for 0.x (CLAUDE.md, "Publishing reach"): 3.9 artifacts cannot be consumed from Scala
   3.3 LTS. The revisit trigger written there is "before 1.0". Make it concrete: revisit when the first user on 3.3
   asks, or at 0.3, whichever is first. Unmeasured: whether `core` compiles on 3.3.8 at all; try it once before
   deciding, because the cost may be zero.
3. **Version scheme.** `sbt-ci-release` with dynver: a tag `v0.1.0` yields `0.1.0`; untagged builds are
   `0.0.0+N-<sha>+<date>-SNAPSHOT`. That is why the example needs a manual `0.1.0-SNAPSHOT` override today. Decide
   explicit tags (recommended: it is what `sbt-ci-release` does) and say so in CLAUDE.md.
4. **The example's pin.** `examples/src/main/scala/cairn/examples/ClaimsExample.scala` pins `0.1.0-SNAPSHOT`, and
   `ClaimsExampleSpec` asserts exactly that. At release both change to `0.1.0`: the header and the spec's
   expected value. After the first publish the example should run from a clean checkout with no `publishLocal`.
5. **License.** README and `build.sbt` say Apache 2.0, but there is no `LICENSE` file in the repository. Add the
   standard Apache-2.0 text. (Source headers are not required by the license; not proposed.)
6. **Publishing credentials** (`sbt-ci-release`): GPG signing key and passphrase, and Sonatype credentials, as CI
   secrets. To verify: Sonatype's current hosting (the Central Publisher Portal replaced the old OSSRH), whether
   `sbt-ci-release` 1.11.2 on sbt 2 publishes to it, and namespace verification for `io.github.olehbohatyi`. There is
   no CI configuration (`.github/workflows`) in the repository at all yet: the release needs a workflow that runs
   `testFast` (no Docker needed) or `testAll` (Docker, available on GitHub's Ubuntu runners; to verify) and then
   `ci-release` on a tag.
7. **Docs build.** `sbt docs/mdoc` has not been run in this work; `docs/index.md` is the only page. Run it, and
   decide whether the README snippets that `ReadmeApiSpec` ties should instead be mdoc (CLAUDE.md names mdoc for
   this).
8. **README status.** Line 7 says "Nothing is published yet. This README describes the target API and is written
   before the implementation". Both halves are now wrong or about to be. Update at release; until then keep the
   "What exists today" section as the honest part.
9. **`cairn-store-dbos`.** The module has no implementation: its only file is an 8-line scaffold spec. The README's
   module table lists it as "teams already running DBOS" and "Relationship to other tools" says it delegates to
   DBOS. Recommendation: mark it "planned, not built" in both places (or drop the row), and do not publish an empty
   artifact. It cannot be verified to this project's standard without a DBOS setup, and nothing in 0.1.0 depends on
   it. The positioning question (why not Temporal's SDK) stays open and is independent.
10. **The `Node.Effect` currency field.** See `notes/currency-field.md`. Decide before 0.1.0 if at all: a later bump
    strands any suspended run that exists by then.
11. **CI and Docker.** `testAll` is `;test` over the root aggregate and includes the Docker specs; `testFast` is the
    offline set and, for `examples`, runs only its two offline specs. Nothing runs either in CI yet.
12. **Known limits to put in front of users** (all in CLAUDE.md, none in the README yet beyond the yield rule):
    the idempotency-key open window, the single-currency assumption, `FanOut` budget overshoot, one `RunId` per
    graph invocation, rebinding on any graph change under a live `RunId`, and the lease floor.
