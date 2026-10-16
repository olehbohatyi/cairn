# Design note: `.github/workflows/release.yml` (no code yet)

`sbt-ci-release` publishes from CI when a tag is pushed. A tag pushed with no release workflow does nothing, and
running `sbt ci-release` from a laptop would skip the CI-secrets path the pre-release is meant to test.

## Shape

- **Trigger.** `on: push: tags: ['v*']` only. Not branches, not pull requests, not `workflow_dispatch`.
- **Gate.** A first job runs `sbt lint` and `sbt testFast` on JDK 17 and 21 (the same matrix as `ci.yml`); the publish
  job `needs:` it. A second, manual `testAll` is run before tagging, not by this workflow.
- **Publish job.** `actions/checkout` with `fetch-depth: 0` (dynver reads the tags and history; the plugin's own
  workflow is the reference: `curl -L https://raw.githubusercontent.com/sbt/sbt-ci-release/main/.github/workflows/release.yml`),
  `actions/setup-java` and `sbt/setup-sbt` pinned by SHA as in `ci.yml`, then `sbt ci-release`.
- **Secrets.** Only `PGP_SECRET`, `PGP_PASSPHRASE`, `SONATYPE_USERNAME` and `SONATYPE_PASSWORD`, the last two being the
  parts of a Central Portal user token (per the plugin's README), none of them readable by `ci.yml`.
- **Scope of the secrets.** Put them in a GitHub **environment** (for example `release`) and not in repository-wide
  secrets; give that environment required reviewers and restrict it to tags matching `v*`, so a pull request or a
  branch cannot read them. The publish job names that environment.
- **Permissions.** `contents: read` at the top level; nothing else is needed for publishing.

## Who does what

- **You, not the session:** create the GPG key and the Central Portal token and put them straight into the
  environment's secrets. They must never be pasted into chat or written to a file the session can read.
- **Namespace.** Per Central's own documentation (checked today at central.sonatype.org/register/namespace/): an
  account created by signing up with GitHub automatically gets a verified `io.github.<github username>` namespace,
  for the username used to sign up only; organisations are not automatic. So `io.github.olehbohatyi` is verified
  without a key repository if the portal account was created through the GitHub user `olehbohatyi`. If it was not,
  the page says to email Central Support. Which case this is, only the portal shows. My earlier belief that a
  verification key must be placed in a repository was wrong for this case.
- **Tags are irreversible.** A tag push triggers the publish and Central versions cannot be deleted. The session does
  not push a tag without an explicit go that names the exact tag (`v0.1.0-RC1`).

## Order of events for RC1

1. Review and push `ci.yml`; see it pass on JDK 17 and 21 (or fix it).
2. Run `testAll` by hand (local with Docker, or the workflow's `all` input).
3. Review `release.yml`; create the environment, secrets and namespace yourself.
4. Tag `v0.1.0-RC1` on a commit where 1 and 2 passed; you push the tag or give the exact-name go.
5. Wait for the artifacts to appear on Central (not instant). Run the example with `scala-cli` from `/tmp` against the
   real coordinates, with `~/.ivy2/local` for those artifacts removed or bypassed, so it resolves from Central.
6. Change the example's pin, `ClaimsExampleSpec`'s expected version and the README status line to the published
   version; then `v0.1.0` the same way.
