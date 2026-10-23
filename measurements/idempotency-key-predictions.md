# Idempotency key: predictions, written before the code

Date: 2026-10-24. Committed before any implementation. Verdicts are appended below the line that
says RESULTS, never edited above it. Design: `notes/idempotency-key-design.md` (approved 2026-10-24:
`IdempotencyKey` and `IdempotencyKey.current`, `Option` when absent, a fixed-length versioned hex hash,
set only on a cache miss).

## What will be built

A public opaque `IdempotencyKey` with `value`, and `IdempotencyKey.current: UIO[Option[IdempotencyKey]]`.
A `private[cairn]` `FiberRef`, set only with `locally` around the body of an `Effect` on a cache miss
and around the compute of an `accept` or a `judge`. The key is `cairn1-` plus the SHA-256 (64 lowercase
hex characters) of an injective, length-prefixed UTF-8 encoding of `(runId, store key, attempt)`, where
the store key is the qualified, encoded key the checkpoint already uses (a verdict key for an
`accept` or `judge`). No change to `Effect.run`, the ADT, `GraphError` or any existing signature.

## Predictions

1. Across a crash and resume, in process (a store that fails the commit once after the body ran): the
   key the body sees on the resume equals the key it saw first. Expected: equal.
2. Per attempt and per position: three iterations of one `Loop` body give three distinct keys; two
   `Seq` siblings sharing a literal id, and two to four `FanOut` branches sharing a literal id, give
   pairwise distinct keys. Expected: all distinct.
3. Across runs: the same graph under two `RunId`s gives different keys. Expected: different.
4. Two holders of one run (the `OverlapSpec` shape) compute the same key for the node both reach.
   Expected: equal.
5. After a SIGKILL (the child-JVM harness): the child records the key from inside the body, after the
   body started and before the commit, and is killed; the parent resumes and its body sees the same
   key. This is the claim the feature exists for. Expected: equal in 10 of 10 local repetitions. If it
   fails, I expect the harness (timing) to be at fault before the derivation, because the derivation
   uses nothing JVM-specific; that is a guess, and a failure is reported with its trace before any fix.
6. Outside a run: `current` is `None` when a node's `run` is called directly and when called from the
   caller's own fiber; after a run that succeeded, one that failed and one that was interrupted, the
   caller's `current` is `None` again. Expected: `None` in all four cases.
7. An `accept` and a `judge` that call `current` see keys of their own, distinct from their owner's
   node key and from each other. Expected: distinct.
8. A literal key pinned for one fixed `(runId, store key, attempt)`. No prediction of the value. Expected:
   the same literal on JDK 17 and JDK 21, on the laptop and on the hosted runner.
9. Mutations, each run against the new specs, each required to fail a test. (a) the attempt left out of
   the derivation: the per-attempt `Loop` test fails. (b) the plain node id in place of the store key:
   the position test fails. (c) the `RunId` left out: the cross-run test fails. (d) `set` in place of
   `locally`: the leak test fails. (e) the ref restored on success only: the leak test after a failed
   and an interrupted run fails. (f) `current` returning a key outside a run: the outside-a-run test
   fails. Expected: six of six caught.
10. Visibility: the setter does not compile from a package outside `cairn`, and `IdempotencyKey.current`
    does (the control). Expected: as stated.
11. Cost: the storeMemory groups keep their times within one second, and every existing test still
    passes (core 71, llm 66, storeMemory 146, storeDbos 1, testkit 18, examples 21, storePostgres 229).
12. A fresh hosted run after the push is green on both JDKs and in the `all` job, the SIGKILL test
    included.

## A mutation from the design note that I expect cannot be killed, and what replaces it

The note listed "the ref set on replay too" as a mutation. I predict it is an equivalent mutant: on a
replay no user code runs, so nothing can read `current` while the ref is set, and no test can tell. I
will still try it, and if I am wrong I will say so; if it survives, that is a finding, not a gap in the
tests. The mutation (e) above (restoring on success only) replaces it, because it is observable.

## Where I think I could be wrong

- `FanOut` branches are forked fibers that inherit the parent's `FiberRef` values and copy them back
  on `join`. I predict no leak because the value is only ever set with `locally`, the same discipline as
  `Cost.ref` and `Budget.ref`, and the leak test checks the caller's fiber after a `FanOut`. A miss here
  would mean the precedent does not carry over.
- A `Loop` body inside a `Gate` or a `Verify` is the deepest nesting; the position test uses it.
- The SIGKILL test is the one most likely to be flaky, for harness reasons, not derivation reasons.
- A key must be identical for a body that ran, was killed and ran again; it must not be identical for
  `store.delete(runId)` followed by a restart under the same `RunId` if the caller wants a redo. By
  design it is identical, so a deliberate redo needs a new `RunId`; that is a documented limit, not a
  prediction about a test.

## What counts as done

All of the above pass, the mutation table is six of six plus the replay mutant reported either way, the
SIGKILL test passes 10 of 10 locally and on the fresh hosted `all` run, `lint` and `testAll` are clean,
and only then do the README and `CLAUDE.md` change from "planned" to "built".

RESULTS
