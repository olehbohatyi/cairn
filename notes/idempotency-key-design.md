# Design note: an idempotency key for node bodies (no code)

Status: built on 2026-10-24, approved with `Option` when absent, a versioned hash and the key set only on a
cache miss. Kept as the design record; what was built, tested and measured is under "The idempotency key" in
CLAUDE.md's Open decisions and in `measurements/idempotency-key-predictions.md`. The note's "ref set on replay
too" mutation is an equivalent mutant (CLAUDE.md gives the reason).

## Why

The "known open window" (CLAUDE.md) is a node whose side effect landed but whose checkpoint did
not: the node runs again. The docs promised every `Effect` an idempotency key derived from
`(runId, nodeId, attempt)`. It does not exist (found 2026-10-23): `Effect.run` is `I => ZIO[R, E, O]`
and nothing else reaches the body. Today the caller can derive a key from the `RunId` it supplies and
its own node id, but not from the attempt, and not safely when ids repeat at different positions.

## Shape

- One new public type, `IdempotencyKey`, an opaque string with a `value`.
- One public read-only accessor, `IdempotencyKey.current`, which returns the key of the node body
  that is executing. Outside a run it returns "none" (an `Option`), not a defect: a body, a test
  helper or a REPL call can ask without crashing. A convenience that dies when absent is not
  proposed; invariant #3 keeps defects out of the public contract.
- Not a change to `Node.Effect`, to `Effect.run`'s type, to the six-case ADT, to `GraphError` or
  to any existing signature. The fingerprint is unaffected: a key is not structure.
- The interpreter sets a `private[cairn]` `FiberRef` around the body with `locally`, the precedent of
  `Cost.ref` (invariant #8) and `Budget.ref`: set only through `locally`, so it is restored on success,
  failure and interruption. The accessor reads it. Nothing in the public API can set it.
- Set only on a cache miss: a replay never calls the body (checkpoint contract), so it needs no key.
- `accept` and `judge` bodies are also effects with side effects (an LLM call). They get a key too,
  derived from their own verdict key (`<owner>/~accept`, `<owner>/~judge`), so a retried judge call can
  be deduplicated the same way.

## Derivation

From `(runId, encoded store key, attempt)`, not the plain node id. The store key is
`Path.qualify(node id)` after the injective encoding (`PathEncodingSpec` enumerates 5652 keys,
pairwise distinct), so two nodes sharing a literal id at different positions get different keys, and a
verdict key cannot collide with a node key. `attempt` is the logical loop iteration, the same number
that already separates checkpoint rows.

Format: an injective encoding of the three parts (length-prefixed, so a `/` or `:` inside a `RunId`
cannot forge another triple), hashed with SHA-256 and written as a fixed-length lowercase hex string
with a version prefix, for example `cairn1-` plus 64 hex characters. A hash gives a fixed length and a safe
character set for providers (Stripe's limit is 255 characters), at the cost of not being readable;
the components are never exposed, so a key cannot be parsed back. The format is a stability promise:
changing it makes every in-flight run produce new keys, which a provider reads as new requests, so a
change is a breaking one and the prefix carries a version.

## How `FanOut` branches and `Loop` iterations see it

- Each branch runs as its own fiber at its own position, and each `Effect` inside it sets the ref
  around its own body, so branches see different keys, and a branch's key does not leak to a sibling.
  A forked fiber inherits the parent's value at fork time, and the per-`Effect` `locally` replaces it
  for the body and restores it after.
- A `Loop` runs its body once per attempt, with the attempt in the derivation, so iteration 0 and 1 of
  the same body get different keys, and a crash-and-resume that replays iteration 0 and re-runs
  iteration 1 gives iteration 1 the same key it would have had.
- A `Gate`, `Verify` or `Seq` only changes the path; their inner effects derive from the qualified key.
- Default `FiberRef` semantics copy a child's value back to the parent on `join`. Because the value is
  only ever set with `locally`, what is copied back is the value before the node, and a test checks it.

## What it covers, and what it does not

- Covered: a crash after the side effect and before the commit. The resumed run recomputes the same
  position and the same attempt, so the body gets the same key, and a provider that honours keys
  (Stripe, an upsert on a unique column) deduplicates the repeat. The overlapping holders of a lease
  also compute the same key, so the duplicate they produce is deduplicated the same way.
- Not covered: a replay (the body does not run); a provider that does not honour keys (SES: needs a
  dedupe table of the caller's own); keys that expire at the provider (Stripe's keys expire after
  about a day, so a run resumed after a long suspension may repeat a call the provider has forgotten);
  a body that ignores the key; `store.delete(runId)` followed by a restart under the same `RunId`, which
  yields the same keys by design, so a deliberate redo needs a new `RunId`; a `rebind` that moves a
  node, which changes its position and so its key, as it already re-runs and re-bills the node.
- It does not make `Unconfirmed` safe; it gives the caller the means to make the node safe.

## Tests planned

1. The key a body sees is identical across a crash and resume: a store that fails the commit once
   after the body ran, the key recorded on the first run equals the one on the resume.
2. It differs per attempt (two iterations of one `Loop` body) and per position (two `Seq` siblings and
   two `FanOut` branches sharing a literal id).
3. Two holders of one run (`OverlapSpec`) compute the same key for the node both reach.
4. Outside a run `current` is none; after a run, including a failed and an interrupted one, the ref is
   unset again (no leak to the caller's fiber, none to a joined child).
5. `accept` and `judge` bodies see their own keys, distinct from their owner's.
6. A literal key pinned for a fixed `(runId, key, attempt)`, so a format change fails a test.
7. Mutations, each required to fail a test: the attempt left out of the derivation (the per-attempt
   test); the plain node id used instead of the store key (the position test); the `RunId` left out
   (a cross-run test); `set` instead of `locally` (the leak test); the ref set on replay too (a
   replay test that counts body runs); the accessor returning a key outside a run.
8. `LeaseProbeVisibilitySpec`'s pattern for the setter: a test outside package `cairn` that the
   setter does not compile, with `IdempotencyKey.current` as the public control.

Provider facts in this note (Stripe's 255-character limit and its keys expiring after about a day) are
from memory of its documentation, not checked here; check them before the format or the advice is fixed.

## Cost and open questions

Cost: one `FiberRef.locally` per body execution, as `Cost.ref` already costs, and one SHA-256 of a
short string per execution (microseconds). No dependency (`java.security.MessageDigest`).

Needs your decision: the names; `Option` against a defect when absent; hash against a readable key
(the proposal is the hash); whether a body should also get the attempt on its own (a separate
change, not needed for the key); and the promise that the format is stable within a major version.
