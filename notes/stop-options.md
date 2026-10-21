# Note: options for the stop-time promise (no code)

## What the evidence says

The fence and its signal are prompt (hosted trace: fired 800 to 803 ms, signal complete within 2 ms, on the dedicated heartbeat
threads). Every fiber the stop must wake lives on ZIO's default executor, and a fiber woken from outside it waits for a worker's
64th loop iteration; with yielding CPU-bound work, one iteration is one CPU slice (read from ZIO 2.1.26's bytecode, checked on a
laptop, not measured on hosted runners with other slice lengths). The library cannot promise a stop time unless the node leaves
the default executor free. It can promise the signal.

## Option 1: document the delivery limit and the margin rule

- Cost: documentation and a user-facing rule, mostly done (CLAUDE.md, README, `RunLease` and `RunLeasing` comments, the
  `Unconfirmed` double-execution wording). The rule is labelled as derived and laptop-checked. Nothing to build; no API change.
- What it does not do: give a stop time, or remove the double-execution risk (the idempotency key stays the only mitigation).
- Evidence: supports it fully. The hosted trace, the bytecode reading, the local slice experiment (5 ms passes, 20 and 50 ms
  fail) and the hosted trials near 3 s agree. Weak spots: the rule rests on one ZIO version; no hosted run used a slice other
  than 50 ms.

## Option 2: a hard limit, the caller abandons a node that outlives the lease by a set time

- Cost: the abandoned body keeps running, so its CPU burn and its side effects continue after the lease is gone, which is the
  double-execution hazard made worse; its late commit races the next holder (write-once protects the state, not the effects).
  It needs a new failure for the caller (a new `GraphError` case or a changed meaning of `Unconfirmed`), which is a public API
  change and needs its own sign-off. It also needs a way to wake the caller on time.
- Evidence: against it. Variant B did abandon the node: the run returned while the node was never interrupted (`None` in 10 of 20
  attempts). The caller still returned at 1267 to 2011 ms, not near 800 ms, because the caller is itself a default-executor fiber
  woken from outside. Under the same saturation an abandonment cannot bound the caller's wait either. It moves the problem.

## Option 3: document that CPU-bound work must run off the default executor

- Cost: a user-facing rule, no library change. Work on the blocking pool (`attemptBlocking`, or `attemptBlockingInterrupt` that
  checks `Thread.interrupted`) or on a separate executor costs blocking-pool threads and OS-level CPU contention, and
  `attemptBlockingInterrupt` only stops work that checks the interrupt. An LLM node is IO-bound and does not saturate the default
  executor, so the rule concerns nodes with real CPU work (parsing, embedding, large JSON).
- Evidence: laptop only, 2 processors. The same oversubscribed test with the slices on the blocking pool passed in 5 of 5 runs,
  every trial interrupted at 832 to 1001 ms, against 13 of 13 failing runs with the work on the default executor. Not run on a
  hosted runner. The mechanism predicts it: remove the saturation and the wake-up is prompt.

## Which

Option 1, with option 3 as the remedy inside the user-facing rule: keep CPU slices short (below the margin divided by 64) or move
CPU-bound work off the default executor, and treat `Unconfirmed` as "a node may have started after expiry". Option 2 only moves the
problem and adds a public error. A library helper that runs a node's CPU work on the blocking pool would be new API and is not
proposed here. Remaining before this is settled: a hosted run of the blocking-pool test, and a hosted run with a slice other than
50 ms, which are the two gaps in the evidence.
