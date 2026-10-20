# Race placement: predictions, written before the hosted series

Date: 2026-10-20. Written and committed before any diagnostic branch is pushed. Verdicts are appended below the line
that says RESULTS, never edited above it.

## What is known going in

- Hosted trace (CLAUDE.md, CI paragraph): the fence and the signal are prompt (800 to 803 ms, signal within 2 ms); the fiber
  that acts on the signal (`RACE-SIDE-RESUMED`) resumes 101 to 1205 ms later for a yielding node and 1200 to 1208 ms for a
  non-yielding one.
- Mechanism (reading of ZIO 2.1.26 bytecode plus laptop measurements): a fiber woken from a non-ZIO thread is queued globally
  and picked up on a worker's 64th loop iteration; with yielding burners an iteration is one CPU slice.
- A test that fails locally on the unmodified guard, 13 of 13 runs: `OversubscribedFenceSpec` (8 trials, 3 x cores yielding
  burners of 50 ms slices, every trial must be interrupted before the lease expires at 1200 ms).
- Local, 2 processors, 3 rounds each: control failed 3 of 3, variant A failed 3 of 3, variant B never interrupted the node
  in 23 of 24 trials (`interrupted = None`) and failed 3 of 3.

## Variants (branch `diag/race-placement`, selected by `CAIRN_DIAG_VARIANT`)

- control: unchanged guard, tracing only.
- A: the waiting side of the race (`held.beat.failed`) runs on the heartbeat executor.
- B: a watcher on the heartbeat executor interrupts the body fiber directly and completes the outcome promise itself.

## Predictions

1. Control: the yielding resume delay (RACE-SIDE-RESUMED minus SIGNAL-DONE) matches the baseline: at least a third of the yielding
   rows at 1100 ms or more, none under 100 ms. `OversubscribedFenceSpec` fails in at least 9 of 10 runs per JDK.
2. A does not help: its resume delays are indistinguishable from the control's, because the race's parent fiber is still woken
   through the default executor's global queue. `OversubscribedFenceSpec` fails in at least 9 of 10 runs per JDK.
3. B does not help the stop either: the body fiber is a suspended fiber waiting on its children, and interrupting it needs the
   same global-queue pickup. The node's interrupt time is no better than the control's, and `interrupted = None` appears at
   least as often.
4. Criterion for "helps": at least 8 of 10 yielding rows per JDK with a resume delay under 300 ms and the node interrupted before
   1200 ms, and `OversubscribedFenceSpec` passing in at least 8 of 10 runs per JDK. I expect no variant to meet it.
5. If no variant helps, the delivery limit is documented (done: CLAUDE.md, README, `RunLease` and `RunLeasing` comments) and the
   yielding test is changed to assert what the code guarantees, which needs a way to observe the signal time; that is a test
   seam in `RunLeasing` and needs sign-off.

RESULTS
