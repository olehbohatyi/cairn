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

Series run 2026-10-20 on branch `diag/race-placement` (deleted; its diff is `race-placement-variants.diff`, the new test is
`OversubscribedFenceSpec.scala`, the tally script `race-placement-tally.py`, run ids `results/race-placement-runs.txt`): 30
dispatches, control, A and B in alternation, 10 each, one at a time, all 60 job attempts produced traces. Delta is
`RACE-SIDE-RESUMED` minus `SIGNAL-DONE`; "oversubscribed" is `OversubscribedFenceSpec`, 8 trials per run.

| | JDK | yielding delta (ms), sorted | delta >= 1100 | yielding node interrupted (ms) | oversubscribed: runs failing | trials interrupted < 1200 |
|---|---|---|---|---|---|---|
| control | 17 | 5, 56, 157, 157, 404, 405, 610, 658, 1204, 1209 | 2 of 10 | 959, 968, 1065, 1112, 1357, 1358, 1531, 1612, 2010, 2014 | 10 of 10 | 7 of 80 |
| control | 21 | 52, 103, 403, 502, 505, 604, 824, 1154, 1203, 1204 | 3 of 10 | 1004, 1007, 1311, 1455, 1456, 1557, 1760, 2007, 2009, one None | 10 of 10 | 16 of 80 |
| A | 17 | 0 (eight), 1 (nine rows paired) | 0 | 961, 1156, 1309, 1607, 2009, 2009, 2009, 2013, 2017, 2023 | 10 of 10 | 14 of 80 |
| A | 21 | 0 (nine rows paired) | 0 | 1408, 1458, 1503, 1556, 1755, 1856, 1917, 2004, 2008, 2008 | 10 of 10 | 12 of 80 |
| B | 17 | 0 (seven), 1, 2 (nine rows paired) | 0 | 2005, 2007, 2011, 2014, six None | 10 of 10 | 3 of 80 |
| B | 21 | 0 (eight), 1, 1 | 0 | 1057, 1507, 1608, 2007, 2009, 2014, four None | 10 of 10 | 1 of 80 |

Verdicts. (1) Control: `OversubscribedFenceSpec` failed in 10 of 10 per JDK (met). The other two parts missed: delta >= 1100
in 2 and 3 of 10 where I predicted at least a third (3 of 10 is just under), and three rows under 100 ms (5, 52, 56) where I
predicted none. (2) A: the prediction that its resume delays would match the control's was WRONG: A wakes the race side at once
(0 to 1 ms in 19 of 20 attempts, against 5 to 1209 for the control). The second part, the test failing 9 of 10 or more, was met
(10 of 10 per JDK). (3) B: met. Its node interrupt is no better than the control's and `interrupted = None` is more common (10
of 20 against 1 of 20). (4) No variant met the criterion (8 of 10 yielding rows interrupted before 1200 ms and the test passing
in 8 of 10): met as predicted. Neither variant fixes the stop. A is the informative result: it removes the late race-side wake
(0 to 1 ms against a tail to 1209) and the node is still stopped late, so that wake is not the only late link. B stops the
node less often.

Reading, unverified: in the control the race side completes on a ZIO worker thread, so waking the body to interrupt it is an
internal submission to that worker's local queue. In A and B the stop is issued from the heartbeat thread, so waking the body
is an external submission and takes the global-queue path (the 64th-iteration pickup) that the trace found for the race side.
This was not traced (the interruption of the body has no trace line) and is a hypothesis.

`OversubscribedFenceSpec` failing 60 of 60 hosted attempts and 13 of 13 local runs makes it a reliable failing test; it is not a
verification of any fix. Consequence: the late wake-up is not removed by moving the fence's signal or the race to the heartbeat
executor, because every fiber the stop must wake lives on the default executor. It is a property of a saturated default executor under this ZIO
version. What the code guarantees is the signal at `lease - margin`.
