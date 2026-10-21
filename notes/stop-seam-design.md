# Design note: a signal-timing seam for the lease fence (no code)

Status: proposal, needs sign-off. Nothing here is implemented.

## Why

What the lease code guarantees is a signal at `lease - margin` after the last confirmed renewal was sent. What the test suite can
see is the stop, and the stop depends on waking fibers on a saturated default executor, which is not guaranteed and is what fails
on hosted runners. The yielding test therefore asserts something the code does not promise. A test that asserts the signal needs a
way to observe it.

## Shape

- One new file in `core`, `LeaseProbe`, an object with `private[cairn]` visibility. It holds an ambient `FiberRef` whose value is an
  optional observer, a function from a fence event to a `UIO[Unit]`, set with `LeaseProbe.within(observer)(effect)` and restored
  afterwards: the same precedent as `Budget.within` and `RunLease.within`.
- One event type, one case: the fence fired, carrying the monotonic time at which `signal.succeed` returned and the time the claim
  was sent (so a test computes the offset from the claim, the origin the hosted trace used).
- `Heartbeat.start` reads the ref once when it starts and keeps the value, because the fence runs in a daemon fiber on the
  heartbeat executor and capturing is simpler than relying on `FiberRef` inheritance across that fork. The fence's own branch
  (`remaining <= 0`) calls the observer after `signal.succeed` completes. The renewal-lost and store-error paths, which also call
  `fire`, do not: they are not the fence.
- With no observer set (production) the cost is one `Option` check per fire and one `FiberRef` read per run start.

## Visibility

`LeaseProbe`, its ref, its event type and `within` are all `private[cairn]`. No public method gains a parameter or a result, and
`GraphError`, `Resumed`, `RunLease` and every signature stay as they are. `core` still imports only `zio` and `zio-schema`. The
test lives in `cairn.store`, inside `cairn`, which `private[cairn]` allows (as existing tests reach `Path` and `Fingerprint`).
Two guards so it cannot become API: a test in a package outside `cairn` using `zio.test.typeCheck` that `cairn.LeaseProbe` does not
compile, and a review-guide line that `LeaseProbe` appears outside tests only in `LeaseProbe.scala` and `RunLeasing.scala`.

## What the signal-timing assertion checks

In the hung-renewal scenario (lease 1200 ms, margin 400 ms), for the yielding and the non-yielding node, and for the oversubscribed
variant with 3 x cores burners:

1. The observer is called exactly once before the run returns.
2. The offset from the claim being sent to the signal completing is between `lease - margin - 10` and `lease - margin + 150` ms.
   The hosted trace's 38 rows had fires at 800 to 803 ms and signals within 2 ms, so 150 ms is a generous tolerance, not a
   fitted one.
3. The run's outcome is one of the two the code allows (stopped as `Unconfirmed` with the next node not run, or ran on to its end
   with `Right`), exactly as the loosened non-yielding test already asserts. Nothing asserts when the node stopped.

## Does it still fail if the fence is removed

Yes, and the mutations to run before it is accepted: fence never fires (assertion 1 fails, no observer call); fence at `lease`
instead of `lease - margin` (assertion 2 fails); `fire` doing nothing (assertion 1). One more, whose result is not known yet: the
fence moved back to the default executor. Under oversubscription it should fire late and fail assertion 2, which would finally
demonstrate the fence's placement (today the note says it is not demonstrated). If it does not fail, that stays unsaid.

What it does not cover, stated so it is not read as more: that the body stops, and that the race side wakes. `LeaseRunSpec`
(TestClock) covers the race side's logic; the stop timing stays a documented limit.

## Cost and risk

About one small file and three changed lines in `RunLeasing`. No dependency. The seam runs a test-supplied effect on the heartbeat
thread, so a blocking observer would stall the heartbeat; the doc comment says observers must not block. The yielding test's two
stop assertions (`afterRan == 0`, `interrupted.isDefined`) are replaced by assertions 1 to 3; `OversubscribedFenceSpec` stays out
of the build.

## Decisions asked

1. Approve the file and visibility above, or name another shape.
2. Approve replacing the yielding test's stop assertions with the signal assertions.
3. Say whether the typeCheck guard test is wanted or the review-guide line is enough.
