package cairn

import zio.*

/**
 * The lease around a run that has a gate: claim after bind, heartbeat while it runs, stop the
 * heartbeat and then release when it ends, however it ends. See [[RunLease]] for the guarantee.
 *
 * Order matters and is tested: bind first, so a refused graph never takes a lease; claim; run; stop
 * the heartbeat first, so a late renewal cannot report a lost lease on a finished run; then
 * release, with its own timeout and its failure ignored, since expiry covers a lost release.
 */
private[cairn] object RunLeasing:

  /**
   * Where the heartbeat's renewal loop and its fence run: two daemon threads of their own, apart
   * from ZIO's default executor, which a node that does CPU work without yielding can occupy
   * entirely. Without this the renewals are queued behind that work and a healthy run is stopped as
   * an `Unconfirmed` loss (`SaturationSpec`, first test, fails without it). The beat's placement is
   * demonstrated. The fence's is not: moving it back failed nothing, but that test ran on a laptop
   * where the wake-up delay below does not occur. The race's was tried on hosted runners (waiting
   * side on this executor): it wakes at once and the node is still stopped late. The fence and its
   * signal are prompt on these threads (hosted trace: fired at 800 to 803 ms, signal complete
   * within 2 ms); the fiber that acts on the signal is woken from outside ZIO's scheduler and, with
   * a saturated default executor, waited up to seconds (CLAUDE.md, CI paragraph), so what this
   * guarantees is a signal at `lease - margin`, not a stop then. It does not make a node stop: the
   * body is interrupted at its next yield point, so CPU work that never yields runs to its end and
   * past a takeover (`SaturationSpec`, last test, measures how far). Two threads are shared by
   * every leased run in the JVM, on the assumption that a tick is a clock read and a call into the
   * store, and that a JDBC store makes that call on the blocking pool; a store whose calls block
   * the calling thread would need more.
   */
  private lazy val heartbeatExecutor: Executor =
    Executor.fromJavaExecutor(
      java.util.concurrent.Executors.newFixedThreadPool(
        2,
        (task: Runnable) =>
          val thread = new Thread(task, "cairn-heartbeat")
          thread.setDaemon(true)
          thread
      )
    )

  /** Whether the graph has a `Gate`, from `Path.walk` and not from any stored text. */
  def hasGate(graph: Node[?, ?, ?, ?]): Boolean =
    Path.walk(graph).exists(_.node.isInstanceOf[Node.Gate[?, ?, ?, ?]])

  /** What the acquire step took: the lease, its heartbeat, and what to release it with. */
  final private case class Held(
      token: Long,
      beat: Heartbeat,
      store: CheckpointStore,
      config: RunLease
  )

  /**
   * The claim and the start of the heartbeat are one uninterruptible acquire, so an interrupt
   * cannot land between the store granting a lease and the run being able to release it, and the
   * release is guaranteed once the claim has succeeded. A claim that finds the lease held took
   * nothing: it is modelled as `Left` and nothing is released for it. A `RunBusy` from the claim
   * says `mayHavePartlyRun = false`; one from the heartbeat, after the lease was held, says true.
   */
  def guard[R, E, A](graph: Node[?, ?, ?, ?], runId: RunId)(
      body: ZIO[R & CheckpointStore, GraphError[E], A]
  ): ZIO[R & CheckpointStore, GraphError[E], A] =
    if !hasGate(graph) then body
    else
      ZIO.acquireReleaseWith(acquire(graph, runId))(relinquish(runId)) {
        case Left(Claim.Busy(holder, expiresAt)) =>
          ZIO.fail(GraphError.RunBusy(runId, holder, expiresAt, mayHavePartlyRun = false))
        case Right(held) => body.raceFirst(held.beat.failed)
      }

  private def acquire(
      graph: Node[?, ?, ?, ?],
      runId: RunId
  ): ZIO[CheckpointStore, GraphError[Nothing], Either[Claim.Busy, Held]] =
    for
      config <- RunLease.ref.get
      store <- ZIO.service[CheckpointStore]
      // stamped before the claim is sent: the lease is at least this old when it starts
      sentAt <- Clock.nanoTime
      claim <- boundedClaim(store, runId, config).mapError(GraphError.StoreFailed(graph.id, _))
      held <- claim match
        case busy: Claim.Busy => ZIO.succeed(Left(busy))
        case Claim.Acquired(token) =>
          Heartbeat
            .start(store, runId, token, config, graph.id, sentAt)
            .map(beat => Right(Held(token, beat, store, config)))
    yield held

  /**
   * The claim, waiting no longer than `claimTimeout`. It runs in the uninterruptible acquire, so
   * without a bound a claim that hangs (a stalled server, a dropped connection with no socket
   * timeout) would hang the run and everything above it, and could not be interrupted. The call
   * itself runs in a daemon and cannot be cut short, so a claim that lands after the caller gave up
   * took a lease nobody holds a token for: the daemon releases it, and if that release is lost the
   * lease expires on its own. The timer is made interruptible, as in [[release]], so that a claim
   * that answers in time cuts it short.
   */
  private def boundedClaim(
      store: CheckpointStore,
      runId: RunId,
      config: RunLease
  ): IO[StoreError, Claim] =
    for
      done <- Promise.make[StoreError, Claim]
      _ <- store
        .claimRun(runId, config.holder, config.lease)
        .foldZIO(
          error => done.fail(error).unit,
          claim =>
            done.succeed(claim).flatMap { first =>
              claim match
                case Claim.Acquired(token) if !first => release(store, runId, token, config)
                case _ => ZIO.unit
            }
        )
        .forkDaemon
      timer <- ZIO
        .interruptible(
          ZIO.sleep(config.claimTimeout) *>
            done
              .fail(
                StoreError.Backend(
                  s"the lease claim did not return within ${config.claimTimeout.toMillis} ms"
                )
              )
              .unit
        )
        .forkDaemon
      claim <- done.await
      _ <- timer.interruptFork
    yield claim

  private def relinquish(runId: RunId)(taken: Either[Claim.Busy, Held]): UIO[Unit] =
    taken match
      case Left(_) => ZIO.unit
      case Right(held) =>
        held.beat.stop *> release(held.store, runId, held.token, held.config)

  /**
   * Release, waiting no longer than `releaseTimeout` and ignoring its failure: expiry covers a
   * release that never lands. This runs in the uninterruptible release phase of the run's
   * `acquireRelease`, where `ZIO#timeout` would wait out its own sleep, so the wait is two daemons
   * racing to complete a promise, the timer made interruptible so that it can be cut short.
   */
  private def release(
      store: CheckpointStore,
      runId: RunId,
      token: Long,
      config: RunLease
  ): UIO[Unit] =
    for
      done <- Promise.make[Nothing, Unit]
      _ <- store.releaseRun(runId, token).ignore.ensuring(done.succeed(())).forkDaemon
      timer <- ZIO
        .interruptible(ZIO.sleep(config.releaseTimeout) *> done.succeed(()))
        .forkDaemon
      _ <- done.await
      _ <- timer.interruptFork
    yield ()

  /** A running heartbeat: how it ends the run, and how to stop it. */
  final private class Heartbeat(val failed: IO[GraphError[Nothing], Nothing], val stop: UIO[Unit])

  private object Heartbeat:

    def start(
        store: CheckpointStore,
        runId: RunId,
        token: Long,
        config: RunLease,
        rootId: NodeId,
        claimedSentAt: Long
    ): UIO[Heartbeat] =
      for
        // captured once: the fence runs in a daemon fiber on another executor (see `LeaseProbe`)
        probe <- LeaseProbe.ref.get
        signal <- Promise.make[Nothing, GraphError[Nothing]]
        confirmed <- Ref.make(claimedSentAt)
        inFlight <- Ref.make(false)
        outstanding <- Ref.make(Option.empty[Fiber[StoreError, Renewal]])
        // consecutive store errors. An error counts; a confirmed renewal resets the count; a renewal
        // that gets no answer in time neither counts nor resets, so error, timeout, error is two.
        failures <- Ref.make(0)
        fire = (error: GraphError[Nothing]) => signal.succeed(error).unit

        confirmAt = (sent: Long) => confirmed.update(last => math.max(last, sent))

        attempt = inFlight.getAndSet(true).flatMap { busy =>
          // one renewal in flight: an abandoned call holds its connection until it returns, so a
          // new one is not sent on top of it
          if busy then ZIO.unit
          else
            for
              sent <- Clock.nanoTime
              fiber <- store
                .renewRun(runId, token, config.lease)
                .ensuring(inFlight.set(false))
                .forkDaemon
              _ <- outstanding.set(Some(fiber))
              outcome <- fiber.join.either.timeout(config.renewEvery)
              _ <- outcome match
                // no answer in time: the fence decides, not a count
                case None => ZIO.unit
                case Some(Right(Renewal.Renewed)) => confirmAt(sent) *> failures.set(0)
                case Some(Right(Renewal.Lost(Some(holder)))) =>
                  fire(GraphError.RunBusy(runId, holder.holder, holder.expiresAt, true))
                case Some(Right(Renewal.Lost(None))) =>
                  fire(
                    GraphError
                      .StoreFailed(rootId, StoreError.LeaseLost(runId, LeaseLossReason.Gone))
                  )
                case Some(Left(error)) =>
                  failures.updateAndGet(_ + 1).flatMap { n =>
                    if n >= 2 then fire(GraphError.StoreFailed(rootId, error)) else ZIO.unit
                  }
            yield ()
        }

        // a tick every `renewEvery`, however long an attempt takes (an attempt is bounded by
        // `renewEvery` too), so a slow renewal does not stretch the cadence
        beat = ZIO.sleep(config.renewEvery) *>
          (attempt <&> ZIO.sleep(config.renewEvery)).forever

        // after `fire` has returned, so a slow observer cannot delay the signal
        observeFence = probe.fold(ZIO.unit)(observer =>
          for
            t <- Clock.nanoTime
            done <- signal.isDone
            _ <- observer(LeaseProbe.FenceFired(claimedSentAt, t, done))
          yield ()
        )

        deadline = config.lease.minus(config.margin).toNanos
        fence = (for
          last <- confirmed.get
          now <- Clock.nanoTime
          remaining = last + deadline - now
          _ <-
            if remaining <= 0 then
              fire(
                GraphError.StoreFailed(
                  rootId,
                  StoreError.LeaseLost(runId, LeaseLossReason.Unconfirmed)
                )
              ) *> observeFence *> ZIO.never
            else ZIO.sleep(Duration.fromNanos(remaining))
        yield ()).forever

        // `start` runs as the uninterruptible acquire of the run's `acquireRelease`, and a fork
        // inherits that, so the loops are made interruptible explicitly or `stop` could not end them
        beatFiber <- ZIO.onExecutor(heartbeatExecutor)(ZIO.interruptible(beat)).forkDaemon
        fenceFiber <- ZIO.onExecutor(heartbeatExecutor)(ZIO.interruptible(fence)).forkDaemon
      yield new Heartbeat(
        signal.await.flatMap(ZIO.fail(_)),
        beatFiber.interrupt *> fenceFiber.interrupt *>
          outstanding.get.flatMap(_.fold(ZIO.unit)(_.interruptFork.unit))
      )
