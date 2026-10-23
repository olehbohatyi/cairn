package cairn

import zio.*
import zio.schema.Schema

/**
 * Executes a graph, committing a checkpoint after every [[Node.Effect]] and replaying any that
 * already committed for this `runId`.
 *
 * This is the only interpreter. A [[Budget]] is enforced here, at the commit sites, from ambient
 * configuration set by `Budget.within` around a call to `run`; tiering and tracing arrive as layers
 * *over* this one (CLAUDE.md, "What wraps the graph at run time"). Running without persistence is
 * `CheckpointStore.none`, not a second implementation.
 *
 * A `Gate` holds the run when its evaluation is `Pending`: [[runOrSuspend]] returns that as a
 * success, and [[run]], which has no value to return, as `GraphError.AwaitingApproval`.
 */
object Interpreter:

  private val BooleanSchema: Schema[Boolean] = Schema.primitive[Boolean]

  /**
   * The caller supplies `runId`; cairn never generates one. See [[RunId]] for why that is
   * load-bearing rather than an inconvenience.
   *
   * `attempt` starts at [[Attempt.first]] and is advanced only by [[Node.Loop]], never by crash
   * recovery. `path` starts at [[Path.root]] - see `Path`'s doc comment for what it does and does
   * not disambiguate.
   *
   * Before any node runs this binds `runId` to the graph's [[Fingerprint]] in the store: one write
   * and so one more transaction per call, a resume included. A run that already has a binding must
   * be given a graph with the same fingerprint, or this fails with [[StoreError.GraphMismatch]]
   * (wrapped in `GraphError.StoreFailed` under the root node's id) having run and billed nothing; a
   * run that has checkpoints but no binding fails with [[StoreError.BindingMissing]]. There is no
   * supported way past either: `store.delete(runId)` discards the run's checkpoints and starts it
   * over. Against `CheckpointStore.none` the bind remembers nothing, so it never refuses.
   */
  def run[R, E, I, O](
      node: Node[R, E, I, O],
      input: I,
      runId: RunId
  ): ZIO[R & CheckpointStore, GraphError[E], O] =
    runOrSuspend(node, input, runId).flatMap {
      case Right(value) => ZIO.succeed(value)
      case Left(suspended) => ZIO.fail(GraphError.AwaitingApproval(suspended))
    }

  /**
   * Like [[run]], but a run held at a gate is a success: `Left(Suspended)` names the gates, and
   * running again under the same `RunId` after they are decided carries on from the checkpoints.
   */
  def runOrSuspend[R, E, I, O](
      node: Node[R, E, I, O],
      input: I,
      runId: RunId
  ): ZIO[R & CheckpointStore, GraphError[E], Either[Suspended, O]] =
    runOutcome(node, input, runId).map {
      case Outcome.Done(value) => Right(value)
      case Outcome.Held(at) =>
        Left(
          Suspended(
            runId,
            at.map(g => PendingGate(NodeId(g.key), g.segments.toList, g.attempt, g.since))
          )
        )
    }

  /**
   * Records a decision for `gate` and runs the graph again, under the same `RunId`.
   *
   * The error channel means one thing: the decision step itself failed (the store could not be read
   * or written), so the decision MAY OR MAY NOT be recorded. Retrying the same call is safe either
   * way: a recorded decision is recognised and the run proceeds, an unrecorded one is made. Never
   * answer a failure here with the opposite decision.
   *
   * Everything after a recorded decision is a value, so the caller can tell the decision stands:
   * `Ran`, `DecidedButBusy` (another process holds the run's lease) and `DecidedButFailed` (the run
   * failed after the decision, with `ApprovalDenied` among the failures if the decision was a
   * denial). A decision already made the same way is a retried request and proceeds, whoever made
   * the first (the audit shows only that one). The opposite decision, a gate that is not there, or
   * an unbound run runs nothing and says why (`NotApplied`). The root `input` is not stored: a
   * different input under the same `RunId` is ignored for every node already committed, so the
   * `RunId` must come from the input's identity. A crash between the decision and the run leaves a
   * decided gate and no run, which a retry of the same call resumes.
   */
  def resume[R, E, I, O](
      node: Node[R, E, I, O],
      input: I,
      runId: RunId,
      gate: PendingGate,
      decision: Decision,
      decidedBy: String,
      reason: Option[String]
  ): ZIO[R & CheckpointStore, GraphError[Nothing], Resumed[E, O]] =
    def sameDecision(status: GateStatus): Boolean = (status, decision) match
      case (GateStatus.Granted, Decision.Grant) => true
      case (GateStatus.Denied, Decision.Deny) => true
      case _ => false
    GateDecisions
      .decide(runId, gate, decision, decidedBy, reason)
      .mapError(GraphError.StoreFailed(node.id, _))
      .flatMap {
        case DecideResult.Decided => afterDecision(node, input, runId)
        case DecideResult.AlreadyDecided(current) if sameDecision(current.status) =>
          afterDecision(node, input, runId)
        case other => ZIO.succeed(Resumed.NotApplied(other))
      }

  /** The run after a recorded decision: whatever happens is a value, never a failure. */
  private def afterDecision[R, E, I, O](
      node: Node[R, E, I, O],
      input: I,
      runId: RunId
  ): URIO[R & CheckpointStore, Resumed[E, O]] =
    runOrSuspend(node, input, runId).either.map {
      case Right(result) => Resumed.Ran(result)
      case Left(GraphError.RunBusy(_, holder, expiresAt, partly)) =>
        Resumed.DecidedButBusy(holder, expiresAt, partly)
      case Left(other) => Resumed.DecidedButFailed(other)
    }

  private[cairn] def runOutcome[R, E, I, O](
      node: Node[R, E, I, O],
      input: I,
      runId: RunId
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    bind(node, runId) *>
      RunLeasing.guard(node, runId)(run(node, input, runId, Attempt.first, Path.root))

  /**
   * Binds the run to the graph before any node runs, so a graph that is not the run's own is
   * refused having executed and billed nothing. `Fresh` proceeds without comparing: what was just
   * written is the current binding. `Existing` compares the version first, as the caller's explicit
   * statement, then the structure; the structure comparison is always worked out and always
   * attached when the version differs, so an operator sees both. `Orphaned` is refused.
   */
  private def bind(
      node: Node[?, ?, ?, ?],
      runId: RunId
  ): ZIO[CheckpointStore, GraphError[Nothing], Unit] =
    val fingerprint = Fingerprint.of(node)
    for
      version <- GraphVersion.ref.get
      current = Bound(fingerprint.text, version)
      store <- ZIO.service[CheckpointStore]
      binding <- store.bindRun(runId, current).mapError(GraphError.StoreFailed(node.id, _))
      _ <- binding match
        case Binding.Fresh => ZIO.unit
        case Binding.Existing(stored) =>
          val structure = Fingerprint.compare(stored.fingerprint, fingerprint)
          if stored.version != current.version then
            refuse(
              node,
              StoreError.VersionMismatch(runId, stored.version, current.version, structure)
            )
          else
            structure match
              case Fingerprint.Comparison.Same => ZIO.unit
              case other => refuse(node, StoreError.GraphMismatch(runId, other))
        case Binding.Orphaned => refuse(node, StoreError.BindingMissing(runId))
    yield ()

  private def refuse(
      node: Node[?, ?, ?, ?],
      error: StoreError
  ): IO[GraphError[Nothing], Nothing] =
    ZIO.fail(GraphError.StoreFailed(node.id, error))

  private def run[R, E, I, O](
      node: Node[R, E, I, O],
      input: I,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    node match
      case n: Node.Effect[R, E, I, O] =>
        effect(n, input, runId, attempt, path).map(Outcome.Done(_))

      case n: Node.Seq[R, E, I, ?, O] =>
        runSeq(n, input, runId, attempt, path)

      case n: Node.FanOut[R, E, I, O] =>
        fanOut(n, input, runId, attempt, path)

      case n: Node.Loop[R, E, I, O] =>
        iterate(n, input, None, runId, attempt, path)

      case n: Node.Verify[R, E, I, O] =>
        verify(n, input, runId, attempt, path)

      case n: Node.Gate[R, E, I, O] =>
        gate(n, input, runId, attempt, path)

  /**
   * The inner node runs under the gate's own id, like `Loop` and `Verify`; once it is `Done`, the
   * gate's evaluation is read from the store, or made there if this is its first. The evaluation is
   * authoritative: `when` is only called when no evaluation is stored, so an edit to it between a
   * suspend and a resume changes nothing for a gate already evaluated, and it is never called on a
   * replay. `Pending` holds, `Denied` fails, and `NotRequired` and `Granted` pass the output on. A
   * hold reports what this run read back from the store, not what `pendingGates` lists.
   */
  private def gate[R, E, I, O](
      n: Node.Gate[R, E, I, O],
      input: I,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    run(n.inner, input, runId, attempt, path.underOwner(n.id)).flatMap {
      case Outcome.Held(at) => ZIO.succeed(Outcome.Held(at))
      case Outcome.Done(output) =>
        val key = path.qualify(n.id)
        ZIO.serviceWithZIO[CheckpointStore] { store =>
          for
            stored <- store.gateState(runId, key, attempt).mapError(GraphError.StoreFailed(n.id, _))
            state <- stored match
              case Some(existing) => ZIO.succeed(existing)
              case None =>
                Clock.instant.flatMap(now =>
                  store
                    .evaluateGate(runId, key, attempt, n.when(output), now)
                    .mapError(GraphError.StoreFailed(n.id, _))
                )
            outcome <- state.status match
              case GateStatus.NotRequired | GateStatus.Granted =>
                ZIO.succeed(Outcome.Done(output))
              case GateStatus.Pending =>
                ZIO.succeed(
                  Outcome.Held(
                    NonEmptyChunk(
                      HeldGate(key.value, path.segments :+ n.id.value, attempt, state.evaluatedAt)
                    )
                  )
                )
              case GateStatus.Denied =>
                ZIO.fail(
                  GraphError.ApprovalDenied(n.id, state.decidedBy.getOrElse(""), state.reason)
                )
          yield outcome
        }
    }

  /**
   * OPEN (question 5): `foreachPar` is fail-fast — undecided, see CLAUDE.md. Unchanged by this
   * turn's work except that each branch now descends a positional path segment (`"<id>#<index>"`),
   * so two branches sharing a literal `NodeId` land at distinct store keys instead of colliding.
   * See the new "duplicate branch id" test in `store-memory`.
   */
  private def fanOut[R, E, I, O](
      n: Node.FanOut[R, E, I, O],
      input: I,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    ZIO
      .foreachPar(Chunk.fromIterable(n.branches).zipWithIndex) { case (branch, i) =>
        run(branch, input, runId, attempt, path.fanOutBranch(n.id, i))
      }
      .map { results =>
        // A held branch is not a failure, so `foreachPar` does not interrupt its siblings: every
        // branch finishes and its work is checkpointed, and the join waits for the whole fan-out.
        val held = results.flatMap {
          case Outcome.Held(at) => at
          case Outcome.Done(_) => Chunk.empty
        }
        NonEmptyChunk.fromChunk(held) match
          case Some(at) => Outcome.Held(at)
          case None =>
            Outcome.Done(n.join(results.collect { case Outcome.Done(value) => value: Any }))
      }

  /**
   * Split out so the existential middle type `M` is bound by the method's own type parameter rather
   * than inferred at the match site. `left` and `right` each descend a positional segment
   * (`"<id>#0"`, `"<id>#1"`), the same scheme `FanOut` already uses for its branches - two children
   * of one `Seq` sharing a literal id no longer collide in the checkpoint store. See `Path`'s doc
   * comment.
   */
  private def runSeq[R, E, I, M, O](
      n: Node.Seq[R, E, I, M, O],
      input: I,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    run(n.left, input, runId, attempt, path.seqLeft(n.id)).flatMap {
      case Outcome.Done(mid) => run(n.right, mid, runId, attempt, path.seqRight(n.id))
      case Outcome.Held(at) => ZIO.succeed(Outcome.Held(at))
    }

  private def effect[R, E, I, O](
      n: Node.Effect[R, E, I, O],
      input: I,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], O] =
    val checkpointId = path.qualify(n.id)
    ZIO.serviceWithZIO[CheckpointStore] { store =>
      store
        .get(runId, checkpointId, attempt)
        .mapError(GraphError.StoreFailed(n.id, _))
        .flatMap {
          case Some(committed) =>
            // Replay: read the committed value back. The node body does not
            // execute and is not billed again.
            ZIO
              .fromEither(n.outputSchema.fromDynamic(committed.value))
              .mapError(reason =>
                GraphError.StoreFailed(n.id, StoreError.DecodeFailed(runId, checkpointId, reason))
              )

          case None =>
            Budget.spending(store, runId, n.id) {
              for
                outcome <- Cost.ref.locally(Spend.empty)(
                  IdempotencyKey
                    .within(IdempotencyKey.derive(runId, checkpointId, attempt))(n.run(input))
                    .either <*> Cost.ref.get
                )
                (rawResult, spend) = outcome
                now <- Clock.instant
                result <- rawResult match
                  case Left(e) =>
                    // Best-effort: a store hiccup while recording a failed
                    // attempt must never mask the real failure it's trying to
                    // record. `.ignore` discards any recordAttempt error.
                    recordFailedAttempt(store, runId, n.id, attempt, spend, now) *>
                      ZIO.fail(GraphError.NodeFailed(n.id, e))

                  case Right(value) =>
                    val dynamic = n.outputSchema.toDynamic(value)
                    val bytes = CheckpointSize.approxBytes(dynamic)
                    if bytes > CheckpointSize.MaxApproxBytes then
                      // The computation succeeded and billed real tokens, but
                      // nothing usable can be committed - treat it the same
                      // as a failure for audit purposes so the spend is not
                      // silently lost a second way.
                      recordFailedAttempt(store, runId, n.id, attempt, spend, now) *>
                        ZIO.fail(
                          GraphError.StoreFailed(
                            n.id,
                            StoreError.ValueTooLarge(
                              runId,
                              checkpointId,
                              bytes,
                              CheckpointSize.MaxApproxBytes
                            )
                          )
                        )
                    else
                      store
                        .commit(
                          Checkpoint(
                            runId = runId,
                            nodeId = checkpointId,
                            attempt = attempt,
                            value = dynamic,
                            cost = spend.cost,
                            tokens = spend.tokens,
                            committedAt = now
                          )
                        )
                        .mapError(GraphError.StoreFailed(n.id, _))
                        .as(value)
              yield result
            }
        }
    }

  private def recordFailedAttempt[E](
      store: CheckpointStore,
      runId: RunId,
      nodeId: NodeId,
      attempt: Attempt,
      spend: Spend,
      now: java.time.Instant
  ): UIO[Unit] =
    store
      .recordAttempt(
        AttemptRecord(
          runId,
          nodeId,
          attempt,
          AttemptRecord.Outcome.Failed,
          spend.cost,
          spend.tokens,
          now
        )
      )
      .ignore

  /**
   * Fail-closed per CLAUDE.md invariant #5: the only path to success is an explicit `true` from the
   * judge. A judge whose own effect fails is `.mapError`'d into `NodeFailed`; a judge that dies
   * propagates as a defect, untouched; a judge that runs past `n.timeout` (when set) fails with
   * `GraphError.JudgeTimedOut`, never with a silently-assumed `true`. There is no `.orElse` or
   * `.catchAll` anywhere in this method or in `checkedJudge` - no code path exists through which a
   * judge-infrastructure failure, death, or timeout can be converted into a pass.
   *
   * `inner`'s own failure is not touched here at all - `run(n.inner, ...)` already returns
   * `GraphError[E]`, with `inner`'s own id already attached by whichever leaf actually failed, and
   * flows straight out via ordinary short-circuiting.
   */
  private def verify[R, E, I, O](
      n: Node.Verify[R, E, I, O],
      input: I,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    run(n.inner, input, runId, attempt, path.underOwner(n.id)).flatMap {
      case Outcome.Done(output) =>
        checkedJudge(n, output, runId, attempt, path).flatMap { verdict =>
          if verdict then ZIO.succeed(Outcome.Done(output))
          else ZIO.fail(GraphError.VerificationFailed(n.id, "judge rejected the output"))
        }
      // Held: no judge runs. The inner's output is not yet allowed to count as an output.
      case Outcome.Held(at) => ZIO.succeed(Outcome.Held(at))
    }

  /**
   * The judge's verdict, checkpointed under a path-qualified derived id so a resumed run does not
   * re-invoke the judge for a `Verify` that already passed - mirrors `checkedAccept` exactly. This
   * is the fix for the gap `Node.Verify`'s doc comment used to describe as open; see the updated
   * replay test in `store-memory`, which now asserts the judge is called once across two runs
   * rather than once per run.
   *
   * Timeout handling happens only on a cache miss - a replayed verdict is instant, so there is
   * nothing to bound.
   */
  private def checkedJudge[R, E, I, O](
      n: Node.Verify[R, E, I, O],
      output: O,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Boolean] =
    val judged: ZIO[R, GraphError[E], Boolean] = n.timeout match
      case None =>
        n.judge.check(output).mapError(GraphError.NodeFailed(n.id, _))
      case Some(d) =>
        n.judge
          .check(output)
          .mapError(GraphError.NodeFailed(n.id, _))
          .timeout(d)
          .flatMap {
            case Some(v) => ZIO.succeed(v)
            case None => ZIO.fail(GraphError.JudgeTimedOut(n.id, d))
          }
    checkedVerdict(n.id, path.verdictKey(n.id, Path.Verdict.Judge), runId, attempt, judged)

  /**
   * The shared cache-miss path for a checkpointed verdict (a `Loop`'s `accept`, a `Verify`'s
   * `judge`): replay a committed verdict, otherwise compute it under its own `Cost.ref` scope, then
   * either record the failed attempt's spend or commit the verdict with its cost and tokens. The
   * budget gate wraps only the compute-and-commit branch, like an `Effect`'s. Kept as one method so
   * a verdict that costs money cannot be checkpointed without being counted and gated.
   *
   * A failed attempt is recorded under `verdictId`, the derived key, not the owning node's id.
   */
  private def checkedVerdict[R, E](
      owner: NodeId,
      verdictId: NodeId,
      runId: RunId,
      attempt: Attempt,
      compute: ZIO[R, GraphError[E], Boolean]
  ): ZIO[R & CheckpointStore, GraphError[E], Boolean] =
    ZIO.serviceWithZIO[CheckpointStore] { store =>
      store
        .get(runId, verdictId, attempt)
        .mapError(GraphError.StoreFailed(owner, _))
        .flatMap {
          case Some(committed) =>
            ZIO
              .fromEither(BooleanSchema.fromDynamic(committed.value))
              .mapError(reason =>
                GraphError.StoreFailed(owner, StoreError.DecodeFailed(runId, verdictId, reason))
              )

          case None =>
            Budget.spending(store, runId, owner) {
              for
                outcome <- Cost.ref.locally(Spend.empty)(
                  IdempotencyKey
                    .within(IdempotencyKey.derive(runId, verdictId, attempt))(compute)
                    .either <*> Cost.ref.get
                )
                (raw, spend) = outcome
                now <- Clock.instant
                verdict <- raw match
                  case Left(error) =>
                    recordFailedAttempt(store, runId, verdictId, attempt, spend, now) *>
                      ZIO.fail(error)
                  case Right(v) => ZIO.succeed(v)
                _ <- store
                  .commit(
                    Checkpoint(
                      runId = runId,
                      nodeId = verdictId,
                      attempt = attempt,
                      value = BooleanSchema.toDynamic(verdict),
                      cost = spend.cost,
                      tokens = spend.tokens,
                      committedAt = now
                    )
                  )
                  .mapError(GraphError.StoreFailed(owner, _))
              yield verdict
            }
        }
    }

  /**
   * `attempt` is the single counter threaded through the whole `run` call tree; `Loop` is the only
   * case that changes it - unchanged by this turn's work. `path` descends once, with the loop's own
   * id, when recursing into `body`; `checkedAccept` uses the *un-descended* `path` (the loop node's
   * own level), since the accept verdict is a sibling concern of the loop, not a descendant of it.
   */
  private def iterate[R, E, I, O](
      n: Node.Loop[R, E, I, O],
      input: I,
      feedback: Option[Node.Loop.Feedback],
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Outcome[O]] =
    run(n.body, (input, feedback), runId, attempt, path.underOwner(n.id)).flatMap {
      case Outcome.Done(output) =>
        checkedAccept(n, output, runId, attempt, path).flatMap { verdict =>
          if verdict then ZIO.succeed(Outcome.Done(output))
          else if attempt.next.value >= n.max then ZIO.fail(GraphError.Exhausted(n.id, n.max))
          else
            iterate(
              n,
              input,
              Some(Node.Loop.Feedback(s"attempt ${attempt.value} rejected")),
              runId,
              attempt.next,
              path
            )
        }
      // Held: no `accept` runs and the attempt does not advance. A resume iterates again from
      // attempt 0, replaying every earlier body and verdict from the store, and reaches this same
      // attempt, where it replays the body and carries on from the hold.
      case Outcome.Held(at) => ZIO.succeed(Outcome.Held(at))
    }

  private def checkedAccept[R, E, I, O](
      n: Node.Loop[R, E, I, O],
      output: O,
      runId: RunId,
      attempt: Attempt,
      path: Path
  ): ZIO[R & CheckpointStore, GraphError[E], Boolean] =
    checkedVerdict(
      n.id,
      path.verdictKey(n.id, Path.Verdict.Accept),
      runId,
      attempt,
      n.accept(output).mapError(GraphError.NodeFailed(n.id, _))
    )
