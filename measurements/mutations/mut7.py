import subprocess, re, shutil
RL='core/src/main/scala/cairn/RunLeasing.scala'
IN='core/src/main/scala/cairn/Interpreter.scala'
CMD="storeMemory/testOnly cairn.store.LeaseRunSpec cairn.store.ResumeSpec"
OLD_GUARD='''    if !hasGate(graph) then body
    else
      for
        config <- RunLease.ref.get
        store <- ZIO.service[CheckpointStore]
        sentAt <- Clock.nanoTime
        claim <- store
          .claimRun(runId, config.holder, config.lease)
          .mapError(GraphError.StoreFailed(graph.id, _))
        result <- claim match
          case Claim.Busy(holder, expiresAt) =>
            ZIO.fail(GraphError.RunBusy(runId, holder, expiresAt))
          case Claim.Acquired(token) =>
            onClaimed *> ZIO.acquireReleaseWith(
              Heartbeat.start(store, runId, token, config, graph.id, sentAt)
            )(beat => beat.stop *> release(store, runId, token, config))(beat =>
              body.raceFirst(beat.failed)
            )
      yield result
'''
def swap_guard(s):
    a=s.index("    if !hasGate(graph) then body\n    else\n      ZIO.acquireReleaseWith(acquire(graph, runId, onClaimed))")
    b=s.index("  private def acquire(")
    return s[:a]+OLD_GUARD+"\n"+s[b:]
M=[
 ("claim moved back outside the acquire",RL,swap_guard),
 ("release called when the claim found Busy",RL,lambda s:s.replace("case busy: Claim.Busy => ZIO.succeed(Left(busy))","case busy: Claim.Busy => store.releaseRun(runId, 0L).ignore.as(Left(busy))",1)),
 ("tick waits for the renewal: no timeout on the join",RL,lambda s:s.replace("fiber.join.either.timeout(config.renewEvery)","fiber.join.either.map(Some(_))",1)),
 ("a renewal with no answer resets the failure count",RL,lambda s:s.replace("                case None => ZIO.unit\n","                case None => failures.set(0)\n",1)),
 ("DecidedButBusy always says nothing ran",IN,lambda s:s.replace("claimed.get.map(Resumed.DecidedButBusy(holder, expiresAt, _))","ZIO.succeed(Resumed.DecidedButBusy(holder, expiresAt, false))",1)),
 ("DecidedButBusy always says it may have run",IN,lambda s:s.replace("claimed.get.map(Resumed.DecidedButBusy(holder, expiresAt, _))","ZIO.succeed(Resumed.DecidedButBusy(holder, expiresAt, true))",1)),
]
for name,f,fn in M:
    s=open(f).read(); t=fn(s)
    if t==s: print(f"MUT {name}: NO CHANGE",flush=True); continue
    shutil.copy(f,f+'.orig'); open(f,'w').write(t)
    try:
        out=subprocess.run(["sbt",CMD],capture_output=True,text=True).stdout
        summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
        fails=sorted(set(re.findall(r"^\s+- (?!the lease around|resume$)(.+)$",out,re.M)))
        print(f"MUT {name}: summary={summ[-1] if summ else None} compile_error={'Compilation failed' in out or '[error] --' in out} failing={[x[:80] for x in fails]}",flush=True)
    finally:
        shutil.move(f+'.orig',f)
