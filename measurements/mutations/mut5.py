import subprocess, re, shutil
RL='core/src/main/scala/cairn/RunLeasing.scala'
IN='core/src/main/scala/cairn/Interpreter.scala'
CMD="storeMemory/testOnly cairn.store.LeaseRunSpec cairn.store.ResumeSpec"
M=[
 ("lease not taken at all",RL,"    if !hasGate(graph) then body\n","    if true then body\n"),
 ("a gate-free graph is leased too",RL,"Path.walk(graph).exists(_.node.isInstanceOf[Node.Gate[?, ?, ?, ?]])","true"),
 ("lease never released",RL,"(beat => beat.stop *> release(store, runId, token, config))","(beat => beat.stop)"),
 ("lease released only on success",RL,"ZIO.acquireReleaseWith(","ZIO.acquireReleaseExitWith(" ),
 ("heartbeat never renews",RL,"          if busy then ZIO.unit\n","          if true then ZIO.unit\n"),
 ("Lost to another holder is ignored",RL,"                  fire(GraphError.RunBusy(runId, holder.holder, holder.expiresAt))","                  ZIO.unit"),
 ("fence removed",RL,"deadline = config.lease.minus(config.margin).toNanos","deadline = Long.MaxValue / 4"),
 ("fence at the lease, not lease minus margin",RL,"deadline = config.lease.minus(config.margin).toNanos","deadline = config.lease.toNanos"),
 ("fence stamps the reply, not the send",RL,"case Some(Right(Renewal.Renewed)) => confirmAt(sent) *> failures.set(0)","case Some(Right(Renewal.Renewed)) => Clock.nanoTime.flatMap(confirmAt) *> failures.set(0)"),
 ("no one-in-flight rule",RL,"          if busy then ZIO.unit\n","          if false then ZIO.unit\n"),
 ("one failed renewal stops the run",RL,"if n >= 2 then fire","if n >= 1 then fire"),
 ("three failed renewals needed",RL,"if n >= 2 then fire","if n >= 3 then fire"),
 ("release before the heartbeat stops",RL,"beat.stop *> release(store, runId, token, config)","release(store, runId, token, config) *> beat.stop"),
 ("tick cadence stretched by slow renewals",RL,"        beat = ZIO.sleep(config.renewEvery) *>\n          (attempt <&> ZIO.sleep(config.renewEvery)).forever","        beat = (ZIO.sleep(config.renewEvery) *> attempt).forever"),
 ("heartbeat started before bind",IN,"    bind(node, runId) *>\n      RunLeasing.guard(node, runId)(run(node, input, runId, Attempt.first, Path.root))","    RunLeasing.guard(node, runId)(\n      bind(node, runId) *> run(node, input, runId, Attempt.first, Path.root)\n    )"),
 ("DecidedButBusy turned back into a failure",IN,".catchSome { case GraphError.RunBusy(_, holder, expiresAt) =>",".catchSome { case GraphError.RunBusy(_, holder, expiresAt) if false =>"),
]
# special: the Lost(None) ignored variant and the exit-variant fix
M.insert(6,("Lost with no holder is ignored",RL,"fire(\n                    GraphError\n                      .StoreFailed(rootId, StoreError.LeaseLost(runId, LeaseLossReason.Gone))\n                  )","ZIO.unit"))
for name,f,old,new in M:
    s=open(f).read(); n=s.count(old)
    if n!=1: print(f"MUT {name}: SKIPPED count {n}",flush=True); continue
    t=s.replace(old,new)
    if name=="lease released only on success":
        t=t.replace("(beat => beat.stop *> release(store, runId, token, config))(beat =>","((beat, exit) => beat.stop *> ZIO.when(exit.isSuccess)(release(store, runId, token, config)))(beat =>")
    shutil.copy(f,f+'.orig'); open(f,'w').write(t)
    try:
        out=subprocess.run(["sbt",CMD],capture_output=True,text=True).stdout
        summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
        fails=sorted(set(re.findall(r"^\s+- (?!the lease around|resume$)(.+)$",out,re.M)))
        print(f"MUT {name}: summary={summ[-1] if summ else None} compile_error={'Compilation failed' in out or '[error] --' in out} failing={[x[:70] for x in fails]}",flush=True)
    finally:
        shutil.move(f+'.orig',f)
