import subprocess, re, shutil
RL='core/src/main/scala/cairn/RunLeasing.scala'
CMD="storeMemory/testOnly cairn.store.LeaseRunSpec"
M=[
 ("heartbeat not stopped at the end",RL,"        held.beat.stop *> release(held.store, runId, held.token, held.config)","        release(held.store, runId, held.token, held.config)"),
 ("the run waits for the heartbeat's verdict after the body ends",RL,"        case Right(held) => body.raceFirst(held.beat.failed)","        case Right(held) => body.flatMap(a => held.beat.failed.timeout(30.seconds).as(a))"),
]
for name,f,old,new in M:
    s=open(f).read(); n=s.count(old)
    if n!=1: print(f"MUT {name}: SKIPPED count {n}",flush=True); continue
    shutil.copy(f,f+'.orig'); open(f,'w').write(s.replace(old,new))
    try:
        out=subprocess.run(["sbt",CMD],capture_output=True,text=True).stdout
        summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
        fails=sorted(set(re.findall(r"^\s+- (?!the lease around)(.+)$",out,re.M)))
        print(f"MUT {name}: summary={summ[-1] if summ else None} compile_error={'Compilation failed' in out or '[error] --' in out} failing={[x[:90] for x in fails]}",flush=True)
    finally:
        shutil.move(f+'.orig',f)
