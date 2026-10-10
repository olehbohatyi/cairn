import subprocess, re, shutil
GD='core/src/main/scala/cairn/GateDecisions.scala'
IN='core/src/main/scala/cairn/Interpreter.scala'
PA='core/src/main/scala/cairn/Path.scala'
SPECS="storeMemory/testOnly cairn.store.GateDecisionsSpec cairn.store.ResumeSpec"
PSPEC="core/testOnly cairn.PathEncodingSpec"
M=[
 ("decide skips the fingerprint check",GD,"if !consistent || !gates.contains(Fingerprint.positionText(gate.segments)) then","if !consistent then",SPECS),
 ("decide skips the key/segments consistency check",GD,"if !consistent || !gates.contains(Fingerprint.positionText(gate.segments)) then","if !gates.contains(Fingerprint.positionText(gate.segments)) then",SPECS),
 ("resume runs after an opposite decision",IN,"case DecideResult.AlreadyDecided(current) if sameDecision(current.status) =>","case DecideResult.AlreadyDecided(current) =>",SPECS),
 ("resume does not run after a same-decision retry",IN,"case DecideResult.AlreadyDecided(current) if sameDecision(current.status) =>","case DecideResult.AlreadyDecided(current) if false =>",SPECS),
 ("pending treats stale as live",GD,"                    .filter(segments => gates.contains(Fingerprint.positionText(segments)))\n","",SPECS),
 ("decode mis-decodes an escaped slash",PA,"if c == '\\\\' || c == '/' || c == '~' then current.append(c) else valid = false","if c == '\\\\' || c == '~' then current.append(c) else if c == '/' then { segments += current.toString; current.clear() } else valid = false",PSPEC),
]
for name,f,old,new,cmd in M:
    s=open(f).read(); n=s.count(old)
    if n!=1: print(f"MUT {name}: SKIPPED count {n}",flush=True); continue
    shutil.copy(f,f+'.orig'); open(f,'w').write(s.replace(old,new))
    try:
        out=subprocess.run(["sbt",cmd],capture_output=True,text=True).stdout
        summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
        fails=sorted(set(re.findall(r"^\s+- (?!gate decisions against|resume$|store-key)(.+)$",out,re.M)))
        print(f"MUT {name}: summary={summ[-1] if summ else None} compile_error={'Compilation failed' in out or '[error] --' in out} failing={fails}",flush=True)
    finally:
        shutil.move(f+'.orig',f)
