import subprocess, re, shutil
PG='store-postgres/src/main/scala/cairn/store/postgres/PostgresStore.scala'
RL='core/src/main/scala/cairn/RunLeasing.scala'
CMD="storePostgres/testOnly cairn.store.postgres.PostgresLeasePoolSpec"
def anchored(anchor, old, new):
    def f(s):
        i=s.index(anchor); j=s.index(old,i); return s[:j]+new+s[j+len(old):]
    return f
M=[
 ("claimRun on the main pool",PG,anchored("  def claimRun(","transactionOn(leaseDs) { conn =>","transaction { conn =>")),
 ("renewRun on the main pool",PG,anchored("  def renewRun(","transactionOn(leaseDs) { conn =>","transaction { conn =>")),
 ("releaseRun on the main pool",PG,anchored("  def releaseRun(","ioOn(leaseDs) { conn =>","io { conn =>")),
 ("lease pool size not validated",PG,anchored("def layer(config: PostgresConfig)","if config.leasePoolSize < 1 then","if config.leasePoolSize < 0 then")),
 ("heartbeat never renews, against real Postgres",RL,anchored("val attempt","          if busy then ZIO.unit\n","          if true then ZIO.unit\n") if False else (lambda s: s.replace("          if busy then ZIO.unit\n","          if true then ZIO.unit\n",1))),
]
for name,f,fn in M:
    s=open(f).read(); t=fn(s)
    if t==s: print(f"MUT {name}: NO CHANGE",flush=True); continue
    shutil.copy(f,f+'.orig'); open(f,'w').write(t)
    try:
        out=subprocess.run(["sbt",CMD],capture_output=True,text=True).stdout
        summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
        fails=sorted(set(re.findall(r"^\s+- (?!the reserved lease pool)(.+)$",out,re.M)))
        print(f"MUT {name}: summary={summ[-1] if summ else None} compile_error={'Compilation failed' in out or '[error] --' in out} failing={[x[:80] for x in fails]}",flush=True)
    finally:
        shutil.move(f+'.orig',f)
