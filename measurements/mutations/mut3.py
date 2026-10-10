import subprocess, re, shutil
PG='store-postgres/src/main/scala/cairn/store/postgres/PostgresStore.scala'
IM='store-memory/src/main/scala/cairn/store/InMemoryStore.scala'
M=[
 ("MEM renew: Lost always names nobody",IM,"            (Renewal.Lost(other.map(h => LeaseHolder(h.holder, h.expiresAt))), s)","            (Renewal.Lost(None), s)","InMemoryContractSpec"),
 ("MEM renew: Lost names a holder even when there is none",IM,"            (Renewal.Lost(other.map(h => LeaseHolder(h.holder, h.expiresAt))), s)","            (Renewal.Lost(Some(other.fold(LeaseHolder(\"\", java.time.Instant.EPOCH))(h => LeaseHolder(h.holder, h.expiresAt)))), s)","InMemoryContractSpec"),
 ("PG renew: Lost always names nobody",PG,"            if rs.next() then\n              Some(\n                LeaseHolder(","            if false then\n              Some(\n                LeaseHolder(","PostgresContractSpec"),
 ("PG renew: Lost names a holder even when there is none",PG,"            else None\n          }\n        })\n    }","            else Some(LeaseHolder(\"\", Instant.EPOCH))\n          }\n        })\n    }","PostgresContractSpec"),
]
for name,f,old,new,spec in M:
    s=open(f).read(); n=s.count(old)
    if n!=1: print(f"MUT {name}: SKIPPED count {n}",flush=True); continue
    shutil.copy(f,f+'.orig'); open(f,'w').write(s.replace(old,new))
    try:
        out=subprocess.run(["sbt",f"storePostgres/testOnly cairn.store.postgres.{spec}"],capture_output=True,text=True).stdout
        summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
        fails=sorted(set(re.findall(r"^\s+- (?!gate contract|run binding)(.+)$",out,re.M)))
        print(f"MUT {name}: summary={summ[-1] if summ else None} compile_error={'Compilation failed' in out} failing={fails}",flush=True)
    finally:
        shutil.move(f+'.orig',f)
