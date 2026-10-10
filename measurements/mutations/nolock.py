import sys
a=sys.argv[1]; p='store-postgres/src/main/scala/cairn/store/postgres/PostgresStore.scala'; s=open(p).read()
i=s.index(a); l="      lockRun(conn, runId)\n"; j=s.index(l,i); open(p,'w').write(s[:j]+s[j+len(l):])
