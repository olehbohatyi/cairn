import subprocess, re, shutil, sys
PG='store-postgres/src/main/scala/cairn/store/postgres/PostgresStore.scala'
IM='store-memory/src/main/scala/cairn/store/InMemoryStore.scala'
audit_ins = '''Using.resource(conn.prepareStatement(InsertGateDecision)) { ps =>
          ps.setString(1, runId.value)
          ps.setString(2, gate.value)
          ps.setInt(3, attempt.value)
          ps.setString(4, decision.toString)
          ps.setString(5, decidedBy)
          setOptString(ps, 6, reason)
          ps.setObject(7, toOffset(at))
          ps.executeUpdate()
        }
        '''
M=[
 # name, file, old, new, kind
 ("PG evaluate overwrites on a second call",PG,"VALUES (?, ?, ?, ?, ?) ON CONFLICT (run_id, gate_key, attempt) DO NOTHING","VALUES (?, ?, ?, ?, ?) ON CONFLICT (run_id, gate_key, attempt) DO UPDATE SET status = EXCLUDED.status, evaluated_at = EXCLUDED.evaluated_at","pg"),
 ("PG decide updates an already-decided row",PG,"AND attempt = ? AND status = 'pending'\"","AND attempt = ?\"","pg"),
 ("PG decide writes no audit row",PG,'"VALUES (?, ?, ?, ?, ?, ?, ?)"','"SELECT ?, ?, ?, ?, ?, ?, ? WHERE false"',"pg"),
 ("PG stale decide writes an audit row",PG,"      else\n        selectGate(conn, runId, gate, attempt).map(\n          _.fold(Decide.NoSuchGate)","      else\n        "+audit_ins+"selectGate(conn, runId, gate, attempt).map(\n          _.fold(Decide.NoSuchGate)","pg"),
 ("PG delete removes the audit rows",PG,'      update(conn, "DELETE FROM cairn_gate WHERE run_id = ?", runId.value)\n','      update(conn, "DELETE FROM cairn_gate WHERE run_id = ?", runId.value)\n      update(conn, "DELETE FROM cairn_gate_decision WHERE run_id = ?", runId.value)\n',"pg"),
 ("PG delete keeps gate state",PG,'      update(conn, "DELETE FROM cairn_gate WHERE run_id = ?", runId.value)\n','',"pg"),
 ("PG delete keeps the lease",PG,'      update(conn, "DELETE FROM cairn_run_lease WHERE run_id = ?", runId.value)\n','',"pg"),
 ("PG claim never takes over an expired lease",PG,"WHERE cairn_run_lease.expires_at <= clock_timestamp() ","WHERE false ","pg"),
 ("PG claim always takes over",PG,"expires_at = EXCLUDED.expires_at WHERE cairn_run_lease.expires_at <= clock_timestamp() ","expires_at = EXCLUDED.expires_at ","pg"),
 ("PG expiry comparison < instead of <=",PG,"WHERE cairn_run_lease.expires_at <= clock_timestamp() ","WHERE cairn_run_lease.expires_at < clock_timestamp() ","pg"),
 ("PG renew ignores the token",PG,'"WHERE run_id = ? AND token = ?"\n\n  private val ReleaseLease','"WHERE run_id = ? AND ? IS NOT NULL"\n\n  private val ReleaseLease',"pg"),
 ("PG release ignores the token",PG,'"DELETE FROM cairn_run_lease WHERE run_id = ? AND token = ?"','"DELETE FROM cairn_run_lease WHERE run_id = ? AND ? IS NOT NULL"',"pg"),
 ("PG token resets on delete",PG,"nextval('cairn_lease_token')","(SELECT coalesce(max(token), 0) + 1 FROM cairn_run_lease)","pg"),
 ("PG two claims get the same token",PG,"nextval('cairn_lease_token')","1","pg"),
 ("MEM evaluate overwrites on a second call",IM,"        case Some(existing) => (existing, s)","        case Some(existing) =>\n          val c = existing.copy(status = if required then GateStatus.Pending else GateStatus.NotRequired, evaluatedAt = at)\n          (c, s.copy(gates = s.gates.updated(key, c)))","mem"),
 ("MEM decide updates an already-decided row",IM,"case Some(current) if current.status != GateStatus.Pending =>","case Some(current) if false =>","mem"),
 ("MEM decide writes no audit row",IM,"s.copy(gates = s.gates.updated(key, decided), decisions = s.decisions :+ record)","s.copy(gates = s.gates.updated(key, decided))","mem"),
 ("MEM stale decide writes an audit row",IM,"          (Decide.AlreadyDecided(current), s)","          (Decide.AlreadyDecided(current), s.copy(decisions = s.decisions :+ GateDecisionRecord(runId, gate, attempt, decision, decidedBy, reason, at)))","mem"),
 ("MEM delete removes the audit rows",IM,"        leases = s.leases - runId\n","        leases = s.leases - runId,\n        decisions = s.decisions.filterNot(_.runId == runId)\n","mem"),
 ("MEM delete keeps gate state",IM,"        gates = s.gates.filterNot { case (k, _) => k.runId == runId },\n","","mem"),
 ("MEM delete keeps the lease",IM,",\n        leases = s.leases - runId\n","\n","mem"),
 ("MEM claim never takes over an expired lease",IM,"case Some(held) if now.isBefore(held.expiresAt) =>","case Some(held) =>","mem"),
 ("MEM claim always takes over",IM,"case Some(held) if now.isBefore(held.expiresAt) =>","case Some(held) if false =>","mem"),
 ("MEM expiry comparison > instead of >=",IM,"case Some(held) if now.isBefore(held.expiresAt) =>","case Some(held) if !now.isAfter(held.expiresAt) =>","mem"),
 ("MEM renew ignores the token",IM,"          case Some(held) if held.token == token =>\n            (\n              Renewal.Renewed,","          case Some(held) =>\n            (\n              Renewal.Renewed,","mem"),
 ("MEM release ignores the token",IM,"        case Some(held) if held.token == token => s.copy(leases = s.leases - runId)","        case Some(held) => s.copy(leases = s.leases - runId)","mem"),
 ("MEM token resets on delete",IM,"        leases = s.leases - runId\n","        leases = s.leases - runId,\n        nextToken = 0L\n","mem"),
 ("MEM two claims get the same token",IM,"val token = s.nextToken + 1","val token = 7L","mem"),
]
only = sys.argv[1] if len(sys.argv)>1 else None
for name,f,old,new,kind in M:
    if only and not name.startswith(only): continue
    s=open(f).read()
    n=s.count(old)
    if n!=1:
        print(f"MUT {name}: SKIPPED, pattern count {n}", flush=True); continue
    shutil.copy(f,f+'.orig')
    open(f,'w').write(s.replace(old,new))
    try:
        cmds = ["storePostgres/testOnly cairn.store.postgres.PostgresContractSpec"] if kind=="pg" else ["storePostgres/testOnly cairn.store.postgres.InMemoryContractSpec","storeMemory/testOnly cairn.store.InMemoryLeaseSpec"]
        total=[]
        for c in cmds:
            out=subprocess.run(["sbt",c],capture_output=True,text=True).stdout
            summ=re.findall(r"(\d+) tests passed\. (\d+) tests failed",out)
            fails=sorted(set(re.findall(r"^\s+- (?!run binding|gate contract|schema|.* / )(.+)$",out,re.M)))
            comp="Compilation failed" in out or "[error] -- " in out
            total.append((c.split('.')[-1],summ[-1] if summ else None,fails,comp))
        print(f"MUT {name}: "+" | ".join(f"{c}: summary={s} compile_error={comp} failing={fl}" for c,s,fl,comp in total), flush=True)
    finally:
        shutil.move(f+'.orig',f)
