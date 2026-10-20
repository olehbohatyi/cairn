import os,re,sys,json
T=os.environ['TMPDIR']; sys.path.insert(0,T)
import parse
TR=re.compile(r'TRACE \+(-?\d+)ms \[([^\]]+)\] (.*)')
runs=[l.split() for l in open(T+'/ab-runs.txt') if l.strip()]
def blocks(lines):
    tr=[]
    for l in lines:
        m=TR.search(l)
        if m: tr.append((int(m.group(1)),m.group(2),m.group(3)))
    starts=[i for i,(o,th,m) in enumerate(tr) if m.startswith('FENCE-TICK') and -5<=o<=12 and 785<=int(re.search(r'remaining=(-?\d+)',m).group(1))<=799]
    out=[]
    for s in starts:
        fire=sig=res=None
        for j in range(s,min(len(tr),s+3000)):
            o,th,m=tr[j]
            if fire is None and m.startswith('FIRE') and 'saturated' in m and 700<=o<=900: fire=o; continue
            if fire is not None and sig is None and m.startswith('SIGNAL-DONE') and abs(o-fire)<=5: sig=o; continue
            if sig is not None and res is None and m=='RACE-SIDE-RESUMED' and sig<=o<=4000: res=(o,th); break
        out.append((fire,sig,res))
    return out
rows=[]
for id,v in runs:
    jobs=parse.run(id)
    for jdk in ('17','21'):
        lines=jobs.get(jdk,[])
        if not any('TRACE' in l for l in lines): rows.append(dict(id=id,v=v,jdk=jdk,none=True)); continue
        sat={}
        for l in lines:
            m=re.search(r'SATURATION (yielding|non-yielding) Timeline\((.*)\)',l)
            if m and m.group(1) not in sat: sat[m.group(1)]=m.group(2)
        ov=None
        for l in lines:
            m=re.search(r'OVERSUBSCRIBED interrupted ms: (.*?)(\x1b|$)',l)
            if m: ov=re.findall(r'Some\((\d+)\)|None',m.group(1)); ov=[(int(a) if a else None) for a in re.findall(r'Some\((\d+)\)|(None)',m.group(1)) for a in [a[0] or None]] ; break
        bl=blocks(lines)
        rows.append(dict(id=id,v=v,jdk=jdk,sat=sat,ov=ov,blocks=bl))
json.dump(rows,open(T+'/ab_rows.json','w'))
def delta(b):
    f,s,r=b
    return (r[0]-s) if (r and s is not None) else None
for v in ('control','A','B'):
    for jdk in ('17','21'):
        R=[r for r in rows if r['v']==v and r['jdk']==jdk and not r.get('none')]
        ys=[];ints=[];ovrun_fail=0;ovint=[];ovdel=[];ovruns=0
        for r in R:
            bl=r['blocks']
            if len(bl)>=1:
                d=delta(bl[0]); ys.append(d)
            m=re.match(r'(?:Some\((\d+)\)|None)',r['sat'].get('yielding','?'))
            ints.append(int(m.group(1)) if m and m.group(1) else None)
            if r['ov'] is not None:
                ovruns+=1
                ovint+=r['ov']
                if any(x is None or x>=1200 for x in r['ov']): ovrun_fail+=1
            for b in bl[2:10]: ovdel.append(delta(b))
        n=len(R)
        late=sum(1 for d in ys if d is not None and d>=1100)
        print(f"{v:8} JDK{jdk}: attempts={n} | yielding delta(ms): {sorted(x for x in ys if x is not None)} (>=1100: {late}) | yielding interrupted: {sorted(x for x in ints if x is not None)} none={sum(1 for x in ints if x is None)}")
        print(f"{'':16}oversubscribed: runs failing {ovrun_fail}/{ovruns}; trials interrupted<1200: {sum(1 for x in ovint if x is not None and x<1200)}/{len(ovint)}; trial deltas median={sorted(x for x in ovdel if x is not None)[len([x for x in ovdel if x is not None])//2] if [x for x in ovdel if x is not None] else None}")
