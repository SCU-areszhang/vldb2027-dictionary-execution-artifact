"""P03d. Serial ClickHouse local pilot. No server, no external tables."""
from pathlib import Path
import sys,os,subprocess,hashlib,statistics,random,re,json,time,traceback
cwd=Path(__file__).resolve().parent;assert cwd.parent.name=='independent_runs'
binpath=cwd.parents[1]/'full_v1/builds/clickhouse_26_11/clickhouse'
os.sched_setaffinity(0,{0});os.nice(10);started=time.monotonic();phase=sys.argv[1];assert phase in ['gate','run']
output=cwd/(phase+'.json');assert not output.exists()
seed=20261230;rng=random.Random(seed)
R={'seed':seed,'phase':phase,'ok':False,'cells':[],'utc':time.strftime('%FT%TZ',time.gmtime()),'code':hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
cmd=[str(binpath),'local','--max_threads','1','--max_memory_usage','1073741824','--max_block_size','65536','--low_cardinality_max_dictionary_size','1048576','--low_cardinality_use_single_dictionary_for_part','0','--preferred_block_size_bytes','0','--multiquery','--time','--print-profile-events','--progress=off'];R['args']=cmd
arms={'preserved':'s','cast':'CAST(s AS String)','plain':'p'}
def measure(n,k,block,blocks,salt,salt2):
    tag=f'{phase}_{block}_{n}_{k}';num=65536*blocks
    def enc(key):return f"leftPad(hex(toUInt32(({key}) * 2654435761 + {salt})),8,'0')"
    suffix=f"leftPad(hex(toUInt32(did * 2246822519 + {salt2})),8,'0')"
    payload=f"concat({enc('did % '+str(k))},{suffix},repeat('F',32))"
    sql=["CREATE TABLE x (p String, s LowCardinality(String)) ENGINE=MergeTree ORDER BY tuple() SETTINGS index_granularity=8192, index_granularity_bytes=0",f"INSERT INTO x SELECT v,v FROM (SELECT {payload} AS v FROM (SELECT number % {n} AS did FROM numbers({num})))",
    "SELECT blockNumber() AS b, count(), min(length(p)),max(length(p)),uniqExact(p),uniqExact(substring(s,1,8)),max(lowCardinalityIndices(s)),max(lowCardinalityIndices(substring(s,1,8))),countIf(CAST(s AS String)!=p OR CAST(substring(s,1,8) AS String)!=substring(p,1,8)),any(toTypeName(substring(s,1,8))),any(toTypeName(substring(CAST(s AS String),1,8))) FROM x GROUP BY b ORDER BY b"]
    sql.append("SELECT count(),sum(rows) FROM system.parts WHERE active AND table='x' AND database=currentDatabase()")
    labels=[]
    for rep in range(4):
        order=list(arms);rng.shuffle(order)
        for key in order:
            sql.append(f'SELECT sum(length(substring({arms[key]},1,8))) FROM x');labels.append((key,rep))
    script=';\n'.join(sql)+';\n';(cwd/(tag+'.sql')).write_text(script)
    scratch=cwd/tag; scratch.mkdir()
    res=subprocess.run(cmd+["--path",str(scratch/"storage")],input=script,text=True,capture_output=True,timeout=35,cwd=scratch,env=dict(os.environ,HOME=str(scratch),TMPDIR=str(scratch)))
    (cwd/(tag+'.out')).write_text(res.stdout);(cwd/(tag+'.log')).write_text(res.stderr)
    assert res.returncode==0,res.stderr[-450:]
    data=res.stdout.strip().splitlines();assert len(data)==blocks+13,(len(data),data[:3])
    checks=[row.split('\t') for row in data[:blocks]]
    for row in checks:
        assert list(map(int,row[1:9]))==[65536,48,48,n,k,n,k,0],row
        assert row[9:]==['LowCardinality(String)','String'],row
    assert data[blocks].split()==["1",str(num)],data[blocks]
    assert all(int(x)==num*8 for x in data[blocks+1:])
    tokens=re.split(r'(?m)^([0-9]+\.[0-9]+)\s*$',res.stderr);assert len(tokens)==len(sql)*2+1,(len(tokens),len(sql))
    times={a:{'cpu_us':[],'wall_ms':[]} for a in arms}
    for i,(key,rep) in enumerate(labels,4):
        if not rep:continue
        log=tokens[2*i];wall=float(tokens[2*i+1])*1000
        val=sum(int(t) for t in re.findall(r'\[ 0 \] (?:User|System)TimeMicroseconds: (\d+) \(increment\)',log));assert val>0,(i,log[:160])
        times[key]['cpu_us'].append(val);times[key]['wall_ms'].append(wall)
    R['cells'].append(dict(input=n,output=k,launch=block,salt=salt,salt2=salt2,block_checks=checks,order=labels,times=times))
    print(tag,[(a,statistics.median(t['cpu_us'])) for a,t in times.items()],flush=True)
try:
    h=hashlib.sha256()
    with binpath.open('rb') as f:
        for b in iter(lambda:f.read(1048576),b''):h.update(b)
    R['sha']=h.hexdigest();assert R['sha']=='ceeaac74138a8fc3e01a5960ced3566b35f2d484d989ca68d372983e2a2bbdea'
    if phase=='gate':measure(8192,1,0,1,139,291)
    else:
        gate=json.loads((cwd/'gate.json').read_bytes());assert gate['ok'] and gate['code']==R['code']
        for i in range(5):
            salt=rng.randrange(100000,2**31);salt2=rng.randrange(1,2**31);cells=[(n,k) for n in [16384] for k in [1,n]];rng.shuffle(cells)
            for n,k in cells:
                assert time.monotonic()-started<300 and os.getloadavg()[0]<4
                measure(n,k,i,8,salt,salt2)
    R['ok']=True
except BaseException:
    R['error']=traceback.format_exc();raise
finally:
    R['seconds']=time.monotonic()-started;output.write_text(json.dumps(R,indent=2))


