"""P05. Run from an empty independent_runs/<run> with job_hashes.json."""
import csv, datetime, hashlib,json,os,random,re,statistics as st,subprocess,sys,time,traceback
from pathlib import Path
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs';os.chdir(here)
root=here.parents[1];frozen=root/'full_v1';rev=root/'rev2_vldb'
up=frozen/'builds/duckdb_bdceff3c_rel/duckdb';rel=rev/'builds/duckdb_rev2_rel/duckdb';db=Path('/dev/shm/vldb_paper/rev2_vldb/imdb_v69.duckdb')
seed=20261231;ts=time.monotonic();fams=json.loads(Path('job_hashes.json').read_bytes());assert len(fams)==113
fixed=['f128','f512','f1024','f2048'];budget=['s0.25','s0.5','s1','s2'];arms=['upstream','native']+fixed+budget
pin=['numactl','--physcpubind=0-7','--membind=0'];timer=re.compile(r'Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)')
now=lambda:datetime.datetime.utcnow().isoformat()+'Z'
def guard(ok,reason):
    if not ok:raise RuntimeError(reason)
def save(file,data):
    p=Path(file);guard(not p.exists(),str(p));t=p.with_suffix('.incomplete');t.write_text(json.dumps(data,indent=2));t.rename(p)
def sha(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for block in iter(lambda:f.read(1048576),b''):h.update(block)
    return h.hexdigest()
def settings(a):
    if a=='upstream':return {}
    v={'REV2_FILTER_NATIVE':'1','REV2_FEW_ROWS_CUTOFF':'32','REV2_POLICY':'native'}
    if a.startswith('f'):v.update(REV2_POLICY='cutoff',REV2_SPARSE_CUTOFF=a[1:])
    if a.startswith('s'):v.update(REV2_POLICY='segment_aware',REV2_SEG_ALPHA=a[1:])
    return v
sql={}
for q,h in fams.items():
    p=frozen/'data/b3/join-order-benchmark'/(q+'.sql');guard(sha(p)==h,q)
    raw=' '.join(x.strip() for x in p.read_text().splitlines() if not x.strip().startswith('--')).strip().rstrip(';')
    guard(raw.startswith('SELECT ') and ';' not in raw and not re.search(r'\b(COPY|ATTACH|INSTALL|LOAD|UPDATE|PRAGMA|DELETE|CALL)\b',raw,re.I),'query safety')
    sql[q]=re.sub(r'\bat\.','"at".',re.sub(r'\bAS\s+at\b','AS "at"',raw))+';'
test=[q for q in sql if int(q[:-1])%3==0];train=[q for q in sql if q not in test];assert len(test)==37 and len(train)==76
spec={'seed':seed,'query_path':str(p.parent),'arm_env':{a:settings(a) for a in arms},'sql':sql,'train':train,'test':test,'hashes':{k:sha(v) for k,v in [('rel',rel),('up',up),('imdb',db),('script',Path(__file__)),('inputs',Path('job_hashes.json'))]}}
assert spec['hashes']['rel']=='0329d716946178717bb71c5bb65ab6b7e6fd06a1a91272599cb111ccf1439bd8'
assert spec['hashes']['up']=='b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879'
assert spec['hashes']['imdb']=='5db5eff85b710e6d52d5b695ecfb53712c76fdbd75cb8109bcb841ad88127c1f'
if Path('spec.json').exists():guard(json.loads(Path('spec.json').read_bytes())==spec,'configuration changed')
else:save('spec.json',spec)
def resources():
    names=subprocess.check_output(['ps','-eo','comm='],text=True).splitlines();conflict=[n for n in names if n.startswith(('duckdb','clickhouse','stress-ng','sysbench'))];mem=int(re.search(r'MemAvailable:\s+(\d+)',Path('/proc/meminfo').read_text())[1]);guard(not conflict and mem>24*1024**2 and not Path(str(db)+'.wal').exists(),'resource conflict '+str(conflict))
    return dict(load=os.getloadavg(),available_kib=mem)
def launch(stage,a,ids,reps):
    label=stage+'_'+a;path=Path(label+'.json')
    if path.exists():
        x=json.loads(path.read_bytes());guard(x['ids']==ids and x['arm']==a and x['log_sha']==sha(Path(x['log'])),'checkpoint');return x
    start=time.monotonic();counter=0
    while Path(f'{label}_{counter}.log').exists():counter+=1
    log=Path(f'{label}_{counter}.log');meta=dict(arm=a,ids=ids,reps=reps,utc=now(),system=resources(),log=str(log))
    script=["SET threads=8; SET memory_limit='12GiB'; SET max_temp_directory_size='0B';",'.mode json']
    for q in ids:
        script+=['.print __Q__'+q,sql[q]]
        if reps:script+=['.timer on 6']+[sql[q]]*reps+['.timer off']
    env={k:v for k,v in os.environ.items() if not k.startswith('REV2_')};env.update(settings(a),HOME=str(here),TMPDIR=str(here))
    cmd=pin+[str(up if a=='upstream' else rel),'-readonly',str(db),'-batch','-bail','-json'];meta['argv']=cmd
    p=subprocess.run(cmd,env=env,input='\n'.join(script)+'\n',text=True,capture_output=True,timeout=160);log.write_text(p.stdout);log.with_suffix('.stderr').write_text(p.stderr)
    guard(p.returncode==0 and not p.stderr,p.stderr[:350]);meta.update(rc=p.returncode,log_sha=sha(log),elapsed=time.monotonic()-start,raw={},digests={})
    chunks=p.stdout.split('__Q__');guard(len(chunks)==len(ids)+1,'output count')
    for q,chunk in zip(ids,chunks[1:]):
        first,rest=chunk.split('\n',1);guard(first==q,'order'); vals=timer.findall(rest);guard(len(vals)==reps,'timers '+q)
        text=timer.sub('',rest).strip();decoder=json.JSONDecoder();outs=[]
        while text:
            row,stop=decoder.raw_decode(text);text=text[stop:].strip();guard(isinstance(row,list) and len(row)==1,'shape '+q);outs.append(row)
        guard(len(outs)==1+reps and all(o==outs[0] for o in outs),q+' rows')
        meta['digests'][q]=hashlib.sha256(json.dumps(outs[0],sort_keys=True).encode()).hexdigest()
        if reps:meta['raw'][q]={'wall':[float(w)*1000 for w,u,s in vals],'cpu':[(float(u)+float(s))*1000 for w,u,s in vals]}
    if a!='upstream' or reps:guard(all(meta['digests'][q]==gold[q] for q in ids),'difference '+label)
    save(path,meta);print(label,len(ids),round(time.monotonic()-ts,1),flush=True);return meta
try:
    for name,qs in [('pilot',['1a','4c','13a']),('equality',list(sql))]:
        gold=launch(name,'upstream',qs,0)['digests']
        for a in arms[1:]:launch(name,a,qs,0)
    def blocks(key,sub,qs,n,reps):
        seq=[]
        for i in range(n):
            rng=random.Random(str(seed)+key+str(i));arms_order=list(sub);rng.shuffle(arms_order);row={}
            for a in arms_order:
                order=qs.copy();rng.shuffle(order);z=launch(key+str(i),a,order,reps)
                row[a]={metric:sum(st.median(z['raw'][q][metric]) for q in qs) for metric in ['wall','cpu']}
            seq.append(row)
        return seq
    training=blocks('train',fixed+budget,train,3,1);cost={a:st.median(b[a]['wall'] for b in training) for a in fixed+budget};chosen=[min(g,key=cost.get) for g in [fixed,budget]]
    decision=dict(median_wall=cost,selected=chosen,blocks=training)
    if Path('decision.json').exists():guard(json.loads(Path('decision.json').read_bytes())==decision,'changed selection')
    else:save('decision.json',decision)
    print('frozen choices',chosen,flush=True)
    evaluation=blocks('test',list(dict.fromkeys(['upstream','native','f2048']+chosen)),test,10,2)
    save('complete.json',dict(ok=True,utc=now(),elapsed=time.monotonic()-ts,blocks=evaluation,selected=chosen));print('DONE',flush=True)
except BaseException:
    Path('failure_'+str(time.time_ns())+'.txt').write_text(traceback.format_exc());raise
