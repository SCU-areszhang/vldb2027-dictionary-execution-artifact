"""Separate output checks, diagnostic traces and performance measurements."""
from pathlib import Path
import os,sys,subprocess,statistics as st,datetime,resource,hashlib,json,traceback,csv,time,random,re,math
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs'
os.chdir(here);os.umask(0o077);resource.setrlimit(resource.RLIMIT_CORE,(0,0))
root=here.parents[1];build=here.parent/os.getenv('P09_BUILD','P09-build01');rev=root/'rev2_vldb';up=root/'full_v1/builds/duckdb_bdceff3c_rel/duckdb';base=rev/'builds/duckdb_rev2_rel/duckdb';rel=build/'demand_rel';prof=build/'demand_prof'
db=Path(os.environ['INPUT_DB']).resolve(strict=True);cfg=json.loads(Path('plan.json').read_bytes());seed=cfg['seed'];bstat=json.loads((build/'build.json').read_bytes());assert bstat['ok']
cpus=cfg.get('cpus','0');threads=cfg.get('threads',1);blocks=cfg['blocks'];warm=cfg['warmups'];reps=cfg['reps'];start=time.monotonic()
now=lambda:datetime.datetime.utcnow().isoformat()+'Z'
plans={'upstream':{},'patched':{},'native':{},'demand':{'P09_MODE':'demand'},'full':{'P09_MODE':'full'},'full_flat':{'P09_MODE':'full_flat'},'off':{'REV2_DISABLE_EXPR_DICT_OPT':'1'},'sparse':{'REV2_POLICY':'always_sparse','REV2_FILTER_NATIVE':'1'},'fixed1024':{'REV2_POLICY':'cutoff','REV2_FILTER_NATIVE':'1','REV2_SPARSE_CUTOFF':'1024'},'s2':{'REV2_POLICY':'segment_aware','REV2_FILTER_NATIVE':'1','REV2_SEG_ALPHA':'2.0'},'fixed_demand':{'REV2_POLICY':'cutoff','REV2_FILTER_NATIVE':'1','REV2_SPARSE_CUTOFF':'1024','P09_MODE':'demand'}}
arms=cfg['arms'];assert all(a in plans for a in arms) and 'native' in arms and 'demand' in arms
cases=cfg['cases'];timer=re.compile(r'Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)')
def sha(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for v in iter(lambda:f.read(1048576),b''):h.update(v)
    return h.hexdigest()
def save(f,obj):
    with Path(f).open('x') as fd:json.dump(obj,fd,indent=2)
def check(cond,reason):
    if not cond:raise RuntimeError(reason)
def record(f):return json.loads(Path(f).read_bytes())
def conflict():
    busy=[s for s in subprocess.check_output(['ps','-eo','comm='],text=True).splitlines() if s.startswith(('duckdb','demand_','clickhouse','sysbench'))];check(not busy and not Path(str(db)+'.wal').exists(),('conflict',busy))
    check(int(re.search(r'MemAvailable:\s+(\d+)',Path('/proc/meminfo').read_text())[1])>12*1024**2,'memory')
fields='fn mode slots rows first eval prior same_vector payload_bytes tag_bytes scratch_bytes'.split()
def invoke(a,tag,sql,profile=False,large=False):
    d=here/tag;d.mkdir(exist_ok=False);env={k:v for k,v in os.environ.items() if not k.startswith(('REV2_','P09_'))};env.update(plans[a]);env.update(HOME=str(d),TMPDIR=str(d),OMP_NUM_THREADS='1')
    exe=prof if profile else (up if a=='upstream' else base if a=='patched' else rel)
    if profile:env.update(REV2_PROF_OUT=str(d/'scan.json'),P09_TRACE_PATH=str(d/'events.csv'))
    cmd=['/usr/bin/time','-f','%M','-o',str(d/'peak_kib'),'numactl','--physcpubind='+cpus,'--membind=0',str(exe),'-readonly',str(db),'-batch','-csv','-noheader','-bail']
    text=f"SET threads={threads}; SET memory_limit='4GiB'; SET max_temp_directory_size='0B';\n"+sql+'\n';(d/'query.sql').write_text(text)
    t=time.monotonic();p=subprocess.run(cmd,cwd=d,input=text.encode('utf8'),capture_output=True,timeout=120,env=env)
    (d/'stderr').write_bytes(p.stderr);meta={'utc':now(),'rc':p.returncode,'elapsed':time.monotonic()-t,'output_sha':hashlib.sha256(p.stdout).hexdigest(),'cmd':cmd,'arm':a}
    if not large:(d/'stdout').write_bytes(p.stdout)
    save(d/'launch.json',meta);check(p.returncode==0 and not p.stderr,(tag,p.returncode,p.stderr[:200]));return p.stdout,int((d/'peak_kib').read_text())
def profile_data(tag):
    d=here/tag;ev=d/'events.csv';raw=record(d/'scan.json') if (d/'scan.json').exists() else {}
    out={k:raw.get(k,0) for k in ['segments_total','segments_dict_fsst','segments_sparse_eligible','segments_built','segments_built_eligible','ensure_decoded_entries','sparse_decoded_entries','total_decoded_entries','expr_dict_opt_fill_skips','expr_dict_opt_builds','expr_dict_opt_entries_eval','expr_dict_opt_cache_hits']}
    entries=[dict(zip(fields,[row[0],row[1]]+list(map(int,row[2:])))) for row in csv.reader(ev.open())] if ev.exists() else []
    out.update(events=len(entries),functions=sorted(set(z['fn'] for z in entries)))
    for k in ['rows','first','eval','prior','same_vector']:out[k]=sum(z[k] for z in entries)
    for k in ['payload_bytes','tag_bytes','scratch_bytes','slots']:out['max_'+k]=max([z[k] for z in entries] or [0])
    if entries and entries[0]['mode']=='demand':check(all(e['rows']==e['eval']+e['prior']+e['same_vector'] for e in entries),'event balance')
    return out
def sqls(q):
    source=q['source'];e=q['expr'];pk=q.get('pk','id')
    return (f'SELECT count(*),sum({e}) {source};',f'SELECT {pk},{e} AS y {source} ORDER BY 1,2;',f'SELECT count(*),count(DISTINCT s),count(*)-count(s) {source};')
def gate():
    for name,q in cases.items():
        conflict();agg,ordered,distinct=sqls(q);ref,_=invoke('upstream','reference_'+name,agg);rows,_=invoke('upstream','rows_'+name,ordered,large=True);s,_=invoke('upstream','distinct_'+name,distinct);n,ndv,nulls=map(int,s.strip().split(b','));check(n>0 and int(ref.split(b',')[0])==n,'counts')
        if q.get('oracle'):
            vals,_=invoke('upstream','oracle_'+name,'SELECT id,s '+q['source']+' ORDER BY id;',large=True)
            expected=[(int(i),str(v.find('77')+1)) for i,v in csv.reader(vals.decode('utf8').splitlines())];check(expected==[(int(i),v) for i,v in csv.reader(rows.decode().splitlines())],'independent substring positions')
        reports={};matches=[]
        for a in arms:
            if a!='upstream':
                out,_=invoke(a,'ordered_'+name+'_'+a,ordered,large=True);check(out==rows,'ordered output '+name+' '+a)
            matches.append(a)
            if a in ['upstream','patched']:continue
            tag='prof_'+name+'_'+a;v,_=invoke(a,tag,agg,True);check(v==ref,'profiler output '+tag);reports[a]=profile_data(tag)
        m=reports['demand'];check((m['rows']>0 and m['eval']>0) or (q.get('allow_bypass') and m['rows']==m['eval']==0),'no active memoization '+name)
        for a in ['native','full','full_flat','off']:
            if a in reports:
                for k in ['segments_built','sparse_decoded_entries','ensure_decoded_entries']:check(m[k]==reports[a][k],(name,a,k,'scan drift'))
        if q.get('one'):
            check(m['first']==1 and m['rows']==n and m['eval']==ndv+int(nulls>0) and m['prior']>0,(name,'distinct key check',n,ndv,nulls,m))
        meta=dict(ref=ref.decode().strip(),rows=n,ndv=ndv,nulls=nulls,matches=matches,order_sha=hashlib.sha256(rows).hexdigest(),profiles=reports)
        save('gate_'+name+'.json',meta);print('verified',name,n,ndv,m['rows'],m['eval'],m['prior'],m['same_vector'],flush=True)
def bench():
    result={q:{a:[] for a in arms} for q in cases}
    for b in range(blocks):
        conflict();rng=random.Random(str(seed)+'_'+str(b));order=arms.copy();rng.shuffle(order)
        for a in order:
            tag='time_'+str(b)+'_'+a;unit=Path(tag+'.json')
            if unit.exists():
                notes=record(unit);check(sha(Path(tag)/'stdout')==notes['sha'],'raw drift')
            else:
                names=list(cases);rng.shuffle(names);script=''
                for name in names:
                    q=sqls(cases[name])[0]+'\n';script+='.print __case__'+name+'\n'+q*warm+'.timer on 6\n'+q*reps+'.timer off\n'
                data,rss=invoke(a,tag,script);chunks=data.decode().split('__case__')[1:];check(len(chunks)==len(names),'case count');notes={'peak_kib':rss,'raw':{},'sha':hashlib.sha256(data).hexdigest()}
                for chunk,name in zip(chunks,names):
                    title,body=chunk.split('\n',1);check(title==name,'bad case order');ticks=timer.findall(body);values=[x for x in timer.sub('',body).splitlines() if x];check(len(ticks)==reps and values==[record('gate_'+name+'.json')['ref']]*(warm+reps),('timer/result mismatch',name,a,len(ticks),len(values)))
                    notes['raw'][name]=dict(cpu=[(float(u)+float(s))*1000 for w,u,s in ticks],wall=[float(w)*1000 for w,u,s in ticks])
                save(unit,notes)
            for name,r in notes['raw'].items():result[name][a].append({'rss':notes['peak_kib'],**{k:st.median(v) for k,v in r.items()}})
        print('block',b+1,'seconds',round(time.monotonic()-start,1),flush=True)
    save('medians.json',result)
    for name,r in result.items():
        for a in arms:
            ratio=[x['cpu']/y['cpu'] for x,y in zip(r[a],r['native'])];print(name,a,*(round(st.median(x[m] for x in r[a]),4) for m in ['cpu','wall','rss']),round(st.median(ratio),5),flush=True)
if __name__=='__main__':
    action=sys.argv[1];assert action in ('gate','time');status={'ok':False,'phase':action,'utc':now()};check(not Path(action+'.json').exists(),'finished run')
    try:
        conflict();fingerprint={k:sha(p) for k,p in [('upstream',up),('base',base),('rel',rel),('prof',prof),('db',db),('script',Path(__file__)),('plan',Path('plan.json'))]};status.update(sha=fingerprint,plans={k:plans[k] for k in arms},seed=seed,cpu=cpus,threads=threads)
        for k in ['prof','rel']:check(fingerprint[k]==bstat['sha'][k],k)
        check(fingerprint['base']==bstat['sha']['base_rel'] and fingerprint['upstream']=='b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879','reference hash')
        if action=='gate':gate()
        else:
            existing=record('gate.json');check(existing['ok'] and existing['sha']==fingerprint,'gate failed or changed');bench()
        status['ok']=True
    except BaseException:
        status['error']=traceback.format_exc();raise
    finally:
        status.update(elapsed=time.monotonic()-start);save(action+'.json',status)

