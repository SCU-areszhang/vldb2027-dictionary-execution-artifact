"""Run both supported scalar expressions in the unmodified ClickBench SQL file."""
from pathlib import Path
import os,resource,json,time,subprocess,re,hashlib,random,traceback,sys,statistics as st
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs';root=here.parents[1];os.chdir(here);os.umask(0o077);resource.setrlimit(resource.RLIMIT_CORE,(0,0))
source=root/'full_v1/data/b3/ClickBench/duckdb/queries.sql';db=Path(os.environ['CLICKBENCH_DATABASE']);build=here.parent/'P09-build01';up=root/'full_v1/builds/duckdb_bdceff3c_rel/duckdb';rel=build/'demand_rel';prof=build/'demand_prof'
load=lambda p:json.loads(Path(p).read_bytes());phase=sys.argv[1];assert phase in ['gate','time'];start=time.monotonic();seed=20270109
arms={'upstream':{},'native':{},'demand':{'P09_MODE':'demand'},'full_flat':{'P09_MODE':'full_flat'},'off':{'REV2_DISABLE_EXPR_DICT_OPT':'1'},'sparse':{'REV2_POLICY':'always_sparse','REV2_FILTER_NATIVE':'1'},'fixed1024':{'REV2_POLICY':'cutoff','REV2_FILTER_NATIVE':'1','REV2_SPARSE_CUTOFF':'1024'},'s2':{'REV2_POLICY':'segment_aware','REV2_SEG_ALPHA':'2.0','REV2_FILTER_NATIVE':'1'}}
queries=[x.strip() for x in source.read_text().splitlines() if x.strip() and not x.strip().startswith('--')];assert len(queries)==43
ids=['q'+str(i) for i,q in enumerate(queries) if re.search(r'\b(instr|strlen|length|levenshtein|strpos)\s*\(',q,re.I)];assert ids==['q27','q28']
now=lambda:time.strftime('%FT%TZ',time.gmtime())
def save(p,obj):
    with Path(p).open('x') as f:json.dump(obj,f,indent=2)
def sha(p):
    h=hashlib.sha256()
    with Path(p).open('rb') as f:
        for b in iter(lambda:f.read(2**20),b''):h.update(b)
    return h.hexdigest()
def check():
    assert not Path(str(db)+'.wal').exists()
    assert int(re.search(r'MemAvailable:\s+(\d+)',Path('/proc/meminfo').read_text())[1])>52*1024**2
    assert not any(s.startswith(('clickhouse','duckdb','demand_','sysbench')) for s in subprocess.check_output(['ps','-eo','comm='],text=True).splitlines())
clock=re.compile(r'(?m)^Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)\s*$')
def invoke(arm,qs,label,isprof=False,timed=False):
    check();out=here/'private'/label;out.mkdir(mode=0o700,parents=True);env={k:v for k,v in os.environ.items() if not k.startswith(('REV2_','P09_'))};env.update(HOME=str(out),TMPDIR=str(out),**arms[arm])
    if isprof:env.update(P09_TRACE_PATH=str(out/'events.csv'),REV2_PROF_OUT=str(out/'scan.json'))
    binary=up if arm=='upstream' else prof if isprof else rel
    cmd=['/usr/bin/time','-f','%M','-o',str(out/'rss'),'numactl','--physcpubind=0-63','--membind=0',str(binary),'-readonly',str(db),'-batch','-bail','-json']
    script="SET threads=64; SET memory_limit='48GiB'; SET max_temp_directory_size='0B';\n"
    for q in qs:
        stmt=queries[int(q[1:])]+'\n';script+='.print __P13__'+q+'\n'+stmt
        if timed:script+='.timer on 6\n'+stmt*2+'.timer off\n'
    (out/'query.sql').write_text(script);p=subprocess.run(cmd,input=script.encode(),cwd=out,capture_output=True,env=env,timeout=120)
    (out/'stdout').write_bytes(p.stdout);(out/'stderr').write_bytes(p.stderr);save(out/'status.json',{'rc':p.returncode,'cmd':cmd,'ts':now()});assert p.returncode==0 and not p.stderr,label
    r={'arm':arm,'rc':p.returncode,'order':qs,'peak_kib':int((out/'rss').read_text()),'sha':sha(out/'stdout'),'data':{}}
    chunks=p.stdout.decode('utf8').split('__P13__')[1:];assert len(chunks)==len(qs)
    for q,text in zip(qs,chunks):
        name,body=text.split('\n',1);assert q==name;vals=clock.findall(body);assert len(vals)==(2 if timed else 0)
        cleaned=clock.sub('',body).strip();docs=[];decoder=json.JSONDecoder(parse_float=lambda x:('f',x),parse_int=lambda x:('i',x),object_pairs_hook=lambda v:('o',v))
        while cleaned:
            rows,offset=decoder.raw_decode(cleaned);cleaned=cleaned[offset:].strip();assert len(rows)==25;docs.append(hashlib.sha256(json.dumps(rows).encode()).hexdigest())
        assert len(docs)==(3 if timed else 1) and len(set(docs))==1
        if arm!='upstream' or timed:assert docs[0]==gold[q],(q,arm,'incorrect result')
        r['data'][q]={'sha':docs[0],'rows':len(rows),'cpu_ms':[(float(u)+float(s))*1000 for w,u,s in vals],'wall_ms':[float(w)*1000 for w,u,s in vals]}
    if isprof:
        scan=load(out/'scan.json');ev=out/'events.csv';events=[x.split(',') for x in ev.read_text().splitlines()] if ev.exists() else [];r['profile']={key:scan[key] for key in ['segments_built','ensure_decoded_entries','sparse_decoded_entries','expr_dict_opt_builds','expr_dict_opt_cache_hits','expr_dict_opt_entries_eval','expr_dict_opt_fill_skips']}
        r['profile'].update(events=len(events),functions=sorted({e[0] for e in events}),**{k:sum(int(row[i]) for row in events) for i,k in enumerate(['served','epochs','evaluations','prior','duplicates'],3)})
        if arm=='demand':assert all(int(z[3])==sum(int(v) for v in z[5:8]) for z in events)
        if events:save(here/(label+'_events.json'),events)
    return r
report={'utc':now(),'ok':False,'phase':phase,'arms':arms,'seed':seed};assert not Path(phase+'.json').exists()
try:
    info=load(build/'build.json');report['sha']={n:sha(p) for n,p in [('up',up),('rel',rel),('prof',prof),('sql',source),('db',db),('script',Path(__file__))]};h=report['sha'];assert h['sql']=='274ffe1c4f83baad2fc177bbb6773bbdab0db779faeb2970de8cc531292a5dc6' and h['db']=='98d610992ac4d0856023db81939c5f3bd4f8de75c01a2f97af0cc31b500e68b7' and h['up']=='b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879' and h['rel']==info['sha']['rel'] and h['prof']==info['sha']['prof']
    if phase=='gate':
        ref=invoke('upstream',ids,'ref');gold={q:ref['data'][q]['sha'] for q in ids};report['gold']=gold
        for a in arms:
            if a=='upstream':continue
            save('release_'+a+'.json',invoke(a,ids,'release_'+a))
            for q in ids:
                label='prof_'+q+'_'+a;r=invoke(a,[q],label,True);save(label+'.json',r);pr=r['profile'];print(q,a,pr['served'],pr['evaluations'],pr['prior'],pr['functions'],flush=True)
        report['active']=sum(load('prof_'+q+'_demand.json')['profile']['served'] for q in ids)>0
    else:
        g=load('gate.json');assert g['ok'] and g['active'] and g['sha']==h;gold=g['gold']
        for b in range(10):
            rand=random.Random(seed+b);seq=list(arms);rand.shuffle(seq)
            for a in seq:
                qs=ids.copy();rand.shuffle(qs);label=f'b{b}_{a}';dest=Path(label+'.json')
                if dest.exists():
                    prev=load(dest);assert prev['sha']==sha(here/'private'/label/'stdout') and prev['order']==qs;continue
                save(dest,invoke(a,qs,label,False,True))
            print('completed',b+1,round(time.monotonic()-start,1),flush=True)
    report['ok']=True
except BaseException:
    report['failure']=traceback.format_exc();raise
finally:
    report['elapsed']=time.monotonic()-start;save(phase+'.json',report)
