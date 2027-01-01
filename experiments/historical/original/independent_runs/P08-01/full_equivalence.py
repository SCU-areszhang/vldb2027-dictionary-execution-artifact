"""P08. Complete multiset check of the three suites without the nine separately validated queries."""
from pathlib import Path
import hashlib, json, random, subprocess, os, time, re, traceback
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs'
root=here.parents[1];fr=root/'full_v1';rev=root/'rev2_vldb';os.chdir(here);os.umask(0o077)
up=fr/'builds/duckdb_bdceff3c_rel/duckdb';rel=rev/'builds/duckdb_rev2_rel/duckdb'
paths={k:Path(os.environ[k+'_DATABASE']) for k in ['IMDB','CLICKBENCH','TPCH']}
load=lambda p:json.loads(p.read_bytes());seed=20270103;started=time.monotonic()
prior=load(here/'legality_summary.json');assert prior['ok'];arms=prior['policies'];assert len(arms)==11
summary={'seed':seed,'start_utc':time.strftime('%FT%TZ',time.gmtime()),'ok':False,'policies':arms,'digest':{},'runs':{},'mismatches':[],'order_only':[]}
def sha(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for b in iter(lambda:f.read(2**20),b''):h.update(b)
    return h.hexdigest()
def digest(rows):return hashlib.sha256(json.dumps(rows,separators=(',',':')).encode()).hexdigest()
def write(p,x):
    with p.open('x') as fd:json.dump(x,fd,indent=2)
def canonical(s):
    # Preserve duplicate column labels and distinguish strings, numbers and nulls.
    v=json.loads(s,object_pairs_hook=lambda pairs:('object',pairs),parse_float=lambda x:('float',x),parse_int=lambda x:('integer',x)) if s else []
    assert isinstance(v,list) and all(row[0]=='object' for row in v)
    r=[json.dumps(x,separators=(',',':')) for x in v];return dict(count=len(r),ordered=digest(r),multiset=digest(sorted(r)))
def call(db,label,arm,script):
    p=here/label;p.mkdir(mode=0o700)
    assert not Path(str(db)+'.wal').exists() and not any(n.startswith(('clickhouse','duckdb','sysbench')) for n in subprocess.check_output(['ps','-eo','comm='],text=True).splitlines())
    env={k:v for k,v in os.environ.items() if not k.startswith('REV2_')};env.update(arms[arm]);env.update(HOME=str(p),TMPDIR=str(p))
    cmd=['numactl','--physcpubind=0-63','--membind=0',str(up if arm=='upstream' else rel),'-readonly',str(db),'-batch','-bail','-json']
    script="SET threads=64; SET memory_limit='48GiB'; SET max_temp_directory_size='0B';\n"+script
    (p/'in.sql').write_text(script);v=subprocess.run(cmd,input=script.encode(),cwd=p,env=env,capture_output=True,timeout=240)
    (p/'stdout').write_bytes(v.stdout);(p/'stderr').write_bytes(v.stderr);write(p/'launch.json',dict(cmd=cmd,env=arms[arm],code=v.returncode,hash=sha(p/'stdout')))
    if v.returncode or v.stderr:raise RuntimeError('see '+label+'/stderr')
    return v.stdout.decode()
def execute(suite,qs,stage,which):
    ref={};n=0
    for arm in which:
        tag=stage+'_'+suite+'_'+arm;out=here/(tag+'.json')
        if out.exists():
            r=load(out);assert r['raw_sha']==sha(here/tag/'stdout') and set(r['queries'])==set(qs) and r['env']==arms[arm]
        else:
            script=''.join('.print __P08__'+q+'\n'+sql.strip()+'\n' for q,sql in qs.items());raw=call(paths[suite],tag,arm,script);parts=raw.split('__P08__');assert len(parts)==len(qs)+1 and not parts[0].strip()
            checks={}
            for expected,chunk in zip(qs,parts[1:]):
                q,body=chunk.split('\n',1);assert q==expected;checks[q]=canonical(body.strip())
            r=dict(queries=checks,raw_sha=sha(here/tag/'stdout'),env=arms[arm],rc=0);write(out,r)
        if arm=='upstream':ref=r['queries']
        else:
            for q,row in r['queries'].items():
                if row['multiset']!=ref[q]['multiset']:summary['mismatches'].append([tag,q])
                elif row['ordered']!=ref[q]['ordered']:summary['order_only'].append([tag,q])
        summary['runs'][tag]=dict(n=len(qs),sha=sha(out));n+=len(qs);print(tag,len(qs),round(time.monotonic()-started,2),flush=True)
    return n
try:
    assert not (here/'summary.json').exists();summary['digest']={k:sha(p) for k,p in {**paths,'upstream':up,'patched':rel,'script':Path(__file__)}.items()}
    for k in ('upstream','patched'):assert summary['digest'][k]==prior['sha'][k]
    assert summary['digest']['IMDB']=='5db5eff85b710e6d52d5b695ecfb53712c76fdbd75cb8109bcb841ad88127c1f' and summary['digest']['CLICKBENCH']==prior['sha']['database']
    assert paths['TPCH'].stat().st_size==8581558272
    jobs={}
    for q,h in load(here/'job_hashes.json').items():
        path=fr/'data/b3/join-order-benchmark'/(q+'.sql');assert sha(path)==h
        s=' '.join(x.strip() for x in path.read_text().splitlines() if not x.strip().startswith('--')).strip().rstrip(';');jobs['JOB_'+q]=re.sub(r'\bat\.','"at".',re.sub(r'\bAS\s+at\b','AS "at"',s))+';'
    cb=fr/'data/b3/ClickBench/duckdb/queries.sql';assert sha(cb)==prior['sha']['sql']
    lines=[x.strip() for x in cb.read_text().splitlines() if x.strip() and not x.strip().startswith('--')]
    click={f'CB_Q{i:02d}':q for i,q in enumerate(lines) if str(i) not in prior['cases']};assert len(click)==34 and len(jobs)==113
    texts=[]
    for arm in ['upstream','patched_native']:
        tag='tpch_sql_'+arm;raw=(here/tag/'stdout').read_text() if (here/tag/'launch.json').exists() else call(paths['TPCH'],tag,arm,'SELECT query_nr,query FROM tpch_queries() ORDER BY query_nr;\n')
        texts.append({"TPCH_Q%02d"%r['query_nr']:r['query'].strip().rstrip(';')+';' for r in json.loads(raw)})
    assert texts[0]==texts[1] and len(texts[0])==22
    suites={'CLICKBENCH':click,'TPCH':texts[0],'IMDB':jobs};summary['queries_sha']={k:digest(q) for k,q in suites.items()}
    for suite,queries in suites.items():
        assert all(x.upper().startswith(('SELECT','WITH')) and x.count(';')==1 and x.endswith(';') for x in queries.values())
        k=next(iter(queries));execute(suite,{k:queries[k]},'pilot',['upstream','patched_native']);assert not summary['mismatches']
    n=0
    for suite,queries in suites.items():
        order=sorted(set(arms)-{'upstream'});random.Random(str(seed)+suite).shuffle(order);n+=execute(suite,queries,'suite',['upstream']+order)
    summary['outputs']=n;assert n==1859;summary['ok']=not summary['mismatches']
except BaseException:
    summary['failure']=traceback.format_exc();raise
finally:
    summary['elapsed']=time.monotonic()-started
    if not (here/'summary.json').exists():write(here/'summary.json',summary)
if not summary['ok']:raise SystemExit(2)
