"""Check arbitrary LIMIT results with rank quotas and a NULL-safe upstream group lookup.
Run in a fresh private independent_runs/<id> directory. Only summary.json is meant for review.
"""
import os,sys,hashlib,json,math,random,subprocess,time,traceback,re,collections,copy
from pathlib import Path
from collections import Counter
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs'
root=here.parents[1];fr=root/'full_v1';rev=root/'rev2_vldb'
up=fr/'builds/duckdb_bdceff3c_rel/duckdb';rel=rev/'builds/duckdb_rev2_rel/duckdb';db=Path(os.environ['CLICKBENCH_DATABASE'])
source=fr/'data/b3/ClickBench/duckdb/queries.sql';timing=time.monotonic()
keys={17:['BIGINT','VARCHAR'],24:['VARCHAR','TIMESTAMP'],30:['SMALLINT','INTEGER'],31:['BIGINT','INTEGER'],32:['BIGINT','INTEGER'],38:['VARCHAR'],39:['SMALLINT','SMALLINT','SMALLINT','VARCHAR','VARCHAR'],40:['BIGINT','DATE'],41:['SMALLINT','SMALLINT']}
offsets={38:1000,39:1000,40:100,41:10000};floats={30,31,32};order=[38,17,24,30,31,32,39,40,41]
policies={'upstream':{},'patched_native':{'REV2_POLICY':'native'},'always_build':{'REV2_POLICY':'always_build'}}
for tag,policy in [('seg','segment_aware'),('sparse','always_sparse')]:
    for scope,flag in [('select',{'REV2_FILTER_NATIVE':'1'}),('filter',{'REV2_SELECT_NATIVE':'1'}),('all',{})]:
        policies[tag+'_'+scope]=dict(flag,REV2_POLICY=policy,REV2_SEG_ALPHA='1')
policies['f1024_select']=dict(REV2_POLICY='cutoff',REV2_SPARSE_CUTOFF='1024',REV2_FILTER_NATIVE='1')
policies['s2_select']=dict(REV2_POLICY='segment_aware',REV2_SEG_ALPHA='2',REV2_FILTER_NATIVE='1')
for a,e in policies.items():
    if a!='upstream':e['REV2_FEW_ROWS_CUTOFF']='32'
seed=20270102;root_summary={'ok':False,'started':time.strftime('%FT%TZ',time.gmtime()),'seed':seed,'policies':policies,'cases':{}}
def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda:f.read(2**20),b''):h.update(b)
    return h.hexdigest()
def require(cond,why):
    if not cond:raise ValueError(why)
def write(f,x):
    with f.open('x') as fd:json.dump(x,fd,indent=2)
def run(name,sql,arm='upstream'):
    exe=up if arm=='upstream' else rel;env={k:v for k,v in os.environ.items() if not k.startswith('REV2_')};env.update(HOME=str(here),TMPDIR=str(here),**policies[arm])
    statement="SET threads=64; SET memory_limit='48GiB'; SET max_temp_directory_size='0B';\n"+sql+'\n'
    (data/(name+'.sql')).write_text(statement);cmd=['numactl','--physcpubind=0-63','--membind=0',str(exe),'-readonly',str(db),'-batch','-bail','-json']
    proc=subprocess.run(cmd,input=statement.encode(),cwd=here,env=env,capture_output=True,timeout=150)
    f=data/(name+'.out');f.write_bytes(proc.stdout);(data/(name+'.err')).write_bytes(proc.stderr)
    write(data/(name+'.meta'),{'code':proc.returncode,'argv':cmd,'arm':arm,'sha':sha(f)})
    require(proc.returncode==0 and not proc.stderr,'command failure '+name)
    doc=json.loads(proc.stdout) if proc.stdout.strip() else [];return [tuple(x.values()) for x in doc]
def literal(v,typ):
    if v is None:return 'NULL::'+typ
    if typ in ['VARCHAR','TIMESTAMP','DATE']:
        require(isinstance(v,str),'unexpected string key');return "CAST(decode(from_hex('"+v.encode().hex()+"')) AS "+typ+")"
    require(isinstance(v,int) and not isinstance(v,bool),'integer key');return str(v)+'::'+typ
def quota(hist,skip):
    start=0;sequence=[];mandatory={};bounds=[]
    for rank,size in hist:
        require(size>0 and rank>0,'histogram entry');end=start+size
        n=max(0,min(skip+10,end)-max(skip,start))
        if n:
            sequence.extend([rank]*n);bounds.append(dict(value=rank,pool=size,required=n,first=start+1,last=end))
            if n==size:mandatory[rank]=size
        start=end
    return sequence,mandatory,bounds,start
def validate(q,output,pool,seq,full):
    require(len(output)==(10 if q==17 else len(seq)),'length')
    if q==24:
        required=Counter((row[0],time_) for row,time_ in zip(output,seq));require(all(len(row)==1 for row in output),'projection')
        require(all(pool.get(pair,0)>=n for pair,n in required.items()),'hidden time or multiplicity');return
    seen=set();width=len(keys[q]);vals=[]
    for r in output:
        key=r[:width];require(len(r)==width+(3 if q in floats else 1),'column count');require(key not in seen,'duplicate key');seen.add(key)
        require(key in pool,'nonmember');match=pool[key];require(isinstance(r[width],int) and r[width]==match[0],'aggregate count');vals.append(r[width])
        if q in floats:
            actual_sum,avg=r[width+1:];exact_sum,numer,denom=match[1:];require((actual_sum is None)==(exact_sum is None),'sum NULL')
            if actual_sum is not None:require(int(actual_sum)==int(exact_sum) and str(actual_sum)==str(exact_sum),'refresh sum')
            if denom==0:require(avg is None and numer is None,'mean NULL')
            else:
                want=int(numer)/denom;require(isinstance(avg,(int,float)) and math.isfinite(avg) and math.isclose(avg,want,rel_tol=1e-14,abs_tol=1e-14),'mean')
    if q!=17:
        require(vals==seq,'ordering-set quota');require(all(sum(1 for key in seen if pool[key][0]==k)==m for k,m in full.items()),'mandatory bucket')
def negative(q,bad,pool,seq,full):
    try:validate(q,bad,pool,seq,full)
    except ValueError:return 1
    raise RuntimeError('negative control unexpectedly passed')
def fixtures():
    seq,full,bounds,n=quota([(5,2),(4,5),(3,3),(2,9)],3);require(seq==[4]*4+[3]*3+[2]*3 and full=={3:3},'split ties')
    p={(str(i),):(v,) for i,v in enumerate(seq)};x=[(str(i),v) for i,v in enumerate(seq)];validate(38,x,p,seq,full)
    negative(38,list(reversed(x)),p,seq,full);negative(38,[x[0]]*10,p,seq,full)
    x=[('x',),('y',),('x',)];p={('x',1):1,('y',1):1,('x',2):1};validate(24,x,p,[1,1,2],{})
    negative(24,[('x',),('x',),('y',)],p,[1,1,2],{});negative(24,[('x',)]*3,p,[1,1,2],{})
    p={(None,):(4,),('NULL',):(4,)};validate(38,[(None,4),('NULL',4)],p,[4,4],{});negative(38,[(None,4),(None,4)],p,[4,4],{})
    validate(30,[(1,2,3,'2',1/3)],{(1,2):(3,'2','1',3)},[3],{});negative(30,[(1,2,3,'2',0.331)],{(1,2):(3,'2','1',3)},[3],{})
def one(q,original):
    global data
    data=here/('q'+str(q));data.mkdir(mode=0o700)
    require(original.startswith('SELECT ') and original.count(';')==1 and original.endswith(';'),'unexpected original')
    start=time.monotonic();arms=list(policies);random.Random(seed+q).shuffle(arms);outputs={a:run(a,original,a) for a in arms}
    require(all(len(v)==10 for v in outputs.values()),'unexpected cardinality')
    width=len(keys[q]);seq=[];full={};bounds=[];ngroups=None
    if q==24:
        seq=[r[0] for r in run('times',original.replace('SELECT SearchPhrase FROM','SELECT EventTime FROM'))];require(len(seq)==10 and all(t is not None for t in seq),'event slots')
        require(seq==sorted(seq),'event order')
        rows=run('timepool',"SELECT SearchPhrase,EventTime,count(*) FROM hits WHERE SearchPhrase <> '' AND EventTime <= "+literal(seq[-1],'TIMESTAMP')+' GROUP BY SearchPhrase,EventTime;')
        pool={tuple(v[:2]):v[2] for v in rows};bounds=[dict(slot_count=m,pool=sum(r[2] for r in rows if r[1]==val)) for val,m in Counter(seq).items()]
    else:
        raw=original.split(' ORDER BY ')[0].split(' LIMIT ')[0];require('GROUP BY' in raw,'group query')
        if q!=17:
            hist=run('hist','SELECT c,count(*) FROM ('+raw+') g('+','.join(['k'+str(i) for i in range(width)]+['c'])+') GROUP BY c ORDER BY c DESC;')
            require(hist==sorted(hist,reverse=True) and len({n for n,m in hist})==len(hist),'hist order');seq,full,bounds,ngroups=quota(hist,offsets.get(q,0));require(len(seq)==10,'reference slice')
        if q in floats:raw=raw.replace('AVG(ResolutionWidth)','SUM(ResolutionWidth), COUNT(ResolutionWidth)')
        labels=['k'+str(i) for i in range(width)];candidates=list(dict.fromkeys(r[:width] for z in outputs.values() for r in z))
        values=','.join('('+','.join(literal(x,t) for x,t in zip(k,keys[q]))+')' for k in candidates)
        join=' AND '.join('g.'+k+' IS NOT DISTINCT FROM w.'+k for k in labels)
        lookup='WITH w('+','.join(labels)+') AS (VALUES '+values+') SELECT g.* FROM ('+raw+') g('+','.join(labels)+') INNER JOIN w ON '+join+';'
        rows=run('members',lookup);pool={r[:width]:r[width:] for r in rows};require(len(pool)==len(rows) and set(pool)==set(candidates),'candidate pool coverage')
    result=dict(query=q,offset=offsets.get(q,0),ordered=q!=17,reference_groups=ngroups,quotas=bounds,lookup_rows=len(pool),arms={},mutations_rejected=0)
    for arm,z in outputs.items():
        validate(q,z,pool,seq,full);result['arms'][arm]=dict(valid=True,n=len(z));bad=z.copy()
        if q==24:bad[0]=(None,)
        else:bad[0]=bad[1]
        result['mutations_rejected']+=negative(q,bad,pool,seq,full)
        bad=z.copy()
        if q==24:bad.pop()
        else:bad[0]=z[0][:width]+(-1,)+z[0][width+1:]
        result['mutations_rejected']+=negative(q,bad,pool,seq,full)
        if q in floats:
            for idx in [-2,-1]:
                bad=z.copy();r=list(bad[0]);r[idx]=None if r[idx] is not None else 1;bad[0]=tuple(r);result['mutations_rejected']+=negative(q,bad,pool,seq,full)
    result['seconds']=time.monotonic()-start;write(data/'case.json',result);print(q,len(outputs),len(pool),bounds,flush=True);return result
if __name__=='__main__':
    require(not (here/'summary.json').exists(),'fresh directory required');os.umask(0o077)
    try:
        fixtures();require(not Path(str(db)+'.wal').exists() and db.stat().st_size==18168426496,'database identity')
        root_summary['sha']={k:sha(v) for k,v in [('script',Path(__file__)),('sql',source),('patched',rel),('upstream',up),('database',db)]}
        for k,h in [('sql','274ffe1c4f83baad2fc177bbb6773bbdab0db779faeb2970de8cc531292a5dc6'),('patched','0329d716946178717bb71c5bb65ab6b7e6fd06a1a91272599cb111ccf1439bd8'),('upstream','b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879')]:require(root_summary['sha'][k]==h,'digest '+k)
        lines=[x.strip() for x in source.read_text().splitlines() if x.strip() and not x.strip().startswith('--')];require(len(lines)==43,'query set')
        for q in order:
            require(not any(k.startswith(('duckdb','clickhouse','sysbench')) for k in subprocess.check_output(['ps','-eo','comm='],text=True).splitlines()),'competing activity')
            root_summary['cases'][q]=one(q,lines[q]);write(here/('completed_'+str(q)+'.json'),root_summary)
        root_summary['ok']=True
    except BaseException:
        root_summary['error']=traceback.format_exc();raise
    finally:
        root_summary['elapsed']=time.monotonic()-timing;write(here/'summary.json',root_summary)
