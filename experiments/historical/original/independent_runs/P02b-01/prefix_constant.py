"""One dictionary, one shared first vector, two suffixes. Run gate then time."""
import hashlib,json,os,random,re,shlex,statistics as st,subprocess,sys,time,traceback
from pathlib import Path
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs'
root=here.parents[1];rev=root/'rev2_vldb';build=rev/'builds/duckdb_rev2_prof'
db=Path('/dev/shm/vldb_paper/rev2_vldb/e05_clean_sweep.duckdb'); upstream=root/'full_v1/builds/duckdb_bdceff3c_rel/duckdb';rel=rev/'builds/duckdb_rev2_rel/duckdb';prof=here/'trace'
phase=sys.argv[1];assert phase in ['gate','time'];dest=here/(phase+'.json');assert not dest.exists()
os.sched_setaffinity(0,{0});os.nice(10);began=time.monotonic();rng=random.Random(20261226)
policies={'upstream':{},'native':{'REV2_POLICY':'native'},'sparse':{'REV2_POLICY':'always_sparse'},'fixed1025':{'REV2_POLICY':'cutoff','REV2_SPARSE_CUTOFF':'1025'},'budget':{'REV2_POLICY':'segment_aware','REV2_SEG_ALPHA':'0.25'}}
condition={name:' FROM e05_clean WHERE id < 32768 AND vec_rank < (CASE WHEN id < 2048 THEN 1025 ELSE '+str(k)+' END)' for name,k in [('thin',8),('dense',1025)]}
agg='SELECT count(*),sum(ascii(substr(s,40,1))+ascii(substr(s,110,1)))'
R={'seed':20261226,'run':here.name,'utc':time.strftime('%FT%H:%M:%SZ',time.gmtime()),'phase':phase,'arms':policies,'condition':condition,'expression':agg,'obs':[],'ok':False}
def sha(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def run(cmd,data='',env=None,timeout=50):
    assert time.monotonic()-began<300
    environment={k:v for k,v in os.environ.items() if not k.startswith('REV2_')};environment.update(HOME=str(here),TMPDIR=str(here),OMP_NUM_THREADS='1');environment.update(env or {})
    p=subprocess.run(cmd,cwd=here,env=environment,capture_output=True,input=data.encode(),timeout=timeout)
    if p.returncode or p.stderr:(here/(phase+'.log')).open('ab').write(p.stderr+p.stdout[:500])
    assert p.returncode==0,p.stderr[:450];return p.stdout

def build_trace():
    src=rev/'src/duckdb_rev2/src/storage/compression/dict_fsst.cpp';t=src.read_text();marker='scan_state.prof_active_site = 2;';assert t.count(marker)==1
    hook='''
    if (const char *file = std::getenv("P02_TRACE")) {
        static std::ofstream stream(file);
        stream << vector_count << "," << sel_count << "," << scan_state.layout.dict_count << ","
               << state.GetPositionInSegment() << "," << segment.count.load() << ","
               << (scan_state.dictionary ? 1 : 0) << "," << scan_state.cum_sparse_rows << ","
               << IsSparseEligible(segment, scan_state, GetRev2Config()) << ","
               << PreferSparseDictionary(segment, scan_state, vector_count, sel_count) << "\\n";
    }
    '''
    patched=here/'dict_fsst.cpp';patched.write_text('#include <fstream>\n'+t.replace(marker,marker+hook))
    d,=[c for c in json.loads((build/'compile_commands.json').read_bytes()) if c['file'].endswith('/ub_duckdb_storage_compression.cpp')]
    unit=Path(d['file']); files=[(unit.parent/n).resolve() for n in re.findall(r'#include "([^"]+)"',unit.read_text())];assert files.count(src)==1
    cpp=here/'unit.cpp';cpp.write_text(''.join('#include "'+str(patched if f==src else f)+'"\n' for f in files))
    cc=shlex.split(d['command']);assert cc[0]=='/usr/bin/clang++-12' and cc[-4]=='-o' and cc[-2]=='-c' and all(x.startswith(('-D','-I','-m','-W','-O','-f','-std=')) for x in cc[1:-4]);cc=cc[:-4]+['-c','unit.cpp','-o','unit.o'];R['compiler']=cc;run(cc,timeout=90)
    link=shlex.split(subprocess.check_output(['ninja','-t','commands','duckdb'],cwd=build,text=True).splitlines()[-1]); assert link[:3]==[':','&&',cc[0]] and link[-2:]==['&&',':']
    a=link[2:-2];i=a.index('-o');assert a[i+1]=='duckdb';del a[i:i+2]
    for j,x in enumerate(a[1:],1):
        if x.startswith('-'):assert x.startswith(('-D','-m','-W','-O','-f','-ldl','-lpthread'));continue
        f=(build/x).resolve();assert build in f.parents and f.is_file() and f.suffix in ['.a','.o'];a[j]=str(f)
    a[1:1]=['unit.o','-o','trace'];R['link']=a;run(a)

def sql(binary,settings,txt):
    return run([binary,'-readonly',db,'-batch','-bail','-csv','-noheader'],"SET threads=1; SET memory_limit='1GiB'; SET max_temp_directory_size='0B';\n"+txt+'\n',settings)
try:
    assert not Path(str(db)+'.wal').exists() and os.getloadavg()[0]<4
    R['sha']={'upstream':sha(upstream),'rel':sha(rel),'script':sha(Path(__file__)),'dbsize':db.stat().st_size,'dbmtime':db.stat().st_mtime_ns}
    assert R['sha']['rel']=='0329d716946178717bb71c5bb65ab6b7e6fd06a1a91272599cb111ccf1439bd8' and R['sha']['upstream']=='b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879'
    if phase=='gate':
        build_trace();R['trace_sha']=sha(prof);R['ref']={};prefix=[]
        for name,condition_sql in condition.items():
            Q=agg+condition_sql+';';ref=sql(upstream,{},Q).strip();R['ref'][name]=ref.decode()
            ordered='SELECT id,s'+condition_sql+' ORDER BY id;';expected=sql(upstream,{},ordered);prefix.append(expected.splitlines()[:1025]);assert len(expected.splitlines())==int(ref.split(b',')[0]);
            for arm,env in policies.items():
                if arm=='upstream':continue
                assert sql(rel,env,ordered)==expected
                tag=name+'_'+arm; f=here/(tag+'.csv');pf=here/(tag+'.prof.json')
                observed=sql(prof,dict(env,P02_TRACE=str(f),REV2_PROF_OUT=str(pf)),Q).strip();assert observed==ref
                events=[list(map(int,line.split(','))) for line in f.read_text().splitlines()] if f.exists() else []
                counts=json.loads(pf.read_bytes()) if pf.exists() else {}
                R['obs'].append(dict(name=name,arm=arm,events=events,profile=counts,ordered_sha=hashlib.sha256(expected).hexdigest()))
                print(tag,len(events),events[:2],counts.get('segments_built'),counts.get('expr_dict_opt_builds'),flush=True)
        assert prefix[0]==prefix[1] and len(prefix[0])==1025
        for v in R['obs']:
            ev=v['events']; assert len(ev)==16 and ev[0][:2]==[2048,1025] and ev[0][3:8]==[0,33356,0,0,1]
            assert [a[1] for a in ev[1:]]==[8 if v['name']=='thin' else 1025]*15 and all(a[2]==ev[0][2] and a[3]==2048*j for j,a in enumerate(ev))
        assert len({tuple(v['events'][0][:8]) for v in R['obs']})==1
    else:
        ref=json.loads((here/'gate.json').read_bytes());assert ref['ok'] and ref['sha']==R['sha'] and ref['condition']==condition and ref['arms']==policies
        for block in range(5):
            arms=list(policies);rng.shuffle(arms)
            for arm in arms:
                names=list(condition);rng.shuffle(names);script=''
                for name in names:
                    Q=agg+condition[name]+';\n';script+='.print '+name+'\n'+Q*2+'.timer on 6\n'+Q*7+'.timer off\n'
                data=sql(upstream if arm=='upstream' else rel,policies[arm],script).decode();(here/f'b{block}_{arm}.txt').write_text(data)
                vals=re.findall(r'Run Time \(s\):\s+real\s+([0-9.]+)\s+user\s+([0-9.]+)\s+sys\s+([0-9.]+)',data);assert len(vals)==14
                for i,name in enumerate(names):
                    assert data.splitlines().count(ref['ref'][name])==9
                    rep=vals[7*i:7*i+7];R['obs'].append(dict(block=block,arm=arm,name=name,wall=[float(w)*1000 for w,u,s in rep],cpu=[(float(u)+float(s))*1000 for w,u,s in rep]))
            print('block',block,flush=True)
    R['ok']=True
except BaseException:
    R['error']=traceback.format_exc();raise
finally:
    R['elapsed']=time.monotonic()-began;dest.write_text(json.dumps(R,indent=2))
