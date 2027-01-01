"""P06. Instrument outer Select entry and exit. Uses P02a's checked translation-unit build commands."""
from pathlib import Path
import json,hashlib,subprocess,os,re,time,traceback,random
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs'
root=here.parents[1];rev=root/'rev2_vldb';spec=json.loads((here.parent/'P05-01/spec.json').read_bytes());ref=json.loads((here.parent/'P05-01/equality_upstream.json').read_bytes())['digests']
old=here.parent/'P02a-01';gate=json.loads((old/'gate.json').read_bytes());assert gate['ok'];os.chdir(here);os.nice(5)
os.sched_setaffinity(0,{0}); assert not (here/'result.json').exists()
sha=lambda p: hashlib.sha256(p.read_bytes()).hexdigest()
source=rev/'src/duckdb_rev2/src/storage/compression/dict_fsst.cpp';t=source.read_text();marker='scan_state.prof_active_site = 2;';assert t.count(marker)==1
hook=r'''
    struct OuterSelectObservation {
        CompressedStringScanState &slot;
        const bool eligible;
        const bool already;
        const bool request;
        const uint64_t d, past, current, width;
        ~OuterSelectObservation() {
            if (!eligible || already) return;
            const char *path=std::getenv("P06_SELECT");
            if (!path) return;
            static std::mutex lock;
            std::lock_guard<std::mutex> guard(lock);
            static std::ofstream stream(path);
            stream << d << "," << past << "," << current << "," << width << "," << request << ","
                   << (slot.dictionary ? 1 : 0) << "," << static_cast<unsigned>(slot.prof_build_site) << "\n";
        }
    } observation {scan_state, IsSparseEligible(segment,scan_state,GetRev2Config()),
        bool(scan_state.dictionary), !PreferSparseDictionary(segment, scan_state, vector_count, sel_count),
        uint64_t(scan_state.layout.dict_count), uint64_t(scan_state.cum_sparse_rows), uint64_t(sel_count), uint64_t(vector_count)};
'''
(here/'dict_fsst.cpp').write_text('#include <mutex>\n#include <fstream>\n'+t.replace(marker,marker+hook));(here/'unit.cpp').write_text((old/'unit.cpp').read_text().replace(str(old),str(here)))
result={'seed':20270101,'ok':False,'sha':sha(Path(__file__)),'observations':[]};start=time.monotonic()
try:
    for label in ['compiler','link']:
        args=gate[label];assert args[0]=='/usr/bin/clang++-12' and args[args.index('-o')+1] in ['unit.o','trace']
        assert all((v.startswith(('-D','-I','-m','-W','-O','-f','-ldl','-lpthread','-std=')) or v in ['unit.o','unit.cpp','-o','-c','trace'] or (Path(v).is_file() and rev in Path(v).resolve().parents and Path(v).suffix in ['.a','.o'])) for v in args[1:]);subprocess.run(args,check=True,timeout=80)
    result['exe']=sha(here/'trace');os.sched_setaffinity(0,set(range(8)))
    def trial(arm,q,db,sql,control=False):
        p=here/(arm+'_'+q+'.csv');g=here/(arm+'_'+q+'.json');assert not p.exists() and not g.exists()
        env={k:v for k,v in os.environ.items() if not k.startswith('REV2_')};env.update(spec['arm_env'][arm]);env.update(HOME=str(here),TMPDIR=str(here),P06_SELECT=str(p),REV2_PROF_OUT=str(g))
        cmd=['numactl','--physcpubind=0-7','--membind=0',str(here/'trace'),'-readonly',db,'-batch','-bail','-json','-c',"SET threads=8; SET memory_limit='12GiB'; SET max_temp_directory_size='0B'; "+sql]
        a=subprocess.run(cmd,env=env,capture_output=True,check=True,timeout=40);assert not a.stderr
        obj=json.loads(a.stdout);digest=hashlib.sha256(json.dumps(obj,sort_keys=True).encode()).hexdigest()
        if control:assert len(obj)==1 and list(map(str,obj[0].values()))==["1006848","142197562"]
        else:assert ref[q]==digest
        obs=[list(map(int,x.split(','))) for x in p.read_text().splitlines()] if p.exists() else []
        for d,past,k,width,request,after,site in obs:
            expected={'s2':past+k>=2*d,'f2048':False,'f1024':k*2>width,'native':k*64>width}[arm];assert expected==bool(request) and (not after or request)
        pf=json.loads(g.read_bytes());builds=sum(v[5] for v in obs);assert builds<=pf['segments_built_eligible']
        if control:assert builds==(5472 if arm=='native' else 0)
        result['observations'].append(dict(arm=arm,q=q,control=control,calls=len(obs),requests=sum(v[4] for v in obs),built=builds,inner_scan=sum(v[5] and v[6]==1 for v in obs),inner_select=sum(v[5] and v[6]==2 for v in obs),digest=digest,csv_sha=sha(p) if p.exists() else None,prof_sha=sha(g)))
    for arm in ['native','f2048']:
        trial(arm,'control','/dev/shm/vldb_paper/full_v1/e05_ctrl.duckdb','SELECT count(*),sum(ascii(substr(s,40,1))+ascii(substr(s,120,1))) FROM e05_sparse_eligible WHERE sel_pair_31_33=1;',True)
    print('control pass',flush=True)
    tests=[(a,q) for a in ['native','f2048','f1024','s2'] for q in spec['test']];random.Random(20270101).shuffle(tests)
    for i,(a,q) in enumerate(tests):
        trial(a,q,'/dev/shm/vldb_paper/rev2_vldb/imdb_v69.duckdb',spec['sql'][q]);
        if (i+1)%37==0:print(i+1,flush=True)
    result['ok']=True
except BaseException:
    result['failure']=traceback.format_exc();raise
finally:
    result['seconds']=time.monotonic()-start;(here/'result.json').write_text(json.dumps(result,indent=2))

