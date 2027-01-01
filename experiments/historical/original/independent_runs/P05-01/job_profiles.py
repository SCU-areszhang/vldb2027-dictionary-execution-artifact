"""Non-timed diagnostic profile. Execute only after the P05 timing campaign."""
import os,hashlib,json,subprocess,sys,datetime
from pathlib import Path
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs'
spec=json.loads((here/'spec.json').read_bytes());done=json.loads((here/'complete.json').read_bytes());assert done['ok']
gold=json.loads((here/'equality_upstream.json').read_bytes())['digests'];out=here/'diagnostics';out.mkdir(exist_ok=True)
prof=here.parents[1]/'rev2_vldb/builds/duckdb_rev2_prof/duckdb';db=Path('/dev/shm/vldb_paper/rev2_vldb/imdb_v69.duckdb')
assert hashlib.sha256(prof.read_bytes()).hexdigest()=='da56f69f356b257f38857a513bcf17b11d39d09a044dada1a8bbfbb2aa7829ca'
env={k:v for k,v in os.environ.items() if not k.startswith('REV2_')};env.update(HOME=str(out),TMPDIR=str(out))
for arm in dict.fromkeys(['native','f2048']+done['selected']):
    for q in spec['test']:
        target=out/(arm+'_'+q+'.json');flag=out/(arm+'_'+q+'.ok')
        if target.is_file() and flag.is_file() and flag.read_text()==hashlib.sha256(target.read_bytes()).hexdigest():continue
        assert not target.exists() and not flag.exists()
        assert not Path(str(db)+'.wal').exists()
        result=subprocess.run(['numactl','--physcpubind=0-7','--membind=0',prof,'-readonly',db,'-batch','-bail','-json','-c',"SET threads=8; SET memory_limit='12GiB'; SET max_temp_directory_size='0B'; "+spec['sql'][q]],cwd=out,capture_output=True,env=dict(env,REV2_PROF_OUT=str(target),**spec['arm_env'][arm]),timeout=30,check=True)
        assert not result.stderr and hashlib.sha256(json.dumps(json.loads(result.stdout),sort_keys=True).encode()).hexdigest()==gold[q]
        raw=json.loads(target.read_bytes());assert raw['segments_total']>=raw['segments_sparse_eligible']>=raw['segments_built_eligible'];flag.write_text(hashlib.sha256(target.read_bytes()).hexdigest())
    print(arm,len(spec['test']),flush=True)
