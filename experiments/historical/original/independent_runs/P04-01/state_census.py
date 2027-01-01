"""P04. Linux only. Place beside the two archives in a NEW experiment directory."""
from pathlib import Path
import hashlib, json, os, random, re, shlex, shutil, subprocess, sys, time, traceback
here=Path(__file__).resolve().parent
root=here.parents[1]
assert here.parent.name=='independent_runs'
rev=root/'rev2_vldb'; fr=root/'full_v1'
build=rev/'builds/duckdb_rev2_prof'; src=rev/'src/duckdb_rev2/src/storage/compression/dict_fsst'
db=Path('/dev/shm/vldb_paper/rev2_vldb/imdb_v69.duckdb'); upstream=fr/'builds/duckdb_bdceff3c_rel/duckdb'
exe=here/'profile'; stage=sys.argv[1]; assert stage in ['pilot','expand']
start=time.monotonic(); os.nice(10);os.sched_setaffinity(0,{0})
seed=20261224
state={'stage':stage,'seed':seed,'utc':time.strftime('%FT%TZ',time.gmtime()),'sha256':{},'completed':[],'commands':[],'ok':False}
report=here/(stage+'.json');assert not report.exists()
def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for data in iter(lambda:f.read(1048576),b''):h.update(data)
    return h.hexdigest()
def check(ok,msg):
    if not ok: raise RuntimeError(msg)
def run(args,env=None,timeout=60):
    a=[str(s) for s in args];state['commands'].append(a)
    e={k:v for k,v in os.environ.items() if not k.startswith('REV2_')}; e.update(HOME=str(here),TMPDIR=str(here),OMP_NUM_THREADS='1');e.update(env or {})
    p=subprocess.run(a,cwd=here,capture_output=True,env=e,timeout=timeout)
    if p.returncode or p.stderr:(here/(stage+'.log')).open('ab').write(p.stderr+p.stdout)
    check(p.returncode==0,'exit '+str(p.returncode)+' '+p.stderr[:600].decode(errors='replace'))
    return p.stdout
fields='is_dict_fsst is_sparse_eligible built_dict build_site saw_le32 saw_gt32 dict_count segment_rows rows_accessed distinct_accessed ensure_decoded_entries sparse_decoded_entries wasted_ensure_entries ensure_decoded_bytes wasted_ensure_bytes sparse_copy_vectors dict_vector_emits ns_ensure_total'.split()
def compile_probe():
    text=(src/'rev2_prof.cpp').read_text();mark='segments_total++;';check(text.count(mark)==1,'profiler hook')
    output=' << "," << '.join('static_cast<uint64_t>(r.'+k+')' for k in fields)
    hook='''if (const char *file = std::getenv("P04_STATE_PATH")) {
            static std::ofstream stream(file);
            stream << '''+output+''' << "\\n";
        }
        '''
    (here/'p04.cpp').write_text(text.replace(mark,hook+mark)); (here/'fields.txt').write_text(','.join(fields))
    unit=here/'unit.cpp';unit.write_text(''.join('#include "'+str(src/(s+'.cpp'))+'"\n' for s in ['analyze','compression','decompression'])+'#include "p04.cpp"\n')
    row,=[d for d in json.loads((build/'compile_commands.json').read_bytes()) if d['file'].endswith('/ub_duckdb_storage_compression_dict_fsst.cpp')]
    args=shlex.split(row['command']);check(args[0]=='/usr/bin/clang++-12' and args[-4]=='-o' and args[-2]=='-c' and all(x.startswith(('-D','-I','-m','-W','-O','-f','-std=')) for x in args[1:-4]),'compiler flags')
    run(args[:-4]+['-o',here/'unit.o','-c',unit])
    link=subprocess.check_output(['ninja','-t','commands','duckdb'],cwd=build,text=True).splitlines()[-1]
    args=shlex.split(link);check(args[:3]==[':','&&','/usr/bin/clang++-12'] and args[-2:]==['&&',':'],'link format')
    args=args[2:-2]; i=args.index('-o'); check(args[i+1]=='duckdb','link output'); del args[i:i+2]
    for j,k in enumerate(args[1:],1):
        if k.startswith('-'):
            check(k.startswith(('-D','-m','-W','-O','-f','-ldl','-lpthread')),'link option');continue
        p=(build/k).resolve();check(p.is_file() and build in p.parents and p.suffix in ['.o','.a'],'link file');args[j]=str(p)
    run(args[:1]+[here/'unit.o']+args[1:]+['-o',exe]);check(exe.stat().st_size>50000000,'binary size')
def query(f):
    raw=' '.join(x.strip() for x in f.read_text().splitlines() if not x.strip().startswith('--')).strip().rstrip(';')
    sql=re.sub(r'\bat\.','"at".',re.sub(r'\bAS\s+at\b','AS "at"',raw))
    check(sql.startswith('SELECT ') and ';' not in sql and not re.search(r'\b(COPY|ATTACH|INSTALL|LOAD|UPDATE|PRAGMA|DELETE|CALL)\b',sql,re.I),'query safety')
    name=f.stem; dest=here/(name+'.csv'); agg=here/(name+'.json');check(not dest.exists() and not agg.exists(),'duplicate query')
    cmd=['-readonly',db,'-batch','-bail','-csv','-noheader','-c',"SET threads=1; SET memory_limit='2GiB'; SET max_temp_directory_size='0B'; "+sql+';']
    baseline=run([upstream]+cmd);test=run([exe]+cmd,{'REV2_POLICY':'native','REV2_PROF_OUT':str(agg),'P04_STATE_PATH':str(dest)})
    check(test==baseline and len(test)>0,'query result '+name)
    rows=[dict(zip(fields,map(int,line.split(',')))) for line in dest.read_text().splitlines()];a=json.loads(agg.read_bytes())
    for key,k in [('segments_total',None),('segments_dict_fsst','is_dict_fsst'),('segments_sparse_eligible','is_sparse_eligible'),('segments_built','built_dict')]+[(s,s) for s in fields[8:]]:
        check(a[key]==sum(row[k] if k else 1 for row in rows),name+' '+key)
    check(a['segments_built_eligible']==sum(v['is_sparse_eligible']*v['built_dict'] for v in rows),'eligibility')
    check(a['segments_straddling_32']==sum(v['saw_le32']*v['saw_gt32'] for v in rows),'straddling')
    state['completed'].append(dict(query=name,sql_sha256=sha(f),output_sha256=hashlib.sha256(test).hexdigest(),states=len(rows),state_sha256=sha(dest),aggregate_sha256=sha(agg)))
    print(name,len(rows),round(time.monotonic()-start,1),flush=True)
try:
    check(os.getloadavg()[0]<4 and not Path(str(db)+'.wal').exists(),'load or WAL')
    for f in [db,upstream,build/'src/libduckdb_static.a',build/'compile_commands.json',src/'rev2_prof.cpp',src/'decompression.cpp',Path(__file__)]:state['sha256'][f.name]=sha(f)
    check(state['sha256']['duckdb']=='b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879','upstream hash')
    if stage=='pilot':compile_probe()
    state['sha256']['profile']=sha(exe)
    if stage=='expand':
        prev=json.loads((here/'pilot.json').read_bytes());check(prev['ok'] and len(prev['completed'])==3 and prev['sha256']==state['sha256'],'pilot gate')
    paths=sorted((fr/'data/b3/join-order-benchmark').glob('[0-9]*.sql'));check(len(paths)==113,'SQL count')
    random.Random(seed).shuffle(paths)
    for f in paths:
        if (f.stem in ['1a','4c','13a'])!=(stage=='pilot'):continue
        check(time.monotonic()-start<600 and os.getloadavg()[0]<4 and sum(x.stat().st_size for x in here.iterdir())<512*2**20,'budget')
        query(f)
    state['ok']=True
except BaseException:
    state['error']=traceback.format_exc();raise
finally:
    state['seconds']=time.monotonic()-start; report.write_text(json.dumps(state,indent=2))

