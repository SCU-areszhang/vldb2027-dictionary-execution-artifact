"""Build only the changed expression translation unit, then link to matching immutable objects."""
import hashlib,os,shlex,json,subprocess,sys,time,difflib,re,traceback
from pathlib import Path
here=Path(__file__).resolve().parent
assert here.parent.name=='independent_runs'
root=here.parents[1];rev=root/'rev2_vldb';source=rev/'src/duckdb_rev2/src/execution/expression_executor/execute_function.cpp'
os.chdir(here);os.nice(5);os.sched_setaffinity(0,{0});start=time.monotonic()
meta={'ok':False,'utc':time.strftime('%FT%TZ',time.gmtime()),'commands':[],'sha':{}}
def digest(p):
    h=hashlib.sha256()
    with p.open('rb') as f:
        for b in iter(lambda:f.read(1048576),b''):h.update(b)
    return h.hexdigest()
def run(a):
    meta['commands'].append(a);p=subprocess.run(a,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=130,env=dict(os.environ,TMPDIR=str(here)))
    with open('build.log','a') as f:f.write(p.stdout)
    if p.returncode:raise RuntimeError(p.stdout[-1200:])
def replace(t,marker,rep):
    assert t.count(marker)==1,marker
    return t.replace(marker,rep)
original=source.read_text();text=original
text=replace(text,'namespace duckdb {','#include <cstring>\n#include <vector>\n#include <mutex>\n#include <fstream>\nnamespace duckdb {\n'+Path('demand.inc').read_text())
text=replace(text,'make_uniq<ExecuteFunctionState>(expr, root)','make_uniq<State09>(expr, root)')
first='if (!output_dictionary || current_input_dictionary_id != input_dictionary_id) {'
text=replace(text,first,'''const bool supported09 = Supported09(expr,unary_input,result);
    if (supported09 && mode09==Mode09::DEMAND) {
        return Demand09(expr,args,state,result,input_col_idx.GetIndex(),input_dictionary_id,input_dictionary_size);
    }
    const bool force09 = supported09 && (mode09==Mode09::FULL || mode09==Mode09::FULL_FLAT);
    const bool init09 = !output_dictionary || current_input_dictionary_id != input_dictionary_id;
    if (init09) {''')
text=replace(text,'if (input_dictionary_size > STANDARD_VECTOR_SIZE && chunk_fill_ratio <= CHUNK_FILL_RATIO_THRESHOLD) {','if (!force09 && input_dictionary_size > STANDARD_VECTOR_SIZE && chunk_fill_ratio <= CHUNK_FILL_RATIO_THRESHOLD) {')
text=replace(text,'// Result references the dictionary','''#ifdef P09_TRACE
    if (supported09) Log09(expr,"eager",input_dictionary_size,args.size(),init09,init09?input_dictionary_size:0,
                            init09?0:args.size(),0,input_dictionary_size*sizeof(int64_t),0,0);
#endif
    if (supported09 && mode09==Mode09::FULL_FLAT) {
        FlatVector::PrepareForOverwrite(result,args.size());
        VectorOperations::Copy(output_dictionary->data,result,DictionaryVector::SelVector(unary_input),args.size(),0,0);
        return true;
    }
    // Result references the dictionary''')
assert not Path('build.json').exists() and not Path('execute_function.cpp').exists()
Path('execute_function.cpp').write_text(text)
relname='src/execution/expression_executor/execute_function.cpp'
Path('demand.patch').write_text(''.join(difflib.unified_diff(original.splitlines(True),text.splitlines(True),'a/'+relname,'b/'+relname)))
try:
    for name in ['prof','rel']:
        d=rev/'builds'/('duckdb_rev2_'+name);binary=d/'duckdb'
        meta['sha']['base_'+name]=digest(binary)
        assert meta['sha']['base_'+name]=={'prof':'da56f69f356b257f38857a513bcf17b11d39d09a044dada1a8bbfbb2aa7829ca','rel':'0329d716946178717bb71c5bb65ab6b7e6fd06a1a91272599cb111ccf1439bd8'}[name]
        meta['sha']['lib_'+name]=digest(d/'src/libduckdb_static.a')
        row,=[r for r in json.loads((d/'compile_commands.json').read_bytes()) if r['file'].endswith('/ub_duckdb_expression_executor.cpp')]
        old=Path(row['file']);incs=[(old.parent/v).resolve() for v in re.findall(r'#include "([^"]+)"',old.read_text())];assert incs.count(source)==1
        unit=Path(name+'.cpp');unit.write_text(''.join('#include "'+('execute_function.cpp' if v==source else str(v))+'"\n' for v in incs))
        args=shlex.split(row['command']); assert args[0]=='/usr/bin/clang++-12' and args[-4]=='-o' and args[-2]=='-c' and all(x.startswith(('-D','-I','-m','-W','-O','-f','-std=')) for x in args[1:-4])
        flags=['-DP09_TRACE=1'] if name=='prof' else []
        run(args[:-4]+flags+['-c',unit.name,'-o',name+'.o'])
        cmd=shlex.split(subprocess.check_output(['ninja','-t','commands','duckdb'],cwd=d,text=True).splitlines()[-1]);assert cmd[:3]==[':','&&',args[0]] and cmd[-2:]==['&&',':']
        a=cmd[2:-2];i=a.index('-o');assert a[i+1]=='duckdb';del a[i:i+2]
        for j,v in enumerate(a[1:],1):
            if v.startswith('-'):assert v.startswith(('-D','-m','-W','-O','-f','-ldl','-lpthread'));continue
            q=(d/v).resolve();assert d in q.parents and q.is_file() and q.suffix in ['.o','.a'];a[j]=str(q)
        run(a[:1]+[name+'.o','-o','demand_'+name]+a[1:]);meta['sha'][name]=digest(Path('demand_'+name));print('built',name,flush=True)
    for f in [source,Path('demand.inc'),Path('demand.patch'),Path('build.py')]:meta['sha'][f.name]=digest(f)
    meta['ok']=True
except BaseException:
    meta['failure']=traceback.format_exc();raise
finally:
    meta['elapsed']=time.monotonic()-start;Path('build.json').write_text(json.dumps(meta,indent=2))
