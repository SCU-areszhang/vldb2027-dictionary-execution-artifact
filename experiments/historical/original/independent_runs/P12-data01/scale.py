"""Build deterministic new P12 inputs, in a fresh experiment directory only."""
import os,subprocess,hashlib,sys,time,json
from pathlib import Path
here=Path(__file__).resolve().parent;assert here.parent.name=='independent_runs';os.chdir(here);os.umask(0o077)
exe=here.parents[1]/'full_v1/builds/duckdb_bdceff3c_rel/duckdb';assert hashlib.sha256(exe.read_bytes()).hexdigest()=='b8a9a8f33144bd703aad4d75e60fe728c94f544ee609b816b9aa60ddbd2be879'
assert not Path('matched.duckdb').exists() and not Path('layout.sql').exists()
sql="SET threads=1; SET memory_limit='2GiB'; ATTACH 'matched.duckdb' AS probe (STORAGE_VERSION 'v1.3.0', ROW_GROUP_SIZE 24576);\n"
for table,rows in [('large_set',786432),('small_set',786432)]:
    absent='FALSE'
    pool=6144 if table=='large_set' else 3072
    sql+=f"""
CREATE TABLE probe.{table} AS
WITH perm AS (
  SELECT i, i // 24576 AS epoch, ((i % 2048)*(613+2*(i//24576)) + 127*(i//24576)) % 2048 AS slot, (i % 24576)//2048 AS batch
  FROM range({rows}) t(i)
), ids AS (
  SELECT *,CASE WHEN slot<1280 THEN slot%128 ELSE 128+(batch*768+slot-1280)%{pool} END AS did FROM perm
)
SELECT i::UINTEGER AS id, (slot<1280)::UTINYINT AS hot, (slot>=768)::UTINYINT AS wide,
 (slot<256)::UTINYINT AS hot256, (slot>=1792)::UTINYINT AS wide256,
 CASE WHEN {absent} THEN NULL ELSE repeat('abcdefghijklmno',6) || repeat('x', ((did+epoch*3)%8)::INTEGER) ||
 '77' || repeat('z', (7-(did+epoch*3)%8)::INTEGER) || '_dict_' || lpad(epoch::VARCHAR,3,'0') || '_key_' || lpad(did::VARCHAR,7,'0') END AS s
FROM ids ORDER BY i;
"""
sql+='CHECKPOINT probe; DETACH probe;\n'
def run(name,cmd,statement):
    Path(name+'.sql').write_text(statement);r=subprocess.run(['taskset','-c','0',str(exe),'-bail','-batch','-csv','-noheader']+cmd,input=statement,text=True,capture_output=True,timeout=90,env=dict(os.environ,HOME=str(here),TMPDIR=str(here)))
    Path(name+'.out').write_text(r.stdout);Path(name+'.err').write_text(r.stderr);print(r.stdout[:1400]);assert r.returncode==0 and not r.stderr,r.stderr[:450]
run('layout',[':memory:'],sql)
audit='SET threads=1;\n'
for t in ['large_set','small_set']:
    audit+=f"SELECT '{t}',row_group_id,segment_id,start,count,compression FROM pragma_storage_info('{t}') WHERE column_name='s' AND segment_type='VARCHAR' ORDER BY start;\n"
    for k in ['hot','wide']:
        audit+=f"SELECT '{t}','{k}',count(*),count(DISTINCT s),min(length(s)),max(length(s)),count(*)-count(s),sum(instr(s,'77')) FROM {t} WHERE {k}=1;\n"
run('audit',['-readonly','matched.duckdb'],audit)
print('DB',hashlib.sha256(Path('matched.duckdb').read_bytes()).hexdigest())

rows=Path('audit.out').read_text().splitlines()
for t in ['large_set','small_set']:
    selected=[r.split(',') for r in rows if r.startswith(t+',') and r.split(',')[1].isdigit()]
    assert len(selected)==32 and all(r[-1]=='DICT_FSST' and r[-2]=='24576' for r in selected)
