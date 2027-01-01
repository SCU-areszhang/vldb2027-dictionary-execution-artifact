"""P04-01. Resume unmeasured cells after a resource stop, never overwrite earlier cells."""
import hashlib, json, os, time, sys
from pathlib import Path
folder=Path(__file__).resolve().parent
code=folder/'state_census.py'
source=code.read_text()
prev=json.loads((folder/'pilot.json').read_bytes())
assert prev['ok'] and hashlib.sha256(code.read_bytes()).hexdigest()==prev['sha256']['state_census.py']
done=set()
for path in [folder/'pilot.json',folder/'expand.json']+sorted(folder.glob('resume-*.json')):
    doc=json.loads(path.read_bytes());assert doc['sha256']==prev['sha256']
    if not doc['ok']:assert 'budget' in doc['error'] or 'load or WAL' in doc['error']
    for row in doc['completed']:
        q=row['query'];assert q not in done;done.add(q)
        for ext,k in [('.csv','state_sha256'),('.json','aggregate_sha256')]:assert hashlib.sha256((folder/(q+ext)).read_bytes()).hexdigest()==row[k]
assert len(done)<113
print('Validated',len(done),'finished queries',flush=True)
name='resume-'+time.strftime('%Y%m%dT%H%M%SZ',time.gmtime())
source=source.replace("report=here/(stage+'.json')", "report=here/('"+name+".json')")
source=source.replace("        check(time.monotonic()-start<600", "        if f.stem in done:continue\n        wait_idle()\n        check(time.monotonic()-start<600")
source=source.replace("state['ok']=True", "state['resume_sha256']=sha(here/'resume_census.py');state['ok']=True")
def wait_idle():
    t=time.monotonic()
    while os.getloadavg()[0]>=4 and time.monotonic()-t<110:time.sleep(5)
wait_idle();sys.argv=[str(code),'expand']
exec(compile(source,str(code),'exec'),{'__file__':str(code),'done':done,'wait_idle':wait_idle})
