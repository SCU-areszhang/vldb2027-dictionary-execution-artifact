"""Second P13 parser. Extract only timestamps, digests and elapsed/CPU counters."""
from pathlib import Path
import hashlib,json,sys
root=Path(__file__).resolve().parent
assert json.loads((root/'time.json').read_bytes())['ok']
out={}
for d in sorted((root/'private').glob('b[0-9]_*')):
    raw=(d/'stdout').read_bytes();r={'sha':hashlib.sha256(raw).hexdigest()};q=None
    for ln in raw.decode().splitlines():
        if ln.startswith('__P13__'):
            q=ln[7:];assert q in ('q27','q28');r[q]={'cpu_ms':[],'wall_ms':[]}
        if ln.startswith('Run Time (s):'):
            v=ln.split();wall,user,kernel=[int(round(float(v[i])*1000000)) for i in (4,6,8)]
            r[q]['cpu_ms'].append(user+kernel);r[q]['wall_ms'].append(wall)
    assert all(len(r[q]['wall_ms'])==2 for q in ['q27','q28']);out[d.name]=r
assert len(out)==80
with (root/'extracted.json').open('x') as f:json.dump(out,f,indent=2)
print('Verified launch count',len(out))
