import os
with open('.env') as f:
    for line in f:
        line=line.strip()
        if line and not line.startswith('#') and '=' in line:
            k,v=line.split('=',1)
            os.environ.setdefault(k.strip(),v.strip())

from locked_engine import LockedPairCache
from collections import defaultdict

c = LockedPairCache()
c.rebuild()
stats = c.stats()
total_dims = sum(len(v['dims']) for v in stats.values())
by_lg = defaultdict(int)
for (lg,_,__) in stats:
    by_lg[lg] += 1

print(f"Locked pairs: {len(stats)}")
print(f"Total dim slots: {total_dims}")
print()
for lg in sorted(by_lg):
    print(f"  [{lg}]: {by_lg[lg]} pairs")

print()
print("Top 5 pairs by number of locked dims:")
top = sorted(stats.items(), key=lambda x: -len(x[1]['dims']))[:5]
for (lg, t1_id, t2_id), info in top:
    t1 = info['t1name']
    t2 = info['t2name']
    n  = info['n']
    nd = len(info['dims'])
    dims = ", ".join(f"{d}={v}" for d, (v, _) in sorted(info['dims'].items()))
    print(f"  [{lg}] {t1} vs {t2}")
    print(f"    {nd} dims  streak={n}  iters={info['iters']}")
    print(f"    {dims}")
    print()
