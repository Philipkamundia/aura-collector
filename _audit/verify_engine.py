"""
What the repeat cache currently believes, straight from the same code path the
alerts use. Run after locked_engine has rebuilt its cache at least once.

    python _audit/verify_engine.py
"""
import os
import sys
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from locked_engine import LockedPairCache

c = LockedPairCache()
c.rebuild()
stats = c.stats()
m = c.metrics()

total_dims = sum(len(v['dims']) for v in stats.values())
merged     = sum(1 for v in stats.values()
                 if len(set(v['iters'])) < len(v['iters']))
by_lg = defaultdict(int)
for (lg, _lo, _hi) in stats:
    by_lg[lg] += 1

print(f"Cache: {m['rows']} finished rows, {m['leagues']} leagues, "
      f"{m['pairs']} repeating pairs, {m['dims']} locked dimensions")
print(f"       {m['slots']} pair/dimension slots tested — "
      f"{m['expected_locks']:.1f} repeats of that length expected by chance; "
      f"{m['unpriced_slots']} had no market price; "
      f"{m['flippable']} still expressible if the fixture is swapped")
print(f"       {merged} pairs hold two meetings inside one iteration "
      f"(a streak counts meetings, not seasons)")
print()
for lg in sorted(by_lg):
    print(f"  [{lg}]: {by_lg[lg]} pairs")

print()
print("Top 8 pairs by number of locked dimensions:")
top = sorted(stats.items(), key=lambda x: -len(x[1]['dims']))[:8]
for (lg, lo_id, hi_id), info in top:
    t1, t2 = info['t1name'], info['t2name']
    seasons = len(set(info['iters']))
    dims = ", ".join(f"{d}={v['value']}"
                     for d, v in sorted(info['dims'].items()))
    print(f"  [{lg}] {t1} (id {lo_id}) vs {t2} (id {hi_id})")
    print(f"    {len(info['dims'])} dims over {info['n']} meetings / "
          f"{seasons} seasons  iters={info['iters']}")
    print(f"    {dims}")
    print()

print("Every locked dimension on one pair is the case to distrust: with enough")
print("dimensions, some pair repeats something by pure chance.")
