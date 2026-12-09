"""
End-to-end dry run of the rebuilt engine against the live feed.

Does the real cache rebuild, the real feed scan, the real detail fetch and the
real grading — but sends nothing to Telegram and writes no predictions.
Run:  python _audit/dry_run.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
here = os.path.dirname(os.path.abspath(__file__))
for line in open(os.path.join(here, os.pardir, ".env"), encoding="utf-8"):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

import config
import pricing
import locked_engine as le

alerts = []


def fake_send(text):
    alerts.append(text)
    return True


def no_save(self, *a, **kw):
    pass


le.send_telegram = fake_send
le.LockedEngine._save_predictions = no_save

print("=" * 78)
print("STEP 1 — cache rebuild")
print("=" * 78)
eng = le.LockedEngine()
t0 = time.time()
eng.cache.rebuild()
m = eng.cache.metrics()
print(f"  took {time.time()-t0:.1f}s")
for k, v in m.items():
    print(f"  {k:>16}: {v}")

pairs = eng.cache.stats()
print(f"\n  repeating pairs: {len(pairs)}")
for (lg, a, b), info in list(pairs.items())[:5]:
    dims = ", ".join(f"{d}={v['value']}({v['streak']}x)"
                     for d, v in list(info['dims'].items())[:4])
    print(f"    [{lg}] {info['t1name']} vs {info['t2name']} iters={info['iters']} :: {dims}")

print()
print("=" * 78)
print("STEP 2 — live feed funnel")
print("=" * 78)
data = le.api_get(le.feed_url())
now = int(time.time())
entries = (data or {}).get("Value", [])
fc26 = [e for e in entries if "FC 26" in e.get("L", "")]
anal = [e for e in fc26 if config.is_analysable(e.get("L", ""))]
pre = []
for e in anal:
    sc = e.get("SC", {}) or {}
    status = sc.get("I") or sc.get("CPS", "")
    kick = e.get("S", 0)
    if status in le.PREMATCH_STATUSES and kick and -60 <= kick - now <= 7200:
        pre.append(e)
hits = [e for e in pre
        if eng.cache.get(e.get("L", ""), e.get("O1I", 0), e.get("O2I", 0))]
in_window = [e for e in hits
             if 0 <= e.get("S", 0) - now <= config.ALERT_BEFORE_KICKOFF_SECS]
print(f"  feed entries            {len(entries)}")
print(f"  FC 26                   {len(fc26)}")
print(f"  analysable              {len(anal)}   (Italy/Simulation dropped here)")
print(f"  pre-match in range      {len(pre)}")
print(f"  repeating-pair matches  {len(hits)}")
print(f"  inside alert window     {len(in_window)}")
for e in hits:
    print(f"     · [{e['L']}] {e.get('O1')} vs {e.get('O2')} "
          f"kicks off in {e['S']-now}s")

print()
print("=" * 78)
print("STEP 3 — detail fetch + pricing for the nearest repeating pair")
print("=" * 78)
if not hits:
    print("  no repeating pair currently in the pre-match feed.")
    print("  (expected: the DB holds 4 seasons per league, so a 4-repeat only")
    print("   becomes observable when the 5th season's fixtures appear.)")
    # Force the code path using the closest upcoming fixture of a tracked pair.
    print("\n  forcing one full _fire() on a real pre-match FC 26 fixture…")
    if pre:
        victim = min(pre, key=lambda e: abs(e.get("S", 0) - now - 400))
        lg = le.norm(victim["L"])
        lo, hi = sorted((victim.get("O1I"), victim.get("O2I")))
        raw = le.db.rows(
            f"SELECT {le.ROW_COLUMNS} FROM matches "
            f"WHERE status = 1 AND result IS NOT NULL "
            f"AND ((team1_id=%s AND team2_id=%s) OR (team1_id=%s AND team2_id=%s)) "
            f"ORDER BY kickoff_time",
            (lo, hi, hi, lo),
        )
        obs = [le.canon(r, lo) for r in raw]
        as_seen = sum(1 for r in raw if r['team1_id'] == victim.get('O1I'))
        print(f"    fixture {victim['I']} [{lg}] {victim.get('O1')} vs "
              f"{victim.get('O2')} — {len(obs)} prior observations of this pair "
              f"({as_seen} listed this way round, "
              f"{len(obs) - as_seen} mirrored)")
        if obs:
            obs.sort(key=lambda x: (x['iteration'], x['kickoff_time']))
            stats = {'slots': 0, 'unpriced_slots': 0, 'expected_locks': 0.0,
                     'flippable': 0}
            dims = eng.cache._locked_dims(lg, obs, lambda *a: 0.5, stats)
            print(f"    slots tested {stats['slots']}, "
                  f"expected by chance {stats['expected_locks']:.2f}")
            if dims:
                eng.cache._pairs[(lg, lo, hi)] = {
                    'dims': dims, 'n': len(obs), 'lo': lo,
                    't1name': obs[-1]['team1_name'],
                    't2name': obs[-1]['team2_name'],
                    'iters': [o['iteration'] for o in obs],
                }
                eng._watch[victim['I']] = {
                    'league': lg, 't1': victim.get('O1', '?'),
                    't2': victim.get('O2', '?'), 't1_id': victim.get('O1I'),
                    't2_id': victim.get('O2I'), 'kickoff': victim['S'],
                }
                eng._fire(victim['I'], victim['S'] - now)
                print(f"    forced dims: {sorted(dims)} "
                      f"(flipped={victim.get('O1I') != lo})")
else:
    for e in hits[:3]:
        mid = e['I']
        eng._watch[mid] = {
            'league': le.norm(e['L']), 't1': e.get('O1', '?'),
            't2': e.get('O2', '?'), 't1_id': e.get('O1I'),
            't2_id': e.get('O2I'), 'kickoff': e['S'],
        }
        eng._fire(mid, e['S'] - now)

print()
print("=" * 78)
print(f"STEP 4 — {len(alerts)} alert(s) that would have been delivered")
print("=" * 78)
for a in alerts:
    print(a)
    print("-" * 78)
if not alerts:
    print("  (none — see STEP 3 reason)")
