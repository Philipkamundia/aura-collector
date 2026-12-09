import os, sys, math, collections, statistics
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT id, league, iteration, team1_id, team2_id, team1_score, team2_score,
           total_goals, elapsed_seconds, goal_data, result
    FROM matches
    WHERE status=1 AND result IS NOT NULL AND league LIKE 'FC 26.%%'
      AND league NOT LIKE '%%Italy%%' AND goal_data IS NOT NULL
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
print("matches with goal_data:", len(rows))

goals = []          # (id, minute, team)
mins = collections.Counter()
half_ct = collections.Counter()
seqs = collections.Counter()
per_match = {}
n_live = 0
for r in rows:
    gd = r['goal_data'] or []
    if isinstance(gd, str):
        import json; gd = json.loads(gd)
    ms = []
    for g in gd:
        m = g.get('M'); t = g.get('T')
        half_ct[g.get('H')] += 1
        if m is not None:
            mins[m] += 1
            ms.append((m, t))
            goals.append((r['id'], m, t))
        if any(k in g for k in ('lh', 'ld', 'la')) and g.get('lh') is not None:
            n_live += 1
    ms.sort()
    per_match[r['id']] = ms
    if len(gd) == len(ms):
        seqs[tuple(ms)] += 1

# ── A: minute distribution ───────────────────────────────────────────────────
print("\n=== A  goal-minute distribution ===")
tot = sum(mins.values())
print(f"  total goals: {tot}")
for m in sorted(mins, key=lambda x: -mins[x])[:12]:
    print(f"   peak  M={m:3d}: {mins[m]:5d} goals ({100*mins[m]/tot:.2f}%)")
band = collections.Counter()
for m, n in mins.items():
    band[(m // 10) * 10] += n
print("  per 10-min block (expected uniform ~1/9 = 11.11% each):")
chi = 0.0
exp_b = tot / 9.0
for b in range(0, 90, 10):
    o = band.get(b, 0)
    chi += (o - exp_b) ** 2 / exp_b
    print(f"   {b:2d}-{b+9:2d}: {o:5d}  {100*o/tot:5.2f}%")
print(f"  uniformity chi2 = {chi:.1f}  df=8  chi2/df = {chi/8:.2f}")
print(f"  'H' field values: {dict(half_ct)}")
print(f"  goals carrying a live-odds snapshot: {n_live}")

# ── B: template compression (canned match scripts?) ──────────────────────────
print("\n=== B  distinct goal-time templates vs matches ===")
withg = sum(1 for ms in per_match.values() if ms)
print(f"  matches with >=1 goal: {withg}   distinct (minute,team) sequences: {len(seqs)}")
print(f"  compression ratio: {len(seqs)/withg:.3f} unique templates per match")
top = seqs.most_common(8)
print("  most frequent exact sequences:")
for s, n in top:
    print(f"   {n:4d}x  {s}")
rep = sum(n for n in seqs.values() if n > 1)
print(f"  matches whose exact sequence repeats elsewhere: {rep} ({100*rep/withg:.1f}%)")

# ── C: does the same FIXTURE replay the same timing across iterations? ────────
print("\n=== C  same fixture, goal-timing recurrence across iterations ===")
pairs = collections.defaultdict(list)
for r in rows:
    pairs[(norm(r['league']), r['team1_id'], r['team2_id'])].append(r)
n_tries = n_same_score = n_same_timing = 0
for key, obs in pairs.items():
    obs.sort(key=lambda o: o['iteration'])
    for i in range(len(obs) - 1):
        a, b = obs[i], obs[i+1]
        if a['iteration'] + 1 != b['iteration']:
            continue
        ga, gb = per_match.get(a['id'], []), per_match.get(b['id'], [])
        if not ga or not gb:
            continue
        n_tries += 1
        n_same_score += (a['team1_score'] == b['team1_score'] and a['team2_score'] == b['team2_score'])
        n_same_timing += (ga == gb)
if n_tries:
    sc_ct = collections.Counter((r['team1_score'], r['team2_score']) for r in rows)
    N = sum(sc_ct.values())
    exp_same = sum((c / N) ** 2 for c in sc_ct.values())
    print(f"  consecutive-iteration fixture pairs with goals: {n_tries}")
    print(f"  identical score:  {n_same_score} ({100*n_same_score/n_tries:.2f}%)"
          f"   independent-draw expectation: {100*exp_same:.2f}%")
    print(f"  identical score AND minute-by-minute timing: {n_same_timing} ({100*n_same_timing/n_tries:.3f}%)")
    m45 = mins.get(45, 0)
    base = sorted(mins.values())[len(mins)//2]
    print(f"  M=45 spike: {m45} goals vs median minute {base} -> {m45/base:.2f}x")

# ── D: minute-of-first-goal vs final result ──────────────────────────────────
print("\n=== D  early-goal effect: does leading at M<=10 predict the result? ===")
buckets = collections.defaultdict(lambda: [0, 0])
for r in rows:
    ms = per_match.get(r['id'], [])
    if not ms:
        continue
    fm, ft = ms[0]
    lead = 'H' if ft == 1 else 'A'
    b = buckets[min(fm // 15, 5)]
    b[0] += 1
    b[1] += (r['result'] == lead)
for b in sorted(buckets):
    n, w = buckets[b]
    print(f"   first goal {b*15:2d}-{b*15+14:2d} min: n={n:5d}  leader wins {100*w/n:5.1f}%")
cur.close(); conn.close()
