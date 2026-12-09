import os, sys, math, collections, statistics
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import DIMS, norm, MIN_STREAK

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT league, iteration, team1_id, team2_id, team1_name, team2_name, result,
           team1_score, team2_score, total_goals, first_goal_team
    FROM matches
    WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league NOT LIKE '%%Italy%%' AND league NOT LIKE '%%Simulation%%'
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
print("rows fetched:", len(rows))

# ── 1. structure ──────────────────────────────────────────────────────────────
pairs = collections.defaultdict(list)
for r in rows:
    pairs[(norm(r['league']), r['team1_id'], r['team2_id'])].append(r)

dup = sum(1 for obs in pairs.values()
          if len({o['iteration'] for o in obs}) != len(obs))
print(f"distinct pairs: {len(pairs)}   pairs with a repeated iteration: {dup}")
sizes = collections.Counter(len(o) for o in pairs.values())
print("observations-per-pair histogram:", dict(sorted(sizes.items())))

lg_iters = collections.defaultdict(set)
for r in rows:
    lg_iters[norm(r['league'])].add(r['iteration'])
for lg in sorted(lg_iters):
    it = sorted(lg_iters[lg])
    print(f"  {lg:24s} iterations {it[:1]}..{it[-1:]}  distinct={len(it)}  {it}")

# ── 2. observed locks vs base-rate null ───────────────────────────────────────
print("\n=== LOCK COUNTS: observed vs fair-generator null (MIN_STREAK=%d) ===" % MIN_STREAK)
print(f"{'dimension':13s} {'pairs':>6s} {'obs_lock':>9s} {'exp_lock':>9s} {'lift':>6s} {'z':>8s}")

marginal = {}   # (lg,dim) -> Counter of value frequencies
for key, obs in pairs.items():
    lg = key[0]
    for dn, fn in DIMS.items():
        vals = [fn(o) for o in obs]
        if any(v is None for v in vals):
            continue
        marginal.setdefault((lg, dn), collections.Counter()).update(vals)

report = {}
for dn in DIMS:
    obs_lock = exp_lock = var = eligible = 0
    for key, obs in pairs.items():
        lg = key[0]
        if len(obs) < MIN_STREAK:
            continue
        vals = [DIMS[dn](o) for o in obs]
        if any(v is None for v in vals):
            continue
        eligible += 1
        n = len(vals)
        cnt = marginal.get((lg, dn)) or collections.Counter(vals)
        tot = sum(cnt.values())
        probs = [c / tot for c in cnt.values()]
        e = sum(p ** n for p in probs)
        exp_lock += e
        var += e * (1 - e)
        if len(set(vals)) == 1:
            obs_lock += 1
    lift = obs_lock / exp_lock if exp_lock else float('inf')
    z = (obs_lock - exp_lock) / math.sqrt(var) if var > 0 else 0.0
    report[dn] = (eligible, obs_lock, exp_lock, lift, z)
    print(f"{dn:13s} {eligible:6d} {obs_lock:9d} {exp_lock:9.1f} {lift:6.2f} {z:8.1f}")

# ── 3. out-of-sample forecast test ────────────────────────────────────────────
print("\n=== FORECAST TEST: streak of 3 -> does iteration 4 match? ===")
print(f"{'dimension':13s} {'chances':>7s} {'hit':>5s} {'hit%':>6s} {'base%':>6s} {'edge':>6s}")
for dn in DIMS:
    hit = tot = 0
    base_num = base_den = 0.0
    for key, obs in pairs.items():
        byit = {o['iteration']: o for o in obs}
        its = sorted(byit)
        for i in range(len(its) - 3):
            w = its[i:i+4]
            if w != list(range(w[0], w[0]+4)):
                continue
            vs = [DIMS[dn](byit[x]) for x in w]
            if any(v is None for v in vs):
                continue
            if len(set(vs[:3])) == 1:
                tot += 1
                hit += (vs[3] == vs[0])
                cnt = marginal.get((key[0], dn), collections.Counter())
                t = sum(cnt.values()) or 1
                base_num += 1.0
                base_den += (cnt[vs[0]] / t)
    if tot == 0:
        print(f"{dn:13s} {'0':>7s}   (no 4-iteration windows)")
        continue
    hr = 100.0 * hit / tot
    br = 100.0 * base_num / base_den if base_den else 0.0
    print(f"{dn:13s} {tot:7d} {hit:5d} {hr:6.1f} {br:6.1f} {hr-br:+6.1f}")
cur.close(); conn.close()
