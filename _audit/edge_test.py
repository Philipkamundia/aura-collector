import os, sys, math, collections
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import DIMS, norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT league, iteration, team1_id, team2_id, result, team1_score, team2_score,
           total_goals, first_goal_team, implied_home, implied_draw, implied_away,
           odds_home, odds_draw, odds_away, odds_over, odds_under,
           odds_btts_yes, odds_btts_no, overround
    FROM matches
    WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league NOT LIKE '%%Italy%%' AND league NOT LIKE '%%Simulation%%'
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
pairs = collections.defaultdict(list)
for r in rows:
    pairs[(norm(r['league']), r['team1_id'], r['team2_id'])].append(r)

# marginal base rates per (league, dim)
marginal = {}
for key, obs in pairs.items():
    for dn, fn in DIMS.items():
        vs = [fn(o) for o in obs]
        if any(v is None for v in vs):
            continue
        marginal.setdefault((key[0], dn), collections.Counter()).update(vs)

print("=== streak-of-3 -> 4th matches?  vs  empirical base rate of that outcome ===")
print(f"{'dimension':13s} {'tries':>5s} {'hit%':>6s} {'base%':>6s} {'edge_pts':>9s} {'binom_z':>8s}")
for dn in DIMS:
    hit = tot = 0
    exp_hit = 0.0
    var = 0.0
    for key, obs in pairs.items():
        byit = {o['iteration']: o for o in obs}
        its = sorted(byit)
        for i in range(len(its) - 3):
            w = its[i:i+4]
            if w != list(range(w[0], w[0] + 4)):
                continue
            vs = [DIMS[dn](byit[x]) for x in w]
            if any(v is None for v in vs) or len(set(vs[:3])) != 1:
                continue
            cnt = marginal[(key[0], dn)]
            t = sum(cnt.values())
            p = cnt[vs[0]] / t          # chance this outcome recurs by base rate
            tot += 1
            hit += (vs[3] == vs[0])
            exp_hit += p
            var += p * (1 - p)
    if not tot:
        print(f"{dn:13s}     0")
        continue
    z = (hit - exp_hit) / math.sqrt(var) if var > 0 else 0.0
    print(f"{dn:13s} {tot:5d} {100*hit/tot:6.1f} {100*exp_hit/tot:6.1f} "
          f"{100*(hit-exp_hit)/tot:+9.1f} {z:+8.2f}")

# ── market-implied test on Result locks ──────────────────────────────────────
print("\n=== Result locks: is the 4th result predictable BETTER than the odds? ===")
n = hits = 0
sum_implied = 0.0
ev = 0.0
odds_sum = 0.0
for key, obs in pairs.items():
    byit = {o['iteration']: o for o in obs}
    its = sorted(byit)
    for i in range(len(its) - 3):
        w = its[i:i+4]
        if w != list(range(w[0], w[0] + 4)):
            continue
        rs = [byit[x]['result'] for x in w]
        if len(set(rs[:3])) != 1:
            continue
        last = byit[w[3]]
        oh, od, oa = last['odds_home'], last['odds_draw'], last['odds_away']
        ih, idr, ia = last['implied_home'], last['implied_draw'], last['implied_away']
        if None in (oh, od, oa, ih, idr, ia):
            continue
        pred = rs[0]
        odd = {'H': oh, 'D': od, 'A': oa}[pred]
        imp = {'H': ih, 'D': idr, 'A': ia}[pred]
        won = (rs[3] == pred)
        n += 1
        hits += won
        sum_implied += float(imp)
        odds_sum += float(odd)
        ev += (float(odd) - 1.0) if won else -1.0
if n:
    print(f"  bets: {n}  hit rate: {100*hits/n:.1f}%  market-implied prob of same pick: "
          f"{100*sum_implied/n:.1f}%  avg odds: {odds_sum/n:.3f}")
    print(f"  P&L per 1 unit staked: {ev/n:+.3f}  (total {ev:+.1f} units over {n} bets)")
    z = (hits - sum_implied) / math.sqrt(max(sum_implied*(1-sum_implied/n), 1e-9))
    print(f"  hit vs implied z: {z:+.2f}")

# ── how far apart are the 4 iterations in time? ──────────────────────────────
cur.execute("""
    SELECT league, count(distinct iteration) iters,
           min(kickoff_time) a, max(kickoff_time) b
    FROM matches WHERE status=1 AND league LIKE 'FC 26.%%'
    GROUP BY league ORDER BY league
""")
print("\n=== iteration time span per league ===")
for r in cur.fetchall():
    span = (r['b'] - r['a']) / 86400.0
    print(f"  {r['league'][:34]:34s} distinct_iter={r['iters']:3d}  span={span:6.2f} days")
cur.close(); conn.close()
