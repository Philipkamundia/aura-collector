import os, sys, math, collections
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT league, iteration, kickoff_time, team1_id, team2_id, result,
           odds_home, odds_draw, odds_away, implied_home, implied_draw, implied_away
    FROM matches
    WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
      AND odds_home IS NOT NULL AND odds_draw IS NOT NULL AND odds_away IS NOT NULL
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
OD = {'H': 'odds_home', 'D': 'odds_draw', 'A': 'odds_away'}
IM = {'H': 'implied_home', 'D': 'implied_draw', 'A': 'implied_away'}

# ── verify the locked-Result EV, per-bet not averaged ────────────────────────
pairs = collections.defaultdict(list)
for r in rows:
    pairs[(norm(r['league']), r['team1_id'], r['team2_id'])].append(r)
bets = []
for key, obs in pairs.items():
    obs.sort(key=lambda o: o['iteration'])
    its = [o['iteration'] for o in obs]
    for i in range(len(obs) - 3):
        w = its[i:i+4]
        if w != list(range(w[0], w[0]+4)):
            continue
        rs = [o['result'] for o in obs[i:i+4]]
        if len(set(rs[:3])) != 1:
            continue
        last = obs[i+3]
        bets.append((rs[0], float(last[OD[rs[0]]]), last['result'] == rs[0],
                     float(last[IM[rs[0]]])))
n = len(bets)
ret = sum(o for _, o, w, _ in bets if w)
ev = (ret - n) / n
won_odds = [o for _, o, w, _ in bets if w]
lost_odds = [o for _, o, w, _ in bets if not w]
print(f"=== locked-Result strategy, per-bet accounting (n={n}) ===")
print(f"  hit rate      : {100*sum(b[2] for b in bets)/n:.2f}%")
print(f"  avg odds ALL  : {sum(o for _,o,_,_ in bets)/n:.3f}")
print(f"  avg odds WON  : {sum(won_odds)/len(won_odds):.3f}   (n={len(won_odds)})")
print(f"  avg odds LOST : {sum(lost_odds)/len(lost_odds):.3f}   (n={len(lost_odds)})")
print(f"  staked {n} units, returned {ret:.2f}  ->  EV {ev:+.4f} / unit  ({100*ev:+.2f}%)")
print(f"  mean implied  : {100*sum(i for *_, i in bets)/n:.2f}%")

# ── market calibration across EVERY match, all three outcomes ────────────────
print("\n=== calibration: implied prob vs actual, all matches x 3 outcomes ===")
print(f"{'bucket':>12s} {'n':>6s} {'implied%':>9s} {'actual%':>8s} {'diff':>7s} {'z':>7s} {'ROI%':>7s}")
buckets = collections.defaultdict(lambda: [0, 0.0, 0.0, 0.0])
for r in rows:
    for res in 'HDA':
        p = r[IM[res]]
        o = r[OD[res]]
        if p is None or o is None:
            continue
        p = float(p); o = float(o)
        b = min(int(p * 10), 9)
        rec = buckets[b]
        rec[0] += 1
        rec[1] += p
        rec[2] += (r['result'] == res)
        rec[3] += (o if r['result'] == res else 0.0)
tot_n = tot_ret = 0
for b in sorted(buckets):
    cnt, sp, hit, ret = buckets[b]
    imp = sp / cnt; act = hit / cnt
    se = math.sqrt(imp * (1 - imp) / cnt)
    z = (act - imp) / se if se else 0
    roi = 100 * (ret - cnt) / cnt
    tot_n += cnt; tot_ret += ret
    print(f"{b/10:5.1f}-{(b+1)/10:4.1f} {cnt:6d} {100*imp:9.2f} {100*act:8.2f} "
          f"{100*(act-imp):+7.2f} {z:+7.2f} {roi:+7.2f}")
print(f"  TOTAL n={tot_n}  flat-bet ROI = {100*(tot_ret-tot_n)/tot_n:+.2f}%")

# ── power bound: what edge could we have detected at lag 1? ──────────────────
print("\n=== detectable-edge bound (lag-1 result test) ===")
seq = collections.defaultdict(list)
for r in rows:
    seq[(norm(r['league']), r['iteration'])].append(r)
for s in seq.values():
    s.sort(key=lambda r: r['kickoff_time'])
obs = exp = var = n1 = 0
for key, ms in seq.items():
    for i in range(len(ms) - 1):
        a, b = ms[i], ms[i+1]
        if any(b[k] is None for k in IM.values()):
            continue
        q = float(b[IM[a['result']]])
        n1 += 1; obs += (b['result'] == a['result']); exp += q; var += q*(1-q)
se_pts = 100 * math.sqrt(var) / n1
edge_pts = 100 * (obs - exp) / n1
print(f"  n={n1}  edge={edge_pts:+.2f} pts  se={se_pts:.2f} pts")
print(f"  95% CI on lag-1 edge: [{edge_pts-1.96*se_pts:+.2f}, {edge_pts+1.96*se_pts:+.2f}] pts")
print(f"  break-even edge needed vs ~8.7% overround: roughly +4 to +9 pts")
cur.close(); conn.close()
