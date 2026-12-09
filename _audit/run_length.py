"""
Run detection test.

Per fixture, the results across seasons form a sequence. Measure maximal runs
of an identical outcome and compare against a null that draws each season
independently from that fixture's OWN market-implied probabilities (so team
strength is fully accounted for, which was the confound in earlier tests).

Decisive quantity: P(run continues | current length k). Under independence this
is flat in k. Rising with k = stickiness = the concept you described.
"""
import os, sys, math, collections, random, statistics, itertools
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT league, iteration, team1_id, team2_id, result, total_goals,
           team1_score, team2_score, implied_home, implied_draw, implied_away,
           kickoff_time
    FROM matches WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
      AND implied_home IS NOT NULL AND implied_draw IS NOT NULL AND implied_away IS NOT NULL
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
print("fixtures rows:", len(rows))

# contiguous per-fixture season sequences (only consecutive iteration spans count)
seqs = []          # list of (result, ph) with ph = implied prob of the ACTUAL result
for key, grp in ((k, list(g)) for k, g in itertools.groupby(
        rows, key=lambda r: (norm(r['league']), r['team1_id'], r['team2_id']))):
    grp.sort(key=lambda r: r['iteration'])
    its = [r['iteration'] for r in grp]
    run = [grp[0]]
    spans = []
    for i in range(1, len(grp)):
        if its[i] == its[i-1] + 1:
            run.append(grp[i])
        else:
            spans.append(run); run = [grp[i]]
    spans.append(run)
    for sp in spans:
        if len(sp) >= 2:
            seqs.append(sp)

print(f"contiguous fixture sequences with >=2 seasons: {len(seqs)}")

def runs_of(s):
    """maximal run lengths within one outcome sequence"""
    out, k = [], 1
    for i in range(1, len(s)):
        if s[i] == s[i-1]:
            k += 1
        else:
            out.append(k); k = 1
    out.append(k)
    return out

def draw(ph):
    u = random.random()
    return 'H' if u < ph[0] else ('D' if u < ph[0] + ph[1] else 'A')

random.seed(1234)
obs_len = collections.Counter()
obs_cont = collections.defaultdict(lambda: [0, 0])   # k -> [continuations, opportunities]
null_len = collections.Counter()
null_cont = collections.defaultdict(lambda: [0.0, 0.0])
NSIM = 400
for sp in seqs:
    res = [r['result'] for r in sp]
    ph = [(float(r['implied_home']), float(r['implied_draw']), float(r['implied_away'])) for r in sp]
    for L in runs_of(res):
        obs_len[L] += 1
    for k in range(1, len(res)):
        if res[k] == res[k-1]:
            obs_cont[k][1] += 1          # fixture was in a run of >=k
            if k + 1 < len(res):
                obs_cont[k][0] += (res[k+1] == res[k])   # did it extend to k+1?
    for _ in range(NSIM):
        sim = [draw(p) for p in ph]
        for L in runs_of(sim):
            null_len[L] += 1 / NSIM
        for k in range(1, len(sim)):
            if sim[k] == sim[k-1]:
                null_cont[k][1] += 1 / NSIM
                if k + 1 < len(sim):
                    null_cont[k][0] += (1 / NSIM if sim[k+1] == sim[k] else 0)

print("\n=== A  observed run-length distribution vs strength-aware null ===")
tot_o = sum(obs_len.values()); tot_n = sum(null_len.values())
print(f"{'run len':>8s} {'observed':>9s} {'obs%':>7s} {'null%':>7s} {'ratio':>6s}")
for L in sorted(obs_len):
    print(f"{L:8d} {obs_len[L]:9d} {100*obs_len[L]/tot_o:7.2f} "
          f"{100*null_len.get(L,0)/tot_n:7.2f} {(obs_len[L]/tot_o)/(null_len.get(L,1)/tot_n):6.2f}")

print("\n=== B  P(run continues at length k)  -- THE decisive number ===")
print(f"{'k ->k+1':>9s} {'chances':>8s} {'continue%':>10s} {'null%':>7s} {'edge':>7s} {'z':>7s}")
for k in sorted(obs_cont):
    c, n = obs_cont[k]
    if n < 20:
        continue
    nc, nn = null_cont[k]
    rate = 100 * c / n
    nrate = 100 * nc / nn if nn else 0
    p = nc / nn if nn else 0
    se = 100 * math.sqrt(max(p * (1 - p), 1e-9) / n)
    print(f"{k:4d} ->{k+1:<4d} {int(n):8d} {rate:10.2f} {nrate:7.2f} "
          f"{rate-nrate:+7.2f} {((c - nc)/math.sqrt(max(nc*(1-p),1e-9))):+7.2f}")

print("\n=== C  longest run ever broken, and what followed ===")
broken = collections.Counter()
for sp in seqs:
    res = [r['result'] for r in sp]
    for i in range(1, len(res)):
        if res[i] != res[i-1] and i - 1 >= 1:
            broken[i] += 1     # run of length i ended
for L in sorted(broken):
    print(f"  a run of {L} identical results ENDED at season {L+1}: {broken[L]} times")
cur.close(); conn.close()
