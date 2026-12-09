import os, sys, math, collections, statistics
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT league, iteration, kickoff_time, team1_id, team2_id, result,
           team1_score, team2_score, total_goals, first_goal_team,
           implied_home, implied_draw, implied_away
    FROM matches
    WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
    ORDER BY league, iteration, kickoff_time
""")
rows = cur.fetchall()
print("matches:", len(rows))

seq = collections.defaultdict(list)
for r in rows:
    seq[(norm(r['league']), r['iteration'])].append(r)

IMP = {'H': 'implied_home', 'D': 'implied_draw', 'A': 'implied_away'}

def zscore(obs, exp, var):
    return (obs - exp) / math.sqrt(var) if var > 0 else 0.0

# ── TEST 1: does the previous match's result predict the next one? ────────────
print("\n=== T1  lag-k RESULT dependence (next match, market-implied null) ===")
print(f"{'lag':>4s} {'n':>6s} {'agree%':>7s} {'exp%':>6s} {'edge':>7s} {'z':>7s}")
for lag in (1, 2, 3, 5, 10, 19, 20):
    obs = exp = var = n = 0
    for key, ms in seq.items():
        for i in range(len(ms) - lag):
            a, b = ms[i], ms[i + lag]
            if any(b[k] is None for k in IMP.values()):
                continue
            q = float(b[IMP[a['result']]])
            n += 1; obs += (b['result'] == a['result']); exp += q; var += q * (1 - q)
    if n:
        print(f"{lag:4d} {n:6d} {100*obs/n:7.2f} {100*exp/n:6.2f} "
              f"{100*(obs-exp)/n:+7.2f} {zscore(obs,exp,var):+7.2f}")

# ── TEST 2: total-goals autocorrelation ──────────────────────────────────────
print("\n=== T2  lag-k TOTAL GOALS Pearson r (within iteration) ===")
for lag in (1, 2, 3, 5, 10, 19, 20):
    xs, ys = [], []
    for key, ms in seq.items():
        for i in range(len(ms) - lag):
            xs.append(ms[i]['total_goals']); ys.append(ms[i + lag]['total_goals'])
    if len(xs) > 30:
        r = statistics.correlation(xs, ys)
        se = 1 / math.sqrt(len(xs) - 3)
        print(f"  lag {lag:2d}  n={len(xs):5d}  r={r:+.4f}  z={r/se:+.2f}")

# ── TEST 3: same team, consecutive appearances (form / hot hand) ─────────────
print("\n=== T3  same TEAM back-to-back: does its last result repeat? ===")
team_seq = collections.defaultdict(list)
for r in rows:
    for side, tid in ((1, r['team1_id']), (2, r['team2_id'])):
        if r['result'] == 'D':
            out = 'D'
        else:
            won = (r['result'] == 'H') if side == 1 else (r['result'] == 'A')
            out = 'W' if won else 'L'
        team_seq[(norm(r['league']), r['iteration'], tid)].append((r['kickoff_time'], out, r, side))
for lag in (1, 2, 3):
    obs = exp = var = n = 0
    for key, lst in team_seq.items():
        lst.sort(key=lambda t: t[0])
        for i in range(len(lst) - lag):
            prev_out, _, b, side = lst[i][1], None, lst[i + lag][2], lst[i + lag][3]
            if any(b[k] is None for k in IMP.values()):
                continue
            if prev_out == 'D':
                q = float(b['implied_draw'])
            elif prev_out == 'W':
                q = float(b['implied_home'] if side == 1 else b['implied_away'])
            else:
                q = float(b['implied_away'] if side == 1 else b['implied_home'])
            nxt = lst[i + lag][1]
            n += 1; obs += (nxt == prev_out); exp += q; var += q * (1 - q)
    if n:
        print(f"  gap {lag}  n={n:5d}  repeat={100*obs/n:5.2f}%  exp={100*exp/n:5.2f}%  "
              f"edge={100*(obs-exp)/n:+5.2f}  z={zscore(obs,exp,var):+.2f}")

# ── TEST 4: is the fixture ORDER identical across iterations? ────────────────
print("\n=== T4  schedule replay across iterations ===")
by_lg = collections.defaultdict(dict)
for (lg, it), ms in seq.items():
    if len(ms) >= 300:
        by_lg[lg][it] = [(m['team1_id'], m['team2_id']) for m in ms]
for lg, its in sorted(by_lg.items()):
    keys = sorted(its)
    for a, b in zip(keys, keys[1:]):
        A, B = its[a], its[b]
        m = min(len(A), len(B))
        same = sum(A[i] == B[i] for i in range(m))
        print(f"  {lg:22s} iter {a}->{b}: {same}/{m} fixtures in identical order ({100*same/m:.1f}%)")

# ── TEST 5: cross-league simultaneity (shared RNG stream?) ───────────────────
print("\n=== T5  matches at the SAME kickoff across different leagues ===")
by_time = collections.defaultdict(list)
for r in rows:
    if all(r[k] is not None for k in IMP.values()):
        by_time[r['kickoff_time']].append(r)
obs = exp = var = n = 0
for t, ms in by_time.items():
    if len(ms) < 2:
        continue
    for i in range(len(ms)):
        for j in range(i + 1, len(ms)):
            a, b = ms[i], ms[j]
            if norm(a['league']) == norm(b['league']):
                continue
            q = float(b[IMP[a['result']]])
            n += 1; obs += (a['result'] == b['result']); exp += q; var += q * (1 - q)
if n:
    print(f"  n={n}  same-result={100*obs/n:.2f}%  exp={100*exp/n:.2f}%  "
          f"edge={100*(obs-exp)/n:+.2f}  z={zscore(obs,exp,var):+.2f}")
else:
    print("  no cross-league simultaneous kickoffs")

# ── TEST 6: position-in-schedule structure (time-seed signature) ─────────────
print("\n=== T6  result distribution by slot position within iteration ===")
buckets = collections.defaultdict(collections.Counter)
for (lg, it), ms in seq.items():
    for i, m in enumerate(ms):
        buckets[i % 19][m['result']] += 1
tot = sum(sum(c.values()) for c in buckets.values())
grand = collections.Counter()
for c in buckets.values():
    grand.update(c)
chi = 0.0
for b, c in sorted(buckets.items()):
    n_b = sum(c.values())
    for res in 'HDA':
        e = n_b * grand[res] / tot
        if e > 0:
            chi += (c[res] - e) ** 2 / e
df = (len(buckets) - 1) * 2
print(f"  chi2={chi:.1f}  df={df}  (chi2/df={chi/df:.2f}; ~1.0 = no structure)")
cur.close(); conn.close()
