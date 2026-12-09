import os, sys, math, collections
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

def q(sql):
    cur.execute(sql); return cur.fetchall()

print("=== 0. DATA INTEGRITY ===")
i = q("""SELECT
  count(*) n,
  count(*) FILTER (WHERE total_goals IS DISTINCT FROM team1_score+team2_score) bad_goals,
  count(*) FILTER (WHERE result='H' AND team1_score<=team2_score) bad_H,
  count(*) FILTER (WHERE result='A' AND team2_score<=team1_score) bad_A,
  count(*) FILTER (WHERE result='D' AND team1_score<>team2_score) bad_D,
  count(*) FILTER (WHERE iteration=0) iter_zero,
  count(*) FILTER (WHERE created_at > to_timestamp(kickoff_time)) created_after_kickoff,
  count(*) FILTER (WHERE odds_home IS NULL) no_odds,
  count(*) FILTER (WHERE status=1 AND first_goal_team IS NULL AND total_goals>0) fg_missing
 FROM matches""")[0]
print(f"  rows={i['n']}  total_goals!=sum(scores): {i['bad_goals']}  result/score contradictions: "
      f"{i['bad_h']+i['bad_a']+i['bad_d']} (H {i['bad_h']} D {i['bad_d']} A {i['bad_a']})")
print(f"  iteration=0: {i['iter_zero']}  created_at AFTER kickoff: {i['created_after_kickoff']}  "
      f"no odds: {i['no_odds']}  finished-with-goals-but-null first_goal: {i['fg_missing']}")

d = q("SELECT count(*) rows_, count(distinct id) uniq FROM matches")[0]
print(f"  rows={d['rows_']} distinct ids={d['uniq']} duplicates={d['rows_']-d['uniq']}")

fg = q("""SELECT count(*) n FROM matches
          WHERE status=1 AND total_goals>0 AND goal_data IS NOT NULL
            AND jsonb_array_length(goal_data)>0 AND first_goal_team IS NOT NULL
            AND (goal_data->0->>'T')::int <> first_goal_team""")[0]
fgn = q("""SELECT count(*) n FROM matches WHERE status=1 AND total_goals>0
           AND goal_data IS NOT NULL AND jsonb_array_length(goal_data)>0
           AND first_goal_team IS NOT NULL""")[0]
print(f"  first_goal_team disagrees with goal_data[0]: {fg['n']} / {fgn['n']}")

print("\n=== 1. YOUR OWN PREDICTION LOG (aura_predictions) ===")
try:
    p = q("""SELECT count(*) n, count(*) FILTER (WHERE correct IS NOT NULL) resolved,
             count(*) FILTER (WHERE correct) hits, count(distinct match_id) mids,
             min(iteration) i0, max(iteration) i1 FROM aura_predictions""")[0]
    print(f"  rows={p['n']} resolved={p['resolved']} distinct matches={p['mids']} "
          f"iterations {p['i0']}..{p['i1']}")
    if p['resolved']:
        print(f"  overall hit rate: {100*p['hits']/p['resolved']:.2f}%")
    for r in q("""SELECT dim_name, count(*) n, count(*) FILTER (WHERE correct) hits
                  FROM aura_predictions WHERE correct IS NOT NULL
                  GROUP BY 1 ORDER BY 2 DESC"""):
        print(f"    {r['dim_name']:13s} n={r['n']:5d} hit={100*r['hits']/r['n']:5.1f}%")
except Exception as e:
    print("  aura_predictions unavailable:", e)

# ── 2. pair recurrence at iteration lag 1,2,3 — the mod-4 prerequisite ────────
print("\n=== 2. SAME FIXTURE, season-lag recurrence (market-implied null) ===")
cur.execute("""
    SELECT league, iteration, team1_id, team2_id, result, total_goals,
           team1_score, team2_score, implied_home, implied_draw, implied_away
    FROM matches WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
IM = {'H': 'implied_home', 'D': 'implied_draw', 'A': 'implied_away'}
pairs = collections.defaultdict(list)
for r in rows:
    pairs[(norm(r['league']), r['team1_id'], r['team2_id'])].append(r)

print(f"{'lag':>4s} {'n':>5s} {'same%':>7s} {'exp%':>6s} {'edge':>6s} {'z':>7s}   "
      f"{'goalsame%':>9s} {'score same%':>11s}")
for lag in (1, 2, 3):
    obs = exp = var = n = gsame = ssame = 0
    for key, obs_ in pairs.items():
        byit = {o['iteration']: o for o in obs_}
        for a in sorted(byit):
            b = a + lag
            if b not in byit:
                continue
            A, B = byit[a], byit[b]
            if any(B[k] is None for k in IM.values()):
                continue
            p = float(B[IM[A['result']]])
            n += 1; obs += (A['result'] == B['result']); exp += p; var += p * (1 - p)
            gsame += (A['total_goals'] == B['total_goals'])
            ssame += (A['team1_score'] == B['team1_score'] and A['team2_score'] == B['team2_score'])
    if n:
        print(f"{lag:4d} {n:5d} {100*obs/n:7.2f} {100*exp/n:6.2f} {100*(obs-exp)/n:+6.2f} "
              f"{(obs-exp)/math.sqrt(var):+7.2f}   {100*gsame/n:9.2f} {100*ssame/n:11.2f}")

# ── 3. the predictor's phase table: is it memorisation? ──────────────────────
print("\n=== 3. predictor.py PhaseLookup integrity ===")
base = {}
for r in rows:
    lg = norm(r['league'])
    if lg not in base or r['iteration'] < base[lg]:
        base[lg] = r['iteration']
cell = collections.defaultdict(collections.Counter)
for r in rows:
    lg = norm(r['league'])
    cell[(lg, r['team1_id'], r['team2_id'], (r['iteration'] - base[lg]) % 4)][r['result']] += 1
sizes = collections.Counter(sum(v.values()) for v in cell.values())
conf = sum(1 for v in cell.values() if len(v) > 1)
print(f"  phase keys: {len(cell)}   samples-per-key: {dict(sorted(sizes.items()))}")
print(f"  keys with CONFLICTING results: {conf}  ({100*conf/len(cell):.2f}%)")
print(f"  -> a cycle of length 4 needs >=2 samples/key to be testable; "
      f"{100*max(0,sizes.get(1,0))/len(cell):.1f}% of keys hold exactly 1 observation")

# ── 4. is there ANY period in the fixture->phase map? ────────────────────────
print("\n=== 4. agreement by |delta iteration| mod 4 (cycle-length detector) ===")
bydelta = collections.defaultdict(lambda: [0, 0, 0.0])
for key, obs_ in pairs.items():
    byit = {o['iteration']: o for o in obs_}
    its = sorted(byit)
    for i in range(len(its)):
        for j in range(i + 1, len(its)):
            a, b = its[i], its[j]
            A, B = byit[a], byit[b]
            if any(B[k] is None for k in IM.values()):
                continue
            d = abs(b - a) % 4
            rec = bydelta[d]
            rec[0] += 1; rec[1] += (A['result'] == B['result'])
            rec[2] += float(B[IM[A['result']]])
for d in sorted(bydelta):
    n, o, e = bydelta[d]
    print(f"  delta%4=={d}: n={n:5d}  same={100*o/n:5.2f}%  exp={100*e/n:5.2f}%  edge={100*(o-e)/n:+5.2f}")
cur.close(); conn.close()
