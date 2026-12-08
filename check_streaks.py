import os, psycopg2, psycopg2.extras
from collections import defaultdict

with open('.env') as f:
    for line in f:
        line=line.strip()
        if line and not line.startswith('#') and '=' in line:
            k,v=line.split('=',1)
            os.environ.setdefault(k.strip(),v.strip())

db = psycopg2.connect(os.environ['DATABASE_URL'], connect_timeout=10)
db.autocommit = True
cur = db.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

def norm(lg):
    return lg.replace('FC 26.', '').replace(' Championship', '').strip()

cur.execute("""
SELECT league, iteration, team1_id, team2_id, result, team1_score, team2_score, total_goals, first_goal_team
FROM matches
WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
  AND league NOT LIKE '%Italy%' AND league NOT LIKE '%Simulation%'
ORDER BY league, team1_id, team2_id, iteration
""")
all_rows = cur.fetchall()

pairs = defaultdict(list)
for r in all_rows:
    key = (norm(r['league']), r['team1_id'], r['team2_id'])
    pairs[key].append(r)

# Count observation distribution
obs_dist = defaultdict(int)
for key, obs in pairs.items():
    obs_dist[len(obs)] += 1

print("Observation count distribution:")
for n in sorted(obs_dist):
    print(f"  {n} observations: {obs_dist[n]} pairs")

# How many pairs have 5+ obs?
n5 = sum(1 for obs in pairs.values() if len(obs) >= 5)
n4 = sum(1 for obs in pairs.values() if len(obs) >= 4)
print(f"\nPairs with 4+ obs: {n4}")
print(f"Pairs with 5+ obs: {n5}")

# For pairs with 5 obs — are they 100% consistent?
dims = {
    "Result":   lambda o: o['result'],
    "O/U 1.5":  lambda o: 'O' if o['total_goals'] > 1 else 'U',
    "O/U 4.5":  lambda o: 'O' if o['total_goals'] > 4 else 'U',
}
locked5 = 0
for key, obs in pairs.items():
    if len(obs) < 5: continue
    for dim, fn in dims.items():
        vals = [fn(o) for o in obs]
        if len(set(vals)) == 1:
            locked5 += 1
            break  # count pair once

print(f"Pairs with 5+ obs and at least one locked dim: {locked5}")

# Show sample
print("\nSample pairs with 5 observations:")
shown = 0
for key, obs in pairs.items():
    if len(obs) != 5: continue
    r_vals = [o['result'] for o in obs]
    iters  = [o['iteration'] for o in obs]
    scores = [f"{o['team1_score']}-{o['team2_score']}" for o in obs]
    consistent = len(set(r_vals)) == 1
    if consistent and shown < 5:
        print(f"  [{key[0]}] {obs[0]['team1_name']} vs {obs[0]['team2_name']}")
        print(f"    iters={iters}  result={r_vals[0]} (all same)  scores={scores}")
        shown += 1

cur.close(); db.close()
