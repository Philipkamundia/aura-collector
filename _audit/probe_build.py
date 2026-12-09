"""
Probe the two facts the rewrite depends on:
  1. Does the detail payload expose a half marker, and where does the clock
     break (2x45 vs 1x90)?
  2. Are the stored price columns rich enough to build a market-implied null?
"""
import os, sys, json, time, statistics
from collections import Counter, defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2, psycopg2.extras, requests
import config

with open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), '.env')) as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            k, v = line.split('=', 1)
            os.environ.setdefault(k.strip(), v.strip())
config.DATABASE_URL = os.environ['DATABASE_URL']

conn = psycopg2.connect(config.DATABASE_URL, connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

print("=" * 70)
print("1. elapsed_seconds distribution (the match clock)")
print("=" * 70)
cur.execute("""
SELECT elapsed_seconds AS e, count(*) AS n
FROM matches
WHERE status = 1 AND elapsed_seconds IS NOT NULL
GROUP BY 1 ORDER BY 2 DESC LIMIT 15
""")
for r in cur.fetchall():
    print(f"  {r['e']:>6}s = {r['e']/60:5.1f} min   n={r['n']}")

cur.execute("""
SELECT min(elapsed_seconds) AS lo, max(elapsed_seconds) AS hi,
       count(*) FILTER (WHERE elapsed_seconds > 5400) AS over_90,
       count(*) AS n
FROM matches WHERE status = 1 AND elapsed_seconds IS NOT NULL
""")
r = cur.fetchone()
print(f"\n  min={r['lo']} max={r['hi']} >5400s={r['over_90']} of {r['n']}")

print()
print("=" * 70)
print("2. goal minute histogram — is there a break at 45?")
print("=" * 70)
cur.execute("""
SELECT goal_data FROM matches
WHERE status = 1 AND jsonb_array_length(goal_data) > 0
  AND league NOT LIKE '%Italy%' AND league NOT LIKE '%Simulation%'
""")
mins = Counter()
halves = Counter()
for g in cur.fetchall():
    for goal in (g['goal_data'] or []):
        mins[goal.get('M')] += 1
        halves[goal.get('H')] += 1
print(f"  half field values stored: {dict(halves)}")
lo = min(m for m in mins if m is not None)
hi = max(m for m in mins if m is not None)
print(f"  minute range {lo}..{hi}")
for bucket, label in [(range(lo, 15), '0-14'), (range(15, 30), '15-29'),
                      (range(30, 45), '30-44'), (range(45, 60), '45-59'),
                      (range(60, 76), '60-75'), (range(76, 91), '76-90')]:
    n = sum(mins[m] for m in bucket if m in mins)
    print(f"    {label:>6} min: {n:>6} goals")
print(f"  goals at minute >= 90: {sum(v for m, v in mins.items() if m and m >= 90)}")

print()
print("=" * 70)
print("3. price coverage on finished, analysable matches")
print("=" * 70)
cur.execute("""
SELECT count(*) AS n,
       count(implied_home) AS has_1x2,
       count(odds_btts_yes) AS has_btts,
       count(odds_fg_team1) AS has_fg,
       count(odds_cs) AS has_cs_raw,
       count(odds_total_lines) AS has_lines,
       count(*) FILTER (WHERE elapsed_seconds IS NOT NULL AND kickoff_time IS NOT NULL
                          AND created_at > to_timestamp(kickoff_time)) AS late_odds
FROM matches
WHERE status = 1 AND result IS NOT NULL
  AND league NOT LIKE '%Italy%' AND league NOT LIKE '%Simulation%'
  AND team1_id != team2_id
""")
r = cur.fetchone()
n = r['n'] or 1
print(f"  rows:                 {r['n']}")
for k, lbl in [('has_1x2', '1X2 implied'), ('has_btts', 'BTTS'), ('has_fg', 'first goal'),
               ('has_cs_raw', 'correct score'), ('has_lines', 'O/U lines')]:
    print(f"  {lbl:<20} {r[k]:>5}  ({100*r[k]/n:.1f}%)")
print(f"  odds written after kickoff: {r['late_odds']}")

cur.execute("""
SELECT odds_total_lines FROM matches
WHERE status = 1 AND odds_total_lines IS NOT NULL
  AND jsonb_typeof(odds_total_lines) = 'array'
  AND jsonb_array_length(odds_total_lines) > 0
ORDER BY id DESC LIMIT 3
""")
print("\n  sample O/U line arrays:")
for r in cur.fetchall():
    lines = r['odds_total_lines']
    print(f"    {len(lines)} lines: {[l.get('line') for l in lines]}")

cur.execute("""
SELECT odds_cs FROM matches
WHERE status = 1 AND odds_cs IS NOT NULL AND odds_cs != '{}'::jsonb
ORDER BY id DESC LIMIT 1
""")
row = cur.fetchone()
if row:
    print(f"\n  sample correct-score map: {json.dumps(row['odds_cs'])[:200]}")

print()
print("=" * 70)
print("4. iteration state per league (what the next season number is)")
print("=" * 70)
cur.execute("""
SELECT TRIM(REPLACE(REPLACE(league,'FC 26.',''),' Championship','')) AS lg,
       count(DISTINCT iteration) AS iters,
       min(iteration) AS lo, max(iteration) AS hi,
       count(*) FILTER (WHERE iteration = 0) AS zero_iter,
       count(*) AS n
FROM matches
WHERE league LIKE '%FC 26%' AND league NOT LIKE '%Italy%'
  AND league NOT LIKE '%Simulation%'
GROUP BY lg ORDER BY lg
""")
for r in cur.fetchall():
    print(f"  {r['lg']:<22} iters {r['lo']}..{r['hi']} ({r['iters']}) "
          f"rows={r['n']:>5} iter0={r['zero_iter']}")

cur.close(); conn.close()

print()
print("=" * 70)
print("5. live detail payload — half marker hunt")
print("=" * 70)
s = requests.Session()
s.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
lst = s.get(
    f"{config.API_BASE_URL}/service-api/LiveFeed/Get1x2_VZip"
    f"?sports={config.SPORTS_ID}&count=200&lng=en&gr=666&mode=4"
    f"&country={config.COUNTRY_ID}&partner={config.PARTNER_ID}"
    f"&getEmpty=true&virtualSports=true&noFilterBlockEvent=true",
    timeout=12,
).json()
now = int(time.time())
ents = [e for e in lst.get('Value', []) if 'FC 26' in e.get('L', '')]
pre = [e for e in ents if (e.get('SC') or {}).get('I', '') in ('Pre-match bets', 'Pre-game betting', '')]
live = [e for e in ents if e not in pre]
print(f"  feed FC26 entries: {len(ents)}  pre-match: {len(pre)}  other: {len(live)}")

for e in (live[:1] or ents[:1]):
    mid = e['I']
    print(f"\n  list entry keys: {sorted(e.keys())}")
    sc = e.get('SC', {})
    print(f"  SC keys: {sorted(sc.keys())}")
    print(f"  SC.S (scheduler) = {json.dumps(sc.get('S'))[:300]}")
    d = s.get(
        f"{config.API_BASE_URL}/service-api/LiveFeed/GetGameZip"
        f"?id={mid}&lng=en&cfview=0&isSubGames=true&GroupEvents=true"
        f"&allEventsGroupSubGames=true&countevents=250&partner={config.PARTNER_ID}",
        timeout=12,
    ).json()
    v = d.get('Value', {})
    print(f"\n  detail top-level keys: {sorted(v.keys())}")
    dsc = v.get('SC', {})
    print(f"  detail SC keys: {sorted(dsc.keys())}")
    print(f"  detail SC.TS = {dsc.get('TS')}  SC.I = {dsc.get('I')}")
    print(f"  HMH present? {'HMH' in v}  value={v.get('HMH')}")
    for k in sorted(v.keys()):
        if 'H' in k.upper() and not k.startswith('GE'):
            print(f"    {k} = {json.dumps(v[k])[:120]}")
    print(f"  detail SC.S = {json.dumps(dsc.get('S'))[:300]}")
    print(f"  detail SC.FS = {json.dumps(dsc.get('FS'))[:200]}")

print("\n  pre-match entries: does any carry SC.S iteration?")
cnt = Counter()
for e in pre:
    sched = (e.get('SC') or {}).get('S')
    cnt['has_SC_S' if sched else 'no_SC_S'] += 1
print(f"  {dict(cnt)}")
