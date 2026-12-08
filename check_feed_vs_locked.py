"""
Compare what's in the live feed right now against our locked pairs.
Show which locked pairs will appear and when.
"""
import os, psycopg2, psycopg2.extras, time, datetime, requests
from collections import defaultdict

with open('.env') as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            k, v = line.split('=', 1)
            os.environ.setdefault(k.strip(), v.strip())

import config
from locked_engine import LockedPairCache

now = int(time.time())
cache = LockedPairCache()
cache.rebuild()
locked = cache.stats()
print(f"Locked pairs loaded: {len(locked)}\n")

# Build a set of (norm_league, t1_id, t2_id) for fast lookup
locked_keys = set(locked.keys())

# Fetch ALL pre-match from feed (not just FC26)
session = requests.Session()
session.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
url = (
    f"{config.API_BASE_URL}/service-api/LiveFeed/Get1x2_VZip"
    f"?sports={config.SPORTS_ID}&count=200&lng=en&gr=666&mode=4"
    f"&country={config.COUNTRY_ID}&partner={config.PARTNER_ID}"
    f"&getEmpty=true&virtualSports=true&noFilterBlockEvent=true"
)
data = session.get(url, timeout=10).json()
entries = data.get('Value', [])

def norm(lg):
    return lg.replace('FC 26.', '').replace(' Championship', '').strip()

# Check all pre-match FC26 entries against locked pairs
print("ALL PRE-MATCH FC26 ENTRIES vs LOCKED PAIRS:")
print("=" * 60)
found = 0
for e in sorted(entries, key=lambda x: x.get('S', 0)):
    league = e.get('L', '')
    if 'FC 26' not in league: continue
    if any(t in league for t in config.EXCLUDED_LEAGUE_TERMS): continue
    t1_id = e.get('O1I', 0); t2_id = e.get('O2I', 0)
    if t1_id == t2_id: continue
    kick = e.get('S', 0)
    secs = kick - now
    if secs < 0: continue  # already started
    sc = e.get('SC', {})
    status = sc.get('I') or sc.get('CPS', '')
    if status not in ('Pre-match bets', 'Pre-game betting', ''): continue

    lg = norm(league)
    key = (lg, t1_id, t2_id)
    info = locked.get(key)
    dt = datetime.datetime.fromtimestamp(kick).strftime('%H:%M')
    t1 = e.get('O1', '?'); t2 = e.get('O2', '?')

    if info:
        found += 1
        print(f"  🔒 LOCKED [{lg}] {t1} vs {t2}")
        print(f"     kicks in {secs//60}m at {dt}  ({len(info['dims'])} dims)")
    else:
        print(f"  ❌ not locked [{lg}] {t1} vs {t2}  kicks in {secs//60}m  t1={t1_id} t2={t2_id}")

print(f"\nLocked pairs in current feed: {found}")

# Now show: which locked pairs WILL appear in future iterations?
# Check the DB for upcoming matches that match locked pairs
print()
print("=" * 60)
print("LOCKED PAIRS IN CURRENT ITERATION (all statuses):")
print("=" * 60)

db = psycopg2.connect(os.environ['DATABASE_URL'], connect_timeout=10)
db.autocommit = True
cur = db.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

cur.execute("""
SELECT m.league, m.iteration, m.team1_id, m.team2_id,
       m.team1_name, m.team2_name, m.kickoff_time,
       m.status, m.result, m.team1_score, m.team2_score
FROM matches m
WHERE m.team1_id != m.team2_id
  AND m.league NOT LIKE '%Italy%'
  AND m.league NOT LIKE '%Simulation%'
  AND m.iteration = (
      SELECT MAX(m2.iteration) FROM matches m2 WHERE m2.league = m.league
  )
ORDER BY m.kickoff_time
""")

hits_cur = []
for r in cur.fetchall():
    key = (norm(r['league']), r['team1_id'], r['team2_id'])
    info = locked.get(key)
    if info:
        hits_cur.append((r, info))

print(f"\n{len(hits_cur)} locked pairs in current iteration:")
finished = sum(1 for r,_ in hits_cur if r['status']==1)
live     = sum(1 for r,_ in hits_cur if r['status']==0 and r['kickoff_time'] < now)
upcoming = sum(1 for r,_ in hits_cur if r['status']==0 and r['kickoff_time'] >= now)
print(f"  Finished: {finished}  Live now: {live}  Upcoming (in DB): {upcoming}\n")

for r, info in sorted(hits_cur, key=lambda x: x[0]['kickoff_time']):
    kick = r['kickoff_time']
    secs = kick - now
    dt   = datetime.datetime.fromtimestamp(kick).strftime('%H:%M')
    lg   = norm(r['league'])
    t1   = r['team1_name']; t2 = r['team2_name']
    ndims = len(info['dims'])

    if r['status'] == 1:
        state = f"DONE {r['team1_score']}-{r['team2_score']}"
    elif secs < 0:
        state = f"LIVE {abs(secs)//60}m elapsed"
    else:
        state = f"in {secs//60}m at {dt}"

    print(f"  [{lg}] {t1} vs {t2}  ({ndims} dims)  {state}")

cur.close()
db.close()
