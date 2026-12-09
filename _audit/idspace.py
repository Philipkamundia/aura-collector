"""Is the cache miss an ID-space mismatch, or are these fixtures genuinely not locked?"""
import os, sys, time, collections
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras, requests
import config
from locked_engine import LockedPairCache, feed_url, norm

cache = LockedPairCache(); cache.rebuild()
locked = cache.stats()
locked_fix = {k for k in locked}

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur.execute("""
    SELECT league, team1_id, team2_id, max(iteration) mx FROM matches
    WHERE status=1 AND team1_id != team2_id AND league LIKE 'FC 26.%%'
      AND league NOT LIKE '%%Italy%%'
    GROUP BY 1,2,3
""")
known = {(norm(r['league']), r['team1_id'], r['team2_id']): r['mx'] for r in cur.fetchall()}
print(f"locked fixtures: {len(locked_fix)}   fixtures ever seen in DB: {len(known)}")

s = requests.Session()
s.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
entries = s.get(feed_url(), timeout=15).json().get("Value", [])
now = int(time.time())

n_fc = n_prematch = in_known = in_locked = 0
unknown_examples = []
iters_now = {}
for lg in {k[0] for k in known}:
    iters_now[lg] = max(v for k, v in known.items() if k[0] == lg)

for e in entries:
    lg = e.get("L", "")
    if "FC 26" not in lg or any(t in lg for t in config.EXCLUDED_LEAGUE_TERMS):
        continue
    n_fc += 1
    sc = e.get("SC", {})
    status = sc.get("I") or sc.get("CPS", "")
    if status not in ("Pre-match bets", "Pre-game betting", ""):
        continue
    t1, t2 = e.get("O1I", 0), e.get("O2I", 0)
    kick = e.get("S", 0)
    if not t1 or t1 == t2:
        continue
    n_prematch += 1
    key = (norm(lg), t1, t2)
    if key in known:
        in_known += 1
        if key in locked_fix:
            in_locked += 1
    elif len(unknown_examples) < 12:
        unknown_examples.append((norm(lg), e.get("O1"), e.get("O2"), t1, t2, kick - now))

print(f"\nFC26 entries: {n_fc}   pre-match: {n_prematch}")
print(f"  pre-match fixtures already in DB : {in_known}")
print(f"  pre-match fixtures that are LOCKED: {in_locked}")
print(f"\nunknown-to-DB pre-match fixtures (first 12):")
for u in unknown_examples:
    print(f"   {u[0]:12s} {u[1][:18]:18s} v {u[2][:18]:18s} ids=({u[3]},{u[4]}) t-{u[5]}s")

# does the feed expose iteration for these pre-match entries at all?
print("\n--- SC.S availability on pre-match feed entries ---")
have = 0
for e in entries:
    lg = e.get("L", "")
    if "FC 26" not in lg:
        continue
    sc = e.get("SC", {})
    st = sc.get("I") or sc.get("CPS", "")
    if st not in ("Pre-match bets", "Pre-game betting", ""):
        continue
    sched = sc.get("S", [])
    it = None
    for item in sched if isinstance(sched, list) else []:
        if item.get("Key") == "iteration":
            it = item.get("Value")
    if it is not None:
        have += 1
print(f"  pre-match entries carrying SC.S iteration: {have}")

# what iteration WOULD they be, by cycle arithmetic?
print("\n--- next iteration per league (max+1) and its expected fixtures ---")
cur.execute("""
    SELECT league, max(iteration) mx, count(*) FILTER (WHERE iteration=(SELECT max(iteration) FROM matches m2 WHERE m2.league=matches.league)) n_last
    FROM matches WHERE status=1 AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
    GROUP BY league ORDER BY league
""")
for r in cur.fetchall():
    lg = norm(r['league'])
    print(f"  {lg:22s} current={r['mx']:3d} ({r['n_last']} done) -> next={r['mx']+1}")
cur.close(); conn.close()
