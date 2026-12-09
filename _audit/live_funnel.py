"""Replay locked_engine._scan's filter chain against the live feed."""
import os, sys, time, collections
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
import config
from locked_engine import LockedPairCache, feed_url, norm

import requests
s = requests.Session()
s.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})
r = s.get(feed_url(), timeout=15)
print("HTTP", r.status_code, "bytes", len(r.content))
data = r.json()
entries = data.get("Value", [])
print("feed entries:", len(entries))

cache = LockedPairCache()
cache.rebuild()
locked = cache.stats()
print("locked pairs in cache:", len(locked))

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
dbc = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

now = int(time.time())
stage = collections.Counter()
detail = []
for e in entries:
    mid = e.get("I")
    lg = e.get("L", "")
    if not mid:
        stage["no id"] += 1; continue
    if "FC 26" not in lg:
        stage["not FC 26"] += 1; continue
    if any(t in lg for t in config.EXCLUDED_LEAGUE_TERMS):
        stage["excluded fmt"] += 1; continue
    sc = e.get("SC", {})
    status = sc.get("I") or sc.get("CPS", "")
    kick = e.get("S", 0)
    t1, t2 = e.get("O1I", 0), e.get("O2I", 0)
    if not kick or t1 == t2:
        stage["no kickoff/same team"] += 1; continue
    secs = kick - now
    if secs < -60 or secs > 7200:
        stage[f"outside window (secs={secs})"] += 1
        stage["outside window"] += 1; continue
    if status not in ("Pre-match bets", "Pre-game betting", ""):
        stage["not prematch"] += 1
        if cache.get(lg, t1, t2):
            detail.append(("NOTPREMATCH", lg, e.get("O1"), e.get("O2"), status, secs, mid))
        continue
    info = cache.get(lg, t1, t2)
    if not info:
        stage["prematch but not locked"] += 1; continue
    stage["LOCKED PREMATCH HIT"] += 1
    dbc.execute("SELECT iteration, status FROM matches WHERE id=%s", (mid,))
    row = dbc.fetchone()
    db_iter = row["iteration"] if row else "NO ROW"
    dbc.execute("SELECT count(*) n FROM aura_predictions WHERE match_id=%s", (mid,))
    npred = dbc.fetchone()["n"]
    will_alert = secs <= config.ALERT_BEFORE_KICKOFF_SECS
    detail.append(("HIT", lg, e.get("O1"), e.get("O2"), status, secs, mid,
                   f"db_iter={db_iter}", f"preds={npred}",
                   f"ALERT_NOW" if will_alert else f"track (>{config.ALERT_BEFORE_KICKOFF_SECS}s)"))

print("\n--- filter funnel ---")
for k, v in stage.most_common():
    print(f"  {k:34s} {v}")

print("\n--- locked-pitch detail ---")
for d in detail:
    print("  ", d)
if not detail:
    print("   (no locked pair present in the current feed window at all)")

# what does a locked pair's iteration actually look like vs the upcoming one?
print("\n--- iteration coverage for locked pairs ---")
dbc.execute("""
    SELECT league, max(iteration) mx, count(distinct iteration) nit
    FROM matches WHERE status=1 AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
    GROUP BY league ORDER BY league
""")
for r2 in dbc.fetchall():
    print("  ", dict(r2))
dbc.execute("""
    SELECT count(*) n FROM matches WHERE iteration=0 AND league LIKE 'FC 26.%%'
""")
print("   FC26 rows with iteration=0:", dbc.fetchone()["n"])
dbc.execute("""
    SELECT count(*) n FROM matches WHERE league LIKE 'FC 26.%%'
      AND status=0 AND kickoff_time > %s
""", (now,))
print("   upcoming (status=0, future kickoff) rows in DB:", dbc.fetchone()["n"])
dbc.execute("""
    SELECT count(*) n FROM matches m WHERE m.status=0 AND m.league LIKE 'FC 26.%%'
      AND m.kickoff_time BETWEEN %s AND %s
""", (now, now + 7200))
print("   upcoming within the 2h alert horizon:", dbc.fetchone()["n"])
dbc.close(); conn.close()
