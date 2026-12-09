"""What status strings does GetGameZip actually return, per game phase?

collector.py:313 finishes a row on `status == "Match finished"` where
status = SC.I only. The list scan (collector.py:412) is read as
`SC.I or SC.CPS`. If the detail endpoint moves the phase into CPS once
kickoff happens, no live row is ever marked finished — exactly the
abandoned-live rows the reporter complains about.
"""
import collections
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
import psycopg2.extras

import config
import collector

conn = psycopg2.connect(config.DATABASE_URL, connect_timeout=10)
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)


def probe(mid):
    det = collector.api_get(collector.url_detail(mid)) or {}
    g = det.get("Value", {}) or {}
    sc = g.get("SC", {}) or {}
    fs = sc.get("FS", {}) or {}
    return {
        "id": mid,
        "I": sc.get("I"),
        "CPS": sc.get("CPS"),
        "TS": sc.get("TS"),
        "CP": sc.get("CP"),
        "S1": fs.get("S1"),
        "S2": fs.get("S2"),
        "full_SC_keys": sorted(sc.keys()),
    }


seen = collections.Counter()
samples = {}

data = collector.api_get(collector.url_list()) or {}
entries = [e for e in (data.get("Value") or [])
           if collector._league_ok(e.get("L", ""))]
print(f"feed entries (analysable leagues): {len(entries)}")

# Feed list says how each row is presented there; detail says what the
# monitor's own code path sees.
feed_keys = collections.Counter()
for e in entries:
    sc = (e.get("SC") or {})
    feed_keys[(repr(sc.get("I")), repr(sc.get("CPS")))] += 1

for e in entries:
    p = probe(e.get("I"))
    k = (repr(p["I"]), repr(p["CPS"]))
    seen[k] += 1
    samples.setdefault(k, p)

print("\nLIST endpoint SC.I / SC.CPS:")
for k, n in feed_keys.most_common():
    print(f"  {k} -> {n}")

print("\nDETAIL endpoint SC.I / SC.CPS (same matches):")
for k, n in seen.most_common():
    print(f"  {k} -> {n}")

print("\nrepresentative detail payloads:")
for k, p in samples.items():
    print(f"  {k}: {json.dumps({x: p[x] for x in ('id', 'TS', 'CP', 'S1', 'S2')})}")

# Rows the collector believes are finished, plus live rows it abandoned.
cur.execute("""
    SELECT id, team1_name, team2_name, status, last_updated,
           EXTRACT(EPOCH FROM (NOW() - last_updated))::int AS age,
           team1_score, team2_score
    FROM matches
    WHERE league NOT LIKE '%%Italy%%' AND league NOT LIKE '%%Simulation%%'
    ORDER BY (status = 0) DESC, last_updated DESC NULLS LAST
    LIMIT 12
""")
print("\nstored rows -> detail view (status 0 = collector thinks live):")
for r in cur.fetchall():
    p = probe(r["id"])
    print(f"  {r['id']} {r['team1_name']} {r['team1_score']}-"
          f"{r['team2_score']} {r['team2_name']} | db_status={r['status']} "
          f"age={r['age']}s | detail I={p['I']!r} CPS={p['CPS']!r} "
          f"TS={p['TS']} CP={p['CP']}")

if samples:
    any_p = list(samples.values())[0]
    print("\nSC keys on a detail payload:", any_p["full_SC_keys"])

cur.close()
conn.close()
