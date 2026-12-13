"""
Verifies the collector's capture path without writing to the database.

The production collector runs on Railway, so a second writer would double-record
goals. Instead a stub DB captures what the real code would have written, against
live payloads from the operator.

Run:  python _audit/collector_unit.py
"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2

import config
import collector as col
import pricing
from database import place_missing_goals


class StubDB:
    """Records writes instead of performing them."""

    def __init__(self, row):
        self.row = row
        self.goals = []
        self.upserts = []
        self.backfills = []
        self.finished = []
        self.syncs = []
        self.snaps = []
        self.touches = 0
        self.reactivated = []

    def get_match(self, match_id):
        return self.row

    def upsert_match(self, record):
        self.upserts.append(record)
        return True

    def sync_live_state(self, match_id, t1, t2, minute, elapsed, vi=None,
                        source="detail", extra=None, half=None):
        """Replay the real writer's arithmetic over a synthetic log, so the
        assertions below test what would land in goal_data."""
        self.syncs.append(dict(match_id=match_id, t1=t1, t2=t2, minute=minute,
                               elapsed=elapsed, vi=vi, source=source))
        log = [{"T": 1, "M": 1, "S": 60, "H": 1}] * int(self.row.get("team1_score") or 0) + \
              [{"T": 2, "M": 2, "S": 120, "H": 1}] * int(self.row.get("team2_score") or 0)
        fresh = place_missing_goals(log, t1, t2, minute, elapsed,
                                    source=source, extra=extra, half=half)
        self.goals.extend(fresh)
        return len(fresh)

    def record_goal(self, match_id, goal):
        self.goals.append(goal)
        return True

    def backfill_odds(self, match_id, odds):
        self.backfills.append(odds)
        return True

    def update_odd_locks(self, match_id, count):
        return True

    def finish_match(self, match_id, t1, t2, elapsed):
        self.finished.append((match_id, t1, t2, elapsed))
        return True

    def touch(self, match_id):
        self.touches += 1
        return True

    def database_size(self):
        return 0

    def record_snapshot(self, match_id, grid, **kw):
        self.snaps.append((match_id, len(grid), kw.get("live"), kw.get("minute"),
                           kw.get("score1"), kw.get("score2")))
        return True

    def reactivate(self, match_id):
        self.reactivated.append(match_id)
        return True


def poll(match_id, row):
    """One real poll against a stub DB -> (monitor, stub)."""
    db = StubDB(row)
    m = col.MatchMonitor(match_id, db, threading.Event())
    m._schedule = lambda: None      # a test harness starts no timer chain
    m._poll_once()
    return m, db


def phase(entry):
    """Which bucket a feed entry falls in, using the collector's own reader."""
    st = col.read_status(entry.get("SC") or {})
    if st in col.PREMATCH_STATUSES:
        return "pre"
    if st in col.FINISHED_STATUSES:
        return "fin"
    if st in col.LIVE_STATUSES:
        return "live"
    return "stateless"


def stored(s1, s2, names=("<home>", "<away>"), status=0):
    """
    A row deliberately one goal behind the API's scoreline. The missing goal
    has to be placed on a side that actually scored: 0-1 stored as 0-1 is no
    delta at all, and the assertion then fires on a fixture the harness never
    disturbed.
    """
    if s1:
        s1 -= 1
    elif s2:
        s2 -= 1
    return {"team1_score": s1, "team2_score": s2,
            "team1_name": names[0], "team2_name": names[1],
            "odds_home": 2.0, "status": status}


feed = col.api_get(col.url_list()) or {}
entries = [e for e in feed.get("Value", [])
           if config.is_collectable(e.get("L", "")) and "FC 26" in e.get("L", "")]
by_phase = {}
for e in entries:
    by_phase.setdefault(phase(e), []).append(e)
live = by_phase.get("live", [])
pre = by_phase.get("pre", [])
fin = by_phase.get("fin", [])

print("=" * 72)
print("A. goal delta stores team, minute, exact second, period and live price")
print("=" * 72)
print("  feed entries by phase:",
      {k: len(v) for k, v in sorted(by_phase.items())})

tested = 0
for entry in live:
    mid = entry["I"]
    detail = (col.api_get(col.url_detail(mid)) or {}).get("Value", {})
    sc = detail.get("SC", {}) or {}
    fs = sc.get("FS", {}) or {}
    s1, s2 = fs.get("S1") or 0, fs.get("S2") or 0
    if s1 + s2 == 0:
        continue

    m, db = poll(mid, stored(s1, s2, (entry.get("O1"), entry.get("O2"))))
    snap = pricing.live_1x2(detail.get("GE", []) or [])
    print(f"  [{mid}] {entry.get('O1')} {s1}-{s2} {entry.get('O2')} "
          f"| SC.I={sc.get('I')!r} CPS={sc.get('CPS')!r} CP={sc.get('CP')} "
          f"TS={sc.get('TS')} | 1X2 market present={bool(snap)}")
    for g in db.goals:
        print(f"     recorded goal {g}")
    assert db.goals, "a score delta produced no goal record"
    for g in db.goals:
        assert g.get("T") in (1, 2), g
        assert isinstance(g.get("S"), int) and g["S"] > 0, \
            f"exact game-second missing: {g}"
        assert 0 < g["M"] <= 90, g
        assert g.get("H") == (sc.get("CP") or
                              (1 if (sc.get("TS") or 0) <= config.HALF_LENGTH_SECS
                               else 2)), \
            f"period {g.get('H')} ignores CP={sc.get('CP')}"
        # A goal suspends the market, so the snapshot is usually the suspended
        # quote — the old code filtered those out and stored goals priceless.
        if snap:
            assert all(k in g for k in ("lh", "ld", "la", "suspended")), \
                f"goal snapshot lost the live 1X2: {g}"
    assert db.touches == 1, "a poll must heartbeat the row so staleness is real"
    assert db.syncs and db.syncs[-1]["source"] == "detail", \
        "the goal delta goes through the reconciling writer, not a blind append"
    print(f"     sync -> {db.syncs[-1]}")
    if detail.get("VI"):
        assert db.syncs[-1]["vi"] == detail["VI"], "the feed's fixture index was dropped"
    tested += 1
    if tested >= 3:
        break
print(f"  checked {tested} live matches" if tested else
      "  no live FC 26 match with a goal on the board right now")

print()
print("=" * 72)
print("B. half follows SC.CP when it exists and the clock when it does not")
print("=" * 72)
seen = set()
for entry in live:
    mid = entry["I"]
    detail = (col.api_get(col.url_detail(mid)) or {}).get("Value", {})
    sc = detail.get("SC", {}) or {}
    fs = sc.get("FS", {}) or {}
    s1, s2 = fs.get("S1") or 0, fs.get("S2") or 0
    if s1 + s2 == 0:
        continue
    _, db = poll(mid, stored(s1, s2))
    for g in db.goals:
        seen.add((sc.get("CP"), sc.get("TS"), g["H"]))
print(f"  (SC.CP, SC.TS, stored half) seen: {sorted(seen, key=str)}")
for cp, ts, h in seen:
    assert h == (cp or (1 if (ts or 0) <= config.HALF_LENGTH_SECS else 2)), \
        f"stored period {h} ignores CP={cp} TS={ts}"
if not seen:
    print("  nothing live with goals — exercised whenever a match is in play")

print()
print("=" * 72)
print("C. odds back-fill happens pre-match and is refused in play")
print("=" * 72)
wait_limit = config.MAX_PREMATCH_WAIT_MINUTES * 60
near = [e for e in pre
        if (e.get("SC") or {}).get("TS") is not None
        and (e.get("SC") or {}).get("TS") <= wait_limit]
print(f"  pre-match fixtures kicking off within {wait_limit // 60}m: {len(near)}")
for entry in near[:4]:
    mid = entry["I"]
    _, db = poll(mid, {**stored(0, 0), "odds_home": None})
    print(f"  [{mid}] {entry.get('O1')} vs {entry.get('O2')} "
          f"status={col.read_status(entry.get('SC') or {})!r} "
          f"back-filled={bool(db.backfills)}")
    assert db.backfills, "an unpriced pre-match fixture should be priced from the feed"
for entry in live[:4]:
    mid = entry["I"]
    _, db = poll(mid, {**stored(0, 0), "odds_home": None})
    assert not db.backfills, "in-play prices must not fill the pre-match columns"
print(f"  {len(live[:4])} in-play fixtures checked — none wrote into the "
      f"pre-match odds columns")

print()
print("=" * 72)
print("D. a terminal frame finishes the row with the API's score")
print("=" * 72)
print(f"  finished-but-still-listed matches: {len(fin)}")
for entry in fin[:3]:
    mid = entry["I"]
    detail = (col.api_get(col.url_detail(mid)) or {}).get("Value", {})
    fs = (detail.get("SC") or {}).get("FS") or {}
    _, db = poll(mid, stored(fs.get("S1") or 0, fs.get("S2") or 0))
    print(f"  [{mid}] status={col.read_status(detail.get('SC') or {})!r} "
          f"feed score={fs.get('S1')}-{fs.get('S2')} finish_match -> {db.finished}")
    assert db.finished, "a terminal frame must close the row"

print()
print("=" * 72)
print("E. a fixture with no feed state is dropped, not crashed on")
print("=" * 72)
# The rows that stranded for days answered with an empty SC shell in which
# SC.TS is null. Comparing null against the half-length used to raise, so the
# poll never reached the finish check and the row stayed open forever.
print(f"  stateless entries on the list right now: "
      f"{len(by_phase.get('stateless', []))}")
budget = config.STATELESS_MAX_SECS
print(f"  a monitor now tolerates {budget}s of empty frames, not "
      f"{int(budget / config.POLL_INTERVAL)} polls in a row")
conn = psycopg2.connect(config.DATABASE_URL, connect_timeout=10)
cur = conn.cursor()
cur.execute("SELECT id FROM matches WHERE status = 3 "
            "ORDER BY last_updated DESC LIMIT 3")
void_ids = [r[0] for r in cur.fetchall()]
cur.close()
conn.close()
print(f"  probing {len(void_ids)} rows already marked unresolved")
for mid in void_ids:
    m, db = poll(mid, stored(0, 0, status=3))
    detail = (col.api_get(col.url_detail(mid)) or {}).get("Value", {}) or {}
    sc = detail.get("SC") or {}
    print(f"  [{mid}] SC={ {k: sc.get(k) for k in ('I', 'CPS', 'TS', 'CP')} } "
          f"stateless_polls={m._stateless} writes={len(db.upserts) + len(db.goals)} "
          f"reactivated={db.reactivated}")
    assert not db.upserts and not db.goals, \
        "a stateless payload must not write a match or a goal"
    assert db.reactivated == [], \
        "a row with no feed state must not be pulled back into collection"
    assert m._stateless == 1, "one stateless poll should count as one"

    # Sixty seconds of empty frames used to be enough to abandon a fixture,
    # which is how a monitor ended up first seeing a score several goals higher.
    for _ in range(30):
        m._poll_once()
    print(f"  [{mid}] after 31 empty polls ({budget}s budget not spent): "
          f"gave_up={m.gave_up} writes={len(db.upserts) + len(db.goals)}")
    assert not m.gave_up, \
        f"a {budget}s wall-clock budget, not a poll count, decides when to quit"

    # Once the budget really is spent the monitor stops, so the row is left for
    # the reconciler instead of being polled at POLL_INTERVAL forever.
    m._stateless_since = time.time() - budget
    m._poll_once()
    print(f"  [{mid}] after the {budget}s budget: "
          f"gave_up={m.gave_up} writes={len(db.upserts) + len(db.goals)}")
    assert m.gave_up, "a fixture the feed dropped must eventually be given up on"

print()
print("=" * 72)
print("F. read_status covers both field layouts the feed uses")
print("=" * 72)
for sc, want in [
    ({"I": "Pre-game betting", "CPS": ""}, "Pre-game betting"),
    ({"I": "", "CPS": "1st half"}, "1st half"),
    ({"I": "", "CPS": "2nd half"}, "2nd half"),
    ({"I": "Half time"}, "Half time"),
    ({"I": "Match finished", "CPS": "Game finished"}, "Match finished"),
    ({"I": None, "CPS": None}, ""),
    ({}, ""),
]:
    got = col.read_status(sc)
    assert got == want, f"{sc} -> {got!r}, expected {want!r}"
    print(f"  {sc} -> {got!r}")
assert col.has_no_state({"I": "", "CPS": "", "TS": None}, {})
assert not col.has_no_state({"I": "", "CPS": "1st half", "TS": 1200}, {"S1": 1})
assert not col.has_no_state({"I": "Pre-game betting", "TS": 300}, {})
print("  has_no_state() separates a dropped fixture from a quiet one")

print()
print("=" * 72)
print("G. the games list carries the clock, the score and VI for the whole board")
print("=" * 72)
# The board frame is one request per SCAN_INTERVAL and never drops a fixture, so
# it is the writer that survives a throttled detail poll. VI — the feed's own
# fixture counter — only appears here while a match is live.
with_vi = [e for e in live if e.get("VI")]
print(f"  live entries: {len(live)}   carrying VI: {len(with_vi)}")
for e in live[:6]:
    print(f"  [{e.get('I')}] VI={e.get('VI')} FS={(e.get('SC') or {}).get('FS')} "
          f"TS={(e.get('SC') or {}).get('TS')} CP={(e.get('SC') or {}).get('CP')}")

eng = col.Engine.__new__(col.Engine)
eng.db = StubDB({"team1_score": 0, "team2_score": 0, "kickoff_time": 0})
eng._board = {}
harv = 0
for e in live[:8]:
    sc = e.get("SC") or {}
    fs = sc.get("FS") or {}
    if not fs:
        continue
    before = len(eng.db.syncs)
    eng._harvest(e, sc, col.read_status(sc), sc.get("TS") or 0)
    assert len(eng.db.syncs) == before + 1, "a live board frame must reach the writer"
    s = eng.db.syncs[-1]
    assert s["source"] == "list" and s["vi"] == e.get("VI"), s
    ts = sc.get("TS") or 0
    assert s["minute"] == (min(ts // 60, 90) if ts else 0), f"minute {s} from TS {ts}"
    assert s["t1"] == int(fs.get("S1") or 0) and s["t2"] == int(fs.get("S2") or 0), s
    n = len(eng.db.syncs)
    eng._harvest(e, sc, col.read_status(sc), ts)      # next scan, same frame
    assert len(eng.db.syncs) == n, "an unchanged frame must not query the database"
    harv += 1
print(f"  {harv} board frames healed through _harvest; repeats were served from cache")

print()
print("ALL CAPTURE ASSERTIONS PASSED")
