"""
Offline proof for the capture fix — no network, no database writes.

Three things had to change and each is tested against the real functions:

  A. database.place_missing_goals — a frame that is N goals ahead must spread
     those N goals over the clock instead of stamping all of them at the poll
     that noticed, and a frame that is not ahead must add nothing at all
     (idempotence, because the games-list harvester and the detail monitor now
     both call it for the same fixture).

  B. MatchMonitor's stateless gate — twelve empty polls is sixty seconds, which
     is what abandoned fixtures mid-match and turned bursts into one timestamp.
     The gate is a wall-clock budget now, and it must not fire before kickoff.

  C. Engine._harvest — the board frame carries the score, the clock and VI for
     every fixture in one request, so it heals rows the monitor missed, without
     creating rows and without re-querying the database every five seconds.

Run:  python _audit/capture_fix_test.py
"""
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import config
import collector as col
from database import place_missing_goals

FAILS = []


def check(cond, msg):
    print(("  ok   " if cond else "  FAIL ") + msg)
    if not cond:
        FAILS.append(msg)


print("=" * 72)
print("A. place_missing_goals — burst spreading, interleave, idempotence")
print("=" * 72)

# A monitor that only looks again after a 1-2 burst lands. Frame at 66' / 3960s,
# last stored goal at 40' / 2400s.
log = [{"T": 1, "M": 40, "S": 2400, "H": 1}, {"T": 2, "M": 44, "S": 2640, "H": 1}]
got = place_missing_goals(log, 2, 2, 66, 3960, source="detail")
print(f"  2-2 from a log holding 1-1 at 66': {got}")
check(len(got) == 2, "a 2-goal delta stores 2 entries (the old code stored 1)")
check(sorted(g["T"] for g in got) == [1, 2], "the burst interleaves sides, not 2 for one team")
check(all(g["M"] > 44 and g["M"] <= 66 for g in got), "spread goals land after the last one and not at once")
check(got[0]["M"] != got[-1]["M"], "the burst is not stamped at a single clock")
check(all(g.get("est") == 1 for g in got), "inferred timing is tagged est=1")
check(all(g["H"] == (1 if g["M"] <= 45 else 2) for g in got), "period follows the spread minute")
check(all(g["src"] == "detail" for g in got), "the writer of each entry is recorded")

one = place_missing_goals(log, 2, 1, 66, 3960, source="list", half=2)
print(f"  single goal: {one}")
check(len(one) == 1 and one[0]["M"] == 66 and one[0]["S"] == 3960,
      "one missing goal keeps the frame's exact clock")
check("est" not in one[0], "an observed goal is not tagged est")
check(one[0]["H"] == 2, "SC.CP wins for the goal the frame actually saw")

priced = place_missing_goals([], 1, 0, 12, 720, extra={"lh": 2.1, "ld": 3.4, "la": 3.9})
check(priced[0]["lh"] == 2.1 and priced[0]["la"] == 3.9, "the live 1X2 snapshot rides along")

check(place_missing_goals([{"T": 1, "M": 10, "S": 600, "H": 1}], 1, 0, 30, 1800) == [],
      "a frame level with the log adds nothing — the two writers cannot double count")
check(place_missing_goals(log, 1, 1, 50, 3000) == [],
      "reconciled -> no write (idempotence)")
check(place_missing_goals(log, 1, 0, 50, 3000) == [],
      "a frame *behind* the log invents no negative goals")
check(place_missing_goals([], 0, 0, 0, 0) == [],
      "a 0-0 frame writes nothing")

big = place_missing_goals([], 4, 3, 90, 5400)
check(sum(g["T"] == 1 for g in big) == 4 and sum(g["T"] == 2 for g in big) == 3,
      "the burst keeps the frame's split, whoever actually scored in which order")
runs = max(len(list(grp)) for _, grp in __import__("itertools").groupby(g["T"] for g in big))
check(runs <= 2, f"no team is credited with a run it may not have had: {[g['T'] for g in big]}")
check(len(big) == 7, "every goal of a 4-3 burst is recorded, not just the first")
ms = [g["M"] for g in big]
check(ms == sorted(ms), f"the spread is in match order: {ms}")
check(all(0 < g["S"] <= 5400 for g in big), "spread seconds stay inside the frame's clock")

print()
print("=" * 72)
print("B. the stateless gate — a quiet feed must not abandon a live fixture")
print("=" * 72)


class FakeDB:
    def __init__(self, row):
        self.row = row
        self.syncs = []
        self.upserts = []
        self.touches = 0

    def get_match(self, mid):
        return self.row

    def is_finished(self, mid):
        return False

    def sync_live_state(self, mid, t1, t2, minute, elapsed, vi=None,
                        source="detail", extra=None, half=None):
        self.syncs.append(dict(match_id=mid, t1=t1, t2=t2, minute=minute,
                               elapsed=elapsed, vi=vi, source=source, half=half))
        return 0

    def upsert_match(self, record):
        self.upserts.append(record)
        return True

    def update_odd_locks(self, *a):
        return True

    def backfill_odds(self, *a):
        return True

    def touch(self, mid):
        self.touches += 1
        return True

    def reactivate(self, mid):
        return True

    def finish_match(self, *a):
        return True


EMPTY_DETAIL = {"Value": {"SC": {"I": "", "CPS": "", "TS": None, "CP": None, "FS": {}},
                          "GE": []}}


def monitor_with(row):
    db = FakeDB(row)
    m = col.MatchMonitor(779000000, db, threading.Event())
    m._schedule = lambda: None
    return m, db


real_api_get = col.api_get
col.api_get = lambda url, *a, **k: dict(EMPTY_DETAIL)

past_ko = {"kickoff_time": int(time.time()) - 600, "team1_score": 0,
           "team2_score": 0, "team1_name": "H", "team2_name": "A", "status": 0}
future_ko = dict(past_ko, kickoff_time=int(time.time()) + 1200)

m, db = monitor_with(past_ko)
for _ in range(40):                      # 40 empty polls — the old gate fired at 12
    m._poll_once()
check(m.gave_up is False,
      f"40 empty frames past kickoff no longer drop the monitor (old limit was {12})")
check(m._stateless == 40, f"the poll counter still tracks for the log: {m._stateless}")

budget = config.STATELESS_MAX_SECS
m._stateless_since = time.time() - budget
m._poll_once()
check(m.gave_up is True,
      f"a fixture silent for the whole {budget}s budget past kickoff is released")
check(not db.upserts and not db.syncs, "a stateless payload writes no match and no goal")

m2, _ = monitor_with(future_ko)
m2._stateless_since = time.time() - budget - 1
for _ in range(20):
    m2._poll_once()
check(m2.gave_up is False, "a fixture that has not kicked off yet is never given up on")

col.api_get = real_api_get

print()
print("=" * 72)
print("C. Engine._harvest — the board frame heals rows without hammering the db")
print("=" * 72)


def entry(i, s1, s2, ts, vi=None, cp=1, status="1st half"):
    return {"I": i, "L": "FC 24. Brazil Serie A", "VI": vi,
            "SC": {"I": status, "CPS": status, "TS": ts, "CP": cp,
                   "FS": {"S1": s1, "S2": s2}}}


class HarvDB(FakeDB):
    def __init__(self):
        super().__init__(past_ko)
        self.raise_once = False

    def sync_live_state(self, *a, **k):
        if self.raise_once:
            self.raise_once = False
            raise RuntimeError("simulated pooler drop")
        return super().sync_live_state(*a, **k)


eng = col.Engine.__new__(col.Engine)
eng.db = HarvDB()
eng._board = {}
eng._monitors = {}
eng._dropped = {}
eng.shutdown = threading.Event()

e = entry(1, 1, 0, 1200, "xgame7_57375201")
added = eng._harvest(e, e["SC"], col.read_status(e["SC"]), e["SC"]["TS"])
s = eng.db.syncs[-1]
check(s["t1"] == 1 and s["t2"] == 0 and s["minute"] == 20 and s["vi"] == "xgame7_57375201",
      f"board frame writes score, minute from SC.TS and VI: {s}")
check(s["source"] == "list", "the harvester labels its own writes")

n_before = len(eng.db.syncs)
eng._harvest(e, e["SC"], col.read_status(e["SC"]), e["SC"]["TS"])
check(len(eng.db.syncs) == n_before, "the identical frame next scan costs no database call")

e2 = entry(1, 2, 0, 1500, "xgame7_57375201")
eng._harvest(e2, e2["SC"], col.read_status(e2["SC"]), e2["SC"]["TS"])
check(len(eng.db.syncs) == n_before + 1, "a changed scoreline does query")

pre = entry(2, 0, 0, 600, None, status="Pre-game betting")
eng._harvest(pre, pre["SC"], col.read_status(pre["SC"]), pre["SC"]["TS"])
check(not any(x["match_id"] == 2 for x in eng.db.syncs),
      "a pre-match row is not written to from the board")

nos = entry(3, 0, 0, 600)
nos["SC"]["FS"] = {}
eng._harvest(nos, nos["SC"], "", 600)
check(not any(x["match_id"] == 3 for x in eng.db.syncs),
      "an empty SC.FS carries no scoreline, so nothing is written")

bad = HarvDB()
bad.raise_once = True
eng.db = bad
eng._board = {}
be = entry(4, 1, 1, 2000, "xgame7_1")
eng._harvest(be, be["SC"], col.read_status(be["SC"]), be["SC"]["TS"])
check(4 not in eng._board, "a failed write is not cached, so the next scan retries it")
eng._harvest(be, be["SC"], col.read_status(be["SC"]), be["SC"]["TS"])
check(len(bad.syncs) == 1, "and the next scan gets it written")

eng.db = HarvDB()
eng._board = {999: (1, 1, "x")}
payload = {"Value": [entry(5, 1, 0, 900, "xgame7_5"), entry(6, 0, 0, 60,
                                                            status="Pre-game betting")]}
col.api_get = lambda url, *a, **k: payload
eng._monitors = {}
eng._scan()
check(999 not in eng._board, "a fixture that left the board loses its cached frame")
col.api_get = real_api_get

print()
print("=" * 72)
print("D. the monitor writes through the same reconciling call")
print("=" * 72)

LIVE_DETAIL = {"Value": {
    "SC": {"I": "", "CPS": "2nd half", "TS": 3300, "CP": 2,
           "FS": {"S1": 2, "S2": 1}},
    "VI": "xgame7_57375201", "L": "FC 24. Brazil Serie A", "LI": 1,
    "S": int(time.time()) - 3300, "O1": "H", "O2": "A", "O1I": 11, "O2I": 22,
    "GE": []}}
seen = []
col.api_get = lambda url, *a, **k: dict(LIVE_DETAIL)
db = FakeDB({"kickoff_time": int(time.time()) - 3300, "team1_score": 1,
             "team2_score": 1, "team1_name": "H", "team2_name": "A",
             "odds_home": 2.0, "status": 0})
m3 = col.MatchMonitor(779000111, db, threading.Event())
m3._schedule = lambda: None
m3._snapshot = lambda *a, **k: None
m3._poll_once()
check(len(db.syncs) == 1, f"one poll = one reconciling call, not a per-team append: {db.syncs}")
s = db.syncs[0]
check(s["source"] == "detail" and s["t1"] == 2 and s["t2"] == 1,
      f"the frame's scoreline is handed over whole: {s}")
check(s["minute"] == 55 and s["elapsed"] == 3300 and s["half"] == 2,
      "clock, exact seconds and SC.CP all reach the writer")
check(s["vi"] == "xgame7_57375201", "the detail payload's VI is stored too")
col.api_get = real_api_get

print()
print("=" * 72)
print(f"{len(config.__dict__)} config keys; STATELESS_MAX_SECS={config.STATELESS_MAX_SECS} "
      f"LIST_GOALS={config.LIST_GOALS}")
print("=" * 72)
if FAILS:
    print(f"\n{len(FAILS)} ASSERTION(S) FAILED:")
    for f in FAILS:
        print("  -", f)
    sys.exit(1)
print("\nALL CAPTURE-FIX ASSERTIONS PASSED")
