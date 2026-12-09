"""
Run the fixed collector against the LIVE feed with an in-memory stand-in for
the database.

Nothing is written to Supabase, so this cannot double-count goals against the
deployed collector. Its only job is to show what the patched MatchMonitor
actually stores for real fixtures — goal timing, half, live price snapshot,
finish frame — because the deployed build is still the old one.

    python _audit/collector_dryrun.py [minutes]
"""
import os
import sys
import time
import threading

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
sys.path.insert(0, ROOT)

for line in open(os.path.join(ROOT, ".env"), encoding="utf-8"):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

import logging
logging.basicConfig(level=logging.INFO,
                    format="%(asctime)s [%(levelname)s] %(message)s")

import collector as col
import config


class StubDB:
    """Behaves like database.Database for the calls MatchMonitor makes."""

    def __init__(self):
        self.rows   = {}
        self.goals  = []
        self.events = []
        self.lock   = threading.Lock()

    def get_match(self, mid):
        r = self.rows.get(mid)
        return dict(r) if r else None

    def is_finished(self, mid):
        return bool(self.rows.get(mid, {}).get("status") == 1)

    def upsert_match(self, rec):
        with self.lock:
            cur = self.rows.setdefault(rec["id"], {})
            cur.update(rec)
            cur.setdefault("status", 0)
            cur.setdefault("goal_data", [])
        self.events.append(("create", rec["id"],
                            f"{rec['team1_name']} v {rec['team2_name']}",
                            f"odds={rec.get('odds_home')}"))

    def touch(self, mid):
        self.events.append(("touch", mid, "", ""))

    def reactivate(self, mid):
        with self.lock:
            if mid in self.rows:
                self.rows[mid]["status"] = 0
        self.events.append(("reactivate", mid, "", ""))
        return True

    def backfill_odds(self, mid, odds):
        with self.lock:
            self.rows.setdefault(mid, {}).update(odds)
        self.events.append(("backfill_odds", mid, "", ""))

    def update_odd_locks(self, mid, n):
        pass

    def record_goal(self, mid, g):
        with self.lock:
            self.rows.setdefault(mid, {}).setdefault("goal_data", []).append(g)
            # mirror the real column bump so score deltas keep flowing
            side = "team1_score" if g["T"] == 1 else "team2_score"
            self.rows[mid][side] = (self.rows[mid].get(side) or 0) + 1
        self.goals.append((mid, g))
        self.events.append(("goal", mid, str(g), ""))

    def finish_match(self, mid, t1, t2, elapsed):
        with self.lock:
            r = self.rows.setdefault(mid, {})
            r.update(status=1, team1_score=t1, team2_score=t2)
        self.events.append(("finish", mid, f"{t1}-{t2}", f"clock={elapsed}s"))
        return True

    def close(self):
        pass


def main():
    minutes = float(sys.argv[1]) if len(sys.argv) > 1 else 4.0
    forced  = [int(a) for a in sys.argv[2:] if a.isdigit()]

    feed = col.api_get(col.url_list()) or {}
    games = feed.get("Value", []) or []
    now = int(time.time())
    live, soon = [], []
    for g in games:
        league = g.get("L", "")
        if "FC 26" not in league or not config.is_analysable(league):
            continue
        mid = g.get("I")
        kickoff = g.get("S") or 0
        if not mid or not kickoff:
            continue
        secs = kickoff - now
        st = col.read_status(g.get("SC") or {})
        if st in col.LIVE_STATUSES or st in col.FINISHED_STATUSES:
            live.append((mid, st, secs))
        elif -60 <= secs <= 240:
            soon.append((mid, st, secs))

    print(f"feed: {len(games)} entries | analysable in play={len(live)} "
          f"kicking off within 4 min={len(soon)}")
    for t in live[:6]:
        print("   LIVE", t)
    for t in soon[:6]:
        print("   SOON", t)

    targets = forced or ([i for i, _, _ in live[:2]] + [i for i, _, _ in soon[:2]])
    # Prefer something about to start so a full pre-match → finish arc is seen.
    if soon and not forced:
        targets = [soon[0][0]] + targets

    if not targets:
        print("No fixture in range — rerun when a card is live.")
        return

    db = StubDB()
    shutdown = threading.Event()
    monitors = {}
    for mid in dict.fromkeys(targets):
        m = col.MatchMonitor(mid, db, shutdown)
        m._schedule = lambda: None          # drive the polls from here
        m.start()
        monitors[mid] = m
        print(f"watching {mid}")

    deadline = time.time() + minutes * 60
    while time.time() < deadline and not shutdown.is_set():
        # A monitor stops itself once it records the finish frame; honour that
        # so this harness does not re-poll a closed match and log phantom writes.
        active = [m for m in monitors.values()
                  if not m.gave_up and not db.is_finished(m.match_id)]
        if not active:
            break
        for m in active:
            try:
                m._poll_once()
            except Exception as e:
                print(f"!! poll({m.match_id}) raised: {type(e).__name__}: {e}")
                m.gave_up = True
        time.sleep(config.POLL_INTERVAL)

    print("\n=== what the fixed collector would have stored ===")
    for mid, r in db.rows.items():
        gd = r.get("goal_data") or []
        priced = sum(1 for g in gd if g.get("lh"))
        timed = sum(1 for g in gd if g.get("S"))
        print(f"{mid} {r.get('team1_name')} v {r.get('team2_name')} "
              f"status={r.get('status')} score={r.get('team1_score')}-"
              f"{r.get('team2_score')} goals={len(gd)} "
              f"with_clock={timed} with_live_price={priced}")
        for g in gd:
            print("   ", g)
    touches = sum(1 for e in db.events if e[0] == "touch")
    print(f"events: {len(db.events)} writes, {touches} heartbeats (touch), "
          f"{len(db.goals)} goal records")
    for e in db.events:
        if e[0] in ("finish", "reactivate", "backfill_odds", "create"):
            print("   ", e)


if __name__ == "__main__":
    main()
