"""
AURA LOCKED ENGINE
===================
Scans pre-match feed. For every match where a team pair has locked
dimensions (100% consistent across 5+ prior iterations), fires a
Telegram alert listing every locked market and its predicted value.

After each match finishes, verifies every prediction and records
correct/wrong. Fires a break-detection warning if 3+ pairs break
in the same iteration.

Run continuously. Designed for Railway deployment.
"""

import logging
import os
import signal
import sys
import threading
import time
import datetime
import requests
import psycopg2
import psycopg2.extras
from collections import defaultdict

import config

logging.basicConfig(
    level=getattr(logging, config.LOG_LEVEL, logging.INFO),
    format=config.LOG_FORMAT,
)
logger = logging.getLogger(__name__)

# ─── Dimension definitions ────────────────────────────────────────────────────

DIMS = {
    "Result":      lambda o: o['result'],
    "O/U 1.5":     lambda o: 'O' if o['total_goals'] > 1 else 'U',
    "O/U 2.5":     lambda o: 'O' if o['total_goals'] > 2 else 'U',
    "O/U 3.5":     lambda o: 'O' if o['total_goals'] > 3 else 'U',
    "O/U 4.5":     lambda o: 'O' if o['total_goals'] > 4 else 'U',
    "BTTS":        lambda o: 'Y' if o['team1_score']>0 and o['team2_score']>0 else 'N',
    "T1 clean":    lambda o: 'Y' if o['team2_score']==0 else 'N',
    "T2 clean":    lambda o: 'Y' if o['team1_score']==0 else 'N',
    "Exact score": lambda o: f"{o['team1_score']}-{o['team2_score']}",
    "Total goals": lambda o: str(o['total_goals']),
    "T1 score":    lambda o: str(o['team1_score']),
    "T2 score":    lambda o: str(o['team2_score']),
    "Margin":      lambda o: str(abs(o['team1_score'] - o['team2_score'])),
    "First goal":  lambda o: (None if o['first_goal_team'] is None
                               else ('T1' if o['first_goal_team']==1 else 'T2')),
}

DIM_LABEL = {
    "Result":      "Match Result",
    "O/U 1.5":     "Over/Under 1.5 goals",
    "O/U 2.5":     "Over/Under 2.5 goals",
    "O/U 3.5":     "Over/Under 3.5 goals",
    "O/U 4.5":     "Over/Under 4.5 goals",
    "BTTS":        "Both Teams To Score",
    "T1 clean":    "Team 1 Clean Sheet",
    "T2 clean":    "Team 2 Clean Sheet",
    "Exact score": "Correct Score",
    "Total goals": "Total Goals Exact",
    "T1 score":    "Team 1 Goals Exact",
    "T2 score":    "Team 2 Goals Exact",
    "Margin":      "Goal Margin Exact",
    "First goal":  "First Goal Team",
}

RESULT_LABEL = {
    "H": "Home Win", "D": "Draw", "A": "Away Win",
    "O": "Over", "U": "Under",
    "Y": "Yes", "N": "No",
    "T1": "Home Team", "T2": "Away Team",
}

MIN_STREAK = int(os.environ.get("MIN_STREAK", "4"))  # min prior iters required


def norm(lg: str) -> str:
    return lg.replace("FC 26.", "").replace(" Championship", "").strip()


def _h(text) -> str:
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ─── DB helpers ──────────────────────────────────────────────────────────────

def get_db():
    return psycopg2.connect(config.DATABASE_URL, connect_timeout=10)


def db_query(sql, params=None):
    conn = get_db()
    conn.autocommit = True
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(sql, params or ())
    rows = cur.fetchall()
    cur.close(); conn.close()
    return rows


def db_exec(sql, params=None):
    conn = get_db()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute(sql, params or ())
    cur.close(); conn.close()


# ─── Telegram ────────────────────────────────────────────────────────────────

_session = requests.Session()
_session.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})


def send_telegram(text: str) -> bool:
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        print(f"\n{'─'*55}\n{text}\n{'─'*55}")
        return True
    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        r = _session.post(url, json={
            "chat_id":    config.TELEGRAM_CHAT_ID,
            "text":       text,
            "parse_mode": "HTML",
        }, timeout=10)
        r.raise_for_status()
        return True
    except Exception as e:
        logger.error(f"Telegram: {e}")
        return False


# ─── Locked pair builder ─────────────────────────────────────────────────────

class LockedPairCache:
    """
    Rebuilds the locked-pair map from the DB every 30 minutes.
    A pair is locked on a dimension if ALL observed iterations (min MIN_STREAK)
    produced the identical value for that dimension.
    """

    def __init__(self):
        self._lock    = threading.Lock()
        self._cache   = {}   # (lg, t1_id, t2_id) → {dim: (value, streak)}
        self._last_ts = 0

    def rebuild(self):
        logger.info("LockedPairCache: rebuilding…")
        rows = db_query("""
            SELECT league, iteration, team1_id, team2_id,
                   team1_name, team2_name, result,
                   team1_score, team2_score, total_goals,
                   first_goal_team
            FROM matches
            WHERE status = 1
              AND result IS NOT NULL
              AND team1_id != team2_id
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
            ORDER BY league, team1_id, team2_id, iteration
        """)

        pairs = defaultdict(list)
        for r in rows:
            key = (norm(r['league']), r['team1_id'], r['team2_id'])
            pairs[key].append(r)

        cache = {}
        for key, obs in pairs.items():
            if len(obs) < MIN_STREAK:
                continue
            locked = {}
            for dim_name, fn in DIMS.items():
                vals = []
                skip = False
                for o in obs:
                    v = fn(o)
                    if v is None:
                        skip = True; break
                    vals.append(v)
                if skip:
                    continue
                if len(set(vals)) == 1:
                    locked[dim_name] = (vals[0], len(vals))
            if locked:
                cache[key] = {
                    'dims':   locked,
                    'n':      len(obs),
                    't1name': obs[0]['team1_name'],
                    't2name': obs[0]['team2_name'],
                    'iters':  [o['iteration'] for o in obs],
                }

        with self._lock:
            self._cache   = cache
            self._last_ts = time.time()

        total_dims = sum(len(v['dims']) for v in cache.values())
        logger.info(
            f"LockedPairCache: {len(cache)} pairs, {total_dims} locked dim slots"
        )

    def get(self, league: str, t1_id: int, t2_id: int):
        with self._lock:
            return self._cache.get((norm(league), t1_id, t2_id))

    def needs_rebuild(self):
        return time.time() - self._last_ts > 1800

    def stats(self):
        with self._lock:
            return dict(self._cache)


# ─── API helpers ─────────────────────────────────────────────────────────────

def api_get(url: str):
    for attempt in range(config.MAX_RETRIES):
        try:
            r = _session.get(url, timeout=config.API_TIMEOUT)
            r.raise_for_status()
            return r.json()
        except Exception:
            if attempt < config.MAX_RETRIES - 1:
                time.sleep(config.RETRY_DELAY)
    return None


def feed_url():
    b, s, c, p, n = (
        config.API_BASE_URL,
        config.SPORTS_ID,
        config.COUNTRY_ID,
        config.PARTNER_ID,
        200,
    )
    return (
        f"{b}/service-api/LiveFeed/Get1x2_VZip"
        f"?sports={s}&count={n}&lng=en&gr=666&mode=4"
        f"&country={c}&partner={p}&getEmpty=true"
        f"&virtualSports=true&noFilterBlockEvent=true"
    )


def resolve_iteration(match_id: int) -> int:
    rows = db_query("SELECT iteration FROM matches WHERE id = %s", (match_id,))
    return rows[0]['iteration'] if rows else 0


# ─── Alert formatting ─────────────────────────────────────────────────────────

def format_alert(league, t1, t2, kickoff, secs, pair_info, match_id, iteration):
    dt   = datetime.datetime.fromtimestamp(kickoff).strftime("%H:%M")
    stxt = f"{secs//60}m {secs%60}s" if secs >= 60 else f"{secs}s"
    dims = pair_info['dims']
    n    = pair_info['n']
    iters = pair_info['iters']

    lines = [
        "🔒 <b>AURA LOCKED PREDICTION</b>",
        "",
        f"🏆 <b>{_h(league)}</b>",
        f"⚽ {_h(t1)} <b>vs</b> {_h(t2)}",
        f"⏰ Kickoff in {stxt} at {dt}",
        f"📊 Based on {n} consecutive identical iterations: {iters}",
        "",
        "━━━━━━━━━━━━━━━━━━━━━━━",
        "📌 <b>LOCKED MARKETS:</b>",
        "",
    ]

    for dim_name in sorted(dims.keys()):
        value, streak = dims[dim_name]
        label = DIM_LABEL.get(dim_name, dim_name)
        human = RESULT_LABEL.get(value, value)
        lines.append(f"  ✅ {label}: <b>{human}</b>  ({streak}× in a row)")

    lines += [
        "",
        f"🔁 Iteration {iteration}",
        f"🆔 Match {match_id}",
    ]
    return "\n".join(lines)


def format_result(league, t1, t2, t1s, t2s, predictions, iteration):
    correct = [(d, pv, av) for d, pv, av, ok in predictions if ok]
    wrong   = [(d, pv, av) for d, pv, av, ok in predictions if not ok]

    score   = f"{t1s}-{t2s}"
    icon    = "✅" if not wrong else ("⚠️" if correct else "❌")

    lines = [
        f"{icon} <b>AURA RESULT</b>",
        "",
        f"🏆 {_h(league)}",
        f"⚽ {_h(t1)} {score} {_h(t2)}",
        f"🔁 Iteration {iteration}",
        "",
    ]
    if correct:
        lines.append("✅ <b>CORRECT:</b>")
        for d, pv, av in correct:
            lines.append(f"   {DIM_LABEL.get(d,d)}: {pv} ✓")
    if wrong:
        lines.append("")
        lines.append("❌ <b>WRONG:</b>")
        for d, pv, av in wrong:
            lines.append(f"   {DIM_LABEL.get(d,d)}: predicted {pv}, actual {av}")
    return "\n".join(lines)


def format_break_warning(iteration, league, breaks):
    # `breaks` has one entry per broken MARKET; group them so each pair counts once.
    by_pair = {}
    for t1, t2, dim, pred, actual in breaks:
        by_pair.setdefault((t1, t2), []).append((dim, pred, actual))
    lines = [
        "🚨 <b>BREAK ALERT — POSSIBLE RESEED</b>",
        "",
        f"🔁 Iteration {iteration}  |  League: {_h(league)}",
        f"⚠️  {len(by_pair)} locked pairs broke simultaneously",
        "",
        "Pairs that broke:",
    ]
    for (t1, t2), items in list(by_pair.items())[:8]:
        dim, pred, actual = items[0]
        more = f"  (+{len(items) - 1} more markets)" if len(items) > 1 else ""
        lines.append(f"  ❌ {_h(t1)} vs {_h(t2)}  |  {dim}: pred={pred} actual={actual}{more}")
    lines += [
        "",
        "⛔ Recommend pausing until 4 new iterations collected.",
    ]
    return "\n".join(lines)


# ─── Main engine ─────────────────────────────────────────────────────────────

class LockedEngine:

    def __init__(self):
        self.cache    = LockedPairCache()
        self.shutdown = threading.Event()
        self._alerted = {}   # match_id → set of dim names already alerted
        self._pending = {}   # match_id → {dim: predicted, ...} waiting for result
        self._pending_meta = {}  # match_id → {league, t1, t2, iteration}
        self._iter_breaks = defaultdict(list)  # (league, iter) → break list

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT,  self._stop)
            signal.signal(signal.SIGTERM, self._stop)

    def _stop(self, *_):
        logger.info("Shutting down.")
        self.shutdown.set()

    def run(self):
        logger.info("=" * 60)
        logger.info(f"AURA Locked Engine  —  MIN_STREAK={MIN_STREAK}")
        logger.info("=" * 60)
        self.cache.rebuild()
        self._send_startup()
        self._last_iter_snapshot = self._current_iter_signature()

        while not self.shutdown.is_set():
            try:
                # Rebuild whenever a new iteration is detected or time threshold
                sig = self._current_iter_signature()
                if sig != self._last_iter_snapshot:
                    logger.info("New iteration detected — rebuilding locked pair cache")
                    self.cache.rebuild()
                    self._last_iter_snapshot = sig
                elif self.cache.needs_rebuild():
                    self.cache.rebuild()
                self._scan()
                self._check_results()
            except Exception as e:
                logger.error(f"Engine error: {e}", exc_info=True)
            self.shutdown.wait(timeout=config.SCAN_INTERVAL)

    def _current_iter_signature(self) -> str:
        """Return a string representing the current max iteration per league."""
        try:
            rows = db_query("""
                SELECT
                    TRIM(REPLACE(REPLACE(league,'FC 26.',''),' Championship','')) AS lg,
                    MAX(iteration) AS cur_iter
                FROM matches
                WHERE league NOT LIKE '%%Italy%%'
                  AND league NOT LIKE '%%Simulation%%'
                  AND status = 1
                GROUP BY lg
                ORDER BY lg
            """)
            return "|".join(f"{r['lg']}:{r['cur_iter']}" for r in rows)
        except Exception:
            return ""

    # ── startup summary ───────────────────────────────────────────────────────

    def _send_startup(self):
        stats = self.cache.stats()
        total_dims = sum(len(v['dims']) for v in stats.values())

        # Count per league
        by_lg = defaultdict(int)
        for (lg, _, _) in stats:
            by_lg[lg] += 1

        lines = [
            "🚀 <b>AURA Locked Engine started</b>",
            f"🔒 Min streak required: {MIN_STREAK} iterations",
            "",
            f"📊 <b>{len(stats)} locked pairs  |  {total_dims} market slots</b>",
            "",
        ]
        for lg in sorted(by_lg):
            lines.append(f"  [{lg}]: {by_lg[lg]} pairs")
        lines += ["", "Watching for pre-match opportunities…"]
        send_telegram("\n".join(lines))

    # ── scan feed ─────────────────────────────────────────────────────────────

    def _scan(self):
        data = api_get(feed_url())
        if not data or "Value" not in data:
            logger.debug("_scan: no data from feed")
            return

        now = int(time.time())

        for entry in data["Value"]:
            match_id = entry.get("I")
            league   = entry.get("L", "")
            if not match_id:
                continue
            if not any(fc in league for fc in ["FC 26"]):
                continue
            if any(t in league for t in config.EXCLUDED_LEAGUE_TERMS):
                continue

            sc      = entry.get("SC", {})
            status  = sc.get("I") or sc.get("CPS", "")
            kickoff = entry.get("S", 0)
            t1_id   = entry.get("O1I", 0)
            t2_id   = entry.get("O2I", 0)
            t1_name = entry.get("O1", "?")
            t2_name = entry.get("O2", "?")

            if not kickoff or t1_id == t2_id:
                continue

            is_prematch = status in ("Pre-match bets", "Pre-game betting", "")
            if not is_prematch:
                # Log if it's a locked pair being skipped
                info_check = self.cache.get(league, t1_id, t2_id)
                if info_check and abs(kickoff - now) < 600:
                    logger.info(
                        f"LOCKED SKIPPED (not prematch): [{norm(league)}] "
                        f"{t1_name} vs {t2_name} status='{status}' secs={kickoff-now}"
                    )
                continue

            secs = kickoff - now
            if secs < -60 or secs > 7200:
                continue

            # Check if this pair has locked dimensions
            info = self.cache.get(league, t1_id, t2_id)
            if not info:
                continue

            logger.info(
                f"LOCKED FEED HIT: [{norm(league)}] {t1_name} vs {t2_name} "
                f"secs={secs} dims={len(info['dims'])}"
            )

            # Resolve iteration
            iteration = resolve_iteration(match_id)
            if not iteration:
                continue

            # Only alert within the window
            if secs > config.ALERT_BEFORE_KICKOFF_SECS:
                # Track but don't alert yet
                if match_id not in self._pending_meta:
                    self._pending[match_id]      = {d: v for d, (v, _) in info['dims'].items()}
                    self._pending_meta[match_id] = {
                        'league':    norm(league),
                        't1':        t1_name,
                        't2':        t2_name,
                        'iteration': iteration,
                        'kickoff':   kickoff,
                    }
                continue
            # Already alerted?
            alerted_dims = self._alerted.get(match_id, set())
            new_dims = set(info['dims'].keys()) - alerted_dims
            if not new_dims:
                continue

            # Fire alert
            text = format_alert(
                norm(league), t1_name, t2_name,
                kickoff, secs, info, match_id, iteration,
            )
            ok = send_telegram(text)
            if ok:
                logger.info(
                    f"🔒 ALERT: [{norm(league)}] {t1_name} vs {t2_name} "
                    f"iter={iteration} dims={len(info['dims'])} secs={secs}"
                )
                self._alerted[match_id] = set(info['dims'].keys())
                self._pending[match_id] = {d: v for d, (v, _) in info['dims'].items()}
                self._pending_meta[match_id] = {
                    'league':    norm(league),
                    't1':        t1_name,
                    't2':        t2_name,
                    'iteration': iteration,
                    'kickoff':   kickoff,
                }
                # Save to DB
                self._save_predictions(
                    match_id, norm(league), iteration,
                    t1_name, t2_name, kickoff, info,
                )

        # Fire pending alerts that entered the window
        for mid, meta in list(self._pending_meta.items()):
            if mid in self._alerted:
                continue
            secs = meta['kickoff'] - now
            if secs <= config.ALERT_BEFORE_KICKOFF_SECS:
                info = self.cache.get(meta['league'], 0, 0)  # already in _pending
                # rebuild alert from pending
                dims_snapshot = self._pending.get(mid, {})
                if not dims_snapshot:
                    continue
                # Format manually
                text = self._format_pending_alert(mid, meta, dims_snapshot, secs)
                ok = send_telegram(text)
                if ok:
                    self._alerted[mid] = set(dims_snapshot.keys())
                    self._save_predictions(
                        mid, meta['league'], meta['iteration'],
                        meta['t1'], meta['t2'], meta['kickoff'],
                        {'dims': {d: (v, '?') for d, v in dims_snapshot.items()},
                         'n': '?', 'iters': '?'},
                    )

    def _format_pending_alert(self, mid, meta, dims, secs):
        stxt = f"{secs//60}m {secs%60}s" if secs >= 60 else f"{secs}s"
        dt   = datetime.datetime.fromtimestamp(meta['kickoff']).strftime("%H:%M")
        lines = [
            "🔒 <b>AURA LOCKED PREDICTION</b>",
            "",
            f"🏆 <b>{_h(meta['league'])}</b>",
            f"⚽ {_h(meta['t1'])} <b>vs</b> {_h(meta['t2'])}",
            f"⏰ Kickoff in {stxt} at {dt}",
            "",
            "📌 <b>LOCKED MARKETS:</b>",
            "",
        ]
        for dim_name in sorted(dims.keys()):
            value = dims[dim_name]
            label = DIM_LABEL.get(dim_name, dim_name)
            human = RESULT_LABEL.get(value, value)
            lines.append(f"  ✅ {label}: <b>{human}</b>")
        lines += ["", f"🔁 Iteration {meta['iteration']}  🆔 {mid}"]
        return "\n".join(lines)

    # ── save predictions to DB ────────────────────────────────────────────────

    def _save_predictions(self, match_id, league, iteration,
                          t1, t2, kickoff, info):
        for dim_name, (value, streak) in info['dims'].items():
            try:
                db_exec("""
                    INSERT INTO aura_predictions
                        (match_id, league, iteration, team1_name, team2_name,
                         kickoff_time, dim_name, predicted_value, prior_streak)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT DO NOTHING
                """, (match_id, league, iteration, t1, t2,
                      kickoff, dim_name, str(value), streak))
            except Exception as e:
                logger.debug(f"save_predictions: {e}")

    # ── check results ─────────────────────────────────────────────────────────

    def _check_results(self):
        pending_ids = list(self._pending.keys())
        if not pending_ids:
            return

        ph = ",".join(["%s"] * len(pending_ids))
        rows = db_query(
            f"SELECT id, league, iteration, team1_name, team2_name, "
            f"result, team1_score, team2_score, total_goals, first_goal_team "
            f"FROM matches WHERE id IN ({ph}) AND status = 1",
            tuple(pending_ids),
        )

        # Group breaks by (league, iteration)
        iter_breaks = defaultdict(list)

        for r in rows:
            mid  = r['id']
            meta = self._pending_meta.get(mid, {})
            pred = self._pending.get(mid, {})
            if not pred:
                continue

            t1   = r['team1_name']; t2 = r['team2_name']
            t1s  = r['team1_score']; t2s = r['team2_score']
            lg   = norm(r['league'])
            it   = r['iteration']

            # Evaluate each predicted dimension
            predictions = []
            for dim_name, predicted_value in pred.items():
                fn = DIMS[dim_name]
                try:
                    actual = fn(r)
                    if actual is None:
                        continue
                    actual_str = str(actual)
                    ok = (actual_str == str(predicted_value))
                    predictions.append((dim_name, predicted_value, actual_str, ok))
                    # Update DB
                    db_exec("""
                        UPDATE aura_predictions
                        SET actual_value = %s,
                            correct      = %s,
                            resolved_at  = NOW()
                        WHERE match_id = %s AND dim_name = %s
                    """, (actual_str, ok, mid, dim_name))
                    if not ok:
                        iter_breaks[(lg, it)].append(
                            (t1, t2, dim_name, predicted_value, actual_str)
                        )
                except Exception as e:
                    logger.debug(f"check dim {dim_name}: {e}")

            if not predictions:
                continue

            # Send result message
            send_telegram(format_result(lg, t1, t2, t1s, t2s, predictions, it))

            correct = sum(1 for *_, ok in predictions if ok)
            wrong   = len(predictions) - correct
            logger.info(
                f"{'✅' if not wrong else '❌'} RESULT [{lg}] "
                f"{t1} vs {t2}  {t1s}-{t2s}  "
                f"{correct}/{len(predictions)} correct"
            )

            # Clean up
            del self._pending[mid]
            del self._pending_meta[mid]
            self._alerted.pop(mid, None)

        # Break detection
        for (lg, it), breaks in iter_breaks.items():
            broken_pairs = {(b[0], b[1]) for b in breaks}
            if len(broken_pairs) >= 3:
                warn = format_break_warning(it, lg, breaks)
                send_telegram(warn)
                logger.warning(
                    f"🚨 BREAK ALERT: {len(broken_pairs)} pairs broke "
                    f"in [{lg}] iter={it}"
                )


# ─── Entry point ─────────────────────────────────────────────────────────────

def main():
    LockedEngine().run()


if __name__ == "__main__":
    main()
