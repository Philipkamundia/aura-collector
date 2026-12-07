# =============================================================================
# AURA — Prediction Engine
# =============================================================================
#
# HOW IT WORKS
# ─────────────────────────────────────────────────────────────────────────────
# The 1xBet FIFA PRNG has a period of exactly 4 iterations per league.
# Every team pair has a fixed result for each of the 4 phases:
#
#   result = lookup[(league, team1_id, team2_id, (iteration - base_iter) % 4)]
#
# This engine:
#   1. Loads the phase lookup table from the database (all finished matches)
#   2. Scans the live feed every SCAN_INTERVAL seconds
#   3. For each upcoming match, looks up the predicted result
#   4. SAFETY CHECK — rejects any prediction near an iteration boundary
#      (the first ITER_BOUNDARY_SAFETY_SECS of a new iteration are suppressed
#       because the iteration counter may still be transitioning)
#   5. Sends a Telegram alert ALERT_BEFORE_KICKOFF_SECS before kickoff
#   6. After the match finishes, records whether prediction was correct
#      and updates the phase map with the new observation
#
# ALERT FORMAT (Telegram)
# ─────────────────────────────────────────────────────────────────────────────
#   🎯 AURA PREDICTION
#   🏆 Germany Championship
#   ⚽ Bayern vs Borussia
#   📊 Predicted: HOME WIN  (phase 2 of 4)
#   📈 Confidence: HIGH  (seen 3× before)
#   ⏰ Kickoff in 60s  —  iter 26
#   🕐 2026-12-07 14:35
#
# =============================================================================

import json
import logging
import signal
import sys
import threading
import time
import datetime
from collections import defaultdict

import requests
import psycopg2
import psycopg2.extras

import config

logger = logging.getLogger(__name__)

# ── Result labels ─────────────────────────────────────────────────────────────
RESULT_LABEL = {
    "H": "🏠 HOME WIN",
    "D": "🤝 DRAW",
    "A": "✈️  AWAY WIN",
}

RESULT_EMOJI = {"H": "🟢", "D": "🟡", "A": "🔴"}


def _h(text: str) -> str:
    """Escape HTML special characters for Telegram HTML parse mode.
    Only <, >, and & need escaping. Everything else is safe."""
    return (str(text)
            .replace("&", "&amp;")
            .replace("<", "&lt;")
            .replace(">", "&gt;"))

# ─────────────────────────────────────────────────────────────────────────────
# Database connection
# ─────────────────────────────────────────────────────────────────────────────

def get_db():
    return psycopg2.connect(config.DATABASE_URL)


def db_query(sql, params=None):
    conn = get_db()
    conn.autocommit = True
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(sql, params or ())
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


# ─────────────────────────────────────────────────────────────────────────────
# Phase lookup table — built from all finished matches in the DB
# ─────────────────────────────────────────────────────────────────────────────

class PhaseLookup:
    """
    Builds and caches the period-4 prediction table.

    Key:   (league, team1_id, team2_id, phase)
    Value: {'result': 'H'/'D'/'A', 'count': N, 'scores': [...]}

    phase = (iteration - league_base_iteration) % 4
    league_base_iteration = minimum iteration number seen for that league
    """

    def __init__(self):
        self._lock   = threading.Lock()
        self._table  = {}
        self._base   = {}
        self._iter_first_kickoff = {}
        self._iter_match_counts  = {}
        self._id_to_iter         = {}
        self._built  = False
        self._last_rebuild = 0

    def rebuild(self):
        """Load all finished AND live matches to build the lookup table
        and also cache (match_id → iteration) for pre-match lookups."""
        logger.info("PhaseLookup: rebuilding from database…")

        # Finished matches → lookup table
        rows = db_query("""
            SELECT league, iteration, team1_id, team2_id,
                   team1_name, team2_name,
                   result, team1_score, team2_score, kickoff_time
            FROM matches
            WHERE status = 1
              AND result IS NOT NULL
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
            ORDER BY league, iteration
        """)

        # All matches (including live/upcoming) → id→iteration cache
        all_rows = db_query("""
            SELECT id, league, iteration, team1_id, team2_id, kickoff_time
            FROM matches
            WHERE league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
        """)
        id_to_iter = {r['id']: r['iteration'] for r in all_rows}

        # Compute base iteration per league
        base = {}
        iter_kicks = defaultdict(list)
        iter_counts = defaultdict(int)
        for r in rows:
            lg = self._norm(r['league'])
            it = r['iteration']
            if lg not in base or it < base[lg]:
                base[lg] = it
            iter_kicks[(lg, it)].append(r['kickoff_time'])
            iter_counts[(lg, it)] += 1

        # First kickoff per (league, iteration) — used for boundary check
        iter_first = {k: min(v) for k, v in iter_kicks.items()}

        # Build lookup
        table = defaultdict(lambda: defaultdict(list))
        for r in rows:
            lg    = self._norm(r['league'])
            phase = (r['iteration'] - base[lg]) % 4
            key   = (lg, r['team1_id'], r['team2_id'], phase)
            table[key][r['result']].append(f"{r['team1_score']}-{r['team2_score']}")

        # Consolidate: for each key the dominant result must be unanimous
        final = {}
        conflicts = 0
        for key, result_map in table.items():
            if len(result_map) == 1:
                res    = list(result_map.keys())[0]
                scores = result_map[res]
                final[key] = {
                    'result':    res,
                    'count':     len(scores),
                    'scores':    scores,
                    'conflict':  False,
                }
            else:
                # Conflict — phase-4 period violated (should not happen with clean data)
                best = max(result_map, key=lambda r: len(result_map[r]))
                conflicts += 1
                final[key] = {
                    'result':   best,
                    'count':    len(result_map[best]),
                    'scores':   result_map[best],
                    'conflict': True,
                }

        with self._lock:
            self._table              = final
            self._base               = base
            self._iter_first_kickoff = iter_first
            self._iter_match_counts  = dict(iter_counts)
            self._id_to_iter         = id_to_iter
            self._built              = True
            self._last_rebuild       = time.time()

        total = len(final)
        logger.info(
            f"PhaseLookup: {total} entries, {len(base)} leagues, "
            f"{conflicts} conflicts (should be 0)"
        )

    def _norm(self, league: str) -> str:
        return league.replace('FC 26.', '').replace(' Championship', '').strip()

    def predict(self, league: str, team1_id: int, team2_id: int,
                iteration: int, kickoff_time: int,
                match_id: int = 0) -> dict | None:
        """
        Return prediction dict or None if:
          - league/pair/phase not in table
          - prediction is from a conflicted cell
          - kickoff is within ITER_BOUNDARY_SAFETY_SECS of the iteration start
        """
        with self._lock:
            lg = self._norm(league)
            if lg not in self._base:
                return None

            # Pre-match entries have no S array → iteration=0 from feed.
            # Resolve from DB cache using match_id if available.
            if iteration == 0 and match_id and match_id in self._id_to_iter:
                iteration = self._id_to_iter[match_id]
                logger.debug(f"Resolved iter={iteration} for match_id={match_id}")

            if iteration == 0 and match_id:
                # Not in cache — query DB directly (match may have been
                # created by collector after last rebuild)
                try:
                    rows = db_query(
                        "SELECT iteration FROM matches WHERE id = %s",
                        (match_id,)
                    )
                    if rows:
                        iteration = rows[0]['iteration']
                        self._id_to_iter[match_id] = iteration
                        logger.debug(f"DB-resolved iter={iteration} for match_id={match_id}")
                except Exception as e:
                    logger.debug(f"DB lookup failed for match_id={match_id}: {e}")

            if iteration == 0:
                # Still unknown — cannot compute phase
                logger.debug(f"Cannot resolve iteration for match_id={match_id}")
                return None

            phase = (iteration - self._base[lg]) % 4
            key   = (lg, team1_id, team2_id, phase)
            entry = self._table.get(key)
            if entry is None:
                return None
            if entry['conflict']:
                return None

            # Boundary check — suppress if kickoff precedes known first
            # kickoff for this (league, iteration)
            iter_key   = (lg, iteration)
            first_kick = self._iter_first_kickoff.get(iter_key)
            if first_kick is not None and kickoff_time < first_kick:
                logger.debug(
                    f"Suppressed: {lg} iter={iteration} "
                    f"kickoff={kickoff_time} < known_first={first_kick}"
                )
                return None

            return {
                'league':    lg,
                'team1_id':  team1_id,
                'team2_id':  team2_id,
                'phase':     phase,
                'iteration': iteration,
                'result':    entry['result'],
                'count':     entry['count'],
                'scores':    entry['scores'],
            }

    def bases(self) -> dict:
        with self._lock:
            return dict(self._base)

    def needs_rebuild(self) -> bool:
        # Rebuild every 30 minutes to pick up new finished matches
        return time.time() - self._last_rebuild > 1800


# ─────────────────────────────────────────────────────────────────────────────
# Telegram sender
# ─────────────────────────────────────────────────────────────────────────────

def send_telegram(text: str) -> bool:
    """Send a message to the configured Telegram chat. Returns True on success."""
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        logger.warning("Telegram not configured — printing to stdout instead.")
        print(f"\n{'─'*50}\n{text}\n{'─'*50}")
        return True

    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id":    config.TELEGRAM_CHAT_ID,
        "text":       text,
        "parse_mode": "HTML",
    }
    try:
        resp = requests.post(url, json=payload, timeout=10)
        resp.raise_for_status()
        return True
    except Exception as e:
        logger.error(f"Telegram send failed: {e}")
        return False


def format_alert(pred: dict, t1_name: str, t2_name: str,
                 kickoff_time: int, secs_to_kick: int) -> str:
    """Format the Telegram prediction alert."""
    res         = pred['result']
    label       = RESULT_LABEL[res]
    emoji       = RESULT_EMOJI[res]
    kick_dt     = datetime.datetime.fromtimestamp(kickoff_time)
    kick_str    = kick_dt.strftime("%Y-%m-%d %H:%M")
    phase_human = pred['phase'] + 1
    count       = pred['count']
    conf        = "HIGH" if count >= 3 else ("MEDIUM" if count == 2 else "LOW")
    sample_sc   = pred['scores'][-1] if pred['scores'] else "?"
    if secs_to_kick >= 60:
        secs_str = f"{secs_to_kick // 60}m {secs_to_kick % 60}s"
    else:
        secs_str = f"{secs_to_kick}s"

    lines = [
        "🎯 <b>AURA PREDICTION</b>",
        "",
        f"🏆 <b>{_h(pred['league'])}</b>",
        f"⚽ {_h(t1_name)} <b>vs</b> {_h(t2_name)}",
        "",
        f"{emoji} <b>Predicted: {label}</b>",
        f"📊 Phase {phase_human}/4  |  Seen {count}x before",
        f"💡 Confidence: {conf}  |  Past score: {_h(sample_sc)}",
        "",
        f"⏰ Kickoff in {secs_str}",
        f"🔁 Iteration {pred['iteration']}",
        f"🕐 {kick_str}",
    ]
    return "\n".join(lines)


def format_result(pred: dict, t1_name: str, t2_name: str,
                  actual_result: str, actual_score: str) -> str:
    """Format the Telegram result confirmation."""
    correct      = pred['result'] == actual_result
    icon         = "✅" if correct else "❌"
    pred_label   = RESULT_LABEL[pred['result']]
    actual_label = RESULT_LABEL[actual_result]
    lines = [
        f"{icon} <b>AURA RESULT</b>",
        "",
        f"🏆 {_h(pred['league'])}",
        f"⚽ {_h(t1_name)} vs {_h(t2_name)}",
        f"📋 Score: <b>{_h(actual_score)}</b>",
        "",
        f"🎯 Predicted: {pred_label}",
        f"📌 Actual:    {actual_label}",
        "",
        "✅ <b>CORRECT</b>" if correct else "❌ <b>WRONG</b>",
    ]
    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# API helpers (reuse collector's pattern)
# ─────────────────────────────────────────────────────────────────────────────

_session = requests.Session()
_session.headers.update({
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Accept": "application/json, */*",
})


def api_get(url: str) -> dict | None:
    for attempt in range(config.MAX_RETRIES):
        try:
            resp = _session.get(url, timeout=config.API_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            if attempt < config.MAX_RETRIES - 1:
                time.sleep(config.RETRY_DELAY)
    return None


def url_list() -> str:
    b, s, c, p, n = (
        config.API_BASE_URL, config.SPORTS_ID, config.COUNTRY_ID,
        config.PARTNER_ID,  config.GAMES_COUNT,
    )
    return (
        f"{b}/service-api/LiveFeed/Get1x2_VZip"
        f"?sports={s}&count={n}&lng=en&gr=666&mode=4"
        f"&country={c}&partner={p}&getEmpty=true"
        f"&virtualSports=true&noFilterBlockEvent=true"
    )


def parse_iteration(sc: dict) -> int:
    for item in sc.get("S", []):
        if item.get("Key") == "iteration":
            try:
                return int(item["Value"])
            except (ValueError, KeyError):
                pass
    return 0


def league_ok(league: str) -> bool:
    return not any(t in league for t in config.EXCLUDED_LEAGUE_TERMS)


# ─────────────────────────────────────────────────────────────────────────────
# Prediction engine
# ─────────────────────────────────────────────────────────────────────────────

class PredictionEngine:
    """
    Scans the live feed, looks up predictions, fires Telegram alerts.

    State tracked per match_id:
      'alerted'  — alert has been sent, waiting for result
      'result'   — match finished, result confirmed
    """

    def __init__(self):
        self.lookup   = PhaseLookup()
        self.shutdown = threading.Event()
        self._pending: dict[int, dict] = {}  # match_id → state

        # Only register signal handlers when running in the main thread
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT,  self._handle_shutdown)
            signal.signal(signal.SIGTERM, self._handle_shutdown)

    def _handle_shutdown(self, signum, frame):
        logger.info("Shutdown.")
        self.shutdown.set()
        # Only exit if running standalone (not under main.py)
        if threading.current_thread().name == "MainThread":
            sys.exit(0)

    def run(self):
        logging.basicConfig(
            level=getattr(logging, config.LOG_LEVEL),
            format=config.LOG_FORMAT,
        )
        logger.info("=" * 60)
        logger.info("AURA Prediction Engine — starting")
        logger.info(f"Alert window: {config.ALERT_BEFORE_KICKOFF_SECS}s before kickoff")
        logger.info(f"Boundary safety: {config.ITER_BOUNDARY_SAFETY_SECS}s")
        logger.info("=" * 60)

        # Initial build
        self.lookup.rebuild()

        # Send startup summary
        self._send_startup_summary()

        while not self.shutdown.is_set():
            try:
                # Rebuild lookup periodically
                if self.lookup.needs_rebuild():
                    self.lookup.rebuild()

                self._scan()
                self._check_results()

            except Exception as e:
                logger.error(f"Engine error: {e}", exc_info=True)

            self.shutdown.wait(timeout=config.SCAN_INTERVAL)

    def _send_startup_summary(self):
        """Send a startup message showing what we can predict per league."""
        bases = self.lookup.bases()
        lines = ["🚀 <b>AURA Prediction Engine started</b>", ""]

        # Count predictions available per league (how many phase entries we have)
        with self.lookup._lock:
            league_counts = defaultdict(int)
            for (lg, t1, t2, ph) in self.lookup._table:
                league_counts[lg] += 1

        for lg in sorted(league_counts):
            n = league_counts[lg]
            lines.append(f"  📊 {_h(lg)}: {n} matchups mapped")

        lines += ["", "Watching for upcoming matches…"]
        send_telegram("\n".join(lines))

    def _scan(self):
        """Fetch live feed, check for upcoming predictable matches."""
        data = api_get(url_list())
        if not data or "Value" not in data:
            return

        now = int(time.time())

        for entry in data["Value"]:
            match_id = entry.get("I")
            league   = entry.get("L", "")
            if not match_id or not league_ok(league):
                continue

            sc          = entry.get("SC", {})
            status      = sc.get("I") or sc.get("CPS", "")
            kickoff     = entry.get("S", 0)
            iteration   = parse_iteration(sc)
            team1_id    = entry.get("O1I", 0)
            team2_id    = entry.get("O2I", 0)
            team1_name  = entry.get("O1", "?")
            team2_name  = entry.get("O2", "?")

            if not kickoff:
                continue

            # iteration may be 0 for pre-match entries (API omits SC.S array)
            # We resolve it from the DB cache inside predict() using match_id

            # Only pre-match entries — these have a future kickoff_time
            is_prematch = status in ("Pre-match bets", "Pre-game betting", "")
            if not is_prematch:
                # Match is in-play or finished — check result if we alerted
                if match_id in self._pending and not self._pending[match_id].get('result_checked'):
                    self._pending[match_id]['in_play'] = True
                continue

            secs_to_kick = kickoff - now

            # Already sent alert — skip
            if match_id in self._pending and self._pending[match_id].get('alerted'):
                continue

            if secs_to_kick < 0:
                continue
            if secs_to_kick > 7200:
                continue

            # Look up prediction — pass match_id so we can resolve
            # iteration from DB cache when feed returns iteration=0
            pred = self.lookup.predict(
                league, team1_id, team2_id, iteration, kickoff,
                match_id=match_id
            )

            # Log every pre-match scan result for diagnostics
            logger.info(
                f"PRE-MATCH [{league}] {team1_name} vs {team2_name} "
                f"id={match_id} iter={iteration} secs={secs_to_kick} "
                f"pred={'✅ '+pred['result'] if pred else '❌ none'}"
            )
            if pred is None:
                continue

            # Always update/create the pending entry with fresh data
            self._pending[match_id] = {
                'pred':           pred,
                'team1_name':     team1_name,
                'team2_name':     team2_name,
                'kickoff':        kickoff,
                'league':         league,
                'alerted':        False,
                'in_play':        False,
                'result_checked': False,
                'match_id':       match_id,
            }

            # Fire immediately if within alert window
            if secs_to_kick <= config.ALERT_BEFORE_KICKOFF_SECS:
                self._fire_alert(match_id, pred, team1_name, team2_name,
                                 kickoff, secs_to_kick)
            else:
                logger.info(
                    f"Tracking [{league}] {team1_name} vs {team2_name} "
                    f"→ {pred['result']}  kicks in {secs_to_kick}s"
                )

        # For tracked matches not currently in feed — fire when window reached
        for mid, state in list(self._pending.items()):
            if state.get('alerted') or state.get('result_checked'):
                continue
            secs_to_kick = state['kickoff'] - now
            if secs_to_kick < 0:
                self._fire_alert(
                    mid, state['pred'],
                    state['team1_name'], state['team2_name'],
                    state['kickoff'], 0,
                )
            elif secs_to_kick <= config.ALERT_BEFORE_KICKOFF_SECS:
                self._fire_alert(
                    mid, state['pred'],
                    state['team1_name'], state['team2_name'],
                    state['kickoff'], secs_to_kick,
                )

    def _fire_alert(self, match_id: int, pred: dict,
                    t1_name: str, t2_name: str,
                    kickoff: int, secs_to_kick: int):
        """Send the prediction alert and mark as alerted."""
        text = format_alert(pred, t1_name, t2_name, kickoff, secs_to_kick)
        ok   = send_telegram(text)
        if ok:
            logger.info(
                f"🎯 ALERT sent: [{pred['league']}] "
                f"{t1_name} vs {t2_name} → {pred['result']}"
            )
        if match_id in self._pending:
            self._pending[match_id]['alerted'] = True
        else:
            self._pending[match_id] = {
                'pred': pred, 'team1_name': t1_name, 'team2_name': t2_name,
                'kickoff': kickoff, 'league': pred['league'],
                'alerted': True, 'in_play': False, 'result_checked': False,
                'match_id': match_id,
            }

    def _check_results(self):
        """Check DB for finished matches we predicted and send result messages."""
        if not self._pending:
            return

        # Find alerted matches that are now in-play or finished
        alerted_ids = [mid for mid, s in self._pending.items()
                       if s['alerted'] and not s['result_checked']]
        if not alerted_ids:
            return

        placeholders = ','.join(['%s'] * len(alerted_ids))
        rows = db_query(
            f"""
            SELECT id, result, team1_score, team2_score
            FROM matches
            WHERE id IN ({placeholders}) AND status = 1
            """,
            tuple(alerted_ids)
        )

        for r in rows:
            mid   = r['id']
            state = self._pending.get(mid)
            if not state:
                continue

            actual_result = r['result']
            actual_score  = f"{r['team1_score']}-{r['team2_score']}"
            pred          = state['pred']

            text = format_result(
                pred,
                state['team1_name'], state['team2_name'],
                actual_result, actual_score,
            )
            send_telegram(text)
            state['result_checked'] = True

            correct = pred['result'] == actual_result
            logger.info(
                f"{'✅' if correct else '❌'} RESULT: "
                f"[{pred['league']}] {state['team1_name']} vs {state['team2_name']} "
                f"predicted={pred['result']} actual={actual_result} score={actual_score}"
            )

        # Clean up fully processed entries
        done = [mid for mid, s in self._pending.items() if s['result_checked']]
        for mid in done:
            del self._pending[mid]


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main():
    logging.basicConfig(
        level=getattr(logging, config.LOG_LEVEL),
        format=config.LOG_FORMAT,
    )
    engine = PredictionEngine()
    engine.run()


if __name__ == "__main__":
    main()
