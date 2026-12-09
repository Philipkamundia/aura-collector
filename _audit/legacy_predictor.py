# =============================================================================
# AURA — Prediction Engine
# =============================================================================
# result = lookup[(league, team1_id, team2_id, (iteration - base_iter) % 4)]
# =============================================================================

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

RESULT_LABEL = {"H": "🏠 HOME WIN", "D": "🤝 DRAW", "A": "✈️  AWAY WIN"}
RESULT_EMOJI = {"H": "🟢", "D": "🟡", "A": "🔴"}


def _h(text: str) -> str:
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


# ─────────────────────────────────────────────────────────────────────────────
# Database helpers
# ─────────────────────────────────────────────────────────────────────────────

def _db_query(sql, params=None):
    conn = psycopg2.connect(config.DATABASE_URL, connect_timeout=10)
    conn.autocommit = True
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(sql, params or ())
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


def _resolve_iteration(match_id: int) -> int:
    """Query the DB for the iteration of a specific match. Returns 0 on failure."""
    try:
        rows = _db_query("SELECT iteration FROM matches WHERE id = %s", (match_id,))
        return rows[0]['iteration'] if rows else 0
    except Exception as e:
        logger.debug(f"iter resolve failed for {match_id}: {e}")
        return 0


# ─────────────────────────────────────────────────────────────────────────────
# Phase lookup
# ─────────────────────────────────────────────────────────────────────────────

class PhaseLookup:

    def __init__(self):
        self._lock   = threading.Lock()
        self._table  = {}   # (lg, t1, t2, phase) → entry
        self._base   = {}   # lg → base_iteration
        self._iter_first = {}  # (lg, iter) → min kickoff_time
        self._id_cache   = {}  # match_id → iteration
        self._last_rebuild = 0

    def rebuild(self):
        logger.info("PhaseLookup: rebuilding…")

        rows = _db_query("""
            SELECT league, iteration, team1_id, team2_id,
                   result, team1_score, team2_score, kickoff_time
            FROM matches
            WHERE status=1 AND result IS NOT NULL
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
        """)

        # Also load id→iteration for all known matches
        all_rows = _db_query("""
            SELECT id, iteration FROM matches
            WHERE league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
        """)

        base = {}
        iter_kicks = defaultdict(list)
        for r in rows:
            lg = self._norm(r['league'])
            it = r['iteration']
            if lg not in base or it < base[lg]:
                base[lg] = it
            iter_kicks[(lg, it)].append(r['kickoff_time'])

        iter_first = {k: min(v) for k, v in iter_kicks.items()}

        table = defaultdict(lambda: defaultdict(list))
        for r in rows:
            lg    = self._norm(r['league'])
            phase = (r['iteration'] - base[lg]) % 4
            key   = (lg, r['team1_id'], r['team2_id'], phase)
            table[key][r['result']].append(f"{r['team1_score']}-{r['team2_score']}")

        final = {}
        conflicts = 0
        for key, rmap in table.items():
            if len(rmap) == 1:
                res = list(rmap.keys())[0]
                final[key] = {'result': res, 'count': len(rmap[res]),
                               'scores': rmap[res], 'conflict': False}
            else:
                best = max(rmap, key=lambda r: len(rmap[r]))
                conflicts += 1
                final[key] = {'result': best, 'count': len(rmap[best]),
                               'scores': rmap[best], 'conflict': True}

        id_cache = {r['id']: r['iteration'] for r in all_rows}

        with self._lock:
            self._table      = final
            self._base       = base
            self._iter_first = iter_first
            self._id_cache   = id_cache
            self._last_rebuild = time.time()

        logger.info(f"PhaseLookup: {len(final)} entries, {len(base)} leagues, "
                    f"{conflicts} conflicts")

    def _norm(self, league: str) -> str:
        return league.replace('FC 26.', '').replace(' Championship', '').strip()

    def get_cached_iteration(self, match_id: int) -> int:
        with self._lock:
            return self._id_cache.get(match_id, 0)

    def store_iteration(self, match_id: int, iteration: int):
        with self._lock:
            self._id_cache[match_id] = iteration

    def predict(self, league: str, team1_id: int, team2_id: int,
                iteration: int, kickoff_time: int) -> dict | None:
        with self._lock:
            lg = self._norm(league)
            if lg not in self._base or iteration == 0:
                return None

            phase = (iteration - self._base[lg]) % 4
            key   = (lg, team1_id, team2_id, phase)
            entry = self._table.get(key)
            if not entry or entry['conflict']:
                return None

            # Boundary check
            first_kick = self._iter_first.get((lg, iteration))
            if first_kick and kickoff_time < first_kick:
                return None

            return {
                'league': lg, 'team1_id': team1_id, 'team2_id': team2_id,
                'phase': phase, 'iteration': iteration,
                'result': entry['result'], 'count': entry['count'],
                'scores': entry['scores'],
            }

    def bases(self) -> dict:
        with self._lock:
            return dict(self._base)

    def needs_rebuild(self) -> bool:
        return time.time() - self._last_rebuild > 1800


# ─────────────────────────────────────────────────────────────────────────────
# Telegram
# ─────────────────────────────────────────────────────────────────────────────

def send_telegram(text: str) -> bool:
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        print(f"\n{'─'*50}\n{text}\n{'─'*50}")
        return True
    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={
            "chat_id": config.TELEGRAM_CHAT_ID,
            "text": text, "parse_mode": "HTML"
        }, timeout=10)
        resp.raise_for_status()
        return True
    except Exception as e:
        logger.error(f"Telegram failed: {e}")
        return False


def format_alert(pred, t1, t2, kickoff, secs):
    res   = pred['result']
    emoji = RESULT_EMOJI[res]
    label = RESULT_LABEL[res]
    kdt   = datetime.datetime.fromtimestamp(kickoff).strftime("%Y-%m-%d %H:%M")
    conf  = "HIGH" if pred['count'] >= 3 else ("MEDIUM" if pred['count'] == 2 else "LOW")
    sc    = pred['scores'][-1] if pred['scores'] else "?"
    stxt  = f"{secs//60}m {secs%60}s" if secs >= 60 else f"{secs}s"
    return "\n".join([
        "🎯 <b>AURA PREDICTION</b>", "",
        f"🏆 <b>{_h(pred['league'])}</b>",
        f"⚽ {_h(t1)} <b>vs</b> {_h(t2)}", "",
        f"{emoji} <b>Predicted: {label}</b>",
        f"📊 Phase {pred['phase']+1}/4  |  Seen {pred['count']}x before",
        f"💡 Confidence: {conf}  |  Past score: {_h(sc)}", "",
        f"⏰ Kickoff in {stxt}",
        f"🔁 Iteration {pred['iteration']}",
        f"🕐 {kdt}",
    ])


def format_result(pred, t1, t2, actual_result, actual_score):
    correct = pred['result'] == actual_result
    return "\n".join([
        f"{'✅' if correct else '❌'} <b>AURA RESULT</b>", "",
        f"🏆 {_h(pred['league'])}",
        f"⚽ {_h(t1)} vs {_h(t2)}",
        f"📋 Score: <b>{_h(actual_score)}</b>", "",
        f"🎯 Predicted: {RESULT_LABEL[pred['result']]}",
        f"📌 Actual:    {RESULT_LABEL[actual_result]}", "",
        "✅ <b>CORRECT</b>" if correct else "❌ <b>WRONG</b>",
    ])


# ─────────────────────────────────────────────────────────────────────────────
# API helpers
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
        except Exception:
            if attempt < config.MAX_RETRIES - 1:
                time.sleep(config.RETRY_DELAY)
    return None


def url_list() -> str:
    b, s, c, p, n = (config.API_BASE_URL, config.SPORTS_ID,
                     config.COUNTRY_ID, config.PARTNER_ID, config.GAMES_COUNT)
    return (f"{b}/service-api/LiveFeed/Get1x2_VZip"
            f"?sports={s}&count={n}&lng=en&gr=666&mode=4"
            f"&country={c}&partner={p}&getEmpty=true"
            f"&virtualSports=true&noFilterBlockEvent=true")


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

    def __init__(self):
        self.lookup   = PhaseLookup()
        self.shutdown = threading.Event()
        self._pending = {}

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT,  self._handle_shutdown)
            signal.signal(signal.SIGTERM, self._handle_shutdown)

    def _handle_shutdown(self, signum, frame):
        logger.info("Shutdown.")
        self.shutdown.set()
        if threading.current_thread().name == "MainThread":
            sys.exit(0)

    def run(self):
        logging.basicConfig(level=getattr(logging, config.LOG_LEVEL),
                            format=config.LOG_FORMAT)
        logger.info("=" * 60)
        logger.info("AURA Prediction Engine — starting")
        logger.info(f"Alert window: {config.ALERT_BEFORE_KICKOFF_SECS}s before kickoff")
        logger.info("=" * 60)

        self.lookup.rebuild()
        self._send_startup_summary()

        while not self.shutdown.is_set():
            try:
                if self.lookup.needs_rebuild():
                    self.lookup.rebuild()
                self._scan()
                self._check_results()
            except Exception as e:
                logger.error(f"Engine error: {e}", exc_info=True)
            self.shutdown.wait(timeout=config.SCAN_INTERVAL)

    def _send_startup_summary(self):
        lines = ["🚀 <b>AURA Prediction Engine started</b>", ""]
        with self.lookup._lock:
            league_counts = defaultdict(int)
            for (lg, t1, t2, ph) in self.lookup._table:
                league_counts[lg] += 1
        for lg in sorted(league_counts):
            lines.append(f"  📊 {_h(lg)}: {league_counts[lg]} matchups mapped")
        lines += ["", "Watching for upcoming matches…"]
        send_telegram("\n".join(lines))

    def _scan(self):
        data = api_get(url_list())
        if not data or "Value" not in data:
            return

        now = int(time.time())

        for entry in data["Value"]:
            match_id   = entry.get("I")
            league     = entry.get("L", "")
            if not match_id or not league_ok(league):
                continue

            sc         = entry.get("SC", {})
            status     = sc.get("I") or sc.get("CPS", "")
            kickoff    = entry.get("S", 0)
            iteration  = parse_iteration(sc)   # 0 for pre-match
            team1_id   = entry.get("O1I", 0)
            team2_id   = entry.get("O2I", 0)
            team1_name = entry.get("O1", "?")
            team2_name = entry.get("O2", "?")

            if not kickoff:
                continue

            is_prematch = status in ("Pre-match bets", "Pre-game betting", "")
            if not is_prematch:
                if match_id in self._pending and not self._pending[match_id].get('result_checked'):
                    self._pending[match_id]['in_play'] = True
                continue

            if match_id in self._pending and self._pending[match_id].get('alerted'):
                continue

            secs_to_kick = kickoff - now
            if secs_to_kick < 0 or secs_to_kick > 7200:
                continue

            # ── Resolve iteration for pre-match entries ──────────────────
            # The list endpoint omits SC.S before kickoff → iteration=0.
            # Order of resolution:
            #   1. In-memory cache (populated by collector or previous lookup)
            #   2. Direct DB query (outside any lock — safe and fast)
            if iteration == 0:
                iteration = self.lookup.get_cached_iteration(match_id)
            if iteration == 0:
                iteration = _resolve_iteration(match_id)
                if iteration:
                    self.lookup.store_iteration(match_id, iteration)

            if iteration == 0:
                logger.debug(f"Cannot resolve iter for {match_id} ({team1_name} vs {team2_name}) — skipping")
                continue
            # ─────────────────────────────────────────────────────────────

            pred = self.lookup.predict(league, team1_id, team2_id, iteration, kickoff)

            logger.info(
                f"PRE-MATCH [{league}] {team1_name} vs {team2_name} "
                f"id={match_id} iter={iteration} secs={secs_to_kick} "
                f"pred={'✅ '+pred['result'] if pred else '❌ none'}"
            )

            if pred is None:
                continue

            self._pending[match_id] = {
                'pred': pred, 'team1_name': team1_name, 'team2_name': team2_name,
                'kickoff': kickoff, 'league': league,
                'alerted': False, 'in_play': False,
                'result_checked': False, 'match_id': match_id,
            }

            if secs_to_kick <= config.ALERT_BEFORE_KICKOFF_SECS:
                self._fire_alert(match_id, pred, team1_name, team2_name, kickoff, secs_to_kick)
            else:
                logger.info(f"Tracking [{league}] {team1_name} vs {team2_name} "
                            f"→ {pred['result']}  kicks in {secs_to_kick}s")

        # Fire alerts for tracked matches that entered the window
        for mid, state in list(self._pending.items()):
            if state.get('alerted') or state.get('result_checked'):
                continue
            secs = state['kickoff'] - now
            if secs < 0:
                self._fire_alert(mid, state['pred'], state['team1_name'],
                                 state['team2_name'], state['kickoff'], 0)
            elif secs <= config.ALERT_BEFORE_KICKOFF_SECS:
                self._fire_alert(mid, state['pred'], state['team1_name'],
                                 state['team2_name'], state['kickoff'], secs)

    def _fire_alert(self, match_id, pred, t1, t2, kickoff, secs):
        text = format_alert(pred, t1, t2, kickoff, secs)
        ok   = send_telegram(text)
        if ok:
            logger.info(f"🎯 ALERT sent: [{pred['league']}] {t1} vs {t2} → {pred['result']}")
        if match_id in self._pending:
            self._pending[match_id]['alerted'] = True
        else:
            self._pending[match_id] = {
                'pred': pred, 'team1_name': t1, 'team2_name': t2,
                'kickoff': kickoff, 'league': pred['league'],
                'alerted': True, 'in_play': False,
                'result_checked': False, 'match_id': match_id,
            }

    def _check_results(self):
        alerted_ids = [mid for mid, s in self._pending.items()
                       if s['alerted'] and not s['result_checked']]
        if not alerted_ids:
            return

        ph = ','.join(['%s'] * len(alerted_ids))
        rows = _db_query(
            f"SELECT id, result, team1_score, team2_score FROM matches "
            f"WHERE id IN ({ph}) AND status=1",
            tuple(alerted_ids)
        )
        for r in rows:
            mid   = r['id']
            state = self._pending.get(mid)
            if not state:
                continue
            actual = r['result']
            score  = f"{r['team1_score']}-{r['team2_score']}"
            send_telegram(format_result(state['pred'], state['team1_name'],
                                        state['team2_name'], actual, score))
            state['result_checked'] = True
            correct = state['pred']['result'] == actual
            logger.info(
                f"{'✅' if correct else '❌'} RESULT: [{state['pred']['league']}] "
                f"{state['team1_name']} vs {state['team2_name']} "
                f"pred={state['pred']['result']} actual={actual} score={score}"
            )

        for mid in [m for m, s in self._pending.items() if s['result_checked']]:
            del self._pending[mid]


# ─────────────────────────────────────────────────────────────────────────────
# Entry point
# ─────────────────────────────────────────────────────────────────────────────

def main():
    logging.basicConfig(level=getattr(logging, config.LOG_LEVEL),
                        format=config.LOG_FORMAT)
    PredictionEngine().run()


if __name__ == "__main__":
    main()
