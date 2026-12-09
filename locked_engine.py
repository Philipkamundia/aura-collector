"""
AURA LOCKED ENGINE
==================
Scans the pre-match feed for team pairs whose finished history repeats one
outcome, prices that repetition against the market actually offering the
fixture, and sends one Telegram alert per match with the numbers attached.

A repeat is not treated as proof of anything. Every alert carries:
  - how many times the pair repeated,
  - the market's own probability for that repeat,
  - how likely *some* repeat of that length was for that pair by chance,
  - a base-rate-shrunk estimate of the repeat rate with a lower bound,
  - expected value at the price on offer.

Predictions persist in aura_predictions and are resolved from the matches
table, so accuracy claims survive a restart and can be audited with
    SELECT * FROM aura_pred_summary;
"""

import logging
import json
import math
import os
import signal
import threading
import time
import datetime
from collections import defaultdict

import requests
import psycopg2
import psycopg2.extras

import config
import pricing
from database import Database
from collector import parse_scheduler, url_detail, reconcile_open_rows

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
    "BTTS":        lambda o: 'Y' if o['team1_score'] > 0 and o['team2_score'] > 0 else 'N',
    "T1 clean":    lambda o: 'Y' if o['team2_score'] == 0 else 'N',
    "T2 clean":    lambda o: 'Y' if o['team1_score'] == 0 else 'N',
    "Exact score": lambda o: f"{o['team1_score']}-{o['team2_score']}",
    "Total goals": lambda o: str(o['total_goals']),
    "T1 score":    lambda o: str(o['team1_score']),
    "T2 score":    lambda o: str(o['team2_score']),
    "Margin":      lambda o: str(abs(o['team1_score'] - o['team2_score'])),
    "First goal":  lambda o: (None if o['first_goal_team'] is None
                              else ('T1' if o['first_goal_team'] == 1 else 'T2')),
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

MIN_STREAK = config.MIN_STREAK

# Pseudo-observations of the base rate used to shrink a streak. Four repeats of
# a 10% event raise the estimate of the repeat rate; they do not raise it to 1.
PRIOR_K = float(os.environ.get("PRIOR_K", "20"))
# 95% one-sided normal quantile used for the lower bound in grading.
BOUND_Z = 1.645

PREMATCH_STATUSES = ("Pre-match bets", "Pre-game betting", "")

# The same two teams appear in either order across a double round-robin, so
# history is only comparable after every observation is rewritten into one
# canonical orientation. These maps undo that rewrite for the live fixture.
FLIP_RESULT = {"H": "A", "A": "H", "D": "D"}
FLIP_FIRST_GOAL = {"T1": "T2", "T2": "T1"}
# Exact score is refused as unpriceable (odds_cs is the HT/FT 9-way), so this map
# only decides whether a locked scoreline is still expressible when the fixture
# arrives swapped: 3-0 shares its bucket with 3-1+, so those stop at the flip.
FLIP_SCORE = {"1-0": "0-1", "0-1": "1-0", "2-0": "0-2", "0-2": "2-0",
              "2-1": "1-2", "1-2": "2-1"}
FLIP_DIM = {"T1 clean": "T2 clean", "T2 clean": "T1 clean",
            "T1 score": "T2 score", "T2 score": "T1 score"}


def flip_dim_name(dim: str) -> str:
    """Dimension label as seen from the live fixture's orientation."""
    return FLIP_DIM.get(dim, dim)


def flip_value(dim: str, value: str):
    """
    Prediction value as seen from the live fixture's orientation, or None when
    the value cannot be expressed the other way round — which stops the engine
    alerting on a label it cannot price.
    """
    if dim == "Result":
        return FLIP_RESULT.get(value, value)
    if dim == "First goal":
        return FLIP_FIRST_GOAL.get(value, value)
    if dim == "Exact score":
        return FLIP_SCORE.get(value)
    return value



def canon(row, lo_id: int) -> dict:
    """
    Return the observation rewritten as if the lower team id were team 1, so a
    pair's whole history is comparable. Prices move with the teams: home odds
    for the canonical side are whichever side of the market that team actually
    occupied in the fixture.
    """
    if row['team1_id'] == lo_id:
        return row
    out = dict(row)
    out['team1_id'], out['team2_id'] = row['team2_id'], row['team1_id']
    out['team1_name'], out['team2_name'] = row['team2_name'], row['team1_name']
    out['team1_score'], out['team2_score'] = row['team2_score'], row['team1_score']
    out['result'] = FLIP_RESULT.get(row['result'], row['result'])
    if row['first_goal_team'] in (1, 2):
        out['first_goal_team'] = 3 - row['first_goal_team']
    for a, b in (("odds_home", "odds_away"),
                 ("implied_home", "implied_away"),
                 ("odds_win_nil_1", "odds_win_nil_2")):
        out[a], out[b] = row.get(b), row.get(a)
    # odds_fg_team1/team2 is the both-teams-score market, so it is symmetric and
    # must NOT be transposed — swapping it files "yes" as "no" on half the
    # flipped fixtures. odds_no_goal is likewise side-free. Correct-score buckets
    # are not symmetric, and the totals lines are quoted against the match
    # rather than a team, so only cs needs dropping.
    out['odds_cs'] = "{}"
    return out



def norm(lg: str) -> str:
    return lg.replace("FC 26.", "").replace(" Championship", "").strip()


def _h(text) -> str:
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _pct(x):
    return "n/a" if x is None else f"{100 * x:.1f}%"


def _num(x):
    return None if x is None else float(x)


# ─── DB access ────────────────────────────────────────────────────────────────

class ReusableDB:
    """
    One connection, re-opened when the pooler drops it. The previous version
    opened a fresh connection for every query, which is what made prediction
    writes fail against the Supabase pooler — and the failures were logged at
    debug level, so nothing appeared wrong.
    """

    def __init__(self):
        self._lock = threading.Lock()
        self._conn = None

    def _ensure(self):
        if self._conn is None:
            self._conn = psycopg2.connect(
                config.DATABASE_URL, connect_timeout=config.DB_CONNECT_TIMEOUT
            )
            self._conn.autocommit = True

    def _drop(self):
        if self._conn is not None:
            try:
                self._conn.close()
            except Exception:
                pass
            self._conn = None

    def _retry(self, fn):
        with self._lock:
            last = None
            for attempt in range(config.DB_QUERY_RETRIES):
                try:
                    self._ensure()
                    return fn(self._conn)
                except (psycopg2.OperationalError, psycopg2.InterfaceError) as e:
                    last = e
                    self._drop()
                    time.sleep(1.5 * (attempt + 1))
            raise last

    def rows(self, sql, params=None):
        def go(conn):
            cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
            cur.execute(sql, params or ())
            out = [dict(r) for r in cur.fetchall()]
            cur.close()
            return out
        return self._retry(go)

    def run(self, sql, params=None):
        def go(conn):
            cur = conn.cursor()
            cur.execute(sql, params or ())
            cur.close()
            return True
        return self._retry(go)

    def changed(self, sql, params=None):
        """Same as run(), but reports how many rows the statement touched."""
        def go(conn):
            cur = conn.cursor()
            cur.execute(sql, params or ())
            n = cur.rowcount
            cur.close()
            return n
        return self._retry(go)


db = ReusableDB()

STATUS_DDL = """
CREATE TABLE IF NOT EXISTS aura_engine_status (
    id         SMALLINT    PRIMARY KEY DEFAULT 1,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    state      JSONB       NOT NULL DEFAULT '{}'
)
"""


def ensure_status_table():
    db.run(STATUS_DDL)


def publish_status(state: dict):
    """
    Single-row heartbeat. The daily cross-check reports what the engine
    actually sees instead of recomputing it, so a stalled cache rebuild shows
    up as an old timestamp rather than a healthy-looking number.
    """
    db.run(
        "INSERT INTO aura_engine_status (id, updated_at, state) "
        "VALUES (1, NOW(), %s::jsonb) "
        "ON CONFLICT (id) DO UPDATE SET updated_at = NOW(), "
        "state = EXCLUDED.state",
        (json.dumps(state),),
    )

# ─── Telegram ────────────────────────────────────────────────────────────────

_session = requests.Session()
_session.headers.update({"User-Agent": "Mozilla/5.0", "Accept": "application/json"})


def send_telegram(text: str) -> bool:
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        logger.info("TELEGRAM NOT CONFIGURED — alert follows\n%s", text)
        return True
    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    for attempt in range(3):
        try:
            r = _session.post(url, json={
                "chat_id":    config.TELEGRAM_CHAT_ID,
                "text":       text,
                "parse_mode": "HTML",
                "disable_web_page_preview": True,
            }, timeout=10)
            if r.status_code == 429:
                retry_after = int(
                    (r.json().get("parameters") or {}).get("retry_after", 3)
                )
                time.sleep(retry_after + 1)
                continue
            r.raise_for_status()
            return True
        except Exception as e:
            logger.error(f"Telegram send failed ({attempt + 1}/3): {e}")
            time.sleep(2)
    return False


# ─── Statistics ───────────────────────────────────────────────────────────────

def shrink(n_obs, base_rate):
    """
    Posterior mean and 95% lower bound for the repeat rate after n_obs
    identical outcomes, starting from PRIOR_K pseudo-observations at base_rate.
    """
    n = n_obs + PRIOR_K
    p = (n_obs + base_rate * PRIOR_K) / n
    z2 = BOUND_Z * BOUND_Z
    centre = p + z2 / (2 * n)
    margin = BOUND_Z * math.sqrt(max(p * (1 - p) / n + z2 / (4 * n * n), 0.0))
    low = max(0.0, (centre - margin) / (1 + z2 / n))
    return p, low


def expected_value(p, odds):
    if p is None or odds is None or odds <= 1:
        return None
    return p * (odds - 1) - (1 - p)


def grade(estimate, low, implied, odds, repeat_p):
    """
    VALUE needs the lower bound of our estimate to clear the price, not just
    the point estimate. CYCLE marks a repeat that was never unlikely to begin
    with, which is most of them.
    """
    ev_point = expected_value(estimate, odds)
    ev_low = expected_value(low, odds)
    if odds is None:
        return "UNPRICED", ev_point
    if (ev_low is not None and ev_low > 0
            and implied is not None
            and estimate - implied >= config.EDGE_THRESHOLD):
        return "VALUE", ev_point
    if repeat_p is not None and repeat_p >= 0.10:
        return "CYCLE", ev_point
    if ev_point is not None and ev_point > 0:
        return "MARGINAL", ev_point
    return "NO_EDGE", ev_point


# ─── Locked pair builder ──────────────────────────────────────────────────────

ROW_COLUMNS = """
    id, league, iteration, kickoff_time, team1_id, team2_id,
    team1_name, team2_name, result, team1_score, team2_score,
    total_goals, first_goal_team,
    odds_home, odds_draw, odds_away,
    implied_home, implied_draw, implied_away,
    odds_total_lines, odds_btts_yes, odds_btts_no,
    odds_fg_team1, odds_fg_team2, odds_cs,
    odds_win_nil_1, odds_win_nil_2, odds_no_goal
"""


class LockedPairCache:
    """
    Rebuilds the repeat map whenever a league advances to a new iteration, and
    at least every CACHE_REBUILD_SECS.
    """

    def __init__(self):
        self._lock    = threading.Lock()
        self._pairs   = {}    # (league, lo team id, hi team id) → pair dict
        self._next    = {}    # lg → iteration the next season will use
        self._metrics = {}
        self._last_ts = 0

    @staticmethod
    def _obs_dim(row, dim):
        try:
            v = DIMS[dim](row)
        except Exception:
            return None
        return None if v is None else str(v)

    def rebuild(self):
        started = time.time()
        logger.info("LockedPairCache: rebuilding…")
        rows = db.rows(
            f"SELECT {ROW_COLUMNS} FROM matches "
            f"WHERE status = 1 AND result IS NOT NULL AND team1_id <> team2_id"
        )
        rows = [r for r in rows if config.is_analysable(r['league'])]

        leagues = set()
        pairs = defaultdict(list)
        next_iter = {}
        hits  = defaultdict(int)   # (lg|'*', dim, value) → observations
        denom = defaultdict(int)   # (lg|'*', dim)        → defined observations

        for r in rows:
            lg = norm(r['league'])
            leagues.add(lg)
            # Keyed on the unordered pair: a double round-robin lists the same
            # two teams home and away, and 2,542 of the 5,976 finished matches
            # were being filed under the mirror key and counted as no history.
            lo, hi = sorted((r['team1_id'], r['team2_id']))
            obs = canon(r, lo)
            pairs[(lg, lo, hi)].append(obs)
            it = obs['iteration'] or 0
            if it and (lg not in next_iter or it >= next_iter[lg]):
                next_iter[lg] = it + 1
            for dim in DIMS:
                v = self._obs_dim(obs, dim)
                if v is None:
                    continue
                for scope in (lg, '*'):
                    hits[(scope, dim, v)] += 1
                    denom[(scope, dim)] += 1

        def base_rate(lg, dim, value):
            for scope in (lg, '*'):
                d = denom.get((scope, dim), 0)
                if d >= 50:
                    return hits[(scope, dim, value)] / d
            return 0.5

        cache = {}
        stats = {'slots': 0, 'unpriced_slots': 0, 'expected_locks': 0.0,
                 'flippable': 0}

        for key, obs in pairs.items():
            if len(obs) < MIN_STREAK:
                continue
            obs.sort(key=lambda x: (x['iteration'], x['kickoff_time']))
            locked = self._locked_dims(key[0], obs, base_rate, stats)
            if locked:
                cache[key] = {
                    'dims':   locked,
                    'n':      len(obs),
                    'lo':     key[1],
                    't1name': obs[-1]['team1_name'],
                    't2name': obs[-1]['team2_name'],
                    'iters':  [o['iteration'] for o in obs],
                }

        with self._lock:
            self._pairs = cache
            self._next  = next_iter
            self._metrics = {
                'rows':           len(rows),
                'pairs':          len(cache),
                'slots':          stats['slots'],
                'unpriced_slots': stats['unpriced_slots'],
                'expected_locks': stats['expected_locks'],
                'flippable':      stats['flippable'],
                'dims':           sum(len(v['dims']) for v in cache.values()),
                'leagues':        len(leagues),
            }
            self._last_ts = time.time()

        m = self._metrics
        logger.info(
            "LockedPairCache: %d rows, %d leagues, %d repeating pairs, "
            "%d repeat slots | %d slots tested, %.1f repeats expected by "
            "chance, %d slots still expressible if the fixture is swapped "
            "(%.0fs)",
            m['rows'], m['leagues'], m['pairs'], m['dims'],
            m['slots'], m['expected_locks'], m['flippable'],
            time.time() - started,
        )

    def _locked_dims(self, lg, obs, base_rate, stats):
        """
        Dimensions on which every observation of this pair agrees. `stats`
        accumulates the multiplicity accounting that makes a repeat honest
        rather than impressive.
        """
        locked = {}
        for dim in DIMS:
            vals = [self._obs_dim(o, dim) for o in obs]
            if any(v is None for v in vals):
                continue
            stats['slots'] += 1
            repeat_p = pricing.run_probability(obs, dim)
            if repeat_p is None:
                stats['unpriced_slots'] += 1
            else:
                stats['expected_locks'] += repeat_p
            if len(set(vals)) != 1:
                continue
            value = vals[0]
            if flip_value(dim, value) is not None:
                stats['flippable'] += 1
            imps = [pricing.outcome_price(o, dim, value)[1] for o in obs]
            rate = base_rate(lg, dim, value)
            estimate, low = shrink(len(obs), rate)
            locked[dim] = {
                'value':     value,
                'streak':    len(obs),
                # A double round robin meets the same pair twice a season, and
                # the two orientations are now merged, so `streak` counts
                # meetings. Saying "6× in a row" alone implied six seasons.
                'seasons':   len({o.get('iteration') for o in obs}),
                'base_rate': rate,
                'p_model':   estimate,
                'p_low':     low,
                'p_seq':     pricing.sequence_surprise(imps),
                'repeat_p':  repeat_p,
            }
        return locked

    def get(self, league: str, t1_id: int, t2_id: int):
        lo, hi = sorted((t1_id, t2_id))
        with self._lock:
            return self._pairs.get((norm(league), lo, hi))

    def next_iteration(self, league: str):
        with self._lock:
            return self._next.get(norm(league))

    def metrics(self):
        with self._lock:
            return dict(self._metrics)

    def stats(self):
        with self._lock:
            return dict(self._pairs)

    def needs_rebuild(self):
        return time.time() - self._last_ts > config.CACHE_REBUILD_SECS


# ─── API helpers ─────────────────────────────────────────────────────────────

def api_get(url: str):
    """
    The feed host drops keep-alive sockets at random, which surfaces as a
    connection abort rather than an HTTP error. Retry, and rebuild the session
    once so a dead pooled socket is not reused.
    """
    global _session
    for attempt in range(config.MAX_RETRIES + 1):
        try:
            r = _session.get(url, timeout=config.API_TIMEOUT)
            r.raise_for_status()
            return r.json()
        except Exception as e:
            if attempt < config.MAX_RETRIES:
                if type(e).__name__ in ("ConnectionError", "ProtocolError"):
                    _session = requests.Session()
                    _session.headers.update(
                        {"User-Agent": "Mozilla/5.0", "Accept": "application/json"}
                    )
                time.sleep(config.RETRY_DELAY * (attempt + 1))
    return None


def feed_url():
    return (
        f"{config.API_BASE_URL}/service-api/LiveFeed/Get1x2_VZip"
        f"?sports={config.SPORTS_ID}&count=200&lng=en&gr=666&mode=4"
        f"&country={config.COUNTRY_ID}&partner={config.PARTNER_ID}"
        f"&getEmpty=true&virtualSports=true&noFilterBlockEvent=true"
    )


# ─── Alert formatting ─────────────────────────────────────────────────────────

def format_alert(league, t1, t2, kickoff, secs, iteration, expected_iter,
                 graded, metrics, price_source="unknown", flipped=False):
    dt   = datetime.datetime.fromtimestamp(kickoff).strftime("%H:%M")
    stxt = f"{secs // 60}m {secs % 60}s" if secs >= 60 else f"{secs}s"
    grades = {g['grade'] for g in graded}
    headline = ("💎 VALUE SIGNAL" if "VALUE" in grades
                else "🟡 MARGINAL EDGE" if "MARGINAL" in grades
                else "🔁 REPEAT — NO EDGE VS MARKET")

    lines = [
        f"<b>AURA {headline}</b>",
        "",
        f"🏆 <b>{_h(league)}</b>",
        f"⚽ {_h(t1)} <b>vs</b> {_h(t2)}",
        f"⏰ Kickoff in {stxt} at {dt}",
    ]
    if iteration and expected_iter and iteration != expected_iter:
        lines.append(f"🔁 Iteration {iteration} — next season is "
                     f"{expected_iter} (boundary)")
    else:
        lines.append(f"🔁 Iteration {iteration or '?'}")
    lines += ["", "─────────────────────"]
    if flipped:
        lines.append("🔄 History read with these two teams listed the other "
                     "way round; labels below follow this fixture.")

    for g in graded:
        human = RESULT_LABEL.get(g['value'], g['value'])
        seasons = g['raw'].get('seasons') or g['streak']
        # Meetings, not seasons: the same pair can be met home and away inside
        # one iteration, and a repeat across two orientations still counts once.
        run = (f"{g['streak']}× in a row" if seasons == g['streak']
               else f"{g['streak']}× in a row across {seasons} seasons")
        lines.append(f"📌 {DIM_LABEL.get(g['dim'], g['dim'])}: "
                     f"<b>{_h(human)}</b> — {run}")
        lines.append(f"   price {g['odds_text']} · market {g['implied']} · "
                     f"est {g['p_model']} (95% LB {g['p_low']})")
        lines.append(f"   EV/unit {g['ev']} · any-repeat chance {g['repeat_p']} "
                     f"· <b>{g['grade']}</b>")
        lines.append("")

    lines.append(f"💱 Price source: {price_source}")
    lines.append(
        f"{metrics.get('pairs', 0)} pairs × {metrics.get('slots', 0)} slots "
        f"tested: {metrics.get('expected_locks', 0):.1f} repeats of this length "
        f"were expected by chance."
    )
    lines.append("The streak is measured. The edge is not.")
    return "\n".join(lines)


def format_result(league, t1, t2, t1s, t2s, predictions, iteration):
    correct = [(d, pv, av) for d, pv, av, ok in predictions if ok]
    wrong   = [(d, pv, av) for d, pv, av, ok in predictions if not ok]
    icon    = "✅" if not wrong else ("⚠️" if correct else "❌")
    lines = [
        f"{icon} <b>AURA RESULT</b>",
        "",
        f"🏆 {_h(league)}",
        f"⚽ {_h(t1)} {t1s}-{t2s} {_h(t2)}",
        f"🔁 Iteration {iteration}",
        "",
    ]
    if correct:
        lines.append("✅ <b>REPEATED:</b>")
        for d, pv, av in correct:
            lines.append(f"   {DIM_LABEL.get(d, d)}: {pv}")
    if wrong:
        if correct:
            lines.append("")
        lines.append("❌ <b>BROKE:</b>")
        for d, pv, av in wrong:
            lines.append(f"   {DIM_LABEL.get(d, d)}: predicted {pv}, actual {av}")
    return "\n".join(lines)


def format_break_warning(iteration, league, breaks):
    by_pair = {}
    for t1, t2, dim, pred, actual in breaks:
        by_pair.setdefault((t1, t2), []).append((dim, pred, actual))
    lines = [
        "🚨 <b>REPEAT BREAK — CHECK COLLECTION</b>",
        "",
        f"🔁 Iteration {iteration}  |  League: {_h(league)}",
        f"⚠️  {len(by_pair)} repeating pairs broke together",
        "",
    ]
    for (t1, t2), items in list(by_pair.items())[:8]:
        dim, pred, actual = items[0]
        more = f"  (+{len(items) - 1} more markets)" if len(items) > 1 else ""
        lines.append(f"  ❌ {_h(t1)} vs {_h(t2)}  |  {dim}: "
                     f"{pred} → {actual}{more}")
    lines += [
        "",
        "Simultaneous breaks are what a reseed looks like — but they are also "
        "what independent repeats look like when they end. Treat this as a "
        "collection check, not proof of a regime change.",
    ]
    return "\n".join(lines)


# ─── Main engine ─────────────────────────────────────────────────────────────

class LockedEngine:

    def __init__(self):
        self.cache    = LockedPairCache()
        self.shutdown = threading.Event()
        self._watch   = {}   # match_id → candidate metadata
        self._alerted = {}   # match_id → set of dims already alerted
        self._alerts_sent = 0
        self._expired = 0
        self._last_beat = 0
        self._last_reconcile = 0
        self._last_reconcile_stats = None
        self._writer = None          # Database handle, opened only if needed
        self._last_iter_snapshot = None

        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT,  self._stop)
            signal.signal(signal.SIGTERM, self._stop)

    def _stop(self, *_):
        logger.info("Shutting down.")
        self.shutdown.set()

    def run(self):
        logger.info("=" * 60)
        logger.info(f"AURA Locked Engine  —  MIN_STREAK={MIN_STREAK} "
                    f"PRIOR_K={PRIOR_K}")
        logger.info("=" * 60)
        if not config.DATABASE_URL:
            logger.error("DATABASE_URL is unset — export it or put it in .env. "
                         "Refusing to guess a local Postgres.")
            raise SystemExit(1)
        try:
            ensure_status_table()
        except Exception as e:
            logger.warning(f"status table unavailable: {e}")
        self.cache.rebuild()
        self._heartbeat(force=True)
        self._recover_alerted()
        self._send_startup()
        self._last_iter_snapshot = self._current_iter_signature()

        while not self.shutdown.is_set():
            try:
                sig = self._current_iter_signature()
                if sig != self._last_iter_snapshot:
                    logger.info("New iteration detected — rebuilding cache")
                    self.cache.rebuild()
                    self._last_iter_snapshot = sig
                elif self.cache.needs_rebuild():
                    self.cache.rebuild()
                self._scan()
                self._resolve()
                self._prune()
                self._reconcile()
                self._expire()
                self._heartbeat()
            except Exception as e:
                logger.error(f"Engine error: {e}", exc_info=True)
            self.shutdown.wait(timeout=config.SCAN_INTERVAL)

    # ── state ─────────────────────────────────────────────────────────────────

    def _reconcile(self):
        """
        Close matches the collector's own monitors lost.

        Every observation the cache learns from comes from a finished row, so a
        match stranded at status=0 is not just a health warning — it is a
        missing meeting in a pair's round robin, which is the exact sequence the
        repeat signal is measured on. The collector's process is the right owner
        of this work, but it runs an older build than this file, so the sweep
        runs here too and is idempotent either way.
        """
        now = time.time()
        if now - self._last_reconcile < config.RECONCILE_SECS:
            return
        self._last_reconcile = now
        try:
            if self._writer is None:
                # Held for the life of the process: main.py clears the Database
                # singleton when it restarts the collector thread, and asking
                # again per sweep would open a second connection pool.
                self._writer = Database(config.DATABASE_URL)
            stats = reconcile_open_rows(self._writer)
        except Exception as e:
            logger.warning(f"reconcile skipped: {e}")
            return
        self._last_reconcile_stats = stats
        if stats["finished"] or stats["voided"]:
            logger.info(
                "Reconciled %d stale open rows: %d closed from the feed, "
                "%d marked unresolved, %d still in play",
                stats["open"], stats["finished"], stats["voided"],
                stats["still_running"],
            )

    def _heartbeat(self, force=False):
        # The scan loop runs every few seconds; a write per scan would be pure
        # database noise, so the row is refreshed at most once a minute.
        now = time.time()
        if not force and now - self._last_beat < 60:
            return
        self._last_beat = now
        state = {
            'min_streak':   MIN_STREAK,
            'prior_k':      PRIOR_K,
            'edge_floor':   config.EDGE_THRESHOLD,
            'alerts_sent':  self._alerts_sent,
            'expired':      self._expired,
            'watching':     len(self._watch),
            'pid':          os.getpid(),
        }
        if self._last_reconcile_stats:
            state['reconciled'] = self._last_reconcile_stats
        state.update(self.cache.metrics())
        try:
            publish_status(state)
        except Exception as e:
            logger.warning(f"heartbeat failed: {e}")

    def _current_iter_signature(self) -> str:
        try:
            rows = db.rows(
                "SELECT league, MAX(iteration) AS cur_iter FROM matches "
                "WHERE status = 1 GROUP BY league"
            )
            keep = [r for r in rows if config.is_analysable(r['league'])]
            return "|".join(f"{norm(r['league'])}:{r['cur_iter']}"
                            for r in sorted(keep, key=lambda x: x['league']))
        except Exception as e:
            logger.warning(f"iteration signature unavailable: {e}")
            return ""

    def _recover_alerted(self):
        """A restart must not alert twice on the same fixture."""
        try:
            cutoff = int(time.time()) - 86400
            rows = db.rows(
                "SELECT match_id, array_agg(DISTINCT dim_name) AS dims "
                "FROM aura_predictions WHERE kickoff_time > %s GROUP BY match_id",
                (cutoff,),
            )
            for r in rows:
                self._alerted[r['match_id']] = set(r['dims'])
            if rows:
                logger.info(f"Recovered alert state for {len(rows)} fixtures.")
        except Exception as e:
            logger.warning(f"could not recover alert state: {e}")

    def _prune(self):
        now = int(time.time())
        for mid in [m for m, meta in self._watch.items()
                    if now - meta['kickoff'] > config.STALE_MATCH_SECS]:
            del self._watch[mid]
            self._alerted.pop(mid, None)

    # ── startup summary ───────────────────────────────────────────────────────

    def _send_startup(self):
        stats = self.cache.stats()
        metrics = self.cache.metrics()
        by_lg = defaultdict(int)
        for (lg, _, _) in stats:
            by_lg[lg] += 1

        lines = [
            "🚀 <b>AURA Locked Engine started</b>",
            f"🔁 Repeat required: {MIN_STREAK} iterations",
            "",
            f"📊 <b>{metrics.get('pairs', 0)} repeating pairs  |  "
            f"{metrics.get('dims', 0)} market slots</b>",
            f"🧪 {metrics.get('slots', 0)} pair/dimension slots tested",
            f"🎲 {metrics.get('expected_locks', 0):.1f} repeats expected by chance",
            "",
        ]
        for lg in sorted(by_lg):
            lines.append(f"  [{_h(lg)}]: {by_lg[lg]} pairs")
        if not config.TELEGRAM_CHAT_ID or not config.TELEGRAM_BOT_TOKEN:
            lines += ["", "⚠️ TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID unset — "
                          "alerts are logged only."]
        lines += ["", "Watching pre-match feed…"]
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
            if "FC 26" not in league or not config.is_analysable(league):
                continue

            sc      = entry.get("SC", {}) or {}
            status  = sc.get("I") or sc.get("CPS", "")
            kickoff = entry.get("S", 0)
            t1_id   = entry.get("O1I", 0)
            t2_id   = entry.get("O2I", 0)

            if not kickoff or t1_id == t2_id:
                continue

            info = self.cache.get(league, t1_id, t2_id)
            if not info:
                continue

            t1_name = entry.get("O1", "?")
            t2_name = entry.get("O2", "?")

            if status not in PREMATCH_STATUSES:
                if abs(kickoff - now) < 600:
                    logger.info(
                        f"REPEAT SKIPPED (not pre-match): [{norm(league)}] "
                        f"{t1_name} vs {t2_name} status='{status}' "
                        f"secs={kickoff - now}"
                    )
                continue

            secs = kickoff - now
            if secs < -60 or secs > 7200:
                continue

            logger.info(
                f"REPEAT FEED HIT: [{norm(league)}] {t1_name} vs {t2_name} "
                f"secs={secs} dims={len(info['dims'])}"
            )

            self._watch[match_id] = {
                'league':  norm(league),
                't1':      t1_name,
                't2':      t2_name,
                't1_id':   t1_id,
                't2_id':   t2_id,
                'kickoff': kickoff,
            }

            if secs <= config.ALERT_BEFORE_KICKOFF_SECS:
                self._fire(match_id, secs)

    def _price_row(self, match_id, ge):
        """
        A row shaped like `matches` so pricing.outcome_price can read live and
        stored prices through the same code path.

        Order of preference: an open pre-match quote, then a suspended quote at
        the alert moment (still the market's own number, just locked), then the
        row the collector stored. A feed hiccup must not silently downgrade an
        alert to "price —".
        """
        locked = {}
        if ge:
            live = pricing.parse_odds(ge)
            if pricing.has_price(live):
                return live, "pre-match"
            locked = pricing.parse_odds(ge, allow_locked=True)
            if pricing.has_price(locked):
                return locked, "locked-at-alert"

        stored = db.rows(
            f"SELECT {ROW_COLUMNS} FROM matches WHERE id = %s", (match_id,)
        )
        if stored and pricing.has_price(stored[0]):
            return stored[0], "stored"

        return locked, "unavailable"

    def _fire(self, match_id, secs):
        if match_id in self._alerted:
            return
        meta = self._watch.get(match_id)
        if not meta:
            return
        info = self.cache.get(meta['league'], meta['t1_id'], meta['t2_id'])
        if not info:
            return

        # The list feed carries no SC.S scheduler block, so the iteration and
        # the live prices both have to come from the detail endpoint. Its game
        # object sits under "Value", exactly like the collector expects.
        payload = api_get(url_detail(match_id)) or {}
        detail = payload.get("Value", {}) or {}
        sc   = detail.get("SC", {}) or {}
        ge   = detail.get("GE", []) or []
        expected_iter = self.cache.next_iteration(meta['league'])
        iteration = parse_scheduler(sc).get('iteration') or expected_iter or 0

        prices, price_source = self._price_row(match_id, ge)

        # The cache holds each pair in one canonical orientation. The live
        # fixture may name the two teams the other way round, so the label and
        # the value are translated back before anything is priced or stored.
        flipped = meta['t1_id'] != info['lo']

        graded = []
        refused = []
        for dim_name in sorted(info['dims']):
            if dim_name in pricing.REFUSED_DIMS:
                # Counted in the history, never alerted: the columns that would
                # price it quote a different event (see pricing.outcome_price).
                refused.append(dim_name)
                continue
            d = info['dims'][dim_name]
            value = d['value']
            if flipped:
                value = flip_value(dim_name, value)
                if value is None:
                    logger.info(
                        f"[{match_id}] {dim_name}={d['value']} has no equivalent "
                        f"in this orientation — skipped"
                    )
                    continue
                dim_name = flip_dim_name(dim_name)
            odds, implied, basis = pricing.outcome_price(prices, dim_name, value)
            label, ev_point = grade(d['p_model'], d['p_low'], implied, odds,
                                    d['repeat_p'])
            graded.append({
                'dim':       dim_name,
                'value':     value,
                'streak':    d['streak'],
                'odds':      _num(odds),
                'odds_text': "—" if odds is None else f"{odds:.2f}",
                'implied':   _pct(implied),
                'implied_n': implied,
                'p_model':   _pct(d['p_model']),
                'p_low':     _pct(d['p_low']),
                'repeat_p':  _pct(d['repeat_p']),
                'ev':        "n/a" if ev_point is None else f"{ev_point:+.3f}",
                'ev_point':  ev_point,
                'grade':     label,
                'basis':     basis,
                'raw':       d,
            })

        if not graded:
            extra = " (refused: %s)" % ", ".join(sorted(refused)) if refused else ""
            logger.info(f"[{match_id}] no locked dimension was alertable"
                        f"{extra} — no alert")
            self._alerted[match_id] = set()
            return

        text = format_alert(meta['league'], meta['t1'], meta['t2'],
                            meta['kickoff'], secs, iteration, expected_iter,
                            graded, self.cache.metrics(), price_source, flipped)
        if not send_telegram(text):
            logger.error(f"alert not delivered for {match_id}")
            return

        logger.info(
            f"🔁 ALERT [{meta['league']}] {meta['t1']} vs {meta['t2']} "
            f"iter={iteration} dims={len(graded)} secs={secs} "
            f"price={price_source} grades={sorted({g['grade'] for g in graded})}"
        )
        self._alerted[match_id] = {g['dim'] for g in graded}
        self._save_predictions(match_id, meta, iteration, graded)
        self._alerts_sent += 1
        self._heartbeat(force=True)

    # ── persistence ───────────────────────────────────────────────────────────

    def _save_predictions(self, match_id, meta, iteration, graded):
        saved = 0
        for g in graded:
            d = g['raw']
            edge = (d['p_model'] - g['implied_n']
                    if g['implied_n'] is not None else None)
            try:
                db.run(
                    """
                    INSERT INTO aura_predictions
                        (match_id, league, iteration, team1_name, team2_name,
                         kickoff_time, dim_name, predicted_value, prior_streak,
                         odds, implied, p_model, p_base, edge, ev,
                         signal_grade, price_basis)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,
                            %s,%s,%s,%s,%s,%s,%s,%s)
                    ON CONFLICT (match_id, dim_name) DO NOTHING
                    """,
                    (match_id, meta['league'], iteration, meta['t1'], meta['t2'],
                     meta['kickoff'], g['dim'], g['value'], d['streak'],
                     g['odds'], g['implied_n'], d['p_model'], d['base_rate'],
                     edge, g['ev_point'], g['grade'], g['basis']),
                )
                saved += 1
            except Exception as e:
                logger.error(f"save_predictions({match_id}, {g['dim']}): {e}")
        logger.info(f"stored {saved}/{len(graded)} predictions for {match_id}")

    # ── resolution ────────────────────────────────────────────────────────────

    def _resolve(self):
        """
        Resolve open predictions from the database rather than from memory, so
        a restart mid-fixture cannot leave a prediction permanently uncounted.
        """
        rows = db.rows("""
            SELECT p.id, p.match_id, p.dim_name, p.predicted_value,
                   p.signal_grade, p.odds, p.p_model,
                   m.league, m.iteration, m.team1_name, m.team2_name,
                   m.team1_score, m.team2_score, m.total_goals,
                   m.first_goal_team, m.result
            FROM aura_predictions p
            JOIN matches m ON m.id = p.match_id
            WHERE p.correct IS NULL AND m.status = 1
            ORDER BY m.kickoff_time
            LIMIT 400
        """)
        if not rows:
            return

        by_match = defaultdict(list)
        for r in rows:
            by_match[r['match_id']].append(r)

        iter_breaks = defaultdict(list)
        messages = []
        resolved = 0

        for mid, preds in by_match.items():
            head = preds[0]
            lg = norm(head['league'])
            results = []
            for p in preds:
                fn = DIMS.get(p['dim_name'])
                if fn is None:
                    continue
                try:
                    actual = fn(p)
                except Exception:
                    actual = None
                if actual is None:
                    db.run("UPDATE aura_predictions SET actual_value='VOID', "
                           "resolved_at=NOW() WHERE id=%s", (p['id'],))
                    continue
                actual_str = str(actual)
                ok = actual_str == str(p['predicted_value'])
                results.append((p['dim_name'], p['predicted_value'], actual_str, ok))
                db.run("UPDATE aura_predictions SET actual_value=%s, correct=%s, "
                       "resolved_at=NOW() WHERE id=%s",
                       (actual_str, ok, p['id']))
                resolved += 1
                if not ok:
                    iter_breaks[(lg, p['iteration'])].append(
                        (head['team1_name'], head['team2_name'],
                         p['dim_name'], p['predicted_value'], actual_str)
                    )
            if results:
                messages.append((lg, head['team1_name'], head['team2_name'],
                                 head['team1_score'], head['team2_score'],
                                 results, head['iteration']))

        for msg in messages[-5:]:
            send_telegram(format_result(*msg))
            time.sleep(1)

        for (lg, it), breaks in iter_breaks.items():
            broken_pairs = {(b[0], b[1]) for b in breaks}
            if len(broken_pairs) >= 3:
                send_telegram(format_break_warning(it, lg, breaks))
                logger.warning(
                    f"🚨 {len(broken_pairs)} repeating pairs broke in "
                    f"[{lg}] iter={it}"
                )

        logger.info(f"resolved {resolved} predictions across {len(messages)} fixtures")

    def _expire(self):
        """
        Retire predictions that can never be judged.

        _resolve() only reads fixtures that reached status=1, so an alert whose
        row has no matches record at all — or was marked unresolved — stayed
        open forever. An open row is not neutral: it hides in the "awaiting a
        result" count and keeps the sample denominator dishonest. A real match
        is finished ~14 minutes after kickoff (measured over the whole table),
        so anything still unfinished long after kickoff is a capture failure,
        not a pending result. Marked VOID it is excluded from the hit rate and
        becomes visible in the report as collector loss.
        """
        try:
            n = db.changed("""
                UPDATE aura_predictions p
                   SET actual_value = 'VOID', resolved_at = NOW()
                  FROM aura_predictions q
                  LEFT JOIN matches m ON m.id = q.match_id
                 WHERE p.id = q.id
                   AND q.correct IS NULL
                   AND q.resolved_at IS NULL
                   AND COALESCE(m.status, -1) <> 1
                   AND COALESCE(to_timestamp(q.kickoff_time), q.alerted_at)
                       < NOW() - make_interval(secs => %s)
            """, (config.RESOLVE_GRACE_SECS,))
        except Exception as e:
            logger.warning(f"expire skipped: {e}")
            return
        self._expired += n
        if n:
            logger.warning(
                f"🚫 {n} predictions voided — their fixtures never produced "
                f"a finished row (collector loss, not a wrong call)"
            )


# ─── Entry point ─────────────────────────────────────────────────────────────

def main():
    LockedEngine().run()


if __name__ == "__main__":
    main()
