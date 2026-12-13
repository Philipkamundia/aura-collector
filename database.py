# =============================================================================
# AURA — Database Layer (PostgreSQL / Supabase)
# =============================================================================
#
# Uses psycopg2 with a simple connection-pool of size 1 per process.
# All queries use %s positional placeholders (psycopg2 style).
# goal_data is stored as JSONB — Postgres handles atomic array appends natively.
# =============================================================================

import json
import logging
import sys
import threading
import time
from contextlib import contextmanager

import psycopg2
import psycopg2.extras
import psycopg2.pool

import config

logger = logging.getLogger(__name__)


def place_missing_goals(goal_data, t1: int, t2: int, minute: int,
                        elapsed: int, source: str = "detail",
                        extra: dict = None, half: int = None) -> list:
    """
    The goal entries a live frame implies but the stored log does not hold.

    A frame reports a scoreline, not an event list, so when it is ahead by more
    than one goal the only honest statement about timing is a spread: the goals
    are placed evenly across the interval since the last stored one and tagged
    est=1. Interleaving alternates sides so a 1-2 burst does not read as three
    straight goals for one team, and the newest goal — the single one whose
    clock the frame genuinely observed — keeps the frame's own minute.

    Returns [] when the log already reconciles, and when it holds more goals
    than the frame claims: inventing negative entries to match a score the feed
    no longer reports is worse than leaving the history for finish_match.
    """
    gd = list(goal_data or [])
    have1 = sum(1 for g in gd if g.get("T") == 1)
    have2 = sum(1 for g in gd if g.get("T") == 2)
    miss1, miss2 = int(t1) - have1, int(t2) - have2
    if miss1 < 0 or miss2 < 0:
        return []
    miss = miss1 + miss2
    if not miss:
        return []

    last_m = max([int(g.get("M") or 0) for g in gd], default=0)
    last_s = max([int(g.get("S") or 0) for g in gd], default=0)
    order, a, b = [], miss1, miss2
    while a > 0 or b > 0:
        if a >= b:
            order.append(1)
            a -= 1
        else:
            order.append(2)
            b -= 1
    hi_m = max(last_m, minute)
    hi_s = max(last_s, elapsed or 0)

    out = []
    for i, team in enumerate(order):
        if miss == 1:
            m, s, est = minute, elapsed or 0, 0
        else:
            frac = (i + 1) / (miss + 1)
            m = min(90, int(round(last_m + (hi_m - last_m) * frac)))
            s = int(round(last_s + (hi_s - last_s) * frac))
            est = 1
        out.append({"T": team, "M": m, "S": s,
                    "H": (half if miss == 1 and half in (1, 2)
                          else (1 if m <= 45 else 2)),
                    "src": source, **(extra or {}),
                    **({"est": est} if est else {})})
    return out


# ---------------------------------------------------------------------------
# Schema DDL
# ---------------------------------------------------------------------------

CREATE_MATCHES = """
CREATE TABLE IF NOT EXISTS matches (
    -- identity & sequencing
    id               BIGINT      PRIMARY KEY,
    tourney_id       INTEGER     NOT NULL DEFAULT 0,
    iteration        INTEGER     NOT NULL DEFAULT 0,
    -- slot_index: position within the tourney's parallel schedule (0-based,
    -- ordered by kickoff_time). Stable across iterations for the same team pairing.
    slot_index       SMALLINT    NOT NULL DEFAULT 0,
    game_version     TEXT        NOT NULL DEFAULT '',
    league           TEXT        NOT NULL DEFAULT '',
    league_id        INTEGER     NOT NULL DEFAULT 0,
    kickoff_time     BIGINT      NOT NULL DEFAULT 0,

    -- teams
    team1_id         INTEGER     NOT NULL DEFAULT 0,
    team2_id         INTEGER     NOT NULL DEFAULT 0,
    team1_name       TEXT        NOT NULL DEFAULT '',
    team2_name       TEXT        NOT NULL DEFAULT '',

    -- result (populated on finish)
    team1_score      SMALLINT    NOT NULL DEFAULT 0,
    team2_score      SMALLINT    NOT NULL DEFAULT 0,
    total_goals      SMALLINT    GENERATED ALWAYS AS (team1_score + team2_score) STORED,
    result           CHAR(1)     DEFAULT NULL,          -- 'H' | 'D' | 'A'

    -- goal sequence: [{T,M,H}, ...]
    goal_data        JSONB       NOT NULL DEFAULT '[]',
    first_goal_team  SMALLINT    DEFAULT NULL,
    first_goal_min   SMALLINT    DEFAULT NULL,

    -- pre-match odds snapshot
    odds_home        NUMERIC(7,4) DEFAULT NULL,
    odds_draw        NUMERIC(7,4) DEFAULT NULL,
    odds_away        NUMERIC(7,4) DEFAULT NULL,

    -- totals — all O/U lines stored as JSONB: [{line, over, under}, ...]
    odds_total_lines JSONB        DEFAULT '[]',
    -- main line extracted flat for fast querying
    odds_total_line  NUMERIC(5,2) DEFAULT NULL,
    odds_over        NUMERIC(7,4) DEFAULT NULL,
    odds_under       NUMERIC(7,4) DEFAULT NULL,

    odds_hcap_line   NUMERIC(5,2) DEFAULT NULL,
    odds_hcap_home   NUMERIC(7,4) DEFAULT NULL,
    odds_hcap_away   NUMERIC(7,4) DEFAULT NULL,
    odds_btts_yes    NUMERIC(7,4) DEFAULT NULL,
    odds_btts_no     NUMERIC(7,4) DEFAULT NULL,

    -- half-time result (G=5): T=184 home, T=185 draw, T=186 away, T=187 no goal
    odds_ht_home     NUMERIC(7,4) DEFAULT NULL,
    odds_ht_draw     NUMERIC(7,4) DEFAULT NULL,
    odds_ht_away     NUMERIC(7,4) DEFAULT NULL,
    odds_ht_nogoal   NUMERIC(7,4) DEFAULT NULL,

    -- half-time / full-time (G=18): T=188 HH, T=189 DD, T=190 AA
    odds_htft_hh     NUMERIC(7,4) DEFAULT NULL,
    odds_htft_dd     NUMERIC(7,4) DEFAULT NULL,
    odds_htft_aa     NUMERIC(7,4) DEFAULT NULL,

    -- team to score first (G=43): T=504 team1, T=505 team2
    odds_first_team1 NUMERIC(7,4) DEFAULT NULL,
    odds_first_team2 NUMERIC(7,4) DEFAULT NULL,

    -- draw at half-time (G=44): T=506 yes, T=507 no
    odds_ht_draw_yes NUMERIC(7,4) DEFAULT NULL,
    odds_ht_draw_no  NUMERIC(7,4) DEFAULT NULL,

    -- win to nil (G=20): T=388 team1 P=1, T=389 team2 P=1, T=390 0-0 P=1
    odds_win_nil_1   NUMERIC(7,4) DEFAULT NULL,
    odds_win_nil_2   NUMERIC(7,4) DEFAULT NULL,
    odds_no_goal     NUMERIC(7,4) DEFAULT NULL,

    -- correct score (G=11) — stored as JSONB: {T: odds, ...}
    -- T=15 1-0, T=16 2-0, T=17 3-0, T=18 0-1, T=19 1-1,
    -- T=20 0-2, T=21 3-1+, T=22 2-1, T=23 0-0
    odds_cs          JSONB        DEFAULT '{}',

    -- first goal market (G=19): T=180 team1, T=181 team2
    odds_fg_team1    NUMERIC(7,4) DEFAULT NULL,
    odds_fg_team2    NUMERIC(7,4) DEFAULT NULL,

    -- derived (margin-removed implied probabilities)
    overround        NUMERIC(8,6) DEFAULT NULL,
    implied_home     NUMERIC(8,6) DEFAULT NULL,
    implied_draw     NUMERIC(8,6) DEFAULT NULL,
    implied_away     NUMERIC(8,6) DEFAULT NULL,

    -- in-play signal
    max_odd_locks    SMALLINT    NOT NULL DEFAULT 0,

    -- timing
    -- elapsed_seconds: SC.TS at the moment "Match finished" was detected
    -- 5400 = exactly 90 min; higher = extra time / stoppage
    elapsed_seconds  INTEGER     DEFAULT NULL,

    -- housekeeping
    -- status 0 = being watched, 1 = finished (result usable),
    --            3 = fixture left the feed without a finish frame, so the
    --            scoreline on the row is a part-game number and must never be
    --            counted as a result.
    status           SMALLINT    NOT NULL DEFAULT 0,
    void_reason      TEXT        DEFAULT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_updated     TIMESTAMPTZ NOT NULL DEFAULT NOW()
)
"""

CREATE_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_status    ON matches (status)",
    "CREATE INDEX IF NOT EXISTS idx_league    ON matches (league)",
    "CREATE INDEX IF NOT EXISTS idx_tourney   ON matches (tourney_id, iteration)",
    "CREATE INDEX IF NOT EXISTS idx_slot      ON matches (tourney_id, slot_index, iteration)",
    "CREATE INDEX IF NOT EXISTS idx_teams     ON matches (team1_id, team2_id)",
    "CREATE INDEX IF NOT EXISTS idx_kickoff   ON matches (kickoff_time)",
    "CREATE INDEX IF NOT EXISTS idx_iteration ON matches (iteration)",
    "CREATE INDEX IF NOT EXISTS idx_result    ON matches (result) WHERE status = 1",
    "CREATE INDEX IF NOT EXISTS idx_vi        ON matches (vi) WHERE vi IS NOT NULL",
]

# ---------------------------------------------------------------------------
# Append-only price history
# ---------------------------------------------------------------------------
# `matches` keeps one row per fixture and later polls overwrite the price
# columns in place, so line movement is unmeasurable from it: there is no
# before-and-after, only whatever the last write happened to be. This table is
# the other half — one row per (fixture, moment), holding the whole board as the
# feed quoted it, including the groups `matches` never parses (double chance,
# the correct-score grid, exact total goals, each team's own goal line).
#
# The grid is stored keyless as [[G, T, P, C, B], ...] because the group ids
# carry no names in the payload and every leg is keyed by (G, T, P) anyway.
# Prices stay raw: de-vigging is a choice the analysis makes, not the capture.
CREATE_SNAPSHOTS = """
CREATE TABLE IF NOT EXISTS odds_snapshots (
    match_id       BIGINT      NOT NULL,
    -- time the payload arrived, from the collector's clock
    at             TIMESTAMPTZ NOT NULL,
    kickoff_time   BIGINT      NOT NULL DEFAULT 0,
    -- feed phase at this instant: "Pre-game betting", "1st half", ...
    phase          TEXT        NOT NULL DEFAULT '',
    live           SMALLINT    NOT NULL DEFAULT 0,
    game_seconds   INT         NOT NULL DEFAULT 0,
    minute         SMALLINT    NOT NULL DEFAULT 0,
    score1         SMALLINT,
    score2         SMALLINT,
    n_legs         SMALLINT    NOT NULL DEFAULT 0,
    n_locked       SMALLINT    NOT NULL DEFAULT 0,
    -- one board: [[G, T, P, C, B], ...] for every leg the feed quoted.
    -- json, not jsonb: a board is ~500 numbers and jsonb re-encodes each as a
    -- numeric datum, which tripled the stored size in _audit/snapshot_layout.py.
    grid           JSON        NOT NULL,
    PRIMARY KEY (match_id, at)
)
"""

SNAPSHOT_INDEXES = [
    # pruning and "everything captured in this window" both scan on time
    "CREATE INDEX IF NOT EXISTS idx_snap_at   ON odds_snapshots (at)",
    "CREATE INDEX IF NOT EXISTS idx_snap_live ON odds_snapshots (at) WHERE live = 1",
]

# Auto-update last_updated on every row change
CREATE_FUNCTION = """
CREATE OR REPLACE FUNCTION set_last_updated()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    NEW.last_updated = NOW();
    RETURN NEW;
END;
$$
"""

CREATE_TRIGGER = """
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgname = 'trg_last_updated'
        AND tgrelid = 'matches'::regclass
    ) THEN
        CREATE TRIGGER trg_last_updated
        BEFORE UPDATE ON matches
        FOR EACH ROW EXECUTE FUNCTION set_last_updated();
    END IF;
END;
$$
"""

# Schema migrations — applied automatically to existing databases
MIGRATIONS = [
    ("odds_total_lines", "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_total_lines JSONB DEFAULT '[]'"),
    ("odds_ht_home",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_ht_home     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_ht_draw",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_ht_draw     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_ht_away",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_ht_away     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_ht_nogoal",   "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_ht_nogoal   NUMERIC(7,4) DEFAULT NULL"),
    ("odds_htft_hh",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_htft_hh     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_htft_dd",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_htft_dd     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_htft_aa",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_htft_aa     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_first_team1", "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_first_team1 NUMERIC(7,4) DEFAULT NULL"),
    ("odds_first_team2", "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_first_team2 NUMERIC(7,4) DEFAULT NULL"),
    ("odds_ht_draw_yes", "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_ht_draw_yes NUMERIC(7,4) DEFAULT NULL"),
    ("odds_ht_draw_no",  "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_ht_draw_no  NUMERIC(7,4) DEFAULT NULL"),
    ("odds_win_nil_1",   "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_win_nil_1   NUMERIC(7,4) DEFAULT NULL"),
    ("odds_win_nil_2",   "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_win_nil_2   NUMERIC(7,4) DEFAULT NULL"),
    ("odds_no_goal",     "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_no_goal     NUMERIC(7,4) DEFAULT NULL"),
    ("odds_cs",          "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_cs          JSONB DEFAULT '{}'"),
    ("odds_fg_team1",    "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_fg_team1    NUMERIC(7,4) DEFAULT NULL"),
    ("odds_fg_team2",    "ALTER TABLE matches ADD COLUMN IF NOT EXISTS odds_fg_team2    NUMERIC(7,4) DEFAULT NULL"),
    ("elapsed_seconds",  "ALTER TABLE matches ADD COLUMN IF NOT EXISTS elapsed_seconds  INTEGER DEFAULT NULL"),
    ("slot_index",       "ALTER TABLE matches ADD COLUMN IF NOT EXISTS slot_index       SMALLINT NOT NULL DEFAULT 0"),
    ("void_reason",      "ALTER TABLE matches ADD COLUMN IF NOT EXISTS void_reason      TEXT"),
    ("vi",               "ALTER TABLE matches ADD COLUMN IF NOT EXISTS vi              TEXT"),
]


# ---------------------------------------------------------------------------
# Database class
# ---------------------------------------------------------------------------

class Database:
    """
    Thread-safe PostgreSQL wrapper backed by a psycopg2 SimpleConnectionPool.

    Pool size 1–4: enough for the collector's threading model (one writer
    at a time per match monitor) without exhausting Supabase's free-tier
    connection limit.
    """

    _instances: dict = {}
    _class_lock = threading.Lock()

    def __new__(cls, dsn: str = ""):
        key = dsn or "default"
        with cls._class_lock:
            if key not in cls._instances:
                instance = super().__new__(cls)
                instance._initialized = False
                cls._instances[key] = instance
        return cls._instances[key]

    def __init__(self, dsn: str = ""):
        if self._initialized:
            return
        self._dsn  = dsn or config.DATABASE_URL
        self._lock = threading.Lock()
        self._connect()
        self._initialized = True

    # ── connection ────────────────────────────────────────────────────────────

    def _connect(self):
        if not self._dsn:
            raise ValueError(
                "DATABASE_URL is not set. "
                "Export it as an environment variable before starting."
            )

        for attempt in range(3):
            try:
                self._pool = psycopg2.pool.ThreadedConnectionPool(
                    minconn=2,
                    maxconn=20,
                    dsn=self._dsn,
                )
                # Verify connectivity
                conn = self._pool.getconn()
                conn.autocommit = True
                conn.cursor().execute("SELECT 1")
                self._pool.putconn(conn)

                self._setup_schema()
                logger.info("PostgreSQL database ready.")
                return

            except psycopg2.OperationalError as e:
                logger.warning(f"Connection attempt {attempt + 1} failed: {e}")
                time.sleep(3)

        logger.error("Could not connect to PostgreSQL after 3 attempts — raising.")
        raise ConnectionError("PostgreSQL unavailable after 3 attempts")

    # ── schema ────────────────────────────────────────────────────────────────

    def _setup_schema(self):
        with self.cursor() as cur:
            cur.execute(CREATE_MATCHES)

            # Columns before indexes. idx_vi is a partial index on a column this
            # build introduces, and CREATE INDEX on a missing column aborts the
            # whole schema step: the collector thread then crash-loops from boot
            # and writes nothing at all, while the predictor thread — a separate
            # thread in the same process — keeps writing and hides the outage.
            cur.execute("""
                SELECT column_name
                FROM information_schema.columns
                WHERE table_name = 'matches'
            """)
            existing = {r["column_name"] for r in cur.fetchall()}
            for col_name, alter_sql in MIGRATIONS:
                if col_name not in existing:
                    cur.execute(alter_sql)
                    logger.info(f"Migration: added column '{col_name}'")

            for idx in CREATE_INDEXES:
                cur.execute(idx)
            cur.execute(CREATE_FUNCTION)
            cur.execute(CREATE_TRIGGER)
            cur.execute(CREATE_SNAPSHOTS)
            for idx in SNAPSHOT_INDEXES:
                cur.execute(idx)

            # The first build of this table stored the board as jsonb, which
            # costs ~3x what the same board costs as json. Cheap to convert, and
            # the table is empty in every deployment that reaches this line.
            cur.execute("""
                SELECT data_type FROM information_schema.columns
                WHERE table_name = 'odds_snapshots' AND column_name = 'grid'
            """)
            row = cur.fetchone()
            if row and row["data_type"] == "jsonb":
                cur.execute("ALTER TABLE odds_snapshots "
                            "ALTER COLUMN grid TYPE json USING (grid::text)::json")
                logger.info("Migration: odds_snapshots.grid jsonb -> json")

        logger.debug("Schema ready.")

    # ── cursor context manager ────────────────────────────────────────────────

    @contextmanager
    def cursor(self):
        """
        Yields a psycopg2 RealDictCursor inside a transaction.
        Retries up to 5 times with backoff if the pool is momentarily exhausted.
        Commits on success, rolls back on exception.
        Returns the connection to the pool afterwards.
        """
        conn = None
        for attempt in range(5):
            try:
                conn = self._pool.getconn()
                # A transaction pooler closes idle sockets without warning.
                # Handing a dead one back to the pool gives every later caller
                # the same broken socket, so writes fail permanently — which is
                # how finished matches stayed status=0. Discard and re-open.
                if conn.closed:
                    logger.warning("pooled connection is closed — replacing it")
                    self._pool.putconn(conn, close=True)
                    conn = None
                    continue
                break
            except psycopg2.pool.PoolError:
                if attempt < 4:
                    time.sleep(0.2 * (attempt + 1))
                else:
                    raise
        if conn is None:
            raise psycopg2.OperationalError(
                "no usable pooled connection after 5 attempts")
        conn.autocommit = False
        cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
        try:
            yield cur
            conn.commit()
        except Exception:
            try:
                conn.rollback()
            except Exception:
                pass
            raise
        finally:
            cur.close()
            # Returning a socket the server already killed would poison the
            # pool for every later caller.
            self._pool.putconn(conn, close=conn.closed)

    # ── writes ────────────────────────────────────────────────────────────────

    def upsert_match(self, data: dict) -> bool:
        """
        Insert a new match row on first contact.
        ON CONFLICT DO NOTHING so a re-scan never overwrites.
        """
        data.setdefault("vi", None)
        sql = """
        INSERT INTO matches (
            id, tourney_id, iteration, slot_index, game_version,
            league, league_id, kickoff_time,
            team1_id, team2_id, team1_name, team2_name,
            team1_score, team2_score,
            odds_home, odds_draw, odds_away,
            odds_total_lines, odds_total_line, odds_over, odds_under,
            odds_hcap_line, odds_hcap_home, odds_hcap_away,
            odds_btts_yes, odds_btts_no,
            odds_ht_home, odds_ht_draw, odds_ht_away, odds_ht_nogoal,
            odds_htft_hh, odds_htft_dd, odds_htft_aa,
            odds_first_team1, odds_first_team2,
            odds_ht_draw_yes, odds_ht_draw_no,
            odds_win_nil_1, odds_win_nil_2, odds_no_goal,
            odds_cs, odds_fg_team1, odds_fg_team2,
            overround, implied_home, implied_draw, implied_away, vi
        ) VALUES (
            %(id)s, %(tourney_id)s, %(iteration)s, %(slot_index)s, %(game_version)s,
            %(league)s, %(league_id)s, %(kickoff_time)s,
            %(team1_id)s, %(team2_id)s, %(team1_name)s, %(team2_name)s,
            %(team1_score)s, %(team2_score)s,
            %(odds_home)s, %(odds_draw)s, %(odds_away)s,
            %(odds_total_lines)s, %(odds_total_line)s, %(odds_over)s, %(odds_under)s,
            %(odds_hcap_line)s, %(odds_hcap_home)s, %(odds_hcap_away)s,
            %(odds_btts_yes)s, %(odds_btts_no)s,
            %(odds_ht_home)s, %(odds_ht_draw)s, %(odds_ht_away)s, %(odds_ht_nogoal)s,
            %(odds_htft_hh)s, %(odds_htft_dd)s, %(odds_htft_aa)s,
            %(odds_first_team1)s, %(odds_first_team2)s,
            %(odds_ht_draw_yes)s, %(odds_ht_draw_no)s,
            %(odds_win_nil_1)s, %(odds_win_nil_2)s, %(odds_no_goal)s,
            %(odds_cs)s, %(odds_fg_team1)s, %(odds_fg_team2)s,
            %(overround)s, %(implied_home)s, %(implied_draw)s, %(implied_away)s, %(vi)s
        )
        ON CONFLICT (id) DO NOTHING
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, data)
            return True
        except Exception as e:
            logger.error(f"upsert_match({data.get('id')}): {e}")
            return False

    def backfill_odds(self, match_id: int, odds: dict) -> bool:
        """
        Fill in odds columns that are still NULL (missed on first contact
        because the match was already in-play when first seen).
        Only updates columns that are currently NULL — never overwrites
        a value already captured.
        """
        sql = """
        UPDATE matches SET
            odds_home        = COALESCE(odds_home,        %(odds_home)s),
            odds_draw        = COALESCE(odds_draw,        %(odds_draw)s),
            odds_away        = COALESCE(odds_away,        %(odds_away)s),
            odds_total_lines = CASE WHEN odds_total_lines = '[]'::jsonb
                                    THEN %(odds_total_lines)s::jsonb
                                    ELSE odds_total_lines END,
            odds_total_line  = COALESCE(odds_total_line,  %(odds_total_line)s),
            odds_over        = COALESCE(odds_over,        %(odds_over)s),
            odds_under       = COALESCE(odds_under,       %(odds_under)s),
            odds_hcap_line   = COALESCE(odds_hcap_line,   %(odds_hcap_line)s),
            odds_hcap_home   = COALESCE(odds_hcap_home,   %(odds_hcap_home)s),
            odds_hcap_away   = COALESCE(odds_hcap_away,   %(odds_hcap_away)s),
            odds_btts_yes    = COALESCE(odds_btts_yes,    %(odds_btts_yes)s),
            odds_btts_no     = COALESCE(odds_btts_no,     %(odds_btts_no)s),
            odds_ht_home     = COALESCE(odds_ht_home,     %(odds_ht_home)s),
            odds_ht_draw     = COALESCE(odds_ht_draw,     %(odds_ht_draw)s),
            odds_ht_away     = COALESCE(odds_ht_away,     %(odds_ht_away)s),
            odds_ht_nogoal   = COALESCE(odds_ht_nogoal,   %(odds_ht_nogoal)s),
            odds_htft_hh     = COALESCE(odds_htft_hh,     %(odds_htft_hh)s),
            odds_htft_dd     = COALESCE(odds_htft_dd,     %(odds_htft_dd)s),
            odds_htft_aa     = COALESCE(odds_htft_aa,     %(odds_htft_aa)s),
            odds_first_team1 = COALESCE(odds_first_team1, %(odds_first_team1)s),
            odds_first_team2 = COALESCE(odds_first_team2, %(odds_first_team2)s),
            odds_ht_draw_yes = COALESCE(odds_ht_draw_yes, %(odds_ht_draw_yes)s),
            odds_ht_draw_no  = COALESCE(odds_ht_draw_no,  %(odds_ht_draw_no)s),
            odds_win_nil_1   = COALESCE(odds_win_nil_1,   %(odds_win_nil_1)s),
            odds_win_nil_2   = COALESCE(odds_win_nil_2,   %(odds_win_nil_2)s),
            odds_no_goal     = COALESCE(odds_no_goal,     %(odds_no_goal)s),
            odds_cs          = CASE WHEN odds_cs = '{}'::jsonb
                                    THEN %(odds_cs)s::jsonb
                                    ELSE odds_cs END,
            odds_fg_team1    = COALESCE(odds_fg_team1,    %(odds_fg_team1)s),
            odds_fg_team2    = COALESCE(odds_fg_team2,    %(odds_fg_team2)s),
            overround        = COALESCE(overround,        %(overround)s),
            implied_home     = COALESCE(implied_home,     %(implied_home)s),
            implied_draw     = COALESCE(implied_draw,     %(implied_draw)s),
            implied_away     = COALESCE(implied_away,     %(implied_away)s)
        WHERE id = %(id)s
        """
        try:
            payload = dict(odds)
            payload["id"] = match_id
            with self.cursor() as cur:
                cur.execute(sql, payload)
            return True
        except Exception as e:
            logger.error(f"backfill_odds({match_id}): {e}")
            return False

    def sync_live_state(self, match_id: int, t1: int, t2: int, minute: int,
                        elapsed: int, vi: str = None, source: str = "detail",
                        extra: dict = None, half: int = None) -> int:
        """
        Reconcile goal_data against a live frame, appending only the goals the
        database does not already hold. Returns how many were added.

        Two things this replaces. `record_goal` incremented the score column and
        appended blindly, so two callers seeing the same delta stored the goal
        twice; and every caller stamped the frame's own minute, so a monitor that
        only looked again after a burst wrote all of those goals at one clock.
        Both writers now go through one row lock, and a burst is spread over the
        interval since the last stored goal and tagged est=1, because the frame
        genuinely cannot say when each of them landed.

        `vi` is the feed's own fixture counter ("xgame7_<n>"), which the detail
        payload only starts serving about an hour after kickoff — the games list
        carries it from the first live frame, so this is the one place it lands.
        """
        t1, t2 = int(t1 or 0), int(t2 or 0)
        minute = int(minute or 0)
        try:
            with self.cursor() as cur:
                if vi:
                    cur.execute(
                        "UPDATE matches SET vi = %s "
                        "WHERE id = %s AND vi IS DISTINCT FROM %s",
                        (vi, match_id, vi),
                    )
                cur.execute(
                    "SELECT goal_data, team1_score, team2_score, status FROM matches "
                    "WHERE id = %s FOR UPDATE",
                    (match_id,),
                )
                row = cur.fetchone()
                if not row:
                    return 0
                if row["status"] != 0:
                    # status 1 is a settled result and 3 was judged untrustworthy
                    # and left out of the finished set on purpose. Neither is a
                    # late frame's to rewrite, downward especially.
                    return 0
                gd = row["goal_data"]
                if isinstance(gd, str):
                    gd = json.loads(gd or "[]")
                fresh = place_missing_goals(gd, t1, t2, minute, elapsed,
                                            source=source, extra=extra,
                                            half=half)
                if fresh:
                    gd = list(gd or []) + fresh
                    cur.execute(
                        "UPDATE matches SET goal_data = %s::jsonb, "
                        "team1_score = %s, team2_score = %s WHERE id = %s",
                        (json.dumps(gd), t1, t2, match_id),
                    )
                    return len(fresh)
                if (row["team1_score"], row["team2_score"]) != (t1, t2) and \
                        (t1 + t2) >= ((row["team1_score"] or 0)
                                      + (row["team2_score"] or 0)):
                    # Score columns behind the log with no goal to add — a
                    # writer died between the append and the increment.
                    cur.execute(
                        "UPDATE matches SET team1_score = %s, team2_score = %s "
                        "WHERE id = %s", (t1, t2, match_id))
                return 0
        except Exception as e:
            logger.error(f"sync_live_state({match_id}): {e}")
            return 0

    def record_goal(self, match_id: int, goal: dict) -> bool:
        """
        Atomically append a goal to goal_data (JSONB) and increment
        the scorer's score column — single UPDATE, no read-modify-write.
        """
        team_col = "team1_score" if goal["T"] == 1 else "team2_score"
        sql = f"""
        UPDATE matches
        SET goal_data  = goal_data || %s::jsonb,
            {team_col} = {team_col} + 1
        WHERE id = %s
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (json.dumps([goal]), match_id))
            return True
        except Exception as e:
            logger.error(f"record_goal({match_id}): {e}")
            return False

    def finish_match(self, match_id: int, api_t1: int = None, api_t2: int = None, elapsed: int = None) -> bool:
        """
        Mark match finished and populate derived columns.

        api_t1 / api_t2 — the final scores direct from the API.
        These override whatever is in the DB, ensuring the result is correct
        even when goals were missed between polls.
        """
        row = self.get_match(match_id)
        if not row:
            return False

        goals  = row["goal_data"] if isinstance(row["goal_data"], list) \
                 else json.loads(row["goal_data"])

        # Use API scores if provided, fall back to what's in the DB
        t1 = api_t1 if api_t1 is not None else row["team1_score"]
        t2 = api_t2 if api_t2 is not None else row["team2_score"]

        result = "H" if t1 > t2 else ("A" if t2 > t1 else "D")
        fgt    = goals[0]["T"] if goals else None
        fgm    = goals[0]["M"] if goals else None

        sql = """
        UPDATE matches
        SET status          = 1,
            team1_score     = %s,
            team2_score     = %s,
            result          = %s,
            first_goal_team = %s,
            first_goal_min  = %s,
            elapsed_seconds = %s
        WHERE id = %s
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (t1, t2, result, fgt, fgm, elapsed, match_id))
            logger.info(
                f"Finished: [{match_id}] "
                f"{row['team1_name']} {t1}–{t2} {row['team2_name']} "
                f"({result}) iter={row['iteration']} tourney={row['tourney_id']}"
            )
            return True
        except Exception as e:
            logger.error(f"finish_match({match_id}): {e}")
            return False

    def update_odd_locks(self, match_id: int, count: int) -> bool:
        """Keep the peak odd-lock count for this match."""
        sql = """
        UPDATE matches
        SET max_odd_locks = GREATEST(max_odd_locks, %s)
        WHERE id = %s
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (count, match_id))
            return True
        except Exception as e:
            logger.error(f"update_odd_locks({match_id}): {e}")
            return False

    def touch(self, match_id: int) -> bool:
        """
        Record that a monitor is still watching this fixture.

        Without it a goalless half is indistinguishable from a row nobody owns
        any more, because every other write is event-driven.
        """
        sql = "UPDATE matches SET last_updated = NOW() WHERE id = %s"
        try:
            with self.cursor() as cur:
                cur.execute(sql, (match_id,))
            return True
        except Exception as e:
            logger.error(f"touch({match_id}): {e}")
            return False

    def void_match(self, match_id: int, reason: str) -> bool:
        """
        Mark a fixture that left the feed without a finish frame.

        status = 3 keeps it out of the finished set — its scoreline is a
        part-game number, not a result — while leaving the goals we did see
        available for auditing why the capture missed the end.
        """
        sql = """
        UPDATE matches SET status = 3, void_reason = %s
        WHERE id = %s AND status = 0
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (reason, match_id))
                return cur.rowcount > 0
        except Exception as e:
            logger.error(f"void_match({match_id}): {e}")
            return False

    def reactivate(self, match_id: int) -> bool:
        """Undo a void when the feed starts serving the fixture again."""
        sql = """
        UPDATE matches SET status = 0, void_reason = NULL
        WHERE id = %s AND status = 3
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (match_id,))
                return cur.rowcount > 0
        except Exception as e:
            logger.error(f"reactivate({match_id}): {e}")
            return False

    def record_snapshot(self, match_id: int, grid: list, *, phase: str = "",
                        live: int = 0, game_seconds: int = 0, minute: int = 0,
                        score1=None, score2=None, kickoff_time: int = 0,
                        n_locked: int = 0) -> bool:
        """
        Append one whole price board for one fixture.

        Nothing is derived here and nothing is overwritten: `at` is the server
        clock, so a repeat of the same instant cannot collide, and a failed
        write costs one snapshot rather than corrupting a row.
        """
        sql = """
        INSERT INTO odds_snapshots (
            match_id, at, kickoff_time, phase, live, game_seconds, minute,
            score1, score2, n_legs, n_locked, grid
        ) VALUES (
            %s, NOW(), %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::json
        )
        ON CONFLICT (match_id, at) DO NOTHING
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (
                    match_id, kickoff_time or 0, (phase or "")[:40],
                    1 if live else 0, game_seconds or 0, minute or 0,
                    score1, score2, len(grid), n_locked,
                    json.dumps(grid, separators=(",", ":")),
                ))
            return True
        except Exception as e:
            logger.error(f"record_snapshot({match_id}): {e}")
            return False

    def snapshot_cost(self) -> dict:
        """
        What the history is costing right now, so the cadence gets tuned from
        the deployed numbers instead of a guess. Deliberately cheap: it runs
        hourly inside the collector, so the averages come from the most recent
        rows and `disk_bytes` is the relation size, not a scan. `mean_bytes` is
        the stored size of a board, i.e. after TOAST compression.
        """
        sql = """
        SELECT count(*)::bigint                                       AS rows,
               pg_total_relation_size('odds_snapshots')::bigint        AS disk_bytes,
               coalesce((SELECT avg(pg_column_size(grid)) FROM
                          (SELECT grid FROM odds_snapshots
                           ORDER BY at DESC LIMIT 5000) s), 0)::float  AS mean_bytes,
               coalesce((SELECT avg(n_legs) FROM
                          (SELECT n_legs FROM odds_snapshots
                           ORDER BY at DESC LIMIT 5000) s), 0)::float  AS mean_legs,
               (SELECT count(DISTINCT match_id) FROM odds_snapshots
                 WHERE at > NOW() - interval '24 hours')::bigint       AS fixtures_24h,
               (SELECT min(at) FROM odds_snapshots)                    AS first_at,
               (SELECT max(at) FROM odds_snapshots)                    AS last_at
        FROM odds_snapshots
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql)
                row = cur.fetchone()
                return dict(row) if row else {}
        except Exception as e:
            logger.error(f"snapshot_cost: {e}")
            return {}

    def snapshot_bytes(self) -> int:
        """
        Useful bytes in the history: rows x the stored size of a recent sample.

        This is what the budget is measured against rather than
        pg_total_relation_size, because a DELETE leaves the file at its
        high-water mark until autovacuum gets to it. Driving a prune loop off the
        file size would therefore keep deleting until the table was empty.
        """
        sql = """
        SELECT (SELECT count(*) FROM odds_snapshots) *
               coalesce((SELECT avg(pg_column_size(grid)) FROM
                          (SELECT grid FROM odds_snapshots
                           ORDER BY at DESC LIMIT 5000) s), 0) AS bytes
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql)
                row = cur.fetchone()
                return int(row["bytes"]) if row else 0
        except Exception as e:
            logger.error(f"snapshot_bytes: {e}")
            return 0

    def database_size(self) -> int:
        """
        Total bytes of the database, not of one table.

        `pg_database_size` is the only disk number that reflects the quota the
        provider enforces, and it is worth reading because the useful-bytes
        estimate for the snapshots cannot see the rest of the cluster. Returns 0
        when the query fails, which reads as "room available" to the caller.
        """
        try:
            with self.cursor() as cur:
                cur.execute("SELECT pg_database_size(current_database()) AS bytes")
                row = cur.fetchone()
                return int(row["bytes"]) if row else 0
        except Exception as e:
            logger.error(f"database_size: {e}")
            return 0

    def prune_snapshots(self, retention_days: int, max_bytes: int,
                        batch_rows: int = 50_000, max_batches: int = 20) -> dict:
        """
        Keep the history bounded, because this table is the only thing in the
        project that grows without limit.

        Age goes first (a snapshot older than the retention window has no
        analysis left that wants it). Then, if the relation is still over the
        byte budget, the oldest rows go until it is not — the budget is what
        protects the database, the retention is what protects the analysis.
        """
        out = {"age_deleted": 0, "budget_deleted": 0, "batches": 0}
        try:
            # `cur.rowcount` is gone once the block closes, so the batch size is
            # read inside it.
            def drop(pred):
                total = 0
                for _ in range(max_batches):
                    with self.cursor() as cur:
                        cur.execute(f"""
                        WITH victims AS (
                            SELECT match_id, at FROM odds_snapshots
                            WHERE {pred}
                            ORDER BY at
                            LIMIT %s
                        )
                        DELETE FROM odds_snapshots s
                        USING victims v
                        WHERE s.match_id = v.match_id AND s.at = v.at
                        """, (batch_rows,))
                        n = cur.rowcount
                    total += n
                    out["batches"] += 1
                    if n < batch_rows:
                        break
                return total

            if retention_days:
                out["age_deleted"] = drop(
                    "at < NOW() - make_interval(days => %d)" % max(1, int(retention_days)))
            if max_bytes:
                for _ in range(max_batches):
                    if self.snapshot_bytes() <= max_bytes:
                        break
                    with self.cursor() as cur:
                        cur.execute("""
                        WITH victims AS (
                            SELECT match_id, at FROM odds_snapshots
                            ORDER BY at LIMIT %s
                        )
                        DELETE FROM odds_snapshots s
                        USING victims v
                        WHERE s.match_id = v.match_id AND s.at = v.at
                        """, (batch_rows,))
                        n = cur.rowcount
                    out["budget_deleted"] += n
                    out["batches"] += 1
                    if n < batch_rows:
                        break
            return out
        except Exception as e:
            logger.error(f"prune_snapshots: {e}")
            return out

    # ── reads ─────────────────────────────────────────────────────────────────

    def open_rows(self, older_than_secs: int = 0) -> list:
        """
        Rows still marked live, oldest write first.

        `age` is seconds since the last write, so a row only looks stale here
        if no monitor touched it either — which is the case reconcile_open_rows
        is meant to find.
        """
        sql = """
        SELECT id, team1_score, team2_score, status,
               EXTRACT(EPOCH FROM (NOW() - last_updated))::int AS age
        FROM matches
        WHERE status = 0
          AND EXTRACT(EPOCH FROM (NOW() - last_updated)) >= %s
        ORDER BY age DESC
        """
        try:
            with self.cursor() as cur:
                cur.execute(sql, (older_than_secs,))
                return [dict(r) for r in cur.fetchall()]
        except Exception as e:
            logger.error(f"open_rows: {e}")
            return []

    def get_match(self, match_id: int) -> dict | None:
        """Return match row as dict or None."""
        try:
            with self.cursor() as cur:
                cur.execute("SELECT * FROM matches WHERE id = %s", (match_id,))
                row = cur.fetchone()
                return dict(row) if row else None
        except Exception as e:
            logger.error(f"get_match({match_id}): {e}")
            return None

    def get_active_ids(self) -> list:
        """Return IDs of all in-progress matches."""
        try:
            with self.cursor() as cur:
                cur.execute("SELECT id FROM matches WHERE status = 0")
                return [r["id"] for r in cur.fetchall()]
        except Exception as e:
            logger.error(f"get_active_ids: {e}")
            return []

    def is_finished(self, match_id: int) -> bool:
        try:
            with self.cursor() as cur:
                cur.execute(
                    "SELECT status FROM matches WHERE id = %s", (match_id,)
                )
                row = cur.fetchone()
                return bool(row and row["status"] == 1)
        except Exception:
            return False

    # ── teardown ──────────────────────────────────────────────────────────────

    def close(self):
        try:
            self._pool.closeall()
            logger.info("Database connection pool closed.")
        except Exception:
            pass
