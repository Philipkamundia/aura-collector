# =============================================================================
# AURA — 1xBet FIFA Esports Dataset Ingestion Engine
# Configuration
# =============================================================================

import os


def _load_dotenv(path: str):
    """
    Local runs read .env; a real environment variable always wins, so deployed
    secrets can never be overwritten by a stray file. Without this an unset
    DATABASE_URL makes psycopg2 connect to localhost and the failure reads like
    a network problem rather than a missing configuration value.
    """
    try:
        with open(path, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, val = line.split("=", 1)
                os.environ.setdefault(key.strip(),
                                      val.strip().strip('"').strip("'"))
    except FileNotFoundError:
        pass


_load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), ".env"))

# ── Database ──────────────────────────────────────────────────────────────────
# Set DATABASE_URL in your environment (Railway / .env)
# Format: postgresql://user:password@host:port/dbname
# Supabase example:
#   postgresql://postgres.[ref]:[password]@aws-0-[region].pooler.supabase.com:6543/postgres
DATABASE_URL = os.environ.get("DATABASE_URL", "")

# The Supabase transaction pooler drops connections without warning. Readers
# keep one connection and re-establish it when a query fails.
DB_CONNECT_TIMEOUT = int(os.environ.get("DB_CONNECT_TIMEOUT", "10"))
DB_QUERY_RETRIES   = int(os.environ.get("DB_QUERY_RETRIES", "3"))

# ── API ───────────────────────────────────────────────────────────────────────
API_BASE_URL = "https://1x-bet.mobi"
API_TIMEOUT  = 10       # seconds per request
MAX_RETRIES  = 3        # retries before giving up
RETRY_DELAY  = 1.5      # seconds between retries

# ── API query parameters ──────────────────────────────────────────────────────
SPORTS_ID  = 85
COUNTRY_ID = 169
PARTNER_ID = 36
GAMES_COUNT = 40

# ── Polling intervals ─────────────────────────────────────────────────────────
POLL_INTERVAL  = 5.0    # seconds between per-match polls
SCAN_INTERVAL  = 5      # seconds between full game-list scans

# Pre-match entries are watched from at most this far ahead of kickoff.
# SC.TS holds real seconds-to-kickoff before the match starts and the feed
# lists fixtures about 70 minutes ahead, so a 20 minute watch window cannot
# miss one — while a wide window burns hundreds of pointless 5-second polls
# on matches that have not begun.
MAX_PREMATCH_WAIT_MINUTES = int(os.environ.get("MAX_PREMATCH_WAIT_MINUTES", "20"))

# ── League filtering ──────────────────────────────────────────────────────────
# Standard 11v11 FIFA only — drop high-scoring unpredictable formats.
# These are excluded from COLLECTION because they are a different game.
EXCLUDED_LEAGUE_TERMS = [
    "Rush",
    "3x3",
    "4x4",
    "5x5",
    "6x6",
    "7x7",
    "Penalty",
]

# Leagues that are still collected but withheld from analysis and alerts.
# Previously the locked-pair SQL excluded Italy while the feed scan did not,
# so every Italy fixture was fetched, matched against nothing and dropped.
# Collection stays broad (data is the asset); analysis is narrow.
ANALYSIS_BLOCKED_LEAGUE_TERMS = [
    "Italy",
    "Simulation",
]


def is_collectable(league: str) -> bool:
    """False for game formats that are not 11v11 FIFA."""
    if not league:
        return False
    return not any(t in league for t in EXCLUDED_LEAGUE_TERMS)


def is_analysable(league: str) -> bool:
    """False for formats and leagues that must never drive a prediction."""
    if not is_collectable(league):
        return False
    return not any(t in league for t in ANALYSIS_BLOCKED_LEAGUE_TERMS)


# ── Match clock ───────────────────────────────────────────────────────────────
# SC.CP is the period for a match that is actually in play, but it is null
# pre-match, at half time and on a finished row, so the game clock stays as the
# fallback. Every finished match ends at exactly SC.TS = 5400.
GAME_LENGTH_SECS  = int(os.environ.get("GAME_LENGTH_SECS", "5400"))
HALF_LENGTH_SECS  = int(os.environ.get("HALF_LENGTH_SECS", "2700"))

# ── Keepalive / reconciliation ────────────────────────────────────────────────
# A monitor otherwise writes only on goals and odd locks, so staleness could
# not be told apart from a goalless half.
TOUCH_SECS       = int(os.environ.get("TOUCH_SECS", "60"))
# How long a feed may answer with an empty SC shell — no phase, no clock, no
# scoreline — before the monitor stops watching the fixture. The previous gate
# counted polls, and twelve of them is sixty seconds, so a monitor created
# before kickoff abandoned its match while the ball was still in play. The
# collector then first looked again after a burst of goals had landed and
# stamped the whole burst at one late clock, which is why every half- and
# minute-based law had to be measured on the pre-2026-12-09 window.
STATELESS_MAX_SECS = int(os.environ.get("STATELESS_MAX_SECS", "900"))
# Take goals from the games list as well as the per-match detail. The board
# frame carries SC.FS (score), SC.TS (clock) and VI (the feed's fixture index)
# for every match on it in one request per SCAN_INTERVAL, so a fixture whose
# monitor dropped mid-match still gets its goals recorded — and VI, which the
# detail payload only serves about an hour after kickoff, is captured live.
LIST_GOALS       = os.environ.get("LIST_GOALS", "1") == "1"
# How long a dropped fixture is left un-monitored before it may be retried.
DROP_COOLDOWN_SECS = int(os.environ.get("DROP_COOLDOWN_SECS", "900"))
# Only rows with no write for this long are reconciled, and only rows the feed
# no longer lists at all become unresolved. A full match is ~15 min wall clock,
# so 30 min without any write and no feed entry means nobody is watching it.
STALE_ROW_SECS   = int(os.environ.get("STALE_ROW_SECS", "1800"))
RECONCILE_SECS   = int(os.environ.get("RECONCILE_SECS", "300"))
# Predictions are judged from finished rows only. Past this much time after
# kickoff a fixture that still has no finished row will never produce one, so
# the alert is voided rather than left open and silently lost from the sample.
RESOLVE_GRACE_SECS = int(os.environ.get("RESOLVE_GRACE_SECS", "2400"))

# ── Odds history snapshots ────────────────────────────────────────────────────
# `matches` keeps one price row per fixture and overwrites it, so line movement
# and every group the parser ignores (double chance, the correct-score grid,
# exact total goals, each team's own goal line) exist nowhere. `odds_snapshots`
# appends the whole board instead. The only cost is disk, so the cadence and the
# budget are here rather than in code: they get tuned from the deployed numbers
# without a rebuild.
SNAPSHOT_ENABLED      = os.environ.get("SNAPSHOT_ENABLED", "1") == "1"
# Seconds between stored boards, before and during play. Measured on the live
# feed: a match runs ~1,070 s of wall clock for 5,400 s of game time (1 game
# minute = ~12 s), a pre-match row is watched for ~940 s, a full board is ~100
# legs / 2.0 KiB of text and an in-play board is much smaller. At these numbers
# the history costs ~13 MB/day, and the collector logs what it actually costs.
SNAPSHOT_PREMATCH_SECS = float(os.environ.get("SNAPSHOT_PREMATCH_SECS", "180"))
SNAPSHOT_LIVE_SECS     = float(os.environ.get("SNAPSHOT_LIVE_SECS", "30"))
# A board identical to the one already stored is not worth a second row. Measured
# pre-match, 31 of 36 polls carried a board nobody had changed.
SNAPSHOT_SKIP_IDENTICAL = os.environ.get("SNAPSHOT_SKIP_IDENTICAL", "1") == "1"
# Retention and the hard ceiling on what the history may occupy. Measured on the
# deployed build: 11,400 rows/day at 1.07 KiB = 12.4 MB/day, so 45 days of
# retention would need ~558 MB. The ceiling is what protects the database
# instead: `matches` must never lose a write because an optional table filled
# the disk. 120 MB is ~9 days of boards, which is more than the tests need.
SNAPSHOT_RETENTION_DAYS = int(os.environ.get("SNAPSHOT_RETENTION_DAYS", "45"))
SNAPSHOT_MAX_BYTES      = int(os.environ.get("SNAPSHOT_MAX_BYTES",
                                             str(120 * 1024 * 1024)))
SNAPSHOT_PRUNE_SECS     = int(os.environ.get("SNAPSHOT_PRUNE_SECS", "3600"))
# Consecutive snapshot write failures before this process stops trying. A quota
# or a permissions problem should cost the history, not the collector.
SNAPSHOT_MAX_FAILURES   = int(os.environ.get("SNAPSHOT_MAX_FAILURES", "20"))
# Whole-database gate, checked before any snapshot write. Pruning cannot react
# fast enough to a disk that is already full, and the real quota is invisible
# from inside SQL (`pg_database_size` reports usage, never the limit), so the
# writer stops itself while there is still room for the tables that matter.
# Self-clearing: when the size falls back under, boards resume.
SNAPSHOT_DISK_MAX_BYTES  = int(os.environ.get("SNAPSHOT_DISK_MAX_BYTES",
                                              str(170 * 1024 * 1024)))
SNAPSHOT_DISK_CHECK_SECS = int(os.environ.get("SNAPSHOT_DISK_CHECK_SECS", "600"))

# ── Logging ───────────────────────────────────────────────────────────────────
LOG_LEVEL  = os.environ.get("LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s [%(levelname)s] %(message)s"

# ── Telegram ─────────────────────────────────────────────────────────────────
TELEGRAM_BOT_TOKEN = os.environ.get("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID   = os.environ.get("TELEGRAM_CHAT_ID", "")

# ── Prediction engine ─────────────────────────────────────────────────────
# How many seconds before kickoff to send the alert
ALERT_BEFORE_KICKOFF_SECS = int(os.environ.get("ALERT_BEFORE_KICKOFF_SECS", "300"))

# A pair only becomes a candidate once it has this many finished observations.
MIN_STREAK = int(os.environ.get("MIN_STREAK", "4"))

# Rebuild the locked-pair cache at least this often, and immediately whenever
# a league advances to a new iteration.
CACHE_REBUILD_SECS = int(os.environ.get("CACHE_REBUILD_SECS", "1800"))

# Alert grading. A pick is tagged VALUE only when our history-based estimate
# beats the devigged market price by at least this much, and the bet is still
# expected to profit after the vig.
EDGE_THRESHOLD = float(os.environ.get("EDGE_THRESHOLD", "0.05"))

# Safety margin around iteration boundary — suppress alerts for matches
# whose kickoff falls within this many seconds of the iteration's first match.
# The iteration counter can still be in transition right at the boundary.
ITER_BOUNDARY_SAFETY_SECS = int(os.environ.get("ITER_BOUNDARY_SAFETY_SECS", "300"))

# Track state is dropped once a match is this many seconds past kickoff and
# still unresolved, so a match that vanishes from the feed cannot leak memory.
STALE_MATCH_SECS = int(os.environ.get("STALE_MATCH_SECS", "14400"))
