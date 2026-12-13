# =============================================================================
# AURA — Dataset Ingestion Engine
# Polls the 1xBet FIFA esports live feed, extracts every useful field,
# and writes finished matches to the database.
# =============================================================================

import json
import logging
import math
import signal
import sys
import threading
import time
from functools import lru_cache

import requests

import config
import pricing
from database import Database

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# HTTP session
# ---------------------------------------------------------------------------

session = requests.Session()
#
# Measured against live payloads (see _audit/probe_status.py): before kickoff
# the phase sits in SC.I ("Pre-game betting") with SC.TS counting *down*; the
# moment play starts SC.I goes empty and the phase moves to SC.CPS
# ("1st half"/"2nd half"), with SC.TS counting game-seconds up. The terminal
# frame is the only one that puts a phrase back in SC.I ("Match finished") and
# repeats it in SC.CPS as "Game finished". Reading one field alone therefore
# sees an empty string for every minute of the match itself.
PREMATCH_STATUSES = ("Pre-match bets", "Pre-game betting")
LIVE_STATUSES     = ("1st half", "2nd half", "First half", "Second half",
                     "Half time", "Extra time", "Penalty shootout")
FINISHED_STATUSES = ("Match finished", "Game finished")

session.headers.update({
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 Chrome/120.0"
    ),
    "Accept": "application/json, */*",
})


def api_get(url: str) -> dict | None:
    """GET with retry. Returns parsed JSON or None."""
    for attempt in range(config.MAX_RETRIES):
        try:
            resp = session.get(url, timeout=config.API_TIMEOUT)
            resp.raise_for_status()
            return resp.json()
        except requests.exceptions.Timeout:
            logger.warning(f"Timeout (attempt {attempt+1}): {url}")
        except requests.exceptions.RequestException as e:
            logger.warning(f"Request error (attempt {attempt+1}): {e}")
        except (ValueError, json.JSONDecodeError) as e:
            logger.error(f"Bad JSON: {e}")
            return None          # don't retry bad JSON
        if attempt < config.MAX_RETRIES - 1:
            time.sleep(config.RETRY_DELAY)
    logger.error(f"Gave up after {config.MAX_RETRIES} attempts: {url}")
    return None


# ---------------------------------------------------------------------------
# API URLs
# ---------------------------------------------------------------------------

def url_list() -> str:
    b = config.API_BASE_URL
    s, c, p, n = (
        config.SPORTS_ID, config.COUNTRY_ID,
        config.PARTNER_ID, config.GAMES_COUNT,
    )
    return (
        f"{b}/service-api/LiveFeed/Get1x2_VZip"
        f"?sports={s}&count={n}&lng=en&gr=666&mode=4"
        f"&country={c}&partner={p}"
        "&getEmpty=true&virtualSports=true&noFilterBlockEvent=true"
    )


def url_detail(match_id: int) -> str:
    b = config.API_BASE_URL
    p = config.PARTNER_ID
    return (
        f"{b}/service-api/LiveFeed/GetGameZip"
        f"?id={match_id}&lng=en&cfview=0&isSubGames=true"
        f"&GroupEvents=true&allEventsGroupSubGames=true"
        f"&countevents=250&partner={p}"
    )


# ---------------------------------------------------------------------------
# Filtering
# ---------------------------------------------------------------------------

@lru_cache(maxsize=512)
def _league_ok(league: str) -> bool:
    return config.is_collectable(league)


def read_status(sc: dict) -> str:
    """The feed's own view of where a fixture is, across both field layouts."""
    sc = sc or {}
    return (sc.get("I") or sc.get("CPS") or "").strip()


def has_no_state(sc: dict, fs: dict) -> bool:
    """
    True when the feed serves a shell: no phase, no clock, no scoreline.
    That is what a dropped fixture looks like, and no amount of further
    polling turns it into a finish frame.
    """
    sc = sc or {}
    fs = fs or {}
    return (not read_status(sc)
            and sc.get("TS") is None
            and fs.get("S1") is None and fs.get("S2") is None)


def _game_starts_too_late(status: str, sc_clock: int) -> bool:
    """
    SC.TS counts *up* once the game is live and counts *down* to kickoff
    while it is pre-match, so one comparison against the same field is
    enough — but only because the pre-match branch is the live one.
    """
    if status in PREMATCH_STATUSES:
        return sc_clock > config.MAX_PREMATCH_WAIT_MINUTES * 60
    return False


# ---------------------------------------------------------------------------
# Data extraction helpers
# ---------------------------------------------------------------------------

def parse_scheduler(sc: dict) -> dict:
    """
    Extract iteration, tourney_id, game_version from SC.S array.
    These are the cycle-detection keys.
    """
    out = {"iteration": 0, "tourney_id": 0, "game_version": ""}
    for item in sc.get("S", []):
        k = item.get("Key", "")
        v = item.get("Value", "")
        if k == "iteration":
            try:
                out["iteration"] = int(v)
            except ValueError:
                pass
        elif k == "id_tourney":
            try:
                out["tourney_id"] = int(v)
            except ValueError:
                pass
        elif k == "game":
            out["game_version"] = v
    return out


# ---------------------------------------------------------------------------
# Per-match monitor
# ---------------------------------------------------------------------------

# Consecutive odds_snapshots write failures across every monitor. The history is
# the asset this project cannot rebuild, but `matches` is the asset it cannot
# afford to lose: a quota or permissions problem must stop the snapshot writes,
# not the collector.
_snap_failures = 0
_snap_disabled = False

# Whole-database gate, re-read at most every SNAPSHOT_DISK_CHECK_SECS across all
# monitors. The relation budget cannot protect against a full disk, because a
# prune only runs hourly and the provider's quota is invisible from inside SQL.
# Blocking here is reversible, so it recovers on its own once space frees up.
_disk_full      = False
_disk_checked   = 0.0


def _disk_blocks_snapshots(db) -> bool:
    """True while the database as a whole is over its ceiling."""
    global _disk_full, _disk_checked
    ceiling = config.SNAPSHOT_DISK_MAX_BYTES
    if not ceiling:
        return False
    now = time.time()
    if now - _disk_checked < config.SNAPSHOT_DISK_CHECK_SECS:
        return _disk_full
    _disk_checked = now
    size = db.database_size()
    blocked = bool(size) and size > ceiling
    if blocked != _disk_full:
        if blocked:
            logger.error(
                f"odds_snapshots paused: database at {size/1e6:.0f} MB over the "
                f"{ceiling/1e6:.0f} MB ceiling. Snapshots resume when it drops; "
                f"`matches` writes are unaffected either way."
            )
        else:
            logger.info(f"odds_snapshots resumed: database back under "
                        f"{ceiling/1e6:.0f} MB ({size/1e6:.0f} MB).")
    _disk_full = blocked
    return blocked


class MatchMonitor:
    """
    Polls a single match on a timer until it finishes or the engine shuts down.
    All state lives in the database — this object holds no match state itself.
    """

    def __init__(self, match_id: int, db: Database, shutdown: threading.Event):
        self.match_id = match_id
        self.db       = db
        self.shutdown = shutdown
        self._timer: threading.Timer | None = None
        self._polling = False          # True while a poll is executing
        self._crashes = 0              # consecutive poll crashes
        self._finish_failures = 0      # consecutive failed finish_match writes
        self._stateless = 0            # consecutive polls with no feed state
        self._stateless_since = 0.0    # wall clock of the first of them
        self._last_touch = 0.0         # wall clock of the last heartbeat write
        self.gave_up = False           # feed stopped describing this fixture
        # snapshot bookkeeping — what was stored, not what was seen, so a write
        # that failed does not make the next poll think the board is on disk.
        self._last_snap = 0.0
        self._last_grid = None
        self._snap_score = None
        self._snap_live = None

    @property
    def is_dead(self) -> bool:
        """True once the timer chain has ended (finished, skipped, or crashed)."""
        if self._polling:
            return False
        t = self._timer
        return t is None or not t.is_alive()

    def start(self):
        self._schedule()

    def cancel(self):
        if self._timer:
            self._timer.cancel()

    def _schedule(self):
        if self.shutdown.is_set():
            return
        self._timer = threading.Timer(config.POLL_INTERVAL, self._poll)
        self._timer.name = f"match-{self.match_id}"
        self._timer.daemon = True
        self._timer.start()

    def _touch(self):
        now = time.time()
        if now - self._last_touch < config.TOUCH_SECS:
            return
        self._last_touch = now
        self.db.touch(self.match_id)

    def _snapshot(self, game: dict, ge: list, status: str, elapsed: int,
                  t1: int, t2: int, force: bool = False):
        """
        Append the whole price board for this instant.

        Why it exists: `matches` holds one price row per fixture and later polls
        overwrite it, so line movement and every group parse_odds skips are
        unmeasurable from it no matter how good an idea is. This is the append
        half — all ~100 legs, with the clock and scoreline that go with them.

        A goal forces a write even off-cadence: the price at the moment the
        score changed is the only in-play observation that cannot be recovered
        from a later frame.
        """
        global _snap_failures, _snap_disabled
        if not config.SNAPSHOT_ENABLED or _snap_disabled:
            return
        if _disk_blocks_snapshots(self.db):
            return
        score = (t1 or 0, t2 or 0)
        live  = status not in PREMATCH_STATUSES
        moved = self._snap_score is not None and score != self._snap_score
        # The frame that flips from pre-match to in play is the kickoff board —
        # the last quote available before the ball moves, and the reference point
        # for every in-play price after it. Never miss it to a cadence window.
        switched = self._snap_live is not None and live != self._snap_live
        interval = (config.SNAPSHOT_LIVE_SECS if live
                    else config.SNAPSHOT_PREMATCH_SECS)
        now = time.time()
        if not (force or moved or switched) and now - self._last_snap < interval:
            return

        grid = pricing.snapshot_grid(ge)
        if not grid:
            return
        if config.SNAPSHOT_SKIP_IDENTICAL and not (force or moved or switched) \
                and grid == self._last_grid:
            self._last_snap = now        # nothing moved — wait out the interval
            return

        minute = min(math.floor(elapsed / 60), 90) if elapsed else 0
        if not self.db.record_snapshot(
                self.match_id, grid, phase=status, live=1 if live else 0,
                game_seconds=elapsed or 0, minute=minute,
                score1=t1, score2=t2, kickoff_time=game.get("S", 0) or 0,
                n_locked=pricing.count_locks(ge)):
            _snap_failures += 1
            if _snap_failures >= config.SNAPSHOT_MAX_FAILURES and not _snap_disabled:
                _snap_disabled = True
                logger.error(
                    f"odds_snapshots writes failed {_snap_failures} times in a row — "
                    f"snapshots disabled for this process. The match rows are "
                    f"unaffected; fix the database and restart to resume the history."
                )
            return
        _snap_failures = 0
        self._last_snap  = now
        self._last_grid  = grid
        self._snap_score = score
        self._snap_live  = live

    def _kickoff_passed(self) -> bool:
        """True once the scheduled start is behind us, so a stateless frame is
        a dropped fixture rather than a game that simply has not begun. A row
        with no usable kickoff is treated as overdue, which keeps the old
        behaviour for rows the feed never described."""
        row = self.db.get_match(self.match_id)
        ko = int((row or {}).get("kickoff_time") or 0)
        return ko <= 0 or time.time() > ko

    def _poll(self):
        """Timer callback. An exception must never end the polling chain silently."""
        self._polling = True
        try:
            self._poll_once()
            self._crashes = 0
        except Exception as e:
            self._crashes += 1
            logger.error(
                f"[{self.match_id}] poll crashed ({self._crashes}x): {e} — retrying.",
                exc_info=(self._crashes == 1),
            )
            self._schedule()
        finally:
            self._polling = False

    def _poll_once(self):
        if self.shutdown.is_set():
            return

        data = api_get(url_detail(self.match_id))
        if not data:
            logger.warning(f"[{self.match_id}] No data — will retry.")
            self._schedule()
            return

        # "Value" is present but null once a fixture leaves the feed, so the
        # key check alone let an empty game object through to the field reads.
        game = data.get("Value") or {}
        sc   = game.get("SC") or {}
        fs   = sc.get("FS") or {}

        status    = read_status(sc)
        elapsed   = sc.get("TS") or 0

        # A fixture the feed has already dropped answers with an empty shell:
        # no phase, no clock, no scoreline. SC.TS is null rather than absent,
        # so continuing past this point used to raise inside the half-time
        # comparison, the poll was logged as a crash, and the row stayed
        # status=0 forever — the "live rows untouched for hours" the reporter
        # counts. Stop watching it; the reconciler decides what it becomes.
        if not game or has_no_state(sc, fs):
            self._stateless += 1
            if not self._stateless_since:
                self._stateless_since = time.time()
            # A fixture that has not started has no state to describe, which is
            # not the feed dropping it. Twelve polls is sixty seconds, so a row
            # created before kickoff was abandoned long before the ball moved,
            # and the first goal the collector ever saw was already the third.
            if (time.time() - self._stateless_since >= config.STATELESS_MAX_SECS
                    and self._kickoff_passed()):
                self.gave_up = True
                logger.warning(
                    f"[{self.match_id}] feed carries no state for "
                    f"{self._stateless} polls past kickoff — dropping the monitor; "
                    f"the row stays open for reconcile_open_rows()."
                )
                return
            self._schedule()
            return
        self._stateless = 0
        self._stateless_since = 0.0

        t1_score  = fs.get("S1", 0)
        t2_score  = fs.get("S2", 0)
        # SC.CP is the period (1/2) and SC.TS pauses at 2700 for half time.
        # The old game.get("HMH", 1) never varied, so all 18,763 stored goals
        # were tagged as first half.
        half      = sc.get("CP") or (1 if elapsed <= config.HALF_LENGTH_SECS else 2)
        minute    = min(math.floor(elapsed / 60), 90) if elapsed else 0

        # Drop games that start too far in the future
        if _game_starts_too_late(status, elapsed):
            logger.info(
                f"[{self.match_id}] Starts in {minute}m — skipping."
            )
            return   # don't reschedule

        ge         = game.get("GE", [])
        lock_count = pricing.count_locks(ge)
        self._snapshot(game, ge, status, elapsed, t1_score, t2_score)

        row = self.db.get_match(self.match_id)

        if row is None:
            # ── First visit: create the row ──────────────────────────────────
            sched = parse_scheduler(sc)
            odds  = pricing.parse_odds(ge)

            record = {
                "id":           self.match_id,
                "tourney_id":   sched["tourney_id"],
                "iteration":    sched["iteration"],
                "slot_index":   0,
                "game_version": sched["game_version"],
                "league":       game.get("L", ""),
                "league_id":    game.get("LI", 0),
                "kickoff_time": game.get("S", 0),
                "team1_id":     game.get("O1I", 0),
                "team2_id":     game.get("O2I", 0),
                "team1_name":   game.get("O1", ""),
                "team2_name":   game.get("O2", ""),
                "team1_score":  t1_score,
                "team2_score":  t2_score,
                "vi":           game.get("VI"),
                **odds,
            }
            self.db.upsert_match(record)
            logger.info(
                f"[{self.match_id}] Created: "
                f"{record['team1_name']} vs {record['team2_name']} "
                f"| {record['league']} "
                f"| tourney={sched['tourney_id']} iter={sched['iteration']}"
                + (" [NO ODDS]" if odds["odds_home"] is None else "")
            )

        else:
            # ── Subsequent visit ─────────────────────────────────────────────

            # A voided row that the feed started serving again was dropped by
            # a transient gap, not cancelled: collect it like any other.
            if row.get("status") == 3:
                self.db.reactivate(self.match_id)
                logger.warning(f"[{self.match_id}] ♻ feed restored a row that "
                               f"had been marked unresolved — collecting again")

            # Back-fill only while the match really is pre-match. Writing the
            # first price seen after kickoff put in-play odds into the
            # pre-match columns on 7.6% of rows.
            if row.get("odds_home") is None and status in PREMATCH_STATUSES:
                odds = pricing.parse_odds(ge)
                if odds["odds_home"] is not None:
                    self.db.backfill_odds(self.match_id, odds)
                    logger.info(f"[{self.match_id}] ✅ Back-filled odds")

            # In-play 1X2 at this instant. A goal suspends the market, so the
            # old "unlocked only" filter was empty in exactly the frames that
            # mattered and 99.7% of goals were stored without a price.
            live_1x2 = pricing.live_1x2(ge)

            # Score delta — record each goal with timing + live odds snapshot.
            # One call, one row lock: the games-list harvester may have stored
            # these goals already, and the old per-team loop double counted when
            # it did.
            added = self.db.sync_live_state(
                self.match_id, t1_score, t2_score, minute, elapsed,
                game.get("VI"), source="detail", extra=live_1x2, half=half)
            if added:
                scorer = (row["team1_name"] if t1_score > (row["team1_score"] or 0)
                          else row["team2_name"])
                logger.info(
                    f"[{self.match_id}] ⚽ {added} GOAL — {scorer}"
                    f" | min {minute} H{half}"
                    + (f" | live {live_1x2.get('lh')}/{live_1x2.get('ld')}"
                       f"/{live_1x2.get('la')}" if live_1x2 else "")
                )

        # ── Odd lock tracking ────────────────────────────────────────────────
        if lock_count:
            self.db.update_odd_locks(self.match_id, lock_count)
            if lock_count >= 5:
                logger.debug(
                    f"[{self.match_id}] ⚠ Odd locks: {lock_count}"
                )

        # ── Heartbeat the row ────────────────────────────────────────────────
        # Rows are otherwise only written when a goal or a lock happens, so a
        # goalless half looked exactly like an abandoned fixture. One cheap
        # update a minute makes "untouched for N seconds" mean what it says.
        self._touch()

        # ── Finished? ────────────────────────────────────────────────────────
        if status in FINISHED_STATUSES:
            # The terminal frame is the only one holding the settled board
            # against the settled scoreline, so it is stored off-cadence.
            self._snapshot(game, ge, status, elapsed, t1_score, t2_score,
                           force=True)
            # Pass the authoritative scores from the API so finish_match
            # can set result correctly even if goals were missed mid-game.
            # Also pass elapsed seconds (SC.TS) so we know actual game duration.
            if self.db.finish_match(self.match_id, t1_score, t2_score, elapsed):
                return   # finished — do not reschedule
            # Write failed (e.g. transient DB error): retry a few times
            self._finish_failures += 1
            if self._finish_failures < 5:
                logger.warning(f"[{self.match_id}] finish_match failed — retrying.")
                self._schedule()
            else:
                logger.error(f"[{self.match_id}] finish_match failed 5x — giving up.")
            return

        # ── Log progress ─────────────────────────────────────────────────────
        row = self.db.get_match(self.match_id) or {}
        t1n = row.get("team1_name", "?")
        t2n = row.get("team2_name", "?")
        sec = elapsed % 60 if elapsed else 0

        if status in PREMATCH_STATUSES:
            logger.info(f"[{self.match_id}] ⏳ {t1n} vs {t2n} — {minute:02d}:{sec:02d}")
        else:
            logger.info(
                f"[{self.match_id}] 🟢 {t1n} {t1_score}–{t2_score} {t2n} "
                f"| {minute:02d}:{sec:02d} H{half} 🔒×{lock_count}"
            )

        self._schedule()


# ---------------------------------------------------------------------------
# Engine — orchestrates all monitors
# ---------------------------------------------------------------------------

class Engine:
    """
    Main ingestion loop.
    Scans for new games every SCAN_INTERVAL seconds and starts a MatchMonitor
    for each one that passes the league filter.
    """

    def __init__(self, db: Database):
        self.db       = db
        self.shutdown = threading.Event()
        self._monitors: dict[int, MatchMonitor] = {}
        self._dropped:  dict[int, float] = {}   # match_id -> re-scan allowed at
        self._board:    dict[int, tuple] = {}   # match_id -> last frame written
        self._last_reconcile = 0.0
        self._last_prune     = 0.0

        # Only register signal handlers when running in the main thread
        if threading.current_thread() is threading.main_thread():
            signal.signal(signal.SIGINT,  self._handle_shutdown)
            signal.signal(signal.SIGTERM, self._handle_shutdown)

    def _handle_shutdown(self, signum, frame):
        logger.info("Shutdown signal received.")
        self.shutdown.set()
        for m in self._monitors.values():
            m.cancel()
        self.db.close()
        # Only exit if running standalone (not under main.py)
        if threading.current_thread().name == "MainThread":
            sys.exit(0)

    def run(self):
        logger.info("=" * 60)
        logger.info("AURA — 1xBet FIFA Esports Dataset Ingestion Engine")
        logger.info(f"Excluded formats: {config.EXCLUDED_LEAGUE_TERMS}")
        logger.info("=" * 60)

        while not self.shutdown.is_set():
            try:
                self._scan()
                self._cleanup()
                self._reconcile()
                self._prune()
            except Exception as e:
                logger.error(f"Engine error: {e}", exc_info=True)
            self.shutdown.wait(timeout=config.SCAN_INTERVAL)

    def _prune(self):
        """
        Hold the price history inside its budget and log what it costs.

        The table only ever grows, and the database it lives in does not, so the
        writer is also the janitor. The same call reports rows / mean bytes /
        disk, which is the number the cadence knobs get tuned against.
        """
        if not config.SNAPSHOT_ENABLED:
            return
        now = time.time()
        if now - self._last_prune < config.SNAPSHOT_PRUNE_SECS:
            return
        self._last_prune = now
        try:
            stats = self.db.prune_snapshots(config.SNAPSHOT_RETENTION_DAYS,
                                           config.SNAPSHOT_MAX_BYTES)
            cost = self.db.snapshot_cost()
            db_bytes = self.db.database_size()
        except Exception as e:
            logger.error(f"snapshot maintenance failed: {e}")
            return
        if not cost:
            return
        age = (f"{now - cost['last_at'].timestamp():.0f}s ago"
               if cost.get("last_at") else "no rows")
        useful = (cost.get("rows", 0) or 0) * (cost.get("mean_bytes", 0) or 0)
        logger.info(
            f"📸 odds_snapshots: {cost['rows']} rows, "
            f"{cost.get('fixtures_24h') or 0} fixtures in 24h, mean "
            f"{cost.get('mean_legs', 0):.0f} legs / "
            f"{(cost.get('mean_bytes', 0) or 0)/1024:.1f} KiB stored, "
            f"{useful/1e6:.0f} MB kept of a {config.SNAPSHOT_MAX_BYTES/1e6:.0f} MB "
            f"budget ({cost.get('disk_bytes', 0)/1e6:.0f} MB relation), newest "
            f"{age}; pruned {stats['age_deleted']} by age + "
            f"{stats['budget_deleted']} by budget over {stats['batches']} batches"
            + (f" | database at {db_bytes/1e6:.0f} MB of the "
               f"{config.SNAPSHOT_DISK_MAX_BYTES/1e6:.0f} MB ceiling"
               if db_bytes else "")
        )

    def _harvest(self, entry: dict, sc: dict, status: str, elapsed: int) -> bool:
        """
        Write the goal clock from the games list instead of waiting on a monitor.

        One list request already carries SC.FS (score), SC.TS (clock), SC.CP
        (period) and the fixture's VI (the feed's own counter) for every match on
        the board, and it is fetched every SCAN_INTERVAL regardless. The per-match
        detail poll was the only writer, and it needs one request per fixture —
        which is what the feed throttles. When it does, the monitor goes silent
        mid-match, re-attaches with a score already several goals higher and
        stamps the whole burst at one clock. The board never drops a fixture, so
        the delta it reports is at most one goal and the minute is exact. It is
        also the only place VI appears while a match is live.

        Rows are only healed, never created here: creation belongs to the monitor,
        so the odds columns keep coming from the detail payload. A frame whose
        scoreline and VI we have already written is skipped without touching the
        database, which keeps the whole board off the server between goals.
        """
        if not config.LIST_GOALS:
            return False
        match_id = entry.get("I")
        fs = sc.get("FS") or {}
        if not fs or status in PREMATCH_STATUSES:
            return False
        seen = (int(fs.get("S1") or 0), int(fs.get("S2") or 0), entry.get("VI"))
        if self._board.get(match_id) == seen:
            return False
        minute = min(math.floor(elapsed / 60), 90) if elapsed else 0
        try:
            added = self.db.sync_live_state(
                match_id, seen[0], seen[1], minute, elapsed,
                seen[2], source="list")
            # Only a completed call is cached, so a failed write is retried on
            # the next scan rather than silently dropped until the next goal.
            self._board[match_id] = seen
            if added:
                logger.info(
                    f"[{match_id}] ⚽ {added} GOAL from the board frame "
                    f"| min {minute} CP{sc.get('CP')}"
                )
            return bool(added)
        except Exception as e:
            logger.error(f"[{match_id}] board harvest failed: {e}")
            return False

    def _scan(self):
        """Fetch the games list and start monitors for new qualifying matches."""
        data = api_get(url_list())
        if not data or "Value" not in data:
            logger.warning("Games list unavailable.")
            return

        new = 0
        now = time.time()
        on_board = set()
        for entry in data["Value"]:
            match_id = entry.get("I")
            league   = entry.get("L", "")

            if not match_id:
                continue
            if not _league_ok(league):
                continue

            sc      = entry.get("SC", {}) or {}
            status  = read_status(sc)
            elapsed = sc.get("TS") or 0

            # Every fixture on the board, monitored or not — this is the writer
            # that survives a dropped detail poll.
            self._harvest(entry, sc, status, elapsed)
            on_board.add(match_id)

            if match_id in self._monitors:
                continue
            if self.db.is_finished(match_id):
                continue
            # Give up on a fixture the feed keeps listing without state, but
            # only for a while — the next iteration's games must still be
            # collected.
            if self._dropped.get(match_id, 0) > now:
                continue
            if _game_starts_too_late(status, elapsed):
                continue

            monitor = MatchMonitor(match_id, self.db, self.shutdown)
            self._monitors[match_id] = monitor
            monitor.start()
            new += 1

        # A fixture that left the board can come back with a different scoreline,
        # so its cached frame has to go with it.
        for mid in [k for k in self._board if k not in on_board]:
            del self._board[mid]

        total = len(self._monitors)
        logger.info(f"Scan complete — monitoring {total} matches ({new} new)")

    def _cleanup(self):
        """Remove monitors whose timers have stopped, and cool off the ones
        that stopped because the feed refused to describe the fixture."""
        done = [mid for mid, m in self._monitors.items() if m.is_dead]
        now  = time.time()
        for mid in done:
            m = self._monitors.pop(mid)
            if m.gave_up:
                self._dropped[mid] = now + config.DROP_COOLDOWN_SECS
                logger.warning(
                    f"[{mid}] monitor gave up — not re-monitored for "
                    f"{config.DROP_COOLDOWN_SECS}s. Row stays open until "
                    f"reconcile_open_rows() resolves it."
                )
            elif not self.db.is_finished(mid):
                logger.warning(
                    f"[{mid}] monitor ended before match finished — "
                    f"will restart on next scan."
                )
        if done:
            stale = [k for k, v in self._dropped.items() if v <= now]
            for k in stale:
                del self._dropped[k]
            logger.debug(f"Cleaned up {len(done)} finished monitors.")

    def _reconcile(self):
        now = time.time()
        if now - getattr(self, "_last_reconcile", 0) < config.RECONCILE_SECS:
            return
        self._last_reconcile = now
        try:
            stats = reconcile_open_rows(self.db)
        except Exception as e:
            logger.error(f"reconcile failed: {e}")
            return
        if stats["finished"] or stats["voided"]:
            logger.info(
                f"Reconciled {stats['open']} open rows: {stats['finished']} "
                f"closed from the feed, {stats['voided']} marked unresolved."
            )


# ---------------------------------------------------------------------------
# Reconciliation
# ---------------------------------------------------------------------------

def reconcile_open_rows(db, dry_run: bool = False) -> dict:
    """
    Close rows no monitor is watching any more.

    Two ways a row gets stranded at status=0: the process dies mid-game, or
    the fixture leaves the feed before a finish frame is polled. For the first
    the next scan re-attaches, and if the game is over the list still carries
    the final scoreline for a while, so taking it is free and authoritative.
    For the second there is no scoreline to be found, and writing the
    part-game numbers we happened to see would teach every downstream pattern
    a result that never happened — so the row is marked unresolved instead.
    """
    stats = {"open": 0, "finished": 0, "voided": 0, "still_running": 0}
    rows = db.open_rows(older_than_secs=config.STALE_ROW_SECS)
    stats["open"] = len(rows)
    if not rows:
        return stats

    data = api_get(url_list()) or {}
    listed = {}
    for entry in data.get("Value", []) or []:
        sc = entry.get("SC") or {}
        listed[entry.get("I")] = (read_status(sc), sc.get("TS") or 0,
                                  sc.get("FS") or {})
    if not listed:
        # A feed outage is not evidence that matches were never finished.
        logger.warning("reconcile: games list empty — nothing to compare")
        return stats

    for r in rows:
        entry = listed.get(r["id"])
        if entry:
            status, elapsed, fs = entry
            if status in FINISHED_STATUSES:
                label = (f"finish {r['id']} from feed: "
                         f"{fs.get('S1')}-{fs.get('S2')} at TS={elapsed}")
                ok = True if dry_run else db.finish_match(
                    r["id"], fs.get("S1"), fs.get("S2"), elapsed or None)
                if ok:
                    stats["finished"] += 1
                    logger.info(("DRY " if dry_run else "") + label)
            else:
                # Pre-match or in play and simply goalless — leave it alone.
                stats["still_running"] += 1
                if dry_run:
                    logger.info(f"DRY keep {r['id']}: feed says {status!r} "
                                f"(age {r['age']}s)")
            continue
        reason = (f"no finish frame captured; feed stopped listing the "
                  f"fixture {r['age']}s after the last write")
        if dry_run:
            stats["voided"] += 1
            logger.info(f"DRY void {r['id']}: {reason}")
        elif db.void_match(r["id"], reason):
            stats["voided"] += 1
            logger.warning(
                f"[{r['id']}] marked unresolved — last scoreline seen "
                f"{r['team1_score']}-{r['team2_score']} is not a result"
            )

    return stats


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def main():
    logging.basicConfig(
        level=getattr(logging, config.LOG_LEVEL),
        format=config.LOG_FORMAT,
    )

    db = Database(config.DATABASE_URL)
    engine = Engine(db)
    engine.run()


if __name__ == "__main__":
    main()
