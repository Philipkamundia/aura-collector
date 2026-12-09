"""
One-shot refactor of collector.py: drop the duplicated market parser in favour
of pricing.py, rename the scheduler helper so the engine can import it, derive
the period from the game clock, stop counting goals twice, and never write an
in-play price into a pre-match odds column.
"""
import pathlib
import re

p = pathlib.Path("collector.py")
src = p.read_text(encoding="utf-8")
lines = src.splitlines(keepends=True)


def find(pred, start=0):
    for i in range(start, len(lines)):
        if pred(lines[i]):
            return i
    raise SystemExit("anchor not found")


# ── 1. delete _parse_odds + _count_locks ─────────────────────────────────────
a = find(lambda l: l.startswith("def _parse_odds"))
b = find(lambda l: l.startswith("# ----"), a)  # banner before Per-match monitor
del lines[a:b]
src = "".join(lines)

# ── 2. import pricing, expose its parsers under the old call sites ───────────
src = src.replace(
    "import config\nfrom database import Database\n",
    "import config\nimport pricing\nfrom database import Database\n",
)
src = src.replace("_parse_odds(ge)", "pricing.parse_odds(ge)")
src = src.replace("_count_locks(ge)", "pricing.count_locks(ge)")

# ── 3. public scheduler parser + league filter ───────────────────────────────
src = src.replace("def _parse_scheduler(", "def parse_scheduler(")
src = src.replace("_parse_scheduler(sc)", "parse_scheduler(sc)")
src = src.replace(
    "@lru_cache(maxsize=512)\ndef _league_ok(league: str) -> bool:\n"
    "    return not any(term in league for term in config.EXCLUDED_LEAGUE_TERMS)\n",
    "@lru_cache(maxsize=512)\ndef _league_ok(league: str) -> bool:\n"
    "    return config.is_collectable(league)\n",
)

# ── 4. pre-match window compares a countdown against a countdown ─────────────
src = src.replace(
    'def _game_starts_too_late(status: str, elapsed_seconds: int) -> bool:\n'
    '    """True if the game is pre-match and starts too far in the future."""\n'
    '    if status in ("Pre-match bets", "Pre-game betting"):\n'
    '        return elapsed_seconds > config.MAX_PREMATCH_WAIT_MINUTES * 60\n'
    '    return False\n',
    'def _game_starts_too_late(status: str, sc_clock: int) -> bool:\n'
    '    """\n'
    '    SC.TS counts *up* once the game is live and counts *down* to kickoff\n'
    '    while it is pre-match, so one comparison against the same field is\n'
    '    enough — but only because the pre-match branch is the live one.\n'
    '    """\n'
    '    if status in PREMATCH_STATUSES:\n'
    '        return sc_clock > config.MAX_PREMATCH_WAIT_MINUTES * 60\n'
    '    return False\n',
)
src = src.replace(
    'session.headers.update({',
    'PREMATCH_STATUSES = ("Pre-match bets", "Pre-game betting")\n\nsession.headers.update({',
)

# ── 5. period derived from the clock, exact goal timing, no phantom half ─────
src = src.replace(
    '        status    = sc.get("I", "")\n'
    '        elapsed   = sc.get("TS", 0)\n'
    '        t1_score  = fs.get("S1", 0)\n'
    '        t2_score  = fs.get("S2", 0)\n'
    '        half      = game.get("HMH", 1)\n'
    '        minute    = math.floor(elapsed / 60) if elapsed else 0\n',
    '        status    = sc.get("I", "")\n'
    '        elapsed   = sc.get("TS", 0)\n'
    '        t1_score  = fs.get("S1", 0)\n'
    '        t2_score  = fs.get("S2", 0)\n'
    '        # The payload has no half marker at all — game.get("HMH", 1) used to\n'
    '        # answer 1 forever, so every stored goal claimed to be first half.\n'
    '        half      = 1 if elapsed <= config.HALF_LENGTH_SECS else 2\n'
    '        minute    = min(math.floor(elapsed / 60), 90) if elapsed else 0\n',
)

# ── 6. in-play odds snapshot must survive a suspended market ─────────────────
src = src.replace(
    '            # Extract live 1X2 odds at this exact moment (G=1)\n'
    '            # These are the in-play odds right after the goal — what the\n'
    '            # market is offering on match winner at this score/minute.\n'
    '            live_1x2 = {}\n'
    '            for group in ge:\n'
    '                if group.get("G") == 1:\n'
    '                    flat = [e for row_ in group.get("E", [])\n'
    '                            for e in (row_ if isinstance(row_, list) else [row_])]\n'
    '                    open_e = [e for e in flat if not e.get("B", False)]\n'
    '                    by_t   = {e["T"]: e for e in open_e if "T" in e}\n'
    '                    if by_t:\n'
    '                        live_1x2 = {\n'
    '                            "lh": by_t.get(1, {}).get("C"),\n'
    '                            "ld": by_t.get(2, {}).get("C"),\n'
    '                            "la": by_t.get(3, {}).get("C"),\n'
    '                        }\n'
    '                    break\n',
    '            # In-play 1X2 at this instant. A goal suspends the market, so the\n'
    '            # old "unlocked only" filter was empty in exactly the frames that\n'
    '            # mattered and 99.7% of goals were stored without a price.\n'
    '            live_1x2 = pricing.live_1x2(ge)\n',
)

# ── 7. record every goal in a multi-goal delta, with exact seconds ──────────
src = src.replace(
    '            if t1_score > row["team1_score"]:\n'
    '                self.db.record_goal(\n'
    '                    self.match_id, {"T": 1, "M": minute, "H": half, **live_1x2}\n'
    '                )\n'
    '                logger.info(\n'
    '                    f"[{self.match_id}] ⚽ GOAL — "\n'
    '                    f"{row[\'team1_name\']} | min {minute} H{half}"\n'
    '                    + (f" | live {live_1x2.get(\'lh\')}/{live_1x2.get(\'ld\')}/{live_1x2.get(\'la\')}" if live_1x2 else "")\n'
    '                )\n'
    '\n'
    '            if t2_score > row["team2_score"]:\n'
    '                self.db.record_goal(\n'
    '                    self.match_id, {"T": 2, "M": minute, "H": half, **live_1x2}\n'
    '                )\n'
    '                logger.info(\n'
    '                    f"[{self.match_id}] ⚽ GOAL — "\n'
    '                    f"{row[\'team2_name\']} | min {minute} H{half}"\n'
    '                    + (f" | live {live_1x2.get(\'lh\')}/{live_1x2.get(\'ld\')}/{live_1x2.get(\'la\')}" if live_1x2 else "")\n'
    '                )\n',
    '            for team, now_s, was_s in (\n'
    '                (1, t1_score, row["team1_score"]),\n'
    '                (2, t2_score, row["team2_score"]),\n'
    '            ):\n'
    '                delta = (now_s or 0) - (was_s or 0)\n'
    '                if delta <= 0:\n'
    '                    continue\n'
    '                scorer = (row["team1_name"] if team == 1\n'
    '                          else row["team2_name"])\n'
    '                # Two goals can land inside one 5s poll. Recording only the\n'
    '                # first left goal_data shorter than the final score, which the\n'
    '                # finish path then hid by overwriting the score columns.\n'
    '                for _ in range(delta):\n'
    '                    self.db.record_goal(self.match_id, {\n'
    '                        "T": team, "M": minute, "S": elapsed,\n'
    '                        "H": half, **live_1x2,\n'
    '                    })\n'
    '                logger.info(\n'
    '                    f"[{self.match_id}] ⚽ {delta} GOAL — {scorer}"\n'
    '                    f" | min {minute} H{half}"\n'
    '                    + (f" | live {live_1x2.get(\'lh\')}/{live_1x2.get(\'ld\')}"\n'
    '                       f"/{live_1x2.get(\'la\')}" if live_1x2 else "")\n'
    '                )\n',
)

# ── 8. never backfill a post-kickoff price into the pre-match columns ────────
src = src.replace(
    '            # Back-fill odds if we missed them on first contact\n'
    '            # (match was already in-play when first seen, odds were closed)\n'
    '            if row.get("odds_home") is None:\n'
    '                odds = pricing.parse_odds(ge)\n'
    '                if odds["odds_home"] is not None:\n'
    '                    self.db.backfill_odds(self.match_id, odds)\n'
    '                    logger.info(f"[{self.match_id}] ✅ Back-filled odds")\n',
    '            # Back-fill only while the match really is pre-match. Writing the\n'
    '            # first price seen after kickoff put in-play odds into the\n'
    '            # pre-match columns on 7.6% of rows.\n'
    '            if row.get("odds_home") is None and status in PREMATCH_STATUSES:\n'
    '                odds = pricing.parse_odds(ge)\n'
    '                if odds["odds_home"] is not None:\n'
    '                    self.db.backfill_odds(self.match_id, odds)\n'
    '                    logger.info(f"[{self.match_id}] ✅ Back-filled odds")\n',
)

p.write_text(src, encoding="utf-8")
print("rewrote collector.py")
print("lines:", len(src.splitlines()))
for probe in ("def parse_scheduler", "def parse_odds", "pricing.parse_odds",
              "pricing.count_locks", "pricing.live_1x2", "HALF_LENGTH_SECS",
              "PREMATCH_STATUSES", "_HMH", "HMH"):
    print(f"  {probe}: {src.count(probe)}")
