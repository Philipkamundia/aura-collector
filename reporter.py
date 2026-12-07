# =============================================================================
# AURA — Reporter
# =============================================================================
# Runs two scheduled jobs inside the main process:
#
#   1. Daily midnight cross-check   — system health sent to Telegram
#   2. Weekly Sunday report         — prediction performance summary
#
# Both run as a background thread started by main.py.
# =============================================================================

import logging
import threading
import time
import datetime
from collections import defaultdict

import requests
import psycopg2
import psycopg2.extras

import config

logger = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _h(text: str) -> str:
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _db_query(sql, params=None):
    conn = psycopg2.connect(config.DATABASE_URL, connect_timeout=10)
    conn.autocommit = True
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(sql, params or ())
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


def _send(text: str):
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        logger.info(f"[REPORTER] (no Telegram) {text[:80]}")
        return
    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={
            "chat_id": config.TELEGRAM_CHAT_ID,
            "text": text,
            "parse_mode": "HTML",
        }, timeout=10)
        resp.raise_for_status()
    except Exception as e:
        logger.error(f"[REPORTER] Telegram send failed: {e}")


# ─────────────────────────────────────────────────────────────────────────────
# Daily cross-check
# ─────────────────────────────────────────────────────────────────────────────

def daily_crosscheck() -> str:
    """Run health checks and return a formatted Telegram message."""
    now     = int(time.time())
    now_dt  = datetime.datetime.now()
    issues  = []
    lines   = [
        "🔍 <b>AURA Daily Cross-Check</b>",
        f"🕐 {now_dt.strftime('%Y-%m-%d %H:%M')} UTC",
        "",
    ]

    # ── 1. DB connection + match count
    try:
        rows = _db_query("""
            SELECT
                TRIM(REPLACE(REPLACE(league,'FC 26.',''),' Championship','')) AS lg,
                COUNT(*) AS total,
                SUM(CASE WHEN status=1 THEN 1 END) AS finished,
                SUM(CASE WHEN status=0 THEN 1 END) AS live,
                MAX(last_updated) AS latest,
                MAX(iteration) AS cur_iter
            FROM matches
            WHERE league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
            GROUP BY lg ORDER BY lg
        """)
        total_matches = sum(r['finished'] or 0 for r in rows)
        lines.append(f"📊 <b>Database</b>  {total_matches:,} finished matches")

        stale_leagues = []
        for r in rows:
            if r['latest']:
                age = now - int(r['latest'].timestamp())
                if age > 600:   # 10 min without update = stale
                    stale_leagues.append(f"{r['lg']}({age//60}m)")
        if stale_leagues:
            issues.append(f"Stale collector: {', '.join(stale_leagues)}")
            lines.append(f"⚠️  Stale leagues: {_h(', '.join(stale_leagues))}")
        else:
            lines.append("✅ Collector — all leagues active")

    except Exception as e:
        issues.append(f"DB error: {e}")
        lines.append(f"❌ Database error: {_h(str(e)[:80])}")

    # ── 2. Phase lookup status
    try:
        phase_rows = _db_query("""
            SELECT league, iteration, team1_id, team2_id, result
            FROM matches WHERE status=1 AND result IS NOT NULL
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
        """)
        base = {}
        for r in phase_rows:
            lg = r['league'].replace('FC 26.','').replace(' Championship','').strip()
            it = r['iteration']
            if lg not in base or it < base[lg]: base[lg] = it

        table = defaultdict(set)
        conflicts = 0
        for r in phase_rows:
            lg    = r['league'].replace('FC 26.','').replace(' Championship','').strip()
            phase = (r['iteration'] - base[lg]) % 4
            key   = (lg, r['team1_id'], r['team2_id'], phase)
            table[key].add(r['result'])
            if len(table[key]) > 1:
                conflicts += 1

        total_entries = len(table)
        lines.append(f"✅ Lookup — {total_entries:,} entries, {conflicts} conflicts")
        if conflicts > 0:
            issues.append(f"{conflicts} lookup conflicts")

    except Exception as e:
        issues.append(f"Lookup error: {e}")
        lines.append(f"❌ Lookup error: {_h(str(e)[:80])}")

    # ── 3. Phase 0 coverage (next alerts)
    try:
        lines.append("")
        lines.append("📡 <b>Next phase-0 starts (alerts ready):</b>")
        for r in rows:
            lg = r['lg']
            if lg not in base: continue
            cur_phase  = ((r['cur_iter'] or base.get(lg,0)) - base[lg]) % 4
            next_phase = (cur_phase + 1) % 4
            n_next     = sum(1 for (l,_,_,p) in table if l==lg and p==next_phase)

            # Estimate next iter start
            live_rows = _db_query("""
                SELECT MAX(kickoff_time) AS last_kick,
                       COUNT(CASE WHEN status=0 THEN 1 END) AS live
                FROM matches WHERE league LIKE %s
            """, (f'%{lg}%',))
            lr       = live_rows[0]
            est_next = (lr['last_kick'] or now) + (lr['live'] or 0)*1200 + 1200
            secs     = est_next - now
            if secs < 0:
                timing = "starting now"
            elif secs < 3600:
                timing = f"~{secs//60}m"
            else:
                timing = f"~{secs//3600}h {(secs%3600)//60}m"
            icon = "🟢" if n_next > 0 else "🔴"
            lines.append(f"  {icon} {_h(lg)}: ph{next_phase} {timing} → {n_next} pairs")

    except Exception as e:
        lines.append(f"⚠️  Phase estimate error: {_h(str(e)[:60])}")

    # ── 4. API reachability
    try:
        api_url = (f"{config.API_BASE_URL}/service-api/LiveFeed/Get1x2_VZip"
                   f"?sports={config.SPORTS_ID}&count=10&lng=en&gr=666&mode=4"
                   f"&country={config.COUNTRY_ID}&partner={config.PARTNER_ID}"
                   f"&getEmpty=true&virtualSports=true&noFilterBlockEvent=true")
        resp = requests.get(api_url, timeout=8,
                            headers={"User-Agent": "Mozilla/5.0",
                                     "Accept": "application/json"})
        resp.raise_for_status()
        fc26_count = sum(1 for e in resp.json().get('Value', [])
                         if 'FC 26' in e.get('L', '')
                         and not any(t in e.get('L','') for t in config.EXCLUDED_LEAGUE_TERMS))
        lines.append(f"\n✅ 1xBet API — {fc26_count} FC26 matches visible")
    except Exception as e:
        issues.append(f"API unreachable: {e}")
        lines.append(f"\n❌ 1xBet API unreachable: {_h(str(e)[:60])}")

    # ── Final verdict
    lines.append("")
    if not issues:
        lines.append("✅ <b>All systems GREEN</b>")
    else:
        lines.append(f"⚠️  <b>{len(issues)} issue(s) found</b>")
        for issue in issues:
            lines.append(f"  • {_h(issue)}")

    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Weekly performance report
# ─────────────────────────────────────────────────────────────────────────────

def weekly_report() -> str:
    """Generate weekly prediction performance summary."""
    now    = datetime.datetime.now()
    week_ago = now - datetime.timedelta(days=7)
    week_ago_ts = int(week_ago.timestamp())

    lines = [
        "📈 <b>AURA Weekly Performance Report</b>",
        f"🗓 Week ending {now.strftime('%Y-%m-%d')}",
        "",
    ]

    try:
        # Total matches collected this week
        rows = _db_query("""
            SELECT
                TRIM(REPLACE(REPLACE(league,'FC 26.',''),' Championship','')) AS lg,
                COUNT(*) AS matches,
                SUM(CASE WHEN result='H' THEN 1 ELSE 0 END) AS home_wins,
                SUM(CASE WHEN result='D' THEN 1 ELSE 0 END) AS draws,
                SUM(CASE WHEN result='A' THEN 1 ELSE 0 END) AS away_wins,
                AVG(total_goals) AS avg_goals
            FROM matches
            WHERE status=1
              AND EXTRACT(EPOCH FROM created_at) > %s
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
            GROUP BY lg ORDER BY lg
        """, (week_ago_ts,))

        total_week = sum(r['matches'] for r in rows)
        lines.append(f"📊 <b>Matches collected this week: {total_week:,}</b>")
        lines.append("")

        for r in rows:
            n  = r['matches']
            if n == 0: continue
            h  = r['home_wins'] or 0
            d  = r['draws']     or 0
            a  = r['away_wins'] or 0
            ag = float(r['avg_goals'] or 0)
            lines.append(f"  <b>{_h(r['lg'])}</b>  ({n} matches)")
            lines.append(f"  H:{h}({h/n*100:.0f}%)  D:{d}({d/n*100:.0f}%)  "
                         f"A:{a}({a/n*100:.0f}%)  avg_goals:{ag:.2f}")

        # Prediction accuracy from this week
        # We track predictions via the logs but not in DB yet.
        # For now report phase map growth.
        lines.append("")
        lines.append("🧠 <b>Phase map growth this week:</b>")

        cur_rows = _db_query("""
            SELECT
                TRIM(REPLACE(REPLACE(league,'FC 26.',''),' Championship','')) AS lg,
                COUNT(DISTINCT team1_id||'-'||team2_id||'-'||
                      (iteration - (SELECT MIN(i2.iteration) FROM matches i2
                       WHERE i2.league=matches.league)::text)::text) AS pairs_mapped
            FROM matches
            WHERE status=1
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
            GROUP BY lg
        """)
        # Simpler: total unique (pair,phase) entries
        pair_rows = _db_query("""
            SELECT
                TRIM(REPLACE(REPLACE(league,'FC 26.',''),' Championship','')) AS lg,
                COUNT(*) AS total_obs
            FROM matches
            WHERE status=1
              AND league NOT LIKE '%%Italy%%'
              AND league NOT LIKE '%%Simulation%%'
            GROUP BY lg
        """)
        for r in pair_rows:
            lines.append(f"  {_h(r['lg'])}: {r['total_obs']:,} observations")

        # Phase 0 coverage (most important)
        lines.append("")
        lines.append("🎯 <b>Phase 0 predictable pairs (best coverage):</b>")
        all_phase_rows = _db_query("""
            SELECT league, iteration, team1_id, team2_id, result
            FROM matches WHERE status=1 AND result IS NOT NULL
              AND league NOT LIKE '%%Italy%%' AND league NOT LIKE '%%Simulation%%'
        """)
        base = {}
        for r in all_phase_rows:
            lg = r['league'].replace('FC 26.','').replace(' Championship','').strip()
            it = r['iteration']
            if lg not in base or it < base[lg]: base[lg] = it

        phase0 = defaultdict(set)
        for r in all_phase_rows:
            lg    = r['league'].replace('FC 26.','').replace(' Championship','').strip()
            phase = (r['iteration'] - base[lg]) % 4
            if phase == 0:
                phase0[lg].add((r['team1_id'], r['team2_id']))

        for lg, pairs in sorted(phase0.items()):
            lines.append(f"  {_h(lg)}: {len(pairs)} pairs → {len(pairs)} pre-match predictions available")

        # Upcoming cycle info
        lines.append("")
        lines.append("⏭ <b>Collection progress:</b>")
        total_all = _db_query("SELECT COUNT(*) AS n FROM matches WHERE status=1")[0]['n']
        lines.append(f"  Total matches in DB: {total_all:,}")
        lines.append(f"  Collecting since: 2026-11-24  (Day {(now.date()-datetime.date(2026,11,24)).days})")
        lines.append(f"  One full 4-phase cycle ≈ 16 days per league")
        lines.append(f"  Phase map becomes complete after 2 full cycles (~32 days)")

    except Exception as e:
        lines.append(f"❌ Report error: {_h(str(e)[:100])}")

    lines.append("")
    lines.append(f"Next report: {(now + datetime.timedelta(days=7)).strftime('%Y-%m-%d')} 00:00")

    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Scheduler
# ─────────────────────────────────────────────────────────────────────────────

class Reporter:
    """
    Background thread that fires:
      - Daily cross-check at midnight (00:00)
      - Weekly report every Sunday at 00:00
    """

    def __init__(self):
        self.shutdown = threading.Event()
        self._thread  = None

    def start(self):
        self._thread = threading.Thread(
            target=self._run, name="reporter", daemon=True
        )
        self._thread.start()
        logger.info("[REPORTER] Scheduler started — daily check at 00:00, weekly report Sundays")

    def stop(self):
        self.shutdown.set()

    def _run(self):
        while not self.shutdown.is_set():
            now = datetime.datetime.now()

            # Sleep until next midnight
            tomorrow = (now + datetime.timedelta(days=1)).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
            secs_until_midnight = (tomorrow - now).total_seconds()

            logger.info(f"[REPORTER] Next check in {secs_until_midnight/3600:.1f}h "
                        f"({tomorrow.strftime('%Y-%m-%d 00:00')})")

            # Wait — wake up every 60s to allow clean shutdown
            slept = 0
            while slept < secs_until_midnight and not self.shutdown.is_set():
                sleep_chunk = min(60, secs_until_midnight - slept)
                self.shutdown.wait(timeout=sleep_chunk)
                slept += sleep_chunk

            if self.shutdown.is_set():
                break

            # It's midnight — run checks
            fire_dt = datetime.datetime.now()
            logger.info(f"[REPORTER] Midnight — running daily cross-check…")

            try:
                report = daily_crosscheck()
                _send(report)
                logger.info("[REPORTER] Daily cross-check sent.")
            except Exception as e:
                logger.error(f"[REPORTER] Daily check failed: {e}", exc_info=True)
                _send(f"❌ <b>AURA Daily Check FAILED</b>\n{_h(str(e)[:200])}")

            # Sunday = weekday 6 → also send weekly report
            if fire_dt.weekday() == 6:
                logger.info("[REPORTER] Sunday — running weekly report…")
                try:
                    report = weekly_report()
                    _send(report)
                    logger.info("[REPORTER] Weekly report sent.")
                except Exception as e:
                    logger.error(f"[REPORTER] Weekly report failed: {e}", exc_info=True)
                    _send(f"❌ <b>AURA Weekly Report FAILED</b>\n{_h(str(e)[:200])}")
