# =============================================================================
# AURA — Reporter
# =============================================================================
# Runs two scheduled jobs inside the main process:
#
#   1. Daily midnight cross-check — capture quality, engine readiness, ledger
#   2. Weekly Sunday report       — measured prediction performance
#
# Both run as a background thread started by main.py.
#
# Nothing here reports structure the data has not shown. The previous version
# described a "phase map" built from iteration modulo 4 — which the backtest
# refuted, mod 4 carries no information about the result — and counted those
# phases as "predictions available". This version states what is actually
# known: how much of each match was captured, whether the alert engine is
# alive, and how the alerts it sent have resolved.
# =============================================================================

import logging
import threading
import datetime

import requests
import psycopg2
import psycopg2.extras

import config

logger = logging.getLogger(__name__)

STALE_WRITE_SECS = 600      # a live match row should be touched this often
TELEGRAM_LIMIT   = 4096


# ─────────────────────────────────────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────────────────────────────────────

def _h(text) -> str:
    return str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _short(league: str) -> str:
    for t in ("FC 26.", " Championship"):
        league = league.replace(t, "")
    return league.strip()


def _pct(part, whole) -> str:
    if not whole:
        return "n/a"
    return f"{100.0 * part / whole:.1f}%"


def _open():
    conn = psycopg2.connect(
        config.DATABASE_URL, connect_timeout=config.DB_CONNECT_TIMEOUT
    )
    conn.autocommit = True
    return conn


def _rows(conn, sql, params=None):
    cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
    cur.execute(sql, params or ())
    out = [dict(r) for r in cur.fetchall()]
    cur.close()
    return out


def _send(text: str) -> bool:
    if not config.TELEGRAM_BOT_TOKEN or not config.TELEGRAM_CHAT_ID:
        logger.info("[REPORTER] (no Telegram configured)\n%s", text[:600])
        return False
    url = f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage"
    try:
        resp = requests.post(url, json={
            "chat_id": config.TELEGRAM_CHAT_ID,
            "text":    text[:TELEGRAM_LIMIT],
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }, timeout=15)
        resp.raise_for_status()
        return True
    except Exception as e:
        logger.error(f"[REPORTER] Telegram send failed: {e}")
        return False


def _league_names(conn):
    """
    League names present in the DB, filtered through the one config predicate.
    Every query used to repeat its own "NOT LIKE Italy" clause, so the report
    and the engine could be describing different datasets.
    """
    rows = _rows(conn, "SELECT DISTINCT league FROM matches")
    return [r['league'] for r in rows if config.is_analysable(r['league'])]


def _feed_url():
    return (f"{config.API_BASE_URL}/service-api/LiveFeed/Get1x2_VZip"
            f"?sports={config.SPORTS_ID}&count=200&lng=en&gr=666&mode=4"
            f"&country={config.COUNTRY_ID}&partner={config.PARTNER_ID}"
            f"&getEmpty=true&virtualSports=true&noFilterBlockEvent=true")


def _grade_table(conn, window=None):
    """Per-signal-grade ledger lines from the prediction table."""
    where  = ""
    params = ()
    if window:
        where  = "WHERE alerted_at > NOW() - make_interval(days => %s)"
        params = (window,)
    rows = _rows(conn, f"""
        SELECT signal_grade,
               COUNT(*)                                        AS alerts,
               COUNT(*) FILTER (WHERE correct IS NOT NULL)     AS resolved,
               COUNT(*) FILTER (WHERE correct)                 AS wins,
               COUNT(*) FILTER (WHERE correct IS NOT NULL
                                AND odds IS NOT NULL)         AS priced,
               AVG(implied)  FILTER (WHERE correct IS NOT NULL) AS mkt,
               AVG(p_model)  FILTER (WHERE correct IS NOT NULL) AS model,
               SUM(CASE WHEN correct THEN odds - 1 ELSE -1 END)
                   FILTER (WHERE correct IS NOT NULL
                           AND odds IS NOT NULL)              AS units
        FROM aura_predictions {where}
        GROUP BY 1 ORDER BY 1
    """, params)
    if not rows:
        return ["  (no predictions recorded in this window)"]
    out = []
    for r in rows:
        mkt = "n/a" if r['mkt'] is None else f"{100 * float(r['mkt']):.1f}%"
        mod = "n/a" if r['model'] is None else f"{100 * float(r['model']):.1f}%"
        pl  = "n/a" if r['units'] is None else f"{float(r['units']):+.1f}u"
        out.append(
            f"  <b>{_h(r['signal_grade'] or '—')}</b> "
            f"{r['alerts']} alerts / {r['resolved']} resolved · "
            f"hit {_pct(r['wins'] or 0, r['resolved'] or 0)} · "
            f"market {mkt} · est {mod} · P/L {pl}"
        )
    return out


def _age_secs(when) -> int:
    return int((datetime.datetime.now(when.tzinfo) - when).total_seconds())


# ─────────────────────────────────────────────────────────────────────────────
# Daily cross-check
# ─────────────────────────────────────────────────────────────────────────────

def daily_crosscheck() -> str:
    """Run health checks and return a formatted Telegram message."""
    now    = datetime.datetime.now()
    issues = []
    lines  = [
        "🔍 <b>AURA Daily Cross-Check</b>",
        f"🕐 {now.strftime('%Y-%m-%d %H:%M')} local",
        "",
    ]

    conn = _open()
    try:
        # ── 1. Volume and seasons collected ───────────────────────────────────
        leagues = _league_names(conn)
        vol = _rows(conn, """
            SELECT league,
                   COUNT(*)                               AS total,
                   COUNT(*) FILTER (WHERE status = 1)     AS finished,
                   COUNT(*) FILTER (WHERE status = 0)     AS live,
                   COUNT(DISTINCT iteration)              AS seasons,
                   MAX(iteration)                         AS max_iter
            FROM matches
            WHERE league = ANY(%s)
            GROUP BY league ORDER BY league
        """, (leagues,))
        if not vol:
            issues.append("collector has written no analysable matches")
        lines.append(f"📊 <b>Database</b>  "
                     f"{sum(r['finished'] for r in vol):,} finished matches "
                     f"across {len(vol)} leagues")
        for r in vol:
            lines.append(f"  {_h(_short(r['league']))}: {r['finished']:,} done, "
                         f"{r['live']} live, {r['seasons']} distinct iterations "
                         f"(max {r['max_iter']})")

        # ── 2. Is the collector still writing? ────────────────────────────────
        wr = _rows(conn, """
            SELECT MAX(last_updated) AS t,
                   COUNT(*) FILTER (WHERE status = 0 AND EXTRACT(EPOCH FROM
                       (NOW() - last_updated)) > %s) AS abandoned,
                   COUNT(*) FILTER (WHERE status = 0) AS open_rows,
                   COUNT(*) FILTER (WHERE status = 3) AS unresolved
            FROM matches WHERE league = ANY(%s)
        """, (STALE_WRITE_SECS, leagues))[0]

        lines.append("")
        if wr['t']:
            age = _age_secs(wr['t'])
            lines.append(f"✍️  Last collector write {age // 60}m ago")
            if age > config.CACHE_REBUILD_SECS:
                issues.append(f"no DB writes for {age // 60}m")
        else:
            issues.append("no collector writes at all")
        if wr['abandoned']:
            lines.append(f"⚠️  {wr['abandoned']} live rows untouched for "
                         f">{STALE_WRITE_SECS}s — no monitor owns them and the "
                         f"reconciler has not closed them yet")
        else:
            lines.append(f"✅ No abandoned live rows "
                         f"({wr['open_rows']} matches in play)")
        if wr['unresolved']:
            lines.append(f"🚫 {wr['unresolved']} rows marked unresolved: the feed "
                         f"stopped listing them before a finish frame, so their "
                         f"scoreline is not a result and they are excluded from "
                         f"every signal")

        # ── 3. Capture quality — the columns the signals depend on ────────────
        cap = _rows(conn, """
            SELECT COUNT(*)                                          AS finished,
                   COUNT(*) FILTER (WHERE odds_home IS NOT NULL)     AS p_1x2,
                   COUNT(*) FILTER (WHERE odds_btts_yes IS NOT NULL) AS p_btts,
                   COUNT(*) FILTER (WHERE odds_total_lines <> '[]'::jsonb)
                                                                     AS p_totals,
                   COUNT(*) FILTER (WHERE odds_cs <> '{}'::jsonb)    AS p_cs,
                   COUNT(*) FILTER (WHERE odds_fg_team1 IS NOT NULL) AS p_fg
            FROM matches WHERE status = 1 AND league = ANY(%s)
        """, (leagues,))[0]
        fin = cap['finished']
        lines += [
            "",
            "🧾 <b>Pre-match price coverage on finished matches</b>",
            f"  1X2 {_pct(cap['p_1x2'], fin)} · BTTS {_pct(cap['p_btts'], fin)} · "
            f"totals {_pct(cap['p_totals'], fin)} · correct score "
            f"{_pct(cap['p_cs'], fin)} · first goal {_pct(cap['p_fg'], fin)}",
        ]
        if fin and cap['p_1x2'] / fin < 0.9:
            issues.append(f"only {_pct(cap['p_1x2'], fin)} of finished matches "
                          f"carry a pre-match 1X2 price")

        goals = _rows(conn, """
            SELECT COUNT(*)                                       AS goals,
                   COUNT(*) FILTER (WHERE g ->> 'H' IS NOT NULL)  AS with_period,
                   COUNT(*) FILTER (WHERE g ->> 'S' IS NOT NULL)  AS with_seconds,
                   COUNT(*) FILTER (WHERE g ->> 'lh' IS NOT NULL) AS with_price
            FROM matches m, jsonb_array_elements(m.goal_data) g
            WHERE m.created_at > NOW() - INTERVAL '2 days'
              AND m.league = ANY(%s)
        """, (leagues,))[0]
        n = goals['goals']
        lines.append(f"🥅 <b>Goals captured in the last 2 days</b> ({n:,})")
        lines.append(f"  period {_pct(goals['with_period'], n)} · exact second "
                     f"{_pct(goals['with_seconds'], n)} · live 1X2 snapshot "
                     f"{_pct(goals['with_price'], n)}")
        if n and goals['with_period'] / n < 0.95:
            issues.append("goals are being stored without a period")
        if n and goals['with_price'] / n < 0.80:
            issues.append("goals are being stored without a live price snapshot")

        # ── 4. Alert engine heartbeat ─────────────────────────────────────────
        lines.append("")
        try:
            st = _rows(conn, "SELECT updated_at, state FROM aura_engine_status "
                             "WHERE id = 1")
            if not st:
                lines.append("🔴 <b>Alert engine</b> — no heartbeat recorded")
                issues.append("engine has not reported")
            else:
                s    = st[0]['state'] or {}
                beat = _age_secs(st[0]['updated_at'])
                lines.append(f"🧠 <b>Alert engine</b> — heartbeat "
                             f"{beat // 60}m ago")
                lines.append(f"  repeat required {s.get('min_streak', '?')}× · "
                             f"{s.get('pairs', 0)} repeating pairs · "
                             f"{s.get('dims', 0)} repeating dimensions · "
                             f"{s.get('watching', 0)} fixtures watched")
                lines.append(f"  {s.get('slots', 0)} pair/dimension slots tested — "
                             f"{s.get('expected_locks', 0):.1f} repeats of that "
                             f"length were expected by chance · "
                             f"{s.get('unpriced_slots', 0)} slots had no price")
                lines.append(f"  alerts sent by this process: "
                             f"{s.get('alerts_sent', 0)}")
                rec = s.get('reconciled')
                if rec:
                    lines.append(f"  row reconciliation: {rec['finished']} stale "
                                 f"rows closed from the feed, {rec['voided']} "
                                 f"marked unresolved of {rec['open']} checked")
                if beat > 2 * config.CACHE_REBUILD_SECS:
                    issues.append(f"engine heartbeat is {beat // 60}m old")
        except psycopg2.ProgrammingError:
            lines.append("🔴 <b>Alert engine</b> — status table missing, so the "
                         "engine has never run against this database")
            issues.append("aura_engine_status does not exist")

        # ── 5. Prediction ledger ──────────────────────────────────────────────
        led = _rows(conn, """
            SELECT COUNT(*)                                     AS alerts,
                   COUNT(*) FILTER (WHERE correct IS NOT NULL)  AS resolved,
                   COUNT(*) FILTER (WHERE p.actual_value = 'VOID') AS voided,
                   COUNT(*) FILTER (WHERE p.actual_value = 'VOID'
                                    AND m.id IS NULL)          AS unrecorded,
                   COUNT(*) FILTER (WHERE correct)              AS wins,
                   COUNT(*) FILTER (WHERE correct IS NOT NULL
                                    AND odds IS NOT NULL)       AS priced,
                   SUM(CASE WHEN correct THEN odds - 1 ELSE -1 END)
                       FILTER (WHERE correct IS NOT NULL
                               AND odds IS NOT NULL)           AS units
            FROM aura_predictions p
            LEFT JOIN matches m ON m.id = p.match_id
        """)[0]
        lines += ["", "📒 <b>Prediction ledger</b>"]
        if not led['alerts']:
            lines.append("  empty — no alert has fired yet")
        else:
            pending = led['alerts'] - led['resolved'] - led['voided']
            lines.append(f"  {led['alerts']} alerts stored, "
                         f"{led['resolved']} resolved, "
                         f"{pending} awaiting a result")
            if led['voided']:
                why = (f"{led['unrecorded']} of them were fixtures the "
                       f"collector never recorded at all"
                       if led['unrecorded'] else "their rows never closed")
                lines.append(f"  🚫 {led['voided']} voided — no finished row "
                             f"ever arrived, so the call could not be judged "
                             f"({why}). Collection loss, not a miss.")
            if led['resolved']:
                roi = ("n/a" if not led['priced'] else
                       f"{100.0 * float(led['units'] or 0) / led['priced']:+.1f}%")
                lines.append(f"  hit {_pct(led['wins'], led['resolved'])} · "
                             f"realised ROI on priced bets {roi}")
                lines += [""] + _grade_table(conn)

        # ── 6. Feed funnel — how far an alert has to get ──────────────────────
        lines.append("")
        try:
            feed    = requests.get(_feed_url(), timeout=12, headers={
                "User-Agent": "Mozilla/5.0",
                "Accept": "application/json"}).json()
            entries = feed.get('Value', []) or []
            fc26    = [e for e in entries if 'FC 26' in e.get('L', '')
                       and config.is_analysable(e.get('L', ''))]
            epoch   = int(now.timestamp())
            pre     = [e for e in fc26
                       if -60 <= e.get('S', 0) - epoch <= 7200]
            pairs = _rows(conn, """
                SELECT league, team1_id, team2_id
                FROM matches
                WHERE status = 1 AND result IS NOT NULL
                  AND team1_id <> team2_id AND league = ANY(%s)
                GROUP BY 1, 2, 3 HAVING COUNT(*) >= %s
            """, (leagues, config.MIN_STREAK))
            keys = set()
            for p in pairs:
                keys.add((p['league'], p['team1_id'], p['team2_id']))
                keys.add((p['league'], p['team2_id'], p['team1_id']))
            hits  = [e for e in pre
                     if (e.get('L'), e.get('O1I'), e.get('O2I')) in keys]
            ready = [e for e in hits
                     if 0 <= e.get('S', 0) - epoch
                     <= config.ALERT_BEFORE_KICKOFF_SECS]
            lines.append(f"✅ <b>Feed</b> — {len(fc26)} analysable FC 26 fixtures, "
                         f"{len(pre)} pre-match within 2h, {len(hits)} on a "
                         f"{config.MIN_STREAK}× repeating pair, "
                         f"{len(ready)} inside the alert window")
            if not fc26:
                issues.append("feed returned no analysable FC 26 fixtures")
        except Exception as e:
            issues.append(f"feed unreachable: {str(e)[:70]}")
            lines.append(f"❌ 1xBet feed unreachable: {_h(str(e)[:70])}")

    finally:
        conn.close()

    lines.append("")
    if not issues:
        lines.append("✅ <b>All systems GREEN</b>")
    else:
        lines.append(f"⚠️  <b>{len(issues)} issue(s)</b>")
        for i in issues:
            lines.append(f"  • {_h(i)}")

    return "\n".join(lines)


# ─────────────────────────────────────────────────────────────────────────────
# Weekly performance report
# ─────────────────────────────────────────────────────────────────────────────

def weekly_report() -> str:
    """Generate weekly prediction performance summary."""
    now   = datetime.datetime.now()
    lines = [
        "📈 <b>AURA Weekly Performance Report</b>",
        f"🗓 Week ending {now.strftime('%Y-%m-%d')}",
        "",
    ]

    conn = _open()
    try:
        leagues = _league_names(conn)
        first   = _rows(conn, "SELECT MIN(created_at) AS t FROM matches "
                              "WHERE league = ANY(%s)", (leagues,))[0]['t']
        days = (now.date() - first.date()).days if first else 0
        lines.append(f"🗓 Collecting for {days} days (first row "
                     f"{first.strftime('%Y-%m-%d') if first else '—'})")

        rows = _rows(conn, """
            SELECT league,
                   COUNT(*) AS matches,
                   COUNT(*) FILTER (WHERE result = 'H') AS h,
                   COUNT(*) FILTER (WHERE result = 'D') AS d,
                   COUNT(*) FILTER (WHERE result = 'A') AS a,
                   AVG(total_goals) AS avg_goals
            FROM matches
            WHERE status = 1
              AND created_at > NOW() - INTERVAL '7 days'
              AND league = ANY(%s)
            GROUP BY league ORDER BY league
        """, (leagues,))
        lines.append(f"📊 <b>Matches collected this week: "
                     f"{sum(r['matches'] for r in rows):,}</b>")
        lines.append("")
        for r in rows:
            n = r['matches']
            if not n:
                continue
            lines.append(
                f"  <b>{_h(_short(r['league']))}</b> ({n:,}) · "
                f"H {100 * r['h'] / n:.0f}% · D {100 * r['d'] / n:.0f}% · "
                f"A {100 * r['a'] / n:.0f}% · goals "
                f"{float(r['avg_goals'] or 0):.2f}"
            )

        lines += ["", "📒 <b>Alerts fired in the last 7 days</b>"]
        lines += _grade_table(conn, window=7)

        # Calibration: does a higher market price mean a higher hit rate?
        cal = _rows(conn, """
            SELECT bucket,
                   COUNT(*)     AS n,
                   AVG(implied) AS mkt,
                   AVG(p_model) AS model,
                   AVG(actual)  AS actual
            FROM (
                SELECT NTILE(5) OVER (ORDER BY implied)        AS bucket,
                       implied, p_model,
                       CASE WHEN correct THEN 1.0 ELSE 0.0 END AS actual
                FROM aura_predictions
                WHERE correct IS NOT NULL AND implied IS NOT NULL
                  AND alerted_at > NOW() - INTERVAL '28 days'
            ) t
            GROUP BY bucket ORDER BY bucket
        """)
        lines += ["", "📏 <b>Calibration by market-price quintile (28 days)</b>"]
        judged = sum(c['n'] for c in cal)
        if judged == 0:
            lines.append("  (no resolved, priced alerts yet)")
        else:
            for c in cal:
                lines.append(
                    f"  q{c['bucket']}: n={c['n']:,} · market "
                    f"{100 * float(c['mkt']):.1f}% · est "
                    f"{100 * float(c['model']):.1f}% · hit "
                    f"{100 * float(c['actual']):.1f}%"
                )
            spread = 100 * (float(cal[-1]['actual']) - float(cal[0]['actual']))
            if judged < 40 or len(cal) < 5:
                # Five buckets cannot be read from a handful of bets — a single
                # row per bucket produces a ±100 point "spread" out of noise,
                # which is exactly the kind of number that gets mistaken for a
                # signal.
                lines.append(f"  {judged} priced alerts judged — too few to read "
                             f"a calibration curve (5 buckets need ~40+)")
            else:
                lines.append(f"  top−bottom hit spread: {spread:+.1f} points")
                lines.append("A usable edge needs that spread positive and "
                             "stable; noise gives ~0.")

        # How long a repeat actually runs
        streak = _rows(conn, """
            SELECT prior_streak,
                   COUNT(*)                                    AS alerts,
                   COUNT(*) FILTER (WHERE correct)             AS kept,
                   COUNT(*) FILTER (WHERE correct IS NOT NULL) AS judged
            FROM aura_predictions
            WHERE alerted_at > NOW() - INTERVAL '28 days'
            GROUP BY 1 ORDER BY 1
        """)
        lines += ["", "🔁 <b>Did the repeat survive to the next fixture?</b>"]
        if streak:
            for s in streak:
                lines.append(f"  after {s['prior_streak']} repeats: "
                             f"{_pct(s['kept'] or 0, s['judged'] or 0)} kept it "
                             f"({s['kept'] or 0}/{s['judged'] or 0} judged of "
                             f"{s['alerts']} alerts)")
        else:
            lines.append("  (no alerts yet)")

        lines += ["", f"Next report: "
                      f"{(now + datetime.timedelta(days=7)).strftime('%Y-%m-%d')} 00:00"]
    finally:
        conn.close()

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
        logger.info("[REPORTER] Scheduler started — daily check at 00:00, "
                    "weekly report Sundays")

    def stop(self):
        self.shutdown.set()

    def run_now(self):
        """Send the daily cross-check immediately — used to verify delivery."""
        report = daily_crosscheck()
        return _send(report), report

    def _run(self):
        while not self.shutdown.is_set():
            now = datetime.datetime.now()
            tomorrow = (now + datetime.timedelta(days=1)).replace(
                hour=0, minute=0, second=0, microsecond=0
            )
            remaining = (tomorrow - now).total_seconds()
            logger.info(f"[REPORTER] Next check in {remaining / 3600:.1f}h "
                        f"({tomorrow.strftime('%Y-%m-%d 00:00')})")

            while remaining > 0 and not self.shutdown.is_set():
                step = min(60, remaining)
                self.shutdown.wait(timeout=step)
                remaining -= step

            if self.shutdown.is_set():
                break

            fired_at = datetime.datetime.now()
            logger.info("[REPORTER] Midnight — running daily cross-check…")
            try:
                ok = _send(daily_crosscheck())
                logger.info("[REPORTER] Daily cross-check "
                            + ("sent." if ok else "NOT delivered."))
            except Exception as e:
                logger.error(f"[REPORTER] Daily check failed: {e}", exc_info=True)
                _send(f"❌ <b>AURA Daily Check FAILED</b>\n{_h(str(e)[:300])}")

            # Sunday = weekday 6 → also send the weekly report
            if fired_at.weekday() == 6:
                logger.info("[REPORTER] Sunday — running weekly report…")
                try:
                    ok = _send(weekly_report())
                    logger.info("[REPORTER] Weekly report "
                                + ("sent." if ok else "NOT delivered."))
                except Exception as e:
                    logger.error(f"[REPORTER] Weekly report failed: {e}",
                                 exc_info=True)
                    _send(f"❌ <b>AURA Weekly Report FAILED</b>\n{_h(str(e)[:300])}")
