"""
AURA DAILY REPORT
==================
Run manually or on a schedule to get a full performance summary:
  - Overall accuracy by dimension
  - Best and worst performing pairs
  - Break detection history
  - Which dimensions are holding strongest

Usage:
    python daily_report.py              # last 24 hours
    python daily_report.py --days 7     # last 7 days
    python daily_report.py --send       # also send to Telegram
"""

import os, sys, psycopg2, psycopg2.extras, datetime, argparse
from collections import defaultdict

with open('.env') as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            k, v = line.split('=', 1)
            os.environ.setdefault(k.strip(), v.strip())

import config, requests

parser = argparse.ArgumentParser()
parser.add_argument('--days', type=int, default=1)
parser.add_argument('--send', action='store_true')
args = parser.parse_args()

db = psycopg2.connect(os.environ['DATABASE_URL'], connect_timeout=10)
db.autocommit = True
cur = db.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

since = datetime.datetime.utcnow() - datetime.timedelta(days=args.days)

cur.execute("""
SELECT match_id, league, iteration, team1_name, team2_name,
       kickoff_time, dim_name, predicted_value, prior_streak,
       actual_value, correct, alerted_at, resolved_at
FROM aura_predictions
WHERE alerted_at >= %s
  AND correct IS NOT NULL
ORDER BY alerted_at
""", (since,))
rows = cur.fetchall()

if not rows:
    print(f"No resolved predictions in the last {args.days} day(s).")
    sys.exit(0)

# ─── Aggregate ───────────────────────────────────────────────────────────────

total   = len(rows)
correct = sum(1 for r in rows if r['correct'])
wrong   = total - correct
acc     = correct / total * 100

# By dimension
by_dim = defaultdict(lambda: {'c': 0, 'w': 0})
for r in rows:
    d = r['dim_name']
    if r['correct']:
        by_dim[d]['c'] += 1
    else:
        by_dim[d]['w'] += 1

# By league
by_lg = defaultdict(lambda: {'c': 0, 'w': 0})
for r in rows:
    if r['correct']:
        by_lg[r['league']]['c'] += 1
    else:
        by_lg[r['league']]['w'] += 1

# By pair
by_pair = defaultdict(lambda: {'c': 0, 'w': 0, 't1': '', 't2': '', 'lg': ''})
for r in rows:
    key = (r['league'], r['team1_name'], r['team2_name'])
    by_pair[key]['c'] += r['correct']
    by_pair[key]['w'] += (not r['correct'])
    by_pair[key]['t1'] = r['team1_name']
    by_pair[key]['t2'] = r['team2_name']
    by_pair[key]['lg'] = r['league']

# Break events (wrong predictions on pairs that were previously always right)
breaks = [r for r in rows if not r['correct']]

# ─── Format report ───────────────────────────────────────────────────────────

lines = []
period = f"Last {args.days} day(s)"
lines += [
    f"📊 <b>AURA PERFORMANCE REPORT — {period}</b>",
    f"🗓 {datetime.datetime.utcnow().strftime('%Y-%m-%d %H:%M')} UTC",
    "",
    f"{'✅' if acc >= 90 else ('⚠️' if acc >= 70 else '❌')} "
    f"<b>Overall: {correct}/{total} = {acc:.1f}%</b>",
    f"  Correct: {correct}   Wrong: {wrong}",
    "",
]

# Per dimension
lines.append("━━━━━━━━━━━━━━━━━━━━━━━")
lines.append("<b>BY DIMENSION:</b>")
dim_rows = sorted(by_dim.items(), key=lambda x: -(x[1]['c']/(x[1]['c']+x[1]['w'])))
for dim, s in dim_rows:
    t  = s['c'] + s['w']
    da = s['c'] / t * 100
    icon = "✅" if da == 100 else ("⚠️" if da >= 80 else "❌")
    lines.append(f"  {icon} {dim:<22} {s['c']:>4}/{t:<4} = {da:>5.1f}%")

# Per league
lines.append("")
lines.append("━━━━━━━━━━━━━━━━━━━━━━━")
lines.append("<b>BY LEAGUE:</b>")
for lg, s in sorted(by_lg.items()):
    t  = s['c'] + s['w']
    la = s['c'] / t * 100
    icon = "✅" if la == 100 else ("⚠️" if la >= 80 else "❌")
    lines.append(f"  {icon} {lg:<22} {s['c']:>4}/{t:<4} = {la:>5.1f}%")

# Best pairs
lines.append("")
lines.append("━━━━━━━━━━━━━━━━━━━━━━━")
lines.append("<b>PERFECT PAIRS (100% this period):</b>")
perfect = [(k, s) for k, s in by_pair.items() if s['w'] == 0 and s['c'] >= 2]
perfect.sort(key=lambda x: -x[1]['c'])
if perfect:
    for (lg, t1, t2), s in perfect[:10]:
        lines.append(f"  ✅ [{lg}] {t1} vs {t2}  ({s['c']} correct)")
else:
    lines.append("  None with 2+ resolved predictions yet.")

# Broken pairs
if breaks:
    lines.append("")
    lines.append("━━━━━━━━━━━━━━━━━━━━━━━")
    lines.append(f"<b>BREAKS ({len(breaks)} total):</b>")
    for r in breaks[:10]:
        lines.append(
            f"  ❌ [{r['league']}] {r['team1_name']} vs {r['team2_name']}"
            f"  dim={r['dim_name']}  "
            f"pred={r['predicted_value']} actual={r['actual_value']}"
            f"  streak_before={r['prior_streak']}"
        )

# Recommendation
lines.append("")
lines.append("━━━━━━━━━━━━━━━━━━━━━━━")
if acc == 100:
    lines.append("🏆 <b>All predictions correct. Continue as-is.</b>")
elif wrong >= 3:
    lines.append(
        "⚠️ <b>Multiple breaks detected. Review broken pairs "
        "and consider raising MIN_STREAK.</b>"
    )
elif wrong > 0:
    lines.append(
        "📋 <b>Minor breaks. Monitor. No action required yet.</b>"
    )

report = "\n".join(lines)
print(report.replace("<b>", "").replace("</b>", ""))

if args.send:
    r = requests.post(
        f"https://api.telegram.org/bot{config.TELEGRAM_BOT_TOKEN}/sendMessage",
        json={"chat_id": config.TELEGRAM_CHAT_ID, "text": report, "parse_mode": "HTML"},
        timeout=10,
    )
    print(f"\nTelegram: {r.status_code}")

cur.close()
db.close()
