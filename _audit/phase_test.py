import os, sys, math, collections, datetime
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import psycopg2, psycopg2.extras
from locked_engine import norm

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

# ── A: how many of my nulls used in-play-captured odds? ─────────────────────
cur.execute("""
    SELECT count(*) n,
      count(*) FILTER (WHERE created_at > to_timestamp(kickoff_time)) late,
      count(*) FILTER (WHERE created_at > to_timestamp(kickoff_time) + interval '10 min') verylate
    FROM matches WHERE status=1 AND result IS NOT NULL AND odds_home IS NOT NULL
      AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
""")
a = cur.fetchone()
print(f"=== A  odds capture timing (my market-implied null) ===")
print(f"  rows with odds: {a['n']}   first contacted AFTER kickoff: {a['late']} "
      f"({100*a['late']/a['n']:.1f}%)   >10 min after: {a['verylate']}")

# ── B: recurrence tests using ONLY genuine pre-match odds ───────────────────
cur.execute("""
    SELECT league, iteration, team1_id, team2_id, result, total_goals,
           team1_score, team2_score, implied_home, implied_draw, implied_away,
           kickoff_time, created_at
    FROM matches WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
      AND league LIKE 'FC 26.%%' AND league NOT LIKE '%%Italy%%'
      AND created_at <= to_timestamp(kickoff_time)          -- clean pre-match odds only
    ORDER BY league, team1_id, team2_id, iteration
""")
rows = cur.fetchall()
IM = {'H': 'implied_home', 'D': 'implied_draw', 'A': 'implied_away'}
print(f"\n=== B  recurrence, CLEAN pre-match-odds subset only (n={len(rows)}) ===")
pairs = collections.defaultdict(list)
for r in rows:
    pairs[(norm(r['league']), r['team1_id'], r['team2_id'])].append(r)
print(f"{'lag':>4s} {'n':>5s} {'same%':>7s} {'exp%':>6s} {'edge':>6s} {'z':>7s}")
for lag in (1, 2, 3):
    obs = exp = var = n = 0
    for key, o in pairs.items():
        byit = {x['iteration']: x for x in o}
        for it in sorted(byit):
            if it + lag not in byit:
                continue
            A, B = byit[it], byit[it + lag]
            if any(B[k] is None for k in IM.values()):
                continue
            p = float(B[IM[A['result']]])
            n += 1; obs += (A['result'] == B['result']); exp += p; var += p * (1 - p)
    if n:
        print(f"{lag:4d} {n:5d} {100*obs/n:7.2f} {100*exp/n:6.2f} "
              f"{100*(obs-exp)/n:+6.2f} {(obs-exp)/math.sqrt(var):+7.2f}")

# ── C: the actual predictor hypothesis — phase-locked recurrence ─────────────
print("\n=== C  PhaseLookup-as-built: what would iteration N+4 predict? ===")
base = {}
allcur = list(rows)
cur2 = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)
cur2.execute("""
    SELECT league, iteration, team1_id, team2_id, result FROM matches
    WHERE status=1 AND result IS NOT NULL AND league LIKE 'FC 26.%%'
      AND league NOT LIKE '%%Italy%%'
""")
allrows = cur2.fetchall()
for r in allrows:
    lg = norm(r['league'])
    if lg not in base or r['iteration'] < base[lg]:
        base[lg] = r['iteration']
by_lg_it = collections.defaultdict(list)
for r in allrows:
    by_lg_it[(norm(r['league']), r['iteration'])].append(r)
for lg in sorted(base):
    its = sorted({r['iteration'] for r in allrows if norm(r['league']) == lg})
    nxt = max(its) + 1
    phase_next = (nxt - base[lg]) % 4
    phase_prev = {i: (i - base[lg]) % 4 for i in its}
    src = [i for i in its if phase_prev[i] == phase_next]
    print(f"  {lg:22s} base={base[lg]:3d} iters={its} -> iteration {nxt} maps to "
          f"phase {phase_next}; lookup source season = {src if src else 'NONE YET'}")

# ── D: when does the decisive 5th season land? ──────────────────────────────
print("\n=== D  time until each league completes its 4th season ===")
now = datetime.datetime.now(datetime.timezone.utc)
for lg in sorted(base):
    its = sorted({r['iteration'] for r in allrows if norm(r['league']) == lg})
    last = max(its)
    ms = by_lg_it[(lg, last)]
    done = len(ms)
    kick = [m['kickoff_time'] for m in ms if m['kickoff_time']]
    prev = by_lg_it[(lg, its[-2])] if len(its) > 1 else []
    pk = [m['kickoff_time'] for m in prev if m['kickoff_time']]
    if len(pk) >= 2:
        cadence = (max(pk) - min(pk)) / max(len(pk) - 1, 1)
    else:
        cadence = 0
    remaining = max(380 - done, 0) * cadence if cadence else 0
    eta = now + datetime.timedelta(seconds=remaining) if remaining else None
    print(f"  {lg:22s} iter {last}: {done}/380 done, {remaining/86400:.1f}d to go"
          + (f"  -> season ends ~{eta.strftime('%b %d')}" if eta else ""))
cur.close(); cur2.close(); conn.close()
