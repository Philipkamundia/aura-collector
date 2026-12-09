"""
Walk-forward backtest of the rebuilt engine.

Replays history in kickoff order. At every finished match it knows only what
was finished before that match kicked off, so the streaks, base rates and
grades are the same ones the live engine would have produced. Then it scores
the prediction against the result that actually happened.

Run:  python _audit/backtest_engine.py
"""
import os
import sys
import time
from collections import defaultdict

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

here = os.path.dirname(os.path.abspath(__file__))
for line in open(os.path.join(here, os.pardir, ".env"), encoding="utf-8"):
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

import config
import pricing
from locked_engine import DIMS, norm, shrink, expected_value, grade, db


def load_rows():
    rows = db.rows(
        """SELECT id, league, iteration, kickoff_time, team1_id, team2_id,
                  team1_name, team2_name, result, team1_score, team2_score,
                  total_goals, first_goal_team,
                  odds_home, odds_draw, odds_away,
                  implied_home, implied_draw, implied_away,
                  odds_total_lines, odds_btts_yes, odds_btts_no,
                  odds_fg_team1, odds_fg_team2, odds_cs
           FROM matches
           WHERE status = 1 AND result IS NOT NULL AND team1_id <> team2_id
           ORDER BY kickoff_time, id"""
    )
    return [r for r in rows if config.is_analysable(r['league'])]


def obs_dim(row, dim):
    try:
        v = DIMS[dim](row)
    except Exception:
        return None
    return None if v is None else str(v)


def run(min_streak, rows):
    prior = defaultdict(list)          # pair key → finished observations
    hits = defaultdict(int)            # (scope, dim, value) → count
    denom = defaultdict(int)           # (scope, dim) → count
    slots_at_risk = 0
    stats = {
        'matches': 0, 'predictions': 0,
        'by_dim': defaultdict(lambda: defaultdict(int)),
        'by_grade': defaultdict(lambda: defaultdict(int)),
        'ledger': defaultdict(lambda: defaultdict(float)),
    }

    def base_rate(lg, dim, value):
        for scope in (lg, '*'):
            d = denom.get((scope, dim), 0)
            if d >= 50:
                return hits[(scope, dim, value)] / d
        return 0.5

    for row in rows:
        lg = norm(row['league'])
        key = (lg, row['team1_id'], row['team2_id'])
        obs = prior[key]

        if len(obs) >= min_streak:
            stats['matches'] += 1
            for dim in DIMS:
                vals = [obs_dim(o, dim) for o in obs]
                if any(v is None for v in vals):
                    continue
                slots_at_risk += 1
                if len(set(vals)) != 1:
                    continue
                value = vals[0]
                rate = base_rate(lg, dim, value)
                p_model, p_low = shrink(len(obs), rate)
                odds, implied, basis = pricing.outcome_price(row, dim, value)
                label, ev = grade(p_model, p_low, implied, odds, None)
                actual = obs_dim(row, dim)
                if actual is None:
                    continue
                ok = actual == value

                s = stats['by_dim'][dim]
                s['n'] += 1
                s['hits'] += ok
                if implied is not None:
                    s['implied'] += implied
                    s['ip_n'] += 1
                l = stats['by_grade'][label]
                l['n'] += 1
                l['hits'] += ok
                if odds is not None and odds > 1:
                    profit = (odds - 1) if ok else -1.0
                    g = stats['ledger'][label]
                    g['bets'] += 1
                    g['staked'] += 1.0
                    g['profit'] += profit
                    g['hit_y'] += 1 if ok else 0
                    # also log the naive point-estimate EV the engine reported
                    e = expected_value(p_model, odds)
                    if e is not None:
                        g['claimed_ev'] += e
                if implied is not None:
                    stats['ledger'][label]['implied'] += implied
                    stats['ledger'][label]['ip_n'] += 1
                stats['predictions'] += 1

        for dim in DIMS:
            v = obs_dim(row, dim)
            if v is None:
                continue
            for scope in (lg, '*'):
                hits[(scope, dim, v)] += 1
                denom[(scope, dim)] += 1
        prior[key].append(row)

    return stats, slots_at_risk


rows = load_rows()
print(f"{len(rows)} analysable finished matches, "
      f"{len({(norm(r['league']), r['team1_id'], r['team2_id']) for r in rows})} distinct pairs")
print(f"iteration range: {min(r['iteration'] for r in rows)}.."
      f"{max(r['iteration'] for r in rows)}")

for k in (2, 3, 4):
    print()
    print("=" * 78)
    print(f"MIN_STREAK = {k}  (a pair needs {k} prior identical results to alert)")
    print("=" * 78)
    t0 = time.time()
    stats, slots = run(k, rows)
    print(f"slots at risk: {slots:,}   predictions fired: {stats['predictions']:,}"
          f"   ({time.time()-t0:.0f}s)")
    if not stats['predictions']:
        print("  nothing can fire: the database holds only 4 seasons per league,")
        print("  so a 4-repeat is only observable on the 5th appearance.")
        continue

    print("\n  BY GRADE  (flat 1-unit stakes at the price on offer)")
    print(f"  {'grade':<10} {'bets':>6} {'hit%':>7} {'market%':>8} "
          f"{'P&L/unit':>9} {'claimed EV':>11}")
    for label, g in sorted(stats['ledger'].items()):
        priced = int(g['bets'])
        if not priced:
            continue
        hitl = stats['by_grade'][label]
        hit = 100 * g['hit_y'] / priced
        mk = 100 * g['implied'] / g['ip_n'] if g['ip_n'] else float('nan')
        ce = g['claimed_ev'] / priced
        pl = g['profit'] / priced
        print(f"  {label:<10} {priced:>6} {hit:>6.1f}% {mk:>7.1f}% "
              f"{pl:>+9.3f} {ce:>+11.3f}")

    print("\n  BY DIMENSION")
    print(f"  {'dim':<13} {'preds':>7} {'hit%':>7} {'market%':>8}")
    for dim, s in sorted(stats['by_dim'].items(), key=lambda x: -x[1]['n']):
        if not s['n']:
            continue
        mk = 100 * s['implied'] / s['ip_n'] if s['ip_n'] else float('nan')
        print(f"  {dim:<13} {s['n']:>7} {100*s['hits']/s['n']:>6.1f}% {mk:>7.1f}%")
