# =============================================================================
# AURA — market pricing
# =============================================================================
# Turns a stored match row's price columns into a devigged probability for a
# specific dimension outcome, so every "lock" can be measured against what the
# market itself expected instead of being declared impossible.
#
# Nothing here predicts. It answers two narrow questions:
#   what price did the market offer for this outcome, and
#   what probability did that price imply after removing the margin?
# =============================================================================

import json

# Dimensions whose outcomes map cleanly onto a quoted market. Anything absent
# from this set is reported as UNPRICED: we can still count the streak, but we
# cannot claim an edge against a price that was never offered.
DIM_TYPE = {
    "Result":      "1x2",
    "O/U 1.5":     "total",
    "O/U 2.5":     "total",
    "O/U 3.5":     "total",
    "O/U 4.5":     "total",
    "BTTS":        "btts",
    "Exact score": "cs",
    "Total goals": "exact_total",
    "First goal":  "first_goal",
}

LINE_FOR_OU = {
    "O/U 1.5": 1.5,
    "O/U 2.5": 2.5,
    "O/U 3.5": 3.5,
    "O/U 4.5": 4.5,
}


def _num(v):
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return f if f > 0 else None


def _lines(row):
    raw = row.get("odds_total_lines")
    if raw is None:
        return {}
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    out = {}
    for entry in raw or []:
        line = _num(entry.get("line"))
        if line is None:
            continue
        out[round(line, 2)] = (
            _num(entry.get("over")),
            _num(entry.get("under")),
        )
    return out


def _cs_map(row):
    raw = row.get("odds_cs")
    if raw is None:
        return {}
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except ValueError:
            return {}
    return {k: _num(v) for k, v in (raw or {}).items() if _num(v)}


PRICE_FIELDS = ("odds_home", "odds_draw", "odds_away", "odds_btts_yes",
                "odds_btts_no", "odds_fg_team1", "odds_fg_team2")


def has_price(row) -> bool:
    """
    True when a parsed payload or stored row carries at least one usable quote.
    A row with empty JSON placeholders is not priced.
    """
    if not row:
        return False
    if any(_num(row.get(k)) for k in PRICE_FIELDS):
        return True
    return bool(_lines(row) or _cs_map(row))


def _devig(prices):
    """Margin-removed probabilities for a set of mutually exclusive outcomes."""
    vals = [_num(p) for p in prices]
    if any(v is None for v in vals) or len(vals) < 2:
        return None
    raw = [1.0 / v for v in vals]
    total = sum(raw)
    if total <= 0:
        return None
    return [r / total for r in raw]


def _p_over(lines, line):
    """Market probability that total goals exceeds `line`."""
    pair = lines.get(round(line, 2))
    if not pair:
        return None
    probs = _devig([pair[0], pair[1]])
    return probs[0] if probs else None


def outcome_price(row, dim, value):
    """
    Returns (decimal_odds, implied_probability, basis) for one outcome of one
    dimension on one match. Any element may be None when the market that would
    price it was not captured.
    """
    lines = _lines(row)

    if dim == "Result":
        odds = {"H": row.get("odds_home"),
                "D": row.get("odds_draw"),
                "A": row.get("odds_away")}.get(value)
        implied = {"H": row.get("implied_home"),
                   "D": row.get("implied_draw"),
                   "A": row.get("implied_away")}.get(value)
        if implied is not None:
            implied = _num(implied)
            # implied_* columns are already devigged on the full 1X2
            return _num(odds), implied, "1x2"
        probs = _devig([row.get("odds_home"), row.get("odds_draw"),
                        row.get("odds_away")])
        idx = {"H": 0, "D": 1, "A": 2}.get(value)
        if probs and idx is not None:
            return _num(odds), probs[idx], "1x2"
        return _num(odds), None, "1x2"

    if dim in LINE_FOR_OU:
        line = LINE_FOR_OU[dim]
        pair = lines.get(line)
        if not pair:
            return None, None, "total:missing_line"
        probs = _devig([pair[0], pair[1]])
        if not probs:
            return None, None, "total:missing_line"
        idx = 0 if value == "O" else 1
        return pair[idx], probs[idx], "total"

    if dim == "BTTS":
        probs = _devig([row.get("odds_btts_yes"), row.get("odds_btts_no")])
        idx = 0 if value == "Y" else 1
        odds = row.get("odds_btts_yes") if value == "Y" else row.get("odds_btts_no")
        return _num(odds), (probs[idx] if probs else None), "btts"

    if dim == "First goal":
        # A 0-0 result leaves this market unresolvable, so the quoted pair is a
        # conditional price. Labelled so callers do not treat it as absolute.
        probs = _devig([row.get("odds_fg_team1"), row.get("odds_fg_team2")])
        idx = 0 if value == "T1" else 1
        odds = row.get("odds_fg_team1") if value == "T1" else row.get("odds_fg_team2")
        return _num(odds), (probs[idx] if probs else None), "first_goal_conditional"

    if dim == "Exact score":
        cs = _cs_map(row)
        odds = cs.get(str(value))
        if odds is None:
            return None, None, "cs:not_offered"
        # The book publishes nine buckets covering every 11v11 scoreline, so
        # devigging across the bucket set is exact except for the merged "3-1+".
        probs = _devig(list(cs.values()))
        idx = list(cs.keys()).index(str(value)) if str(value) in cs else None
        return odds, (probs[idx] if probs and idx is not None else None), "cs"

    if dim == "Total goals":
        # P(exactly k) = P(over k-0.5) - P(over k+0.5). Needs both lines; the
        # feed quotes 1.5..5.5, so k=0 and k=1 cannot be separated.
        try:
            k = int(value)
        except (TypeError, ValueError):
            return None, None, "exact_total:bad_value"
        lo = _p_over(lines, k - 0.5) if k >= 2 else None
        hi = _p_over(lines, k + 0.5)
        if k == 0:
            under = lines.get(1.5)
            probs = _devig([under[0], under[1]]) if under else None
            return None, None, "exact_total:unpriced_0_1"
        if lo is None or hi is None:
            if k >= 6 and hi is None:
                tail = _p_over(lines, 5.5)
                return None, tail, "exact_total:tail"
            return None, None, "exact_total:no_line"
        return None, max(lo - hi, 0.0), "exact_total"

    return None, None, "unpriced"


def sequence_surprise(probabilities):
    """
    Probability that the market's own prices produce this exact run of
    identical results. Returns None if any observation is unpriced.
    """
    if not probabilities or any(p is None for p in probabilities):
        return None
    p = 1.0
    for v in probabilities:
        p *= max(min(v, 1.0), 1e-12)
    return p


# Values that a priced dimension can take, used to ask "what is the chance this
# pair repeats *something* four times", which is the only fair comparison for a
# streak we noticed after looking at the data.
VALUE_SETS = {
    "Result":      ("H", "D", "A"),
    "O/U 1.5":     ("O", "U"),
    "O/U 2.5":     ("O", "U"),
    "O/U 3.5":     ("O", "U"),
    "O/U 4.5":     ("O", "U"),
    "BTTS":        ("Y", "N"),
    "First goal":  ("T1", "T2"),
    "Total goals": tuple(str(i) for i in range(0, 11)),
    "Exact score": ("0-0", "1-0", "2-0", "3-0", "0-1", "1-1", "0-2", "2-1", "3-1+"),
}


def run_probability(rows, dim):
    """
    Probability that some single value of `dim` repeats across every row in
    `rows`, given the market prices those rows carried. This is the chance
    baseline for a streak, so a 4-repeat of a 10% event is compared against
    3 * 0.10**4 rather than 0.10**4.
    """
    values = VALUE_SETS.get(dim)
    if not values or not rows:
        return None
    total = 0.0
    for value in values:
        p = 1.0
        for row in rows:
            _, implied, _ = outcome_price(row, dim, value)
            if implied is None:
                p = 0.0
                break
            p *= implied
        total += p
    return total if total > 0 else None


# ─────────────────────────────────────────────────────────────────────────────
# Market payload parsing (shared by the collector and the alert engine)
# ─────────────────────────────────────────────────────────────────────────────

CS_T_LABELS = {
    15: "1-0", 16: "2-0", 17: "3-0",
    18: "0-1", 19: "1-1", 20: "0-2",
    21: "3-1+", 22: "2-1", 23: "0-0",
}


def _flatten(events):
    return [e for row in events for e in (row if isinstance(row, list) else [row])]


def parse_odds(ge: list, allow_locked: bool = False) -> dict:
    """
    Extract every market we store from a grouped-events (GE) list.

    Markets decoded:
      G=1    1X2            T=1 home, T=2 draw, T=3 away
      G=2    Asian handicap T=7 home, T=8 away (CE=1 = main line)
      G=5    HT result      T=184 home, T=185 draw, T=186 away, T=187 no goal
      G=11   Correct score  (see CS_T_LABELS)
      G=14   BTTS           T=182 yes, T=183 no
      G=17   Total goals    T=9 over, T=10 under — all lines + main flat
      G=18   HT/FT          T=188 HH, T=189 DD, T=190 AA
      G=19   First goal     T=180 team1, T=181 team2
      G=20   Win to nil     T=388 team1 P=1, T=389 team2 P=1, T=390 0-0 P=1
      G=43   Score first    T=504 team1, T=505 team2
      G=44   HT draw        T=506 yes, T=507 no

    allow_locked=False (pre-match capture) refuses suspended quotes, because a
    price taken after kickoff is an in-play price and would poison the
    pre-match baseline. Callers that want the quote at a specific in-play
    moment must pass True: a goal suspends the market, so the strict filter is
    empty exactly when the snapshot matters.
    """
    result = {
        "odds_home": None, "odds_draw": None, "odds_away": None,
        "odds_total_lines": "[]",
        "odds_total_line": None, "odds_over": None, "odds_under": None,
        "odds_hcap_line": None, "odds_hcap_home": None, "odds_hcap_away": None,
        "odds_btts_yes": None, "odds_btts_no": None,
        "odds_ht_home": None, "odds_ht_draw": None,
        "odds_ht_away": None, "odds_ht_nogoal": None,
        "odds_htft_hh": None, "odds_htft_dd": None, "odds_htft_aa": None,
        "odds_first_team1": None, "odds_first_team2": None,
        "odds_ht_draw_yes": None, "odds_ht_draw_no": None,
        "odds_win_nil_1": None, "odds_win_nil_2": None, "odds_no_goal": None,
        "odds_cs": "{}",
        "odds_fg_team1": None, "odds_fg_team2": None,
        "overround": None,
        "implied_home": None, "implied_draw": None, "implied_away": None,
    }

    for group in ge:
        gid    = group.get("G")
        flat   = _flatten(group.get("E", []))
        open_e = [e for e in flat
                  if allow_locked or not e.get("B", False)]
        if not open_e:
            continue

        by_t = {e["T"]: e for e in open_e if "T" in e}

        if gid == 1 and result["odds_home"] is None:
            result["odds_home"] = by_t.get(1, {}).get("C")
            result["odds_draw"] = by_t.get(2, {}).get("C")
            result["odds_away"] = by_t.get(3, {}).get("C")

        elif gid == 17 and result["odds_total_line"] is None:
            over_e  = [e for e in open_e if e.get("T") == 9 and e.get("P") is not None]
            under_e = [e for e in open_e if e.get("T") == 10 and e.get("P") is not None]
            over_by_p  = {e["P"]: e["C"] for e in over_e}
            under_by_p = {e["P"]: e["C"] for e in under_e}
            all_lines = [
                {"line": p, "over": over_by_p[p], "under": under_by_p.get(p)}
                for p in sorted(over_by_p)
            ]
            result["odds_total_lines"] = json.dumps(all_lines)
            main = [e for e in open_e if e.get("CE") == 1] or open_e
            main_by_t = {e["T"]: e for e in main if "T" in e}
            if 9 in main_by_t and 10 in main_by_t:
                result["odds_total_line"] = main_by_t[9].get("P")
                result["odds_over"]       = main_by_t[9].get("C")
                result["odds_under"]      = main_by_t[10].get("C")

        elif gid == 2 and result["odds_hcap_line"] is None:
            main = [e for e in open_e if e.get("CE") == 1] or open_e
            main_by_t = {e["T"]: e for e in main if "T" in e}
            if 7 in main_by_t and 8 in main_by_t:
                result["odds_hcap_line"] = main_by_t[7].get("P")
                result["odds_hcap_home"] = main_by_t[7].get("C")
                result["odds_hcap_away"] = main_by_t[8].get("C")

        elif gid == 14 and result["odds_btts_yes"] is None:
            result["odds_btts_yes"] = by_t.get(182, {}).get("C")
            result["odds_btts_no"]  = by_t.get(183, {}).get("C")

        elif gid == 5 and result["odds_ht_home"] is None:
            result["odds_ht_home"]   = by_t.get(184, {}).get("C")
            result["odds_ht_draw"]   = by_t.get(185, {}).get("C")
            result["odds_ht_away"]   = by_t.get(186, {}).get("C")
            result["odds_ht_nogoal"] = by_t.get(187, {}).get("C")

        elif gid == 18 and result["odds_htft_hh"] is None:
            result["odds_htft_hh"] = by_t.get(188, {}).get("C")
            result["odds_htft_dd"] = by_t.get(189, {}).get("C")
            result["odds_htft_aa"] = by_t.get(190, {}).get("C")

        elif gid == 43 and result["odds_first_team1"] is None:
            result["odds_first_team1"] = by_t.get(504, {}).get("C")
            result["odds_first_team2"] = by_t.get(505, {}).get("C")

        elif gid == 44 and result["odds_ht_draw_yes"] is None:
            result["odds_ht_draw_yes"] = by_t.get(506, {}).get("C")
            result["odds_ht_draw_no"]  = by_t.get(507, {}).get("C")

        elif gid == 20 and result["odds_win_nil_1"] is None:
            for e in open_e:
                t, p = e.get("T"), e.get("P")
                if t == 388 and p == 1:
                    result["odds_win_nil_1"] = e.get("C")
                elif t == 389 and p == 1:
                    result["odds_win_nil_2"] = e.get("C")
                elif t == 390 and p == 1:
                    result["odds_no_goal"] = e.get("C")

        elif gid == 11 and result["odds_cs"] == "{}":
            cs = {label: by_t[t].get("C")
                  for t, label in CS_T_LABELS.items() if t in by_t}
            if cs:
                result["odds_cs"] = json.dumps(cs)

        elif gid == 19 and result["odds_fg_team1"] is None:
            result["odds_fg_team1"] = by_t.get(180, {}).get("C")
            result["odds_fg_team2"] = by_t.get(181, {}).get("C")

    h, d, a = result["odds_home"], result["odds_draw"], result["odds_away"]
    if h and d and a:
        try:
            overround = (1 / h) + (1 / d) + (1 / a)
            result["overround"]    = round(overround, 6)
            result["implied_home"] = round((1 / h) / overround, 6)
            result["implied_draw"] = round((1 / d) / overround, 6)
            result["implied_away"] = round((1 / a) / overround, 6)
        except ZeroDivisionError:
            pass

    return result


def live_1x2(ge: list) -> dict:
    """In-play 1X2 quote at this instant, falling back to suspended prices."""
    for group in ge or []:
        if group.get("G") != 1:
            continue
        flat = _flatten(group.get("E", []))
        pick = [e for e in flat if not e.get("B", False)] or flat
        by_t = {e["T"]: e for e in pick if "T" in e}
        if not by_t:
            return {}
        return {
            "lh": by_t.get(1, {}).get("C"),
            "ld": by_t.get(2, {}).get("C"),
            "la": by_t.get(3, {}).get("C"),
            "suspended": 1 if any(e.get("B", False) for e in flat) else 0,
        }
    return {}


def count_locks(ge: list) -> int:
    """Count outcomes flagged B=True (suspended) across all groups."""
    return sum(1 for group in ge or []
               for e in _flatten(group.get("E", [])) if e.get("B", False))

