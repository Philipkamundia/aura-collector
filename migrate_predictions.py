"""
Idempotent migration: give aura_predictions the columns needed to record
measured probabilities, the price, and the resulting expected value — so the
table reports accuracy instead of just intent.

Run once:  python migrate_predictions.py
"""
import os
import psycopg2

def _env():
    if os.path.exists(".env"):
        with open(".env") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    os.environ.setdefault(k.strip().strip('"'), v.strip().strip('"'))

_env()
url = os.environ.get("DATABASE_URL", "")
if not url:
    raise SystemExit("DATABASE_URL not set")

conn = psycopg2.connect(url, connect_timeout=20)
conn.autocommit = True
cur = conn.cursor()

cur.execute("CREATE TABLE IF NOT EXISTS aura_predictions ("
            " id SERIAL PRIMARY KEY, match_id BIGINT NOT NULL, league TEXT NOT NULL,"
            " iteration INTEGER NOT NULL, team1_name TEXT NOT NULL, team2_name TEXT NOT NULL,"
            " kickoff_time BIGINT NOT NULL, dim_name TEXT NOT NULL, predicted_value TEXT NOT NULL,"
            " prior_streak INTEGER NOT NULL, actual_value TEXT, correct BOOLEAN,"
            " alerted_at TIMESTAMPTZ NOT NULL DEFAULT NOW(), resolved_at TIMESTAMPTZ,"
            " created_at TIMESTAMPTZ NOT NULL DEFAULT NOW())")

for col, typ in [
    ("odds",         "NUMERIC"),   # price offered at alert time
    ("implied",      "NUMERIC"),   # devigged market probability of that pick
    ("p_model",      "NUMERIC"),   # base-rate-shrunk estimate from our history
    ("p_base",       "NUMERIC"),   # unconditional base rate of that value
    ("edge",         "NUMERIC"),   # p_model - implied
    ("ev",           "NUMERIC"),   # expected profit per 1 unit at `odds`
    ("signal_grade", "TEXT"),      # VALUE / MARGINAL / NO_EDGE / CYCLE / UNPRICED
    ("price_basis",  "TEXT"),      # which market the price came from
]:
    cur.execute(f"ALTER TABLE aura_predictions ADD COLUMN IF NOT EXISTS {col} {typ}")

cur.execute("CREATE UNIQUE INDEX IF NOT EXISTS uq_pred_match_dim "
            "ON aura_predictions (match_id, dim_name)")
cur.execute("CREATE INDEX IF NOT EXISTS idx_pred_resolved "
            "ON aura_predictions (correct, created_at)")
cur.execute("CREATE INDEX IF NOT EXISTS idx_pred_open "
            "ON aura_predictions (resolved_at) WHERE resolved_at IS NULL")

# The alert engine keeps one row here so the daily cross-check can state what
# the engine sees (pairs, slots, repeats expected by chance) and prove it is
# still running, instead of recomputing it in the reporter.
cur.execute("CREATE TABLE IF NOT EXISTS aura_engine_status ("
            " id SMALLINT PRIMARY KEY DEFAULT 1,"
            " updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),"
            " state JSONB NOT NULL DEFAULT '{}')")

cur.execute("""
CREATE OR REPLACE VIEW aura_pred_summary AS
SELECT dim_name,
       signal_grade,
       count(*)                                            AS bets,
       count(*) FILTER (WHERE correct)                     AS wins,
       round(100.0 * count(*) FILTER (WHERE correct)
             / NULLIF(count(*) FILTER (WHERE correct IS NOT NULL), 0), 2) AS hit_pct,
       round(avg(implied)  FILTER (WHERE correct IS NOT NULL) * 100, 2)   AS implied_pct,
       round(avg(p_model)  FILTER (WHERE correct IS NOT NULL) * 100, 2)   AS model_pct,
       count(*) FILTER (WHERE correct IS NOT NULL AND odds IS NOT NULL)   AS priced_bets,
       round(sum(CASE WHEN correct AND odds IS NOT NULL THEN odds - 1
                      WHEN NOT correct AND odds IS NOT NULL THEN -1
                 END)
             / NULLIF(count(*) FILTER (WHERE correct IS NOT NULL
                                       AND odds IS NOT NULL), 0), 4)      AS ev_per_unit
FROM aura_predictions
GROUP BY 1, 2 ORDER BY 1, 2
""")

cur.execute("""
SELECT column_name FROM information_schema.columns
WHERE table_name='aura_predictions' ORDER BY ordinal_position
""")
print("aura_predictions columns:", [r[0] for r in cur.fetchall()])
cur.close(); conn.close()
print("Migration complete. View aura_pred_summary ready.")
