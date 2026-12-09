"""
Create the predictions tracking table.
Run once before starting the engine.
"""
import os, psycopg2

with open('.env') as f:
    for line in f:
        line = line.strip()
        if line and not line.startswith('#') and '=' in line:
            k, v = line.split('=', 1)
            os.environ.setdefault(k.strip(), v.strip())

db = psycopg2.connect(os.environ['DATABASE_URL'], connect_timeout=10)
db.autocommit = True
cur = db.cursor()

cur.execute("""
CREATE TABLE IF NOT EXISTS aura_predictions (
    id               SERIAL PRIMARY KEY,
    match_id         BIGINT NOT NULL,
    league           TEXT NOT NULL,
    iteration        INTEGER NOT NULL,
    team1_name       TEXT NOT NULL,
    team2_name       TEXT NOT NULL,
    kickoff_time     BIGINT NOT NULL,
    -- what we predicted
    dim_name         TEXT NOT NULL,       -- e.g. 'Result', 'O/U 1.5', 'BTTS'
    predicted_value  TEXT NOT NULL,       -- e.g. 'A', 'O', 'Y'
    prior_streak     INTEGER NOT NULL,    -- how many consecutive iters matched
    -- what happened
    actual_value     TEXT DEFAULT NULL,
    correct          BOOLEAN DEFAULT NULL,
    -- timing
    alerted_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at      TIMESTAMPTZ DEFAULT NULL,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
""")

cur.execute("""
CREATE INDEX IF NOT EXISTS idx_pred_match
ON aura_predictions (match_id);
""")

cur.execute("""
CREATE INDEX IF NOT EXISTS idx_pred_resolved
ON aura_predictions (correct, created_at);
""")

print("Table aura_predictions ready.")
cur.close()
db.close()
