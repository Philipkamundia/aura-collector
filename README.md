# AURA — 1xBet FIFA Esports collection and repeat-signal alerting

Three cooperating processes over one Postgres/Supabase database.

| File | Role |
|---|---|
| `main.py` | Single entry point: collector thread + alert engine thread + reporter thread. `railway.toml` starts it. |
| `collector.py` | Polls the operator's live feed, writes every match to `matches`, records goals with game-clock second, period and the in-play 1X2 at that instant, closes rows on the terminal frame. |
| `locked_engine.py` | Reads finished matches, finds team pairs whose outcome *repeats*, prices each repeat against the market actually offering the fixture, sends one Telegram alert per match and stores it in `aura_predictions`. |
| `reporter.py` | Midnight cross-check and Sunday performance report, built from measured database state. |
| `pricing.py` | Market group parsing, devigging, in-play snapshots, per-dimension price lookup. |
| `database.py` | Schema, migrations, writes. `migrate_predictions.py` adds the ledger and status tables. |
| `_audit/` | Probes and verification harnesses, plus superseded scripts (`legacy_*`). |

## What the signal is

Each league runs its own set of teams through a round robin, so the same pair
meets repeatedly, home and away. For every pair with at least `MIN_STREAK`
finished meetings, the engine looks for dimensions where **every one of those
meetings produced the same value** — a result, a total, BTTS, a clean sheet, a
correct score, a first-goal scorer. Both fixture orientations are merged into
one key (a double round robin otherwise hides half the evidence), and the
history is read from the canonical orientation and translated back to the live
fixture before it is priced or labelled.

Every alert carries the numbers, not just the claim:

- how many meetings repeated (`N× in a row`, and across how many seasons —
  two meetings can fall inside one iteration);
- the market's own probability for that outcome at the price on offer;
- a base-rate-shrunk estimate with a one-sided 95% lower bound;
- expected value per unit at that price;
- how many repeats of that length were **expected by chance** across the whole
  searched space, computed as a sum over every pair and dimension tested.

`CYCLE`, `MARGINAL`, `NO_EDGE`, `UNPRICED` and `VALUE` are grades of the
evidence, not promises. Nothing here is guaranteed: 1xBet's feed is the only
source, its RNG is server-side, and the ledger in `aura_predictions` exists so
accuracy claims can be checked rather than asserted.

```sql
SELECT * FROM aura_pred_summary;            -- hit rate vs implied probability by grade
SELECT * FROM aura_engine_status;           -- what the engine last measured
```

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env      # fill in DATABASE_URL, TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
python migrate_predictions.py
python setup_telegram.py  # verifies the bot token and writes TELEGRAM_CHAT_ID into .env
python main.py
```

`config.py` loads `.env` without extra dependencies. `DATABASE_URL` must be a
direct or transaction-pooled Postgres URI; the engine exits rather than guessing
a localhost database.

Telegram needs both a bot token **and** a chat id, and the chat id only exists
after someone has messaged the bot once — send it any message, then re-run
`setup_telegram.py`. `config.py` reads the environment at import, so a process
that is already running keeps logging alerts to stdout until it is restarted.

## Verification tools

```bash
python _audit/collector_unit.py    # capture path against live payloads, stub DB, no writes
python _audit/collector_dryrun.py  # fixed collector, real feed, in-memory DB — nothing written
python _audit/verify_engine.py     # what the repeat cache believes right now
python _audit/dry_run.py           # alerts for currently-listed fixtures, nothing sent
python _audit/probe_status.py      # which feed fields carry which phase
```

## Alert accounting

An alert is only judged when its fixture reaches `status = 1`. A real card is
finished about 14 minutes after kickoff, so `locked_engine` voids any open
prediction older than `RESOLVE_GRACE_SECS` (default 40 min) whose row never
closed — including fixtures the collector never recorded at all. They are stored
as `actual_value = 'VOID'`, stay out of the hit rate, and are counted in the
daily report so a capture gap reads as a capture gap instead of shrinking the
sample silently.

## Match state

`matches.status` is `0` while a fixture is being watched, `1` when a terminal
frame was captured (only these rows feed the analysis), and `3` when the feed
stopped listing the fixture before any finish frame was seen. Status 3 rows keep
their goals for auditing but are excluded from every signal: the scoreline on
them is a part-game number, not a result.
