import os, psycopg2, psycopg2.extras, collections, math

conn = psycopg2.connect(os.environ["DATABASE_URL"], connect_timeout=15)
conn.autocommit = True
cur = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

cur.execute("""
    SELECT count(*) n, min(iteration) mn, max(iteration) mx,
           count(distinct league) lg, count(distinct team1_id) t
    FROM matches WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
""")
print("ALL COMPLETED:", dict(cur.fetchone()))

cur.execute("""
    SELECT league, count(*) n, min(iteration) mn, max(iteration) mx
    FROM matches WHERE status=1 AND result IS NOT NULL AND team1_id != team2_id
    GROUP BY league ORDER BY n DESC LIMIT 40
""")
for r in cur.fetchall():
    print(f"  {r['league'][:44]:44s} n={r['n']:6d} iters {r['mn']}..{r['mx']}")

cur.execute("SELECT count(*) n FROM matches")
print("total rows:", cur.fetchone()['n'])
cur.execute("SELECT status, count(*) n FROM matches GROUP BY status ORDER BY n DESC")
print("status:", [(r['status'], r['n']) for r in cur.fetchall()])
cur.execute("""SELECT column_name, data_type FROM information_schema.columns
               WHERE table_name='matches' ORDER BY ordinal_position""")
print("cols:", [(r['column_name'], r['data_type']) for r in cur.fetchall()])
cur.close(); conn.close()
