"""Sample what Postgres sessions are waiting on, to find lock convoys under load.

    python perf/pg_waits.py postgresql://... 20
"""

import asyncio
import sys
from collections import Counter

import asyncpg


async def main(dsn: str, seconds: int) -> None:
    """Sample pg_stat_activity every 100 ms.

    @param dsn - Database URL
    @param seconds - How long to sample
    """
    conn = await asyncpg.connect(dsn)
    waits: Counter = Counter()
    queries: Counter = Counter()
    for _ in range(seconds * 10):
        rows = await conn.fetch(
            "SELECT state, wait_event_type, wait_event, left(regexp_replace(query, '\\s+', ' ', 'g'), 70) AS q"
            " FROM pg_stat_activity WHERE datname = current_database() AND pid <> pg_backend_pid()")
        for r in rows:
            waits[(r["state"], r["wait_event_type"], r["wait_event"])] += 1
            if r["wait_event_type"] == "Lock":
                queries[r["q"]] += 1
        await asyncio.sleep(0.1)
    print("session states (summed over samples):")
    for k, v in waits.most_common(8):
        print(f"  {v:6d} {k}")
    print("queries waiting on locks:")
    for k, v in queries.most_common(5):
        print(f"  {v:6d} {k}")
    await conn.close()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], int(sys.argv[2])))
