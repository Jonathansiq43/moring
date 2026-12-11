"""Per-tool in-flight slots and the circuit breaker, both stored in Postgres."""

import asyncpg


async def sync_slots(conn: asyncpg.Connection, tool: str, n: int) -> None:
    """Make the tool have exactly n slot rows.

    @param conn - Connection
    @param tool - Tool name
    @param n - Max calls in flight
    """
    await conn.execute(
        "INSERT INTO tool_slots (tool_name, slot_no) SELECT $1, g FROM generate_series(1, $2) g"
        " ON CONFLICT DO NOTHING", tool, n)
    await conn.execute("DELETE FROM tool_slots WHERE tool_name = $1 AND slot_no > $2", tool, n)
    await conn.execute("INSERT INTO circuits (tool_name) VALUES ($1) ON CONFLICT DO NOTHING", tool)


async def acquire_slot(pool: asyncpg.Pool, tool: str, call_id: str, lease_s: float) -> int | None:
    """Take a free slot. A slot whose lease ran out (crashed holder) counts as free.

    @param pool - Connection pool
    @param tool - Tool name
    @param call_id - Holder
    @param lease_s - How long the slot is held at most
    @returns - Slot number, or None when the tool is full
    """
    return await pool.fetchval(
        "UPDATE tool_slots SET holder = $2, lease_until = now() + make_interval(secs => $3)"
        " WHERE (tool_name, slot_no) = (SELECT tool_name, slot_no FROM tool_slots WHERE tool_name = $1"
        " AND (holder IS NULL OR lease_until < now()) ORDER BY slot_no LIMIT 1 FOR UPDATE SKIP LOCKED)"
        " RETURNING slot_no", tool, call_id, lease_s)


async def release_slot(pool: asyncpg.Pool, tool: str, slot_no: int, call_id: str) -> None:
    """Free a slot, but only if this call still holds it.

    @param pool - Connection pool
    @param tool - Tool name
    @param slot_no - Slot number
    @param call_id - Holder
    """
    await pool.execute(
        "UPDATE tool_slots SET holder = NULL, lease_until = NULL"
        " WHERE tool_name = $1 AND slot_no = $2 AND holder = $3", tool, slot_no, call_id)


async def circuit_allows(pool: asyncpg.Pool, tool: str, probe_lease_s: float) -> tuple[bool, float]:
    """Ask the breaker whether a call may go through.

    After the cooldown, exactly one caller wins the UPDATE to half_open and becomes the probe.

    @param pool - Connection pool
    @param tool - Tool name
    @param probe_lease_s - How long the probe may take before another probe is allowed
    @returns - (allowed, seconds until retry makes sense)
    """
    row = await pool.fetchrow(
        "WITH probe AS (UPDATE circuits SET state = 'half_open', probe_until = now() + make_interval(secs => $2)"
        " WHERE tool_name = $1 AND ((state = 'open' AND open_until <= now())"
        " OR (state = 'half_open' AND probe_until < now())) RETURNING 1)"
        " SELECT c.state, EXTRACT(EPOCH FROM (greatest(c.open_until, c.probe_until) - now()))::float8 AS wait,"
        " EXISTS (SELECT 1 FROM probe) AS is_probe FROM circuits c WHERE c.tool_name = $1", tool, probe_lease_s)
    if row is None or row["state"] == "closed" or row["is_probe"]:
        return True, 0.0
    return False, max(row["wait"] or 0.0, 0.0)


async def record_success(pool: asyncpg.Pool, tool: str) -> None:
    """Close the circuit after a good answer. Writes nothing when already closed and clean.

    @param pool - Connection pool
    @param tool - Tool name
    """
    await pool.execute(
        "UPDATE circuits SET state = 'closed', failures = 0, open_until = NULL, probe_until = NULL"
        " WHERE tool_name = $1 AND (state <> 'closed' OR failures <> 0)", tool)


async def record_failure(pool: asyncpg.Pool, tool: str, threshold: int, cooldown_s: float) -> None:
    """Count a failure; open the circuit at the threshold or when the probe fails.

    @param pool - Connection pool
    @param tool - Tool name
    @param threshold - Consecutive failures that open the circuit
    @param cooldown_s - How long it stays open
    """
    await pool.execute(
        "UPDATE circuits SET failures = failures + 1,"
        " state = CASE WHEN state = 'half_open' OR failures + 1 >= $2 THEN 'open' ELSE state END,"
        " open_until = CASE WHEN state = 'half_open' OR failures + 1 >= $2"
        "   THEN now() + make_interval(secs => $3) ELSE open_until END,"
        " probe_until = NULL WHERE tool_name = $1", tool, threshold, cooldown_s)
