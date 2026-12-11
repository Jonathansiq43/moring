"""Admission: idempotency claim plus the per-agent, per-tool rate limit."""

from dataclasses import dataclass

import asyncpg

from .errors import ApiError


@dataclass
class NewCall:
    """Fields for a call row about to be inserted."""

    id: str
    agent_id: str
    tool_name: str
    idempotency_key: str
    request_hash: str
    input: dict
    mode: str
    status: str
    lease_s: float | None
    webhook_url: str | None
    approval_ttl_s: float | None
    request_id: str


async def admit(pool: asyncpg.Pool, call: NewCall, limit: int, window_s: float) -> bool:
    """Claim the idempotency key and take one rate-limit token, atomically.

    A 429 rolls back the call row too, so a rejected call never holds its key.

    @param pool - Connection pool
    @param call - The new call
    @param limit - Calls allowed per window
    @param window_s - Sliding window length in seconds
    @returns - True when admitted, False when the key already exists (a duplicate)
    """
    async with pool.acquire() as conn:
        async with conn.transaction():
            # Blocks on the unique index while another request holds the same key.
            inserted = await conn.fetchval(
                "INSERT INTO calls (id, agent_id, tool_name, idempotency_key, request_hash, input, mode, status,"
                " lease_until, webhook_url, approval_expires_at, request_id, next_run_at)"
                " VALUES ($1, $2, $3, $4, $5, $6, $7, $8,"
                " CASE WHEN $9::float8 IS NULL THEN NULL ELSE now() + make_interval(secs => $9) END, $10,"
                " CASE WHEN $11::float8 IS NULL THEN NULL ELSE now() + make_interval(secs => $11) END, $12, now())"
                " ON CONFLICT (agent_id, idempotency_key) DO NOTHING RETURNING id",
                call.id, call.agent_id, call.tool_name, call.idempotency_key, call.request_hash, call.input,
                call.mode, call.status, call.lease_s, call.webhook_url, call.approval_ttl_s, call.request_id)
            if inserted is None:
                return False
            # Serialises only this (agent, tool) pair; that is what keeps the count exact.
            await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1 || '|' || $2, 0))",
                               call.agent_id, call.tool_name)
            row = await conn.fetchrow(
                "WITH pruned AS (DELETE FROM rate_events WHERE agent_id = $1 AND tool_name = $2"
                " AND at <= clock_timestamp() - make_interval(secs => $3))"
                " SELECT count(*) AS n, min(at) AS oldest, clock_timestamp() AS now FROM rate_events"
                " WHERE agent_id = $1 AND tool_name = $2 AND at > clock_timestamp() - make_interval(secs => $3)",
                call.agent_id, call.tool_name, window_s)
            if row["n"] >= limit:
                retry_after = max(1, int(window_s - (row["now"] - row["oldest"]).total_seconds()) + 1)
                raise ApiError(429, "rate_limited", f"more than {limit} calls in {int(window_s)}s for this tool",
                               {"limit": limit, "window_s": window_s}, {"Retry-After": str(retry_after)})
            await conn.execute("INSERT INTO rate_events (agent_id, tool_name, at) VALUES ($1, $2, clock_timestamp())",
                               call.agent_id, call.tool_name)
    return True
