"""Admission: idempotency claim plus the per-agent, per-tool rate limit."""

import math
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
    """Claim the idempotency key and take one rate-limit token in one statement (admit_call in schema.sql).

    A 429 removes the call row too, so a rejected call never holds its key.

    @param pool - Connection pool
    @param call - The new call
    @param limit - Calls allowed per window
    @param window_s - Sliding window length in seconds
    @returns - True when admitted, False when the key already exists (a duplicate)
    """
    row = await pool.fetchrow(
        "SELECT outcome, retry_after FROM admit_call($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)",
        call.id, call.agent_id, call.tool_name, call.idempotency_key, call.request_hash, call.input, call.mode,
        call.status, call.lease_s, call.webhook_url, call.approval_ttl_s, call.request_id, limit, window_s)
    if row["outcome"] == "limited":
        raise ApiError(429, "rate_limited", f"more than {limit} calls in {int(window_s)}s for this tool",
                       {"limit": limit, "window_s": window_s},
                       {"Retry-After": str(max(1, math.ceil(row["retry_after"])))})
    return row["outcome"] == "admitted"
