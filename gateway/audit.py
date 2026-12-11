"""Hash-chained audit log."""

import json
from datetime import datetime, timezone
from typing import Any, Iterable

import asyncpg

from . import canonical
from .filters.pii import mask_value
from .filters.secrets import redact

GENESIS = "0" * 64
VERIFY_BATCH = 5000


def _field(v: str | None) -> str:
    """Length-prefixed field, same as the SQL audit_field().

    @param v - Field value
    @returns - "len:value", or "-1:" for NULL
    """
    return "-1:" if v is None else f"{len(v)}:{v}"


def record_hash(prev_hash: str, seq: int, created_at: datetime, agent_id: str | None,
                tool_name: str | None, call_id: str | None, event: str, payload: str) -> str:
    """Hash one record together with the hash before it. Must match audit_append() in schema.sql.

    @param prev_hash - Hash of the previous record
    @param seq - Sequence number
    @param created_at - Record time (UTC)
    @param agent_id - Calling agent
    @param tool_name - Tool name
    @param call_id - Call ID
    @param event - Event name
    @param payload - Canonical JSON payload text
    @returns - Hex sha256
    """
    fields = [created_at.isoformat(timespec="microseconds"), agent_id, tool_name, call_id, event, payload]
    return canonical.sha256(prev_hash + "|" + str(seq) + "|" + "|".join(_field(f) for f in fields))


def prepare(payload: dict | None, secrets: Iterable[str]) -> tuple[datetime, str, str]:
    """Mask, redact and serialise a payload, and stamp the time.

    @param payload - Event details
    @param secrets - Credential values that must never be stored
    @returns - (created_at, its ISO text, payload text)
    """
    created_at = datetime.now(timezone.utc)
    text = canonical.dumps(redact(mask_value(payload or {}), list(secrets)))
    return created_at, created_at.isoformat(timespec="microseconds"), text


async def append(conn: asyncpg.Connection | asyncpg.Pool, event: str, *, agent_id: str | None,
                 tool_name: str | None, call_id: Any = None, payload: dict | None = None,
                 secrets: Iterable[str] = ()) -> int:
    """Append a record. Payloads are always PII-masked and credential-redacted first.

    On a pool this is one autocommit statement; on a connection it joins the open transaction.

    @param conn - Connection (in a transaction) or pool
    @param event - Event name, e.g. call_succeeded
    @param agent_id - Calling agent
    @param tool_name - Tool name
    @param call_id - Call ID
    @param payload - Event details
    @param secrets - Credential values that must never be stored
    @returns - The new record's seq
    """
    created_at, created_text, text = prepare(payload, secrets)
    return await conn.fetchval("SELECT audit_append($1, $2, $3, $4, $5, $6, $7)", created_at, created_text,
                               agent_id, tool_name, str(call_id) if call_id else None, event, text)


async def append_tx(pool: asyncpg.Pool, event: str, **kw) -> int:
    """Append a record in its own single-statement transaction.

    @param pool - Connection pool
    @param event - Event name
    @param kw - Same keyword arguments as append()
    @returns - The new record's seq
    """
    return await append(pool, event, **kw)


async def verify(pool: asyncpg.Pool, incremental: bool = False) -> dict:
    """Walk the chain and report edits, gaps and missing tail records.

    @param pool - Connection pool
    @param incremental - Start from the last good checkpoint instead of seq 1
    @returns - {"status": "ok"|"broken", "checked": n, "problems": [...]}
    """
    problems: list[dict] = []
    checked = 0
    async with pool.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            head = await conn.fetchrow("SELECT last_seq, last_hash FROM audit_head WHERE id = 1")
            start_seq, prev_hash = 1, GENESIS
            if incremental:
                cp = await conn.fetchrow("SELECT seq, hash FROM audit_checkpoints ORDER BY seq DESC LIMIT 1")
                if cp:
                    row = await conn.fetchrow("SELECT hash FROM audit_log WHERE seq = $1", cp["seq"])
                    if row is None or row["hash"] != cp["hash"]:
                        problems.append({"seq": cp["seq"], "problem": "checkpoint_mismatch"})
                    start_seq, prev_hash = cp["seq"] + 1, cp["hash"]
            expected = start_seq
            last_hash = prev_hash
            async for r in conn.cursor(
                    "SELECT seq, created_at, agent_id, tool_name, call_id, event, payload, prev_hash, hash"
                    " FROM audit_log WHERE seq >= $1 ORDER BY seq", start_seq, prefetch=VERIFY_BATCH):
                checked += 1
                seq = r["seq"]
                if seq != expected:
                    problems.append({"seq": expected, "problem": "missing", "missing_to": seq - 1})
                    if r["prev_hash"] != last_hash:
                        problems.append({"seq": seq, "problem": "broken_link"})
                elif r["prev_hash"] != last_hash:
                    problems.append({"seq": seq, "problem": "broken_link"})
                call_id = str(r["call_id"]) if r["call_id"] else None
                recomputed = record_hash(r["prev_hash"], seq, r["created_at"], r["agent_id"], r["tool_name"],
                                         call_id, r["event"], r["payload"])
                if recomputed != r["hash"]:
                    problems.append({"seq": seq, "problem": "hash_mismatch"})
                last_hash = r["hash"]
                expected = seq + 1
            last_seq = expected - 1
            if head["last_seq"] > last_seq:
                problems.append({"seq": last_seq + 1, "problem": "missing", "missing_to": head["last_seq"]})
            elif head["last_seq"] == last_seq and last_seq >= start_seq and head["last_hash"] != last_hash:
                problems.append({"seq": last_seq, "problem": "head_mismatch"})
    if not problems and last_seq >= start_seq:
        async with pool.acquire() as conn:
            await conn.execute("INSERT INTO audit_checkpoints (seq, hash) VALUES ($1, $2) ON CONFLICT DO NOTHING",
                               last_seq, last_hash)
    return {"status": "ok" if not problems else "broken", "checked": checked,
            "last_seq": last_seq, "problems": problems[:50]}


async def page(pool: asyncpg.Pool, *, agent_id: str | None, tool_name: str | None, since: datetime | None,
               until: datetime | None, after_seq: int, limit: int) -> dict:
    """Read one page of records, keyset-paged on seq.

    @param pool - Connection pool
    @param agent_id - Filter by agent
    @param tool_name - Filter by tool
    @param since - Only records at or after this time
    @param until - Only records before this time
    @param after_seq - Cursor from the previous page
    @param limit - Page size
    @returns - {"items": [...], "next_after_seq": int|None}
    """
    rows = await pool.fetch(
        "SELECT seq, created_at, agent_id, tool_name, call_id, event, payload, prev_hash, hash FROM audit_log"
        " WHERE seq > $1 AND ($2::text IS NULL OR agent_id = $2) AND ($3::text IS NULL OR tool_name = $3)"
        " AND ($4::timestamptz IS NULL OR created_at >= $4) AND ($5::timestamptz IS NULL OR created_at < $5)"
        " ORDER BY seq LIMIT $6", after_seq, agent_id, tool_name, since, until, limit)
    items = [{
        "seq": r["seq"], "created_at": r["created_at"].isoformat(), "agent_id": r["agent_id"],
        "tool": r["tool_name"], "call_id": str(r["call_id"]) if r["call_id"] else None, "event": r["event"],
        "payload": json.loads(r["payload"]), "hash": r["hash"], "prev_hash": r["prev_hash"],
    } for r in rows]
    # Seqs commit in order (head row lock), so a cursor never skips a record written later.
    return {"items": items, "next_after_seq": items[-1]["seq"] if items else after_seq,
            "has_more": len(items) == limit}
