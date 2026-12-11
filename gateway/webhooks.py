"""Signed webhook delivery with retries (outbox pattern)."""

import hashlib
import hmac
import time
import uuid

import asyncpg
import httpx

from . import logs
from .config import settings
from .filters.url_guard import check_url


def sign(secret: str, timestamp: str, body: bytes) -> str:
    """Signature the receiver recomputes: HMAC-SHA256 over "timestamp.body".

    @param secret - Shared webhook secret
    @param timestamp - Unix seconds as sent in X-Webhook-Timestamp
    @param body - Raw request body
    @returns - "sha256=<hex>"
    """
    mac = hmac.new(secret.encode(), timestamp.encode() + b"." + body, hashlib.sha256)
    return "sha256=" + mac.hexdigest()


def verify(secret: str, timestamp: str, body: bytes, signature: str, max_age_s: float = 300) -> bool:
    """Receiver-side check, also used by our test receiver.

    @param secret - Shared webhook secret
    @param timestamp - X-Webhook-Timestamp header
    @param body - Raw request body
    @param signature - X-Webhook-Signature header
    @param max_age_s - Reject older messages (replay protection)
    @returns - True when the signature matches and the message is fresh
    """
    try:
        if abs(time.time() - int(timestamp)) > max_age_s:
            return False
    except ValueError:
        return False
    return hmac.compare_digest(sign(secret, timestamp, body), signature)


async def enqueue(conn: asyncpg.Connection, call_id: str, url: str, body: str) -> str:
    """Write a delivery in the caller's transaction, next to the call's final state.

    @param conn - Connection inside a transaction
    @param call_id - Call the webhook reports on
    @param url - Receiver URL
    @param body - JSON body text
    @returns - Delivery ID
    """
    delivery_id = str(uuid.uuid4())
    await conn.execute("INSERT INTO webhook_deliveries (id, call_id, url, body) VALUES ($1, $2, $3, $4)",
                       delivery_id, call_id, url, body)
    return delivery_id


async def deliver_due(pool: asyncpg.Pool, client: httpx.AsyncClient, batch: int = 20) -> int:
    """Send every due delivery once. Failures are rescheduled with backoff.

    @param pool - Connection pool
    @param client - HTTP client
    @param batch - Max deliveries per pass
    @returns - How many were attempted
    """
    rows = await pool.fetch(
        "UPDATE webhook_deliveries SET attempts = attempts + 1, lease_until = now() + interval '30 seconds'"
        " WHERE id IN (SELECT id FROM webhook_deliveries WHERE status = 'pending' AND next_attempt_at <= now()"
        " AND (lease_until IS NULL OR lease_until < now()) ORDER BY next_attempt_at LIMIT $1 FOR UPDATE SKIP LOCKED)"
        " RETURNING id, call_id, url, body, attempts", batch)
    for r in rows:
        error = None
        # Re-check at send time: DNS may point somewhere else than at submit time.
        reason = await check_url(r["url"])
        if reason:
            error = f"url_guard: {reason}"
        else:
            ts = str(int(time.time()))
            body = r["body"].encode()
            headers = {"Content-Type": "application/json", "X-Webhook-Id": str(r["id"]),
                       "X-Webhook-Timestamp": ts, "X-Webhook-Signature": sign(settings.webhook_secret, ts, body)}
            try:
                resp = await client.post(r["url"], content=body, headers=headers, timeout=5.0)
                if 200 <= resp.status_code < 300:
                    await pool.execute("UPDATE webhook_deliveries SET status = 'delivered', lease_until = NULL,"
                                       " last_error = NULL WHERE id = $1", r["id"])
                    logs.info("webhook delivered", delivery_id=str(r["id"]), call_id=str(r["call_id"]))
                    continue
                error = f"receiver returned {resp.status_code}"
            except httpx.HTTPError as exc:
                error = type(exc).__name__
        final = r["attempts"] >= settings.webhook_max_attempts or error.startswith("url_guard")
        delay = min(60.0, settings.backoff_base_s * 2 ** (r["attempts"] - 1))
        await pool.execute(
            "UPDATE webhook_deliveries SET status = $2, last_error = $3, lease_until = NULL,"
            " next_attempt_at = now() + make_interval(secs => $4) WHERE id = $1",
            r["id"], "failed" if final else "pending", error, delay)
        logs.warn("webhook attempt failed", delivery_id=str(r["id"]), attempt=r["attempts"], error=error)
    return len(rows)
