"""Background loop: runs async/approved calls, recovers orphaned ones, expires approvals, sends webhooks."""

import asyncio

from . import logs, webhooks
from .calls import Gateway
from .config import settings

MAX_BACKGROUND = 50


async def claim(gw: Gateway, n: int) -> list[dict]:
    """Claim runnable calls: due pending ones and running ones whose lease ran out (owner crashed).

    @param gw - Gateway
    @param n - Max rows to claim
    @returns - Claimed rows with old_status
    """
    rows = await gw.pool.fetch(
        "WITH c AS (SELECT id, status AS old_status, tool_name FROM calls"
        " WHERE (status = 'pending' AND next_run_at <= now()) OR (status = 'running' AND lease_until < now())"
        " ORDER BY next_run_at LIMIT $1 FOR UPDATE SKIP LOCKED)"
        " UPDATE calls SET status = 'running', updated_at = now(),"
        " lease_until = now() + make_interval(secs => coalesce("
        "   (SELECT timeout_s FROM tools t WHERE t.name = c.tool_name), $2) + $3)"
        " FROM c WHERE calls.id = c.id RETURNING calls.*, c.old_status",
        n, settings.tool_timeout_s, settings.backoff_max_s + settings.lease_grace_s)
    return [dict(r) for r in rows]


async def _guarded(gw: Gateway, call: dict, recovering: bool) -> None:
    """Run one background call and log anything it raises; the lease brings it back later.

    @param gw - Gateway
    @param call - Claimed call row
    @param recovering - Owner crashed mid-call
    """
    try:
        await gw.run_background(call, recovering)
    except Exception:  # noqa: BLE001
        logs.log.exception("background call failed", extra={"fields": {"call_id": str(call["id"])}})


async def run(gw: Gateway) -> None:
    """Loop forever; woken early by gw.wake.

    @param gw - Gateway
    """
    running: set[asyncio.Task] = set()
    while True:
        try:
            await gw.expire_approvals()
            free = MAX_BACKGROUND - len(running)
            if free > 0:
                for call in await claim(gw, free):
                    recovering = call.pop("old_status") == "running"
                    if recovering:
                        logs.warn("recovering orphaned call", call_id=str(call["id"]), attempts=call["attempts"])
                    t = asyncio.create_task(_guarded(gw, call, recovering))
                    running.add(t)
                    t.add_done_callback(running.discard)
            await webhooks.deliver_due(gw.pool, gw.client)
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001
            logs.log.exception("worker pass failed")
        gw.wake.clear()
        try:
            await asyncio.wait_for(gw.wake.wait(), settings.worker_poll_s)
        except asyncio.TimeoutError:
            pass
