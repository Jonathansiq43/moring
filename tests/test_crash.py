"""Feature 5 crash safety, slot leak after a crash (feature 7), background calls + webhooks after a crash (check 16).

Each test uses its own database so no other gateway's worker can pick up its calls.
"""

import asyncio
import json
import time
import uuid

import asyncpg
import httpx
import pytest

from conftest import call, make_tool, uid, wait_final


async def _kill_mid_call(gw, coro_factory, after_s: float = 0.6):
    """Start a request, then hard-kill the gateway while it runs.

    @param gw - Gateway process
    @param coro_factory - Returns the request coroutine
    @param after_s - When to kill
    """
    task = asyncio.create_task(coro_factory())
    await asyncio.sleep(after_s)
    assert not task.done(), task.result().text
    gw.kill()
    with pytest.raises(httpx.HTTPError):
        await task


async def test_crash_mid_sync_call_finishes_once(spawn, make_db, stub):
    db = make_db("gwcrash_sync")
    gw = spawn(db)
    agent = uid("agent")
    key = str(uuid.uuid4())
    async with httpx.AsyncClient(base_url=gw.url, timeout=10) as c:
        name = await make_tool(c, stub.url, "echo", [agent])
        await stub.config(name, delay_s=1.5)
        await _kill_mid_call(gw, lambda: call(c, agent, name, {"message": "x"}, key))

    conn = await asyncpg.connect(db)
    row = await conn.fetchrow("SELECT id, status FROM calls WHERE idempotency_key = $1", key)
    assert row["status"] == "running"

    gw2 = spawn(db)
    async with httpx.AsyncClient(base_url=gw2.url, timeout=30) as c:
        # The agent retries with the same key and gets the original call's result.
        r = await call(c, agent, name, {"message": "x"}, key)
    assert r.status_code == 200, r.text
    assert r.json()["call_id"] == str(row["id"]) and r.json()["status"] == "succeeded"
    st = await stub.stats(name)
    assert st["executions"] == 1
    assert st["keys"][str(row["id"])]["executed"] == 1
    events = [r["event"] for r in await conn.fetch("SELECT event FROM audit_log WHERE call_id = $1 ORDER BY seq",
                                                   row["id"])]
    assert events == ["call_recovered", "call_succeeded"]
    await conn.close()
    gw2.kill()


async def test_crash_does_not_leak_slot(spawn, make_db, stub):
    db = make_db("gwcrash_slot")
    gw = spawn(db)
    agent = uid("agent")
    async with httpx.AsyncClient(base_url=gw.url, timeout=10) as c:
        name = await make_tool(c, stub.url, "echo", [agent], max_concurrency=1)
        await stub.config(name, delay_s=1.0)
        await _kill_mid_call(gw, lambda: call(c, agent, name, {"message": "x"}), 0.4)
    gw2 = spawn(db)
    async with httpx.AsyncClient(base_url=gw2.url, timeout=10) as c:
        deadline = time.time() + 10
        codes = []
        while time.time() < deadline:
            r = await call(c, agent, name, {"message": "y"})
            codes.append(r.status_code)
            if r.status_code == 200:
                break
            assert r.status_code == 503 and r.json()["error"]["code"] == "tool_busy"
            await asyncio.sleep(0.3)
    assert codes[-1] == 200, codes
    conn = await asyncpg.connect(db)
    held = await conn.fetchval("SELECT count(*) FROM tool_slots WHERE tool_name = $1 AND holder IS NOT NULL", name)
    assert held == 0
    await conn.close()
    gw2.kill()


async def test_on_crash_fail_marks_outcome_unknown(spawn, make_db, stub):
    db = make_db("gwcrash_fail")
    gw = spawn(db)
    agent = uid("agent")
    key = str(uuid.uuid4())
    async with httpx.AsyncClient(base_url=gw.url, timeout=10) as c:
        name = await make_tool(c, stub.url, "echo", [agent], on_crash="fail")
        await stub.config(name, delay_s=1.5)
        await _kill_mid_call(gw, lambda: call(c, agent, name, {"message": "x"}, key))
    gw2 = spawn(db)
    async with httpx.AsyncClient(base_url=gw2.url, timeout=30) as c:
        r = await call(c, agent, name, {"message": "x"}, key)
    assert r.status_code == 502 and r.json()["error"]["code"] == "outcome_unknown"
    assert (await stub.stats(name))["received"] == 1
    gw2.kill()


async def test_background_call_with_webhook_survives_crash(spawn, make_db, stub):
    db = make_db("gwcrash_async")
    gw = spawn(db)
    agent = uid("agent")
    hook = uid("hook")
    await stub.config(hook, fail_first_n=1)
    async with httpx.AsyncClient(base_url=gw.url, timeout=10) as c:
        name = await make_tool(c, stub.url, "echo", [agent])
        await stub.config(name, delay_s=1.5)
        r = await call(c, agent, name, {"message": "bg"}, mode="async",
                       webhook_url=f"{stub.url}/webhooks/receive?bucket={hook}")
        assert r.status_code == 202, r.text
        call_id = r.json()["call_id"]
        await asyncio.sleep(0.6)
    gw.kill()

    gw2 = spawn(db)
    async with httpx.AsyncClient(base_url=gw2.url, timeout=10) as c:
        final = await wait_final(c, agent, call_id)
        assert final["status"] == "succeeded"
        deadline = time.time() + 15
        while time.time() < deadline and len(await stub.webhooks(hook)) < 2:
            await asyncio.sleep(0.2)
    deliveries = await stub.webhooks(hook)
    assert len(deliveries) >= 2, deliveries
    assert len({d["delivery_id"] for d in deliveries}) == 1
    assert all(d["valid"] for d in deliveries)
    assert json.loads(deliveries[0]["body"])["call_id"] == call_id
    assert (await stub.stats(name))["keys"][call_id]["executed"] == 1
    gw2.kill()
