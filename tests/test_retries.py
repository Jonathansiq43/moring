"""Feature 4: retries, backoff, timeouts (checks 3 and 4)."""

import asyncio
import time

import httpx

from conftest import call, make_tool, uid


async def test_flaky_tool_every_call_ends_final(spawn, db_url, stub, db):
    gw = spawn(db_url, BREAKER_THRESHOLD=1000)
    async with httpx.AsyncClient(base_url=gw.url, timeout=30) as c:
        agent = uid("agent")
        name = await make_tool(c, stub.url, "flaky", [agent], max_concurrency=20)
        rs = await asyncio.gather(*[call(c, agent, name, {"n": i}) for i in range(10)])
    gw.kill()
    statuses = [r.json()["status"] for r in rs]
    assert set(statuses) <= {"succeeded", "failed"}, [r.text for r in rs]
    assert all(r.status_code in (200, 502) for r in rs)
    rows = await db.fetch("SELECT status, attempts FROM calls WHERE tool_name = $1", name)
    assert len(rows) == 10 and all(r["status"] in ("succeeded", "failed") for r in rows)
    st = await stub.stats(name)
    # At 30% failures over 10 calls some retry almost surely happened.
    assert st["received"] >= 10
    assert sum(r["attempts"] for r in rows) == st["received"]


async def test_always_failing_gives_up_after_n_with_growing_backoff(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "flaky", [agent])
    await stub.config(name, fail_rate=1.0)
    r = await call(client, agent, name, {})
    assert r.status_code == 502
    body = r.json()
    assert body["status"] == "failed" and body["error"]["code"] == "tool_failed" and body["attempts"] == 3
    times = (await stub.stats(name))["keys"][body["call_id"]]["times"]
    assert len(times) == 3
    gaps = [b - a for a, b in zip(times, times[1:])]
    # base 0.1s: first wait 0.05-0.1s, second 0.1-0.2s.
    assert gaps[0] >= 0.04 and gaps[1] >= 0.09, gaps


async def test_4xx_is_not_retried(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    await stub.config(name, status=400)
    r = await call(client, agent, name, {"message": "x"})
    assert r.status_code == 422 and r.json()["error"]["code"] == "tool_rejected"
    assert r.json()["attempts"] == 1
    assert (await stub.stats(name))["received"] == 1


async def test_timeout_fires_and_gateway_stays_responsive(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "slow", [agent], timeout_s=0.5)
    await stub.config(name, min_s=3, max_s=3)
    task = asyncio.create_task(call(client, agent, name, {}))
    await asyncio.sleep(0.2)
    t0 = time.perf_counter()
    assert (await client.get("/health")).status_code == 200
    assert time.perf_counter() - t0 < 0.5
    r = await task
    assert r.status_code == 502
    err = r.json()["error"]
    assert err["code"] == "tool_failed" and "timeout" in err["details"]["last_error"]


async def test_connection_error_is_retried(client):
    agent = uid("agent")
    name = uid("dead")
    r = await client.post("/tools", json={"name": name, "url": "http://127.0.0.1:1/x", "input_schema": {}})
    assert r.status_code == 201
    await client.put(f"/agents/{agent}/permissions", json={"tools": [name]})
    r = await call(client, agent, name, {})
    assert r.status_code == 502 and r.json()["attempts"] == 3
    # Windows lets a connect to a closed port hang until our timeout instead of refusing it.
    last = r.json()["error"]["details"]["last_error"]
    assert last == "ConnectError" or last.startswith("timeout"), last
