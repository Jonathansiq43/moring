"""Feature 7: per-tool cap (check 10) and circuit breaker (check 11)."""

import asyncio

import httpx

from conftest import call, make_tool, uid, wait_final


async def test_cap_holds_with_20_slow_calls(client, stub):
    agents = [uid("agent"), uid("agent")]
    name = await make_tool(client, stub.url, "slow", agents, max_concurrency=5)
    await stub.config(name, min_s=1.0, max_s=1.0)
    rs = await asyncio.gather(*[call(client, a, name, {}) for a in agents for _ in range(10)])
    codes = [r.status_code for r in rs]
    assert codes.count(200) == 5, codes
    assert codes.count(503) == 15
    assert all(r.json()["error"]["code"] == "tool_busy" for r in rs if r.status_code == 503)
    assert "retry-after" in next(r for r in rs if r.status_code == 503).headers
    st = await stub.stats(name)
    assert st["peak_in_flight"] == 5 and st["received"] == 5


async def test_background_calls_queue_behind_the_cap(client, stub):
    agents = [uid("agent"), uid("agent")]
    name = await make_tool(client, stub.url, "slow", agents, max_concurrency=5)
    await stub.config(name, min_s=0.3, max_s=0.3)
    rs = await asyncio.gather(*[call(client, a, name, {}, mode="async") for a in agents for _ in range(10)])
    assert {r.status_code for r in rs} == {202}
    finals = await asyncio.gather(*[wait_final(client, a, r.json()["call_id"], 30)
                                    for a, r in zip([a for a in agents for _ in range(10)], rs)])
    assert {f["status"] for f in finals} == {"succeeded"}
    st = await stub.stats(name)
    assert st["peak_in_flight"] <= 5 and st["executions"] == 20


async def test_busy_call_frees_its_idempotency_key(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "slow", [agent], max_concurrency=1)
    await stub.config(name, min_s=0.8, max_s=0.8)
    first = asyncio.create_task(call(client, agent, name, {"job": "a"}))
    await asyncio.sleep(0.2)
    busy = await call(client, agent, name, {"job": "b"}, key="k-busy")
    assert busy.status_code == 503
    await first
    again = await call(client, agent, name, {"job": "b"}, key="k-busy")
    assert again.status_code == 200


async def test_circuit_opens_then_recovers(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "flaky", [agent])
    await stub.config(name, fail_rate=1.0)
    r = await call(client, agent, name, {})
    assert r.status_code == 502 and r.json()["attempts"] == 3
    received = (await stub.stats(name))["received"]
    assert received == 3
    for _ in range(3):
        r = await call(client, agent, name, {})
        assert r.status_code == 503 and r.json()["error"]["code"] == "circuit_open"
    assert (await stub.stats(name))["received"] == received

    await stub.config(name, fail_rate=0.0)
    await asyncio.sleep(1.7)
    r = await call(client, agent, name, {})
    assert r.status_code == 200, r.text
    r = await call(client, agent, name, {})
    assert r.status_code == 200


async def test_failed_probe_reopens(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "flaky", [agent])
    await stub.config(name, fail_rate=1.0)
    await call(client, agent, name, {})
    await asyncio.sleep(1.7)
    r = await call(client, agent, name, {})
    # The probe attempt fails, the circuit re-opens, the remaining attempts are refused without a call.
    assert r.status_code == 502
    assert (await stub.stats(name))["received"] == 4
    assert (await call(client, agent, name, {})).json()["error"]["code"] == "circuit_open"


async def test_overload_is_shed_with_503(spawn, db_url, stub):
    gw = spawn(db_url, MAX_INFLIGHT_CALLS=3)
    async with httpx.AsyncClient(base_url=gw.url, timeout=30) as c:
        agents = [uid("agent"), uid("agent")]
        name = await make_tool(c, stub.url, "slow", agents, max_concurrency=10)
        await stub.config(name, min_s=1.0, max_s=1.0)
        rs = await asyncio.gather(*[call(c, a, name, {}) for a in agents for _ in range(4)])
        codes = [r.status_code for r in rs]
        assert codes.count(200) == 3 and codes.count(503) == 5, codes
        shed = next(r for r in rs if r.status_code == 503)
        assert shed.json()["error"]["code"] == "overloaded" and shed.headers["retry-after"] == "1"
        assert (await stub.stats(name))["received"] == 3
        # The in-flight count drops back once the calls finish.
        assert (await call(c, agents[0], name, {})).status_code == 200
    gw.kill()


async def test_retries_respect_the_breaker(spawn, db_url, stub):
    gw = spawn(db_url, BREAKER_THRESHOLD=2)
    async with httpx.AsyncClient(base_url=gw.url, timeout=30) as c:
        agent = uid("agent")
        name = await make_tool(c, stub.url, "flaky", [agent])
        await stub.config(name, fail_rate=1.0)
        r = await call(c, agent, name, {})
    gw.kill()
    body = r.json()
    assert body["attempts"] == 3 and body["error"]["details"]["last_error"] == "circuit_open"
    assert (await stub.stats(name))["received"] == 2
