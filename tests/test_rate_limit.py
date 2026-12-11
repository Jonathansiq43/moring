"""Feature 2: rate limit, exact under concurrency and across restarts (check 1)."""

import asyncio

import httpx

from conftest import call, make_tool, uid


async def test_50_at_once_exactly_10_pass(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent], max_concurrency=100)
    responses = await asyncio.gather(*[call(client, agent, name, {"message": str(i)}) for i in range(50)])
    codes = sorted(r.status_code for r in responses)
    assert codes.count(200) == 10, codes
    assert codes.count(429) == 40, codes
    limited = next(r for r in responses if r.status_code == 429)
    assert limited.json()["error"]["code"] == "rate_limited"
    assert int(limited.headers["retry-after"]) >= 1
    assert (await stub.stats(name))["executions"] == 10


async def test_limit_is_per_agent_and_per_tool(client, stub):
    a1, a2 = uid("agent"), uid("agent")
    t1 = await make_tool(client, stub.url, "echo", [a1, a2], max_concurrency=50)
    t2 = await make_tool(client, stub.url, "echo", [a1], max_concurrency=50)
    for _ in range(10):
        assert (await call(client, a1, t1, {"message": "x"})).status_code == 200
    assert (await call(client, a1, t1, {"message": "x"})).status_code == 429
    assert (await call(client, a2, t1, {"message": "x"})).status_code == 200
    assert (await call(client, a1, t2, {"message": "x"})).status_code == 200


async def test_limit_survives_restart(spawn, db_url, client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent], max_concurrency=50)
    first = spawn(db_url)
    async with httpx.AsyncClient(base_url=first.url, timeout=10) as c:
        for _ in range(10):
            assert (await call(c, agent, name, {"message": "x"})).status_code == 200
    first.kill()
    second = spawn(db_url)
    async with httpx.AsyncClient(base_url=second.url, timeout=10) as c:
        assert (await call(c, agent, name, {"message": "x"})).status_code == 429
    second.kill()


async def test_window_slides(spawn, db_url, stub):
    gw = spawn(db_url, RATE_LIMIT=3, RATE_WINDOW_S=1.5)
    async with httpx.AsyncClient(base_url=gw.url, timeout=10) as c:
        agent = uid("agent")
        name = await make_tool(c, stub.url, "echo", [agent], max_concurrency=10)
        for _ in range(3):
            assert (await call(c, agent, name, {"message": "x"})).status_code == 200
        assert (await call(c, agent, name, {"message": "x"})).status_code == 429
        await asyncio.sleep(1.7)
        assert (await call(c, agent, name, {"message": "x"})).status_code == 200
    gw.kill()
