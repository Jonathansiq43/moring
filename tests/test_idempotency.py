"""Feature 3: idempotency (check 2)."""

import asyncio
import uuid

from conftest import call, make_tool, uid


async def test_duplicate_while_running_and_after(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    await stub.config(name, delay_s=1.0)
    key = str(uuid.uuid4())
    first = asyncio.create_task(call(client, agent, name, {"message": "once"}, key))
    await asyncio.sleep(0.3)
    during = asyncio.create_task(call(client, agent, name, {"message": "once"}, key))
    r1, r2 = await first, await during
    r3 = await call(client, agent, name, {"message": "once"}, key)
    assert r1.status_code == r2.status_code == r3.status_code == 200
    assert r1.json() == r2.json() == r3.json()
    assert r2.headers.get("idempotent-replayed") == "true"
    assert r3.headers.get("idempotent-replayed") == "true"
    st = await stub.stats(name)
    assert st["executions"] == 1 and st["received"] == 1


async def test_many_concurrent_duplicates_run_once(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    await stub.config(name, delay_s=0.5)
    key = str(uuid.uuid4())
    rs = await asyncio.gather(*[call(client, agent, name, {"message": "x"}, key) for _ in range(10)])
    assert {r.status_code for r in rs} == {200}
    assert len({r.json()["call_id"] for r in rs}) == 1
    assert (await stub.stats(name))["executions"] == 1


async def test_same_key_different_input_is_409(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    key = str(uuid.uuid4())
    assert (await call(client, agent, name, {"message": "a"}, key)).status_code == 200
    r = await call(client, agent, name, {"message": "b"}, key)
    assert r.status_code == 409 and r.json()["error"]["code"] == "idempotency_conflict"
    assert (await stub.stats(name))["executions"] == 1


async def test_keys_are_scoped_per_agent(client, stub):
    a1, a2 = uid("agent"), uid("agent")
    name = await make_tool(client, stub.url, "echo", [a1, a2])
    key = str(uuid.uuid4())
    r1 = await call(client, a1, name, {"message": "a"}, key)
    r2 = await call(client, a2, name, {"message": "a"}, key)
    assert r1.json()["call_id"] != r2.json()["call_id"]


async def test_replay_does_not_use_rate_limit(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    key = str(uuid.uuid4())
    for _ in range(15):
        assert (await call(client, agent, name, {"message": "a"}, key)).status_code == 200
    for _ in range(9):
        assert (await call(client, agent, name, {"message": "b"})).status_code == 200
    assert (await call(client, agent, name, {"message": "c"})).status_code == 429
