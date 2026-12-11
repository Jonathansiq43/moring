"""Feature 11: tool credentials (check 19)."""

import asyncio
import uuid

from conftest import call, make_tool, uid


async def test_credential_never_leaks(client, stub, db, gateway):
    agent = uid("agent")
    secret = f"sk-test-{uuid.uuid4().hex}"
    name = await make_tool(client, stub.url, "echo", [agent])
    await stub.config(name, echo_auth=True)
    texts = []
    r = await client.put(f"/tools/{name}/credential", json={"secret": secret})
    assert r.status_code == 204
    texts.append(r.text)

    ok = await call(client, agent, name, {"message": "hi"})
    texts.append(ok.text)
    assert ok.status_code == 200
    # The tool got it, the agent sees it redacted.
    assert (await stub.stats(name))["auth"] == [f"Bearer {secret}"]
    assert ok.json()["result"]["auth"] == "Bearer [REDACTED]"

    texts.append((await client.get("/tools")).text)
    texts.append((await call(client, agent, name, {"message": 1})).text)
    await stub.config(name, status=500)
    texts.append((await call(client, agent, name, {"message": "fail"})).text)
    texts.append((await client.get("/audit", params={"tool": name})).text)

    for t in texts:
        assert secret not in t
    for table in ("audit_log", "calls", "tool_credentials", "webhook_deliveries"):
        dump = await db.fetchval(f"SELECT coalesce(string_agg(t::text, ''), '') FROM {table} t")
        assert secret not in dump, table
    await asyncio.sleep(0.3)
    assert secret not in gateway.log.read_text(errors="replace")


async def test_rotation_without_downtime(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    await stub.config(name, delay_s=1.0)
    await client.put(f"/tools/{name}/credential", json={"secret": "old-secret-1"})
    running = asyncio.create_task(call(client, agent, name, {"message": "old"}))
    await asyncio.sleep(0.3)
    assert (await client.put(f"/tools/{name}/credential", json={"secret": "new-secret-2"})).status_code == 204
    new = await call(client, agent, name, {"message": "new"})
    old = await running
    assert old.status_code == new.status_code == 200
    keys = (await stub.stats(name))["keys"]
    assert keys[old.json()["call_id"]]["auth"] == "Bearer old-secret-1"
    assert keys[new.json()["call_id"]]["auth"] == "Bearer new-secret-2"
    tools = {t["name"]: t for t in (await client.get("/tools")).json()["tools"]}
    assert tools[name]["credential_version"] == 2
