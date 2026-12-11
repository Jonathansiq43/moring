"""Feature 1 (registry) and the permission half of feature 2."""

from conftest import call, make_tool, uid


async def test_health(client):
    r = await client.get("/health")
    assert r.status_code == 200 and r.json()["status"] == "ok"
    assert r.headers["x-request-id"]


async def test_register_and_list(client, stub):
    name = await make_tool(client, stub.url, "echo")
    tools = (await client.get("/tools")).json()["tools"]
    assert name in [t["name"] for t in tools]


async def test_register_rejects_bad_schema_and_unknown_filter(client, stub):
    bad = {"name": uid("bad"), "url": f"{stub.url}/echo", "input_schema": {"type": "nope"}}
    r = await client.post("/tools", json=bad)
    assert r.status_code == 400 and r.json()["error"]["code"] == "bad_tool"
    bad = {"name": uid("bad"), "url": f"{stub.url}/echo", "input_schema": {"type": "object"}, "filters": ["nope"]}
    assert (await client.post("/tools", json=bad)).status_code == 400


async def test_schema_violation_is_422_and_tool_not_called(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    r = await call(client, agent, name, {"message": 123})
    assert r.status_code == 422
    err = r.json()["error"]
    assert err["code"] == "schema_validation" and err["details"]["field"] == "$.message"
    r = await call(client, agent, name, {})
    assert r.status_code == 422 and "message" in r.json()["error"]["message"]
    assert (await stub.stats(name))["received"] == 0


async def test_forbidden_tool_is_403(client, stub):
    owner, other = uid("agent"), uid("agent")
    name = await make_tool(client, stub.url, "echo", [owner])
    r = await call(client, other, name, {"message": "hi"})
    assert r.status_code == 403 and r.json()["error"]["code"] == "forbidden"
    assert (await stub.stats(name))["received"] == 0


async def test_unknown_tool_and_missing_agent(client):
    assert (await call(client, "a1", "no_such_tool", {})).status_code == 404
    r = await client.post("/calls", json={"tool": "x", "input": {}})
    assert r.status_code == 400 and r.json()["error"]["code"] == "missing_x_agent_id"


async def test_sync_call_succeeds(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    r = await call(client, agent, name, {"message": "hello"})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["status"] == "succeeded" and body["result"] == {"echo": {"message": "hello"}}
    assert body["attempts"] == 1
    assert float(r.headers["x-gateway-overhead-ms"]) >= 0
