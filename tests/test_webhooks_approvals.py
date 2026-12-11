"""Features 9 (webhooks, check 17) and 10 (approvals, check 18)."""

import asyncio
import json
import time

from conftest import WEBHOOK_SECRET, call, make_tool, uid, wait_final
from gateway.webhooks import sign, verify


def test_signature_detects_one_changed_byte():
    ts = str(int(time.time()))
    body = b'{"call_id":"abc","status":"succeeded"}'
    sig = sign(WEBHOOK_SECRET, ts, body)
    assert verify(WEBHOOK_SECRET, ts, body, sig)
    tampered = body.replace(b"succeeded", b"succeedeD")
    assert not verify(WEBHOOK_SECRET, ts, tampered, sig)
    assert not verify("other-secret", ts, body, sig)
    assert not verify(WEBHOOK_SECRET, str(int(time.time()) - 3600), body, sign(WEBHOOK_SECRET, str(int(time.time()) - 3600), body))


async def test_async_call_webhook_and_poll(client, stub):
    agent = uid("agent")
    hook = uid("hook")
    name = await make_tool(client, stub.url, "echo", [agent])
    r = await call(client, agent, name, {"message": "bg"}, mode="async",
                   webhook_url=f"{stub.url}/webhooks/receive?bucket={hook}")
    assert r.status_code == 202 and r.json()["status"] == "pending"
    final = await wait_final(client, agent, r.json()["call_id"])
    assert final["status"] == "succeeded" and final["response"]["result"] == {"echo": {"message": "bg"}}
    deadline = time.time() + 5
    while time.time() < deadline and not await stub.webhooks(hook):
        await asyncio.sleep(0.1)
    [d] = await stub.webhooks(hook)
    assert d["valid"] and json.loads(d["body"])["response"]["status"] == "succeeded"


async def test_webhook_retried_until_acknowledged(client, stub):
    agent = uid("agent")
    hook = uid("hook")
    await stub.config(hook, fail_first_n=2)
    name = await make_tool(client, stub.url, "echo", [agent])
    r = await call(client, agent, name, {"message": "x"}, mode="async",
                   webhook_url=f"{stub.url}/webhooks/receive?bucket={hook}")
    deadline = time.time() + 10
    while time.time() < deadline and len(await stub.webhooks(hook)) < 3:
        await asyncio.sleep(0.1)
    ds = await stub.webhooks(hook)
    assert len(ds) == 3 and len({d["delivery_id"] for d in ds}) == 1
    assert json.loads(ds[0]["body"])["call_id"] == r.json()["call_id"]


async def test_internal_webhook_url_blocked(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    for url in ("http://169.254.169.254/hook", "http://127.0.0.1:5432/", "http://localhost/x"):
        r = await call(client, agent, name, {"message": "x"}, mode="async", webhook_url=url)
        assert r.status_code == 400 and r.json()["error"]["details"]["filter"] == "url_guard"


async def _events(client, agent: str, call_id: str) -> list[str]:
    """Audit event names for one call.

    @param client - Gateway client
    @param agent - Agent ID
    @param call_id - Call ID
    @returns - Event names in order
    """
    items = (await client.get("/audit", params={"agent_id": agent, "limit": 1000})).json()["items"]
    return [i["event"] for i in items if i["call_id"] == call_id]


async def test_approval_flow(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "destructive", [agent])
    r = await call(client, agent, name, {"record_id": "r-1"})
    assert r.status_code == 202 and r.json()["status"] == "pending_approval"
    cid = r.json()["call_id"]
    await asyncio.sleep(0.3)
    assert (await stub.stats(name))["received"] == 0

    self_ok = await client.post(f"/calls/{cid}/approve", headers={"X-Approver-Id": agent})
    assert self_ok.status_code == 403 and self_ok.json()["error"]["code"] == "self_approval"
    ok = await client.post(f"/calls/{cid}/approve", headers={"X-Approver-Id": "human-ops-1"})
    assert ok.status_code == 200
    final = await wait_final(client, agent, cid)
    assert final["status"] == "succeeded" and final["response"]["result"] == {"deleted": "r-1"}
    assert (await stub.stats(name))["executions"] == 1
    assert await _events(client, agent, cid) == ["approval_requested", "approval_refused", "call_approved",
                                                  "call_succeeded"]


async def test_approval_expires(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "destructive", [agent])
    cid = (await call(client, agent, name, {"record_id": "r-2"})).json()["call_id"]
    final = await wait_final(client, agent, cid, timeout=10)
    assert final["status"] == "expired" and final["http_status"] == 410
    late = await client.post(f"/calls/{cid}/approve", headers={"X-Approver-Id": "human-ops-1"})
    assert late.status_code == 409
    assert (await stub.stats(name))["received"] == 0
    assert await _events(client, agent, cid) == ["approval_requested", "call_expired"]


async def test_rejection(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "destructive", [agent])
    cid = (await call(client, agent, name, {"record_id": "r-3"})).json()["call_id"]
    r = await client.post(f"/calls/{cid}/reject", headers={"X-Approver-Id": "human-ops-1"})
    assert r.status_code == 200 and r.json()["status"] == "rejected"
    final = await wait_final(client, agent, cid)
    assert final["status"] == "rejected" and final["http_status"] == 403
    assert await _events(client, agent, cid) == ["approval_requested", "call_rejected_by_approver"]
