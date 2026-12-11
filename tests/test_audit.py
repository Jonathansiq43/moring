"""Feature 6 tamper-evident audit log (checks 6, 7, 20) and feature 12 paging (check 21).

Tampering tests restore what they changed so the shared chain stays valid.
"""

import asyncio

from conftest import call, make_tool, uid


async def _calls(client, stub, n: int = 3) -> None:
    """Make n audited calls.

    @param client - Gateway client
    @param stub - Stub helper
    @param n - Number of calls
    """
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent], max_concurrency=50)
    for i in range(n):
        assert (await call(client, agent, name, {"message": f"m{i}"})).status_code == 200


async def _restore(db, rows) -> None:
    """Put deleted audit rows back.

    @param db - Connection
    @param rows - Saved rows
    """
    for r in rows:
        await db.execute(
            "INSERT INTO audit_log (seq, created_at, agent_id, tool_name, call_id, event, payload, prev_hash, hash)"
            " VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)", *r.values())


async def test_chain_ok(client, stub):
    await _calls(client, stub)
    body = (await client.get("/audit/verify")).json()
    assert body["status"] == "ok", body


async def test_edited_row_is_reported(client, stub, db):
    await _calls(client, stub)
    seq = await db.fetchval("SELECT last_seq FROM audit_head") - 1
    original = await db.fetchval("SELECT payload FROM audit_log WHERE seq = $1", seq)
    await db.execute("UPDATE audit_log SET payload = replace(payload, 'm1', 'XX') WHERE seq = $1", seq)
    try:
        body = (await client.get("/audit/verify")).json()
        assert body["status"] == "broken"
        assert {"seq": seq, "problem": "hash_mismatch"} in body["problems"]
    finally:
        await db.execute("UPDATE audit_log SET payload = $2 WHERE seq = $1", seq, original)
    assert (await client.get("/audit/verify")).json()["status"] == "ok"


async def test_deleted_row_is_reported(client, stub, db):
    await _calls(client, stub)
    seq = await db.fetchval("SELECT last_seq FROM audit_head") - 1
    saved = await db.fetch("SELECT * FROM audit_log WHERE seq = $1", seq)
    await db.execute("DELETE FROM audit_log WHERE seq = $1", seq)
    try:
        body = (await client.get("/audit/verify")).json()
        assert body["status"] == "broken"
        assert {"seq": seq, "problem": "missing", "missing_to": seq} in body["problems"]
        assert {"seq": seq + 1, "problem": "broken_link"} in body["problems"]
    finally:
        await _restore(db, [dict(r) for r in saved])
    assert (await client.get("/audit/verify")).json()["status"] == "ok"


async def test_deleting_newest_three_is_reported(client, stub, db):
    await _calls(client, stub, 4)
    last = await db.fetchval("SELECT last_seq FROM audit_head")
    saved = await db.fetch("SELECT * FROM audit_log WHERE seq > $1 ORDER BY seq", last - 3)
    await db.execute("DELETE FROM audit_log WHERE seq > $1", last - 3)
    try:
        body = (await client.get("/audit/verify")).json()
        assert body["status"] == "broken"
        assert {"seq": last - 2, "problem": "missing", "missing_to": last} in body["problems"]
    finally:
        await _restore(db, [dict(r) for r in saved])
    assert (await client.get("/audit/verify")).json()["status"] == "ok"


async def test_concurrent_writes_never_fork(client, stub, db):
    agents = [uid("agent") for _ in range(3)]
    name = await make_tool(client, stub.url, "echo", agents, max_concurrency=50)
    before = await db.fetchval("SELECT last_seq FROM audit_head")
    rs = await asyncio.gather(*[call(client, a, name, {"message": "x"}) for a in agents for _ in range(10)])
    assert {r.status_code for r in rs} == {200}
    rows = await db.fetch("SELECT seq, prev_hash FROM audit_log WHERE seq > $1 ORDER BY seq", before)
    assert len(rows) >= 30
    assert len({r["prev_hash"] for r in rows}) == len(rows)
    assert [r["seq"] for r in rows] == list(range(before + 1, before + 1 + len(rows)))
    assert (await client.get("/audit/verify")).json()["status"] == "ok"


async def test_paging_while_writing_skips_nothing(client, stub, db):
    agents = [uid("agent") for _ in range(4)]
    name = await make_tool(client, stub.url, "echo", agents, max_concurrency=50)
    start = await db.fetchval("SELECT last_seq FROM audit_head")

    async def writer():
        """Write 40 records while the reader pages."""
        for a in agents:
            await asyncio.gather(*[call(client, a, name, {"message": "p"}) for _ in range(10)])

    task = asyncio.create_task(writer())
    seen: list[int] = []
    cursor = start
    while True:
        page = (await client.get("/audit", params={"after_seq": cursor, "limit": 7, "tool": name})).json()
        seen += [i["seq"] for i in page["items"]]
        cursor = page["next_after_seq"]
        if task.done() and not page["has_more"]:
            break
        await asyncio.sleep(0.02)
    await task
    expected = [r["seq"] for r in await db.fetch(
        "SELECT seq FROM audit_log WHERE seq > $1 AND tool_name = $2 ORDER BY seq", start, name)]
    assert len(seen) == len(set(seen)) == 40
    assert seen == expected


async def test_audit_filters(client, stub):
    agent = uid("agent")
    name = await make_tool(client, stub.url, "echo", [agent])
    assert (await call(client, agent, name, {"message": "f"})).status_code == 200
    page = (await client.get("/audit", params={"agent_id": agent})).json()
    assert [i["event"] for i in page["items"]] == ["call_succeeded"]
    item = page["items"][0]
    assert item["tool"] == name and item["payload"]["attempts"] == 1 and item["payload"]["input"] == {"message": "f"}
    assert item["payload"]["started_at"] and item["payload"]["finished_at"]


async def test_incremental_verify_reads_only_new_rows(client, stub):
    assert (await client.get("/audit/verify")).json()["status"] == "ok"
    await _calls(client, stub, 2)
    body = (await client.get("/audit/verify", params={"mode": "incremental"})).json()
    assert body["status"] == "ok" and body["checked"] <= 5, body
