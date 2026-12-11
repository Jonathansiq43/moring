"""HTTP API."""

import asyncio
import json
import os
import re
import time
import uuid
from contextlib import asynccontextmanager
from datetime import datetime

import httpx
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response
from jsonschema import Draft202012Validator
from jsonschema.exceptions import SchemaError

from . import audit, concurrency, credentials, logs, metrics, worker
from .calls import Gateway
from .config import settings
from .db import create_pool
from .errors import ApiError
from .filters import DEFAULT_FILTERS, unknown_filters
from .filters.size_limit import json_depth_exceeds

TOOL_NAME_RE = re.compile(r"^[a-z0-9_-]{1,64}$")
ID_RE = re.compile(r"^[A-Za-z0-9_.:@-]{1,128}$")


class RequestIdMiddleware:
    """Sets X-Request-Id (incoming or new) and writes one access log line per request."""

    def __init__(self, app):
        """Wrap an ASGI app.

        @param app - Inner app
        """
        self.app = app
        self.calls_in_flight = 0

    async def __call__(self, scope, receive, send):
        """ASGI entry point.

        @param scope - ASGI scope
        @param receive - ASGI receive
        @param send - ASGI send
        """
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        incoming = dict(scope["headers"]).get(b"x-request-id", b"").decode()[:64]
        rid = incoming if ID_RE.match(incoming or "") else uuid.uuid4().hex
        token = logs.request_id_var.set(rid)
        tool_time = [0.0]
        tool_token = logs.tool_time_var.set(tool_time)
        started = time.perf_counter()
        status = {"code": 500}
        is_call = scope["method"] == "POST" and scope["path"] == "/calls"

        async def _send(msg):
            """Add headers and remember the status.

            @param msg - ASGI message
            """
            if msg["type"] == "http.response.start":
                status["code"] = msg["status"]
                headers = list(msg.get("headers", [])) + [(b"x-request-id", rid.encode())]
                if is_call and not shed:
                    overhead = (time.perf_counter() - started - tool_time[0]) * 1000
                    metrics.overhead_ms.append(overhead)
                    headers.append((b"x-gateway-overhead-ms", f"{overhead:.2f}".encode()))
                msg["headers"] = headers
            await send(msg)

        # Past capacity, queued work only makes every call slower; refuse it before it costs anything.
        shed = is_call and 0 < settings.max_inflight_calls <= self.calls_in_flight
        if is_call and not shed:
            self.calls_in_flight += 1
        try:
            if shed:
                metrics.outcomes["shed"] += 1
                await JSONResponse(
                    ApiError(503, "overloaded", "gateway is at capacity; retry shortly",
                             {"retry_after_s": 1}).body(),
                    status_code=503, headers={"Retry-After": "1"})(scope, receive, _send)
            else:
                await self.app(scope, receive, _send)
        finally:
            if is_call and not shed:
                self.calls_in_flight -= 1
            logs.info("request", method=scope["method"], path=scope["path"], status=status["code"],
                      duration_ms=round((time.perf_counter() - started) * 1000, 2))
            logs.request_id_var.reset(token)
            logs.tool_time_var.reset(tool_token)


async def load_seed(gw: Gateway, path: str) -> None:
    """Register tools and permissions from a JSON seed file. ${VAR} in it is read from the environment.

    @param gw - Gateway
    @param path - Seed file path
    """
    text = re.sub(r"\$\{(\w+)\}", lambda m: os.environ.get(m.group(1), ""), open(path).read())
    seed = json.loads(text)
    for tool in seed.get("tools", []):
        await upsert_tool(gw, tool)
    for agent_id, tools in seed.get("permissions", {}).items():
        await set_permissions(gw, agent_id, tools)
    for name, secret in seed.get("credentials", {}).items():
        if secret and await credentials.get_active(gw.pool, name) is None:
            await credentials.set_credential(gw.pool, name, secret)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Open the pool and HTTP client, seed, and start the worker.

    @param app - FastAPI app
    """
    logs.setup_logging()
    pool = await create_pool(settings.database_url, settings.db_pool_size)
    # No env proxies and no redirects: the URL guard must see the real destination.
    client = httpx.AsyncClient(limits=httpx.Limits(max_connections=500, max_keepalive_connections=500),
                               timeout=None, follow_redirects=False, trust_env=False)
    gw = Gateway(pool, client)
    app.state.gw = gw
    if settings.seed_file:
        await load_seed(gw, settings.seed_file)
    task = asyncio.create_task(worker.run(gw))
    logs.info("gateway started")
    try:
        yield
    finally:
        task.cancel()
        await client.aclose()
        await pool.close()


app = FastAPI(title="Agent Tool Gateway", lifespan=lifespan)
app.add_middleware(RequestIdMiddleware)


@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError):
    """Render ApiError in the documented shape.

    @param request - Request
    @param exc - The error
    """
    return JSONResponse(exc.body(), status_code=exc.status, headers=exc.headers)


@app.exception_handler(Exception)
async def unhandled_handler(request: Request, exc: Exception):
    """Never leak internals; the log has the stack trace.

    @param request - Request
    @param exc - The error
    """
    logs.log.exception("unhandled error")
    return JSONResponse({"error": {"code": "internal_error", "message": "internal error"}}, status_code=500)


def gw_of(request: Request) -> Gateway:
    """The app's Gateway.

    @param request - Request
    @returns - Gateway
    """
    return request.app.state.gw


async def read_json(request: Request, agent_id: str | None = None):
    """Read the body under the size and depth limits, then parse it. Runs before any other work.

    @param request - Request
    @param agent_id - Caller, for the audit record of a block
    @returns - Parsed JSON
    """
    reason = None
    declared = request.headers.get("content-length")
    if declared and declared.isdigit() and int(declared) > settings.max_body_bytes:
        reason = f"body is {declared} bytes, limit {settings.max_body_bytes}"
    else:
        chunks, size = [], 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > settings.max_body_bytes:
                reason = f"body over {settings.max_body_bytes} bytes"
                break
            chunks.append(chunk)
        raw = b"".join(chunks)
        if reason is None and json_depth_exceeds(raw, settings.max_json_depth):
            reason = f"JSON nested deeper than {settings.max_json_depth}"
    if reason:
        err = ApiError(413, "blocked_by_filter", "blocked by size_limit", {"filter": "size_limit", "reason": reason})
        await audit.append_tx(gw_of(request).pool, "request_blocked", agent_id=agent_id, tool_name=None, payload={
            "path": request.url.path, "filter_events": [{"filter": "size_limit", "action": "blocked",
                                                         "reason": reason}]})
        raise err
    try:
        return json.loads(raw)
    except ValueError:
        raise ApiError(400, "invalid_json", "body is not valid JSON") from None


def require_id(request: Request, header: str) -> str:
    """Read an identity header.

    @param request - Request
    @param header - Header name
    @returns - Its value
    """
    value = request.headers.get(header, "")
    if not ID_RE.match(value):
        raise ApiError(400, "missing_" + header.lower().replace("-", "_"), f"{header} header required "
                       "(1-128 chars of A-Z a-z 0-9 _ . : @ -)")
    return value


# ---- health and metrics -------------------------------------------------

@app.get("/health")
async def health(request: Request):
    """Liveness plus a database round trip.

    @param request - Request
    """
    await gw_of(request).pool.fetchval("SELECT 1")
    return {"status": "ok", "db": "ok"}


@app.get("/metrics")
async def get_metrics():
    """Latency per tool, gateway overhead, outcome counts, memory."""
    return metrics.snapshot()


# ---- tools and policies -------------------------------------------------

async def upsert_tool(gw: Gateway, body: dict) -> dict:
    """Validate and store a tool.

    @param gw - Gateway
    @param body - Tool definition
    @returns - Stored tool
    """
    name = body.get("name")
    url = body.get("url")
    if not isinstance(name, str) or not TOOL_NAME_RE.match(name):
        raise ApiError(400, "bad_tool", "name must match [a-z0-9_-]{1,64}")
    if not isinstance(url, str) or not re.match(r"^https?://", url):
        raise ApiError(400, "bad_tool", "url must be http(s)")
    for key in ("input_schema", "output_schema"):
        schema = body.get(key)
        if schema is None and key == "output_schema":
            continue
        if not isinstance(schema, dict):
            raise ApiError(400, "bad_tool", f"{key} must be a JSON Schema object")
        try:
            Draft202012Validator.check_schema(schema)
        except SchemaError as e:
            raise ApiError(400, "bad_tool", f"{key} is not a valid JSON Schema: {e.message}") from None
    risk = body.get("risk", "read")
    if risk not in ("read", "write", "destructive"):
        raise ApiError(400, "bad_tool", "risk must be read, write or destructive")
    filters = body.get("filters", DEFAULT_FILTERS)
    if not isinstance(filters, list) or unknown_filters(filters):
        raise ApiError(400, "bad_tool", f"unknown filters: {unknown_filters(filters) if isinstance(filters, list) else filters}")
    cap = body.get("max_concurrency", 5)
    timeout_s = body.get("timeout_s")
    max_out = body.get("max_output_bytes")
    on_crash = body.get("on_crash", "retry")
    if not isinstance(cap, int) or not 1 <= cap <= 1000:
        raise ApiError(400, "bad_tool", "max_concurrency must be 1-1000")
    if timeout_s is not None and (not isinstance(timeout_s, (int, float)) or not 0.05 <= timeout_s <= 600):
        raise ApiError(400, "bad_tool", "timeout_s must be 0.05-600")
    if max_out is not None and (not isinstance(max_out, int) or max_out < 1):
        raise ApiError(400, "bad_tool", "max_output_bytes must be a positive int")
    if on_crash not in ("retry", "fail"):
        raise ApiError(400, "bad_tool", "on_crash must be retry or fail")
    async with gw.pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                "INSERT INTO tools (name, url, input_schema, output_schema, risk, filters, max_concurrency,"
                " timeout_s, max_output_bytes, on_crash) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)"
                " ON CONFLICT (name) DO UPDATE SET url = $2, input_schema = $3, output_schema = $4, risk = $5,"
                " filters = $6, max_concurrency = $7, timeout_s = $8, max_output_bytes = $9, on_crash = $10,"
                " updated_at = now()",
                name, url, body["input_schema"], body.get("output_schema"), risk, filters, cap, timeout_s,
                max_out, on_crash)
            await concurrency.sync_slots(conn, name, cap)
    return await tool_view(gw, name)


async def tool_view(gw: Gateway, name: str) -> dict:
    """Public view of a tool; never includes the credential.

    @param gw - Gateway
    @param name - Tool name
    @returns - Tool dict
    """
    r = await gw.pool.fetchrow(
        "SELECT t.*, (SELECT max(version) FROM tool_credentials c WHERE c.tool_name = t.name AND c.active)"
        " AS credential_version FROM tools t WHERE name = $1", name)
    return {k: r[k] for k in ("name", "url", "input_schema", "output_schema", "risk", "filters",
                              "max_concurrency", "timeout_s", "max_output_bytes", "on_crash", "credential_version")}


async def set_permissions(gw: Gateway, agent_id: str, tools: list[str]) -> None:
    """Replace an agent's tool list.

    @param gw - Gateway
    @param agent_id - Agent
    @param tools - Tool names it may call
    """
    async with gw.pool.acquire() as conn:
        async with conn.transaction():
            known = {r["name"] for r in await conn.fetch("SELECT name FROM tools WHERE name = ANY($1)", tools)}
            missing = sorted(set(tools) - known)
            if missing:
                raise ApiError(400, "unknown_tools", f"unknown tools: {missing}")
            await conn.execute("DELETE FROM agent_permissions WHERE agent_id = $1", agent_id)
            await conn.executemany("INSERT INTO agent_permissions (agent_id, tool_name) VALUES ($1, $2)",
                                   [(agent_id, t) for t in sorted(set(tools))])


@app.post("/tools", status_code=201)
async def register_tool(request: Request):
    """Register or update a tool.

    @param request - Request
    """
    return await upsert_tool(gw_of(request), await read_json(request))


@app.get("/tools")
async def list_tools(request: Request):
    """List tools.

    @param request - Request
    """
    gw = gw_of(request)
    names = [r["name"] for r in await gw.pool.fetch("SELECT name FROM tools ORDER BY name")]
    return {"tools": [await tool_view(gw, n) for n in names]}


@app.put("/tools/{name}/credential", status_code=204)
async def put_credential(name: str, request: Request):
    """Store or rotate a tool's credential. The value is never returned.

    @param name - Tool name
    @param request - Request
    """
    gw = gw_of(request)
    body = await read_json(request)
    secret = body.get("secret") if isinstance(body, dict) else None
    if not isinstance(secret, str) or not 4 <= len(secret) <= 4096:
        raise ApiError(400, "bad_credential", "secret must be a string of 4-4096 chars")
    if await gw.load_tool(name) is None:
        raise ApiError(404, "tool_not_found", f"no tool named {name!r}")
    version = await credentials.set_credential(gw.pool, name, secret)
    await audit.append_tx(gw.pool, "credential_rotated", agent_id=None, tool_name=name,
                          payload={"version": version}, secrets=[secret])
    return Response(status_code=204)


@app.put("/agents/{agent_id}/permissions")
async def put_permissions(agent_id: str, request: Request):
    """Replace an agent's allowed tools.

    @param agent_id - Agent
    @param request - Request
    """
    body = await read_json(request)
    tools = body.get("tools") if isinstance(body, dict) else None
    if not isinstance(tools, list) or not all(isinstance(t, str) for t in tools):
        raise ApiError(400, "bad_request", "body must be {\"tools\": [names]}")
    await set_permissions(gw_of(request), agent_id, tools)
    return {"agent_id": agent_id, "tools": sorted(set(tools))}


@app.get("/agents/{agent_id}/permissions")
async def get_permissions(agent_id: str, request: Request):
    """An agent's allowed tools.

    @param agent_id - Agent
    @param request - Request
    """
    rows = await gw_of(request).pool.fetch(
        "SELECT tool_name FROM agent_permissions WHERE agent_id = $1 ORDER BY tool_name", agent_id)
    return {"agent_id": agent_id, "tools": [r["tool_name"] for r in rows]}


# ---- calls ----------------------------------------------------------------

@app.post("/calls")
async def create_call(request: Request):
    """Run a tool (sync) or submit it (async / webhook / approval).

    @param request - Request
    """
    agent_id = request.headers.get("x-agent-id")
    body = await read_json(request, agent_id if agent_id and ID_RE.match(agent_id) else None)
    agent_id = require_id(request, "X-Agent-Id")
    key = request.headers.get("idempotency-key") or f"auto-{uuid.uuid4()}"
    if len(key) > 200:
        raise ApiError(400, "bad_idempotency_key", "Idempotency-Key is limited to 200 chars")
    if not isinstance(body, dict):
        raise ApiError(400, "bad_request", "body must be a JSON object")
    status, out, headers = await gw_of(request).submit(agent_id, key, body)
    return JSONResponse(out, status_code=status, headers=headers)


@app.get("/calls/{call_id}")
async def get_call(call_id: str, request: Request):
    """Poll a call. Only its own agent may read it.

    @param call_id - Call ID
    @param request - Request
    """
    agent_id = require_id(request, "X-Agent-Id")
    try:
        uuid.UUID(call_id)
    except ValueError:
        raise ApiError(404, "call_not_found", "no such call") from None
    r = await gw_of(request).pool.fetchrow("SELECT * FROM calls WHERE id = $1 AND agent_id = $2", call_id, agent_id)
    if r is None:
        raise ApiError(404, "call_not_found", "no such call")
    return {"call_id": str(r["id"]), "tool": r["tool_name"], "status": r["status"], "attempts": r["attempts"],
            "created_at": r["created_at"].isoformat(), "updated_at": r["updated_at"].isoformat(),
            "approval_expires_at": r["approval_expires_at"].isoformat() if r["approval_expires_at"] else None,
            "http_status": r["response_status"], "response": r["response"]}


async def _decide(call_id: str, request: Request, approve: bool):
    """Shared approve/reject handler.

    @param call_id - Call ID
    @param request - Request
    @param approve - Approve or reject
    """
    approver = require_id(request, "X-Approver-Id")
    try:
        uuid.UUID(call_id)
    except ValueError:
        raise ApiError(404, "call_not_found", "no such call") from None
    return await gw_of(request).decide(call_id, approver, approve)


@app.post("/calls/{call_id}/approve")
async def approve_call(call_id: str, request: Request):
    """Approve a destructive call.

    @param call_id - Call ID
    @param request - Request
    """
    return await _decide(call_id, request, True)


@app.post("/calls/{call_id}/reject")
async def reject_call(call_id: str, request: Request):
    """Reject a destructive call.

    @param call_id - Call ID
    @param request - Request
    """
    return await _decide(call_id, request, False)


# ---- audit ----------------------------------------------------------------

def _time(value: str | None, name: str) -> datetime | None:
    """Parse an ISO-8601 query parameter.

    @param value - Raw value
    @param name - Parameter name for the error
    @returns - Datetime or None
    """
    if value is None:
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        raise ApiError(400, "bad_request", f"{name} must be ISO-8601") from None


@app.get("/audit")
async def list_audit(request: Request, agent_id: str | None = None, tool: str | None = None,
                     since: str | None = None, until: str | None = None, after_seq: int = 0, limit: int = 100):
    """Page through the audit log, oldest first.

    @param request - Request
    @param agent_id - Filter by agent
    @param tool - Filter by tool
    @param since - From this time (inclusive)
    @param until - Before this time
    @param after_seq - Cursor: next_after_seq from the previous page
    @param limit - Page size, 1-1000
    """
    if not 1 <= limit <= 1000:
        raise ApiError(400, "bad_request", "limit must be 1-1000")
    return await audit.page(gw_of(request).pool, agent_id=agent_id, tool_name=tool, since=_time(since, "since"),
                            until=_time(until, "until"), after_seq=after_seq, limit=limit)


@app.get("/audit/verify")
async def verify_audit(request: Request, mode: str = "full"):
    """Walk the hash chain.

    @param request - Request
    @param mode - full (from seq 1) or incremental (from the last good checkpoint)
    """
    if mode not in ("full", "incremental"):
        raise ApiError(400, "bad_request", "mode must be full or incremental")
    return await audit.verify(gw_of(request).pool, incremental=mode == "incremental")
