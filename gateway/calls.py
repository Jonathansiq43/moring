"""Call lifecycle: admit, run with retries, filter, finalise and audit."""

import asyncio
import json
import random
import time
import uuid
from datetime import datetime, timezone

import asyncpg
import httpx
from jsonschema import Draft202012Validator
from jsonschema.exceptions import best_match

from . import audit, canonical, concurrency, credentials, logs, metrics, webhooks
from .config import settings
from .errors import ApiError
from .filters import FilterBlocked, run_stage
from .filters.url_guard import check_url
from .policy import NewCall, admit

FINAL = ("succeeded", "failed", "rejected", "expired")


class Busy(Exception):
    """No slot or circuit open before the first attempt of a sync call."""

    def __init__(self, code: str, retry_after: float):
        """Build it.

        @param code - tool_busy or circuit_open
        @param retry_after - Seconds the agent should wait
        """
        super().__init__(code)
        self.code = code
        self.retry_after = retry_after


class Reschedule(Exception):
    """A background call can't start yet; put it back in the queue."""

    def __init__(self, wait_s: float):
        """Build it.

        @param wait_s - Seconds until the next try
        """
        super().__init__(wait_s)
        self.wait_s = wait_s


def backoff(attempt: int) -> float:
    """Exponential backoff with jitter before the next attempt.

    @param attempt - Attempts made so far (1-based)
    @returns - Seconds to sleep
    """
    ceiling = min(settings.backoff_max_s, settings.backoff_base_s * 2 ** (attempt - 1))
    return ceiling * random.uniform(0.5, 1.0)


def error_body(call_id: str, code: str, message: str, attempts: int, details: dict | None = None) -> dict:
    """Body of a failed call, as stored and returned.

    @param call_id - Call ID
    @param code - Error code
    @param message - Human-readable message
    @param attempts - Attempts made
    @param details - Extra details
    @returns - Response body
    """
    err = {"code": code, "message": message}
    if details:
        err["details"] = details
    return {"call_id": call_id, "status": "failed", "attempts": attempts, "error": err}


class Gateway:
    """Owns the pool and HTTP client and runs calls."""

    def __init__(self, pool: asyncpg.Pool, client: httpx.AsyncClient):
        """Build it.

        @param pool - Connection pool
        @param client - HTTP client for tool calls
        """
        self.pool = pool
        self.client = client
        self.wake = asyncio.Event()
        self._validators: dict[tuple, Draft202012Validator] = {}

    # ---- lookups -------------------------------------------------------

    async def load_tool(self, name: str, agent_id: str | None = None) -> dict | None:
        """Tool row plus whether agent_id may call it.

        @param name - Tool name
        @param agent_id - Agent to check permission for
        @returns - Row as dict, or None
        """
        row = await self.pool.fetchrow(
            "SELECT t.*, EXISTS (SELECT 1 FROM agent_permissions p WHERE p.agent_id = $2 AND p.tool_name = t.name)"
            " AS allowed FROM tools t WHERE t.name = $1", name, agent_id or "")
        return dict(row) if row else None

    def _validator(self, tool: dict) -> Draft202012Validator:
        """Compiled input validator, cached per tool version.

        @param tool - Tool row
        @returns - Validator
        """
        key = (tool["name"], tool["updated_at"])
        if key not in self._validators:
            self._validators[key] = Draft202012Validator(tool["input_schema"])
        return self._validators[key]

    # ---- submit --------------------------------------------------------

    async def reject(self, agent_id: str, tool_name: str, err: ApiError, inp, events=None) -> None:
        """Audit a call refused before it ran.

        @param agent_id - Calling agent
        @param tool_name - Tool name
        @param err - The refusal
        @param inp - Call input
        @param events - Filter events
        """
        metrics.outcomes[err.code] += 1
        await audit.append_tx(self.pool, "call_rejected", agent_id=agent_id, tool_name=tool_name, payload={
            "code": err.code, "http_status": err.status, "details": err.details, "input": inp,
            "filter_events": events or [], "request_id": logs.request_id_var.get()})

    async def submit(self, agent_id: str, idem_key: str, body: dict) -> tuple[int, dict, dict]:
        """Handle POST /calls.

        @param agent_id - Calling agent
        @param idem_key - Idempotency key
        @param body - Parsed request body
        @returns - (status, body, headers)
        """
        tool_name = body.get("tool")
        inp = body.get("input")
        mode = body.get("mode", "sync")
        webhook_url = body.get("webhook_url")
        if not isinstance(tool_name, str) or not isinstance(inp, dict) or mode not in ("sync", "async") \
                or not (webhook_url is None or isinstance(webhook_url, str)):
            raise ApiError(400, "bad_request", "body needs tool (string), input (object), mode sync|async")
        tool = await self.load_tool(tool_name, agent_id)
        if tool is None:
            raise ApiError(404, "tool_not_found", f"no tool named {tool_name!r}")
        try:
            if not tool["allowed"]:
                raise ApiError(403, "forbidden", f"agent may not call {tool_name!r}")
            err = best_match(self._validator(tool).iter_errors(inp))
            if err is not None:
                field = "$" + "".join(f".{p}" if isinstance(p, str) else f"[{p}]" for p in err.absolute_path)
                raise ApiError(422, "schema_validation", f"input invalid at {field}: {err.message}",
                               {"field": field, "error": err.message})
            _, events, _ = await run_stage("input", tool, inp)
            if webhook_url:
                reason = await check_url(webhook_url)
                if reason:
                    raise FilterBlocked("url_guard", f"webhook_url: {reason}", 400, [
                        {"filter": "url_guard", "action": "blocked", "reason": f"webhook_url: {reason}"}])
        except ApiError as e:
            await self.reject(agent_id, tool_name, e, inp, getattr(e, "events", None))
            raise

        if tool["risk"] == "destructive":
            status, lease, ttl = "pending_approval", None, settings.approval_ttl_s
        elif mode == "async" or webhook_url:
            status, lease, ttl = "pending", None, None
        else:
            status, lease, ttl = "running", settings.lease_s(tool["timeout_s"] or settings.tool_timeout_s), None
        call = NewCall(
            id=str(uuid.uuid4()), agent_id=agent_id, tool_name=tool_name, idempotency_key=idem_key,
            request_hash=canonical.sha256(canonical.dumps([tool_name, inp, mode, webhook_url])), input=inp,
            mode="sync" if status == "running" else "async", status=status, lease_s=lease,
            webhook_url=webhook_url, approval_ttl_s=ttl, request_id=logs.request_id_var.get())

        for _ in range(3):
            try:
                admitted = await admit(self.pool, call, settings.rate_limit, settings.rate_window_s)
            except ApiError as e:
                await self.reject(agent_id, tool_name, e, inp)
                raise
            if admitted:
                break
            replay = await self.replay(agent_id, idem_key, call.request_hash)
            if replay is not None:
                return replay
        else:
            raise ApiError(409, "idempotency_retry", "key is being reused concurrently; retry")

        if status == "pending_approval":
            await audit.append_tx(self.pool, "approval_requested", agent_id=agent_id, tool_name=tool_name,
                                  call_id=call.id, payload={"input": inp, "request_id": call.request_id})
            row = await self.pool.fetchrow("SELECT approval_expires_at FROM calls WHERE id = $1", call.id)
            return 202, {"call_id": call.id, "status": status,
                         "approval_expires_at": row["approval_expires_at"].isoformat()}, {}
        if status == "pending":
            await audit.append_tx(self.pool, "call_submitted", agent_id=agent_id, tool_name=tool_name,
                                  call_id=call.id, payload={"input": inp, "webhook_url": webhook_url,
                                                            "request_id": call.request_id})
            self.wake.set()
            return 202, {"call_id": call.id, "status": status}, {}
        row = dict(await self.pool.fetchrow("SELECT * FROM calls WHERE id = $1", call.id))
        # Shielded so a client disconnect can't cancel a call halfway through.
        return await asyncio.shield(asyncio.create_task(self._run_sync(row, tool)))

    async def _run_sync(self, call: dict, tool: dict) -> tuple[int, dict, dict]:
        """Run a sync call in the request.

        @param call - Call row
        @param tool - Tool row
        @returns - (status, body, headers)
        """
        started = time.perf_counter()
        try:
            status, body, tool_s = await self.execute(call, tool, background=False)
        except Busy as b:
            # It never ran, so free the idempotency key for a retry.
            await self.pool.execute("DELETE FROM calls WHERE id = $1 AND status = 'running'", call["id"])
            err = ApiError(503, b.code, "tool is at its concurrency cap" if b.code == "tool_busy"
                           else "circuit open: tool is failing", {"retry_after_s": round(b.retry_after, 2)},
                           {"Retry-After": str(max(1, int(b.retry_after + 0.999)))})
            await self.reject(call["agent_id"], call["tool_name"], err, call["input"])
            raise err
        overhead = (time.perf_counter() - started - tool_s) * 1000
        metrics.overhead_ms.append(overhead)
        return status, body, {"X-Gateway-Overhead-Ms": f"{overhead:.2f}"}

    async def replay(self, agent_id: str, idem_key: str, request_hash: str) -> tuple[int, dict, dict] | None:
        """Answer a duplicate key with the original call's response.

        @param agent_id - Calling agent
        @param idem_key - Idempotency key
        @param request_hash - Hash of this request, to catch a reused key with new input
        @returns - (status, body, headers), or None when the original row vanished (retry admission)
        """
        deadline = time.monotonic() + settings.sync_wait_s
        headers = {"Idempotent-Replayed": "true"}
        while True:
            row = await self.pool.fetchrow(
                "SELECT id, status, mode, request_hash, response_status, response FROM calls"
                " WHERE agent_id = $1 AND idempotency_key = $2", agent_id, idem_key)
            if row is None:
                return None
            if row["request_hash"] != request_hash:
                raise ApiError(409, "idempotency_conflict", "this idempotency key was used with different input",
                               {"call_id": str(row["id"])})
            if row["status"] in FINAL:
                return row["response_status"], row["response"], headers
            if row["mode"] == "async" or time.monotonic() > deadline:
                return 202, {"call_id": str(row["id"]), "status": row["status"]}, headers
            await asyncio.sleep(0.05)

    # ---- execution -----------------------------------------------------

    async def _call_tool(self, tool: dict, call: dict, secret: str | None, timeout: float) -> tuple:
        """One HTTP attempt.

        @param tool - Tool row
        @param call - Call row
        @param secret - Credential to attach
        @param timeout - Total seconds allowed
        @returns - ("ok", json) | ("retry", reason) | ("reject", status) | ("bad_output", reason)
        """
        call_id = str(call["id"])
        headers = {"Idempotency-Key": call_id, "X-Call-Id": call_id, "X-Agent-Id": call["agent_id"],
                   "X-Request-Id": call["request_id"] or ""}
        if secret:
            headers["Authorization"] = f"Bearer {secret}"
        limit = tool["max_output_bytes"] or settings.default_max_output_bytes
        try:
            async with asyncio.timeout(timeout):
                async with self.client.stream("POST", tool["url"], json={"input": call["input"]},
                                              headers=headers) as resp:
                    if resp.status_code >= 500 or resp.status_code in (408, 429):
                        return "retry", f"tool returned {resp.status_code}"
                    if resp.status_code >= 400:
                        return "reject", resp.status_code
                    size, chunks = 0, []
                    async for chunk in resp.aiter_bytes():
                        size += len(chunk)
                        if size > limit:
                            return "bad_output", f"output larger than {limit} bytes"
                        chunks.append(chunk)
        except TimeoutError:
            return "retry", f"timeout after {timeout}s"
        except httpx.HTTPError as exc:
            # Only the type: exception text can carry URLs or headers.
            return "retry", type(exc).__name__
        try:
            return "ok", json.loads(b"".join(chunks))
        except ValueError:
            return "bad_output", "output is not JSON"

    async def execute(self, call: dict, tool: dict, *, background: bool, recovering: bool = False
                      ) -> tuple[int, dict, float]:
        """Run a call to a final state: breaker, slot, attempts with backoff, output filters, finalise.

        @param call - Call row (status running)
        @param tool - Tool row
        @param background - Started by the worker, not by a waiting request
        @param recovering - Resuming after a crash; allows one resend under the same key
        @returns - (http status, body, seconds spent inside the tool)
        """
        call_id = str(call["id"])
        name = tool["name"]
        timeout = tool["timeout_s"] or settings.tool_timeout_s
        lease = settings.lease_s(timeout)
        cred = await credentials.get_active(self.pool, name)
        secret = cred[1] if cred else None
        secrets = [secret] if secret else []
        attempts = call["attempts"]
        max_attempts = max(settings.max_attempts, attempts + 1) if recovering else settings.max_attempts
        tool_s = 0.0
        last_error = None
        result = None
        failure: tuple[int, str, str, dict] | None = None
        tries = 0
        while attempts < max_attempts:
            if tries:
                await asyncio.sleep(backoff(attempts))
            tries += 1
            allowed, wait = await concurrency.circuit_allows(self.pool, name, lease)
            slot = await concurrency.acquire_slot(self.pool, name, call_id, timeout + settings.lease_grace_s) \
                if allowed else None
            if slot is None:
                code = "tool_busy" if allowed else "circuit_open"
                wait = wait if not allowed else 1.0
                if tries == 1 and background:
                    raise Reschedule(wait)
                if tries == 1 and attempts == 0:
                    raise Busy(code, wait)
                attempts += 1
                last_error = code
                await self.pool.execute("UPDATE calls SET attempts = $2, updated_at = now() WHERE id = $1",
                                        call["id"], attempts)
                continue
            attempts += 1
            await self.pool.execute(
                "UPDATE calls SET attempts = $2, lease_until = now() + make_interval(secs => $3), updated_at = now()"
                " WHERE id = $1", call["id"], attempts, lease)
            t0 = time.perf_counter()
            try:
                res = await self._call_tool(tool, call, secret, timeout)
            finally:
                elapsed = time.perf_counter() - t0
                tool_s += elapsed
                metrics.tool_latency_ms[name].append(elapsed * 1000)
                await concurrency.release_slot(self.pool, name, slot, call_id)
            kind = res[0]
            if kind == "retry":
                last_error = res[1]
                await concurrency.record_failure(self.pool, name, settings.breaker_threshold,
                                                 settings.breaker_cooldown_s)
                logs.warn("tool attempt failed", call_id=call_id, tool=name, attempt=attempts, error=last_error)
                continue
            await concurrency.record_success(self.pool, name)
            if kind == "ok":
                result = res[1]
            elif kind == "reject":
                failure = (422, "tool_rejected", f"tool rejected the input with {res[1]}", {"upstream_status": res[1]})
            else:
                failure = (502, "unsafe_output", f"blocked by untrusted_output: {res[1]}",
                           {"filter": "untrusted_output", "reason": res[1]})
            break
        else:
            failure = (502, "tool_failed", f"tool failed after {attempts} attempts",
                       {"attempts": attempts, "last_error": last_error})

        events: list[dict] = []
        flags: list[dict] = []
        if failure is None:
            try:
                result, events, flags = await run_stage("output", tool, result, secrets)
            except ApiError as e:
                events = getattr(e, "events", [])
                failure = (e.status, e.code, e.message, e.details)
        elif failure[1] == "unsafe_output":
            events = [{"filter": "untrusted_output", "action": "blocked", "reason": failure[3]["reason"]}]

        if failure is None:
            status, body = 200, {"call_id": call_id, "status": "succeeded", "attempts": attempts,
                                 "result": result, "flags": flags}
        else:
            status, body = failure[0], error_body(call_id, failure[1], failure[2], attempts, failure[3])
        await self.finalize(call, tool, status, body, events, secrets)
        return status, body, tool_s

    async def finalize(self, call: dict, tool: dict | None, http_status: int, body: dict, events: list[dict],
                       secrets: list[str], from_states: tuple = ("running",), event: str | None = None,
                       extra: dict | None = None) -> bool:
        """Store the final state, queue the webhook and append the audit record in one transaction.

        @param call - Call row
        @param tool - Tool row (unused fields allowed to be None)
        @param http_status - Status the agent gets
        @param body - Body the agent gets
        @param events - Filter events
        @param secrets - Credentials to keep out of the audit log
        @param from_states - Only finalise from these states
        @param event - Audit event name (default call_succeeded / call_failed)
        @param extra - Extra audit payload fields
        @returns - False when another worker already finalised it
        """
        final = body.get("status", "failed")
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                row = await conn.fetchrow(
                    "UPDATE calls SET status = $2, response_status = $3, response = $4, lease_until = NULL,"
                    " updated_at = now() WHERE id = $1 AND status = ANY($5::text[])"
                    " RETURNING webhook_url, created_at, attempts",
                    call["id"], final, http_status, body, list(from_states))
                if row is None:
                    return False
                if row["webhook_url"]:
                    await webhooks.enqueue(conn, str(call["id"]), row["webhook_url"], canonical.dumps(
                        {"call_id": str(call["id"]), "status": final, "http_status": http_status, "response": body}))
                payload = {
                    "input": call["input"], "status": final, "http_status": http_status,
                    "attempts": row["attempts"], "started_at": row["created_at"].isoformat(),
                    "finished_at": datetime.now(timezone.utc).isoformat(), "response": body,
                    "filter_events": events, "request_id": call.get("request_id"),
                }
                payload.update(extra or {})
                await audit.append(conn, event or f"call_{final}", agent_id=call["agent_id"],
                                   tool_name=call["tool_name"], call_id=call["id"], payload=payload, secrets=secrets)
        metrics.outcomes[final] += 1
        logs.info("call finished", call_id=str(call["id"]), tool=call["tool_name"], status=final,
                  http_status=http_status, attempts=row["attempts"])
        return True

    # ---- background ----------------------------------------------------

    async def run_background(self, call: dict, recovering: bool) -> None:
        """Run a claimed async, approved or orphaned call.

        @param call - Call row, already set to running with a fresh lease
        @param recovering - The previous owner died while it was running
        """
        tool = await self.load_tool(call["tool_name"])
        call_id = str(call["id"])
        if tool is None:
            await self.finalize(call, None, 502, error_body(call_id, "tool_gone", "tool was removed",
                                                             call["attempts"]), [], [])
            return
        if recovering:
            await audit.append_tx(self.pool, "call_recovered", agent_id=call["agent_id"], tool_name=tool["name"],
                                  call_id=call_id, payload={"attempts": call["attempts"]})
            if tool["on_crash"] == "fail" and call["attempts"] > 0:
                await self.finalize(call, tool, 502, error_body(
                    call_id, "outcome_unknown", "gateway crashed mid-call; tool is not safe to resend",
                    call["attempts"]), [], [])
                return
        try:
            await self.execute(call, tool, background=True, recovering=recovering)
        except Reschedule as r:
            await self.pool.execute(
                "UPDATE calls SET status = 'pending', lease_until = NULL,"
                " next_run_at = now() + make_interval(secs => $2) WHERE id = $1 AND status = 'running'",
                call["id"], max(r.wait_s, 0.2))

    # ---- approvals -----------------------------------------------------

    async def decide(self, call_id: str, approver: str, approve: bool) -> dict:
        """Approve or reject a call waiting for a human.

        @param call_id - Call ID
        @param approver - X-Approver-Id of the person deciding
        @param approve - True to approve, False to reject
        @returns - New call state
        """
        async with self.pool.acquire() as conn:
            async with conn.transaction():
                call = await conn.fetchrow("SELECT *, approval_expires_at < now() AS expired FROM calls"
                                           " WHERE id = $1 FOR UPDATE", call_id)
                if call is None:
                    raise ApiError(404, "call_not_found", "no such call")
                if call["status"] != "pending_approval":
                    raise ApiError(409, "not_pending_approval", f"call is {call['status']}")
                if call["expired"]:
                    raise ApiError(409, "approval_expired", "approval window has passed")
                if approve and approver == call["agent_id"]:
                    await audit.append(conn, "approval_refused", agent_id=call["agent_id"],
                                       tool_name=call["tool_name"], call_id=call_id,
                                       payload={"approver": approver, "reason": "self_approval"})
                    refused = True
                else:
                    refused = False
                    if approve:
                        await conn.execute("UPDATE calls SET status = 'pending', decided_by = $2, next_run_at = now(),"
                                           " updated_at = now() WHERE id = $1", call_id, approver)
                        await audit.append(conn, "call_approved", agent_id=call["agent_id"],
                                           tool_name=call["tool_name"], call_id=call_id, payload={"approver": approver})
        if refused:
            raise ApiError(403, "self_approval", "the calling agent cannot approve its own call")
        if approve:
            self.wake.set()
            return {"call_id": call_id, "status": "pending"}
        body = error_body(call_id, "rejected_by_approver", f"rejected by {approver}", 0)
        body["status"] = "rejected"
        await self.finalize(dict(call), None, 403, body, [], [], from_states=("pending_approval",),
                            event="call_rejected_by_approver", extra={"approver": approver})
        return {"call_id": call_id, "status": "rejected"}

    async def expire_approvals(self) -> int:
        """Reject calls nobody approved in time.

        @returns - How many expired
        """
        rows = await self.pool.fetch(
            "SELECT * FROM calls WHERE status = 'pending_approval' AND approval_expires_at < now() LIMIT 100")
        n = 0
        for r in rows:
            body = error_body(str(r["id"]), "approval_expired", "nobody approved the call in time", 0)
            body["status"] = "expired"
            if await self.finalize(dict(r), None, 410, body, [], [], from_states=("pending_approval",),
                                   event="call_expired"):
                n += 1
        return n
