# API spec

Base URL: `http://localhost:8000`. All bodies are JSON. Every response carries `X-Request-Id`; send one yourself to correlate logs.

## Gateway API

### Identity and keys

- **Agent:** `X-Agent-Id: <id>` header on `POST /calls` and `GET /calls/{id}`. IDs are 1–128 chars of `A-Z a-z 0-9 _ . : @ -`. No auth beyond this (by design).
- **Approver:** `X-Approver-Id: <id>` on approve/reject. It must differ from the call's agent to approve.
- **Idempotency:** `Idempotency-Key: <string ≤200>` header on `POST /calls`, scoped per agent.
  - Same key + same body: the original response comes back (status and body), with `Idempotent-Replayed: true`. If the original is still running, the duplicate waits for it (up to `SYNC_WAIT_S`, default 30 s; after that it gets `202 {call_id, status}`).
  - Same key + different `tool`/`input`/`mode`/`webhook_url`: `409 idempotency_conflict`.
  - No key: the gateway makes one up, so the call is not deduplicated.
  - A call refused with 429 or 503 before it ran does **not** keep the key; retry with the same key.

### Error shape (every non-2xx)

```json
{"error": {"code": "schema_validation", "message": "input invalid at $.message: 123 is not of type 'string'",
           "details": {"field": "$.message", "error": "123 is not of type 'string'"}},
 "call_id": "only present when a call row exists"}
```

Call failures after the tool was reached also carry `"status": "failed"` and `"attempts": n`.

| Case | Status | `error.code` |
|---|---|---|
| Success (sync) | 200 | — |
| Accepted (async, webhook, or awaiting approval) | 202 | — |
| Body not JSON / missing fields / missing `X-Agent-Id` | 400 | `invalid_json`, `bad_request`, `missing_x_agent_id` |
| Blocked by an input filter (URL guard, injection) | 400 | `blocked_by_filter` (`details.filter`, `details.reason`) |
| Forbidden tool | 403 | `forbidden` |
| Unknown tool | 404 | `tool_not_found` |
| Same key, different input | 409 | `idempotency_conflict` |
| Body too big or nested too deep | 413 | `blocked_by_filter` (`details.filter = size_limit`) |
| Input fails the tool's JSON Schema | 422 | `schema_validation` (`details.field` = JSON path) |
| Tool answered 4xx (not retried) | 422 | `tool_rejected` (`details.upstream_status`) |
| Rate limited (10/min/agent/tool) | 429 | `rate_limited` + `Retry-After` header |
| A filter crashed (fail closed) | 500 | `filter_error` |
| Tool failed after N attempts (5xx/timeout/connection) | 502 | `tool_failed` (`details.attempts`, `details.last_error`) |
| Output blocked (too big / wrong shape / not JSON) | 502 | `unsafe_output` |
| Crash mid-call on an `on_crash: fail` tool | 502 | `outcome_unknown` |
| Tool at its concurrency cap | 503 | `tool_busy` + `Retry-After` |
| Circuit open | 503 | `circuit_open` + `Retry-After` |
| Gateway process already working on `MAX_INFLIGHT_CALLS` calls (not audited, nothing stored) | 503 | `overloaded` + `Retry-After: 1` |
| Approval rejected / expired (stored call result) | 403 / 410 | `rejected_by_approver` / `approval_expired` |

### `POST /calls`: run a tool

```bash
curl -s localhost:8000/calls -H 'X-Agent-Id: agent-1' -H 'Idempotency-Key: k-123' \
  -H 'Content-Type: application/json' -d '{"tool": "echo", "input": {"message": "hi"}}'
```

Body: `tool` (string), `input` (object), optional `mode` (`sync` default, or `async`), optional `webhook_url`.

- `sync` returns when the call is final:
  `200 {"call_id", "status": "succeeded", "attempts", "result": <tool JSON after output filters>, "flags": [{"filter", "reason"}]}`. It also sends `X-Gateway-Overhead-Ms`.
- `async`, or any call with a `webhook_url`, returns `202 {"call_id", "status": "pending"}` at once. Poll `GET /calls/{id}`, or wait for the webhook.
- A tool with `risk: destructive` always returns `202 {"call_id", "status": "pending_approval", "approval_expires_at"}`.

### `GET /calls/{call_id}`: poll

Needs the owning agent's `X-Agent-Id` (anyone else gets 404). Returns
`{"call_id", "tool", "status", "attempts", "created_at", "updated_at", "approval_expires_at", "http_status", "response"}`.
`response` is exactly what a sync caller got, once `status` is final.

Statuses: `pending_approval` → `pending` → `running` → `succeeded` | `failed`, plus `rejected` and `expired`.

### `POST /calls/{call_id}/approve` and `/reject`

```bash
curl -s -X POST localhost:8000/calls/$ID/approve -H 'X-Approver-Id: human-ops-1'
```

- `200 {"call_id", "status": "pending"}` (approve: it runs in the background) or `{"status": "rejected"}`.
- `403 self_approval` when the approver is the calling agent.
- `409 not_pending_approval`, or `409 approval_expired`.

### Webhooks

The gateway POSTs `{"call_id", "status", "http_status", "response"}` to `webhook_url` when the call is final, with these headers:

- `X-Webhook-Id`: the delivery ID. It's the same on every retry of the same delivery, so use it to dedupe.
- `X-Webhook-Timestamp`: Unix seconds.
- `X-Webhook-Signature: sha256=<hex HMAC-SHA256(WEBHOOK_SECRET, timestamp + "." + raw body)>`.

Any 2xx acknowledges the delivery. Anything else is retried with exponential backoff up to `WEBHOOK_MAX_ATTEMPTS` (8). Webhook URLs must pass the URL guard, both when submitted and when sent.

### Tools and policies (admin; no auth)

```bash
curl -s localhost:8000/tools -H 'Content-Type: application/json' -d '{
  "name": "echo", "url": "http://stubs:8001/echo",
  "input_schema": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
  "output_schema": null, "risk": "read",
  "filters": ["size_limit", "url_guard", "injection", "pii_mask", "untrusted_output"],
  "max_concurrency": 5, "timeout_s": 5, "max_output_bytes": 65536, "on_crash": "retry"}'
```

- `POST /tools` creates or updates a tool and returns `201` with the tool. Only `name`, `url` and `input_schema` are required; the rest default as shown, and `filters` defaults to all of them.
- `GET /tools` returns `{"tools": [...]}`. Each tool includes `credential_version`, never the credential.
- `PUT /tools/{name}/credential {"secret": "..."}` returns `204`. It stores a new encrypted version; running calls keep the old one.
- `PUT /agents/{agent_id}/permissions {"tools": ["echo", "pii"]}` replaces the agent's list. `GET` returns it.
- The seed file (`config/seed.json`) loads the six stub tools and agents `agent-1` (all tools) and `agent-2` (`echo`, `pii`) at startup.

### Audit

- `GET /audit?agent_id=&tool=&since=&until=&after_seq=0&limit=100` returns `{"items": [...], "next_after_seq", "has_more"}`, oldest first.
  - Page by passing `next_after_seq` back. Pages stay stable while new records are written.
  - Item: `{seq, created_at, agent_id, tool, call_id, event, payload, prev_hash, hash}`. `since`/`until` are ISO-8601.
  - Events: `call_succeeded`, `call_failed`, `call_rejected` (refused before running), `call_submitted`, `call_recovered`, `approval_requested`, `approval_refused`, `call_approved`, `call_rejected_by_approver`, `call_expired`, `request_blocked`, `credential_rotated`.
- `GET /audit/verify?mode=full|incremental` returns `{"status": "ok"|"broken", "checked", "last_seq", "problems": [...]}`.
  - Problems: `{"seq", "problem": "hash_mismatch"}` (edited row), `{"seq", "problem": "missing", "missing_to"}` (deleted rows, including at the end), `{"seq", "problem": "broken_link"}`, `{"seq", "problem": "head_mismatch"}`, `{"seq", "problem": "checkpoint_mismatch"}`.
  - `incremental` re-hashes only rows after the last good checkpoint.

### Ops

- `GET /health` returns `{"status": "ok", "db": "ok"}`.
- `GET /metrics` returns `{"tool_latency_ms": {tool: {count, p50, p95, p99}}, "gateway_overhead_ms": {...}, "outcomes": {...}, "rss_mb"}`. The samples are the last 5000.

## Tool contract

The gateway calls each tool as follows:

```
POST <tool url>
Content-Type: application/json
Idempotency-Key: <call_id>        same value on every attempt and after a crash
X-Call-Id: <call_id>
X-Agent-Id: <agent>
X-Request-Id: <request id>
Authorization: Bearer <credential>   only if the tool has one

{"input": { ...the agent's input... }}
```

What the gateway expects back:

- **2xx with a JSON body.** The whole body is the result. It goes through the output filters and must fit `max_output_bytes` and `output_schema`.
- **5xx, 408, 429, a timeout or a connection error** are retried with backoff and count against the circuit breaker.
- **Other 4xx** are final (`tool_rejected`). They aren't retried and don't trip the breaker.
- **The tool must dedupe on `Idempotency-Key`.** A repeat key returns the first result without doing the work again. This is what makes resending after a crash safe. Tools that can't do this should be registered with `on_crash: "fail"`.

Stub tools (`stubs/app.py`, port 8001) follow this contract. Each takes `?bucket=` to keep separate counters. They also expose:

- `GET /_stats?bucket=`: received, executions, peak in-flight, and per-key times.
- `POST /_config?bucket=`: set `fail_rate`, `delay_s`, `min_s`/`max_s`, `mode`, `status`, `echo_auth`, `fail_first_n`.
- `POST /webhooks/receive?bucket=` and `GET /webhooks/received?bucket=`: the test webhook receiver.

## Changelog

- v1: first version.
