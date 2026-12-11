# Design note

Stack: Python 3.12, FastAPI, asyncpg (raw SQL), httpx, Postgres 16, Docker Compose. All shared state lives in Postgres, so a restart or a second gateway instance sees the same limits, slots, breaker and chain. No Redis: one fewer moving part, and Postgres row locks give the exactness we need.

## 1. Data model

- `tools`: `name` PK, `url`, `input_schema`, `output_schema` (optional), `risk` (read/write/destructive), `filters` (jsonb list of filter names), `max_concurrency`, `timeout_s`, `max_output_bytes`, `on_crash` (retry/fail).
- `agent_permissions`: (`agent_id`, `tool_name`) PK.
- `rate_events`: (`agent_id`, `tool_name`, `at`). One row per accepted call; rows older than the window are pruned.
- `calls`: `id` uuid PK, `agent_id`, `tool_name`, `idempotency_key` (UNIQUE with `agent_id`), `request_hash`, `input`, `mode` (sync/async), `status`, `attempts`, `lease_until`, `next_run_at`, `response_status`, `response` (the exact body we return), `webhook_url`, approval columns (`approval_expires_at`, `decided_by`).
- `tool_slots`: (`tool_name`, `slot_no`) PK, `holder` (call id), `lease_until`. One row per allowed in-flight call.
- `circuits`: `tool_name` PK, `state` (closed/open/half_open), `failures`, `open_until`, `probe_until`.
- `audit_log`: `seq` PK (contiguous), `created_at`, `agent_id`, `tool_name`, `call_id`, `event`, `payload` (canonical JSON text), `prev_hash`, `hash`. `audit_head`: a single row holding the last `seq` and `hash`.
- `tool_credentials`: (`tool_name`, `version`) PK, `ciphertext` (Fernet), `active`.
- `webhook_deliveries`: `id` (the delivery ID), `call_id`, `url`, `body`, `status`, `attempts`, `next_attempt_at`, `lease_until`.

## 2. Rate limit

- Sliding log, 10 calls per 60 s per (agent, tool). It's exact with no burst of 2x at a window edge. A fixed window could also let a "50 at once" test land across a minute boundary and pass 20.
- Inside one transaction: `pg_advisory_xact_lock(hash(agent, tool))`, then count `rate_events` in the last 60 s, then insert the event. The lock serializes only that (agent, tool) pair, so the check is exact under concurrency. It's in Postgres, so it survives restarts.
- The same transaction inserts the `calls` row. A 429 rolls both back, so a rejected call never takes the idempotency key.
- Idempotent replays don't count against the limit.

## 3. No double runs

- States: `pending_approval → pending → running → succeeded | failed`, plus `rejected` and `expired` for approvals. A sync call is inserted straight into `running`.
- Idempotency key: `Idempotency-Key` header, scoped per agent, UNIQUE (`agent_id`, `idempotency_key`). A concurrent duplicate blocks on the unique index until the first transaction commits, then waits by polling the row until it reaches a final state, and returns the stored `response` byte for byte. Same key with different input (sha256 of tool + canonical input) returns 409 `idempotency_conflict`.
- If no slot is free or the circuit is open before the first attempt, the call row is deleted (it never ran) so the agent can retry with the same key.
- Every attempt renews `lease_until = now + timeout + max backoff + grace`. A live gateway always finishes or renews before the lease ends, so an expired lease on a `running` call means its owner died.
- A recovery worker (at startup and every second) claims expired `running` calls with `FOR UPDATE SKIP LOCKED` and continues them.
- Stuck-in-`running` decision: the gateway can't know whether the tool ran before the crash. So the **tool contract** says the gateway sends `Idempotency-Key: <call id>` on every attempt, and the tool must dedupe on it. Re-sending after a crash therefore never executes twice. For tools that can't dedupe, set `on_crash: "fail"`; the call is then marked `failed` with `outcome_unknown` instead of being re-sent.

## 4. Audit chain

- `hash = sha256(prev_hash + canonical(seq, created_at, agent, tool, call_id, event, payload))`.
- Writers lock the single `audit_head` row (`SELECT … FOR UPDATE`), take `seq + 1`, insert and update the head in the same transaction. Two records can never claim the same previous record. `seq` stays contiguous and commits in order, which makes keyset paging stable.
- The final call state and its audit row are written in one transaction, so a crash can't leave a finished call without an audit record.
- Verify walks by `seq` and recomputes the hashes. An edit gives a hash mismatch, and a middle delete gives a `seq` gap or broken link. A tail delete shows up because `audit_head` no longer matches the last row.
- Personal data: the audit log stores masked input and output always, for every tool. The raw values are never persisted in the log.
- Limit: someone who can rewrite both the rows and `audit_head` can forge the chain. Before production, anchor the head hash outside the database, or sign checkpoints with a key the database never sees.

## 5. Concurrency

- Cap: `max_concurrency` rows in `tool_slots`. A slot is acquired with `UPDATE … WHERE holder IS NULL OR lease_until < now() … FOR UPDATE SKIP LOCKED`, and released in `finally`. Because slots are leases, a crashed holder's slot frees itself when the lease runs out; nothing leaks.
- When the cap is full, a sync call gets **503 `tool_busy`** with `Retry-After`. Failing fast keeps gateway connections free and gives the agent a clear signal; queueing would hide overload. Background calls stay `pending` and try again later.
- Breaker per tool in `circuits`. After 5 consecutive retryable failures it opens for a cooldown. After the cooldown, exactly one caller wins an atomic `UPDATE` to `half_open` and becomes the probe. Its success closes the circuit; its failure re-opens it.
- Only 5xx, timeouts and connection errors count as failures; 4xx doesn't. Every retry re-checks the breaker and re-acquires a slot.

## 6. Safety filters

- A filter is a small class with `name`, `stage` (input/output) and `run(ctx) -> allow | modify | flag | block`, registered in a dict. A tool's `filters` list (data, not code) picks which ones apply.
- **size_limit**: always on, runs in middleware on the raw body before JSON parsing (max bytes and max nesting depth). Misses: a small body that's expensive to process, such as a huge regex input.
- **url_guard**: checks every string in the input that parses as a URL. It allows only http/https and blocks loopback, private, link-local, metadata, multicast and reserved addresses, including encodings such as `0x7f.1` and `2130706433`. It resolves hostnames and blocks if any address is internal or resolution fails. Misses: DNS rebinding between our check and the tool's fetch, and redirects followed by the tool.
- **injection**: regexes for path traversal, shell metacharacters with commands, and SQL patterns; blocks. Misses: encodings and obfuscation; legitimate text can also trigger false positives.
- **pii_mask**: masks emails and phone numbers in the result. The audit log is always masked. Misses: names, addresses, unusual phone formats, PII in images or base64.
- **untrusted_output**: blocks output larger than `max_output_bytes` or not matching `output_schema` (502 `unsafe_output`). It flags "ignore previous instructions"-style text, returns `flags` to the agent and audits it. Misses: paraphrased injections.
- **credential redaction**: always on; removes the tool's credential if a tool echoes it back.
- Fail closed: if a filter throws, the call is denied (`500 filter_error`). Every block, change or flag is audited with the filter's name and reason.

## 7. Order of checks

1. Size limit: cheapest, and protects the JSON parser.
2. Agent header present; tool exists.
3. Permission (403): don't spend work or reveal schema errors to an agent that may not use the tool.
4. Schema (422).
5. Input filters: they need the input to be well-formed first.
6. Idempotency plus rate limit in one transaction: replays return early and don't burn quota; invalid input doesn't burn quota either.
7. Approval gate for destructive tools.
8. Circuit breaker, then concurrency slot (503).
9. Call the tool with timeout and retries.
10. Output filters, then store the response and the audit record in one transaction.

## 8. Features 9–13

- Background calls: `mode=async` inserts `pending` and returns 202 with the call ID. A worker in the gateway claims rows with `SKIP LOCKED`.
- Webhooks: a `webhook_deliveries` row is written in the same transaction as the final call state (outbox). A delivery worker POSTs it, signed with `X-Webhook-Signature: sha256=HMAC(secret, timestamp + "." + body)` and carrying `X-Webhook-Id`, and retries with backoff until it gets a 2xx. Webhook URLs go through `url_guard`.
- Approvals: a destructive tool's call is stored as `pending_approval` with `approval_expires_at`. `POST /calls/{id}/approve|reject` takes an `X-Approver-Id`, which must differ from the caller. The worker expires overdue calls. Every decision is audited.
- Credentials: Fernet-encrypted (key from env) and versioned. A call reads the active version once when it starts and keeps it for all its attempts, so a rotation doesn't break running calls.
- Audit at scale: keyset paging on `seq` with filters, a tail check against `audit_head`, and `audit_checkpoints` so `?mode=incremental` only re-hashes rows after the last verified checkpoint. A full walk is still the default and streams in batches.

## 9. Not building

- Real authentication: the agent and approver are trusted headers, as the brief allows.
- Per-agent webhook secrets: one global secret.
- A scheduler HA story beyond leases.
- Name detection in PII masking.

## Changes during the day

_None yet._

## What I've proven

_Filled in at the end._
