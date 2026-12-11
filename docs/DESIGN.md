# Design note

Stack: Python 3.12, FastAPI, asyncpg (raw SQL), httpx, Postgres 16, Docker Compose. All shared state lives in Postgres, so a restart or a second gateway instance sees the same limits, slots, breaker and chain. No Redis: one fewer moving part, and Postgres row locks give the exactness we need.

## Workflow

### Components

```mermaid
flowchart LR
    Agent["AI agent"] -->|"POST /calls<br/>X-Agent-Id, Idempotency-Key"| API
    Human["Approver"] -->|"approve / reject"| API
    subgraph GW["Gateway process"]
        API["HTTP API<br/>call pipeline"]
        WK["Background worker"]
    end
    API <--> PG[("Postgres<br/>calls, limits, slots, breakers,<br/>audit log, webhook outbox")]
    WK <--> PG
    API -->|"Idempotency-Key = call_id"| Tools["Tools"]
    WK -->|"Idempotency-Key = call_id"| Tools
    WK -->|"signed webhook"| Hook["Agent's webhook URL"]
```

### One call, step by step

Cheap checks run first; the tool is only called once every check has passed. Rejections from the size, permission, schema, filter and rate-limit checks are also written to the audit log.

```mermaid
flowchart TD
    IN["POST /calls"] --> SHED{"Process already has<br/>MAX_INFLIGHT_CALLS open?"}
    SHED -->|yes| R503A["503 overloaded"]
    SHED -->|no| SIZE{"Body over 256 KiB or<br/>nested deeper than 32?"}
    SIZE -->|yes| R413["413 blocked_by_filter"]
    SIZE -->|no| BASIC{"Valid JSON, X-Agent-Id set,<br/>tool exists?"}
    BASIC -->|no| R400["400 / 404"]
    BASIC -->|yes| PERM{"Agent may use the tool?"}
    PERM -->|no| R403["403 forbidden"]
    PERM -->|yes| SCHEMA{"Input matches the<br/>tool's JSON Schema?"}
    SCHEMA -->|no| R422["422 schema_validation"]
    SCHEMA -->|yes| INF{"Input filters pass?<br/>url_guard, injection"}
    INF -->|no| R400B["400 blocked_by_filter"]
    INF -->|yes| ADMIT["admit_call, one transaction:<br/>claim the idempotency key,<br/>then the rate-limit slot"]
    ADMIT -->|"key already used"| REPLAY{"Same input?"}
    REPLAY -->|yes| SAME["Return the stored response<br/>(waits while it still runs)"]
    REPLAY -->|no| R409["409 idempotency_conflict"]
    ADMIT -->|"over 10 per minute"| R429["429 rate_limited"]
    ADMIT -->|admitted| MODE{"Kind of call?"}
    MODE -->|"destructive tool"| APPR["202 pending_approval<br/>waits for a human"]
    MODE -->|"async or webhook_url"| BG["202 pending<br/>the worker runs it"]
    MODE -->|sync| BRK

    subgraph EXEC["Execute: same code for sync requests and the worker"]
        BRK{"Circuit closed and<br/>a concurrency slot free?"} -->|yes| CALL["Call the tool<br/>Idempotency-Key = call_id"]
        CALL --> RES{"Tool answer"}
        RES -->|"5xx, timeout,<br/>connection error"| RETRY{"Attempts left?"}
        BRK -->|"no, on a retry"| RETRY
        RETRY -->|"yes, after backoff"| BRK
        RETRY -->|no| FAIL["502 tool_failed"]
        RES -->|4xx| REJ["422 tool_rejected"]
        RES -->|2xx| OUTF{"Output filters: shape, size,<br/>PII mask, injection flag,<br/>secret redaction"}
        OUTF -->|blocked| UNSAFE["502 unsafe_output"]
        OUTF -->|ok| OK["200 succeeded"]
    end

    BRK -->|"no, first attempt"| R503B["503 tool_busy / circuit_open<br/>row deleted, key reusable"]
    OK --> FIN
    FAIL --> FIN
    REJ --> FIN
    UNSAFE --> FIN
    FIN["finalize_call, one transaction:<br/>stored response + audit record<br/>+ webhook outbox row"]
```

### Call states

```mermaid
stateDiagram-v2
    [*] --> running: sync call admitted
    [*] --> pending: async or webhook_url
    [*] --> pending_approval: destructive tool
    pending_approval --> pending: approved by someone else
    pending_approval --> rejected: approver rejects (403)
    pending_approval --> expired: nobody decides in time (410)
    pending --> running: worker claims it
    running --> pending: background call finds cap full or circuit open
    running --> running: lease ran out (owner crashed), worker resumes it
    running --> succeeded
    running --> failed: retries used up, unsafe output, tool 4xx, outcome_unknown
    succeeded --> [*]
    failed --> [*]
    rejected --> [*]
    expired --> [*]
```

A sync call that finds the cap full or the circuit open before its first attempt never ran, so its row is deleted instead of finalised.

### Background work, crash recovery and webhooks

The worker runs inside every gateway process. It wakes every `WORKER_POLL_S`, or straight away when a call is queued or approved. `FOR UPDATE SKIP LOCKED` lets several gateways share the work without taking the same row.

```mermaid
flowchart TD
    TICK["Worker wakes"] --> EXP["Expire approvals past their deadline<br/>(410 expired, audited)"]
    EXP --> CLAIM["Claim up to 50 calls:<br/>pending and due, or running<br/>with an expired lease"]
    CLAIM --> WAS{"Was it running?"}
    WAS -->|"no"| RUN["Run it through Execute"]
    WAS -->|"yes: owner crashed"| ONC{"Tool has on_crash = fail<br/>and an attempt had started?"}
    ONC -->|yes| UNK["Finalise as 502 outcome_unknown"]
    ONC -->|no| RESEND["Resend through Execute<br/>with the same Idempotency-Key"]
    CLAIM --> HOOKS["Deliver due webhooks"]
    HOOKS --> SIGN["POST body with X-Webhook-Id,<br/>X-Webhook-Timestamp,<br/>X-Webhook-Signature = HMAC-SHA256"]
    SIGN -->|2xx| DONE["Mark delivered"]
    SIGN -->|"error or timeout"| LATER["Retry later with backoff,<br/>same X-Webhook-Id"]
    HOOKS --> SLEEP["Sleep until the next tick"]
```

```mermaid
sequenceDiagram
    participant A as Agent
    participant G as Gateway API
    participant DB as Postgres
    participant W as Worker
    participant T as Tool
    participant R as Webhook receiver
    A->>G: POST /calls with mode async and webhook_url
    G->>DB: admit_call inserts the call as pending
    G-->>A: 202 with call_id
    W->>DB: claim the call, set running with a lease
    W->>T: POST with Idempotency-Key = call_id
    Note over W,T: If the gateway dies here, the lease expires<br/>and any worker resends under the same key
    T-->>W: result
    W->>DB: finalize_call stores result, audit record and outbox row
    W->>DB: claim the due webhook delivery
    W->>R: signed POST with X-Webhook-Id
    R-->>W: 2xx
    W->>DB: mark delivered
    A->>G: GET /calls/call_id (polling also works)
```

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
- Writers call `audit_append` (PL/pgSQL), which bumps the single `audit_head` row with `UPDATE … RETURNING`, inserts the record and updates the head in one statement. The head row lock serialises writers. Two records can never claim the same previous record. `seq` stays contiguous and commits in order, which makes keyset paging stable.
- The final call state and its audit row are written in one transaction, so a crash can't leave a finished call without an audit record.
- Verify walks by `seq` and recomputes the hashes. An edit gives a hash mismatch, and a middle delete gives a `seq` gap or broken link. A tail delete shows up because `audit_head` no longer matches the last row.
- Personal data: the audit log stores masked input and output always, for every tool. The raw values are never persisted in the log.
- Limit: someone who can rewrite both the rows and `audit_head` can forge the chain. Before production, anchor the head hash outside the database, or sign checkpoints with a key the database never sees.

## 5. Concurrency

- Cap: `max_concurrency` rows in `tool_slots`. A slot is acquired with `UPDATE … WHERE holder IS NULL OR lease_until < now() … FOR UPDATE SKIP LOCKED`, and released in `finally`. Because slots are leases, a crashed holder's slot frees itself when the lease runs out; nothing leaks.
- When the cap is full, a sync call gets **503 `tool_busy`** with `Retry-After`. Failing fast keeps gateway connections free and gives the agent a clear signal; queueing would hide overload. Background calls stay `pending` and try again later.
- Breaker per tool in `circuits`. After 5 consecutive retryable failures it opens for a cooldown. After the cooldown, exactly one caller wins an atomic `UPDATE` to `half_open` and becomes the probe. Its success closes the circuit; its failure re-opens it.
- Only 5xx, timeouts and connection errors count as failures; 4xx doesn't. Every retry re-checks the breaker and re-acquires a slot.
- The slot is released during the backoff wait, so a sleeping retry doesn't block other calls.
- Load shedding per process: past `MAX_INFLIGHT_CALLS` (256) open `POST /calls` requests, the middleware answers **503 `overloaded`** before parsing or touching the database. Without it, an overloaded process kept accepting work, latency went to 15 s and goodput fell below half of capacity. A shed request is logged and counted in `/metrics`, but not audited: it never became a call, and auditing it would cost the database write the shed exists to avoid.

## 6. Safety filters

- A filter is a small class with `name`, `stage` (input/output) and `run(ctx) -> allow | modify | flag | block`, registered in a dict. A tool's `filters` list (data, not code) picks which ones apply.
- **size_limit**: always on. It runs first in the request handler on the raw body, before JSON parsing: `Content-Length`, then a capped streaming read, then a byte scan for nesting depth. It returns 413. Misses: a small body that's expensive to process, such as a huge regex input.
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

- Change request: _not received yet. Add the plan, the trade-offs and what was cut here._
- A call with a `webhook_url` always runs in the background, even with `mode: sync`.
- A retry that finds the circuit open or the cap full still counts as an attempt, but doesn't call the tool. This keeps retries bounded and makes them respect the breaker.
- After a crash, the recovery worker may send one more request than `MAX_ATTEMPTS`, under the same key, because the tool's dedupe makes it a lookup rather than a second run.
- The tool HTTP client ignores env proxies and doesn't follow redirects, so the destination the URL guard checks is the one we actually reach.
- The injection filter also scans URL-decoded forms (`..%2f`).
- PII phone masking is phone-shaped only, after it damaged audit timestamps (see the AI log).
- Gateway overhead is measured in the middleware for the whole request, minus the time spent inside the tool.
- Load testing found three bottlenecks, fixed in this order: an `audit_head` lock held across client round trips (now one PL/pgSQL statement each for admit, audit append and finalise), synchronous stdout logging on the event loop (now a queue and a logging thread), and a missing `sniffio` that made httpcore retry a failing import on every request (now pinned). The pool also skips asyncpg's reset query on release, since the gateway keeps no session state.
- Added per-process load shedding (`503 overloaded`) after an overload test showed congestion collapse.

## What I've proven

Run `pytest -q`: every row below has at least one test. Each test's scenario and last result are in [TESTS.md](TESTS.md).

| # | Feature | Pts | Proof (tests/…) | Status |
|---|---|---|---|---|
| 1 | Tool registry | 4 | `test_registry`: register/list, bad schema 400, schema 422 with field path and tool not called | Done |
| 2 | Policy engine | 10 | `test_registry::test_forbidden_tool_is_403`, `test_rate_limit`: 50 at once gives exactly 10/40, per agent and per tool, survives restart, window slides | Done |
| 3 | Idempotency | 10 | `test_idempotency`: duplicate during and after (tool ran once, same body), 10 concurrent duplicates, 409 on new input, per-agent scope, replays don't use quota | Done |
| 4 | Retries | 6 | `test_retries`: flaky calls all end final, N attempts with growing gaps, 4xx not retried, timeout while `/health` stays fast, connection error | Done |
| 5 | Crash safety | 10 | `test_crash`: kill -9 mid-call, restart, same key returns the result, tool executed once; `on_crash: fail` gives `outcome_unknown` | Done |
| 6 | Audit chain | 10 | `test_audit`: edit reported (hash_mismatch), middle delete reported (missing plus broken_link), 30 concurrent writes give no fork and contiguous seq; PII masked in audit (`test_filters`) | Done |
| 7 | Concurrency | 10 | `test_concurrency`: 20 slow calls with cap 5 (peak 5), background calls queue, breaker opens/recovers/re-opens on a failed probe, retries respect the breaker, overload shed with 503; `test_crash::test_crash_does_not_leak_slot` | Done |
| 8 | Safety filters | 12 | `test_filters`: 16 internal URLs blocked and tool not called, injection, PII in response and audit, flagged injection, bad shape/oversize blocked and audited, 5 MB and deep nesting give 413, per-tool config, fail closed, new-filter example; `test_pii_unit` | Done |
| 9 | Async + webhooks | 8 | `test_webhooks_approvals`: poll, signed webhook, retried with the same delivery ID, one changed byte fails the signature, internal webhook URL blocked; `test_crash::test_background_call_with_webhook_survives_crash` | Done |
| 10 | Approval | 5 | `test_webhooks_approvals`: self-approval 403, approve then run, expiry gives 410 and a late approve gives 409, reject, all audited | Done |
| 11 | Credentials | 5 | `test_credentials`: tool receives it; never in responses, the gateway log file, audit, calls or webhook rows; stored encrypted; rotation mid-flight | Done |
| 12 | Audit at scale | 5 | `test_audit`: paging while writing (no skip or duplicate), newest three deleted reported, incremental verify reads only new rows. Not measured at 1M rows. | Mostly |
| 13 | Performance | 5 | `perf/loadtest.py`: 200 RPS for 5 min and 400 RPS for 60 s, all checks on, overhead p95 under 50 ms; numbers in the README | Done |
