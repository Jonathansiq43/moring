# Agent Tool Gateway

A gateway between AI agents and the tools they call. It does schema checks, permissions, an exact rate limit, idempotency, retries with backoff, crash recovery, a per-tool concurrency cap, a circuit breaker, safety filters, signed webhooks, human approval, encrypted tool credentials, and a hash-chained audit log. Python 3.12, FastAPI, asyncpg, Postgres 16.

Docs: [design note](docs/DESIGN.md), [API and tool contract](docs/API.md), [test results](docs/TESTS.md), [AI log](docs/AI-LOG.md).

## How to run

```bash
docker compose up --build
```

This starts Postgres, the stub tools (`:8001`) and the gateway (`:8000`). The gateway loads `config/seed.json` at startup: six tools, plus `agent-1` (all tools) and `agent-2` (`echo`, `pii`).

```bash
curl -s localhost:8000/health
curl -s localhost:8000/calls -H 'X-Agent-Id: agent-1' -H 'Idempotency-Key: demo-1' \
  -H 'Content-Type: application/json' -d '{"tool":"pii","input":{}}'
curl -s localhost:8000/audit/verify
```

### Without Docker

Any Postgres 16 works; set `DATABASE_URL` to it. Or use the embedded one (`pgserver`), which keeps running in `.pgdata/` after the command exits. Then start the stubs and the gateway in two terminals with the same env.

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt pgserver
export DATABASE_URL=$(.venv/bin/python -c "import pgserver; print(pgserver.get_server('.pgdata', cleanup_mode=None).get_uri())")
export SEED_FILE=config/seed.json STUBS_URL=http://127.0.0.1:8001 URL_GUARD_ALLOWLIST=127.0.0.1:8001 ECHO_TOOL_KEY=sk-echo-demo-0001
.venv/bin/python -m uvicorn stubs.app:app --port 8001 &
.venv/bin/python -m uvicorn gateway.main:app --port 8000
```

PowerShell:

```powershell
python -m venv .venv; .venv\Scripts\pip install -r requirements-dev.txt pgserver
$env:DATABASE_URL = .venv\Scripts\python -c "import pgserver; print(pgserver.get_server('.pgdata', cleanup_mode=None).get_uri())"
$env:SEED_FILE = 'config/seed.json'; $env:STUBS_URL = 'http://127.0.0.1:8001'
$env:URL_GUARD_ALLOWLIST = '127.0.0.1:8001'; $env:ECHO_TOOL_KEY = 'sk-echo-demo-0001'
Start-Process .venv\Scripts\python -ArgumentList '-m','uvicorn','stubs.app:app','--port','8001'
.venv\Scripts\python -m uvicorn gateway.main:app --port 8000
```

If a system HTTP proxy is set, use `curl --noproxy '*'` for the calls above.

Key settings (env vars, see `gateway/config.py`):

| Variable | Default | What it sets |
|---|---|---|
| `DATABASE_URL` | compose Postgres | Database |
| `TOOL_TIMEOUT_S` | 5 | Per-attempt timeout (a tool can override it) |
| `MAX_ATTEMPTS` | 3 | Attempts before a call fails |
| `BACKOFF_BASE_S` / `BACKOFF_MAX_S` | 0.2 / 2 | Exponential backoff with jitter |
| `RATE_LIMIT` / `RATE_WINDOW_S` | 10 / 60 | Sliding-window limit per agent per tool |
| `BREAKER_THRESHOLD` / `BREAKER_COOLDOWN_S` | 5 / 10 | Circuit breaker |
| `APPROVAL_TTL_S` | 300 | Approval window for destructive tools |
| `MAX_BODY_BYTES` / `MAX_JSON_DEPTH` | 256 KiB / 32 | Size limit |
| `CREDENTIAL_KEYS` | dev key | Fernet keys, newest first (comma separated) |
| `WEBHOOK_SECRET` | dev secret | HMAC key for webhook signatures |
| `URL_GUARD_ALLOWLIST` | `stubs:8001` | `host:port` pairs the URL guard lets through (test webhook receiver) |
| `MAX_INFLIGHT_CALLS` | 256 | Open `POST /calls` per process before it sheds with 503 `overloaded`; 0 turns it off |
| `DB_POOL_SIZE` | 20 | Postgres connections per process |

## How to test

```bash
docker compose run --rm tests
```

Without Docker, the same suite runs against an embedded Postgres (`pgserver`):

```bash
python -m venv .venv && .venv/bin/pip install -r requirements-dev.txt pgserver
.venv/bin/python -m pytest -q
```

The tests start real gateway and stub processes on free ports and hard-kill them for the crash tests; crash tests get their own database. There are 99 tests and the suite takes about 70 s; each scenario and its last result is listed in [docs/TESTS.md](docs/TESTS.md).

## Decisions and trade-offs

- **Postgres is the only shared state.** The rate limit, slots, breaker, idempotency and audit head all live in it, so restarts and multiple instances behave the same. The cost is a few extra round trips per call: about 9 ms median added time.
- **Sliding-log rate limit** under a per-(agent, tool) advisory lock. It's exact under concurrency, with no 2x burst at a window edge. The cost is one row per call, pruned as it goes.
- **Rate limit and idempotency claim in one transaction.** A 429 doesn't take the key, and a replay doesn't use up the quota.
- **A full cap fails fast with a 503.** Sync callers get a clear signal and don't hold connections; background calls are re-queued instead. A busy call never ran, so its row is deleted and the key can be reused.
- **Crash recovery relies on the tool contract.** Every attempt sends `Idempotency-Key: <call_id>`, and tools must dedupe on it, so resending after a crash is safe. Tools that can't dedupe use `on_crash: fail`, which gives `outcome_unknown` instead of a second run.
- **Leases instead of "on startup, reset everything":** a running call and a slot both expire, so a dead instance's work is picked up by any live one, without guessing who died.
- **The audit head row** serialises writers. That gives contiguous `seq`, no forks, stable keyset paging and tail-delete detection, and caps audit writes at roughly 1–2k/s.
- **The audit log is always PII-masked and credential-redacted,** whatever the tool's filter config. Raw values never reach it.
- **Filters are data:** each tool lists its filters, and adding one is one class plus one registry line.
- **Shed load rather than queue it.** Past `MAX_INFLIGHT_CALLS`, a process answers 503 `overloaded` straight away. Without this, an overloaded process slowed every call to seconds and finished fewer calls than it could at capacity.

## What I cut, and why

- **Real authentication** for agents, approvers and admin endpoints: the brief allows trusted headers.
- **Per-agent webhook secrets:** one global secret is enough to prove signing.
- **External anchoring of the audit head:** someone with write access to both the rows and `audit_head` can still forge the chain. It's noted as the first production item.
- **A real "dropped connection" mode in the flaky stub:** connection errors are tested with a closed port instead.
- **Verifying a million-row log:** incremental checkpoints are built and tested, but I measured on about 70k rows, not a million.

## Performance numbers

`perf/loadtest.py` sends an open-loop fixed rate of sync calls to an instant `echo` tool. Every check is on: schema, permission, all five filters, idempotency and rate limit (load spread over enough agents to stay under 10/min each), slot, breaker, audit and webhook outbox. Overhead is the gateway's own `X-Gateway-Overhead-Ms`: the whole request minus the time inside the tool.

Setup: one gateway process (uvicorn, one worker), stubs and Postgres 16 (embedded `pgserver`) on the same Windows 11 machine, 32 logical cores.

| Run | Calls | Errors | Overhead p50 / p95 / p99 | Client p95 | Gateway RSS |
|---|---|---|---|---|---|
| 200 RPS, 5 min | 60,000 | 0 | 8.8 / 16.4 / 19.1 ms | 28 ms | 74 MB, flat |
| 400 RPS, 60 s (two generators) | 24,000 | 0 | 9.5 / 17 / 22 ms | 28 ms | 75 MB, flat |
| 500 RPS, 30 s (four generators, `MAX_INFLIGHT_CALLS=64`) | 15,000 | 9,332 shed with 503 `overloaded`; 5,668 succeeded | 280 / 500 / 600 ms | — | flat |

```bash
python perf/loadtest.py --gateway http://localhost:8000 --stubs http://stubs:8001 --rps 200 --duration 300
python perf/combine.py out1.log out2.log   # sum parallel generator runs
```

What saturates first is the gateway's single event loop, somewhere between 400 and 500 RPS per process; Postgres stays mostly idle (sampled with `perf/pg_waits.py`). Past that point the process sheds load instead of queueing it, but goodput drops to about 190 RPS, so the shed path is not free yet. More capacity means more gateway processes: all shared state is in Postgres, so they need no coordination. I didn't get a clean multi-process number on one machine, because the load generators and the single stubs process saturated first.

Bottlenecks found and fixed on the way, in order:

1. The `audit_head` row lock was held across several client round trips, which caused a lock convoy between 200 and 300 RPS. Admission, audit append and finalise are now one PL/pgSQL call each.
2. Logging to stdout blocked the event loop. Log records now go through a queue to a logging thread.
3. `sniffio` was missing (anyio 4.16 dropped it), so httpcore retried a failing import on every request, scanning `sys.path` on disk. That was about 17% of loop time, and it caused the collapse at 250 RPS. It is now pinned.
4. asyncpg sent a reset query on every connection release. The gateway keeps no session state, so the pool now skips it.

## What I'd do before production

- Authenticate agents (mTLS or signed tokens) and protect the admin endpoints. The approver identity must come from real auth.
- Anchor the audit head outside the database, for example by signing checkpoints with a KMS key or shipping them to WORM storage. Then run a full verify on a schedule, not only incremental ones.
- Partition `audit_log` and `rate_events` by time, and archive old partitions.
- Use per-agent webhook secrets with rotation, and pin the resolved IP from the URL guard for the actual request (DNS rebinding).
- Use a KMS for `CREDENTIAL_KEYS` and re-encrypt credentials when the key rotates (`MultiFernet.rotate`).
- Replace the regex filters with proper detectors (PII NER, a prompt-injection classifier), keeping the regexes as a cheap first pass.
- Export metrics to Prometheus and traces to OpenTelemetry; the request ID is already in every log line.
- Load test on production-like hardware with several gateway instances, and add a connection pooler (PgBouncer).
