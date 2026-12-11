# AI log

Fill this in as you go, not at the end. Short entries are fine.

We're not counting how often you used AI. We want to see that you checked its work.

---

## Entry 1: rate-limit lock key

**What I asked for**

An advisory lock per (agent, tool) for the rate-limit transaction.

**What it got wrong**

It built the lock key as `agent || chr(0) || tool`. Postgres text can't hold a NUL byte, so every sync call returned 500.

**How I caught it**

The first end-to-end test (`test_sync_call_succeeds`) failed. The JSON log had `null character not permitted`.

**What I changed**

The separator is now `|`. `ID_RE` and the tool-name regex both forbid `|`, so two different pairs can't produce the same key.

---

## Entry 2: phone masking ate timestamps

**What I asked for**

A regex that masks phone numbers in tool output and in the audit log.

**What it got wrong**

The pattern matched any run of digits with separators. It turned `16:13:00.123456` inside audit timestamps into `16:13:[PHONE]`, and `12.50 - 13.75` into `[PHONE]`. The audit log masks every payload, so every audit record had a damaged `finished_at`.

**How I caught it**

I didn't trust the regex, so I ran it by hand against timestamps, UUIDs, IPs and prices.

**What I changed**

A stricter phone-shaped pattern, plus lookarounds that skip digits after `.`, `:` or `/`. `tests/test_pii_unit.py` now pins the cases that must and must not be masked.

---

## Entry 3: encoded path traversal slipped through

**What I asked for**

An injection filter for path traversal, shell and SQL patterns.

**What it got wrong**

It matched `../` and fully encoded `%2e%2e%2f`, but not the mixed form `..%2f..%2f`.

**How I caught it**

I added that case to the parametrized test, and it came back 200.

**What I changed**

The filter now scans the text and up to two URL-decoded forms of it, instead of listing more encodings.

---

## Entry 4: env proxy between gateway and tools

**What I asked for**

A shared `httpx.AsyncClient` for tool calls.

**What it got wrong**

It used httpx defaults, which pick up an HTTP proxy from the environment. On this machine every tool call went through a local proxy. That added latency, and the URL guard checked one destination while the proxy decided the real one.

**How I caught it**

The crash test expected a dropped connection when the gateway was killed. Instead it got a `502` HTML page from the proxy.

**What I changed**

The tool client now uses `trust_env=False` and `follow_redirects=False`. Tests set `NO_PROXY=*`.

---

## Entry 5: crash test didn't crash anything

**What I asked for**

A test helper that hard-kills the gateway process.

**What it got wrong**

On Windows the venv's `python.exe` is a launcher, and `Popen.kill()` killed only the launcher. The server kept running, so the "crash" test was really a normal call.

**How I caught it**

The test asserted that the in-flight request fails, and it didn't.

**What I changed**

On Windows the helper now runs `taskkill /F /T` on the whole process tree.

---

## Entry 6: overhead measured the wrong span

**What I asked for**

An `X-Gateway-Overhead-Ms` header for the performance target.

**What it got wrong**

It timed only the execution step. Body parsing, the schema check, filters and the admission transaction were left out, so the number looked better than it was.

**How I caught it**

I read the code while writing the load test.

**What I changed**

The middleware now measures the whole request and subtracts the time spent inside the tool.

---

## Entry 7: guessed at a bottleneck instead of profiling

**What I asked for**

Find why the gateway fell over between 200 and 300 RPS.

**What it got wrong**

It fixed real but secondary problems first (a lock held across round trips, then synchronous logging), and then blamed the load generator. Each time it declared a cause without measuring. The gateway still stalled at 250 RPS while using a fifth of a core.

**How I caught it**

I asked for a profile. `py-spy` showed about 17% of event-loop time spent in Python's import machinery: anyio 4.16 no longer installs `sniffio`, so httpcore retried a failing `import sniffio`, scanning `sys.path` on disk, on every tool request. The load generator paid the same cost.

**What I changed**

Pinned `sniffio` in `requirements.txt`. A single process now holds 400 RPS. I also added load shedding after an overload test showed throughput collapsing past capacity.

---

## Decisions I made myself

_To fill in yourself: three to five choices you made, rather than the AI, and why._
