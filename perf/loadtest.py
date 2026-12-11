"""Open-loop load test: fixed request rate against an instant tool, all checks on.

    python perf/loadtest.py --gateway http://localhost:8000 --stubs http://stubs:8001 --rps 200 --duration 300

The rate limit stays on (10/min per agent per tool), so load is spread over enough agents
that no call should be rate limited.
"""

import argparse
import asyncio
import json
import statistics
import time
import uuid
from collections import Counter
from pathlib import Path

import httpx


def pct(values: list[float], p: float) -> float:
    """Nearest-rank percentile.

    @param values - Samples
    @param p - Percentile 0-100
    @returns - Value
    """
    s = sorted(values)
    return round(s[min(len(s) - 1, int(len(s) * p / 100))], 2) if s else float("nan")


async def setup(c: httpx.AsyncClient, stubs: str, n_agents: int) -> tuple[str, list[str]]:
    """Register the perf tool and grant it to n agents.

    @param c - Gateway client
    @param stubs - Stub tools URL as the gateway sees it
    @param n_agents - Agents to create
    @returns - (tool name, agent IDs)
    """
    tool = f"perf_{uuid.uuid4().hex[:6]}"
    r = await c.post("/tools", json={
        "name": tool, "url": f"{stubs}/echo?bucket={tool}", "risk": "read", "max_concurrency": 500,
        "input_schema": {"type": "object", "properties": {"message": {"type": "string"}}, "required": ["message"]},
        "output_schema": {"type": "object", "required": ["echo"]},
        "filters": ["size_limit", "url_guard", "injection", "pii_mask", "untrusted_output"]})
    r.raise_for_status()
    agents = [f"perf-{tool}-{i}" for i in range(n_agents)]
    sem = asyncio.Semaphore(20)

    async def grant(a: str) -> None:
        """Give one agent the tool."""
        async with sem:
            (await c.put(f"/agents/{a}/permissions", json={"tools": [tool]})).raise_for_status()
    await asyncio.gather(*[grant(a) for a in agents])
    return tool, agents


async def main() -> None:
    """Run the test and print / save a summary."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--gateway", default="http://localhost:8000")
    ap.add_argument("--stubs", default="http://stubs:8001", help="stub URL as seen from the gateway")
    ap.add_argument("--rps", type=int, default=200)
    ap.add_argument("--duration", type=int, default=300)
    args = ap.parse_args()

    limits = httpx.Limits(max_connections=1000, max_keepalive_connections=1000)
    async with httpx.AsyncClient(base_url=args.gateway, timeout=30, limits=limits, trust_env=False) as c:
        # Each agent may do 10/min; 50% headroom.
        n_agents = int(args.rps * 60 / 10 * 1.5) + 1
        tool, agents = await setup(c, args.stubs, n_agents)
        print(f"tool={tool} agents={n_agents} rps={args.rps} duration={args.duration}s", flush=True)

        codes: Counter = Counter()
        overhead: list[float] = []
        latency: list[float] = []
        rss: list[tuple[float, float]] = []
        errors: Counter = Counter()

        async def one(i: int) -> None:
            """Send one call."""
            t0 = time.perf_counter()
            try:
                r = await c.post("/calls", json={"tool": tool, "input": {"message": f"hello {i}"}},
                                 headers={"X-Agent-Id": agents[i % n_agents], "Idempotency-Key": f"{tool}-{i}"})
                codes[r.status_code] += 1
                if r.status_code == 200:
                    overhead.append(float(r.headers["x-gateway-overhead-ms"]))
                else:
                    errors[r.json().get("error", {}).get("code", "?")] += 1
            except httpx.HTTPError as e:
                codes["exception"] += 1
                errors[type(e).__name__] += 1
            latency.append((time.perf_counter() - t0) * 1000)

        async def report(sent: int, in_flight: int, lag: float) -> None:
            """Print a progress line with the gateway's memory."""
            m = (await c.get("/metrics")).json()
            rss.append((round(time.perf_counter() - start), m.get("rss_mb")))
            print(f"t={int(time.perf_counter() - start)}s sent={sent} codes={dict(codes)} "
                  f"overhead_p95={pct(overhead[-2000:], 95)}ms in_flight={in_flight} rss_mb={m.get('rss_mb')} "
                  f"lag_ms={round(lag * 1000)}", flush=True)

        start = time.perf_counter()
        tasks: set[asyncio.Task] = set()
        total = args.rps * args.duration
        next_report = start + 10
        max_lag = 0.0
        for i in range(total):
            # Open loop: send on schedule whether or not earlier calls finished.
            due = start + i / args.rps
            delay = due - time.perf_counter()
            max_lag = max(max_lag, -delay)
            # Always yield, or a late generator starves its own requests and then bursts.
            await asyncio.sleep(max(delay, 0))
            t = asyncio.create_task(one(i))
            tasks.add(t)
            t.add_done_callback(tasks.discard)
            if time.perf_counter() >= next_report:
                # In its own task so a slow gateway can't stall the send schedule.
                asyncio.create_task(report(i + 1, len(tasks), max_lag))
                next_report += 10
        await asyncio.gather(*tasks)
        elapsed = time.perf_counter() - start
        m = (await c.get("/metrics")).json()
        rss.append((round(elapsed), m.get("rss_mb")))

    summary = {
        "target_rps": args.rps, "duration_s": args.duration, "sent": total,
        "achieved_rps": round(total / elapsed, 1), "codes": {str(k): v for k, v in codes.items()},
        "generator_max_lag_ms": round(max_lag * 1000, 1),
        "errors": dict(errors),
        "gateway_overhead_ms": {"p50": pct(overhead, 50), "p95": pct(overhead, 95), "p99": pct(overhead, 99),
                                "mean": round(statistics.fmean(overhead), 2) if overhead else None},
        "client_latency_ms": {"p50": pct(latency, 50), "p95": pct(latency, 95), "p99": pct(latency, 99)},
        "rss_mb_over_time": rss,
    }
    print(json.dumps(summary, indent=2))
    out = Path(__file__).parent / "results"
    out.mkdir(exist_ok=True)
    (out / f"run-{int(time.time())}.json").write_text(json.dumps(summary, indent=2))


if __name__ == "__main__":
    asyncio.run(main())
