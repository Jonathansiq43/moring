"""In-process latency samples and counters for GET /metrics."""

import os
from collections import Counter, defaultdict, deque

SAMPLES = 5000

tool_latency_ms: dict[str, deque] = defaultdict(lambda: deque(maxlen=SAMPLES))
overhead_ms: deque = deque(maxlen=SAMPLES)
outcomes: Counter = Counter()


def _pct(values: list[float], p: float) -> float | None:
    """Nearest-rank percentile.

    @param values - Sorted samples
    @param p - Percentile, 0-100
    @returns - Value, or None with no samples
    """
    if not values:
        return None
    return round(values[min(len(values) - 1, int(len(values) * p / 100))], 2)


def summary(values) -> dict:
    """p50/p95/p99 of a sample window.

    @param values - Samples
    @returns - Summary dict
    """
    s = sorted(values)
    return {"count": len(s), "p50": _pct(s, 50), "p95": _pct(s, 95), "p99": _pct(s, 99)}


def rss_mb() -> float | None:
    """Resident memory of this process.

    @returns - MB, or None where /proc isn't available
    """
    try:
        with open(f"/proc/{os.getpid()}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return round(int(line.split()[1]) / 1024, 1)
    except OSError:
        pass
    try:
        import psutil  # type: ignore[import-not-found]
        return round(psutil.Process().memory_info().rss / 1048576, 1)
    except ImportError:
        return None


def snapshot() -> dict:
    """Everything /metrics returns.

    @returns - Metrics dict
    """
    return {
        "tool_latency_ms": {t: summary(v) for t, v in tool_latency_ms.items()},
        "gateway_overhead_ms": summary(overhead_ms),
        "outcomes": dict(outcomes),
        "rss_mb": rss_mb(),
    }
