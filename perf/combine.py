"""Add up the JSON summaries of several parallel loadtest.py runs.

    python perf/combine.py perf-q1.log perf-q2.log ...
"""

import json
import sys


def main(paths: list[str]) -> None:
    """Print total goodput, status codes and each run's overhead percentiles.

    @param paths - Loadtest output files
    """
    codes: dict[str, int] = {}
    duration = 0
    for p in paths:
        text = open(p, encoding="utf-8").read()
        s = json.loads(text[text.index("{\n"):])
        duration = max(duration, s["duration_s"])
        for k, v in s["codes"].items():
            codes[k] = codes.get(k, 0) + v
        print(p, "overhead", s["gateway_overhead_ms"], "lag_ms", s["generator_max_lag_ms"])
    print("codes", codes, "goodput_rps", round(codes.get("200", 0) / duration, 1))


if __name__ == "__main__":
    main(sys.argv[1:])
