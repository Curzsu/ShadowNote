"""Compare Redis-only and Caffeine + Redis with a shared four-CPU budget."""

import argparse
import json
import os
import subprocess
from pathlib import Path

from capacity import Benchmark, CONFIRM_SECONDS, compile_driver
from run import compose


MODES = ("redis", "cache")
CPUSET = "0-3"


class Comparison:
    def __init__(self, bench):
        self.bench = bench
        self.body = None
        self.affinity = None

    def measure(self, mode, rate, phase):
        body = self.bench.begin(mode)
        if self.body is None:
            self.body = body
        elif self.body != body:
            raise RuntimeError("The Feed variants returned different page contents")
        containers = compose(self.bench.project, "ps", "--status", "running", "-q", capture=True).splitlines()
        inspected = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.Name}} {{.HostConfig.CpusetCpus}}", *containers],
            text=True,
        ).splitlines()
        if len(inspected) != 5 or any(not row.endswith(f" {CPUSET}") for row in inspected):
            raise RuntimeError(f"Expected five running services sharing CPUs {CPUSET}: {inspected}")
        if self.affinity is None:
            self.affinity = sorted(inspected)
            engine = subprocess.check_output(["docker", "info", "--format", "{{.MemTotal}}"], text=True)
            config = {"cpuset": CPUSET, "memory_bytes": int(engine), "containers": self.affinity}
            (self.bench.output / "resources.json").write_text(json.dumps(config, indent=2), encoding="utf-8")
        return self.bench.trial(mode, rate, CONFIRM_SECONDS, phase)

    def recorded(self, mode, rate):
        return [row for row in self.bench.rows if row["mode"] == mode and row["offer_rps"] == rate]

    def try_rate(self, mode, rate, phase):
        rows = self.recorded(mode, rate)
        if not rows:
            rows = [self.measure(mode, rate, phase)]
        return all(row["pass"] for row in rows)

    def bracket(self, mode):
        rate = 200
        if self.try_rate(mode, rate, "sweep"):
            while rate < 6400:
                previous = rate
                rate *= 2
                if not self.try_rate(mode, rate, "sweep"):
                    return previous, rate
            return rate, None
        while rate > 25:
            previous = rate
            rate //= 2
            if self.try_rate(mode, rate, "sweep"):
                return rate, previous
        return 0, rate

    def refine(self, mode, low, high):
        step = 25 if high is not None and high <= 100 else 50
        while high is not None and high - low > step:
            mid = low + max(step, ((high - low) // (2 * step)) * step)
            if self.try_rate(mode, mid, "refine"):
                low = mid
            else:
                high = mid
        return low, high

    def confirm(self, mode):
        low, high = self.bracket(mode)
        low, high = self.refine(mode, low, high)
        while low:
            first, *repeat = self.recorded(mode, low)
            second = repeat[0] if repeat else self.measure(mode, low, "repeat")
            if first["pass"] and second["pass"]:
                return {"confirmed_rate": low, "failed_rate": high, "trials": [first["label"], second["label"]]}
            high = low
            better = {row["offer_rps"] for row in self.bench.rows
                      if row["mode"] == mode and row["offer_rps"] < high}
            low = max((rate for rate in better if self.try_rate(mode, rate, "refine")), default=0)
            if low == 0 and high > 25:
                lower = max(25, high - 50)
                if self.try_rate(mode, lower, "refine"):
                    low = lower
                else:
                    high = lower
                    while high > 25:
                        candidate = max(25, high // 2)
                        if self.try_rate(mode, candidate, "refine"):
                            low = candidate
                            break
                        high = candidate
            low, high = self.refine(mode, low, high) if low else (low, high)
        return {"confirmed_rate": 0, "failed_rate": high, "trials": []}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--results", required=True, type=Path)
    args = parser.parse_args()
    if not args.project.startswith("zhiguang-feed-bench-"):
        parser.error("Choose an isolated project name beginning with zhiguang-feed-bench-.")
    os.environ["FEED_BENCH_CPUSET"] = CPUSET
    output = args.results.resolve()
    output.mkdir(parents=True)
    try:
        compose(args.project, "up", "-d", "--wait", "mysql", "redis", "kafka", "elasticsearch")
        comparison = Comparison(Benchmark(args.project, output, compile_driver(), formal_only=True))
        for mode in MODES:
            comparison.measure(mode, 200, "paired")
        results = {mode: comparison.confirm(mode) for mode in MODES}
        common = min(entry["confirmed_rate"] for entry in results.values())
        labels = {}
        if common:
            for mode in MODES:
                trials = [row for row in comparison.recorded(mode, common) if row["pass"]]
                row = trials[0] if trials else comparison.measure(mode, common, "paired")
                labels[mode] = row["label"]
        summary = {"capacity": results, "comparison_rate": common, "comparison_trials": labels}
        (output / "capacity.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
        print(json.dumps(summary), flush=True)
    finally:
        compose(args.project, "stop")


if __name__ == "__main__":
    main()
