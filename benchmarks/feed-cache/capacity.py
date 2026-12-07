"""Find and confirm the fixed-rate capacity of the two public Feed variants."""

import argparse
import csv
import itertools
import json
import math
import os
import subprocess
import time
from collections import Counter
from pathlib import Path

from run import HERE, JMETER, compose, mysql_stats, probe, start_backend


WARM_RATE = 200
PROBE_SECONDS = 30
CONFIRM_SECONDS = 60
DEFAULT_P99_MS = 50
MODES = ("local", "cache")


def percentile(samples, fraction):
    if not samples:
        return None
    samples.sort()
    return round(samples[math.ceil(len(samples) * fraction) - 1] / 1000, 3)


def analyze(path, mode, rate, seconds, p99_limit_ms=DEFAULT_P99_MS):
    span = seconds * 1_000_000
    with path.open(newline="", encoding="ascii") as file:
        rows = list(csv.DictReader(file))
    if len(rows) != rate * seconds:
        raise RuntimeError(f"Expected {rate * seconds} scheduled arrivals in {path}")
    started = [row for row in rows if 0 <= int(row["start_us"]) < span]
    ok = [row for row in started if row["outcome"] == "ok"]
    sources = Counter(row["source"] for row in ok)
    errors = Counter(row["outcome"] for row in rows if row["outcome"] != "ok")
    if (errors["invalid_body"] or errors["missing_source"]
            or (mode == "local" and sources["redis"]) or (mode == "redis" and sources["local"])):
        raise RuntimeError(f"Unexpected response at {path}: {errors}, {sources}")
    durations = [int(row["end_us"]) - int(row["start_us"]) for row in ok]
    lateness = [int(row["start_us"]) - int(row["scheduled_us"]) for row in started]
    p99 = percentile(durations, .99)
    dispatch_p99 = percentile(lateness, .99)
    completed = sum(int(row["end_us"]) < span for row in ok)
    failure_pct = (len(started) - len(ok)) * 100 / max(1, len(started))
    delivered = len(started) >= len(rows) * .995 and dispatch_p99 is not None and dispatch_p99 <= 25
    return {
        "mode": mode, "offer_rps": rate, "seconds": seconds,
        "planned": len(rows), "started": len(started), "successful": len(ok),
        "completed_in_window": completed, "completed_qps": completed / seconds,
        "error_pct": failure_pct, "p50_ms": percentile(durations, .50),
        "p95_ms": percentile(durations, .95), "p99_ms": p99,
        "dispatch_p99_ms": dispatch_p99, "sender_delivered": delivered, "p99_limit_ms": p99_limit_ms,
        "sources": dict(sources), "db_pct": sources["db"] * 100 / max(1, len(ok)),
        "errors": dict(errors),
        "pass": delivered and failure_pct <= .1 and p99 is not None and p99 <= p99_limit_ms
        and completed >= len(rows) * .99,
    }


def redis_stats(project):
    data = compose(project, "exec", "-T", "redis", "redis-cli", "INFO", "commandstats", capture=True)
    return {line.split(":", 1)[0].removeprefix("cmdstat_"): int(line.split("calls=", 1)[1].split(",")[0])
            for line in data.splitlines() if line.startswith("cmdstat_")}


def compile_driver():
    classes = HERE / ".work" / "capacity-classes"
    classes.mkdir(parents=True, exist_ok=True)
    dependencies = str(JMETER / "lib" / "*")
    subprocess.run(["javac", "-proc:none", "-cp", dependencies, "-d", str(classes),
                    str(HERE / "FeedRateDriver.java")], check=True)
    return os.pathsep.join((str(classes), dependencies))


class Benchmark:
    def __init__(self, project, output, classpath, formal_only=False, p99_limit_ms=DEFAULT_P99_MS):
        self.project = project
        self.output = output
        self.classpath = classpath
        self.formal_only = formal_only
        self.p99_limit_ms = p99_limit_ms
        self.rows = []

    def begin(self, mode):
        start_backend(self.project, mode)
        return probe(mode)

    def measure_start(self, target):
        redis = redis_stats(self.project)
        (target / "mysql-before.tsv").write_text(mysql_stats(self.project), encoding="utf-8")
        return redis

    def drive(self, command, target, seconds):
        with (target / "driver.log").open("w", encoding="utf-8") as output:
            if not self.formal_only:
                before = self.measure_start(target)
                subprocess.run(command, cwd=target, stdout=output, stderr=subprocess.STDOUT,
                               check=True, timeout=seconds + 80)
                return before
            marker = target / "go"
            with subprocess.Popen([*command, str(marker)], cwd=target,
                                  stdout=output, stderr=subprocess.STDOUT) as driver:
                try:
                    deadline = time.monotonic() + 65
                    while not (target / "ready").exists():
                        if driver.poll() is not None or time.monotonic() >= deadline:
                            raise RuntimeError(f"Load driver failed to warm up, see {target / 'driver.log'}")
                        time.sleep(.05)
                    before = self.measure_start(target)
                    marker.touch()
                    if driver.wait(timeout=seconds + 20):
                        raise RuntimeError(f"Load driver failed, see {target / 'driver.log'}")
                    return before
                finally:
                    if driver.poll() is None:
                        driver.kill()

    def trial(self, mode, rate, seconds, phase):
        label = f"{len(self.rows) + 1:02d}-{mode}-{rate}-{phase}"
        target = self.output / label
        target.mkdir()
        samples = target / "samples.csv"
        print(f"START {label}, formal {seconds}s", flush=True)
        command = ["java", "-Xms256m", "-Xmx512m", "-cp", self.classpath, "FeedRateDriver",
                   str(samples), str(rate), str(seconds)]
        redis_before = self.drive(command, target, seconds)
        redis_after = redis_stats(self.project)
        (target / "mysql-after.tsv").write_text(mysql_stats(self.project), encoding="utf-8")
        row = analyze(samples, mode, rate, seconds, self.p99_limit_ms)
        row.update(label=label, phase=phase, redis_calls={
            cmd: redis_after.get(cmd, 0) - redis_before.get(cmd, 0)
            for cmd in ("ttl", "pttl", "expire", "pexpire", "get", "mget", "lrange", "lpush")
        })
        if self.formal_only:
            ignored = {"info", "ping", "client|list", "client|id", "client|setinfo"}
            row["redis_total_calls"] = sum(count - redis_before.get(cmd, 0)
                                           for cmd, count in redis_after.items() if cmd not in ignored)
            row["redis_calls_per_started_request"] = row["redis_total_calls"] / max(1, row["started"])
        (target / "summary.json").write_text(json.dumps(row, indent=2), encoding="utf-8")
        self.rows.append(row)
        (self.output / "trials.json").write_text(json.dumps(self.rows, indent=2), encoding="utf-8")
        print(json.dumps(row), flush=True)
        return row

    def bracket(self, mode):
        self.begin(mode)
        rate, best = WARM_RATE, 0
        while rate <= 12800:
            row = self.trial(mode, rate, PROBE_SECONDS, "coarse")
            if not row["pass"]:
                break
            best, rate = rate, 2 * rate
        worst = None if rate > 12800 else rate
        if best == 0:
            for lower in (100, 50):
                if self.trial(mode, lower, PROBE_SECONDS, "coarse")["pass"]:
                    best = lower
                    break
                worst = lower
        while worst is not None and best > 0 and worst - best > 100:
            mid = max(best + 50, ((best + worst) // 100) * 50)
            if self.trial(mode, mid, PROBE_SECONDS, "refine")["pass"]:
                best = mid
            else:
                worst = mid
        return best, worst

    def confirm(self, mode, candidate):
        while candidate > 0:
            passes = []
            for _ in range(2):
                self.begin(mode)
                row = self.trial(mode, candidate, CONFIRM_SECONDS, "confirm")
                if not row["pass"]:
                    break
                passes.append(row["label"])
            if len(passes) == 2:
                return candidate, passes
            candidate -= 100 if candidate > 100 else 50
        return 0, []


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--results", required=True, type=Path)
    args = parser.parse_args()
    if not args.project.startswith("zhiguang-feed-bench-"):
        parser.error("Choose an isolated project name beginning with zhiguang-feed-bench-.")
    output = args.results.resolve()
    output.mkdir(parents=True)
    try:
        bench = Benchmark(args.project, output, compile_driver())
        bracket = {mode: bench.bracket(mode) for mode in MODES}
        confirmed = {mode: bench.confirm(mode, bracket[mode][0]) for mode in reversed(MODES)}
        result = {"bracket": bracket, "confirmed": confirmed}
        (output / "capacity.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
        print(json.dumps(result), flush=True)
    finally:
        compose(args.project, "stop")


if __name__ == "__main__":
    main()
