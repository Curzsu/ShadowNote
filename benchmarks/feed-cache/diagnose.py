"""Capture Feed, Hikari, Tomcat, Redis and JVM diagnostics at a fixed request rate."""

import argparse
import json
import math
import os
import subprocess
import sys
import threading
import time
from pathlib import Path

import psutil

from capacity import DEFAULT_P99_MS, Benchmark, compile_driver
from run import HERE, compose, start_backend, probe


sys.path.insert(0, str(HERE.parent / "kafka-like-counters" / ".work" / "deps"))
from redis import Redis


REDIS_FIELDS = (
    "connected_clients", "maxclients", "rejected_connections", "blocked_clients",
    "instantaneous_ops_per_sec", "rdb_bgsave_in_progress", "aof_rewrite_in_progress",
    "aof_delayed_fsync", "aof_pending_bio_fsync", "latest_fork_usec",
    "used_cpu_user_main_thread", "used_cpu_sys_main_thread",
)


class DiagnosticBenchmark(Benchmark):
    def drive(self, command, target, seconds):
        driver_options = [
            "-Dfeed.driver.diagnostics=true",
            "-Xlog:gc,safepoint:file=feed-driver-gc.log:time,uptime,level",
            "-XX:StartFlightRecording=settings=profile,dumponexit=true,maxsize=32m,filename=feed-driver.jfr",
        ]
        return super().drive([command[0], *driver_options, *command[1:]], target, seconds)


def observe(client, output, stop):
    psutil.cpu_percent()
    with output.open("w", encoding="utf-8") as file:
        while not stop.is_set():
            clock = time.time_ns() // 1_000_000
            row = {"time_ms": clock, "host_cpu_pct": psutil.cpu_percent(),
                   "host_available_memory": psutil.virtual_memory().available}
            try:
                start = time.perf_counter_ns()
                client.ping()
                row["ping_us"] = (time.perf_counter_ns() - start) // 1000
                info = client.info("all")
                row.update({key: info.get(key) for key in REDIS_FIELDS})
                row["command_latency_us"] = {key.removeprefix("latency_percentiles_usec_"): value
                                             for key, value in info.items()
                                             if key.startswith("latency_percentiles_usec_")}
                row["events"] = client.execute_command("LATENCY", "LATEST")
            except Exception as exc:
                row["sample_error"] = str(exc)
            file.write(json.dumps(row) + "\n")
            file.flush()
            stop.wait(1)


def capture_case(bench, client, mode, rate, seconds, variant, phase):
    start_backend(bench.project, mode)
    probe(mode, variant)
    container = compose(bench.project, "ps", "-q", "backend", capture=True).strip()
    redis_obs = bench.output / f"redis-observations-{len(bench.rows) + 1}.jsonl"
    stop = threading.Event()
    worker = threading.Thread(target=observe, args=(client, redis_obs, stop), daemon=True)
    worker.start()
    try:
        row = bench.trial(mode, rate, seconds, phase)
        directory = bench.output / row["label"]
    finally:
        stop.set()
        worker.join(timeout=4)
        compose(bench.project, "stop", "backend")
    redis_obs.rename(directory / "redis-observations.jsonl")
    for name in ("feed-backend.csv", "feed-gc.log", "feed.jfr"):
        subprocess.run(["docker", "cp", f"{container}:/tmp/{name}", str(directory / name)], check=True)
    if not (directory / "feed-backend.csv").read_text().splitlines()[1:]:
        raise RuntimeError("Backend sampler returned no observations")
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--results", required=True, type=Path)
    parser.add_argument("--repeat", type=int, default=2)
    parser.add_argument("--mode", choices=("redis", "cache"), nargs="+", default=["redis"])
    parser.add_argument("--variant", choices=("baseline", "optimized"), nargs="+", default=["baseline"])
    parser.add_argument("--rate", type=int, nargs="+", default=[200])
    parser.add_argument("--seconds", type=int, default=60)
    parser.add_argument("--p99-ms", type=float, default=DEFAULT_P99_MS,
                        help="End-to-end latency target in milliseconds.")
    parser.add_argument("--item-renewal", choices=("on", "off"), nargs="+", default=["on"],
                        help="Include or skip Redis item TTL checks and renewal in the benchmark copy.")
    args = parser.parse_args()
    if not args.project.startswith("zhiguang-feed-bench-"):
        parser.error("Choose an isolated project name beginning with zhiguang-feed-bench-.")
    if min(args.repeat, args.seconds, *args.rate) < 1:
        parser.error("Repeat, rate and duration must be positive.")
    if not math.isfinite(args.p99_ms) or args.p99_ms <= 0:
        parser.error("The P99 limit must be finite and positive.")
    os.environ["FEED_BENCH_CPUSET"] = "0-3"
    os.environ["FEED_BENCH_DIAGNOSTICS"] = "true"
    os.environ["FEED_BENCH_DIAG_JAVA"] = (
        "-Xlog:gc,safepoint:file=/tmp/feed-gc.log:time,uptime,level "
        "-XX:StartFlightRecording=settings=profile,filename=/tmp/feed.jfr,dumponexit=true,maxsize=64m"
    )
    output = args.results.resolve()
    output.mkdir(parents=True)
    try:
        compose(args.project, "up", "-d", "--wait", "mysql", "redis", "kafka", "elasticsearch")
        bench = DiagnosticBenchmark(args.project, output, compile_driver(), formal_only=True,
                                    p99_limit_ms=args.p99_ms)
        with Redis(host="127.0.0.1", port=16389, decode_responses=True,
                   socket_connect_timeout=2, socket_timeout=2) as client:
            previous = client.config_get("latency-monitor-threshold")["latency-monitor-threshold"]
            try:
                client.config_set("latency-monitor-threshold", 5)
                for rate in args.rate:
                    for mode in args.mode:
                        for renewal in args.item_renewal:
                            os.environ["FEED_BENCH_SKIP_ITEM_RENEWAL"] = str(renewal == "off").lower()
                            for repeat in range(args.repeat):
                                variants = args.variant if repeat % 2 == 0 else reversed(args.variant)
                                for variant in variants:
                                    os.environ["FEED_BENCH_OPTIMIZED"] = str(variant == "optimized").lower()
                                    phase = "diagnostic" if renewal == "on" else "no-renewal-diagnostic"
                                    if variant == "optimized":
                                        phase = f"optimized-{phase}"
                                    capture_case(bench, client, mode, rate, args.seconds, variant, phase)
            finally:
                client.config_set("latency-monitor-threshold", previous)
    finally:
        compose(args.project, "stop")


if __name__ == "__main__":
    main()
