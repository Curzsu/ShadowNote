"""Measure single-note peak load while keeping failed rounds and raw observations."""
import argparse
import csv
import os
import shutil
import subprocess
import time
from collections import Counter
from pathlib import Path
from statistics import median

from fixtures import BASE, JWT_FILE, WORK, bitmap_key, metrics, prepare_accounts, read_counter, set_initial, test_tokens
from observe import Observer, now_ms
from run import JAVA, Benchmark, command, percentile, read_csv, save


PROJECT_PREFIX = "zhiguang-like-bench-"
COUNTERS = ("hashWrites", "snapshotWrites", "sendsStarted", "sendsSucceeded", "sendsFailed", "acknowledged")


def summarize_samples(samples, rate, seconds):
    duration = seconds * 1_000_000
    starts = [int(r["start_us"]) for r in samples]
    ends = [int(r["end_us"]) for r in samples]
    scheduled = [int(r["scheduled_us"]) for r in samples]
    successes = [r["effective"] == "true" for r in samples]
    attempted = [i for i, start in enumerate(starts) if start >= 0]
    window = [i for i in attempted if starts[i] < duration]
    effective = sum(successes)
    effective_in_window = sum(0 <= end < duration and ok for end, ok in zip(ends, successes))
    errors = Counter(r["outcome"] for r in samples if r["effective"] == "false")
    latencies = [(ends[i] - starts[i]) / 1000 for i in window if successes[i]]
    dispatch_latency = [(starts[i] - scheduled[i]) / 1000 for i in window]
    per_second = [[i, 0, 0, 0, 0] for i in range(max(seconds, max(ends) // 1_000_000 + 1))]
    for i, start in enumerate(starts):
        planned_second = scheduled[i] // 1_000_000
        if start < 0:
            per_second[planned_second][4] += 1
        else:
            per_second[min(start // 1_000_000, len(per_second) - 1)][1] += 1
            completion_bin = per_second[ends[i] // 1_000_000]
            completion_bin[2] += 1
            completion_bin[3] += int(successes[i])
    client_limit = sum(n for key, n in errors.items() if key in (
        "client_backpressure", "ConnectionRequestTimeoutException", "BindException"))
    p99 = percentile(latencies, .99)
    p99_late = percentile(dispatch_latency, .99)
    valid_load = len(window) >= rate * seconds * .95 and client_limit == 0 and p99_late is not None and p99_late <= 25
    failed = rate * seconds - effective
    result = {
        "planned": rate * seconds, "submitted": len(attempted), "in_window": len(window), "effective": effective,
        "actual_qps": round(len(window) / seconds, 2), "effective_qps_in_window": round(effective_in_window / seconds, 2),
        "effective_qps_with_tail": round(effective / seconds, 2),
        "p50_ms": round_or_none(percentile(latencies, .50)), "p95_ms": round_or_none(percentile(latencies, .95)),
        "p99_ms": round_or_none(p99), "send_delay_p99_ms": round_or_none(p99_late),
        "failed": failed, "failed_pct": round(failed * 100 / (rate * seconds), 3),
        "error_codes": dict(errors), "client_limit": client_limit, "load_valid": valid_load,
        "api_ok": valid_load and failed < rate * seconds * .01 and p99 is not None and p99 <= 200
        and effective_in_window >= rate * seconds * .95,
        "last_response_after_stop_ms": round((max(ends) - duration) / 1000, 3),
    }
    return result, per_second


def round_or_none(value):
    return round(value, 3) if value is not None else None


def counter_recovery(bench, note, warm_note, variant, stop, before):
    """Wait for the note's Hash and transport to settle. Preserve permanent discrepancies."""
    deadline = stop + 60_000
    settled_since = None
    while True:
        snapshot, pending, bitmap = read_counter(bench.client, note, bitmap=True)
        end, committed = bench.kafka.offsets()
        event_counts = metrics(note, bench.tokens[0])
        warm = metrics(warm_note, bench.tokens[0])
        if variant == "A":
            counters_done = (
                event_counts["sendsStarted"] == event_counts["sendsSucceeded"] + event_counts["sendsFailed"]
                and warm["sendsStarted"] == warm["sendsSucceeded"] + warm["sendsFailed"]
                and end == committed
            )
        else:
            counters_done = end == before
        at = now_ms()
        if pending == 0 and counters_done:
            if settled_since is None:
                settled_since = at
            if at - settled_since >= 2600:
                break
        else:
            settled_since = None
        if at >= deadline:
            break
        time.sleep(.7)
    return snapshot, pending, bitmap, end, committed, event_counts, warm


def sample_times(directory, stop, start, bitmap, topic_end, variant):
    values = [(int(row["sample_ms"]), int(row["snapshot"]), int(row["hash"]))
              for row in read_csv(directory / "redis.csv")]
    first_match = next((ts for ts, val, pending in values if ts >= stop and val == bitmap and pending == 0), None)
    if first_match is not None and values[-1][1:] != (bitmap, 0):
        first_match = None
    offsets = [row for row in read_csv(directory / "kafka.csv") if row["lag"]]
    last_offset = next((int(row["sample_ms"]) for row in offsets
                        if int(row["sample_ms"]) >= stop and int(row["committed"]) == topic_end), None)
    lag_values = [(int(row["sample_ms"]), int(row["lag"])) for row in offsets
                  if start <= int(row["sample_ms"])]
    peak = max((lag for _, lag in lag_values), default=None)
    late_lag = [lag for ts, lag in lag_values if stop - 4000 <= ts < stop]
    return {
        "snapshot_catchup_ms": first_match - stop if first_match is not None else None,
        "kafka_peak_lag": peak if variant == "A" else None,
        "kafka_tail_lag_median": median(late_lag) if late_lag and variant == "A" else None,
        "kafka_catchup_ms": last_offset - stop if last_offset is not None and variant == "A" else None,
    }


def run_trial(bench, compiled, variant, rate, seconds, repeat, note):
    if variant != bench.current_variant:
        bench.switch(variant)
        bench.current_variant = variant
    label = f"{rate}-{variant}-{repeat}"
    directory = bench.output / label
    directory.mkdir()
    warm_note = note + 1
    for n in (warm_note, note):
        set_initial(bench.client, n)
        bench.verify_metrics_initial(n)
        hour = now_ms() // 3_600_000
        for slot in (hour - 1, hour):
            assert not bench.client.exists(f"feed:public:index:{n}:{slot}")
    before, _ = bench.kafka.offsets()
    cpu_before = bench.docker_cpu()
    redis_before = bench.client.info("commandstats")
    cmd = [str(JAVA), "-Xms128m", "-Xmx384m", "-cp", compiled, "LikeRateDriver", str(JWT_FILE),
           str(directory / "samples.csv"), str(note), str(warm_note), str(rate), str(seconds)]
    with (directory / "driver.log").open("wb") as output:
        process = subprocess.Popen(cmd, stdout=output, stderr=subprocess.STDOUT, cwd=BASE)
        observer = Observer([note], directory, bench.kafka, lambda: process.pid if process.poll() is None else None)
        try:
            status = process.wait(timeout=seconds + 50)
            if status:
                raise RuntimeError(f"Load generator exit {status}: {directory / 'driver.log'}")
            samples = read_csv(directory / "samples.csv")
            assert len(samples) == seconds * rate
            start = int(samples[0]["schedule_start_ms"])
            stop = start + seconds * 1000
            snapshot, pending, bitmap, end, committed, counters, warm = counter_recovery(
                bench, note, warm_note, variant, stop, before)
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            observer.close()
    api_result, series = summarize_samples(samples, rate, seconds)
    with (directory / "rates.csv").open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerow(["second", "started", "completed", "effective", "client_backpressure"])
        writer.writerows(series)
    times = sample_times(directory, stop, start, bitmap, end, variant)
    redis_after = bench.client.info("commandstats")
    cpu_after = bench.docker_cpu()
    errors = [int(row["uid"]) for row in samples if row["effective"] == "false" and int(row["start_us"]) >= 0]
    with bench.client.pipeline(transaction=False) as pipe:
        for uid in errors:
            pipe.getbit(bitmap_key(note, uid // 32768), uid % 32768)
        failed_but_written = sum(pipe.execute())
    result = {
        "round": label, "variant": variant, "target_qps": rate, "duration": seconds, "repeat": repeat, "note": note,
        **api_result, "bitmap": bitmap, "snapshot": snapshot, "snapshot_diff": snapshot - bitmap,
        "pending_hash": pending, "failed_but_written": failed_but_written,
        "final_lag": end - committed if committed is not None and variant == "A" else None,
        "kafka_topic_delta_excluding_warmup": end - before - warm["sendsSucceeded"],
        **{name: counters[name] for name in COUNTERS}, **times,
        "observer_errors": observer.errors,
        "peak_host_cpu_pct": max(float(row["host_cpu_pct"]) for row in read_csv(directory / "kafka.csv")),
        "container_cpu_ns": {k: v - cpu_before[k] for k, v in cpu_after.items()},
        "redis_commands": {k.removeprefix("cmdstat_"): v["calls"] - redis_before.get(k, {}).get("calls", 0)
                           for k, v in redis_after.items() if k.startswith("cmdstat_")},
    }
    result["write_chain_ok"] = (
        result["hashWrites"] == bitmap and (variant == "B" or (
            result["sendsStarted"] == result["sendsSucceeded"] == result["acknowledged"] == bitmap
            and result["final_lag"] == result["sendsFailed"] == 0
            and result["kafka_topic_delta_excluding_warmup"] == bitmap))
    )
    result["counts_ok"] = (
        result["write_chain_ok"] and api_result["effective"] == bitmap == snapshot and pending == 0
    )
    save(directory / "summary.json", result)
    save(directory / "flushes.json", counters["flushes"])
    print(f"{label}: sent {result['actual_qps']:.0f}/s, effective {result['effective_qps_in_window']:.0f}/s, "
          f"P99 {result['p99_ms']}ms, failed {result['failed_pct']}%, "
          f"Kafka lag {result['kafka_peak_lag']}, counter diff {result['snapshot_diff']}, "
          f"api_ok {result['api_ok']}, counts_ok {result['counts_ok']}", flush=True)
    return result


def write_results(output, results):
    fields = [key for key, value in results[0].items() if not isinstance(value, (dict, list))]
    with (output / "rounds.csv").open("w", encoding="utf-8-sig", newline="") as out:
        writer = csv.DictWriter(out, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(results)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--project", required=True)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--rates", type=int, nargs="+", default=[500, 1000, 2000, 4000])
    parser.add_argument("--seconds", type=int, default=30)
    parser.add_argument("--notes-start", type=int, default=710001)
    parser.add_argument("--order", choices=["AB", "BA"], default="AB")
    parser.add_argument("--variants", choices=["AB", "A", "B"], default="AB")
    parser.add_argument("--sequence", choices=["ABBA", "BA"], help="Run one round per letter in this order")
    parser.add_argument("--prepare-users", action="store_true",
                        help="Seed the isolated database and issue fresh test tokens before the run")
    args = parser.parse_args()
    if not args.project.startswith(PROJECT_PREFIX):
        parser.error(f"project name must start with {PROJECT_PREFIX}")
    if args.seconds < 1 or any(rate < 1 for rate in args.rates):
        parser.error("rates and seconds must be positive")
    args.results = args.results.resolve()
    args.jmeter_home = BASE.parent / "redis-counters/.tools/apache-jmeter-5.6.3"
    lib = args.jmeter_home / "lib"
    classes = WORK / "capacity-classes"
    classes.mkdir(exist_ok=True)
    subprocess.run([str(JAVA.with_name("javac.exe")), "-proc:none", "-cp", str(lib / "*"), "-d", str(classes),
                    str(BASE / "LikeRateDriver.java")], check=True)
    required_users = max(3500, max(args.rates) * args.seconds)
    if required_users >= 131072:
        parser.error("this fixture supports at most 131071 users across four bitmap shards")
    if not args.prepare_users:
        with JWT_FILE.open(encoding="ascii") as users:
            available = sum(1 for _ in users)
        if available < required_users:
            parser.error(f"need {required_users} unique test tokens, found {available}")
    bench = Benchmark(args)
    shutil.copyfile(BASE / "LikeRateDriver.java", bench.output / "LikeRateDriver.java")
    if not args.prepare_users:
        bench.tokens = test_tokens(3)
    bench.current_variant = None
    results = []
    settings = vars(args).copy()
    save(bench.output / "settings.json", {k: str(v) if isinstance(v, Path) else v for k, v in settings.items()})
    try:
        variants = list(args.sequence) if args.sequence else [variant for variant in args.order if variant in args.variants]
        for group, variant in enumerate(variants):
            if group == 0 and args.prepare_users:
                mode = {"A": "kafka", "B": "direct"}[variant]
                command(bench.compose + ["up", "-d", "--wait", "--wait-timeout", "150", "backend"],
                        env={**os.environ, "LIKE_BENCH_TRANSPORT": mode})
                bench.mode = mode
                prepare_accounts(required_users)
                bench.tokens = test_tokens(3)
            bench.switch(variant)
            bench.current_variant = variant
            if not results:
                bench.environment()
            for index, rate in enumerate(args.rates):
                repeat = 1 + sum(1 for row in results if row["variant"] == variant and row["target_qps"] == rate)
                note = args.notes_start + 2 * (index + len(args.rates) * group)
                result = run_trial(bench, os.pathsep.join((str(classes), str(lib / "*"))),
                                   variant, rate, args.seconds, repeat, note)
                results.append(result)
                write_results(bench.output, results)
    finally:
        if bench.kafka:
            bench.kafka.close()
        bench.client.close()


if __name__ == "__main__":
    main()
