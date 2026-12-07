"""Run the paired benchmark against an isolated Docker Compose project."""
import argparse
import csv
import hashlib
import json
import os
import platform
import shutil
import subprocess
import time
import urllib.request
from collections import Counter
from pathlib import Path

from fixtures import (BASE, WORK, HTTP, JWT_FILE, bitmap_key, like, metrics, prepare_accounts,
                      read_counter, redis_connection, set_initial, test_tokens)
from observe import KafkaOffsets, Observer, now_ms
from report import write_report

ROOT = BASE.parents[1]
COMPOSE_FILE = BASE / "compose.bench.yaml"
JAVA = Path(os.environ["JAVA_HOME"]) / "bin" / "java.exe"
TOKEN_COUNT = 20000
WARMUP = "rate(100/sec) random_arrivals(10 sec) rate(100/sec) pause(5 sec)"


def profiles(peak=500):
    return {
        "steady": ("rate(100/sec) random_arrivals(30 sec) rate(100/sec) pause(10 sec)",
                   0, 30, 100),
        "burst": (f"rate(100/sec) random_arrivals(15 sec) rate(100/sec) random_arrivals(1 sec) "
                  f"rate({peak}/sec) random_arrivals(10 sec) rate({peak}/sec) pause(10 sec)",
                  16, 10, peak),
    }


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def command(args, **kwargs):
    return subprocess.run(args, cwd=ROOT, check=True, text=True, encoding="utf-8", errors="replace",
                          **kwargs)


class Benchmark:
    def __init__(self, args):
        self.args = args
        self.compose = ["docker", "compose", "-p", args.project, "-f", str(COMPOSE_FILE)]
        self.output = args.results
        self.output.mkdir(parents=True, exist_ok=False)
        shutil.copyfile(BASE / "likes.jmx", self.output / "likes.jmx")
        shutil.copyfile(BASE / "pooled-request.groovy", self.output / "pooled-request.groovy")
        self.client = redis_connection()
        self.kafka = None
        self.mode = None
        self.active_jmeter = None
        self.tokens = []

    def switch(self, variant):
        mode = {"A": "kafka", "B": "direct"}[variant]
        if mode != self.mode:
            command(self.compose + ["up", "-d", "--wait", "--wait-timeout", "110", "backend"],
                    env={**os.environ, "LIKE_BENCH_TRANSPORT": mode})
            with urllib.request.urlopen(HTTP + "/actuator/health", timeout=5) as response:
                assert json.load(response)["status"] == "UP"
            self.mode = mode
        if self.kafka is None:
            self.kafka = KafkaOffsets()
        self.kafka.wait_assigned()
        if not self.tokens:
            prepare_accounts(TOKEN_COUNT)
            self.tokens = test_tokens(3)
        assert metrics(710060, self.tokens[0])["transport"] == mode

    def jmeter(self, stage, target, note, schedule, seed):
        cmd = [str(JAVA), "-Xms256m", "-Xmx512m", "-jar",
               "-Djdk.httpclient.disableRetryConnect=true", "-Djdk.httpclient.enableAllMethodRetry=false",
               str(self.args.jmeter_home / "bin" / "ApacheJMeter.jar"), "-n",
               "-t", str(BASE / "likes.jmx"), "-l", str(target / f"{stage}.jtl"),
               "-j", str(target / f"{stage}-jmeter.log"), f"-Jschedule={schedule}", f"-Jseed={seed}",
               f"-Jnote={note}", f"-JusersFile={JWT_FILE.as_posix()}",
               "-Jsample_variables=uid,changed,liked,scheduleStart", "-Jjmeterengine.force.system.exit=true",
               "-Ljmeter.threads.JMeterThread=WARN",
               "-Jhttpclient4.retrycount=0", "-Jjmeter.save.saveservice.timestamp_format=ms",
               "-Jjmeter.save.saveservice.response_data=false", "-Jjmeter.save.saveservice.requestHeaders=false",
               "-Jjmeter.save.saveservice.responseHeaders=false", "-Jsampleresult.timestamp.start=true"]
        with (target / f"{stage}-jmeter.txt").open("wb") as log:
            self.active_jmeter = subprocess.Popen(cmd, cwd=BASE, stdout=log, stderr=subprocess.STDOUT)
            try:
                status = self.active_jmeter.wait(timeout=100)
            finally:
                if self.active_jmeter.poll() is None:
                    self.active_jmeter.kill()
                    self.active_jmeter.wait()
                self.active_jmeter = None
        if status:
            raise RuntimeError(f"JMeter exited {status}, see {target}")
        with (target / f"{stage}.jtl").open(newline="", encoding="utf-8") as source:
            rows = list(csv.DictReader(source))
        if not rows or any(not row["uid"].isdigit() for row in rows):
            raise RuntimeError("Empty JTL or JMeter exhausted the unique-user pool")
        assert len({row["uid"] for row in rows}) == len(rows), "Duplicate simulated users"
        return rows

    def await_snapshot(self, note, expected, timeout=12):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            if read_counter(self.client, note, bitmap=True) == (expected, 0, expected):
                return
            time.sleep(0.2)
        raise RuntimeError(f"Note {note} expected {expected}, got {read_counter(self.client,note,bitmap=True)}")

    def smoke(self):
        for variant, note in (("A", 710057), ("B", 710058)):
            self.switch(variant)
            set_initial(self.client, note)
            before, _ = self.kafka.offsets()
            actions = [like(note, token) for token in self.tokens]
            actions.append(like(note, self.tokens[0]))
            assert actions == [{"changed": True, "liked": True}] * 3 + [{"changed": False, "liked": True}]
            self.await_snapshot(note, 3)
            assert like(note, self.tokens[0], "unlike") == {"changed": True, "liked": False}
            self.await_snapshot(note, 2)
            end, committed = self.kafka.offsets()
            counters = metrics(note, self.tokens[0])
            assert counters["hashWrites"] == 4
            if variant == "A":
                assert end - before == counters["sendsSucceeded"] == counters["acknowledged"] == 4
                assert committed == end
            else:
                assert end == before and counters["sendsStarted"] == 0
            print(f"Smoke {variant}: duplicate, decrement, exact Redis value and Kafka offset verified", flush=True)
            save(self.output / f"smoke-{variant}.json", {"offset_start": before, "offset_end": end,
                 "offset_committed": committed, "bitmap": 2, "snapshot": 2, "metrics": counters})
        note = 710059
        set_initial(self.client, note)
        small = self.jmeter("smoke", self.output, note,
                            "rate(10/sec) random_arrivals(2 sec) rate(10/sec) pause(3 sec)", 100)
        assert all(is_effective(row) for row in small)
        self.await_snapshot(note, len(small))
        print(f"Smoke JMeter: {len(small)} valid HTTP requests and matching Redis counters", flush=True)

    def round(self, variant, scenario, pair, note):
        self.switch(variant)
        target = self.output / f"{scenario}-{pair}-{variant}"
        target.mkdir()
        profile, window_begin, window_duration, rate = profiles(self.args.peak)[scenario]
        configured_duration = 30 if scenario == "steady" else 26
        warmup_note = note + 1
        set_initial(self.client, warmup_note)
        warm = self.jmeter("warmup", target, warmup_note, WARMUP, 57431 + pair)
        warmup_ok = all(is_effective(row) for row in warm)
        warmup_value = read_counter(self.client, warmup_note, bitmap=True)
        if not warmup_ok or warmup_value[1] != 0 or warmup_value[2] != len(warm):
            raise RuntimeError(f"Invalid warmup for {target}: {warmup_value}")
        if warmup_value[0] != len(warm):
            print(f"{target.name}: warmup counted {warmup_value[0]}/{len(warm)} in the snapshot",
                  flush=True)
        set_initial(self.client, note)
        self.verify_metrics_initial(note)
        before, committed_before = self.kafka.offsets()
        cpu_before = self.docker_cpu()
        observer = Observer([note], target, self.kafka,
                            lambda: self.active_jmeter.pid if self.active_jmeter else None)
        try:
            rows = self.jmeter("formal", target, note, profile, 34173 + pair)
            start = int(rows[0]["scheduleStart"])
            stop = max(int(row["timeStamp"]) for row in rows)
            last_response = max(int(row["timeStamp"]) + int(row["elapsed"]) for row in rows)
            until = stop + 60_000
            while True:
                snapshot, pending, bitmap = read_counter(self.client, note, bitmap=True)
                if snapshot == bitmap and pending == 0:
                    break
                if now_ms() >= until:
                    break
                time.sleep(0.25)
            time.sleep(0.8)
        finally:
            observer.close()
        end, committed = self.kafka.offsets()
        counters = metrics(note, self.tokens[0])
        cpu_after = self.docker_cpu()
        snapshot, pending, bitmap = read_counter(self.client, note, bitmap=True)
        window = rows if scenario == "steady" else [row for row in rows if window_begin * 1000 <= int(row["timeStamp"]) - start
                  < (window_begin + window_duration) * 1000]
        latencies = [int(row["elapsed"]) for row in window if row["success"] == "true"]
        effective = sum(map(is_effective, rows))
        valid_uids = {int(row["uid"]) for row in rows if not is_effective(row)}
        failed_but_written = sum(self.client.getbit(bitmap_key(note, uid // 32768), uid % 32768)
                                 for uid in valid_uids)
        redis_rows = read_csv(target / "redis.csv")
        kafka_rows = read_csv(target / "kafka.csv")
        first_bucket = min(0, min((int(row["timeStamp"]) - start) // 1000 for row in rows))
        last_bucket = max((int(row["timeStamp"]) - start) // 1000 for row in rows)
        per_second = [{"sec": second,
                       "started": sum(1 for row in rows if (int(row["timeStamp"]) - start) // 1000 == second),
                       "completed": sum(1 for row in rows
                                        if (int(row["timeStamp"]) + int(row["elapsed"]) - start) // 1000 == second),
                       "in_flight_at_end": sum(1 for row in rows if int(row["timeStamp"]) <
                                               start + 1000 * (second + 1) <
                                               int(row["timeStamp"]) + int(row["elapsed"]))}
                      for second in range(first_bucket, max(last_bucket + 1, configured_duration + 10))]
        with (target / "rate.csv").open("w", newline="", encoding="utf-8") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(per_second[0]))
            writer.writeheader()
            writer.writerows(per_second)
        times = find_times(redis_rows, kafka_rows, stop, last_response, bitmap, end, variant)
        phase = next((phase for phase in reversed(counters["flushes"]) if phase["startMs"] <= stop), None)
        result = {
            "scenario": scenario, "variant": variant, "pair": pair, "note": note,
            "schedule": profile, "seed": 34173 + pair, "target_rps": rate, "start_ms": start,
            "stop_ms": stop, "last_response_ms": last_response, "arrivals": len(rows),
            "window_arrivals": len(window), "actual_rps": round(len(window) / window_duration, 2),
            "effective_rps": round(sum(map(is_effective, window)) / window_duration, 2),
            "http_200": sum(row["responseCode"] == "200" for row in rows),
            "errors": sum(row["success"] != "true" for row in rows),
            "window_errors": sum(row["success"] != "true" for row in window),
            "error_codes": dict(Counter(row["responseCode"] for row in rows if row["success"] != "true")),
            "timeouts": sum("timeout" in row["responseCode"].lower()
                            or "timed out" in row["responseMessage"].lower() for row in rows),
            "p50_ms": percentile(latencies, 0.5), "p95_ms": percentile(latencies, 0.95),
            "p99_ms": percentile(latencies, 0.99),
            "warmup_effective": sum(map(is_effective, warm)), "warmup_snapshot": warmup_value[0],
            "warmup_bitmap": warmup_value[2], "effective": effective, "bitmap": bitmap,
            "snapshot": snapshot, "pending_hash": pending, "snapshot_diff": snapshot - bitmap,
            "failed_but_written": failed_but_written, "kafka_start": before, "kafka_end": end,
            "kafka_committed_start": committed_before, "kafka_committed_end": committed,
            "kafka_lag_peak": max([int(r["lag"]) for r in kafka_rows if r["lag"]] or [0]),
            "flush_phase_ms": stop - phase["startMs"] if phase else None,
            "host_cpu_peak": max([float(r["host_cpu_pct"]) for r in kafka_rows] or [0]),
            "jmeter_cpu_peak_one_core_pct": max([float(r["jmeter_cpu_pct"]) for r in kafka_rows
                                                 if r["jmeter_cpu_pct"]] or [0]),
            "container_cpu_before_ns": cpu_before, "container_cpu_after_ns": cpu_after,
            "observer_errors": observer.errors, **times,
            **{key: value for key, value in counters.items() if key not in ("flushes", "serverTimeMs")},
        }
        result["correct"] = (effective == bitmap == snapshot and pending == 0 and
                             result["hashWrites"] == effective)
        result["transport_correct"] = (
            end - before == effective == result["sendsSucceeded"] == result["acknowledged"]
            and committed == end and result["sendsFailed"] == 0 and result["sendsStarted"] == effective
            if variant == "A" else end == before and result["sendsStarted"] == 0)
        result["client_connection_errors"] = sum(count for code, count in result["error_codes"].items()
                                                 if "bindexception" in code.lower())
        save(target / "summary.json", result)
        save(target / "flushes.json", counters["flushes"])
        print(f"{target.name}: {result['actual_rps']} req/s, P95/P99 {result['p95_ms']}/{result['p99_ms']} ms, "
              f"correct={result['correct']}, snapshot lag={result['snapshot_lag_ms']} ms", flush=True)
        return result

    def verify_metrics_initial(self, note):
        current = metrics(note, self.tokens[0])
        for field in ("hashWrites", "snapshotWrites", "sendsStarted", "sendsSucceeded", "sendsFailed", "acknowledged"):
            if current[field] != 0:
                raise RuntimeError(f"Test note {note} has stale in-process metrics")

    def docker_cpu(self):
        script = "for f in /sys/fs/cgroup/cpu.stat /sys/fs/cgroup/cpuacct/cpuacct.usage; do if test -f $f; then cat $f; break; fi; done"
        out = {}
        for name in ("backend", "redis", "kafka"):
            result = command(self.compose + ["exec", "-T", name, "sh", "-c", script],
                             capture_output=True).stdout
            for line in result.splitlines():
                if line.startswith("usage_usec "):
                    out[name] = int(line.split()[1]) * 1000
                elif line.isdigit():
                    out[name] = int(line)
        return out

    def environment(self):
        save(self.output / "environment.json", {
            "source_head": command(["git", "rev-parse", "HEAD"], capture_output=True).stdout.strip(),
            "jar_sha256": file_hash(WORK / "app.jar"),
            "redis": {**self.client.config_get("appendonly", "appendfsync"),
                      "version": self.client.info("server")["redis_version"]},
            "docker": command(["docker", "info", "--format", "{{.ServerVersion}} {{.NCPU}} {{.MemTotal}}"],
                              capture_output=True).stdout.strip(),
            "images": command(self.compose + ["images", "--format", "json"], capture_output=True).stdout.strip(),
            "host": platform.platform(), "logical_cpu": os.cpu_count(), "java": str(JAVA),
            "kafka": "3.9.1, counter-events has 1 partition and 1 replica",
            "jmeter_home": str(self.args.jmeter_home), "compose_project": self.args.project,
        })
        shutil.copyfile(WORK / "source-sha256.txt", self.output / "source-sha256.txt")


def file_hash(path):
    digest = hashlib.sha256()
    with path.open("rb") as file:
        while block := file.read(1024 * 1024):
            digest.update(block)
    return digest.hexdigest()


def is_effective(row):
    return (row["success"], row["responseCode"], row["changed"], row["liked"]) == ("true", "200", "true", "true")


def percentile(values, proportion):
    if not values:
        return None
    from math import ceil
    return sorted(values)[ceil(len(values) * proportion) - 1]


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


def find_times(redis_rows, kafka_rows, stop, last_response, bitmap, end, variant):
    samples = [(int(row["sample_ms"]), int(row["snapshot"]), int(row["hash"])) for row in redis_rows]
    stable_snapshot = next(
        (timestamp for i, (timestamp, value, _) in enumerate(samples[:-2]) if value == bitmap
         and all(v == bitmap for _, v, _ in samples[i + 1:i + 3]) and samples[i + 2][0] >= stop),
        None)
    lag_zero = next((int(row["sample_ms"]) for row in kafka_rows if row["committed"]
                     and int(row["committed"]) == end and int(row["sample_ms"]) >= stop), None)
    ready = last_response
    if variant == "A":
        ready = max(last_response, lag_zero) if lag_zero is not None else None
    drained = next((t for t, value, pending in samples if ready is not None and t >= ready
                    and value == bitmap and pending == 0), None)
    return {"snapshot_lag_ms": max(0, stable_snapshot - stop) if stable_snapshot is not None else None,
            "kafka_zero_after_stop_ms": lag_zero - stop if lag_zero is not None and variant == "A" else None,
            "drained_after_stop_ms": drained - stop if drained is not None else None}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--phase", choices=["smoke", "full", "burst", "extra"], required=True)
    parser.add_argument("--jmeter-home", type=Path, required=True)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--project", required=True)
    parser.add_argument("--peak", type=int, default=500, choices=[500, 1000])
    parser.add_argument("--note-start", type=int, default=710001)
    args = parser.parse_args()
    args.results = args.results.resolve()
    args.jmeter_home = args.jmeter_home.resolve()
    benchmark = Benchmark(args)
    try:
        benchmark.switch("A")
        benchmark.environment()
        if args.phase == "smoke":
            benchmark.smoke()
            return
        scenarios = ("steady", "burst") if args.phase == "full" else ("burst",)
        rows = []
        for scenario in scenarios:
            for pair, order in enumerate(("AB", "BA", "AB"), 1):
                for variant in order:
                    rows.append(benchmark.round(variant, scenario, pair, args.note_start + 2 * len(rows)))
                write_report(benchmark.output, rows)
    finally:
        if benchmark.kafka:
            benchmark.kafka.close()


if __name__ == "__main__":
    main()
