"""Run the two public Feed scenarios on the isolated Compose project."""

import argparse
import csv
import json
import math
import os
import random
import subprocess
import time
import urllib.request
from collections import Counter
from pathlib import Path


HERE = Path(__file__).resolve().parent
COMPOSE = HERE.parent / "kafka-like-counters" / "compose.bench.yaml"
JMETER = HERE.parent / "redis-counters" / ".tools" / "apache-jmeter-5.6.3"
WARM_SECONDS = 30
FORMAL_SECONDS = 60
HIGHEST_ID = 910000000000005000
BASE = "http://127.0.0.1:18089"


def compose(project, *args, capture=False, env=None):
    command = ["docker", "compose", "-f", str(COMPOSE), "-f", str(HERE / "compose.override.yaml"),
               "-p", project, *args]
    return subprocess.run(command, cwd=HERE, text=True, check=True, env=env,
                          capture_output=capture).stdout


def fetch(page, variant=None):
    with urllib.request.urlopen(f"{BASE}/api/v1/knowposts/feed?page={page}&size=20", timeout=5) as response:
        if variant is not None and response.headers.get("X-Feed-Bench-Variant") != variant:
            raise RuntimeError(f"Expected Feed variant {variant}. Rebuild the diagnostic benchmark JAR.")
        return response.headers["X-Feed-Bench-Source"], json.load(response)


def expected_ids(page):
    first = HIGHEST_ID - (page - 1) * 20
    return [str(first - i) for i in range(20)]


def verify_original_order(results):
    source, body = fetch(1)
    if source != "db" or [item["id"] for item in body["items"]] != expected_ids(1):
        raise RuntimeError("Expected a fresh MySQL result from the original ordering smoke test")
    time.sleep(16)
    redis_source, cached = fetch(1)
    original = {
        "before": {"source": source, "ids": [item["id"] for item in body["items"]]},
        "after": {"source": redis_source, "ids": [item["id"] for item in cached["items"]]},
    }
    (results / "original-order-smoke.json").write_text(json.dumps(original, indent=2), encoding="utf-8")
    if redis_source != "redis" or original["after"]["ids"] != list(reversed(expected_ids(1))):
        raise RuntimeError("Expected the unchanged Redis LPUSH path to reverse the page IDs")
    print("Smoke: original Redis hit reverses the page. Formal build preserves ID order.", flush=True)


def start_backend(project, mode):
    compose(project, "stop", "backend", capture=True)
    keys = compose(project, "exec", "-T", "redis", "redis-cli", "--scan", "--pattern", "feed:*",
                   capture=True).splitlines()
    for index in range(0, len(keys), 200):
        compose(project, "exec", "-T", "redis", "redis-cli", "UNLINK", *keys[index:index + 200],
                capture=True)
    env = {**os.environ, "FEED_BENCH_BYPASS": str(mode == "mysql").lower(),
           "FEED_BENCH_LOCAL_ONLY": str(mode == "local").lower(),
           "FEED_BENCH_REDIS_ONLY": str(mode == "redis").lower(),
           "FEED_BENCH_PRESERVE_ORDER": "true"}
    compose(project, "up", "-d", "--no-deps", "--wait", "--wait-timeout", "90", "backend", env=env)


def probe(mode, variant=None):
    cold_source, first = fetch(1, variant)
    source, second = fetch(1, variant)
    expected_source = {"mysql": "db", "redis": "redis"}.get(mode, "local")
    if cold_source != "db" or first != second or source != expected_source or [item["id"] for item in first["items"]] != expected_ids(1):
        raise RuntimeError(f"Invalid initial response in {mode}: returned source {source}")
    return first


def summarize(jtl, mode, rate):
    with jtl.open(newline="", encoding="utf-8") as source:
        rows = list(csv.DictReader(source))
    if not rows:
        raise RuntimeError(f"No JMeter samples in {jtl}")
    start = int(rows[0]["scheduleStart"]) + WARM_SECONDS * 1000
    window = [r for r in rows if 0 <= int(r["timeStamp"]) - start < FORMAL_SECONDS * 1000]
    successes = [r for r in window if r["success"] == "true"]
    errors = Counter(f'{r["responseCode"]} {r["responseMessage"]}' for r in window if r["success"] == "false")
    sources = Counter(r["feedSource"] for r in successes)
    latencies = sorted(int(r["elapsed"]) for r in successes)
    if not window or not latencies:
        raise RuntimeError(f"No valid samples in {jtl}; errors: {errors}")
    if mode == "mysql" and sources != {"db": len(successes)}:
        raise RuntimeError("The control scenario did not query MySQL on every successful request")
    if mode == "cache" and (not sources.get("local") or not sources.get("redis")):
        raise RuntimeError("The cached scenario did not exercise both cache levels")
    if any("Unexpected page" in error or "Invalid Feed JSON" in error for error in errors):
        raise RuntimeError(f"Invalid business response in {mode}: {errors}")
    return {
        "mode": mode,
        "target_rps": rate,
        "warmup_seconds": WARM_SECONDS,
        "formal_seconds": FORMAL_SECONDS,
        "requests": len(window),
        "successes": len(successes),
        "offered_qps": len(window) / FORMAL_SECONDS,
        "successful_qps": len(successes) / FORMAL_SECONDS,
        "error_pct": (len(window) - len(successes)) / len(window) * 100,
        "p50_ms": latencies[math.ceil(len(latencies) * 0.50) - 1],
        "p95_ms": latencies[math.ceil(len(latencies) * 0.95) - 1],
        "p99_ms": latencies[math.ceil(len(latencies) * 0.99) - 1],
        "db_pct_among_successes": sources["db"] / len(successes) * 100,
        "sources": dict(sources),
        "errors": dict(errors),
        "pages": dict(Counter(r["page"] for r in window)),
    }


def mysql_stats(project):
    return compose(
        project, "exec", "-T", "mysql", "sh", "-c",
        '''MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -B -e "
        SELECT SUM(COUNT_STAR) AS queries, SUM(SUM_TIMER_WAIT) AS total_ps,
               MAX(MAX_TIMER_WAIT) AS max_ps
        FROM performance_schema.events_statements_summary_by_digest
        WHERE SCHEMA_NAME='zhiguang' AND DIGEST_TEXT LIKE '%know_posts%publish_time%LIMIT%'"
        ''', capture=True,
    )


def run_case(project, target, mode, rate, seed, observe=False):
    target.mkdir()
    pages_file = target / "pages.csv"
    rng = random.Random(seed)
    with pages_file.open("w", encoding="ascii") as pages:
        for _ in range(1000):
            block = [1] * 36 + list(range(2, 11))
            rng.shuffle(block)
            pages.writelines(f"{p}\n" for p in block)

    start_backend(project, mode)
    probe(mode)
    jtl = target / "samples.jtl"
    log = target / "jmeter.log"
    span = WARM_SECONDS + FORMAL_SECONDS + 5
    schedule = f"rate({rate}/sec) random_arrivals({span} sec) rate({rate}/sec) pause(6 sec)"
    command = ["java", "-Xms256m", "-Xmx512m", "-jar", str(JMETER / "bin" / "ApacheJMeter.jar"),
               "-n", "-t", str(HERE / "feed.jmx"), "-l", str(jtl), "-j", str(log),
               f"-JpagesFile={pages_file}", f"-Jschedule={schedule}", f"-Jseed={seed}",
               "-Jsample_variables=page,feedSource,scheduleStart",
               "-Jjmeter.save.saveservice.timestamp_format=ms", "-Jsampleresult.timestamp.start=true",
               "-Jjmeterengine.force.system.exit=true", "-Ljmeter.threads.JMeterThread=WARN"]
    if observe:
        containers = compose(project, "ps", "--status", "running", "--format", "{{.Name}}",
                             capture=True).splitlines()
        (target / "mysql-before.tsv").write_text(mysql_stats(project), encoding="utf-8")
        with (target / "container-stats.jsonl").open("w", encoding="utf-8") as collection:
            sampler = subprocess.Popen(["docker", "stats", "--format", "{{json .}}", *containers],
                                       stdout=collection, stderr=subprocess.PIPE)
            try:
                with (target / "jmeter.txt").open("w", encoding="utf-8") as output:
                    subprocess.run(command, cwd=HERE, stdout=output, stderr=subprocess.STDOUT, check=True)
            finally:
                sampler.terminate()
                sampler.communicate(timeout=5)
        (target / "mysql-after.tsv").write_text(mysql_stats(project), encoding="utf-8")
    else:
        with (target / "jmeter.txt").open("w", encoding="utf-8") as output:
            subprocess.run(command, cwd=HERE, stdout=output, stderr=subprocess.STDOUT, check=True)
    metrics = summarize(jtl, mode, rate)
    (target / "summary.json").write_text(json.dumps(metrics, indent=2), encoding="utf-8")
    print(target.name, json.dumps(metrics), flush=True)
    return metrics


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--results", type=Path, required=True)
    parser.add_argument("--rate", type=int, default=200)
    parser.add_argument("--original-smoke", action="store_true")
    parser.add_argument("--diagnostic", action="store_true", help="Rerun the second pair with container metrics")
    args = parser.parse_args()
    if not args.project.startswith("zhiguang-feed-bench-"):
        parser.error("Choose an isolated project name beginning with zhiguang-feed-bench-.")
    if args.rate < 1:
        parser.error("Request rate must be positive.")
    results = args.results.resolve()
    results.mkdir(parents=True)
    try:
        if args.original_smoke:
            verify_original_order(results)
        all_runs = {}
        second_pair = (("2-B", "cache", 9202), ("2-A", "mysql", 9202))
        cases = second_pair if args.diagnostic else (("1-A", "mysql", 9201), ("1-B", "cache", 9201), *second_pair)
        for label, mode, seed in cases:
            all_runs[label] = run_case(args.project, results / label, mode, args.rate, seed, args.diagnostic)
        (results / "summary.json").write_text(json.dumps(all_runs, indent=2), encoding="utf-8")
    finally:
        compose(args.project, "stop")


if __name__ == "__main__":
    main()
