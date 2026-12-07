"""Exercise the optimized Feed against the existing disposable benchmark fixtures."""

import argparse
import os
import struct
import time
from contextlib import contextmanager

from diagnose import Redis
from run import compose, fetch, probe, start_backend


@contextmanager
def preserve_strings(redis, keys):
    values = redis.mget(keys)
    try:
        yield
    finally:
        with redis.pipeline() as restore:
            for key, value in zip(keys, values):
                if value is None:
                    restore.delete(key)
                else:
                    restore.set(key, value)
            restore.execute()


def check(project, redis):
    start_backend(project, "redis")
    items = probe("redis", "optimized")["items"]
    hit, missing, malformed = (item["id"] for item in items[:3])
    count_keys = [f"cnt:v1:knowpost:{note}" for note in (hit, missing, malformed)]
    bitmap_keys = [f"bm:like:knowpost:{note}:0" for note in (missing, malformed)]
    item = f"feed:item:{hit}"

    with preserve_strings(redis, count_keys + bitmap_keys):
        redis.set(count_keys[0], struct.pack(">iiiii", 0, 200, 255, 0, 0))
        redis.delete(count_keys[1])
        redis.set(count_keys[2], b"malformed")
        for key in bitmap_keys:
            redis.set(key, b"\xc0")
        redis.expire(item, 8)
        ttl_calls = redis.info("commandstats").get("cmdstat_ttl", {}).get("calls", 0)

        source, body = fetch(1)
        assert source == "redis"
        assert (body["items"][0]["likeCount"], body["items"][0]["favoriteCount"]) == (200, 255)
        assert body["items"][1]["likeCount"] >= 2 and body["items"][2]["likeCount"] >= 2
        assert all(len(redis.get(key) or b"") == 20 for key in count_keys), "Fallback did not rebuild SDS"
        assert 0 < redis.pttl(item) <= 8000, "A cold item was renewed on the request thread"

        for _ in range(55):
            assert fetch(1)[0] == "redis"
        deadline = time.monotonic() + 4
        while redis.pttl(item) <= 8000 and time.monotonic() < deadline:
            time.sleep(.05)
        assert redis.pttl(item) > 8000, "The background worker did not renew a hot item"
        assert redis.info("commandstats").get("cmdstat_ttl", {}).get("calls", 0) == ttl_calls, (
            "The Feed issued synchronous Redis TTL calls"
        )
    print("Verified binary counts, missing/malformed SDS fallback and asynchronous hot-item renewal.")

    start_backend(project, "cache")
    probe("cache", "optimized")
    print("Verified the two-level Feed cold and Caffeine-hit paths.")

    os.environ["FEED_BENCH_OPTIMIZED"] = "false"
    start_backend(project, "cache")
    probe("cache", "baseline")
    print("Verified switching the same benchmark JAR back to baseline.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    args = parser.parse_args()
    if not args.project.startswith("zhiguang-feed-bench-"):
        parser.error("Use an isolated Feed benchmark project with the fixtures already installed.")
    os.environ.update(FEED_BENCH_CPUSET="0-3", FEED_BENCH_DIAGNOSTICS="true",
                      FEED_BENCH_OPTIMIZED="true", FEED_BENCH_SKIP_ITEM_RENEWAL="false")
    try:
        compose(args.project, "up", "-d", "--wait", "mysql", "redis", "kafka", "elasticsearch")
        with Redis(host="127.0.0.1", port=16389, socket_connect_timeout=2, socket_timeout=2) as redis:
            check(args.project, redis)
    finally:
        compose(args.project, "stop")


if __name__ == "__main__":
    main()
