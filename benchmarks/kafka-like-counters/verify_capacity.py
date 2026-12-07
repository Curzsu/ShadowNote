"""Check capacity summaries against the raw fixed-arrival samples and observations."""
import csv
import json
import math
import sys
from collections import Counter
from pathlib import Path


def verify(directory):
    summaries = list(directory.glob("*/summary.json"))
    with (directory / "rounds.csv").open(encoding="utf-8-sig", newline="") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == len(summaries)
    keys = {row["round"] for row in rows}
    assert len(keys) == len(rows) and keys == {p.parent.name for p in summaries}
    results = []
    for path in summaries:
        summary = json.loads(path.read_text(encoding="utf-8"))
        target = path.parent
        with (target / "samples.csv").open(encoding="utf-8", newline="") as f:
            samples = list(csv.DictReader(f))
        limit = 1_000_000 * summary["duration"]
        attempted = [r for r in samples if int(r["start_us"]) >= 0]
        successful = [r for r in attempted if r["effective"] == "true"]
        latencies = sorted((int(r["end_us"]) - int(r["start_us"])) / 1000
                           for r in successful if int(r["start_us"]) < limit)
        assert len(samples) == len({r["uid"] for r in samples}) == summary["planned"]
        assert len(attempted) == summary["submitted"]
        assert len(successful) == summary["effective"] and all(r["http_status"] == "200" for r in successful)
        assert sum(int(r["start_us"]) < limit for r in attempted) == summary["in_window"]
        if latencies:
            assert round(latencies[math.ceil(len(latencies) * .99) - 1], 3) == summary["p99_ms"]
        outcomes = Counter(r["outcome"] for r in samples if r["effective"] == "false")
        assert dict(outcomes) == summary["error_codes"]
        assert summary["bitmap"] + summary["snapshot_diff"] == summary["snapshot"]
        assert summary["effective"] + summary["failed_but_written"] == summary["bitmap"]
        assert not summary["observer_errors"]
        assert (target / "redis.csv").stat().st_size > 40
        assert (target / "kafka.csv").stat().st_size > 70
        if summary["variant"] == "B":
            assert summary["kafka_topic_delta_excluding_warmup"] == summary["sendsStarted"] == 0
        results.append(summary)
    print(f"{directory.name}: {len(results)} rounds, {sum(r['planned'] for r in results):,} slots, "
          f"{sum(r['effective'] for r in results):,} effective requests; "
          f"{sum(not r['counts_ok'] for r in results)} counter reconciliation failures")
    return results


if __name__ == "__main__":
    for argument in sys.argv[1:]:
        verify(Path(argument))
