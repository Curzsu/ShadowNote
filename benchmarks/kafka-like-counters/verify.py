"""Independently verify the saved round summaries against raw JMeter and Redis data."""
import argparse
import csv
import json
from pathlib import Path


def read_csv(path):
    with path.open(newline="", encoding="utf-8-sig") as f:
        return list(csv.DictReader(f))


def verify(folder, expected):
    rows = read_csv(folder / "rounds.csv")
    assert len(rows) == expected, f"expected {expected} rounds, have {len(rows)}"
    seen = set()
    requests = 0
    mismatches = []
    for row in rows:
        name = f"{row['scenario']}-{row['pair']}-{row['variant']}"
        assert name not in seen
        seen.add(name)
        path = folder / name
        summary = json.loads((path / "summary.json").read_text(encoding="utf-8"))
        jtl = read_csv(path / "formal.jtl")
        assert len(jtl) == summary["arrivals"] == int(row["arrivals"])
        requests += len(jtl)
        ids = {j["uid"] for j in jtl}
        assert len(ids) == len(jtl) and all(uid.isdigit() for uid in ids)
        assert not {"token", "Authorization", "responseData"}.intersection(jtl[0])
        effective = sum(j["responseCode"] == "200" and j["success"] == "true"
                        and j["changed"] == j["liked"] == "true" for j in jtl)
        assert effective == summary["effective"]
        assert max(int(j["timeStamp"]) for j in jtl) == summary["stop_ms"]
        assert sum(int(j["started"]) for j in read_csv(path / "rate.csv")) == len(jtl)
        redis = read_csv(path / "redis.csv")
        kafka = read_csv(path / "kafka.csv")
        assert redis and kafka and not summary["observer_errors"]
        assert max(int(k["end"]) for k in kafka) <= summary["kafka_end"]
        assert len(json.loads((path / "flushes.json").read_text())) > 0
        if summary["snapshot"] != effective or summary["bitmap"] != effective:
            mismatches.append(name)
    print(f"Verified {len(rows)} rounds, {requests:,} JMeter requests, "
          f"counter mismatches in {len(mismatches)} rounds: {', '.join(mismatches) or 'none'}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("results", type=Path)
    parser.add_argument("--rounds", type=int, default=12)
    args = parser.parse_args()
    verify(args.results, args.rounds)
