"""Recompute comparison windows using the saved Open Model schedule clock."""
import csv
import json
import math
import sys
from datetime import datetime
from pathlib import Path

from report import write_report


def read_csv(path):
    with path.open(newline="", encoding="utf-8") as source:
        return list(csv.DictReader(source))


def is_effective(row):
    return (row["success"], row["responseCode"], row["changed"], row["liked"]) == ("true", "200", "true", "true")


def percentile(values, fraction):
    return sorted(values)[math.ceil(len(values) * fraction) - 1] if values else None


def save(path, result):
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


def schedule_start(path, rows):
    log = path / "formal-jmeter.log"
    ended = next(line for line in log.read_text(encoding="utf-8").splitlines()
                 if "will shutdown the thread pool" in line)
    end = int(datetime.strptime(ended[:23], "%Y-%m-%d %H:%M:%S,%f").timestamp() * 1000)
    # A setUp Thread Group consumes part of the Open Model's common test clock.
    # The end of the explicit pause is the shared epoch plus the full schedule.
    expected = 40000 if path.name.startswith("steady") else 36000
    marker = int(rows[0]["scheduleStart"])
    inferred = end - expected
    if abs(inferred - marker) < 150:
        return marker, "JMeter Open Model clock"
    return inferred, "Open Model end of pause minus schedule duration"


def main(folder):
    rows = []
    for path in sorted(folder.glob("*/summary.json")):
        result = json.loads(path.read_text(encoding="utf-8"))
        samples = read_csv(path.with_name("formal.jtl"))
        start, clock = schedule_start(path.parent, samples)
        if result["scenario"] == "steady":
            start_window, length = 0, 30
        else:
            start_window, length = 16, 10
        window = samples if result["scenario"] == "steady" else [r for r in samples if start_window * 1000 <= int(r["timeStamp"]) - start
                  < (start_window + length) * 1000]
        latency = [int(r["elapsed"]) for r in window if r["success"] == "true"]
        result["start_ms"] = start
        result["schedule_clock"] = clock
        result["window_arrivals"] = len(window)
        result["actual_rps"] = round(len(window) / length, 2)
        result["effective_rps"] = round(sum(map(is_effective, window)) / length, 2)
        result["window_errors"] = sum(r["success"] != "true" for r in window)
        result.update({name: percentile(latency, q)
                       for name, q in (("p50_ms", .5), ("p95_ms", .95), ("p99_ms", .99))})
        first_bucket = min(0, min((int(r["timeStamp"]) - start) // 1000 for r in samples))
        last_bucket = max((int(r["timeStamp"]) - start) // 1000 for r in samples)
        with path.with_name("rate.csv").open("w", newline="", encoding="utf-8") as out:
            writer = csv.writer(out)
            writer.writerow(["sec", "started", "completed", "in_flight_at_end"])
            for sec in range(first_bucket, max(last_bucket + 1, start_window + length + 10)):
                begin, end = start + sec * 1000, start + (sec + 1) * 1000
                started = completed = inflight = 0
                for r in samples:
                    t = int(r["timeStamp"])
                    end_t = t + int(r["elapsed"])
                    started += begin <= t < end
                    completed += begin <= end_t < end
                    inflight += t < end < end_t
                writer.writerow([sec, started, completed, inflight])
        save(path, result)
        rows.append(result)
    rows.sort(key=lambda r: (r["scenario"] != "steady", r["pair"],
                             r["variant"] == ("A" if r["pair"] == 2 else "B")))
    write_report(folder, rows)
    print(f"Recomputed the metric windows in {len(rows)} rounds")


if __name__ == "__main__":
    main(Path(sys.argv[1]))
