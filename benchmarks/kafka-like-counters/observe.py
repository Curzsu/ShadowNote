"""Read-only Redis and Kafka observations on the load generator's clock."""
import csv
import threading
import time

from fixtures import read_counter, redis_connection
from kafka import KafkaAdminClient, KafkaConsumer, TopicPartition
import psutil

KAFKA = "127.0.0.1:19089"
PARTITION = TopicPartition("counter-events", 0)
GROUP = "counter-agg"


def now_ms():
    return time.time_ns() // 1_000_000


class KafkaOffsets:
    def __init__(self):
        settings = {"bootstrap_servers": KAFKA, "request_timeout_ms": 5000,
                    "api_version": (3, 9, 1)}
        self.consumer = KafkaConsumer(group_id=None, **settings)
        self.admin = KafkaAdminClient(**settings)

    def offsets(self):
        end = self.consumer.end_offsets([PARTITION])[PARTITION]
        result = self.admin.list_consumer_group_offsets(GROUP, partitions=[PARTITION])
        row = result.get(PARTITION)
        committed = row.offset if row and row.offset >= 0 else None
        return end, committed

    def wait_assigned(self):
        for _ in range(60):
            groups = self.admin.describe_consumer_groups([GROUP])
            for group in groups:
                if group.state == "Stable" and any(
                        ("counter-events", [0]) in member.member_assignment.assignment
                        for member in group.members):
                    return
            time.sleep(0.5)
        raise RuntimeError("counter-agg is not assigned to counter-events partition 0")

    def close(self):
        self.consumer.close()
        self.admin.close()


class Observer:
    def __init__(self, notes, output, kafka, jmeter_pid):
        self.notes = notes
        self.output = output
        self.kafka = kafka
        self.jmeter_pid = jmeter_pid
        self.stop = threading.Event()
        self.errors = []
        self.workers = [
            threading.Thread(target=self.capture, args=("redis", 0.25, self.redis_rows)),
            threading.Thread(target=self.capture, args=("kafka", 1, self.kafka_rows)),
        ]
        for worker in self.workers:
            worker.start()

    def capture(self, name, interval, get_rows):
        try:
            with (self.output / (name + ".csv")).open("w", newline="", encoding="utf-8") as target:
                get_rows(csv.writer(target), interval)
        except Exception as exc:
            self.errors.append(f"{name}: {exc}")

    def redis_rows(self, writer, interval):
        with redis_connection() as client:
            writer.writerow(["sample_ms", "note", "snapshot", "hash"])
            while not self.stop.is_set():
                started = time.monotonic()
                for note in self.notes:
                    value, pending, _ = read_counter(client, note)
                    writer.writerow([now_ms(), note, value, pending])
                self.stop.wait(max(0, interval - (time.monotonic() - started)))

    def kafka_rows(self, writer, interval):
        writer.writerow(["sample_ms", "end", "committed", "lag", "host_cpu_pct", "jmeter_cpu_pct"])
        last_pid, java = None, None
        psutil.cpu_percent()
        while not self.stop.is_set():
            started = time.monotonic()
            client_pid = self.jmeter_pid()
            if client_pid != last_pid:
                try:
                    java = psutil.Process(client_pid) if client_pid else None
                    if java:
                        java.cpu_percent()
                except psutil.Error:
                    java = None
                last_pid = client_pid
            jmeter_cpu = None
            if java:
                try:
                    jmeter_cpu = java.cpu_percent()
                except psutil.Error:
                    pass
            end, committed = self.kafka.offsets()
            writer.writerow([now_ms(), end, committed, end - committed if committed is not None else None,
                             psutil.cpu_percent(), jmeter_cpu])
            self.stop.wait(max(0, interval - (time.monotonic() - started)))

    def close(self):
        self.stop.set()
        for worker in self.workers:
            worker.join()
