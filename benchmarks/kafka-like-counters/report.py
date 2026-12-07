"""Produce a Chinese report plus a machine-readable table from completed rounds."""
import csv
import statistics
from collections import defaultdict


def fmt(value):
    if value is None:
        return "—"
    return f"{value:g}" if isinstance(value, (int, float)) else str(value)


def median(rows, key):
    data = [row[key] for row in rows if row[key] is not None]
    return statistics.median(data) if data else None


def spread(rows, key):
    data = [row[key] for row in rows if row[key] is not None]
    middle = fmt(median(rows, key))
    return f"{middle}（{fmt(min(data))}–{fmt(max(data))}）" if data else "—"


def lag(row):
    return fmt(row["snapshot_lag_ms"]) if row["snapshot_lag_ms"] is not None else ">60 秒或未观测到"


def write_report(output, rows):
    fields = [key for key in rows[0] if not isinstance(rows[0][key], (list, dict))]
    with (output / "rounds.csv").open("w", newline="", encoding="utf-8-sig") as target:
        table = csv.DictWriter(target, fields, extrasaction="ignore")
        table.writeheader()
        table.writerows(rows)

    groups, pairs = defaultdict(list), defaultdict(list)
    for row in rows:
        groups[(row["scenario"], row["variant"])].append(row)
        pairs[(row["scenario"], row["pair"])].append(row)
    good = sum(row["correct"] and row["transport_correct"] for row in rows)
    results = [
        "# 知光点赞接口 Kafka A/B 压测结果", "",
        "A 组走 Kafka 异步消费后累加 Redis Hash。B 组由接口线程直接累加同一个 Redis Hash。"
        "两组走真实 JWT 和点赞 API，共用位图和定时快照刷写。每轮集中压一篇笔记。", "",
        f"已执行 **{len(rows)} 轮**、**{sum(r['arrivals'] for r in rows):,} 个正式请求**。"
        f"HTTP 或响应格式错误 **{sum(r['errors'] for r in rows):,}**，"
        f"完整对账通过 **{good}/{len(rows)}** 轮。预热单独统计。", "",
        "## 每组中位数和范围", "",
        "稳态窗口是全段 30 秒。突发窗口是 10 秒峰值。追平延迟从最后一次请求发起时算起。"
        "快照约每 250 ms 采样，Kafka 位点约每秒采样。追平时间的中位数和范围基于成功追平的轮次。", "",
        "| 场景 | 组 | 实际请求/秒 | 有效点赞/秒 | P50 ms | P95 ms | P99 ms | 快照追平 ms | 快照写入次数 | Kafka 峰值积压 |",
        "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for (scenario, variant), group in sorted(groups.items(), key=lambda x: (x[0][0] != "steady", x[0][1])):
        label = f"稳态 {group[0]['target_rps']}" if scenario == "steady" else f"突发 {group[0]['target_rps']}"
        keys = ("actual_rps", "effective_rps", "p50_ms", "p95_ms", "p99_ms",
                "snapshot_lag_ms", "snapshotWrites", "kafka_lag_peak")
        results.append("| " + " | ".join([label, variant, *(spread(group, key) for key in keys)]) + " |")
    results.extend([
        "", "## 每轮结果", "",
        "| 轮次 | 实际请求/秒 | 有效点赞/秒 | P95 ms | P99 ms | 错误 | 有效点赞 / Bitmap / 快照 | Hash 累加 / 快照写入 | Kafka 峰值 lag | 快照追平 ms | 停发时距刷写开始 ms |",
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|",
    ])
    for row in rows:
        name = f"{row['scenario']}-{row['pair']}-{row['variant']}"
        cells = [f"[{name}]({name}/summary.json)", *(fmt(row[key]) for key in
                 ("actual_rps", "effective_rps", "p95_ms", "p99_ms", "errors")),
                 f"{row['effective']} / {row['bitmap']} / {row['snapshot']}",
                 f"{row['hashWrites']} / {row['snapshotWrites']}", str(row["kafka_lag_peak"]),
                 lag(row), fmt(row["flush_phase_ms"])]
        results.append("| " + " | ".join(cells) + " |")
    results.extend(["", "## 配对与计数核对", ""])
    for (scenario, pair), members in pairs.items():
        if len(members) != 2:
            continue
        a, b = sorted(members, key=lambda row: row["variant"])
        target = a["target_rps"]
        close = (all(abs(row["actual_rps"] - target) <= 0.05 * target for row in (a, b))
                 and abs(a["actual_rps"] - b["actual_rps"]) <= 0.05 * target)
        delta95 = a["p95_ms"] - b["p95_ms"] if None not in (a["p95_ms"], b["p95_ms"]) else None
        delta99 = a["p99_ms"] - b["p99_ms"] if None not in (a["p99_ms"], b["p99_ms"]) else None
        results.append(f"- {scenario} 第 {pair} 对，A 相对 B 的 P95/P99 差值为 "
                       f"{fmt(delta95)}/{fmt(delta99)} ms，"
                       f"实际请求速率差 {abs(a['actual_rps'] - b['actual_rps']):.2f} 请求/秒，"
                       f"{'满足' if close else '超出'} 5% 对比口径。"
                       f"{' 发压端端口错误使此配对失效。' if any(row.get('client_connection_errors') for row in members) else ''}")
    for row in rows:
        if not (row["correct"] and row["transport_correct"]) or row["observer_errors"]:
            results.append(f"- 异常轮 {row['scenario']}-{row['pair']}-{row['variant']}，"
                           f"最终快照差 {row['snapshot_diff']}，聚合桶剩余 {row['pending_hash']}，"
                           f"Kafka 位点核对 {row['transport_correct']}，观测错误 {row['observer_errors']}。")
        if row.get("error_codes"):
            errors = "，".join(f"`{code}` × {count}" for code, count in row["error_codes"].items())
            results.append(f"- {row['scenario']}-{row['pair']}-{row['variant']} 的接口错误为 {errors}。")
    results.append("")
    for variant in ("A", "B"):
        group = [row for row in rows if row["variant"] == variant]
        hashes, writes = (sum(row[key] for row in group) for key in ("hashWrites", "snapshotWrites"))
        if writes:
            converged = sum(row["snapshot_lag_ms"] is not None for row in group)
            results.append(f"- {variant} 组共执行 {hashes:,} 次业务增量 Hash 累加，快照写入 {writes:,} 次。"
                           f"每次快照写入对应 {hashes / writes:.1f} 次业务增量，"
                           f"{converged}/{len(group)} 轮快照在观测窗内追平。")
    results.extend([
        "", "本次为本机 Windows 通过 Docker Desktop 测得的单后端、单 Kafka 分区、单热点数据，"
        "两组均保留 Redis AOF。JMeter Open Model 每个到达只发一条请求。"
        "Kafka 峰值为离散采样值，可能遗漏短暂积压。",
        "", "原始文件见 [逐轮 CSV](rounds.csv) 和 [环境](environment.json)。各轮目录包含 "
        "JMeter JTL、逐秒速率、Redis/Kafka 采样、刷写时间和资源数据。",
    ])
    (output / "report.md").write_text("\n".join(results) + "\n", encoding="utf-8")
