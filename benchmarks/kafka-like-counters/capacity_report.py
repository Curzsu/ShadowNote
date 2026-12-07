"""Write the capacity comparison table from completed and verified round summaries."""
import argparse
import csv
from collections import defaultdict
from pathlib import Path

from verify_capacity import verify


def span(values, decimals=0):
    if not values:
        return "—"
    low, high = (f"{value:,.{decimals}f}" for value in (min(values), max(values)))
    return f"{low}–{high}" if low != high else low


def report(paths, output):
    rows = [{"batch": path.name, **row} for path in paths for row in verify(path)]
    groups = defaultdict(list)
    for row in rows:
        if row["load_valid"]:
            groups[row["target_qps"], row["variant"]].append(row)
    invalid = [row for row in rows if not row["load_valid"]]
    lines = [
        "# 知光单篇爆款笔记点赞接口容量 A/B", "",
        f"正式完成 **{len(rows)} 轮**，计划发起 **{sum(r['planned'] for r in rows):,}** 次请求，"
        f"有效点赞 **{sum(r['effective'] for r in rows):,}** 次。", "",
        "## 结论", "",
        "- **2,000 QPS**。直写 4/4 轮达标，Kafka 3/4 轮达标。扩大客户端连接池后的三次复测中，两组均为 3/3。",
        "- **2,500 QPS**。Kafka 3/3 轮达标，直写 1/3 轮达标；两组仍完成了约 2,499 个有效点赞/秒。"
        " Kafka 组峰值积压 541–1,530 条，停发后约 0.4 秒消费追平。",
        "- **3,000 QPS**。两组仍处理了接近 3,000 个有效点赞/秒，Kafka 只有 1/2 轮达到接口门槛，直写两轮都超出尾延迟门槛。",
        "- **4,000 QPS**。扩大客户端连接池后，Kafka 和直写分别在窗口内完成约 3,941 和 3,793 个有效点赞/秒。"
        "两组触及发压端在途请求上限，P99 都超过 1 秒，且 Kafka 峰值积压约 7.9 万条，停发后约 13.3 秒消费追平。",
        "- **计数准确性**。两组共 12/30 轮出现快照漏计，每轮少 1–9 个赞。"
        "有效点赞数与位图一致，异常出现在快照。此前已用原项目 Lua 复现聚合桶检查与删除之间的竞态。"
        " [漏计复现脚本](../reproduce_flush_loss.py)", "",
        "本次达到接口门槛的最高档是 Kafka **2,500 QPS**、直写 **2,000 QPS**，这里要求该档多轮全数通过。"
        "1,500 档也各有一轮短时尾延迟异常，按原样保留。两组均有计数未通过的轮次，容量数字须和对账结果一起看。", "",
        "## 测试口径", "",
        "A 使用现有 Kafka 消费链路写 Redis Hash。B 由请求线程直接写相同的 Hash。"
        "两组走同一 HTTP、JWT、Bitmap、本地事件和定时刷写逻辑。"
        "每轮以 500 QPS 预热另一篇笔记 7 秒，再用同一个客户端对一篇测试笔记持续发压 30 秒。"
        "每轮用户 UID 独立，Feed 反向索引为空。", "",
        "接口通过标准为 P99 ≤ 200 ms、失败率 < 1%、窗口内有效吞吐至少达到目标的 95%。"
        "发压有效要求至少发起目标的 95%、发起延迟 P99 ≤ 25 ms 且客户端没有触及连接或在途请求上限。"
        "表内有效吞吐使用 30 秒发压窗口中完成的请求。P99 使用窗口内发起并最终成功的请求。",
        "每档保留各轮范围和通过次数，少数档位的尾延迟波动明显。", "",
        "| 目标 QPS | A 有效 QPS | A P99 ms | A 接口通过 | B 有效 QPS | B P99 ms | B 接口通过 |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for rate in sorted({rate for rate, _ in groups}):
        cells = [f"{rate:,}"]
        for variant in "AB":
            group = groups[rate, variant]
            cells += [span([r["effective_qps_in_window"] for r in group]),
                      span([r["p99_ms"] for r in group], 1),
                      f"{sum(r['api_ok'] for r in group)}/{len(group)}" if group else "—"]
        lines.append("| " + " | ".join(cells) + " |")
    lines.extend(["", "## Kafka 积压和计数", "",
        "| 目标 QPS | A 峰值积压 | A 位点追平 ms | A 快照追平 ms | B 快照追平 ms | A 对账通过 | B 对账通过 |",
        "|---:|---:|---:|---:|---:|---:|---:|"])
    for rate in sorted({r["target_qps"] for r in rows}):
        a = [r for r in rows if r["target_qps"] == rate and r["variant"] == "A"]
        b = [r for r in rows if r["target_qps"] == rate and r["variant"] == "B"]
        cells = [f"{rate:,}", span([r["kafka_peak_lag"] for r in a if r["kafka_peak_lag"] is not None]),
                 span([r["kafka_catchup_ms"] for r in a if r["kafka_catchup_ms"] is not None]),
                 span([r["snapshot_catchup_ms"] for r in a if r["snapshot_catchup_ms"] is not None]),
                 span([r["snapshot_catchup_ms"] for r in b if r["snapshot_catchup_ms"] is not None]),
                 f"{sum(r['counts_ok'] for r in a)}/{len(a)}", f"{sum(r['counts_ok'] for r in b)}/{len(b)}"]
        lines.append("| " + " | ".join(cells) + " |")
    lines.extend(["", "追平时长从 30 秒窗口结束开始计算，只统计观测到追平的轮次。"
                  "4,000 QPS 的计数与积压来自实际送达量。"])
    if invalid:
        lines.extend(["", "## 发压未达到口径的轮次", "",
            "| 批次 | 轮次 | 目标 QPS | 实际发起 QPS | 有效 QPS | P99 ms | 发压端受限请求数 |",
            "|---|---|---:|---:|---:|---:|---:|"])
        for row in invalid:
            cells = [row["batch"], row["round"], f"{row['target_qps']:,}", f"{row['actual_qps']:,.1f}",
                     f"{row['effective_qps_in_window']:,.1f}", f"{row['p99_ms']:,.1f}", str(row["client_limit"])]
            lines.append("| " + " | ".join(cells) + " |")
    lines.extend(["", "## 单轮对账差异", "",
        "| 批次 | 轮次 | 有效请求 | 位图 | 快照 | 快照差值 |",
        "|---|---|---:|---:|---:|---:|"])
    for row in rows:
        if not row["counts_ok"]:
            line = [row["batch"], row["round"], str(row["effective"]), str(row["bitmap"]),
                    str(row["snapshot"]), str(row["snapshot_diff"])]
            lines.append("| " + " | ".join(line) + " |")
    lines.extend(["", "## 测试范围", "",
        "一台 Windows 主机同时运行发压和 Docker Desktop。隔离服务由单后端、单 Redis "
        "7.4、单 broker 单分区 Kafka 3.9.1 组成。Redis 开启 AOF everysec。"
        "应用使用上一次 A/B 测试的同一个 JAR。第一批客户端连接池 512、在途上限 1,024，"
        "补测用于核对高档位，两组都使用连接池 1,024、在途上限 4,096。"
        "Kafka 的已有业务消费者和服务容器仍在，B 组旁路仅针对点赞计数。"
        "Kafka 积压每秒采样，Redis 计数快照每 250 ms 采样。", "",
        "在本次对比中保留了已有的快照刷写竞态。接口通过和计数完整独立判定。"
        "每轮文件包含原始请求时间线、每秒速率、Redis 观察、Kafka 位点及实测计数。", ""])
    for path in paths:
        relative = path.relative_to(output.parent)
        lines.append(f"- [{relative} 逐轮数据]({relative.as_posix()}/rounds.csv)")
    output.write_text("\n".join(lines) + "\n", encoding="utf-8")
    with output.with_suffix(".csv").open("w", encoding="utf-8-sig", newline="") as f:
        fields = [key for key, value in rows[0].items() if not isinstance(value, (dict, list))]
        writer = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("output", type=Path)
    parser.add_argument("paths", type=Path, nargs="+")
    args = parser.parse_args()
    report(args.paths, args.output)
