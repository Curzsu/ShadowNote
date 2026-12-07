import argparse
import csv
import json
import re
import statistics
from pathlib import Path

from run import MODES, USERS, rounds


LABELS = {'packed': '定长 String', 'hash': 'Hash', 'native_string': '原生整数 String'}


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8'))


def write_csv(path, rows):
    with path.open('w', newline='', encoding='utf-8-sig') as out:
        writer = csv.DictWriter(out, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def measured_cpu(directory, result):
    columns = ('redis_cpu_pct', 'http_cpu_pct', 'jmeter_cpu_pct', 'host_cpu_pct')
    data = {column: [] for column in columns}
    with (directory / 'cpu.csv').open(newline='', encoding='utf-8') as raw:
        for row in csv.DictReader(raw):
            if result['window_start_ms'] <= int(row['timestamp_ms']) < result['window_end_ms']:
                for column in columns:
                    if row[column]:
                        data[column].append(float(row[column]))
    return {f'{column}_median': round(statistics.median(values), 2) if values else None
            for column, values in data.items()}


def table_stats(values, decimals=0):
    label = f'{statistics.median(values):,.{decimals}f}'
    return label + f' [{min(values):,.{decimals}f}–{max(values):,.{decimals}f}]'


def collect(directory, modes, schedule):
    memory = [read_json(directory / f'memory-{mode}' / 'summary.json') for mode in modes
              if (directory / f'memory-{mode}' / 'summary.json').is_file()]
    completed = []
    for i, (operation, threads, repeat, mode) in enumerate(schedule, start=1):
        folder = directory / f'{i:02d}-{mode}-{operation}-{threads}-r{repeat}'
        if (folder / 'summary.json').is_file():
            row = read_json(folder / 'summary.json')
            row.update(repeat=repeat, **measured_cpu(folder, row))
            completed.append(row)
    return memory, completed


def append_memory(lines, directory, memory):
    if len(memory) != 2:
        lines.append('完整的内存对照尚未完成。')
        return
    packed, baseline = memory
    baseline_label = LABELS[baseline['mode']]
    saved = baseline['delta'] - packed['delta']
    mib = 1024 ** 2
    lines.extend([
        f'两组各 {USERS:,} 个用户，每个用户五项计数。按 Redis `used_memory` 的增量计算，'
        f'与{baseline_label}相比，定长 String 节省 **{saved / baseline["delta"]:.1%}**，合计 **{saved / mib:.2f} MiB**。',
        '',
        '| 方案 | Key 数 | 空库 used_memory | 导入后 used_memory | used_memory 增量 | 平均每用户增量 | RSS 增量 | 单键采样 | 编码 |',
        '|---|---:|---:|---:|---:|---:|---:|---:|---|',
    ])
    for row in memory:
        lines.append(f'| {LABELS[row["mode"]]} | {row["keys"]:,} | {row["before"]["used_memory"]:,} B | {row["after"]["used_memory"]:,} B | '
                     f'{row["delta"]:,} B（{row["delta"] / mib:.2f} MiB） | {row["delta"] / row.get("users", USERS):.2f} B | '
                     f'{row["rss_delta"] / mib:.2f} MiB | {row["key_median"]:.0f} B '
                     f'[{row["key_min"]}–{row["key_max"]}] | {", ".join(row["encodings"])} |')
    lines.extend([
        '',
        '单键采样取同样 100 个用户的全部 Key，报告 `MEMORY USAGE` 的中位数和范围。整库增量还包含键空间和分配开销。',
    ])
    if baseline['mode'] == 'native_string':
        lines.append('定长 String 每个用户使用一个 Key，值固定为 20 字节。原生整数 String 每个计数使用一个 Key，键名包含用户 ID 和字段名。')
    else:
        lines.append('两种方案都为每个用户保存一个 Key。定长 String 的值固定为 20 字节，Hash 的 `listpack` 保存五个字段名和条目编码。')
    write_csv(directory / 'memory-summary.csv', [
        dict(mode=row['mode'], keys=row['keys'], used_memory_before=row['before']['used_memory'],
             used_memory_after=row['after']['used_memory'], used_memory_delta=row['delta'],
             bytes_per_user=row['delta'] / row.get('users', USERS), rss_before=row['before']['used_memory_rss'],
             rss_after=row['after']['used_memory_rss'], rss_delta=row['rss_delta'],
             key_median=row['key_median'], key_min=row['key_min'], key_max=row['key_max'],
             encodings=json.dumps(row['encodings'])) for row in memory
    ])


def append_latency(lines, results, modes, thread_counts, planned_rounds):
    _, baseline_mode = modes
    lines.extend([
        f'完成 {len(results)} / {planned_rounds} 轮。每轮新建 Redis 实例并导入相同初值，5 秒升并发，'
        '按请求开始时间截取标称第 15 至 45 秒。表中为三次中位数及 [最小值–最大值]。',
        '',
        '| 操作 | JMeter 线程 | 方案 | 成功请求/秒 | P50（ms） | P95（ms） | P99（ms） | 错误率 |',
        '|---|---:|---|---:|---:|---:|---:|---:|',
    ])
    for operation in ('read', 'update'):
        label = '读取全部五项' if operation == 'read' else '粉丝数 +1'
        for threads in thread_counts:
            for mode in modes:
                rows = [r for r in results if (r['operation'], r['threads'], r['mode']) == (operation, threads, mode)
                        and r['totals_match'] and not r['failed_codes']]
                if not rows:
                    continue
                display = LABELS[mode]
                values = [table_stats([r[field] for r in rows], decimals) for field, decimals in
                          (('requests_per_sec', 1), ('p50_ms', 0), ('p95_ms', 0), ('p99_ms', 0), ('error_pct', 2))]
                lines.append(f'| {label} | {threads} | {display} | ' + ' | '.join(values) + '% |')
    lines.extend([
        '',
        f'| 操作 | JMeter 线程 | 每次配对的吞吐差值（定长 String 相对 {LABELS[baseline_mode]}） | 每次配对的 P99 差值（ms） |',
        '|---|---:|---|---|',
    ])
    for operation in ('read', 'update'):
        for threads in thread_counts:
            pairs = {(r['repeat'], r['mode']): r for r in results
                     if (r['operation'], r['threads']) == (operation, threads)
                     and r['totals_match'] and not r['failed_codes']}
            measured = [(pairs[i, 'packed'], pairs[i, baseline_mode]) for i in (1, 2, 3)
                        if (i, 'packed') in pairs and (i, baseline_mode) in pairs]
            if not measured:
                continue
            deltas = ', '.join(f'{(a["requests_per_sec"] / b["requests_per_sec"] - 1):+.1%}' for a, b in measured)
            tails = ', '.join(f'{a["p99_ms"] - b["p99_ms"]:+d}' for a, b in measured)
            label = '读取全部五项' if operation == 'read' else '粉丝数 +1'
            lines.append(f'| {label} | {threads} | {deltas} | {tails} |')
    lines.extend([
        '',
        '延迟覆盖 JMeter → 本机 HTTP 服务 → Jedis → Docker Desktop Redis 的完整请求。'
        '这是同机闭环测试，连接转发、调度、JIT 和客户端开销都会反映在结果中。'
        '三组配对结果用于观察波动，统计样本量为三对。',
        '',
        '定长 String 用 `GET` 读取并解析五个整数，写入时调用预加载的项目 Lua 脚本更新一个槽位并回写。',
        ('原生整数 String 用一次 `MGET` 读取五项，用一次 `INCRBY` 更新粉丝数。'
         if baseline_mode == 'native_string' else 'Hash 用 `HMGET` 读取五项，用 `HINCRBY` 更新粉丝数。'),
        '',
        '### 正确性与 CPU',
        '',
    ])
    total = sum(row['all_attempts'] for row in results)
    ok = sum(row['all_ok'] for row in results)
    matching = sum(row['totals_match'] for row in results)
    updates = sum(row['all_ok'] for row in results if row['operation'] == 'update')
    lines.append(f'已统计 {total:,} 个请求（含预热），其中 {ok:,} 个成功。{matching}/{len(results)} 轮全库五项总和与预期一致。'
                 f'更新场景收到 {updates:,} 个 204，各轮校验均包含预热期间的更新。')
    lines.append('')
    for name, field in (('Redis', 'redis_cpu_pct_median'), ('HTTP 服务', 'http_cpu_pct_median'),
                        ('JMeter', 'jmeter_cpu_pct_median'), ('Windows 主机', 'host_cpu_pct_median')):
        values = [r[field] for r in results if r[field] is not None]
        if values:
            lines.append(f'- {name} 的各轮 CPU 中位数在 {min(values):.1f}%–{max(values):.1f}% 之间。')
    lines.extend(['', '进程与容器的 CPU 百分比以一个逻辑核心为 100%，Windows 主机使用整机百分比。'
                  '每轮 CPU 原始采样见 `cpu.csv`。'])
    high_load = [r['host_cpu_pct_median'] for r in results
                 if r['threads'] == 64 and r['host_cpu_pct_median'] is not None]
    if high_load and max(high_load) >= 80:
        lines.append(f'64 线程轮次中，主机 CPU 中位数最高为 {max(high_load):.1f}%。'
                     '同机 HTTP 和 JMeter 占用多个核心，吞吐量应按整条测试路径解读。')


def generate(directory):
    environment = read_json(directory / 'environment.json')
    modes = environment.get('modes', MODES)
    thread_counts = environment.get('thread_counts', (16, 64))
    schedule = list(rounds(modes, thread_counts))
    memory, results = collect(directory, modes, schedule)
    lines = ['# 知光 Redis 用户计数压测报告', '', '## 内存', '']
    append_memory(lines, directory, memory)
    lines.extend(['', '## 吞吐量与延迟', ''])
    if results:
        append_latency(lines, results, modes, thread_counts, len(schedule))
        write_csv(directory / 'round-summary.csv', results)
    else:
        lines.append('尚无正式轮次的 JMeter 结果。')
    redis_config = next(directory.glob('*/redis-config.txt')).read_text(encoding='utf-8')
    redis = re.search(r'^redis_version:(.*)$', redis_config, re.M)[1]
    jmeter = re.search(r'\b[0-9]+\.[0-9]+\.[0-9]+\b', environment.get('jmeter', ''))
    lines.extend([
        '', '## 环境与复跑', '',
        f'- Redis {redis}，镜像 ID `{environment["redis_image"]}`。JMeter {jmeter[0] if jmeter else "未记录"}，'
        f'Jedis 7.0.0，{environment["java"].splitlines()[0]}。',
        f'- Windows 主机有 {environment["cpu_logical"]} 个逻辑核心。Docker Desktop 分配 '
        f'{environment["docker_resources"]}。测试时保留了已有的本机服务，详情见 `environment.json`。',
        '- 每轮使用临时 Redis 容器，关闭 AOF 与 RDB 定时快照。项目 Compose 开启 AOF。此次测量适用于该配置的用户计数读写。',
        f'- 项目提交 `{environment["project"]}`，Lua SHA-256 `{environment["lua_sha256"]}`。',
        '- 复跑见 [压测脚本说明](../../README.md)，每轮目录内保存 JMeter 命令、JTL 和校验结果。',
    ])
    (directory / 'report.md').write_text('\n'.join(lines) + '\n', encoding='utf-8')


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('directory', type=Path)
    generate(parser.parse_args().directory)
