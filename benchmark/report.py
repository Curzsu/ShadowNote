"""Render REPORT.md from saved run summaries."""
import argparse
from collections import Counter
import csv
import json
from pathlib import Path
from statistics import median

from metrics import rate, select_threads

HERE = Path(__file__).resolve().parent
MODES = ('REDIS_ONLY', 'TWO_LEVEL')
LABELS = {'measured-knee': '首个吞吐拐点区间的左档',
          'nearest-shared-to-knee': '离拐点最近的共同合格档',
          'no-knee-in-range': '扫描内未检出拐点，采用最高共同合格档',
          'no-common-zero-error': '没有共同合格档',
          'recheck-knee': '补充预热后复核拐点附近两组均零错误的并发档'}


def read(path):
    return json.loads(path.read_text(encoding='utf-8'))


def pct(value, digits=2):
    return '—' if value is None else f'{value:.{digits}%}'


def num(value, digits=1):
    return '—' if value is None else f'{value:.{digits}f}'


def med(runs, key):
    values = [r[key] for r in runs if r[key] is not None]
    return median(values) if values else None


def table(headers, rows):
    return '\n'.join([
        '| ' + ' | '.join(headers) + ' |',
        '| ' + ' | '.join('---' for _ in headers) + ' |',
        *('| ' + ' | '.join(str(cell) for cell in row) + ' |' for row in rows),
    ])


def qualified(t):
    return (t['warmupStable'] and t['windowComplete'] and t['statsMatchJtl'] and t['errorsAll'] == 0
            and all(name in t['cpu'] for name in ('app', 'redis', 'mysql')))


def error_kinds(path):
    if not path.exists():
        return Counter()
    with path.open(newline='', encoding='utf-8') as stream:
        reasons = Counter()
        for row in csv.DictReader(stream):
            if row['success'] != 'true':
                reason = row['failureMessage'] if row['responseCode'] == '200' else row['responseMessage']
                reasons[reason or row['responseCode']] += 1
        return reasons


def row(t, prefix):
    return [
        f'[{t["mode"]}]({prefix}/{t["dir"]}/summary.json)', t['threads'], num(t['effectiveQps']),
        num(t['p95Ms'], 0), num(t['p99Ms'], 0), f'{pct(t["errorRate"])} ({t["errors"]:,})',
        pct(t['l1FullRate']), pct(t['l2Rate']), t['dbFallbacks'], num(t['redisMeanMs'], 3),
        num(t['cpu'].get('app', {}).get('peakPct')) + '%',
        f'{t["gcPauseCount"]} 次 / {t["gcTotalPauseMs"]:.1f} / {t["gcMaxPauseMs"]:.1f} ms',
        '通过' if qualified(t) else '待复核',
    ]


def tail(runs):
    records = [sample for r in runs for sample in r['tailSamples']]
    sources = Counter(r['source'] for r in records)
    redis_share = [r['redisMs'] / r['serverToDtoMs'] for r in records if r['serverToDtoMs'] > 0]
    residuals = [max(0, r['clientMs'] - r['serverToDtoMs']) for r in records]
    return {
        'samples': len(records), 'total': sum(r['tailAll'] for r in runs),
        'overlap': sum(r['gcOverlap'] for r in records),
        'routes': ' / '.join(f'{name} {sources[name]}' for name in ('L1', 'L2', 'DB')),
        'client': med(records, 'clientMs'), 'feed': med(records, 'serverToDtoMs'),
        'redis': med(records, 'redisMs'), 'db': med(records, 'dbMs'),
        'residual': median(residuals) if residuals else None,
        'redisShare': median(redis_share) if redis_share else None,
    }


def bottleneck(ladder, selection):
    if not selection['knees']:
        return ['单 Redis 在本次扫描内没有满足预设条件的拐点。表中结果支持对应并发的观测比较。']
    knee = selection['knees'][0]
    a, b = (next(t for t in ladder if t['mode'] == 'REDIS_ONLY' and t['threads'] == n)
            for n in (knee['left'], knee['right']))
    a_cpu, b_cpu = (t['cpu']['app']['medianPct'] for t in (a, b))
    a_redis, b_redis = (t['cpu']['redis']['medianPct'] for t in (a, b))
    throttled = rate(b['cgroupThrottledPeriods'], b['cgroupPeriods'])
    sampled = tail([b])
    redis_usec = rate(b['redisServerCpuMs'] * 1000,
                      b['redisCallsServerPerRequest'] * b['samples'])
    return [
        f'单 Redis 从 {a["threads"]} 到 {b["threads"]} 线程，有效 QPS 从 {a["effectiveQps"]:.1f} '
        f'到 {b["effectiveQps"]:.1f}（{knee["gain"]:+.1%}），P99 从 {a["p99Ms"]} 到 {b["p99Ms"]} ms。',
        f'App CPU 中位数从 {a_cpu:.1f}% 到 {b_cpu:.1f}%，后档限流周期占 {pct(throttled)}。'
        + ('App 接近 4 核上限，计算与线程调度是饱和因素。' if b_cpu >= 340 or (throttled or 0) >= .15
           else 'App 的 4 核配额仍有余量。'),
        f'Redis CPU 中位数从 {a_redis:.1f}% 到 {b_redis:.1f}%。'
        f'后一档平均 {num(b["redisCallsPerRequest"], 2)} 个 Redis 访问点/请求，'
        f'平均访问点耗时从 {num(a["redisMeanMs"], 3)} 到 {num(b["redisMeanMs"], 3)} ms，'
        f'Redis 墙钟耗时占已采样长尾服务端 DTO 耗时的中位数为 {pct(sampled["redisShare"])}。'
        + ('Redis CPU 接近一个逻辑核，命令处理与排队对吞吐形成约束。' if b_redis >= 80
           else f'Redis 服务端 commandstats 平均 {num(redis_usec, 2)} μs/命令。'
                '延迟瓶颈落在同步 Redis 访问链路，当前采样覆盖往返、排队和客户端调度。'),
        f'后档 DB 回源 {b["dbFallbacks"]:,}/{b["samples"]:,}'
        f'（{pct(rate(b["dbFallbacks"], b["samples"]))}），'
        f'GC 最长 {b["gcMaxPauseMs"]:.1f} ms，'
        f'{sampled["overlap"]}/{sampled["samples"]} 个长尾采样与 GC 暂停重叠。',
    ]


def write_report(results):
    env = read(results / 'environment.json')
    trials = read(results / 'trials.json')
    if any(t.get('asyncRenewal') is not None for t in trials):
        raise ValueError('Use report_opt.py for optimized results')
    ladder = [t for t in trials if t['phase'] == 'ladder']
    steady = [t for t in trials if t['phase'] == 'steady']
    selection_path = results / 'selection.json'
    selection = read(selection_path) if selection_path.exists() else select_threads(ladder)
    if not selection['knees'] and len(ladder) == 2 * len(env['threads']):
        selection['knees'] = select_threads(ladder)['knees']
    groups = {mode: [t for t in steady if t['mode'] == mode] for mode in MODES}
    valid_ab = all(len(runs) == 3 and all(qualified(t) for t in runs) for runs in groups.values())
    full = (valid_ab and len(ladder) == 2 * len(env['threads']) and env['formalSeconds'] == 60
            and env['warmupSecondsPerAttempt'] >= 30)
    first = ladder[0]
    limit = read(results / first['dir'] / 'limits.json')
    prefix = results.relative_to(HERE).as_posix()
    headline = '已完成阶梯与同档稳态复测。' if full else '进行中或未达到正式复测口径，以下为已记录数据。'
    lines = [
        '# 首页 Timeline Feed 缓存对照压测报告', '',
        f'**{headline}** 开始时间 {env["at"]}。 [环境快照]({prefix}/environment.json) · '
        f'[全部档位数据]({prefix}/trials.json)', '',
        '## 环境与部署拓扑', '',
        f'- **App** 单实例运行于 Docker Desktop Linux 后端。Docker `NanoCpus={limit["dockerNanoCpus"]}`，'
        f'`Memory={limit["dockerMemoryBytes"]}` 字节。容器内 `cpu.max={limit["cpuMax"]}`，'
        f'`memory.max={limit["memoryMax"]}`，`memory.swap.max={limit["swapMax"]}`。'
        f'有效 CPU 集 `{limit["cpusetCpusEffective"]}`，Temurin 21，G1，`-Xms2g -Xmx4g`。 '
        f'[进程与 cgroup 核验]({prefix}/{first["dir"]}/limits.json) · '
        '[Docker CPU 与内存限额](https://docs.docker.com/engine/containers/resource_constraints/)',
        f'- **Redis 与 MySQL** 分别运行于同一 Docker VM 的独立容器，'
        f'CPU 集 `{env["dataCpuset"] or "默认"}`，通过容器私有网络连接 App。'
        f'MySQL {env["mysqlVersion"]}，Redis {env["redisVersion"].split()[2].removeprefix("v=")}。'
        f'Docker VM 有 {env["docker"]["cpus"]} 个 vCPU、{env["docker"]["memoryBytes"] / 1024**3:.1f} GiB 内存。',
        f'- **JMeter** `{env["jmeter"]}` 在 {env["host"]} 宿主机独立 Java 进程运行，'
        f'使用 `127.0.0.1:{env["port"]}` 访问 App。宿主机 {env["hostLogicalCpu"]} 个逻辑 CPU。'
        'Windows、WSL2 和 Docker 端口转发都在端到端测量范围内。',
        '- 两组使用同一个后端 JAR、`no-ai` 配置和 WARN 日志。Kafka 消费停用。'
        'Elasticsearch 和 Canal 未部署，启动日志保留连接失败记录。Feed 查询使用 MySQL 和 Redis。',
        f'- 隔离库内有 {env["dbRows"]:,} 条已发布公开知文。全部 50 个键经真实 Feed 预热，'
        '逐页核对 20 个预期 ID、页码和 hasMore。CSV 20,000 行，前 10 页各 1,600 行（80%），'
        '其余 40 页各 100 行（20%），固定种子 20261126 打散，由 JMeter 各线程共享循环。 '
        '[造数 SQL](seed.sql) · [热点 CSV](feed_params.csv)', '',
        '## 接口与指标口径', '',
        '- `GET /api/v1/knowposts/feed?page=&size=` 允许匿名，也可携带 Bearer JWT。页码下限 1，页长 1–50，'
        '默认 20。本次匿名发压，断言 HTTP 200、正确的 `page/size/hasMore`、满 20 条的 `items`'
        '及首项 ID 类型。该接口成功时直接返回 `FeedPageResponse`，没有数值业务码字段。失败与空页计入错误。 '
        '[JMeter 组件文档](https://jmeter.apache.org/usermanual/component_reference.html)',
        '- L1 以 `feed:public:{size}:{page}:v1` 缓存整页 DTO，15 秒后过期，最多 1,000 页。'
        'L2 按小时槽存储页 ID 和 `hasMore`，MGET 读取 `feed:item:{id}` 后逐条查询 Redis 计数。'
        '两组均保留原 TTL、条目续期和 DB 回源。Redis 原有 LPUSH 造成页内顺序与 MySQL 相反，预热核对 ID 集合。',
        '- **L1 严格整页命中率**为 `l1FullHits / totalRequests`。L1 页命中后仍逐条读 Redis TTL，'
        '登录态还会查询点赞与收藏，因此另报 `l1PageHits / totalRequests` 及热门子集。'
        '**L2 命中率**为 `l2FullHits / l2Entered`，包含单航班等待后从 Redis 成功拼页的请求。'
        '`dbFallbacks` 按实际调用 MySQL 分页的请求数计。',
        '- Redis 均耗时按 1/32 请求中同步 Redis 访问点耗时与调用次数计算。计数服务调用算一个访问点，'
        'SDS 重建可能发多条命令。独立 Redis 的 `INFO commandstats` 差分扣除 INFO，仍含少量后台与健康检查命令。'
        'P95/P99 采用成功样本最近秩，有效 QPS 用窗口内发起且最终通过断言的样本数除以窗口秒数。',
        f'- 每档每轮预热 {env["warmupSecondsPerAttempt"]} 秒，比较末尾两个窗口。'
        '要求吞吐差 ≤15%、常规 L1/L2 命中率差 ≤5 个百分点、零业务错误。'
        '请求排空后 `POST /benchmark/stats/reset` 交换计数器并保留缓存。'
        f'正式发压 {env["formalSeconds"]} 秒，JMeter Non-GUI 使用 HTTP Keep-Alive，预热与正式阶段分别启动进程。'
        'App CPU 的 100% 对应一核，GC 暂停取 JVM 统一日志中的 STW 事件，并保留 `jstat -gcutil -t` 采样。 '
        '[Docker CPU 指标](https://docs.docker.com/reference/cli/docker/container/stats) · '
        '[JDK 21 jstat](https://docs.oracle.com/en/java/javase/21/docs/specs/man/jstat.html)', '',
        '## 阶段一 | 并发阶梯', '',
    ]
    cols = ['模式', '并发数', '有效 QPS', 'P95 (ms)', 'P99 (ms)', '错误率',
            'L1 整页命中率', 'L2 命中率', 'DB 回源数', 'Redis 均耗时 (ms)', 'App CPU 峰值',
            'GC 暂停次数 / 总和 / 最大', '口径检查']
    tier_evidence = (f'阶梯中两组均通过预热与零错误检查的档位 {selection["eligibleThreads"]}。'
                     if selection['kind'] != 'recheck-knee'
                     else f'阶梯中两组均零错误的档位 {selection["zeroErrorThreads"]}。')
    lines.extend([table(cols, [row(t, prefix) for t in ladder]), '',
                  f'**档位选择** {LABELS[selection["kind"]]}。{tier_evidence}'
                  f'选中 {selection["threads"] or "—"} 线程。'
                  '相邻档的 QPS 相对增幅除以并发相对增幅 ≤40%，或 QPS 增幅低于 15% 且 P99 增幅 ≥50%，'
                  '判为进入拐点区间。', '',
                  ])
    for t in ladder:
        if not t['warmupStable']:
            warm = read(results / t['dir'] / 'warmup.json')
            recent = ' → '.join(f'{w["effectiveQps"]:,.0f}' for w in warm[-1]['windows'])
            lines.extend([
                f'- {t["mode"]} {t["threads"]} 线程档预热未判稳，末轮两段有效吞吐 {recent} QPS。'
                f' [预热窗口]({prefix}/{t["dir"]}/warmup.json)', '',
            ])
        if t['errorsAll']:
            error_dir = f'{prefix}/{t["dir"]}'
            observed = error_kinds(results / t['dir'] / 'samples.jtl')
            detail = '，'.join(f'{count} 次 `{name}`' for name, count in observed.most_common(3))
            detail = detail or f'{t["errorsAll"]} 次 JMeter 失败'
            lines.extend([
                f'- {t["mode"]} {t["threads"]} 线程档记录 {detail}。'
                f'客户端未送达 App 的错误仍计入错误率。 [该档 JTL]({error_dir}/samples.jtl)', '',
            ])
    lines.extend(['## 阶段二 | 同档稳态复测', '',
                  table(['轮次', *cols], [[t['repeat'], *row(t, prefix)] for t in steady]), ''])
    if selection['kind'] == 'recheck-knee':
        lines.extend([
            f'拐点附近两模式在阶梯阶段均为零业务错误。补充复测每轮连续预热 '
            f'{selection["continuationWarmupSeconds"]} 秒，比较末尾两个 15 秒窗口，以覆盖 L1 TTL。'
            '两段各有至少 200 次 L2 访问时检查条件命中率差 ≤5 个百分点，低覆盖时检查每个 Feed 请求分摊的 L2 未命中率差 ≤0.25 个百分点。'
            '吞吐和常规 L1 稳定门槛沿用阶梯口径。模式按 A/B、B/A、A/B 交替，每次复测重建 App 并独立预热、排空和清零。'
            '续跑启动同一 Compose 项目的数据服务，Redis 和 MySQL 在三对复测期间持续运行。'
            f' [补充测试环境]({prefix}/continuation-environment.json)', '',
        ])
    else:
        lines.extend([
            '模式按 A/B、B/A、A/B 交替，切换时重建 App，同模式连续档复用 App JVM。'
            '每次测量独立预热、排空和清零，MySQL 与 Redis 容器在整个实验中持续运行。', '',
        ])
    rejected = [t for t in trials if t['phase'] in ('exploratory', 'rejected-steady')]
    if rejected:
        lines.extend(['探索及未通过复测保留如下。', '',
                      table(['轮次', *cols], [[t['repeat'], *row(t, prefix)] for t in rejected]), ''])

    if valid_ab:
        redis, two = (groups[m] for m in MODES)
        q_redis, q_two = (med(r, 'effectiveQps') for r in (redis, two))
        p_redis, p_two = (med(r, 'p99Ms') for r in (redis, two))
        ratios = [b['effectiveQps'] / a['effectiveQps']
                  for a, b in zip(sorted(redis, key=lambda t: t['repeat']),
                                  sorted(two, key=lambda t: t['repeat']))]
        ops_redis, ops_two = (med(r, 'redisCallsPerRequest') for r in (redis, two))
        keys = [
            ('有效 QPS', 'effectiveQps', num), ('P99 (ms)', 'p99Ms', lambda v: num(v, 0)),
            ('L1 严格整页命中率', 'l1FullRate', pct), ('热门 L1 严格整页命中率', 'hotL1FullRate', pct),
            ('Caffeine 页数据命中率', 'l1PageRate', pct), ('热门 Caffeine 页数据命中率', 'hotL1PageRate', pct),
            ('L2 条件命中率', 'l2Rate', pct), ('Redis 访问点 / 请求', 'redisCallsPerRequest', num),
            ('Redis 实例命令差分 / 请求', 'redisCallsServerPerRequest', num),
            ('JMeter 进程 CPU (%)', 'jmeterMedianCpuPct', num),
        ]
        lines.extend([
            table(['三次独立测量中位数', *MODES],
                  [[label, fmt(med(redis, key)), fmt(med(two, key))] for label, key, fmt in keys]), '',
            f'TWO_LEVEL 有效 QPS 为单 Redis 的 **{q_two / q_redis:.2f} 倍**（{q_two / q_redis - 1:+.1%}），'
            f'P99 变化 **{p_two / max(p_redis, 1) - 1:+.1%}**。这组结果对应匿名、每页 20 条、'
            '二八页键流量的闭环并发模型。', '',
            f'三对复测的有效 QPS 比值依次为 {", ".join(f"{r:.2f}" for r in ratios)}。'
            f'应用每请求 Redis 访问点中位数从 {ops_redis:.2f} 到 {ops_two:.2f}（{ops_two / ops_redis - 1:+.1%}）。'
            'Caffeine 省掉 Redis 页 ID、卡片 MGET 和逐条计数读取。按条目检查 Redis TTL 仍是主要剩余访问。', '',
        ])
        if all(len(t.get('qps10s', ())) == 6 for t in steady):
            lines.extend([
                table(['轮次', '模式', '每 10 秒有效 QPS（正式窗口）', '宿主机 CPU 峰值'],
                      [[t['repeat'], t['mode'], ' / '.join(num(q) for q in t['qps10s']),
                        num(t['hostPeakCpuPct']) + '%'] for t in steady]),
                '', '分段值供核对进程和连接重建后的吞吐波动。简历与主表仍使用完整 60 秒。', ''
            ])
    else:
        lines.extend(['还没有两组各三次、全部合格的复测数据。', ''])

    lines.extend(['## 拐点与 P99 长尾', ''])
    lines.extend('- ' + finding for finding in bottleneck(ladder, selection))
    lines.append('')
    if steady:
        diag = [(mode, tail(runs)) for mode, runs in groups.items()]
        lines.extend([
            table(['模式', '采样长尾 / 全部长尾', '采样路径', '客户端 (ms)', 'App 入口至 DTO (ms)',
                   '其中 Redis (ms)', '其中 DB (ms)', 'DTO 之外 (ms)', '与 GC 重叠'],
                  [[mode, f'{d["samples"]} / {d["total"]}', d['routes'], num(d['client']), num(d['feed']),
                    num(d['redis']), num(d['db']), num(d['residual']), d['overlap']] for mode, d in diag]),
            '', '各档取达到本档 P99 的成功样本，含同毫秒并列。单位为 ms 的列取已采样长尾的中位数。'
            '服务端计时从 Servlet Filter 到响应 DTO，剩余时间覆盖客户端、转发、进 Filter 前的等待和响应序列化。'
            'GC 重叠只表示时间关联。', '',
        ])
        lines.extend(
            f'- {mode} 的长尾采样中，Redis 占 DTO 路径时间的中位数为 {pct(d["redisShare"])}，'
            f'DTO 之外耗时中位数 {num(d["residual"])} ms。'
            for mode, d in diag if d['samples']
        )
        lines.append('')
    lines.extend(['## 简历成句', ''])
    if full:
        change = '降至' if p_two < p_redis else '升至' if p_two > p_redis else '维持在'
        latency = f'P99 从 {p_redis:.0f} ms {change} {p_two:.0f} ms' if p_two != p_redis else f'P99 维持 {p_two:.0f} ms'
        lines.extend([
            f'> 在单实例 4C8G、{selection["threads"]} 并发的匿名热点 Feed 压测中，验证 Caffeine + Redis 缓存方案，'
            f'三次复测的有效 QPS 中位数达单 Redis 的 {q_two / q_redis:.2f} 倍（{q_two:,.0f} QPS），'
            f'{latency}，Caffeine 页数据命中率 {pct(med(two, "l1PageRate"), 1)}。', '',
            '面试采用页数据命中率口径。每条知文的 Redis TTL 检查仍在请求路径上。', '',
        ])
    else:
        lines.extend(['待正式三次复测通过后再填入同档实测数据。', ''])
    lines.extend(['## 复现与原始证据', '',
                  f'每档在 [{prefix}]({prefix}/) 保留 `samples.jtl`、`reset.json`、`stats.json`、'
                  '`limits.json`、`warmup.json`、`jstat-gcutil.txt`、`gc.log`、`cpu.jsonl`、'
                  '`redis-delta.json`、`quota-delta.json` 和 `summary.json`。 [运行说明](README.md)', ''])
    (HERE / 'REPORT.md').write_text('\n'.join(lines), encoding='utf-8')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path)
    write_report(parser.parse_args().results.resolve())
