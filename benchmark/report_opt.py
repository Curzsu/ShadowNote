"""Render the optimized A/B report from recorded results."""

import argparse
from pathlib import Path
from statistics import median

from metrics import eligible, rate
from opt_run import REDIS, TWO, select
from report import HERE, error_kinds, med, num, pct, read, table, tail


COLS = ['模式', '线程', '有效 QPS', 'P99 (ms)', '错误率', 'L1 严格整页命中率',
        '同步 Redis 访问点 / 请求', '异步队列丢弃', 'App CPU 峰值', 'GC 次数 / 总和 / 最大', '检查']


def row(t, prefix):
    async_stats = t['asyncRenewal']
    return [
        f'[{t["mode"]}]({prefix}/{t["dir"]}/summary.json)', t['threads'], num(t['effectiveQps']),
        num(t['p99Ms'], 0), f'{pct(t["errorRate"])} ({t["errors"]:,})', pct(t['l1FullRate']),
        num(t['redisCallsPerRequest'], 3), async_stats['dropped'],
        num(t['cpu'].get('app', {}).get('peakPct')) + '%',
        f'{t["gcPauseCount"]} / {t["gcTotalPauseMs"]:.1f} / {t["gcMaxPauseMs"]:.1f} ms',
        '通过' if eligible(t) else '待复核',
    ]


def only(runs, mode):
    return [t for t in runs if t['mode'] == mode]


def cpu(t, name, metric='medianPct'):
    return t['cpu'].get(name, {}).get(metric)


def knee_notes(ladder, selection, mode, key):
    if not selection[key]:
        return [f'{mode} 的合格档没有检出符合判据的相邻拐点。']
    knee = selection[key][0]
    a, b = (next(t for t in ladder if t['mode'] == mode and t['threads'] == n)
            for n in (knee['left'], knee['right']))
    sampled = tail([b])
    throttle = rate(b['cgroupThrottledPeriods'], b['cgroupPeriods'])
    redis_dominated = (sampled['redisShare'] or 0) >= .60
    outside_dto = (sampled['residual'] or 0) >= .60 * (sampled['client'] or float('inf'))
    message = (
        f'{mode} 由 {a["threads"]} 到 {b["threads"]} 线程，有效 QPS '
        f'{a["effectiveQps"]:,.1f} → {b["effectiveQps"]:,.1f}（{knee["qpsGrowth"]:+.1%}），'
        f'P99 {a["p99Ms"]} → {b["p99Ms"]} ms。App CPU 中位数 '
        f'{num(cpu(a, "app"))}% → {num(cpu(b, "app"))}%，后档峰值 {num(cpu(b, "app", "peakPct"))}%，'
        f'限流周期占 {pct(throttle)}。'
    )
    if cpu(b, 'app') >= 340 or (throttle or 0) >= .15:
        message += 'App CPU 接近配额，应用处理与线程调度构成容量约束。'
    else:
        message += '采样的 App 总 CPU 仍有配额余量。'
    return [
        message,
        f'{mode} 拐点右档 Redis CPU 中位数 {num(cpu(b, "redis"))}%，'
        f'同步 Redis 访问点 {num(b["redisCallsPerRequest"], 3)}/请求，'
        f'访问点均耗时 {num(a["redisMeanMs"], 3)} → {num(b["redisMeanMs"], 3)} ms。'
        f'采样长尾的 Redis 耗时占 DTO 生成前耗时中位数 {pct(sampled["redisShare"])}。'
        f'长尾命中路径为 {sampled["routes"]}。'
        + ('同步 Redis 等待主导已采样的服务端长尾。' if redis_dominated else
           '采样长尾主要落在 DTO 计时之外。' if outside_dto else '结合响应写出和 GC 观察长尾。'),
        f'{mode} 拐点右档 DTO 就绪到 Servlet 退出均耗时 {num(b["dtoToResponseMeanMs"], 3)} ms，'
        f'长尾中客户端至 DTO 计时的剩余耗时中位数 {num(sampled["residual"])} ms。'
        f'GC 最长 {b["gcMaxPauseMs"]:.1f} ms，{sampled["overlap"]}/{sampled["samples"]} 个采样长尾与暂停重叠，'
        f'DB 回源 {b["dbFallbacks"]:,}/{b["samples"]:,} 次。'
        f'JMeter 进程 CPU 中位数 {num(b["jmeterMedianCpuPct"])}%，宿主 CPU 峰值 {num(b["hostPeakCpuPct"])}%。',
    ]


def write_report(results):
    env = read(results / 'environment.json')
    trials = read(results / 'trials.json')
    ladder = [t for t in trials if t['phase'] == 'ladder']
    steady = [t for t in trials if t['phase'] == 'steady']
    upper = [t for t in trials if t['phase'] == 'upper']
    selection_path = results / 'selection.json'
    selection = read(selection_path) if selection_path.exists() else select(ladder)
    repeat_path = results / 'repeat-settings.json'
    repeat = read(repeat_path) if repeat_path.exists() else {'warmupSeconds': max(60, env['warmupSecondsPerAttempt'])}
    arms = (only(steady, REDIS), only(steady, TWO))
    paired = all(len(group) == 3 for group in arms) and env['formalSeconds'] == 60
    selected_two = next((r for r in ladder if r['mode'] == TWO and r['threads'] == selection['threads']), None)
    needs_capacity_review = (selection['upperThreads'] is None and selected_two is not None
                             and any(r['mode'] == TWO and r['threads'] > selected_two['threads']
                                     and eligible(r) and r['effectiveQps'] > selected_two['effectiveQps'] * 1.20
                                     for r in ladder))
    finished = paired and not needs_capacity_review and (selection['upperThreads'] is None or len(upper) == 3)
    prefix = results.relative_to(HERE).as_posix()
    first = ladder[0]
    limits = read(results / first['dir'] / 'limits.json')
    lines = [
        '# 首页 Feed 单 Redis 与 Caffeine + Redis 对照压测报告', '',
        f'**{"已完成" if finished else "已记录当前测量，合格轮数见下表"}。**'
        f' 开始时间 {env["at"]}。 [环境快照]({prefix}/environment.json) · '
        f'[全部数据]({prefix}/trials.json) · [档位选择]({prefix}/selection.json)', '',
        '## 环境与统计口径', '',
        f'- App 单实例位于 Docker Linux VM。`NanoCpus={limits["dockerNanoCpus"]}`，'
        f'`cpu.max={limits["cpuMax"]}`，`memory.max={limits["memoryMax"]}`，'
        f'`memory.swap.max={limits["swapMax"]}`。有效 CPU 集 `{limits["cpusetCpusEffective"]}`，'
        'Temurin 21、G1 GC，堆 `-Xms2g -Xmx4g`。 '
        f'[限额核验]({prefix}/{first["dir"]}/limits.json) · '
        '[Docker 限额](https://docs.docker.com/engine/containers/resource_constraints/)',
        f'- MySQL {env["mysqlVersion"]}、Redis {env["redisVersion"].split()[2].removeprefix("v=")} '
        f'沿用原 Compose 项目，运行于 VM 内独立容器，CPU 集 `{env["dataCpuset"]}`，复用 {env["dbRows"]:,} 条夹具。'
        f'`{env["jmeter"]}` 运行于 Windows 宿主，访问 `127.0.0.1:{env["port"]}`。',
        '- 流量为匿名访问，20 条/页。共享同一份打散的 20,000 行 CSV，50 个实际页键，前 10 页占 80%。'
        '复用原版 Non-GUI JMX。断言 HTTP 200 和实际 `FeedPageResponse`，验证页码、页长、hasMore 和 20 个条目的结构。'
        '吞吐以正式窗口内发起且通过断言的请求数除以秒数，P99 用成功样本最近秩。'
        ' [CSV](feed_params.csv) · [JMX](feed_test.jmx)',
        '- 两组共用 JAR、热度收集线程和 TTL 批处理线程。读线程按 ID 合并热度事件，窗口处理后经 4 秒、20,000 键'
        '的 Caffeine 冷却提交 Redis 任务。等待热度 ID 上限 2,048，Redis 队列最多 8 批，每批最多 256 个 ID。'
        'Lua 一次完成整批 TTL 比较与续期。 [实现设计](DESIGN_OPT.md) · [Redis TTL](https://redis.io/docs/latest/commands/ttl/) · '
        '[Spring Data Redis Lua](https://docs.spring.io/spring-data/redis/reference/redis/scripting.html)',
        '- 严格 L1 整页命中指当前 Feed 请求在响应前没有同步访问 Redis。'
        '后台 Redis Lua 调用单独计数，登录态点赞收藏查询仍计入同步访问。'
        '同步访问点包括 Redis 方法和计数服务调用，每次重建内部可能使用多条命令。'
        '异步 submitted / executed / dropped 按 ID 工作项计数，throttled 按冷却挡住的合并后候选计数。'
        'dropped 含热度入队满和 Redis 批次拒绝；Redis 运行失败另计。'
        '清零前排空请求及后台队列，并保留缓存和热度窗口。',
        f'- 每次重建 App。阶梯预热每轮 {env["warmupSecondsPerAttempt"]} 秒，复测 {repeat["warmupSeconds"]} 秒。'
        '用末尾两个窗口检查吞吐相差 ≤15%、L1 页命中率相差 ≤5 个百分点、零业务错误。'
        'L2 样本足够时检查条件命中率相差 ≤5 个百分点，否则比较摊到 Feed 请求的 L2 未命中率（差 ≤0.25 个百分点）。'
        'App CPU 100% 对应一核。GC 暂停取 JVM 日志 STW 事件，保留 `jstat -gcutil`。'
        '同步 Redis 与 DTO 到响应写出耗时均按 1/32 请求采样。', '',
        '## 阶段一 | 并发阶梯', '',
        table(COLS, [row(t, prefix) for t in ladder]), '',
        f'两组均零错误且窗口对账合格的档位 {selection["zeroErrorThreads"]}，'
        f'两组均通过预热判稳的档位 {selection["qualifiedThreads"]}。'
        f'同档选择 {selection["threads"] or "—"} 线程。'
        '拐点采用首个满足阈值的相邻区间，吞吐相对增幅除以并发相对增幅 ≤40%，'
        '或吞吐增幅低于 15% 且 P99 上升至少 50%。', '',
    ]
    for site in selection.get('twoLevelTransientPlateaus', ()):
        lines.extend([f'两级缓存 {site["left"]} → {site["right"]} 线程一度出现吞吐平台，'
                      '更高的合格档随后超过该档 20%，因此以较高区间复核容量。', ''])
    for t in ladder:
        if t['errorsAll']:
            observed = error_kinds(results / t['dir'] / 'samples.jtl')
            detail = '，'.join(f'{count} 次 `{name}`' for name, count in observed.most_common(3))
            lines.extend([f'- {t["mode"]} {t["threads"]} 线程档有 {detail or str(t["errorsAll"]) + " 次失败"}。 '
                          f'[该档 JTL]({prefix}/{t["dir"]}/samples.jtl)', ''])
        if not t['warmupStable']:
            windows = read(results / t['dir'] / 'warmup.json')[-1]['windows']
            qps_windows = ' → '.join(num(w['effectiveQps']) for w in windows)
            lines.extend([f'- {t["mode"]} {t["threads"]} 线程档末轮预热两段为 {qps_windows} QPS。'
                          f'未通过预热判稳。 [预热记录]({prefix}/{t["dir"]}/warmup.json)', ''])

    lines.extend(['## 阶段二 | 同档三轮复测', '',
                  table(['轮次', *COLS], [[t['repeat'], *row(t, prefix)] for t in steady]), '',
                  '顺序为 A/B、B/A、A/B，每轮独立预热和排空。', ''])
    if paired:
        keys = (('有效 QPS', 'effectiveQps', num), ('P99 (ms)', 'p99Ms', lambda x: num(x, 0)),
                ('L1 严格整页命中率', 'l1FullRate', pct), ('热门 L1 严格整页命中率', 'hotL1FullRate', pct),
                ('同步 Redis 访问点 / 请求', 'redisCallsPerRequest', lambda x: num(x, 3)),
                ('DTO 后至 Servlet 退出均耗时 (ms)', 'dtoToResponseMeanMs', lambda x: num(x, 3)),
                ('App CPU 峰值', '', lambda x: num(x) + '%'),
                ('GC 总暂停 (ms)', 'gcTotalPauseMs', num))
        rows = [[label, *(format_value(med(group, field) if field else
                                      median(cpu(t, 'app', 'peakPct') for t in group)) for group in arms)]
                for label, field, format_value in keys]
        for field in ('submitted', 'executed', 'throttled', 'dropped', 'failed', 'batches', 'renewed'):
            rows.append([f'异步 {field}', *(num(median(t['asyncRenewal'][field] for t in group), 0) for group in arms)])
        qa, qb = (med(group, 'effectiveQps') for group in arms)
        pa, pb = (med(group, 'p99Ms') for group in arms)
        share = med(arms[1], 'l1FullRate')
        ratios = [b['effectiveQps'] / a['effectiveQps'] for a, b in
                  zip(*(sorted(group, key=lambda t: t['repeat']) for group in arms))]
        late_qa, late_qb = (median(sum(t['qps10s'][-3:]) / 3 for t in group) for group in arms)
        lines.extend([table(['三轮中位数', REDIS, TWO], rows), '',
                      f'两级缓存有效 QPS 为 {qb / qa:.2f} 倍（{qb / qa - 1:+.1%}），'
                      f'P99 变化 {pb / max(pa, 1) - 1:+.1%}。各对吞吐比 '
                      f'{", ".join(f"{ratio:.2f}" for ratio in ratios)}。', '',
                      table(['轮次', '模式', '正式窗口的每 10 秒 QPS', '宿主机峰值 CPU'],
                            [[t['repeat'], t['mode'], ' / '.join(num(q) for q in t['qps10s']),
                              num(t['hostPeakCpuPct']) + '%'] for t in steady]), '',
                      f'预热和正式阶段分别启动 JMeter，正式窗口包含建连与客户端启动波动。'
                      f'只看后 30 秒的吞吐中位数为 {late_qa:,.1f} / {late_qb:,.1f} QPS'
                      f'（两级缓存为 {late_qb / late_qa:.2f} 倍）。主结论使用完整 60 秒。', ''])
    else:
        lines.extend(['当前合格轮次尚不足以计算两组三轮中位数。', ''])

    if selection['upperThreads'] is not None:
        lines.extend(['## 两级缓存额外容量复测', '',
                      f'选择 {selection["upperThreads"]} 线程档。'
                      '阶梯右移证据来自更晚的合格拐点或高档持续吞吐增长；接近最高吞吐 ±3% 的档优先取较低 P99。', '',
                      table(['轮次', *COLS], [[t['repeat'], *row(t, prefix)] for t in upper]), ''])
        if len(upper) == 3:
            upper_qps, upper_p99 = med(upper, 'effectiveQps'), med(upper, 'p99Ms')
            lines.extend([f'该档 3 轮均零错误，有效 QPS 中位数 {upper_qps:,.1f}，'
                          f'P99 中位数 {upper_p99} ms。', ''])
            if paired:
                best_threads, best_qps, best_p99 = (
                    (selection['upperThreads'], upper_qps, upper_p99) if upper_qps >= qb
                    else (selection['threads'], qb, pb)
                )
                lines.extend([f'本次三轮复测中，两级缓存的最高有效 QPS 中位数在 {best_threads} 线程取得，'
                              f'为 {best_qps:,.1f} QPS，P99 {best_p99} ms。', ''])
                lines.extend([f'两级缓存由 {selection["threads"]} 加至 {selection["upperThreads"]} 线程，'
                              f'有效 QPS 中位数变化 {upper_qps / qb - 1:+.1%}，'
                              f'P99 由 {pb} ms 变为 {upper_p99} ms。', ''])
        if (results / 'upper-environment.json').exists():
            lines.extend([f'[容量复测环境复核]({prefix}/upper-environment.json)', ''])
    else:
        lines.extend(['## 两级缓存容量复核', '',
                      ('较高的合格档已超过同并发档吞吐 20%，等待容量补测。' if needs_capacity_review
                       else '阶梯数据未满足明显右移判据，容量表采用已记录的阶梯档。'), ''])
    rejected = [t for t in trials if t['phase'].startswith('rejected-')]
    if rejected:
        lines.extend(['## 未纳入中位数的轮次', '',
                      table(['轮次', *COLS], [[t['repeat'], *row(t, prefix)] for t in rejected]), ''])

    lines.extend(['## 新拐点与长尾归因', ''])
    for mode, key in ((REDIS, 'redisKnees'), (TWO, 'twoLevelKnees')):
        lines.extend('- ' + note for note in knee_notes(ladder, selection, mode, key))
    lines.append('')
    if steady:
        measurements = [(mode, tail(group), group) for mode, group in zip((REDIS, TWO), arms) if group]
        lines.extend([
            table(['模式', '采样长尾 / 全部长尾', '路径', '客户端 (ms)', 'App 入口至 DTO (ms)',
                   '其中同步 Redis (ms)', '其中 MySQL (ms)', 'DTO 之外 (ms)',
                   'DTO 至 Servlet 退出均值 (ms)', '与 GC 重叠'],
                  [[mode, f'{obs["samples"]} / {obs["total"]}', obs['routes'], num(obs['client']),
                    num(obs['feed']), num(obs['redis']), num(obs['db']), num(obs['residual']),
                    num(med(group, 'dtoToResponseMeanMs'), 3), obs['overlap']]
                   for mode, obs, group in measurements]), '',
            '达到各轮 P99 的成功样本为长尾，包含同毫秒并列。长尾耗时列为样本中位数。'
            'DTO 到 Servlet 退出覆盖 Jackson 序列化和响应写出，客户端残差还覆盖端口转发、入站排队等。'
            '现有数据以阶段耗时归因，Jackson 的独立 CPU 份额未单独采样。', '',
        ])
    http_path = results / 'tail-http.json'
    if http_path.exists():
        http = read(http_path)
        lines.extend([
            table(['档位', '采样长尾', '客户端 (ms)', '至首字节 (ms)', '首字节后 (ms)', '建连 (ms)',
                   'JMeter CPU 中位数'],
                  [[f'[{r["dir"]}]({prefix}/{r["dir"]}/summary.json)', r['samples'],
                    num(r['clientElapsedMs']), num(r['firstByteMs']), num(r['afterFirstByteMs']),
                    num(r['connectMs']), num(r['jmeterCpuMedianPct']) + '%'] for r in http]), '',
            '上表取同批长尾请求的各项中位数。JMeter 至首字节包括客户端、端口转发、排队及服务端处理。'
            f' [HTTP 分段原始汇总]({prefix}/tail-http.json)', '',
        ])
        if paired:
            late_p99 = [med([r for r in http if r['phase'] == 'steady' and r['mode'] == mode], 'last30P99Ms')
                        for mode in (REDIS, TWO)]
            lines.extend([f'同档后 30 秒 P99 中位数为单 Redis {num(late_p99[0], 0)} ms、'
                          f'两级缓存 {num(late_p99[1], 0)} ms。', ''])
    lines.extend(['## 简历成句', ''])
    if paired:
        latency = (f'P99 由 {pa:.0f} ms 降至 {pb:.0f} ms' if pb < pa else
                   f'P99 由 {pa:.0f} ms 升至 {pb:.0f} ms' if pb > pa else f'P99 为 {pb:.0f} ms')
        lines.extend([
            f'> 4C8G 单实例匿名热点 Feed 压测下，两级缓存有效 QPS 达单 Redis 的 {qb / qa:.2f} 倍'
            f'（{qb:,.0f} QPS），{latency}，L1 整页命中率 {pct(share, 2)}。', '',
        ])
    else:
        lines.extend(['待两组三轮合格后生成简历文案。', ''])
    lines.extend(['## 原始数据与验证', '',
                  f'每档保存独立 JTL、`stats.json`、`reset.json`、容器限额、CPU、jstat、GC、'
                  f'Redis 命令差分与预热记录。 [原始数据]({prefix}/) · [复跑说明](README_OPT.md)', ''])
    (HERE / 'REPORT_OPT.md').write_text('\n'.join(lines), encoding='utf-8')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('results', type=Path)
    write_report(parser.parse_args().results.resolve())
