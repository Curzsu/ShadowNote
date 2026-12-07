# 首页 Feed 单 Redis 与 Caffeine + Redis 对照压测报告

**已完成。** 开始时间 2026-11-27T00:09:53+08:00。 [环境快照](results/4c8g-opt-20261127/environment.json) · [全部数据](results/4c8g-opt-20261127/trials.json) · [档位选择](results/4c8g-opt-20261127/selection.json)

## 环境与统计口径

- App 单实例位于 Docker Linux VM。`NanoCpus=4000000000`，`cpu.max=400000 100000`，`memory.max=8589934592`，`memory.swap.max=0`。有效 CPU 集 `0-3`，Temurin 21、G1 GC，堆 `-Xms2g -Xmx4g`。 [限额核验](results/4c8g-opt-20261127/ladder-00-REDIS_ONLY-50/limits.json) · [Docker 限额](https://docs.docker.com/engine/containers/resource_constraints/)
- MySQL 8.4.13、Redis 7.4.12 沿用原 Compose 项目，运行于 VM 内独立容器，CPU 集 `4-5`，复用 5,000 条夹具。`apache-jmeter-5.6.3` 运行于 Windows 宿主，访问 `127.0.0.1:18089`。
- 流量为匿名访问，20 条/页。共享同一份打散的 20,000 行 CSV，50 个实际页键，前 10 页占 80%。复用原版 Non-GUI JMX。断言 HTTP 200 和实际 `FeedPageResponse`，验证页码、页长、hasMore 和 20 个条目的结构。吞吐以正式窗口内发起且通过断言的请求数除以秒数，P99 用成功样本最近秩。 [CSV](feed_params.csv) · [JMX](feed_test.jmx)
- 两组共用 JAR、热度收集线程和 TTL 批处理线程。读线程按 ID 合并热度事件，窗口处理后经 4 秒、20,000 键的 Caffeine 冷却提交 Redis 任务。等待热度 ID 上限 2,048，Redis 队列最多 8 批，每批最多 256 个 ID。Lua 一次完成整批 TTL 比较与续期。 [实现设计](DESIGN_OPT.md) · [Redis TTL](https://redis.io/docs/latest/commands/ttl/) · [Spring Data Redis Lua](https://docs.spring.io/spring-data/redis/reference/redis/scripting.html)
- 严格 L1 整页命中指当前 Feed 请求在响应前没有同步访问 Redis。后台 Redis Lua 调用单独计数，登录态点赞收藏查询仍计入同步访问。同步访问点包括 Redis 方法和计数服务调用，每次重建内部可能使用多条命令。异步 submitted / executed / dropped 按 ID 工作项计数，throttled 按冷却挡住的合并后候选计数。dropped 含热度入队满和 Redis 批次拒绝；Redis 运行失败另计。清零前排空请求及后台队列，并保留缓存和热度窗口。
- 每次重建 App。阶梯预热每轮 60 秒，复测 60 秒。用末尾两个窗口检查吞吐相差 ≤15%、L1 页命中率相差 ≤5 个百分点、零业务错误。L2 样本足够时检查条件命中率相差 ≤5 个百分点，否则比较摊到 Feed 请求的 L2 未命中率（差 ≤0.25 个百分点）。App CPU 100% 对应一核。GC 暂停取 JVM 日志 STW 事件，保留 `jstat -gcutil`。同步 Redis 与 DTO 到响应写出耗时均按 1/32 请求采样。

## 阶段一 | 并发阶梯

| 模式 | 线程 | 有效 QPS | P99 (ms) | 错误率 | L1 严格整页命中率 | 同步 Redis 访问点 / 请求 | 异步队列丢弃 | App CPU 峰值 | GC 次数 / 总和 / 最大 | 检查 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [REDIS_ONLY](results/4c8g-opt-20261127/ladder-00-REDIS_ONLY-50/summary.json) | 50 | 1294.0 | 116 | 0.00% (0) | 0.00% | 23.039 | 0 | 349.4% | 12 / 194.3 / 90.7 ms | 通过 |
| [TWO_LEVEL](results/4c8g-opt-20261127/ladder-00-TWO_LEVEL-50/summary.json) | 50 | 3747.2 | 37 | 0.00% (0) | 99.70% | 0.083 | 0 | 304.4% | 13 / 147.9 / 31.6 ms | 通过 |
| [TWO_LEVEL](results/4c8g-opt-20261127/ladder-00-TWO_LEVEL-100/summary.json) | 100 | 4008.5 | 71 | 0.00% (0) | 99.68% | 0.087 | 0 | 287.4% | 16 / 125.6 / 38.0 ms | 通过 |
| [REDIS_ONLY](results/4c8g-opt-20261127/ladder-00-REDIS_ONLY-100/summary.json) | 100 | 3885.6 | 50 | 0.00% (0) | 0.00% | 23.013 | 0 | 325.1% | 36 / 191.7 / 8.4 ms | 通过 |
| [REDIS_ONLY](results/4c8g-opt-20261127/ladder-00-REDIS_ONLY-150/summary.json) | 150 | 3638.2 | 94 | 0.00% (0) | 0.00% | 23.013 | 0 | 330.6% | 33 / 218.6 / 9.1 ms | 通过 |
| [TWO_LEVEL](results/4c8g-opt-20261127/ladder-00-TWO_LEVEL-150/summary.json) | 150 | 10543.8 | 35 | 0.00% (0) | 99.82% | 0.047 | 0 | 308.3% | 36 / 162.6 / 10.4 ms | 通过 |
| [TWO_LEVEL](results/4c8g-opt-20261127/ladder-00-TWO_LEVEL-200/summary.json) | 200 | 10185.8 | 49 | 0.00% (0) | 99.80% | 0.050 | 0 | 323.7% | 34 / 169.4 / 10.5 ms | 通过 |
| [REDIS_ONLY](results/4c8g-opt-20261127/ladder-00-REDIS_ONLY-200/summary.json) | 200 | 3933.4 | 99 | 0.00% (0) | 0.00% | 23.013 | 0 | 345.6% | 37 / 235.3 / 8.5 ms | 通过 |

两组均零错误且窗口对账合格的档位 [50, 100, 150, 200]，两组均通过预热判稳的档位 [50, 100, 150, 200]。同档选择 100 线程。拐点采用首个满足阈值的相邻区间，吞吐相对增幅除以并发相对增幅 ≤40%，或吞吐增幅低于 15% 且 P99 上升至少 50%。

两级缓存 50 → 100 线程一度出现吞吐平台，更高的合格档随后超过该档 20%，因此以较高区间复核容量。

## 阶段二 | 同档三轮复测

| 轮次 | 模式 | 线程 | 有效 QPS | P99 (ms) | 错误率 | L1 严格整页命中率 | 同步 Redis 访问点 / 请求 | 异步队列丢弃 | App CPU 峰值 | GC 次数 / 总和 / 最大 | 检查 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | [REDIS_ONLY](results/4c8g-opt-20261127/steady-01-REDIS_ONLY-100-attempt1/summary.json) | 100 | 4053.5 | 47 | 0.00% (0) | 0.00% | 23.013 | 0 | 322.6% | 37 / 174.3 / 9.6 ms | 通过 |
| 1 | [TWO_LEVEL](results/4c8g-opt-20261127/steady-01-TWO_LEVEL-100-attempt1/summary.json) | 100 | 10644.8 | 23 | 0.00% (0) | 99.83% | 0.044 | 0 | 301.6% | 38 / 151.9 / 21.7 ms | 通过 |
| 2 | [TWO_LEVEL](results/4c8g-opt-20261127/steady-02-TWO_LEVEL-100-attempt1/summary.json) | 100 | 10723.1 | 24 | 0.00% (0) | 99.84% | 0.043 | 0 | 302.6% | 40 / 178.2 / 16.7 ms | 通过 |
| 2 | [REDIS_ONLY](results/4c8g-opt-20261127/steady-02-REDIS_ONLY-100-attempt1/summary.json) | 100 | 4066.7 | 48 | 0.00% (0) | 0.00% | 23.013 | 0 | 347.5% | 38 / 192.9 / 8.2 ms | 通过 |
| 3 | [REDIS_ONLY](results/4c8g-opt-20261127/steady-03-REDIS_ONLY-100-attempt1/summary.json) | 100 | 4176.2 | 42 | 0.00% (0) | 0.00% | 23.013 | 0 | 326.0% | 39 / 183.3 / 8.4 ms | 通过 |
| 3 | [TWO_LEVEL](results/4c8g-opt-20261127/steady-03-TWO_LEVEL-100-attempt1/summary.json) | 100 | 10798.7 | 23 | 0.00% (0) | 99.85% | 0.041 | 0 | 315.2% | 39 / 154.3 / 18.8 ms | 通过 |

顺序为 A/B、B/A、A/B，每轮独立预热和排空。

| 三轮中位数 | REDIS_ONLY | TWO_LEVEL |
| --- | --- | --- |
| 有效 QPS | 4066.7 | 10723.1 |
| P99 (ms) | 47 | 23 |
| L1 严格整页命中率 | 0.00% | 99.84% |
| 热门 L1 严格整页命中率 | 0.00% | 99.88% |
| 同步 Redis 访问点 / 请求 | 23.013 | 0.043 |
| DTO 后至 Servlet 退出均耗时 (ms) | 0.316 | 0.173 |
| App CPU 峰值 | 326.0% | 302.6% |
| GC 总暂停 (ms) | 183.3 | 154.3 |
| 异步 submitted | 15000 | 15000 |
| 异步 executed | 15000 | 15000 |
| 异步 throttled | 1181391 | 1750433 |
| 异步 dropped | 0 | 0 |
| 异步 failed | 0 | 0 |
| 异步 batches | 399 | 239 |
| 异步 renewed | 15000 | 15000 |

两级缓存有效 QPS 为 2.64 倍（+163.7%），P99 变化 -51.1%。各对吞吐比 2.63, 2.64, 2.59。

| 轮次 | 模式 | 正式窗口的每 10 秒 QPS | 宿主机峰值 CPU |
| --- | --- | --- | --- |
| 1 | REDIS_ONLY | 3294.6 / 4296.6 / 4143.7 / 4199.0 / 4110.1 / 4277.2 | 79.0% |
| 1 | TWO_LEVEL | 6455.9 / 11341.4 / 11428.7 / 11375.4 / 11842.0 / 11425.6 | 87.0% |
| 2 | TWO_LEVEL | 6419.6 / 11832.1 / 11592.3 / 11416.4 / 11947.7 / 11130.6 | 87.0% |
| 2 | REDIS_ONLY | 3054.6 / 4273.7 / 4329.1 / 4268.3 / 4219.6 / 4255.1 | 77.1% |
| 3 | REDIS_ONLY | 3248.9 / 4256.2 / 4326.6 / 4390.2 / 4462.4 / 4372.8 | 77.4% |
| 3 | TWO_LEVEL | 6698.8 / 11595.7 / 11468.6 / 11828.5 / 11816.0 / 11384.6 | 86.5% |

预热和正式阶段分别启动 JMeter，正式窗口包含建连与客户端启动波动。只看后 30 秒的吞吐中位数为 4,247.7 / 11,547.7 QPS（两级缓存为 2.72 倍）。主结论使用完整 60 秒。

## 两级缓存额外容量复测

选择 150 线程档。阶梯右移证据来自更晚的合格拐点或高档持续吞吐增长；接近最高吞吐 ±3% 的档优先取较低 P99。

| 轮次 | 模式 | 线程 | 有效 QPS | P99 (ms) | 错误率 | L1 严格整页命中率 | 同步 Redis 访问点 / 请求 | 异步队列丢弃 | App CPU 峰值 | GC 次数 / 总和 / 最大 | 检查 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | [TWO_LEVEL](results/4c8g-opt-20261127/upper-01-TWO_LEVEL-150-attempt1/summary.json) | 150 | 6496.0 | 62 | 0.00% (0) | 99.75% | 0.066 | 0 | 325.4% | 25 / 144.6 / 16.7 ms | 通过 |
| 2 | [TWO_LEVEL](results/4c8g-opt-20261127/upper-02-TWO_LEVEL-150-attempt1/summary.json) | 150 | 5324.4 | 78 | 0.00% (0) | 99.77% | 0.062 | 0 | 290.4% | 21 / 388.8 / 245.3 ms | 通过 |
| 3 | [TWO_LEVEL](results/4c8g-opt-20261127/upper-03-TWO_LEVEL-150-attempt1/summary.json) | 150 | 7148.1 | 76 | 0.00% (0) | 99.87% | 0.037 | 0 | 266.7% | 24 / 108.7 / 11.8 ms | 通过 |

该档 3 轮均零错误，有效 QPS 中位数 6,496.0，P99 中位数 76 ms。

本次三轮复测中，两级缓存的最高有效 QPS 中位数在 100 线程取得，为 10,723.1 QPS，P99 23 ms。

两级缓存由 100 加至 150 线程，有效 QPS 中位数变化 -39.4%，P99 由 23 ms 变为 76 ms。

[容量复测环境复核](results/4c8g-opt-20261127/upper-environment.json)

## 新拐点与长尾归因

- REDIS_ONLY 由 100 到 150 线程，有效 QPS 3,885.6 → 3,638.2（-6.4%），P99 50 → 94 ms。App CPU 中位数 307.2% → 307.2%，后档峰值 330.6%，限流周期占 0.00%。采样的 App 总 CPU 仍有配额余量。
- REDIS_ONLY 拐点右档 Redis CPU 中位数 46.7%，同步 Redis 访问点 23.013/请求，访问点均耗时 0.901 → 1.562 ms。采样长尾的 Redis 耗时占 DTO 生成前耗时中位数 99.74%。长尾命中路径为 L1 0 / L2 64 / DB 1。同步 Redis 等待主导已采样的服务端长尾。
- REDIS_ONLY 拐点右档 DTO 就绪到 Servlet 退出均耗时 0.445 ms，长尾中客户端至 DTO 计时的剩余耗时中位数 5.8 ms。GC 最长 9.1 ms，3/65 个采样长尾与暂停重叠，DB 回源 38/218,293 次。JMeter 进程 CPU 中位数 116.2%，宿主 CPU 峰值 84.2%。
- TWO_LEVEL 由 150 到 200 线程，有效 QPS 10,543.8 → 10,185.8（-3.4%），P99 35 → 49 ms。App CPU 中位数 283.7% → 283.2%，后档峰值 323.7%，限流周期占 0.00%。采样的 App 总 CPU 仍有配额余量。
- TWO_LEVEL 拐点右档 Redis CPU 中位数 3.4%，同步 Redis 访问点 0.050/请求，访问点均耗时 0.947 → 1.406 ms。采样长尾的 Redis 耗时占 DTO 生成前耗时中位数 0.00%。长尾命中路径为 L1 175 / L2 26 / DB 4。采样长尾主要落在 DTO 计时之外。
- TWO_LEVEL 拐点右档 DTO 就绪到 Servlet 退出均耗时 0.269 ms，长尾中客户端至 DTO 计时的剩余耗时中位数 53.9 ms。GC 最长 10.5 ms，9/205 个采样长尾与暂停重叠，DB 回源 39/611,147 次。JMeter 进程 CPU 中位数 334.9%，宿主 CPU 峰值 86.4%。

| 模式 | 采样长尾 / 全部长尾 | 路径 | 客户端 (ms) | App 入口至 DTO (ms) | 其中同步 Redis (ms) | 其中 MySQL (ms) | DTO 之外 (ms) | DTO 至 Servlet 退出均值 (ms) | 与 GC 重叠 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| REDIS_ONLY | 230 / 7668 | L1 0 / L2 226 / DB 4 | 54.0 | 47.5 | 46.4 | 0.0 | 3.4 | 0.316 | 3 |
| TWO_LEVEL | 587 / 20441 | L1 499 / L2 86 / DB 2 | 27.0 | 0.2 | 0.0 | 0.0 | 24.0 | 0.173 | 52 |

达到各轮 P99 的成功样本为长尾，包含同毫秒并列。长尾耗时列为样本中位数。DTO 到 Servlet 退出覆盖 Jackson 序列化和响应写出，客户端残差还覆盖端口转发、入站排队等。现有数据以阶段耗时归因，Jackson 的独立 CPU 份额未单独采样。

| 档位 | 采样长尾 | 客户端 (ms) | 至首字节 (ms) | 首字节后 (ms) | 建连 (ms) | JMeter CPU 中位数 |
| --- | --- | --- | --- | --- | --- | --- |
| [ladder-00-REDIS_ONLY-150](results/4c8g-opt-20261127/ladder-00-REDIS_ONLY-150/summary.json) | 65 | 113.0 | 112.0 | 0.0 | 0.0 | 116.2% |
| [ladder-00-TWO_LEVEL-200](results/4c8g-opt-20261127/ladder-00-TWO_LEVEL-200/summary.json) | 205 | 58.0 | 49.0 | 9.0 | 0.0 | 334.9% |
| [steady-01-REDIS_ONLY-100-attempt1](results/4c8g-opt-20261127/steady-01-REDIS_ONLY-100-attempt1/summary.json) | 72 | 60.0 | 60.0 | 0.0 | 0.0 | 120.2% |
| [steady-01-TWO_LEVEL-100-attempt1](results/4c8g-opt-20261127/steady-01-TWO_LEVEL-100-attempt1/summary.json) | 188 | 27.0 | 24.0 | 0.0 | 0.0 | 320.9% |
| [steady-02-TWO_LEVEL-100-attempt1](results/4c8g-opt-20261127/steady-02-TWO_LEVEL-100-attempt1/summary.json) | 204 | 29.0 | 26.0 | 0.0 | 0.0 | 318.8% |
| [steady-02-REDIS_ONLY-100-attempt1](results/4c8g-opt-20261127/steady-02-REDIS_ONLY-100-attempt1/summary.json) | 80 | 55.0 | 55.0 | 0.0 | 0.0 | 120.0% |
| [steady-03-REDIS_ONLY-100-attempt1](results/4c8g-opt-20261127/steady-03-REDIS_ONLY-100-attempt1/summary.json) | 78 | 48.0 | 47.0 | 0.0 | 0.0 | 114.8% |
| [steady-03-TWO_LEVEL-100-attempt1](results/4c8g-opt-20261127/steady-03-TWO_LEVEL-100-attempt1/summary.json) | 195 | 26.0 | 25.0 | 0.0 | 0.0 | 306.9% |
| [upper-01-TWO_LEVEL-150-attempt1](results/4c8g-opt-20261127/upper-01-TWO_LEVEL-150-attempt1/summary.json) | 116 | 75.0 | 64.0 | 11.0 | 0.0 | 293.1% |
| [upper-02-TWO_LEVEL-150-attempt1](results/4c8g-opt-20261127/upper-02-TWO_LEVEL-150-attempt1/summary.json) | 111 | 89.0 | 64.0 | 29.0 | 0.0 | 238.6% |
| [upper-03-TWO_LEVEL-150-attempt1](results/4c8g-opt-20261127/upper-03-TWO_LEVEL-150-attempt1/summary.json) | 146 | 86.0 | 67.0 | 22.0 | 0.0 | 308.5% |

上表取同批长尾请求的各项中位数。JMeter 至首字节包括客户端、端口转发、排队及服务端处理。 [HTTP 分段原始汇总](results/4c8g-opt-20261127/tail-http.json)

同档后 30 秒 P99 中位数为单 Redis 41 ms、两级缓存 19 ms。

## 简历成句

> 4C8G 单实例匿名热点 Feed 压测下，两级缓存有效 QPS 达单 Redis 的 2.64 倍（10,723 QPS），P99 由 47 ms 降至 23 ms，L1 整页命中率 99.84%。

## 原始数据与验证

每档保存独立 JTL、`stats.json`、`reset.json`、容器限额、CPU、jstat、GC、Redis 命令差分与预热记录。 [原始数据](results/4c8g-opt-20261127/) · [复跑说明](README_OPT.md)
