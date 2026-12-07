# 首页 Timeline Feed 缓存对照压测报告

**已完成阶梯与同档稳态复测。** 开始时间 2026-11-26T23:05:54+08:00。 [环境快照](results/4c8g-20261126/environment.json) · [全部档位数据](results/4c8g-20261126/trials.json)

## 环境与部署拓扑

- **App** 单实例运行于 Docker Desktop Linux 后端。Docker `NanoCpus=4000000000`，`Memory=8589934592` 字节。容器内 `cpu.max=400000 100000`，`memory.max=8589934592`，`memory.swap.max=0`。有效 CPU 集 `0-3`，Temurin 21，G1，`-Xms2g -Xmx4g`。 [进程与 cgroup 核验](results/4c8g-20261126/ladder-00-REDIS_ONLY-50/limits.json) · [Docker CPU 与内存限额](https://docs.docker.com/engine/containers/resource_constraints/)
- **Redis 与 MySQL** 分别运行于同一 Docker VM 的独立容器，CPU 集 `4-5`，通过容器私有网络连接 App。MySQL 8.4.13，Redis 7.4.12。Docker VM 有 6 个 vCPU、15.6 GiB 内存。
- **JMeter** `apache-jmeter-5.6.3` 在 Windows-10-10.0.26200-SP0 宿主机独立 Java 进程运行，使用 `127.0.0.1:18089` 访问 App。宿主机 16 个逻辑 CPU。Windows、WSL2 和 Docker 端口转发都在端到端测量范围内。
- 两组使用同一个后端 JAR、`no-ai` 配置和 WARN 日志。Kafka 消费停用。Elasticsearch 和 Canal 未部署，启动日志保留连接失败记录。Feed 查询使用 MySQL 和 Redis。
- 隔离库内有 5,000 条已发布公开知文。全部 50 个键经真实 Feed 预热，逐页核对 20 个预期 ID、页码和 hasMore。CSV 20,000 行，前 10 页各 1,600 行（80%），其余 40 页各 100 行（20%），固定种子 20261126 打散，由 JMeter 各线程共享循环。 [造数 SQL](seed.sql) · [热点 CSV](feed_params.csv)

## 接口与指标口径

- `GET /api/v1/knowposts/feed?page=&size=` 允许匿名，也可携带 Bearer JWT。页码下限 1，页长 1–50，默认 20。本次匿名发压，断言 HTTP 200、正确的 `page/size/hasMore`、满 20 条的 `items`及首项 ID 类型。该接口成功时直接返回 `FeedPageResponse`，没有数值业务码字段。失败与空页计入错误。 [JMeter 组件文档](https://jmeter.apache.org/usermanual/component_reference.html)
- L1 以 `feed:public:{size}:{page}:v1` 缓存整页 DTO，15 秒后过期，最多 1,000 页。L2 按小时槽存储页 ID 和 `hasMore`，MGET 读取 `feed:item:{id}` 后逐条查询 Redis 计数。两组均保留原 TTL、条目续期和 DB 回源。Redis 原有 LPUSH 造成页内顺序与 MySQL 相反，预热核对 ID 集合。
- **L1 严格整页命中率**为 `l1FullHits / totalRequests`。L1 页命中后仍逐条读 Redis TTL，登录态还会查询点赞与收藏，因此另报 `l1PageHits / totalRequests` 及热门子集。**L2 命中率**为 `l2FullHits / l2Entered`，包含单航班等待后从 Redis 成功拼页的请求。`dbFallbacks` 按实际调用 MySQL 分页的请求数计。
- Redis 均耗时按 1/32 请求中同步 Redis 访问点耗时与调用次数计算。计数服务调用算一个访问点，SDS 重建可能发多条命令。独立 Redis 的 `INFO commandstats` 差分扣除 INFO，仍含少量后台与健康检查命令。P95/P99 采用成功样本最近秩，有效 QPS 用窗口内发起且最终通过断言的样本数除以窗口秒数。
- 每档每轮预热 30 秒，比较末尾两个窗口。要求吞吐差 ≤15%、常规 L1/L2 命中率差 ≤5 个百分点、零业务错误。请求排空后 `POST /benchmark/stats/reset` 交换计数器并保留缓存。正式发压 60 秒，JMeter Non-GUI 使用 HTTP Keep-Alive，预热与正式阶段分别启动进程。App CPU 的 100% 对应一核，GC 暂停取 JVM 统一日志中的 STW 事件，并保留 `jstat -gcutil -t` 采样。 [Docker CPU 指标](https://docs.docker.com/reference/cli/docker/container/stats) · [JDK 21 jstat](https://docs.oracle.com/en/java/javase/21/docs/specs/man/jstat.html)

## 阶段一 | 并发阶梯

| 模式 | 并发数 | 有效 QPS | P95 (ms) | P99 (ms) | 错误率 | L1 整页命中率 | L2 命中率 | DB 回源数 | Redis 均耗时 (ms) | App CPU 峰值 | GC 暂停次数 / 总和 / 最大 | 口径检查 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| [REDIS_ONLY](results/4c8g-20261126/ladder-00-REDIS_ONLY-50/summary.json) | 50 | 2522.3 | 27 | 37 | 0.00% (0) | 0.00% | 99.98% | 37 | 0.393 | 301.1% | 28 次 / 126.2 / 8.6 ms | 通过 |
| [REDIS_ONLY](results/4c8g-20261126/ladder-00-REDIS_ONLY-100/summary.json) | 100 | 2412.2 | 65 | 98 | 0.00% (0) | 0.00% | 99.97% | 50 | 0.859 | 319.3% | 27 次 / 145.4 / 9.9 ms | 通过 |
| [REDIS_ONLY](results/4c8g-20261126/ladder-00-REDIS_ONLY-200/summary.json) | 200 | 2278.3 | 118 | 165 | 0.00% (0) | 0.00% | 99.97% | 41 | 1.820 | 322.6% | 25 次 / 169.8 / 8.7 ms | 通过 |
| [REDIS_ONLY](results/4c8g-20261126/ladder-00-REDIS_ONLY-300/summary.json) | 300 | 2184.9 | 225 | 391 | 0.07% (97) | 0.00% | 99.97% | 42 | 1.967 | 352.2% | 25 次 / 239.9 / 46.9 ms | 待复核 |
| [TWO_LEVEL](results/4c8g-20261126/ladder-00-TWO_LEVEL-50/summary.json) | 50 | 1759.3 | 50 | 90 | 0.00% (0) | 0.00% | 92.37% | 35 | 0.975 | 302.6% | 12 次 / 169.9 / 28.7 ms | 待复核 |
| [TWO_LEVEL](results/4c8g-20261126/ladder-00-TWO_LEVEL-100/summary.json) | 100 | 1824.8 | 90 | 129 | 0.00% (0) | 0.00% | 92.35% | 41 | 2.048 | 318.6% | 10 次 / 91.5 / 16.3 ms | 待复核 |
| [TWO_LEVEL](results/4c8g-20261126/ladder-00-TWO_LEVEL-200/summary.json) | 200 | 1777.6 | 185 | 284 | 0.00% (0) | 0.00% | 96.36% | 37 | 4.021 | 323.2% | 10 次 / 100.3 / 15.5 ms | 待复核 |
| [TWO_LEVEL](results/4c8g-20261126/ladder-00-TWO_LEVEL-300/summary.json) | 300 | 2158.7 | 222 | 322 | 0.07% (95) | 0.00% | 96.35% | 35 | 3.948 | 332.4% | 12 次 / 111.7 / 14.3 ms | 待复核 |

**档位选择** 补充预热后复核拐点附近两组均零错误的并发档。阶梯中两组均零错误的档位 [50, 100, 200]。选中 50 线程。相邻档的 QPS 相对增幅除以并发相对增幅 ≤40%，或 QPS 增幅低于 15% 且 P99 增幅 ≥50%，判为进入拐点区间。

- REDIS_ONLY 300 线程档记录 97 次 `Non HTTP response message: Connect to 127.0.0.1:18089 [/127.0.0.1] failed: Connection refused: getsockopt`。客户端未送达 App 的错误仍计入错误率。 [该档 JTL](results/4c8g-20261126/ladder-00-REDIS_ONLY-300/samples.jtl)

- TWO_LEVEL 50 线程档预热未判稳，末轮两段有效吞吐 1,508 → 2,012 QPS。 [预热窗口](results/4c8g-20261126/ladder-00-TWO_LEVEL-50/warmup.json)

- TWO_LEVEL 100 线程档预热未判稳，末轮两段有效吞吐 1,388 → 1,697 QPS。 [预热窗口](results/4c8g-20261126/ladder-00-TWO_LEVEL-100/warmup.json)

- TWO_LEVEL 200 线程档预热未判稳，末轮两段有效吞吐 1,351 → 1,711 QPS。 [预热窗口](results/4c8g-20261126/ladder-00-TWO_LEVEL-200/warmup.json)

- TWO_LEVEL 300 线程档记录 95 次 `Non HTTP response message: Connect to 127.0.0.1:18089 [/127.0.0.1] failed: Connection refused: getsockopt`。客户端未送达 App 的错误仍计入错误率。 [该档 JTL](results/4c8g-20261126/ladder-00-TWO_LEVEL-300/samples.jtl)

## 阶段二 | 同档稳态复测

| 轮次 | 模式 | 并发数 | 有效 QPS | P95 (ms) | P99 (ms) | 错误率 | L1 整页命中率 | L2 命中率 | DB 回源数 | Redis 均耗时 (ms) | App CPU 峰值 | GC 暂停次数 / 总和 / 最大 | 口径检查 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | [REDIS_ONLY](results/4c8g-20261126/recheck-01-REDIS_ONLY-50-attempt1/summary.json) | 50 | 1982.7 | 48 | 71 | 0.00% (0) | 0.00% | 99.96% | 47 | 0.500 | 340.2% | 24 次 / 139.0 / 16.3 ms | 通过 |
| 1 | [TWO_LEVEL](results/4c8g-20261126/recheck-01-TWO_LEVEL-50-attempt2/summary.json) | 50 | 3198.3 | 26 | 38 | 0.00% (0) | 0.00% | 93.01% | 29 | 0.552 | 305.3% | 20 次 / 113.2 / 22.5 ms | 通过 |
| 2 | [TWO_LEVEL](results/4c8g-20261126/recheck-02-TWO_LEVEL-50-attempt1/summary.json) | 50 | 1975.2 | 39 | 56 | 0.00% (0) | 0.00% | 91.48% | 38 | 0.931 | 294.5% | 11 次 / 85.2 / 14.4 ms | 通过 |
| 2 | [REDIS_ONLY](results/4c8g-20261126/recheck-02-REDIS_ONLY-50-attempt1/summary.json) | 50 | 1346.2 | 57 | 78 | 0.00% (0) | 0.00% | 99.94% | 45 | 0.736 | 297.9% | 18 次 / 126.0 / 28.2 ms | 通过 |
| 3 | [REDIS_ONLY](results/4c8g-20261126/recheck-03-REDIS_ONLY-50-attempt1/summary.json) | 50 | 1781.3 | 50 | 77 | 0.00% (0) | 0.00% | 99.96% | 44 | 0.559 | 339.3% | 23 次 / 180.9 / 25.8 ms | 通过 |
| 3 | [TWO_LEVEL](results/4c8g-20261126/recheck-03-TWO_LEVEL-50-attempt1/summary.json) | 50 | 3193.1 | 25 | 38 | 0.00% (0) | 0.00% | 91.29% | 39 | 0.573 | 302.4% | 18 次 / 87.4 / 8.5 ms | 通过 |

拐点附近两模式在阶梯阶段均为零业务错误。补充复测每轮连续预热 60 秒，比较末尾两个 15 秒窗口，以覆盖 L1 TTL。两段各有至少 200 次 L2 访问时检查条件命中率差 ≤5 个百分点，低覆盖时检查每个 Feed 请求分摊的 L2 未命中率差 ≤0.25 个百分点。吞吐和常规 L1 稳定门槛沿用阶梯口径。模式按 A/B、B/A、A/B 交替，每次复测重建 App 并独立预热、排空和清零。续跑启动同一 Compose 项目的数据服务，Redis 和 MySQL 在三对复测期间持续运行。 [补充测试环境](results/4c8g-20261126/continuation-environment.json)

探索及未通过复测保留如下。

| 轮次 | 模式 | 并发数 | 有效 QPS | P95 (ms) | P99 (ms) | 错误率 | L1 整页命中率 | L2 命中率 | DB 回源数 | Redis 均耗时 (ms) | App CPU 峰值 | GC 暂停次数 / 总和 / 最大 | 口径检查 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | [TWO_LEVEL](results/4c8g-20261126/recheck-01-TWO_LEVEL-50-attempt1/summary.json) | 50 | 2965.2 | 28 | 43 | 0.00% (0) | 0.00% | 89.81% | 44 | 0.620 | 307.3% | 16 次 / 89.7 / 14.5 ms | 待复核 |

| 三次独立测量中位数 | REDIS_ONLY | TWO_LEVEL |
| --- | --- | --- |
| 有效 QPS | 1781.3 | 3193.1 |
| P99 (ms) | 77 | 38 |
| L1 严格整页命中率 | 0.00% | 0.00% |
| 热门 L1 严格整页命中率 | 0.00% | 0.00% |
| Caffeine 页数据命中率 | 0.00% | 99.77% |
| 热门 Caffeine 页数据命中率 | 0.00% | 99.85% |
| L2 条件命中率 | 99.96% | 91.48% |
| Redis 访问点 / 请求 | 43.8 | 20.7 |
| Redis 实例命令差分 / 请求 | 43.8 | 20.7 |
| JMeter 进程 CPU (%) | 78.9 | 126.4 |

TWO_LEVEL 有效 QPS 为单 Redis 的 **1.79 倍**（+79.3%），P99 变化 **-50.6%**。这组结果对应匿名、每页 20 条、二八页键流量的闭环并发模型。

三对复测的有效 QPS 比值依次为 1.61, 1.47, 1.79。应用每请求 Redis 访问点中位数从 43.82 到 20.71（-52.8%）。Caffeine 省掉 Redis 页 ID、卡片 MGET 和逐条计数读取。按条目检查 Redis TTL 仍是主要剩余访问。

| 轮次 | 模式 | 每 10 秒有效 QPS（正式窗口） | 宿主机 CPU 峰值 |
| --- | --- | --- | --- |
| 1 | REDIS_ONLY | 1049.4 / 1663.6 / 2473.9 / 2361.7 / 2108.7 / 2238.7 | 83.4% |
| 1 | TWO_LEVEL | 2253.3 / 3593.5 / 3397.5 / 3480.6 / 3419.2 / 3045.6 | 86.6% |
| 2 | TWO_LEVEL | 1596.8 / 1896.5 / 1893.2 / 2073.2 / 2166.4 / 2225.1 | 83.4% |
| 2 | REDIS_ONLY | 862.7 / 1563.7 / 1329.8 / 1347.8 / 1407.9 / 1565.4 | 77.8% |
| 3 | REDIS_ONLY | 1004.0 / 1714.7 / 2017.0 / 1488.8 / 2141.0 / 2322.2 | 80.6% |
| 3 | TWO_LEVEL | 2526.5 / 3808.1 / 3254.6 / 2791.0 / 3419.8 / 3358.5 | 85.5% |

分段值供核对进程和连接重建后的吞吐波动。简历与主表仍使用完整 60 秒。

## 拐点与 P99 长尾

- 单 Redis 从 50 到 100 线程，有效 QPS 从 2522.3 到 2412.2（-4.4%），P99 从 37 到 98 ms。
- App CPU 中位数从 276.6% 到 295.3%，后档限流周期占 0.00%。App 的 4 核配额仍有余量。
- Redis CPU 中位数从 57.3% 到 56.2%。后一档平均 43.83 个 Redis 访问点/请求，平均访问点耗时从 0.393 到 0.859 ms，Redis 墙钟耗时占已采样长尾服务端 DTO 耗时的中位数为 99.78%。Redis 服务端 commandstats 平均 0.97 μs/命令。延迟瓶颈落在同步 Redis 访问链路，当前采样覆盖往返、排队和客户端调度。
- 后档 DB 回源 50/144,730（0.03%），GC 最长 9.9 ms，2/49 个长尾采样与 GC 暂停重叠。

| 模式 | 采样长尾 / 全部长尾 | 采样路径 | 客户端 (ms) | App 入口至 DTO (ms) | 其中 Redis (ms) | 其中 DB (ms) | DTO 之外 (ms) | 与 GC 重叠 |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| REDIS_ONLY | 93 / 3226 | L1 0 / L2 90 / DB 3 | 86.0 | 79.1 | 74.8 | 0.0 | 3.9 | 4 |
| TWO_LEVEL | 175 / 5258 | L1 161 / L2 11 / DB 3 | 49.0 | 40.9 | 37.8 | 0.0 | 7.0 | 8 |

各档取达到本档 P99 的成功样本，含同毫秒并列。单位为 ms 的列取已采样长尾的中位数。服务端计时从 Servlet Filter 到响应 DTO，剩余时间覆盖客户端、转发、进 Filter 前的等待和响应序列化。GC 重叠只表示时间关联。

- REDIS_ONLY 的长尾采样中，Redis 占 DTO 路径时间的中位数为 98.85%，DTO 之外耗时中位数 3.9 ms。
- TWO_LEVEL 的长尾采样中，Redis 占 DTO 路径时间的中位数为 99.13%，DTO 之外耗时中位数 7.0 ms。

## 简历成句

> 在单实例 4C8G、50 并发的匿名热点 Feed 压测中，验证 Caffeine + Redis 缓存方案，三次复测的有效 QPS 中位数达单 Redis 的 1.79 倍（3,193 QPS），P99 从 77 ms 降至 38 ms，Caffeine 页数据命中率 99.8%。

面试采用页数据命中率口径。每条知文的 Redis TTL 检查仍在请求路径上。

## 复现与原始证据

每档在 [results/4c8g-20261126](results/4c8g-20261126/) 保留 `samples.jtl`、`reset.json`、`stats.json`、`limits.json`、`warmup.json`、`jstat-gcutil.txt`、`gc.log`、`cpu.jsonl`、`redis-delta.json`、`quota-delta.json` 和 `summary.json`。 [运行说明](README.md)
