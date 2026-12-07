# 知光点赞计数 Kafka A/B 压测方案

> 可直接交给执行者。请在知光工作区按本方案实现并运行隔离环境的 JMeter 压测，交付复跑命令、原始数据和中文报告。使用 `superpowers:executing-plans` 逐项执行。本文中的速率、时长和轮数是测试默认参数。

**目标**　量化把累加 Redis Hash 的操作从点赞接口移到 Kafka 消费端后，接口响应、计数追平速度和最终准确性有什么变化。

**范围**　走知光真实的 `POST /api/v1/action/like`。两组共用位图、Redis Hash 聚合桶、定长 String 快照和刷写任务。前一次 String 与 Hash 存储压测有独立的对照组和结果。

**工具**　复用本机 JMeter 5.6.3 命令行和 Java 21，在独立的 Docker Compose 环境运行知光后端、Redis 7.4、Kafka 3.9.1 及后端所需依赖。

## A/B 唯一变量

| 组别 | Bitmap 状态变化后 | 点赞总数如何更新 |
|---|---|---|
| A · Kafka | 知光现有路径异步调用 `KafkaTemplate.send`，`counter-agg` 消费者对聚合桶执行 `HINCRBY` | 同一个定时任务合并 Hash 增量，通过 Lua 更新定长 String |
| B · 直接写 Redis | 点赞请求线程对相同的聚合桶执行 `HINCRBY`，完成后继续原有业务流程 | 同一个定时任务合并 Hash 增量，通过 Lua 更新定长 String |

两组都按 JWT 用户 ID 修改分片位图，只有状态发生变化才提交增量。两组都保留本地事件监听器、作者获赞数更新、Feed 索引检查和接口的 `liked` 状态回读。准备相同的测试笔记和作者，Feed 索引初始为空，两组都按冷 Feed 缓存场景解释。定时任务的 `fixedDelay=1000` 表示上一轮刷写结束后再等约 1 秒，快照实际延迟还取决于消费和刷写耗时。

当前生产者调用 `send(topic, payload)`，没有传实体分区键。本测试为 `counter-events` 显式创建 1 个分区、1 个副本，记录生产者和消费者参数。两组均运行同一套依赖服务，B 仅在被测计数路径中跳过 Kafka。保持后端实例数为 1，Redis AOF 配置与项目 Compose 一致。关闭本测试无关的 Canal 桥接和 Kafka 计数回放消费者，两组用相同配置。

代码依据见 [点赞接口](../../../zhiguang_be/src/main/java/com/tongji/counter/api/ActionController.java#L34)、[位图修改与事件发布](../../../zhiguang_be/src/main/java/com/tongji/counter/service/impl/CounterServiceImpl.java#L113)、[Kafka 生产者](../../../zhiguang_be/src/main/java/com/tongji/counter/event/CounterEventProducer.java#L27)、[聚合任务](../../../zhiguang_be/src/main/java/com/tongji/counter/event/CounterAggregationConsumer.java#L51) 和 [本地事件监听器](../../../zhiguang_be/src/main/java/com/tongji/knowpost/listener/FeedCacheInvalidationListener.java#L65)。

## 文件与接口

| 文件 | 用途 |
|---|---|
| `benchmarks/kafka-like-counters/compose.bench.yaml` | 独立的测试服务、数据目录和回环端口 |
| `benchmarks/kafka-like-counters/likes.jmx` | 调用真实点赞接口，支持压测计划、重复种子、JWT CSV 和笔记 ID 参数 |
| `benchmarks/kafka-like-counters/fixtures.py` | 创建测试笔记、作者、用户、JWT 和快照，校验 Redis 状态 |
| `benchmarks/kafka-like-counters/observe.py` | 持续采集快照、聚合桶和 Kafka offset，生成时间序列 |
| `benchmarks/kafka-like-counters/run.ps1` | 串行切换 A/B，执行冒烟与正式轮次，生成汇总。提供 `-Phase smoke` 与 `-Phase full`，支持 `-JMeterHome` 和 `-Results` |
| `benchmarks/kafka-like-counters/results/<run-id>/` | 环境清单、每轮 JTL、时间序列、运行日志、汇总 CSV 和报告 |

### 1. 实现隔离环境中的 B 组

- [ ] 用独立的 Compose project 名 `zhiguang-like-bench-<run-id>` 和全新数据卷启动同一份待测后端。以项目 Compose 为模板准备 MySQL、Redis、Kafka 和 Elasticsearch，后端采用 `no-ai` profile、`canal.enabled=false`、`counter.rebuild.enabled=false`。后端默认发布到 `127.0.0.1:18089`，Redis 和 Kafka 的观测端口也只绑定本机。测试栈用自己的配置、JWT 密钥和数据库数据。记录实际端口、源码版本、镜像 ID、Redis 持久化和 Kafka 参数。执行 `GET /actuator/health`，确认必要依赖就绪。
- [ ] 在压测用的后端副本里，将 `CounterAggregationConsumer.onMessage` 的 Hash 累加操作提取到 `CounterHashAccumulator.accumulate(CounterEvent event)`，使用现有的 key、field 和 delta 构造逻辑。A 在累加成功后仍由消费者确认位点。设置 `counter.benchmark.transport=kafka|direct`，默认 `kafka`。`CounterEventProducer.publish` 在 A 保持异步发送，在 B 内联调用同一个 `accumulate`。B 的 Redis 写异常沿 HTTP 错误路径返回，报告时核对对应位图。两组都沿用 `CounterAggregationConsumer.flush()`。用相同的轻量计数器记录每篇测试笔记的 Hash 累加成功次数和快照增量写入次数。A 额外用发送回调记录成功与失败，接口流程无需等待回调。计数器只记录数量，避免逐请求写日志。
- [ ] 用真实 HTTP 和 JWT 冒烟。以 3 个不同测试用户各点一次赞，重复提交一次其中某个用户的请求。两组均应得到 3 个 `changed=true, liked=true` 和 1 个 `changed=false, liked=true`，最终位图与快照均为 3。A 的 topic 应新增 3 条计数事件且成功消费，B 的 topic 增量应为 0。再用一轮取消点赞冒烟验证 `-1` 会经过各自路径并正确刷写。
- [ ] A 正式发压前确认 `counter-agg` 已获得 `counter-events` 的分区分配，并用预热笔记完成一条可观测链路。当前 `auto-offset-reset=latest`。新组未就绪时过早送入的首批事件可能被跳过，应先解决就绪问题再采集性能数据。

### 2. 准备相同的请求和初始数据

- [ ] 在独立 MySQL 数据库创建同一个测试作者、预热笔记、正式笔记和测试用户。用本次环境的临时 RSA 密钥提前为测试用户签发 `RS256` Access Token，保留真实 JWT 校验，准备与两组相同的 `uid,token` 行。正式的登录、发验证码和签发 JWT 操作放在计时窗口之外。保证两组都用有效期覆盖全轮的令牌，JTL 只记录测试 UID，不包含令牌或凭证。
- [ ] 默认准备 20,000 个不同的用户。第 `i` 个用户取 `uid = (i % 4) * 32768 + (i // 4) + 1`，其中 `i` 从 0 开始，按此顺序生成 JWT CSV。作者使用独立 ID。同一轮每个用户对正式笔记只点赞一次。两组用同样的用户池、热笔记、请求体 `{"entityType":"knowpost","entityId":"<TEST_NOTE_ID>"}`、HTTP 连接与 5 秒超时，关闭自动重试。以原生 `changed` 结果计有效操作。
- [ ] 每轮恢复相同的 Redis 初值，再为本轮笔记直接写 `cnt:v1:knowpost:<id>` 的 20 个零字节。验证点赞位图为空、`agg:v1:knowpost:<id>` 的字段 `1` 为空、String 长度为 20。点赞位在偏移 4 处，按 4 字节无符号大端序读取。预热使用另一篇笔记，预热结束等它的聚合完成再发正式流量。每轮重置仅针对隔离测试环境，记录本轮 A 的 Kafka 起始 offsets。
- [ ] 采样程序通过 Redis `GET` 直接读取快照字节，用 `HGET` 读取待刷增量。整个采样过程使用只读 Redis 命令，避免调用缺失时会触发 `BITCOUNT` 重建并清理聚合字段的业务读取接口。

依据见 [JWT 声明](../../../zhiguang_be/src/main/java/com/tongji/auth/token/JwtService.java#L79)、[位图分片规则](../../../zhiguang_be/src/main/java/com/tongji/counter/schema/BitmapShard.java#L9)、[计数槽位](../../../zhiguang_be/src/main/java/com/tongji/counter/schema/CounterSchema.java#L18) 和 [快照重建](../../../zhiguang_be/src/main/java/com/tongji/counter/service/impl/CounterServiceImpl.java#L138)。

### 3. 用同样的外部到达速率发压

使用 JMeter 的 Open Model Thread Group。每个到达的模拟用户取一次共享 CSV 中的未使用账号，只发一个点赞请求。相同配对使用相同的随机种子。按 JTL 中的请求开始时间核验实际到达速率，同时记录完成速率和在途请求。采集前预留足够的账号，CSV 用尽时这一轮标记为无效。压测后保留 10 秒无新增请求的等待段，让在途 HTTP 请求完成。

| 场景 | 正式发压曲线 | 比较窗口 |
|---|---|---|
| 稳态 | 100 请求/秒，持续 30 秒 | 全部 30 秒 |
| 热点突发 | 对同一篇笔记先以 100 请求/秒持续 15 秒，用 1 秒升到 500 请求/秒，再持续 10 秒后停止 | 单独统计 10 秒峰值，也保留完整的逐秒曲线 |

```text
稳态  rate(100/sec) random_arrivals(30 sec) rate(100/sec) pause(10 sec)
突发  rate(100/sec) random_arrivals(15 sec) rate(100/sec) random_arrivals(1 sec) rate(500/sec) random_arrivals(10 sec) rate(500/sec) pause(10 sec)
```

- [ ] 每次正式发压前预热 10 秒，目标 100 请求/秒。每个场景做 3 次配对，顺序依次为 `A/B`、`B/A`、`A/B`，共 12 轮，稳态和突发的正式发压时间合计约 6 分钟，另计环境启动、预热和尾部观测。保存每轮 `.jmx` 参数、调度开始时间及原始 JTL。
- [ ] 保存每条请求的开始时间、响应码、耗时、测试 UID、`changed` 和 `liked`。统一使用发压机的时间戳记录 HTTP 与观测事件。准备首轮的最少样本校验，确认有效点赞的样本能在 JTL 中正确识别。
- [ ] 记录每轮正式发压与停发附近的刷写开始和结束时间。比较追平延迟时，核对停发时刻在约 1 秒的刷写间隔中所处的位置。
- [ ] 核对整个目标窗口内的平均实际发起速率与设定值，以及 A/B 实际发起请求量。偏差超过 5% 时先排查发压端 CPU、线程和连接限制，修复后重跑完整配对。若确认是服务侧背压导致发起曲线偏离，保留原始数据，明确标记过载与实际发起速率。相同负载的延迟比较需使用发起速率接近的配对。
- [ ] 若 500 请求/秒下两组差异很小，可用 1,000 请求/秒补一轮试跑。发压端仍可稳定送达时，再按相同规则补三次配对。扩档时相应扩大独立用户池并记录同机 CPU。正式结果按各自负载档位汇报。

参考 [JMeter Open Model Thread Group](https://jmeter.apache.org/usermanual/component_reference.html#Open_Model_Thread_Group) 和 [JMeter CLI](https://jmeter.apache.org/usermanual/get-started.html#non_gui)。

### 4. 计时和正确性口径

| 指标 | 采集方法 |
|---|---|
| 接口延迟和系统错误 | 以请求开始时间划分统计窗口，记录成功请求的 P50/P95/P99、超时、非 2xx、无效响应。单列 HTTP 200 次数和 `HTTP 200 + changed=true + liked=true` 的有效点赞数，计算每秒有效点赞。 |
| Kafka 积压与追平 | A 通过长连接每秒采集 `counter-events` 末尾位置和 `counter-agg` 已提交位点，记录总 lag 的采样峰值和归零时间。采集生产成功数、失败数和待完成发送数。B 记录 topic 新增量用于确认旁路生效。 |
| 快照追平 | 使用长连接每 250 ms 采样定长 String 的点赞值和 Hash 字段 `1`。`t_stop` 取最后一个点赞请求的开始时刻。`t_snapshot` 取此后第一次观测到最终位图计数的时刻，要求接下来两次采样仍相等。记录 `t_snapshot - t_stop`、最后一次 HTTP 响应时刻、采样间隔和观测误差。已在停发时追平记为约 0。另记录全部 HTTP 已返回、Hash 已清空且 A 的 Kafka 积压和待完成发送都为 0 的时刻。 |
| 合并刷写次数 | 预热与正式笔记分开统计。记录两组正式笔记的 `HINCRBY` 成功次数、成功更新快照的次数和每次刷写平均合并的增量。报告对应的发压曲线与整段追平时间。 |
| 资源 | 用同一采样策略记录后端、Redis、Kafka、JMeter 和主机 CPU。必要时记录堆内存与 GC，标出发压端瓶颈。 |

收尾时等待在途 HTTP 完成，用 `BITCOUNT` 对预定的位图分片求和，并比对原始 JTL 与实际快照。纯点赞正式轮次初始值为 0，正常收敛条件是 `有效点赞数 = 各分片 BITCOUNT 之和 = 快照点赞数`，同时聚合桶无剩余增量。A 还应核对发送成功数、topic 记录增量与消费完成量。Kafka 提交位点有滞后，lag 归零与快照追平分别记时。

最后一次发出请求后继续观察至多 60 秒。若快照未追平，记录当时的位图、快照、Hash 和 Kafka 状态，标记为 `>60 s/未追平`。超时的 HTTP 请求可能已经改过位图，按测试 UID 核对相应 bit，保留差异供定位。若位图与快照最终不等，用生产回调、消费成功数和刷写次数定位，并保留失败轮。报告以未经修正的观测值为准。当前聚合代码分开执行快照写入、扣减和空桶删除，出现计数偏差时应核对这些并发边界。

参考 [Kafka 消费位点观测](https://kafka.apache.org/39/operations/basic-kafka-operations/#checking-consumer-position)。

### 5. 交付与结果解读

- [ ] 交付复跑说明、JMeter 原始 JTL、Redis 与 Kafka 逐时采样、环境配置、每轮 CSV 和中文报告。每个场景列出三组配对数据、各组中位数及范围，保留失败轮和超时轮的原因。把本次测得的接口表现和快照延迟写进同一张表。
- [ ] 若 A 在相同峰值流量下多次降低 P95，且错误率和计数正确性可接受，用实际数字描述接口收益和快照延迟。若两组的变化幅度接近轮间波动，就记录这档流量下观察到的结果。结论限定在这次的热点分布、单分区、资源和发压档位。
- [ ] 将每秒有效点赞、快照刷写次数、Kafka 峰值 lag、快照追平时间和最终计数差作为报告的独立列。两组共用 Hash 合并刷写，分析 Kafka 效果时以两组的差异为依据。
- [ ] 若环境无法完成正式测试，交付已验证的配置和冒烟结果，将未实测指标标明并说明如何复跑。
