# 知光 Redis 计数存储压测方案

> 在当前知光工作区按本方案实现并运行压测，保存脚本、原始结果和结论。通过命令行运行 JMeter。环境受限时完成可执行的部分，并报告具体阻塞及尚未验证的项目。

**目标**　测量知光的定长二进制 String 和 Redis Hash 在相同五项用户计数下的实际内存差异，以及读取整组计数、更新单项计数的吞吐量和延迟。

**架构**　用独立的轻量 HTTP 测试程序对接隔离的 Redis 7.4 实例。程序以启动参数选择存储方案，两组使用同样的 HTTP 路径、返回格式和 Redis 客户端。用 JMeter CLI 发送并发请求，用 Redis 指标测内存。

**技术栈**　Java 21、Jedis、Redis 7.4、Apache JMeter、PowerShell。Maven 仅用于构建独立测试模块。

**实现依据**　知光的 [用户计数 Lua 脚本](../../../zhiguang_be/src/main/java/com/tongji/counter/service/impl/UserCounterServiceImpl.java#L135)、[用户计数键](../../../zhiguang_be/src/main/java/com/tongji/counter/schema/UserCounterKeys.java#L9)和[读取布局](../../../zhiguang_be/src/main/java/com/tongji/relation/api/RelationController.java#L146)。

## 对比口径

| 方案 | 数据布局 | 读全部五项 | 更新粉丝数 |
|---|---|---|---|
| A 知光 | `ucnt:<id>`，一个 20 字节 String。每项 4 字节，无符号大端序 | `GET` 后在客户端解码 | 执行项目原有 `INCR_FIELD_LUA`，传入字段序号 `2` 和增量 `1` |
| B Hash 基线 | 同样的 `ucnt:<id>`，五项分别作为 Hash 字段 | 一次 `HMGET` 取五项 | `HINCRBY <key> followers 1` |

字段顺序为 `followings`、`followers`、`posts`、`likedPosts`、`favedPosts`。Hash 使用 Redis 默认编码配置，记录 `OBJECT ENCODING` 的实际结果。Hash 是本次构造的对照组。

两组各写入 100,000 个用户，ID 为 1 至 100,000。对用户 ID `i`，按下列公式的顺序生成初值，确保两组数据完全可复现。

```text
(17 * i) % 1024
(31 * i) % 100000
(13 * i) % 256
(97 * i) % 1000000
(47 * i) % 100000
```

写场景只做对已存在用户的 `+1`，确保所有值仍在四字节无符号整数范围内。用同一台机器、同一 Redis 镜像、同一客户端和连接池配置顺序运行两组。每轮使用独立的空 Redis 实例，监听地址限制为本机回环。基准默认关闭 AOF 和 RDB 定时快照，记录这一设置以及项目 Compose 中的 AOF 差异。对比范围限于用户计数存储操作。

## 文件与接口

所有执行产物放在 `benchmarks/redis-counters/`，压测文件集中在独立模块，便于直接复跑。

| 文件 | 用途 |
|---|---|
| `pom.xml` | 独立 Java 21 模块，声明 Jedis 版本 |
| `src/main/java/com/tongji/benchmark/CounterBenchServer.java` | HTTP 服务，启动时指定 `packed` 或 `hash` 和 Redis 端口 |
| `src/main/java/com/tongji/benchmark/CounterFixture.java` | 数据初始化、内存采集、五项计数求和与校验 |
| `src/main/resources/packed-update.lua` | 从知光源码提取的原有增量脚本 |
| `counters.jmx` | 可通过参数指定读写场景、服务端口、用户数、线程数和时长 |
| `run.ps1` | 启动隔离 Redis、运行试验、收集 JTL 和 Redis 指标 |
| `results/<run-id>/` | 环境清单、日志、原始 JTL、汇总 CSV 和中文报告 |

测试程序提供 `GET /counters/{id}`，两组都返回包含五个整数的 JSON 数组，顺序一致。更新使用 `POST /counters/{id}/followers/increment`，成功统一返回 HTTP 204。所有请求使用已初始化的 ID，响应状态和校验方式保持一致。

## 执行步骤

### 1. 准备环境并验证行为

- [ ] 检查 Docker 引擎、Java、Maven 和 JMeter CLI。优先复用本机 JMeter，可独立解压官方发行包后用 `jmeter.bat` 运行。记录实际版本、Redis 镜像 ID、机器配置、项目提交和提取的 Lua 脚本的 SHA-256。
- [ ] 创建独立测试模块和 Redis 实例。使用新建的容器及其数据目录，按本轮容器 ID 回收测试资源。测试前检查目标实例为空。
- [ ] 在小数据集上验证 A、B 两组。用户 `1` 初始化后应读到 `[17,31,13,97,47]`，更新一次后应读到 `[17,32,13,97,47]`。验证 A 的 `STRLEN` 为 20，B 的 `HLEN` 为 5。加载 JMeter 计划并做低并发冒烟。

### 2. 测内存

- [ ] 对空实例记录 `INFO MEMORY` 中的 `used_memory` 和 `used_memory_rss`。批量导入 100,000 个用户，校验 `DBSIZE = 100000` 后关闭导入连接。以相同方式重新测量内存。
- [ ] 两组抽查同一批 100 个用户 ID，取 1、1001、2001，依次到 99001。记录 `MEMORY USAGE` 的中位数、范围和 `OBJECT ENCODING`。报告两组的 `used_memory` 增量、平均每用户增量和相对 Hash 的内存节省率。计算节省率时使用 `(Hash 增量 - 知光增量) / Hash 增量`。

### 3. 测吞吐量和延迟

- [ ] 分别运行读场景和更新场景，每种使用 16、64 两档线程。两组使用相同种子按线程生成均匀分布的用户 ID，统一连接复用方式和 HTTP 超时，关闭客户端自动重试。每轮 45 秒，前 5 秒升并发，前 15 秒作为预热，统计随后 30 秒。
- [ ] 每个场景和并发档位做 3 次配对试验，顺序为 A/B、B/A、A/B。共 24 轮，JMeter 负载时间合计约 18 分钟，另计初始化和报告生成时间。每次从相同初值重新导入。原始 JTL 保留预热样本，按请求开始时间截取统计窗口。
- [ ] 从统计窗口报告成功请求数、成功吞吐量、P50/P95/P99 延迟和错误率。每轮都保留结果，比较三次的中位数和波动范围。记录 Redis、测试服务、JMeter 的 CPU 情况，遇到压测端或 HTTP 服务饱和时在报告中说明。
- [ ] 对更新场景核对整个运行期间的计数。全库粉丝数增量应等于该轮 HTTP 204 响应数，包含预热请求，其他四项总和应保持初值。出现超时或结果不一致时保留原始记录，调查后重跑，并注明该轮是否能用于比较。

执行脚本按轮次填入参数。以下命令展示一轮 Windows 上的 JMeter CLI 调用。

```powershell
jmeter.bat -n -t .\counters.jmx -Jhost=127.0.0.1 -Jport=18080 -Jusers=100000 -Jthreads=16 -Joperation=read -Jramp=5 -Jduration=45 -l .\results\packed-read-16-r1.jtl
```

### 4. 交付结果

- [ ] 保存可复跑命令、参数、数据生成规则、环境清单、内存采样、原始 JTL 和每轮汇总。
- [ ] 中文报告用表格列出 A/B 内存、吞吐量、P95/P99、错误率和正确性检查。解释差异时明确延迟来自同一个测试 HTTP 服务加 Redis 的请求路径，并根据试验波动判断差异是否稳定。
- [ ] 如果 Redis 或 JMeter 无法启动，保留已经验证的脚本和日志。报告写明运行到哪一步、哪些指标缺少实测，以及复跑需要满足的环境条件。

## 可选的业务链路测试

如需另外评估知光现有点赞接口，使用 JMeter 请求 `POST /api/v1/action/like`，提供有效的不同用户令牌，或让同一用户交替点赞和取消。以响应的 `changed=true` 区分有效状态变化，同时记录接口吞吐、P95/P99、Kafka 消费积压和汇总计数追平所需时间。这些数据描述位图、Kafka 和聚合任务组成的业务链路。

参考 [JMeter 命令行使用说明](https://jmeter.apache.org/usermanual/get-started.html)、[Redis MEMORY USAGE](https://redis.io/docs/latest/commands/memory-usage/) 和 [Redis INFO](https://redis.io/docs/latest/commands/info/)。
