# 知光公共 Feed 缓存 A/B 压测

用同一个公共 Feed 接口比较每次从 MySQL 取列表和 Caffeine + Redis 两级缓存。测试库包含 5,000 条公开已发布的合成知文，匿名访问，每页 20 条。流量中 80% 请求首页，20% 均匀访问第 2 至 10 页。

JMeter 使用共享 HTTP/1.1 客户端和开放式到达模型。每次启动后端后以 200 请求/秒预热 30 秒，再统计 60 秒。两组以 A、B、B、A 的顺序各跑两次，配对使用同一个随机种子。每次开始前清理隔离实例的 Feed 缓存，各次的日志级别均为 WARN。

以请求发起时间归入统计窗口。成功请求须收到 HTTP 200、有效缓存来源标记，并返回预期页码、分页状态与 20 条降序笔记 ID。延迟百分位按成功样本计算。成功 QPS 为窗口内成功样本数除以窗口秒数。回源率为成功样本中从 MySQL 获取列表的比例。计数读取走项目的 Redis 逻辑。

压测副本增加了回源开关和响应来源标记，并在 Redis LPUSH 前反转 ID 输入以维持数据库返回顺序。原实现的页内顺序反转可以通过 `--original-smoke` 复现。

## 复跑

从仓库根目录运行。需要 Java 21、Maven、Python、Docker Desktop Linux 引擎、点赞压测的本地 Docker 镜像，以及 `benchmarks/redis-counters/.tools/apache-jmeter-5.6.3`。

```powershell
python benchmarks/feed-cache/prepare.py
mvn -B -ntp -s zhiguang_be/docker/maven-settings.xml -f benchmarks/feed-cache/.work/backend/pom.xml '-Dmaven.test.skip=true' package

$FeedBenchProject = 'zhiguang-feed-bench-local'
$FeedBenchCompose = @('-f', 'benchmarks/kafka-like-counters/compose.bench.yaml', '-f', 'benchmarks/feed-cache/compose.override.yaml', '-p', $FeedBenchProject)
$env:FEED_BENCH_PRESERVE_ORDER = 'false'
docker compose @FeedBenchCompose up -d --wait
Get-Content -Raw benchmarks/feed-cache/fixtures.sql | docker compose @FeedBenchCompose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -D zhiguang'
python benchmarks/feed-cache/run.py --project $FeedBenchProject --results benchmarks/feed-cache/results/local --rate 200 --original-smoke
Remove-Item Env:FEED_BENCH_PRESERVE_ORDER
```

使用新项目名和结果目录。先启动空库与后端，再导入测试数据，避免 Elasticsearch 在启动时回灌这批笔记。压测完成后脚本停止这一组容器并保留数据卷和结果文件。每次的 `samples.jtl` 保存原始样本，`summary.json` 保存统计与各条路径的请求数。

第二对可以通过 `--diagnostic` 单独复测，并附带容器 CPU、内存与 MySQL 语句统计。复测前重新启动已有压测环境的 `mysql`、`redis`、`kafka`、`elasticsearch`，使用新的结果目录。

本次结果见 [2026-11-22 压测报告](results/20261122-first/report.md)。

## Caffeine 与两级缓存容量对照

使用同一个压测 JAR，通过 `FEED_BENCH_LOCAL_ONLY` 切换 Feed 是否使用 Redis 片段。两组均使用当前 Caffeine 配置、MySQL 列表查询和已有计数读取。仅 Caffeine 组在并发回源锁内重查本地页，并跳过 Redis Feed 片段读取、写入和续期。两级组保留原有按条目检查 TTL 的行为。

容量测试复用 JMeter 发行包里的 Apache HttpClient 5。Java 发压器用一个共享连接池按固定节拍发送匿名请求，约 40% 访问首页，其余均匀访问第 2 至 200 页。每条响应校验 HTTP 状态、缓存来源与有序知文 ID。每档先以 200 请求/秒预热 20 秒，再以目标速率预热 10 秒。粗测与细测各统计 30 秒，确认档每次统计 60 秒。

从 200 请求/秒开始翻倍，首次未通过后将区间缩小到 100 请求/秒以内，候选档重新启动后端确认两次。判定要求在窗口内按时发出至少 99.5% 的请求、发压调度 P99 偏差不超过 25 ms、窗口内成功完成至少 99% 的目标请求、成功请求延迟 P99 不超过 50 ms，且错误率不超过 0.1%。

准备好测试 JAR、5,000 条夹具和隔离环境后，从仓库根目录运行。完成后脚本停止该项目的容器。

```powershell
docker compose @FeedBenchCompose up -d --wait mysql redis kafka elasticsearch
python benchmarks/feed-cache/capacity.py --project $FeedBenchProject --results benchmarks/feed-cache/results/capacity
```

`trials.json` 记录各档汇总，`capacity.json` 记录容量区间及通过确认的档位。各档保留原始样本、MySQL 语句统计，以及包括预热阶段在内的 Redis 命令计数。

[2026-11-22 容量压测报告](results/20261122-capacity/report.md)

## 本地模拟 4C16G 的 Redis-only 对照

后端、MySQL、Redis、Kafka 和 Elasticsearch 统一绑定 Docker 中的 CPU 0–3，引擎可用内存约 15.6 GiB，发压器运行在 Windows 主机。使用同一个压测 JAR，Redis-only 组通过 `FEED_BENCH_REDIS_ONLY` 跳过公共 Feed 的 Caffeine 读取与回填。两组均使用现有 Redis 片段格式、MGET、TTL、热点续期和 MySQL 回源。每次切换后校验响应内容与路径，并检查实际运行的容器 CPU 绑定。

复用 5,000 条知文夹具和固定速率的翻页流量。每档预热后均统计 60 秒，从 200 请求/秒开始找边界，候选档重启后端独立复测一次。沿用 P99、错误率、成功完成量及发压达标门槛。Redis 命令通过预热后和测试结束后的 `INFO commandstats` 差值统计，排除采样和健康检查，除以窗口内发起的请求数。

构建新的压测 JAR 并准备测试数据后，从仓库根目录运行。脚本启动并停止这个隔离项目。

```powershell
python benchmarks/feed-cache/redis_capacity.py --project $FeedBenchProject --results benchmarks/feed-cache/results/redis-4c
```

[2026-11-22 本地 4C16G 对照报告](results/20261122-redis-4c/report.md)

## Redis-only 连接数与长尾诊断

在准备好上述隔离项目及夹具后，构建带诊断的压测 JAR。需要 Python `psutil`，以及点赞压测所用的 `redis` Python 包。诊断版只修改 `.work/backend` 中的项目副本。

```powershell
python benchmarks/feed-cache/prepare.py --diagnostics
mvn -B -ntp -s zhiguang_be/docker/maven-settings.xml -f benchmarks/feed-cache/.work/backend/pom.xml '-Dmaven.test.skip=true' package
python benchmarks/feed-cache/diagnose.py --project $FeedBenchProject --results benchmarks/feed-cache/results/diagnostic-local --repeat 1 --mode redis --rate 200 --seconds 180
```

`samples.csv` 同时保留客户端请求耗时、取到可用连接的耗时、请求进入 Servlet 过滤器的时间和 Feed 阶段耗时。`feed-driver-pool.csv`、`feed-backend.csv` 和 `redis-observations.jsonl` 分别保留发压端 HTTP 池、Hikari/Tomcat、Redis 的采样。发压器和后端各自产出 JFR 与 JVM 暂停日志。客户端与后端的时间戳使用两侧墙钟对齐，适合用于定位数百毫秒的长尾。

[200 QPS 诊断报告](results/20261122-feed-diagnosis-long/report.md)

追加测试使用 `--rate 400 800 --mode redis cache --repeat 1 --seconds 30` 对照两组。开关试验使用 `--rate 1600 --mode cache --item-renewal on off --repeat 1 --seconds 30`。关闭档仅在压测副本中跳过逐条检查和延长 Redis 条目 TTL，保留热点记录和正常过期行为。

[高负载瓶颈诊断报告](results/20261122-feed-bottleneck/report.md)

## 同一 JAR 对照原版和优化版

`prepare.py --diagnostics` 生成的压测副本支持 `--variant baseline optimized`。优化档按笔记 ID 限频，将热点续期放到有界队列，由后台批量发送条件续期命令。Redis 命中后的页面计数由 Pipeline 批量读取，缺失或格式异常的计数走原有位图重建。两个档位使用同一测试 JAR、同一组夹具和相同请求分布。

本机已有 `zhiguang-feed-bench-20261122` 项目和测试数据，从仓库根目录运行。每次使用新结果目录。

```powershell
$FeedResults = "benchmarks/feed-cache/results/optimized-$(Get-Date -Format 'yyyyMMdd-HHmmss')"
python benchmarks/feed-cache/diagnose.py --project zhiguang-feed-bench-20261122 --results $FeedResults --mode cache --variant baseline optimized --rate 1600 --seconds 120 --repeat 1 --p99-ms 200
Get-Content "$FeedResults/trials.json" -Raw | ConvertFrom-Json | Format-Table phase, offer_rps, completed_qps, p99_ms, error_pct, pass
```

`completed_qps` 是正式窗口内成功完成的请求数除以窗口时长。`pass` 同时检查 P99 门槛、发压是否达标、完成率和错误率。`--repeat 2` 会交换第二对的运行顺序。需要单独检验批量计数时，可以将 `--mode cache` 换成 `--mode redis --item-renewal off`，再对照两组分段采样。

重新构建压测 JAR 使用上一节的两条构建命令。短功能验证可通过 `python benchmarks/feed-cache/verify_optimized.py --project zhiguang-feed-bench-20261122` 运行。
