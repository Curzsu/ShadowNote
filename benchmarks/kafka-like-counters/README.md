# 知光点赞接口 Kafka A/B 压测

在 Windows PowerShell 上使用 Docker Desktop Linux 引擎、Java 21、Maven、Python 3.10 以上和 JMeter 5.6.3。本压测使用项目已构建的 `zhiguang-backend:latest` 作为运行时镜像、`zhiguang-elasticsearch:latest` 作为带 IK 分词器的 Elasticsearch 镜像。需要这两个镜像时，可用项目根目录的 Compose 构建 `docker compose build backend elasticsearch`。

```powershell
$env:JAVA_HOME = 'E:/JDK-21'
$project = 'zhiguang-like-bench-local'
.\benchmarks\kafka-like-counters\run.ps1 -Phase smoke -Project $project
.\benchmarks\kafka-like-counters\run.ps1 -Phase full -Project $project -SkipBuild
```

默认复用前一轮压测安装的 JMeter，也可以传 `-JMeterHome`。结果默认写入脚本目录下的 `results`，可以用 `-Results` 指定尚未创建的目录。额外热点档位可用 `-Phase extra -Peak 1000`。各组使用独立的正式和预热笔记。复跑时使用新的 Compose 项目名，关闭上一次的隔离环境以释放端口。

用 `python benchmarks/kafka-like-counters/verify.py <结果目录>` 根据原始 JTL 检查正式 12 轮结果。额外热点档位验证时传入 `--rounds 6`。

后端变更由 `prepare.py` 应用到 `.work/backend` 的副本。数据库和 Redis 与项目日常环境隔离，压测端口都在本机回环地址。JWT 签发在隔离容器内完成，脚本通过测试作者的登录令牌申请模拟用户令牌。令牌 CSV 留在忽略的 `.work`，JTL 只保存测试 UID 和业务结果。压测专用签发接口只存在于测试副本。

发压使用 Open Model Thread Group 和跨模拟用户共享的 HTTP/1.1 连接池。JMeter 在正式请求之前预建连接。保存的 JTL 包含发起时间和耗时，包含连接复用前预热请求的 JTL 会独立存放。

环境运行时，可用 `python benchmarks/kafka-like-counters/reproduce_flush_loss.py` 在单独的 Redis 测试键上执行原项目 Lua，并重现 `HLEN → HINCRBY → DEL` 导致计数增量丢失的时序。

可以在压测完成后停止隔离环境并保留数据卷。

```powershell
docker compose -p $project -f benchmarks/kafka-like-counters/compose.bench.yaml down
```

全套方案和指标口径见 [压测方案](../../docs/superpowers/plans/2026-11-14-kafka-like-counter-benchmark.md)。

实测结果见 [12 轮复测报告](results/20261114-ab/report.md)。

## 单篇笔记容量测试

容量脚本使用 Java 21 和 JMeter 安装目录中的 Apache HttpClient 5，按固定速率复用 HTTP 连接。每轮预热后发压 30 秒，保存实际发起数、窗口内有效点赞吞吐、尾延迟、Kafka 位点和 Redis 快照。每个请求使用一个独立 UID。

```powershell
python benchmarks/kafka-like-counters/capacity.py --project zhiguang-like-bench-capacity-local --results benchmarks/kafka-like-counters/results/capacity-local --prepare-users
python benchmarks/kafka-like-counters/verify_capacity.py benchmarks/kafka-like-counters/results/capacity-local
docker compose -p zhiguang-like-bench-capacity-local -f benchmarks/kafka-like-counters/compose.bench.yaml down
```

脚本复用 `.work/app.jar` 和对应的源码哈希清单。第一次使用请先通过上面的冒烟命令构建它们。使用新的 Compose 项目时请为该项目重新签发测试 JWT。每轮使用一篇正式笔记和一篇预热笔记，默认可用笔记 ID 为 710001 到 710060。文件 `.work/users.csv` 保存压测专用令牌并被 Git 忽略。
