# Timeline Feed JMeter 对照

首页异步续期的当前复跑入口见 [优化版运行说明](README_OPT.md)。以下为原对照实验口径。

当前实测见 [报告](REPORT.md)。设计见 [实验设计](DESIGN.md)。

## 运行

需要 Linux 容器模式的 Docker Engine（cgroup v2）与 Compose v2+、Java 21、Maven、Python 3.10+ 和 Apache JMeter 5.6.3。可安装 `psutil` 以记录 JMeter 与宿主机 CPU。默认使用仓库中已有的 JMeter 发行包，也可指定独立安装路径。App、MySQL 和 Redis 使用 `compose.yml` 中的镜像。

从项目根目录运行以下命令。按引擎内可用 CPU 集选择是否固定 App 与数据服务的 CPU 集。环境变量示例对应本次引擎的 6 个 vCPU。

```bash
export JMETER_HOME=/path/to/apache-jmeter-5.6.3
export FEED_APP_CPUSET=0-3 FEED_DATA_CPUSET=4-5
bash benchmark/run_bench.sh --project zhiguang-feed-local
```

Windows PowerShell 可以直接运行同一个 Python 驱动。Git Bash 可通过 `bash benchmark/run_bench.sh` 运行。

```powershell
$env:FEED_APP_CPUSET = '0-3'
$env:FEED_DATA_CPUSET = '4-5'
python benchmark/run_bench.py --project zhiguang-feed-local
```

驱动默认打包一次后端，启动独立项目的 MySQL、Redis 和 App，随后停掉本次容器并保留隔离数据卷。如已打包同一份代码，可传 `--skip-build`。`--smoke --warmup 8 --duration 8` 运行两模式的端点与采集检查。CLI 的 `--port` 可避开宿主机端口占用。

每次运行需要一个新的结果目录。驱动创建 `benchmark/results/<时间>/`，保存独立 JTL、窗口计数、限额核验、预热、GC、Redis 和 CPU 证据，并生成 `benchmark/REPORT.md`。可随时从已落盘的汇总重新生成报告。

```bash
python benchmark/report.py benchmark/results/<结果目录>
```

容器无法启动时，使用另一台可运行 Linux 容器且有足够资源的本机或测试机部署相同 Compose 栈。运行器会在 Docker 或 cgroup 限额检验失败时停止该次实验，硬限额数据适用于 4C8G 口径。如单独做宿主机短测，用同一项目 JAR、隔离 Redis/MySQL 和相同 JMX，另行标注进程的实际 CPU 与内存限制。

## 模式、统计和数据

- App 启动参数 `benchmark.cache.mode` 支持 `TWO_LEVEL`（默认）和 `REDIS_ONLY`。切换重新创建 App，MySQL 与 Redis 保持运行。开关仅作用于公共 Feed 查询中的 Caffeine 查询与回填。
- `benchmark.stats.enabled=true` 时注册 `GET /benchmark/stats` 和 `POST /benchmark/stats/reset`。端点要求 `X-Benchmark-Token`，令牌由驱动生成，App 端口只发布到宿主机回环地址。关闭埋点可去掉启用参数。`reset` 仅切换计数器，调用前先停止发包并确认在途请求归零。
- MySQL 初始化用本项目 schema 和 `seed.sql`。50 个页键经真实 API 预热，校验 ID 集合。JMeter 循环使用同一份 20,000 行 CSV，可运行 `python benchmark/make_params.py` 以固定种子重建。
- 每档至少预热一轮。默认每轮 60 秒，检查最后两个 15 秒窗口。若设为 30 秒，则检查最后两个 10 秒窗口。有效吞吐差不超过 15%，L1 页命中率差不超过 5 个百分点。L2 样本充足时检查条件命中率，样本不足时看每请求分摊的 L2 未命中率。判断不稳时默认最多重试两轮，正式结果落盘并标记是否合格。
- 阶梯默认各跑 50、100、200、300 线程。档位选择还校验零业务错误、JTL 与服务端计数一致、正式窗口完整、三容器 CPU 采样齐全。复测按 A/B、B/A、A/B 顺序，取两边各三次的 QPS 与 P99 中位数。
- 延迟取正式窗口内发起的成功请求，JMeter 响应断言决定有效 QPS。预热和正式 JVM 分别建立连接。服务端采样响应头为 1/32 请求提供路径及阶段耗时。

阶梯已落盘且拐点附近两组均零错误，但预热门槛挡住复测时，可在同 JAR、CSV、JMX、端口与容器配置下重新确认稳态档。前次进程结束后，在原来的 CPU 集环境下运行以下命令。

```bash
bash benchmark/run_bench.sh --skip-build --resume-steady --warmup 45 \
  --project zhiguang-feed-local --results benchmark/results/<结果目录>
```
