# 首页 Feed 异步续期压测

结果见 [优化版报告](REPORT_OPT.md)，实现细节见 [设计](DESIGN_OPT.md)。原对照实验见 [原报告](REPORT.md)。

## 复跑

需要 Docker Linux 容器（cgroup v2）、JDK 21、Maven、Python 3.10+、JMeter 5.6.3。Windows 安装 `psutil` 可记录发压进程和宿主机 CPU。设定 `JMETER_HOME` 或使用仓库已有发行包。

```powershell
$env:FEED_APP_CPUSET = '0-3'
$env:FEED_DATA_CPUSET = '4-5'
python benchmark/run_bench.py --project zhiguang-feed-4c8g-20261126 --results benchmark/results/opt-recheck
```

上例沿用原 Compose 项目及其测试数据卷。新的复跑应使用新的结果路径，App 端口只发布到本机回环地址。也可用 `bash benchmark/run_bench.sh`。设置 CPU 集前核对 Docker VM 可用的 vCPU。默认测 50、100、150、200 线程，每档预热稳定后排空请求与异步队列，再清零统计并正式压测 60 秒。给 `--skip-build` 时使用现有后端 JAR。

如果已有完整结果，可单独生成报告。

```bash
python benchmark/report_opt.py benchmark/results/4c8g-opt-20261127
```

若同档复测已落盘，但容量复测尚未完成，在前次运行停止后可用相同 JAR、端口和 CPU 集续跑。驱动会核对原环境和输入指纹。

```bash
bash benchmark/run_bench.sh --skip-build --resume-upper --project zhiguang-feed-4c8g-20261126 \
  --results benchmark/results/4c8g-opt-20261127
```

## 验证

- `mvn -s zhiguang_be/docker/maven-settings.xml -f zhiguang_be/pom.xml test` 验证迟到点击仍记在原窗口、不同热度阈值和冷却期间的点击计数。
- `--smoke --warmup 8 --duration 8 --baseline-feed benchmark/results/opt-contract-20261127/baseline-feed.json` 附加真实 Redis 与旧响应夹具对照。验证两种模式热门、温冷页的字段、条目及顺序一致，条目人工缩短为 30 秒后由后台延长。
- 统计接口仅在 `benchmark.stats.enabled=true` 时启用，并验证 `X-Benchmark-Token`。驱动在复测前排空 HTTP 与后台计数，`reset` 只清零统计。
