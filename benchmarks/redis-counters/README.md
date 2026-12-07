# 知光 Redis 用户计数压测

用相同的 10 万个用户对比知光的 20 字节定长二进制 String 和 Redis Hash。两组都测读取全部五项与增加粉丝数。详情见 [压测方案](../../docs/superpowers/plans/2026-11-14-redis-counter-benchmark.md)。

## 复跑

准备 Java 21、Maven 3、Python 3.10 以上、Docker Desktop Linux 引擎和 Apache JMeter 5.6.3。Python 安装 `psutil` 后可记录 Windows 主机、HTTP 服务和 JMeter 的 CPU。下载并校验 JMeter 官方发行包，解压到 `.tools/apache-jmeter-5.6.3`，或用 `-JMeterHome` 指定解压目录。[Apache JMeter 下载与校验](https://jmeter.apache.org/download_jmeter.cgi)

在本目录用 PowerShell 运行下面的命令。需要有权限访问 Docker 引擎，首次使用的机器需要先准备 `redis:7.4` 镜像。

```powershell
docker pull redis:7.4
.\run.ps1
```

可用 `-Phase smoke`、`-Phase memory` 或 `-Phase load` 单独跑一阶段。Maven 依赖已全部缓存时可加 `-Offline`。

```powershell
.\run.ps1 -Phase smoke -JMeterHome 'E:\tools\apache-jmeter-5.6.3'
.\run.ps1 -Offline -Results .\results\my-run
python .\report.py .\results\my-run
```

默认执行 4 个读写冒烟场景、2 个内存采样和 24 轮 JMeter 压测，并生成报告。正式负载时间约 18 分钟，另计启动、导入和核对数据。为一次新运行选择新的结果目录。每轮启动只在本机回环发布端口的 Redis 容器并在轮次结束后按容器 ID 回收，测试 Redis 关闭 AOF 与 RDB 定时快照。

若正式轮次中断，查阅失败轮的日志，处理问题后可用 `-Phase load -Results <该轮结果目录>` 继续同一组比较。脚本复用已校验完毕的轮次，并保存失败或中断的原始数据。

定长 String 与原生整数 String 的对比使用 `--comparison strings`。原生组每个用户存五个 Key，使用 `MGET` 读整组，用 `INCRBY` 更新粉丝数。性能测试采用 64 线程，每种操作跑三组配对。

```powershell
python -u .\run.py --comparison strings --offline --results .\results\native-string
python .\report.py .\results\native-string
```

## 结果文件

| 文件 | 内容 |
|---|---|
| `report.md` | 中文报告及三次重复的范围 |
| `memory-summary.csv` | 整库内存增量及单键抽样汇总 |
| `round-summary.csv` | 每轮吞吐量、延迟、错误率、校验结果和 CPU 中位数 |
| `*/samples.jtl` | 所有原始 JMeter 样本，包括预热 |
| `*/summary.json` | 单轮统计窗口、期望及实测全库计数总和 |
| `*/cpu.csv` | Redis、HTTP 服务、JMeter 和 Windows 主机 CPU 采样 |
| `memory-*/keys.csv` | 100 个指定键的内存用量和编码 |
| `environment.json` | 版本、硬件、Lua 校验值和背景服务记录 |

性能统计采用 JMeter 记录的请求开始时间，预热 15 秒后统计 30 秒。吞吐量为窗口内成功请求数除以 30 秒，百分位按成功请求计算。每轮核对全部五项的累计值，更新试验包含预热期间的所有 HTTP 204。两组均使用种子 `874211` 加线程编号生成均匀分布的用户 ID。
