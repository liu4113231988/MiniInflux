# Benchmark Results

本文件记录 MiniInflux 与本地 `InfluxDB 1.7.9` 的 HTTP 接口压测历史。复现脚本见 [`scripts/compare-with-influxdb.ps1`](scripts/compare-with-influxdb.ps1)。

## 2026-06-28 压测对比

测试口径：

- MiniInflux 使用 `dotnet run -c Release --no-restore` 本地启动，关闭认证，监听 `127.0.0.1:18086`
- InfluxDB 使用本地路径 `D:\workingfold\Influxdb\influxdb-1.7.9\influxd.exe` 启动，监听 `127.0.0.1:18087`
- 两边都使用独立数据目录，避免历史数据干扰
- 每轮写入 `20,000` 条 Line Protocol 点，`batch size = 2,000`，单连接顺序压测
- 查询 1：`SELECT mean(value),count(value) FROM cpu WHERE host='server00' AND region='cn'`
- 查询 2：`SELECT * FROM cpu WHERE host='server00' AND region='cn' ORDER BY time DESC LIMIT 1000`
- 共跑了两轮，以下表格展示两轮平均值

| Metric | MiniInflux | InfluxDB 1.7.9 | Ratio |
| --- | ---: | ---: | ---: |
| Write throughput (points/s) | 30,007.44 | 139,590.99 | InfluxDB 1.7.9 is `4.65x` |
| Aggregate query latency (ms) | 175.62 | 1.92 | MiniInflux is `91.70x` slower |
| Raw `LIMIT 1000` query latency (ms) | 47.47 | 7.38 | MiniInflux is `6.44x` slower |

两轮原始结果：

- Round 1: MiniInflux `23,541.00 pts/s`, aggregate `198.89 ms`, raw `54.92 ms`; InfluxDB 1.7.9 `138,987.24 pts/s`, aggregate `2.05 ms`, raw `7.58 ms`
- Round 2: MiniInflux `36,473.89 pts/s`, aggregate `152.34 ms`, raw `40.02 ms`; InfluxDB 1.7.9 `140,194.74 pts/s`, aggregate `1.78 ms`, raw `7.17 ms`

结论：

- 在这轮本地单机 HTTP 压测里，MiniInflux 明显慢于 InfluxDB 1.7.9，尤其是简单聚合查询差距最大。
- 写入侧 MiniInflux 已经能稳定跑到约 `3.0 万 pts/s`，说明主链路可用，但距离成熟的 InfluxDB 1.x 仍有明显性能差距。
- 这组数据更适合当“当前基线”，不应直接外推成生产承诺；如果后续要继续优化，优先看查询执行路径、索引过滤、聚合下推和 HTTP 写入批处理开销。

## 2026-06-28 P0 优化后一轮复测

P0 优化内容包括：benchmark 阶段耗时、manifest 索引延迟落盘、segment metadata 缓存、简单聚合 buffer stats fast path、buffer 按 series 候选扫描、关闭压测场景访问日志开销，以及 WAL 写入不再为 tag 排序。

测试口径同样是本机 HTTP、单连接顺序写入；脚本对查询做 warmup 后再计时，并对 MiniInflux 额外采集 query report。

| Metric | MiniInflux | InfluxDB 1.7.9 | Ratio |
| --- | ---: | ---: | ---: |
| Write throughput (points/s) | 32,502.22 | 77,447.22 | InfluxDB 1.7.9 is `2.38x` |
| Aggregate query latency (ms) | 14.18 | 2.25 | MiniInflux is `6.30x` slower |
| Raw `LIMIT 1000` query latency (ms) | 15.64 | 8.65 | MiniInflux is `1.81x` slower |

MiniInflux 聚合查询 report：`ScannedPoints=1250`、`UsedAggregatePushdown=true`、`UsedSeriesIndexPushdown=true`、`DurationMs=0`。这说明 P0 后聚合主路径已经命中索引与统计下推，剩余差距主要在 HTTP 总耗时、响应序列化和更底层 segment metadata / 存储格式演进。

## 2026-06-28 写入专项复测

当前压测脚本默认会在 MiniInflux 写入计时后显式 flush 并生成 segment 文件，同时单独输出 `FlushAfterWriteMs`，避免把 WAL + 内存 buffer 口径误当成完整落盘；如需复现旧的纯写入/WAL 口径，可显式传入 `-BufferOnly`。

| Metric | MiniInflux | InfluxDB 1.7.9 | Ratio |
| --- | ---: | ---: | ---: |
| 100,000 points write throughput (points/s) | 89,660.11 | 114,307.84 | InfluxDB 1.7.9 is `1.27x` |
| 100,000 points aggregate query latency (ms) | 3.82 | 8.00 | MiniInflux is `2.09x` faster |
| 100,000 points raw `LIMIT 1000` query latency (ms) | 26.34 | 13.25 | MiniInflux is `1.99x` slower |

Raw `ORDER BY time DESC LIMIT 1000` 在 buffer-only 单 series 场景已命中倒序 LIMIT 下推，MiniInflux debug report 从扫描 `6,250` points 降到 `1,000` points，内部 `DurationMs=4`；HTTP wall time 仍主要受 JSON/响应输出波动影响。

## 2026-06-29 raw 输出路径结构性优化复测

本轮不再继续做小循环级改动，改为给普通 `/query` 增加 buffer-only raw `ORDER BY time DESC LIMIT` 专用 JSON 输出路径：命中单 series、无 group/function/subquery/field filter、且数据仍在内存 buffer 时，直接生成响应 JSON，绕过 `QueryResponse -> QuerySeries -> Values -> List<List<object?>>` 对象图；同时 fast JSON 将固定 series tag 写入 `Tags`，不再在每行 `values` 中重复输出 tag 列。根据 InfluxDB v1 官方 API 文档，`/query` 支持 `epoch=ns|u|ms|s|m|h` 返回 Unix epoch 时间戳，默认才返回 RFC3339；脚本已补 `-Epoch` 参数用于复测官方轻量时间戳模式。

复测口径：`100,000` points、`batch size = 5,000`、`concurrency = 1`；MiniInflux 仍由脚本以 `dotnet run -c Release --no-restore` 启动。查询延迟改为 5 次采样取 median，避免单次毫秒级请求被本机进程调度噪声误导。

| Metric | MiniInflux | InfluxDB 1.7.9 | Ratio |
| --- | ---: | ---: | ---: |
| 100,000 points write throughput (points/s) | 59,579.21 | 158,393.08 | InfluxDB 1.7.9 is `2.66x` |
| 100,000 points aggregate query latency median (ms) | 5.04 | 8.34 | MiniInflux is `1.65x` faster |
| 100,000 points raw `LIMIT 1000` query latency median (ms) | 5.92 | 9.09 | MiniInflux is `1.54x` faster |
| 100,000 points raw `LIMIT 1000` response bytes | 42,532 | 48,496 | MiniInflux response is `12.30%` smaller |

`epoch=ns` 复测：MiniInflux raw median `2.97 ms`、InfluxDB 1.7.9 raw median `7.84 ms`；MiniInflux raw 响应体 `29,532` bytes，InfluxDB `45,496` bytes。结论：当前 raw 查询方向已经不是最优继续投入点；下一轮应优先转向写入吞吐，raw 侧只保留 median 压测和 `epoch` 兼容维护。

## 2026-06-30 写入主链路复测

参考 InfluxDB v1 官方文档中关于 WAL/cache/TSM 写入路径和批量写入建议，以及 InfluxDB parser 保留 key/field 原始字节片段、减少重复 token 分配的实现思路，本轮停止继续追 raw 查询，转向 `/write` 热路径：WAL 改为同一 HTTP batch 写一条多行 record，减少每点 header/CRC/write 调用；`/write` 入口直接写入 engine，避免 Channel/TCS/后台 worker 的同步等待绕路；移除不再使用的 `WriteQueue` 启动注册；未开启 `MaxBufferPoints` 时不再每批扫描全部 buffer 计数；无重复点写入直接复用 parser 返回的 point list；写入内存 series cardinality 改用 `SeriesKey`，不再为每个点调用 record `ToString()`；simple parser 去掉 tag/field 计数预扫描和整批精确行数预扫描，并在单次 batch 内复用重复的 measurement/tag/field 字符串。

复测口径仍为 `100,000` points、`batch size = 5,000`、`concurrency = 1`，查询延迟为 5 次 median。

| Metric | MiniInflux | InfluxDB 1.7.9 | Ratio |
| --- | ---: | ---: | ---: |
| 100,000 points write throughput (points/s) | 120,418.14 | 159,606.27 | InfluxDB 1.7.9 is `1.33x` |
| 100,000 points aggregate query latency median (ms) | 3.70 | 6.45 | MiniInflux is `1.74x` faster |
| 100,000 points raw `LIMIT 1000` query latency median (ms) | 5.05 | 8.71 | MiniInflux is `1.72x` faster |

结论：当前写入差距已从上一轮 median 口径的 `2.66x` 收敛到约 `1.3x`，最好一轮 MiniInflux 写入达到 `132,987.99 pts/s`。继续优化若要再明显推进，应进入更接近 InfluxDB 的 raw key/field 或列式 batch 写入模型；近期不再继续做小刀式写入优化。

收尾补充：在不大改持久化格式的前提下，先落地 raw key/field 方向中确定收益的一部分：simple parser 对同一 HTTP batch 内重复 series 复用已解析 tags 字典和 canonical tag key，避免每行重复拆 tag；写入内存路径合并 buffer append、buffer series index、全局 series keys 和 manifest index 的遍历，并且 manifest 只接收本批唯一 series。该改动保持现有 `Point` 模型和 WAL/segment 格式不变，作为近期写入优化收口。

收尾复测同口径结果：MiniInflux write `133,971.07 pts/s`、aggregate median `4.53 ms`、raw median `5.95 ms`；InfluxDB 1.7.9 write `94,931.71 pts/s`、aggregate median `30.67 ms`、raw median `9.39 ms`。本轮 InfluxDB 结果较历史波动偏低，单轮结果只说明 MiniInflux 写入路径已推进到 `13 万 pts/s` 级别，后续判断稳定差距仍应看多轮 median。

## 2026-07-04 当前性能状态

压测脚本已修正为默认在 MiniInflux 写入计时后显式 flush，并输出 `FlushAfterWriteMs` 与 segment/WAL 文件统计；`-BufferOnly` 仅用于复现纯 WAL/buffer 口径。当前 `/write` 更接近 InfluxDB 1.x 的 WAL/cache 模型：写请求写入 WAL + 内存 buffer 后返回，segment 落盘由后台或显式 flush 完成。

最新 100,000 points / batch size 5,000 / concurrency 1 复测中，MiniInflux 写请求吞吐约 `87k pts/s`，aggregate median 约 `1.9 ms`，raw `LIMIT 1000` median 约 `12.9 ms`，并在写后 flush 生成 segment。后续若继续优化，优先看 flush/segment 编码成本和更大规模混合 workload，而不是继续小改查询主路径。

## 2026-09 优化批次复测

2026-09 批次（正确性修复、Manifest/WAL/compaction/LVC/查询热路径性能优化、备份一致性、磁盘门控、缓存上限、token 分级、CSV、部分过期）落地后按标准口径复测：`100,000` points、`batch size = 5,000`、`concurrency = 1`，查询延迟 5 次 median；MiniInflux 由脚本以 `dotnet run -c Release --no-restore` 启动，写后显式 flush。

| Metric | MiniInflux | InfluxDB 1.7.9 | Ratio |
| --- | ---: | ---: | ---: |
| 100,000 points write throughput (points/s) | 120,940.45 | 276,902.23 | InfluxDB 1.7.9 is `2.29x` |
| 100,000 points aggregate query latency median (ms) | 1.09 | 3.34 | MiniInflux is `3.06x` faster |
| 100,000 points raw `LIMIT 1000` query latency median (ms) | 3.48 | 5.36 | MiniInflux is `1.54x` faster |

结论：查询方向较 2026-07-04（aggregate `1.9ms`、raw `12.9ms`）继续改善，aggregate 与 raw 均稳定快于本机 InfluxDB 1.7.9。写入 `120,940 pts/s` 与 2026-06-30 收口轮（`120,418`）持平——本批次未针对写入主路径做专门优化（WAL CRC 出锁的收益被 HTTP/解析侧噪声掩盖）。注意本轮 InfluxDB 写入读数 `276,902 pts/s` 明显高于其历史区间（`77k-159k`），单轮对比仅作参考；MiniInflux 侧的稳定结论是写入维持 `12-13 万 pts/s` 级别、查询持续领先。

## 2026-09-08 写入基准修正与缓存批量更新

本轮先修正压测方法，再保存优化前 Release 二进制，与最终代码交替测量。旧脚本虽然接受 `Concurrency`，实际逐请求等待；当前脚本由固定数量异步 worker 发起请求，记录峰值并发、成功点数、失败请求、逐请求延迟及写后 `count(value)` 校验。UTF-8 payload 在计时前生成，独立数据库预热 5 个 batch 后删除；服务直接运行已构建 DLL，不将启动或构建计入写吞吐。结果不可与旧脚本历史数字直接比较。

生产代码改动：HTTP 读取返回已有 buffer 和有效长度；LVC 批内聚合最新点，达到 64 个不同 series 后使用直接更新路径以限制临时空间；复用缓存容器和静态委托，淘汰不再复制所有 key。保留默认 `Wal.Fsync=true`、`FsyncIntervalMs=1000`、flush threshold 50,000，未改变持久化格式或确认语义。

### HTTP 对照

同机、Release、16 个 series、batch size 5,000、独立数据目录、关闭访问日志。每组旧/新版本各 5 次，交替先后顺序。表格为各轮指标的 median；p99 列是“每轮 p99 的 median”，不是将所有请求混在一起求 p99。

| 数据量 / 并发 | 指标 | 修改前 | 修改后 | 变化 |
| --- | --- | ---: | ---: | ---: |
| 100,000 / 1 | HTTP ACK points/s | 170,266 | 166,832 | -2.0% |
| 100,000 / 1 | 写入 + 追加 flush points/s | 137,216 | 128,313 | -6.5% |
| 100,000 / 1 | 请求 p99 ms | 68.50 | 56.50 | -17.5% |
| 100,000 / 4 | HTTP ACK points/s | 207,054 | 231,724 | +11.9% |
| 100,000 / 4 | 写入 + 追加 flush points/s | 120,076 | 110,101 | -8.3% |
| 100,000 / 4 | 请求 p99 ms | 158.82 | 125.56 | -20.9% |
| 1,000,000 / 4 | HTTP ACK points/s | 212,731 | 215,263 | +1.2% |
| 1,000,000 / 4 | 写入 + 追加 flush points/s | 170,769 | 169,813 | -0.6% |
| 1,000,000 / 4 | 请求 p99 ms | 238.71 | 213.35 | -10.6% |

30 次正式对照全部请求成功、写后查询点数正确。100,000 点仅 20 个请求，短测受 JIT、调度和后台 flush 时间影响较大；百万点各轮 ACK 区间仍宽：修改前 107,404–229,871，修改后 141,653–235,741 points/s。没有足够证据宣称整库持续吞吐提高，也没有跑满 5–10 分钟的稳态/compaction 测试。短测写后排空指标下降如实保留，不能只用 ACK 增长宣称优化完成。

### 缓存路径独立测量

隔离 `LastValueCache.UpdateMany`，提前生成 80 × 5,000 点，测试 16 和 5,000 个 series；先预热 2 次，再测 5 次取 median，分配统计使用当前线程 allocated bytes，不含输入点构造。为消除分层编译阶段差异，以下一组双方均设置 `DOTNET_TieredCompilation=0`，只说明该方法的开销，不能等同于服务器默认运行模式或整个写入链路的分配量。

| series 数 | 400,000 点耗时：前 → 后 | 分配 bytes/point：前 → 后 |
| --- | ---: | ---: |
| 16 | 81.56 → 36.18 ms | 184.02 → 0.26 |
| 5,000 | 213.94 → 169.62 ms | 186.16 → 3.69 |

保留默认分层编译再次独立测量（同样预热 2 次、采样 5 次），16 series 耗时 median 为 64.88 → 50.64 ms，分配 56.01 → 0.26 bytes/point；5,000 series 为 199.95 → 155.46 ms，分配 58.83 → 3.42 bytes/point。此条件下两场景缓存耗时均下降约 22%，缓存路径分配下降约 94%–99.5%。原始数据为 `.benchmarks/cache-baseline-default-final-20260908.json` 和 `.benchmarks/cache-final-default-20260908.json`。

缓存路径减少分配的收益已经确认；整库下一步应测量 flush 编码、snapshot/cleanup 写锁时间和 backlog，再决定缓冲区改造。不能据本轮将 parser 或磁盘定为已采样确认的首要热点。

### 复现与验证

```powershell
# 默认同时比较本地 InfluxDB 1.7.9；MiniOnly 用于新旧 MiniInflux 二进制对照。
.\scripts\compare-with-influxdb.ps1 -Points 1000000 -BatchSize 5000 -Concurrency 4 -MiniOnly -MiniBinaryPath .\MiniInflux\bin\Release\net10.0\MiniInflux.dll
```

每次运行保存 `.benchmarks/write-<id>/result.json` 和独立数据目录。`-MiniBinaryPath` 省略时先构建当前 Release 程序；`-BufferOnly` 只抬高自动 flush 阈值，写后仍执行显式 flush。`Valid=false` 表示存在失败请求或点数校验不符，该轮不能当作完整成功结果。InfluxDB 没有相同的强制排空步骤，因此其 `WriteAndFlushThroughput` 为 null，不跨产品比较该列。

本地汇总证据：`.benchmarks/write-comparison-final-20260908.json`、`.benchmarks/write-comparison-million-20260908.json`、`.benchmarks/cache-baseline-notier-20260908.json`、`.benchmarks/cache-final-20260908.json`；缓存测量源程序保存在 `.benchmarks/cache-probe/`。中间候选版本数据独立保留，不纳入上表，生成文件不提交。

验证：完整 xUnit 417 项通过；完整解决方案与 Release 服务构建通过；实际 HTTP 冒烟覆盖 gzip、chunked、v1/v2、空 body、无效行及解压超限，最终有效点数为 2。另用 10,000 点 / 并发 4 检查两产品比较流程，两边均峰值并发 4、零失败且点数正确；该轮仅验证工具兼容性，不作产品性能结论。

## 2026-09-08 第二批：按阶段测量优化乱序列构造

对照基线为第一批代码加相同的诊断计时，保存在 `.benchmarks/write-phase2-baseline/`。双方均开启 `-WriteDiagnostics`；配置仍为默认 WAL fsync/间隔和 flush threshold 50,000，Release 服务、16 series、batch 5,000，独立目录与预热方法同上一批。没有修改段文件格式或持久化语义。

初始诊断的百万点运行中，列构造累计 3,794 ms、字段编码 637 ms、时间戳编码 92 ms、文件写出/CRC/fsync 68 ms、写锁等待 155 ms。列构造优先级高于时间戳共享或改变刷盘策略，因此本批针对乱序列的逐点树插入成本优化：普通乱序使用索引排序及原地重排；重复点较多时先哈希去重再排序唯一时间戳。两条路径都保留相同时间戳最后写入的字段值。浮点 adaptive 编码同时复用两个 legacy 候选的基础字节，压缩候选、选择规则不变。

### 百万点 HTTP 前后对照

1,000,000 点、4 并发，旧/新各 5 次交替运行，各指标取轮次 median。10 次全部零失败且写后 `count(value)` 为 1,000,000。

| 指标 | 修改前 | 修改后 | 变化 |
| --- | ---: | ---: | ---: |
| HTTP ACK points/s | 257,361 | 247,018 | -4.0% |
| 写入 + 追加 flush points/s | 207,069 | 232,879 | +12.5% |
| 追加 flush ms | 915.14 | 425.25 | -53.5% |
| 请求 p99 ms（每轮 p99 的 median） | 176.02 | 151.81 | -13.8% |
| 列构造累计 ms | 2,969.75 | 1,575.68 | -46.9% |
| flush 编码阶段累计 ms（含列构造/持久化） | 3,936.72 | 3,083.23 | -21.7% |
| WAL append 累计 ms | 2,270.43 | 2,459.75 | +8.3% |
| flush cleanup 持锁累计 ms | 204.45 | 215.04 | +5.2% |
| 写锁等待累计 ms | 123.36 | 125.92 | +2.1% |

阶段是 wall-clock 累计计时，可能嵌套和并行，不能相加，也不能据此计算 CPU 百分比。更快的 flush 会改变批次大小、完成时点及后台资源竞争；ACK 和 cleanup 未同步改善如实保留。该负载证明排空吞吐改善，尚不代表长时间 steady-state、compaction 混合负载或所有数据分布都有相同收益。

### 固定输入段文件对照

提前生成每组 200,000 点；单进程每场景预热 2 次，测 5 次取 median，默认分层编译，双方开启诊断。分配量只计当前线程执行 `WriteSegment` 的部分，不含输入点构造；耗时包括 fsync。每组前后全部生成文件的 SHA-256 一致。

| 场景 | 总耗时 ms：前 → 后 | 分配 bytes/point：前 → 后 |
| --- | ---: | ---: |
| 顺序 | 183.28 → 136.93 | 308.39 → 279.88 |
| 批次乱序 | 210.99 → 148.32 | 468.43 → 288.31 |
| 大量重复点 | 98.72 → 84.62 | 224.42 → 230.12 |

主要确定收益为乱序列构造的时间和分配下降；重复点路径耗时下降约 14%，分配增加约 2.5%，为本批取舍。顺序路径列构造算法未变，其时间仍受 JIT/调度波动影响，不将整项下降全部归因于代码。采样最多 128 个时间戳，以重复比例约 25% 为策略分界；估计不准会影响性能，但不会跳过去重或改变输出。

复现诊断：

```powershell
.\scripts\compare-with-influxdb.ps1 -Points 1000000 -BatchSize 5000 -Concurrency 4 -MiniOnly -WriteDiagnostics -MiniBinaryPath .\MiniInflux\bin\Release\net10.0\MiniInflux.dll
```

诊断默认关闭，仅在进程启动读取环境变量 `MiniInflux__WriteDiagnostics=true`。`/debug/stats` 输出累计时间和次数，脚本截取正式写前/flush 后增量；数据为进程级，不按数据库划分。`SegmentPersist` 包含文件写出、CRC 和 fsync，不包含最终 rename；`BufferAppend` 包含索引和 LVC 更新；第二批尚未细分 WAL 内部阶段（见下节），parser 和队列等待仍未细分。

证据：`.benchmarks/phase2-million-comparison.json`、`.benchmarks/segment-probe-baseline-final.json`、`.benchmarks/segment-probe-adaptive.json`，以及 `.benchmarks/segment-probe/` 内测量程序；中间策略结果不纳入上表。完整 xUnit 420 项通过，Release 构建通过。保留策略测试修复了整点边界导致输入跨 shard 而不触发 compaction 的夹具问题，未改变运行时保留策略。

## 2026-09-08 WAL 内部优化

在第二批结果上细分 WAL 编码、CRC、文件锁等待、文件写入、轮转及 fsync。首次百万点诊断中，WalEncode 累计 2054.54 ms，WalAppend 2269.22 ms，编码约占 90.5%；CRC 53.89 ms、文件写入 29.37 ms。因此本批优化编码而非调整刷盘频率。

改动：ASCII 分隔符直接写字节，布尔值使用 UTF-8 常量，编码辅助方法使用具体池化缓冲类型，减少接口调用及游标检查。新增 AppendBatch 返回一个共享记录位置，引擎直接复用该位置，消除逐点重复位置数组；保留原 Append 接口供既有调用者使用。没有修改 WAL 格式、CRC 算法、字段枚举顺序、轮转规则或 fsync 策略。

百万点、每请求 5000 点、4 并发，Release 新旧程序各 5 轮，轮间交替并反转先后顺序；双方启用相同诊断，每轮独立目录并预热。所有 10 轮无失败、实际并发为 4，写后验证各 100 万点。下表为每轮指标的中位数：

| 指标 | 优化前 | 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| ACK 吞吐 points/s | 253,735.61 | 291,845.13 | +15.0% |
| 写入加追加 flush 吞吐 points/s | 228,460.19 | 244,910.24 | +7.2% |
| 每轮请求 p99 ms | 159.95 | 171.72 | +7.4% |
| 写后追加 flush ms | 483.51 | 637.48 | +31.8% |
| WalEncode 累计 ms | 1984.34 | 1378.95 | -30.5% |
| WalAppend 累计 ms | 2305.14 | 1673.78 | -27.4% |
| WriteLocked 累计 ms | 2949.07 | 2358.83 | -20.0% |

吞吐改善伴随 p99 与追加 flush 时间增加，不能称为尾延迟优化，也不能从短测推断持续写入稳定性。更快接收写入可能让 flush 更集中，但本次数据不足以证明原因。CRC 中位数 55.12 → 57.20 ms，文件写入 29.51 → 28.30 ms，尚不是主要热点。

WalFsync 包括后台定时、轮转、最终关闭的刷盘计时；脚本增量截止写后 flush，因此不包含随后关闭进程的耗时。阶段嵌套或并行，尤其后台 fsync 不全部属于 Append，不能相加当作 CPU 时间。默认 ACK 仍不保证该批已经 fsync，本次没有放宽或增强持久化语义。

新增测试验证空批次不推进位置，以及 Unicode、混合字段、大字符串缓冲扩容的精确 payload 和轮转后批次位置恢复。全量 422 项测试通过，Release 构建通过。证据保存在本地 `.benchmarks/wal-profile-before.json`、`.benchmarks/wal-comparison.json`，优化前程序为 `.benchmarks/wal-baseline/`；这些生成文件不提交。复现沿用上节命令，旧程序通过 MiniBinaryPath 指定。

## 2026-09-09 持续写入与并发压力测试

本轮使用 scripts/sustained-write.ps1：每批 5,000 点、16 series、单整数 field、唯一时间戳、本机闭环发压。数据生成计入总时间，HTTP 延迟单独计量；与此前浮点等负载不同，不能直接比较吞吐。默认持久化策略保持不变，启用阶段诊断，每 2 秒采集服务进程与存储统计。

| 测试 | 4 并发，300 秒 | 16 并发，120 秒 |
| --- | ---: | ---: |
| HTTP 成功点数 | 150,960,000 | 54,990,000 |
| flush 后首次 COUNT | 150,960,000 | 54,230,000 |
| 请求失败数 | 0 | 0 |
| 校验结果 | 通过 | **失败，少 760,000 点** |
| ACK points/s | 503,024 | 457,506（仅观测，不作为有效成绩） |
| 请求 p95 ms | 128.99 | 378.06 |
| 请求 p99 ms | 215.30 | 620.23 |
| 私有内存采样峰值 MiB | 5,702.6 | 3,777.9 |
| buffer 点数采样峰值 | 545,000 | 450,000 |

4 并发在 30–60 秒窗口为 586,167 points/s、p99 158.10 ms，末 30 秒为 412,333 points/s、p99 249.21 ms。buffer 未持续增长至上限，合并完成 9 次且仍有后台任务运行，不能据此认定所有后台工作已追平。内存随后回落，尚无 GC 或分配分析，不能确认泄漏或具体争用来源。

16 并发首次计数不足时 buffer=0、queue=0，后台 compaction 正在运行。保留原目录，用数据副本重启服务后连续三次 COUNT 均为 54,990,000，提示运行中的查询可见性问题；不能直接认定永久丢失。候选检查点是合并发布后旧段立即删除、读侧文件缺失跳过、元数据索引失效时机。根因需确定性复现，尚未修复。

每种并发仅一轮、时长不同；16 并发首约 30 秒与前一轮汇总短暂重叠，不用于稳定阶段比较。本轮保存请求 JSON 后才发起最终 flush，38.93/98.16 ms 不代表停止发压瞬间的积压；脚本已将保存移到 flush/count 后供下轮使用。默认 MemoryBufferBytes=0 表示未启用字节跟踪。阶段累计时间嵌套且并行，不是 CPU 占比。COUNT 验证不是逐值或崩溃恢复验证。

证据：.benchmarks/sustained-a3d2145cbfd243bbbfb7cab92eb9a47c/ 与 .benchmarks/sustained-99b6fa0ff6d44a84b28f42f075ca83a4/，包含请求、遥测、原始计数和摘要；第二个目录另含副本重启复查。优化顺序和验收条件见 [todo.md](todo.md) 的 2026-09 持续写入章节：先解决计数异常，再补齐观测、控制合并内存、减少 flush 清理持锁、增加队列点数/字节预算。引擎未改动，Release 构建通过。

## 2026-09-10 Compaction 查询一致性修复复测

增加读取凭据保护合并输入文件；编码可继续并行，manifest 发布、缓存失效与旧段删除等待读取完成。覆盖引擎 COUNT、原始读取、降序快路径与流式 SELECT；凭据支持跨线程及重复释放。长查询会延迟合并发布，不代表完整读写事务快照。详细执行记录见 [todo.md](todo.md) 的 2026-09 持续写入章节。

回归测试覆盖冷/热缓存下暂停读取、合并输出完成但尚未发布、嵌套 COUNT、完整原始值及发布后计数，以及跨线程释放和取消。全量 425 项通过；Release 构建通过，已有编译警告保留。

16 并发、每批 5,000 点、120 秒第一轮复测：成功 68,675,000 点、失败 0，连续三次 COUNT 均一致；约 572,047 points/s，p99 340.42 ms。证据：.benchmarks/sustained-2ed753b37a04473aae7a2d99f17f5eef/。这次用于验证正确性，运行日期/机器状态不同，不将对旧失败轮次的吞吐差异归因于修复。

第二轮（最终代码，16 并发、120 秒）：成功 70,780,000 点，连续三次 COUNT 都一致；但启动第 7.805 秒集中返回 8 次 HTTP 429，本轮 Valid=false，不计作零拒绝吞吐成绩。2 秒采样在相邻窗口看到 buffer 升到 680,000 点；结合固定 16 series、16 请求和约 200 ms 的拒绝延迟，怀疑瞬时 buffer 上限保护，旧日志无法直接确认具体异常，不能将采样峰值当作瞬时峰值。保留原始结果：.benchmarks/sustained-43d4d2a24e294e07886d35dec5629a65/。成功点数没有少计；不通过提高 buffer 上限掩盖拒绝，后续背压优化仍保留在计划中。

第三轮（开启独立警告日志，16 并发、120 秒）：成功 70,720,000 点，失败 0，连续三次 COUNT 均为 70,720,000；约 588,901 points/s，p99 306.30 ms。日志未出现写入拒绝，未复现第二轮的 429。证据：.benchmarks/sustained-95f2e9d7df7b4b7f92803b8c5d1f16bf/。三轮均未再出现成功点数少计，其中两轮严格校验通过、一轮因 429 未通过；不抹去失败轮次，也不承诺任意压力下零拒绝。

## 重复时间戳批写与内存缓冲区流式读取

基线 `046d73e`，.NET 10 Release，Linux 同一云机、每进程固定 2 个逻辑 CPU，关闭分层编译。按基线、优化、优化、基线顺序交替运行，每个进程 7 个计时轮次，表中为各版本 14 轮的中位数。输入为 32 个系列、每批 2,048 点，不同系列有相同时间戳。读取阶段有 98,304 个缓冲点，执行 `SELECT v FROM m LIMIT 4096` 的分块读取。

| 指标 | 基线 | 优化 |
|---|---:|---:|
| 引擎写入吞吐 | 1,149,362 点/秒 | 1,968,854 点/秒 |
| 写入批次 p95 | 4.878 ms | 3.757 ms |
| 写入分配量 | 502.48 B/点 | 303.02 B/点 |
| 分块读取 p50 | 180.487 ms | 6.469 ms |
| 分块读取 p95 | 295.503 ms | 9.663 ms |
| 读取分配量 | 98,266,186 B/次 | 5,205,024 B/次 |

可用同一探针分别链接两版引擎。把 `/tmp/miniinflux-base` 换成基线工作树，按运行机器权限选 2 个可用的 CPU 编号：

```bash
git worktree add --detach /tmp/miniinflux-base 046d73e
dotnet build scripts/HotPathBench.csproj -c Release -o /tmp/hotpath-base \\
  -p:EngineProject=/tmp/miniinflux-base/MiniInflux.Engine/MiniInflux.Engine.csproj
dotnet build scripts/HotPathBench.csproj -c Release -o /tmp/hotpath-after
for version in base after after base; do
  DOTNET_PROCESSOR_COUNT=2 DOTNET_TieredCompilation=0 taskset -c 5,6 \\
    dotnet "/tmp/hotpath-$version/HotPathBench.dll"
done
```

探针保留 WAL 追加，但禁用定时刷盘和后台 flush/compaction；写入计时不含 Line Protocol 解析。读取是当前内存缓冲区的有限行查询，不代表磁盘冷读、HTTP 网络延迟或开启同步刷盘时的吞吐。分配量为执行线程的托管分配，不是进程常驻内存。

## 2026-12-31 工业时序数据减容与 InfluxDB 1.12.4 对照

使用 `scripts/industrial-storage-bench.py`，独立本地 Linux Release 进程，2000 个不同传感器 Series，共 6500 个名义采集时刻（分钟粒度），混合恒值、阶跃、两位小数周期值、全精度平滑值、伪随机浮点、带抖动/缺测值。所有三轮的有效点数为 **12,941,500**，未压缩 LP 输入 **1,073,914,330 字节（1.0002 GiB）**，输入 SHA-256 均为 `38185687155dad250904b45933986ac1ae87a3d0b7e6200af80c8d20b442f16e`。这是 1 GiB 逻辑输入，不是 1 GiB 持久化数据库。

- 基线：MiniInflux v0.11.0（main `b17b989`）。
- InfluxDB：官方 1.12.4 Linux x64，归档 SHA-256 `6c55e15f72321eaff39b9ae1bc8a113082be07045fb4086e481f828af07ddb99`。
- 三轮：单 HTTP 客户端、每批 5 个采集时刻（约 9955 点），MiniInflux Wal.SyncOnWrite=true；InfluxDB WAL fsync delay=0。两边确认均等待 WAL 持久化，MiniInflux 显式 flush/compact 至稳定，InfluxDB 配置空闲快照/全归并 1s/5s 后等待 WAL 排空及 TSM 稳定。客户端生成数据的 CPU 开销单列。重启后核对全部点数、2000 Series、精确时间戳及代表性采样的浮点值、聚合和 LAST。未使用生产数据库。

| 指标 | MiniInflux 基线 | 1.12.4 | MiniInflux 写入/归并候选 |
|---|---:|---:|---:|
| HTTP ACK 点/秒（不含客户端生成） | 132,963 | 285,659 | 209,081 |
| 生成+写入总秒数 | 128.25 | 64.23 | 81.04 |
| HTTP 请求 p95 ms | 189.92 | 60.46 | 100.97 |
| 排空秒数 | 6.79 | 12.05 | 4.49 |
| 生成+写入+排空 点/秒 | 95,830 | 169,656 | 151,319 |
| 退出后文件长度合计 bytes | 41,545,059 | 98,066,449 | 41,404,578 |
| 退出后实际分配空间 bytes | 41,570,304 | 64,675,840 | 41,426,944 |
| Segment/TSM 文件数 | 4 | 2 | 4 |
| 进程重启至 /ping ms | 603 | 154 | 554 |

InfluxDB `_series` 使用稀疏文件，不能用逻辑长度 98 MB 误作实际磁盘占用；按分配空间计算，候选比 InfluxDB 少 35.95%，比旧 MiniInflux 少 0.34%。MiniInflux 旧版在这一数据分布下已较紧凑，不能由此次结果推断真实 21.2 GB 库会少 15%。候选 ACK 和含排空吞吐本轮分别提高 57.25% 和 57.9%，但旧版运行时有短时构建/测试负载，单次三产品对照不是严格的多轮因果收益证据；并发 4/16 和长期稳态另行验收。

`inspect storage` 实测候选的 4 个 v4 段共 41,403,248 字节，8,006 个列块、12,941,500 个物理字段采样，时间戳载荷 798,195 B、值载荷 38,694,121 B、块头 987,416 B、Footer 923,464 B、文件框架 52 B；精确相加一致，0 孤儿、0 临时文件，WAL 数据 0 B，meta 1,326 B。本负载的值载荷约占 93.5%，不是 manifest 的内存索引。对每块强制提高压缩等级不一定是好的在线策略。

### 查询退化复测

首次全量写入后的各次查询结果一致，但初始候选在宽时间窗口 COUNT 的 p95 观察到 541ms 尖峰，故没有据此批准提交。在同一候选 v4 文件布局的两个隔离副本上分别使用旧版与候选二进制，按 A/B/A/B 交替，各 31 次热查询，校验逐行结果和所有段文件 SHA-256 不变。初始候选相对旧版的全 Series 原始读取中位数 103/93→155/147ms；宽窗口 COUNT 最大 145/130→628/681ms。已将宽范围 timestamp-only 读取恢复顺序扫描，仅选择不超过 32 个精确 Series 时使用偏移索引；对不超过 32 个 Series 的选择性 L1 读取也启用偏移索引。以下最终复测使用相同完整数据副本，写入/归并代码不变。

最终读路径复测（A/B/A/B，每版本每项 82 次合并样本；首请求另计），同一 1 GiB 输入生成的 v4 文件布局；段哈希不变，全部查询正确：

| 查询（ms） | 旧版 p50 / p95 / max | 最终版 p50 / p95 / max |
|---|---:|---:|
| 全库 COUNT | 6.30 / 20.60 / 52.30 | 6.55 / 20.63 / 34.61 |
| 单 Series 20 行原始查询 | 1.42 / 17.29 / 62.46 | 1.34 / 5.17 / 21.28 |
| 单 Series 6324 行原始查询 | 115.92 / 199.99 / 303.66 | 106.35 / 200.35 / 321.37 |
| 单 Series count/mean/min/max | 0.53 / 1.23 / 7.72 | 0.60 / 1.24 / 2.76 |
| LAST | 0.53 / 0.85 / 1.82 | 0.52 / 1.67 / 4.12 |
| 2000 Series 时间窗口 COUNT | 38.84 / 100.64 / 148.58 | 36.38 / 110.61 / 127.03 |

原先的明显全 Series 中位延迟退化及宽窗口 600+ms 峰值已消除；宽窗口 p95 仍增加 9.9%、LAST p95 增加 0.82ms（绝对值），不可笼统宣称所有指标均达到 5% 门槛。与真实 InfluxDB 首轮热读取比较，MiniInflux 的单 Series 全量原始行输出仍是明显瓶颈；COUNT/聚合的元数据下推更快。后续需要进一步减少 raw QueryResponse 行对象分配及百 GB 级磁盘随机读，在等价持久化保证下测量并发和持续负载。

另作 ABBA，避免将 tiered JIT 预热纳入热延迟；每次查询额外 15 次不计时预热，再测 41 次，合并两个同版本轮次（82 次）：

| 查询（ms） | 基线 p50 / p95 | 选择性偏移候选 p50 / p95 |
|---|---:|---:|
| 全库 COUNT | 5.06 / 8.80 | 4.71 / 6.80 |
| 单 Series 20 行原始查询 | 1.51 / 2.64 | 1.11 / 3.25 |
| 单 Series 6324 行原始查询 | 84.32 / 129.02 | 74.09 / 121.62 |
| 单 Series count/mean/min/max | 0.54 / 0.95 | 0.56 / 1.63 |
| LAST | 0.48 / 1.03 | 0.54 / 1.29 |
| 2000 Series 时间窗口 COUNT | 32.35 / 56.07 | 24.91 / 66.44 |

宽窗口中位耗时减少 23%，但其 p95 增加 18.5%；该路径进一步将 v4 已排序时间戳的范围裁剪由线性扫描改为二分边界查找。旧 v1–v3 继续线性筛选。单 Series 全量读取相对基线仍有改善；亚毫秒查询的 p95 存在绝对值不足 1ms 的波动，不能用一次比值认定普遍性能回退或提升。

### 既有数据离线减容

对上述 1 GiB 相同输入的候选已落盘目录停止服务后，分别创建独立输出目录，执行 `repack --reencode` 和 `repack --reencode --high-compression`，目标 128 MiB；两次以同一原目录为源。源目录文件 SHA-256 保持不变，`inspect storage` 校验 CRC/框架、精确物理字段样本数 12,941,500、0 未登记/临时段。

| 模式 | 完整数据目录 bytes | Segment 数 | 列块数 | 相对在线候选减容 |
|---|---:|---:|---:|---:|
| 默认在线稳定 | 41,404,578 | 4 | 8006 | — |
| 短块重编码 | 39,223,071 | 2 | 4000 | 5.27% |
| 短块重编码 + 高压缩 | 36,728,873 | 2 | 4000 | 11.29% |

相对旧版默认在线数据目录，高压缩副本累计减少 11.59%。高压缩保留旧的 v4 codec ID，只适用于已选用 Brotli 的载荷，属于离线维护模式，不改变在线写入默认行为。真实现场分布仍需测量，不承诺 21.2 GB 的数据取得相同比例。

完整 xUnit 644 项复跑通过；既有 WriteQueue 用例等待所有请求同时 pending 的竞态改为直接验证所有已提交请求最终返回成功、队列排空、落盘/查询 256 点无丢失。一次既有 LAST 10ms 墙钟测试出现 24ms，单独复跑及完整复跑均通过，未放宽阈值。官方 InfluxDB 1.12.4 便携备份冒烟通过（140,000 个 bulk 点、混合列类型、ns、删除标记、转义 Tag/RP、数据库选择、拒绝损坏备份、源哈希不变）；新增空间分析 CLI 在该 fixture 上通过字节总和检查。云机本地 Native AOT 工具链未能启动 ILLink TaskHost（MSB4216，且未安装 clang），托管 Release 及 CLI 实测通过；Native AOT 保留 GitHub Actions 发布/冒烟门控，不能记为本地 AOT 通过。

最终二分边界版本使用同一完整数据 ABBA 再验证（15 次单独预热、41 次计时，每版本每项合并 82 次）。所有查询逐值正确、段文件 SHA-256 不变：

| 查询（ms） | 基线 p50 / p95 | 最终候选 p50 / p95 |
|---|---:|---:|
| 全库 COUNT | 5.21 / 18.32 | 5.95 / 11.37 |
| 单 Series 20 行原始查询 | 1.35 / 2.80 | 1.29 / 2.02 |
| 单 Series 6324 行原始查询 | 79.09 / 106.98 | 69.63 / 97.64 |
| 单 Series count/mean/min/max | 0.44 / 0.74 | 0.42 / 0.76 |
| LAST | 0.48 / 0.86 | 0.47 / 1.11 |
| 2000 Series 时间窗口 COUNT | 30.83 / 52.52 | 17.86 / 45.48 |

最终宽窗口 p50 减少 42.1%、p95 减少 13.4%，单 Series 全读取 p95 减少 8.7%，窄范围 p95 减少 27.9%。LAST p95 增加 0.25ms（两次原版分别 0.84/1.40ms，候选 1.11/0.98ms），中位数略减少，不宣称所有 P95 都满足 5% 目标；宽窗口候选最大一次 120.10ms，基线 80.49ms，原先 600ms 级异常不再出现。保留前两轮读路径失败及修复记录，避免仅报告最优样本。

两份离线输出各复制至独立查询目录，用最终版重启验证：2000 Series、全库 12,941,500 点、精确原始时间窗口/缺测抖动 Series 全量/聚合/LAST 均正确，原输出所有文件及查询副本 Segment 哈希不变。每项 15 次预热后 15 次计时：

| 查询（ms） | 短块重编码 p50 / p95 | 加高压缩 p50 / p95 |
|---|---:|---:|
| 全库 COUNT | 3.09 / 13.55 | 3.18 / 6.33 |
| 单 Series 20 行原始查询 | 0.93 / 6.83 | 1.06 / 1.91 |
| 单 Series 6324 行原始查询 | 67.38 / 86.53 | 78.41 / 126.49 |
| 单 Series count/mean/min/max | 0.58 / 0.82 | 0.72 / 1.81 |
| LAST | 0.59 / 3.40 | 0.51 / 0.80 |
| 2000 Series 时间窗口 COUNT | 14.48 / 23.66 | 13.99 / 31.95 |

这轮高压缩相对单独短块重编码额外节约 6.36%，但全 Series 原始读 p95 由 86.53 到 126.49ms，故建议默认采用平衡的 `--reencode`；`--high-compression` 保持显式离线选项，必须按典型负载评估，不默认施加在热写入上。


## 2026-12-31 查询优先：原始读取与时间分组

本轮基线为 main `2b9b230`，不再提高文件压缩率，不改变 v4 格式、归并、WAL 或写入确认语义。使用同一份 1.0002 GiB Line Protocol 输入（2000 个 Series，12,941,500 点，输入 SHA-256 同上），MiniInflux/InfluxDB 1.12.4 分别重新导入、排空并停止。MiniInflux 落盘 3 个段、实际占用 40,574,976 B；InfluxDB 2 个 TSM、64,675,840 B。对 MiniInflux 同一源数据目录的独立副本使用基线/候选/候选/基线（ABBA）交替启动，随后测试官方 InfluxDB。各进程每项 3 次预热 + 7 次测量，表中 MiniInflux 每项合并 14 次，InfluxDB 7 次。仅统计本机 HTTP 请求和响应读取，未计生成数据、JSON 验证或源文件复制；非 OS 冷缓存、多并发或真实 21.2 GB 现场测试。源段/TSM 的 SHA-256 校验全部通过。

| 查询（ms） | 基线 p50 / p95 | 候选 p50 / p95 | InfluxDB 1.12.4 p50 / p95 |
|---|---:|---:|---:|
| 单 Series 全量原始 6324 行 | 124.07 / 194.00 | 6.75 / 18.09 | 6.83 / 10.04 |
| 单 Series 20 行范围 | 1.89 / 14.49 | 0.80 / 1.15 | 0.45 / 0.50 |
| 单 Series，15min 时间桶，五种聚合 | 25.53 / 36.75 | 6.20 / 27.48 | 10.51 / 12.62 |
| 16 Series，60min 时间桶+sensor，五种聚合 | 184.93 / 323.90 | 45.99 / 100.80 | 128.74 / 212.26 |
| 2000 Series，20min 窗口，5min 时间桶 | 385.56 / 711.69 | 360.35 / 409.30 | 97.63 / 116.18 |
| 2000 Series，20min 窗口，5min 时间桶+station | 356.50 / 423.91 | 341.68 / 431.04 | 119.06 / 145.55 |

所有原始行时间戳和值、五种聚合（COUNT/SUM/MEAN/MIN/MAX）的时间桶与分组、计数和浮点容差均与确定性源数据逐项核对。单 Series 原始读取中位数减少 94.6%，约为 InfluxDB 水平；单 Series/16 Series 聚合中位数分别减少 75.7%/75.1%。全测点聚合仍受宽范围块解码限制，station 分组 p95 小幅上升（1.7%），不宣称所有尾延迟降低。宽查询仍约 3 倍于 InfluxDB，下一轮优先对比更短的时间块、范围聚合摘要和可配置解码缓存的实际空间/内存/读写代价，不提高压缩等级。

实现：非重叠、无匹配写缓冲、无 tombstone 的数字单字段列直接读取；部分时间窗每次解码一个列块并二分裁剪，不为每个点重新创建 Point/字段字典；同组不同 Series 仍按时间、canonical tag 顺序合并，保持浮点加总顺序；有限制的高内存路径回退到原合并，字符串、重叠、删除及补写亦回退。JSON epoch 请求跳过 RFC3339 格式化再解析的往返，默认 RFC3339、CSV、debug 和内部子查询行为不变。新增 5 项定向列读取/聚合语义测试及 4 项 HTTP epoch 测试（全量 653 项通过）。本地托管 Release 构建通过；Native AOT 由 CI 继续验证。

复现：先两次运行 `scripts/industrial-storage-bench.py --keep` 生成各自的隔离 fixture，提供旧版和新版 Release DLL、官方 influxd、dotnet 与实际磁盘目录，再运行：

```bash
python scripts/industrial-query-bench.py --baseline /path/to/base/MiniInflux.dll \
  --candidate /path/to/new/MiniInflux.dll --influx /path/to/influxd \
  --dotnet /path/to/dotnet --mini-fixture /path/to/industrial-bench-mini \
  --influx-fixture /path/to/industrial-bench-influx --work-root /path/to/bench \
  --output /path/to/query-results.json
```


### 2026-12-31 高基数聚合：查询优先的历史块粒度

基线 main `f1ff01b`。输入与上节相同：1,073,914,330 字节 LP、2000 Series、12,941,500 点、六种模拟工业信号，SHA-256 `38185687155dad250904b45933986ac1ae87a3d0b7e6200af80c8d20b442f16e`。新生成稳定 MiniInflux 和官方 InfluxDB 1.12.4 数据目录；对同一个停止的 MiniInflux 源副本分别执行 `repack --query-block-points 2048/1024`。不提高压缩等级、不改 v4。用同一个最终候选二进制，顺序为原布局、2048、1024、1024、2048、原布局、InfluxDB；每轮独立数据副本，检查源和运行后副本段文件 SHA-256。每项 3 次预热 + 7 次 HTTP 计时，Mini 各合并 14 次，InfluxDB 7 次。移动窗口为 8 个不同时间谓词，每版两轮 16 个样本；每次校验全量聚合 count/min/max/sum/mean、真实时间桶与原始样本值。没有生产数据、OS 冷缓存或持续多客户端测试。

| 布局 | 实际磁盘分配 bytes | Segment/TSM 数 | 相对 Mini 原布局 |
|---|---:|---:|---:|
| original | 41,385,984 | 4 | +0.00% |
| 2048 | 42,430,464 | 2 | +2.52% |
| 1024 | 45,776,896 | 2 | +10.61% |
| influx | 64,675,840 | 2 | +56.27% |


| 查询（ms） | 原布局 p50 / p95 | 2048 点 p50 / p95 | 1024 点 p50 / p95 | InfluxDB 1.12.4 p50 / p95 |
|---|---:|---:|---:|---:|
| 2000 Series，20min 窗口，5min 时间聚合 | 398.95 / 533.01 | 235.06 / 722.35 | 110.57 / 148.07 | 109.42 / 122.40 |
| 2000 Series，20min 窗口，5min+station 分组 | 387.66 / 474.44 | 220.11 / 242.49 | 28.69 / 66.39 | 125.78 / 155.02 |
| 2000 Series，8 个不同移动时间窗 | 396.67 / 485.52 | 205.75 / 264.33 | 30.14 / 59.16 | 96.91 / 109.81 |
| 单 Series 全量原始 6324 行 | 5.12 / 7.97 | 5.33 / 6.71 | 12.90 / 30.57 | 7.17 / 11.04 |
| 单 Series 20 行窗口 | 0.83 / 2.15 | 0.75 / 1.32 | 0.89 / 1.44 | 0.54 / 2.23 |
| 16 Series，60min+sensor 分组 | 14.65 / 26.05 | 12.90 / 16.21 | 15.15 / 44.14 | 84.07 / 95.13 |
| 单 Series，15min 时间聚合 | 2.77 / 3.66 | 2.51 / 3.33 | 2.78 / 27.17 | 9.88 / 14.54 |


1024 点方案相对原布局的固定宽窗口聚合 p50 降低约 72%，站点聚合和移动时间窗分别降低约 93%/92%，其余选择性窄窗口基本保持。全 Series 原始读取 p50 由 5.12 增至 12.90ms（相对增幅明显，但绝对值仍较低），不可声称全部查询获益。2048 点方案更均衡且占用增加较少，但宽窗口收益和尾延迟不如 1024；默认仍为 8192，不强制改变既有库。查询优先模式适合大量测点+窄窗趋势/仪表盘，实际 21.2 GB 数据须使用持续、随机与顺序混合查询对照后选择。1024 输出相比 InfluxDB 实际磁盘分配仍少约 29.2%（仅此模拟数据，不能外推现场）。初次过程内宽聚合原布局 1100–1166ms，1024 点 889–899ms，InfluxDB 121ms；这是首次 HTTP 请求，不是 OS 冷读，冷查询仍有明显差距。

初次试验 1024 的单 Series 窄读取退化到 8.73ms，原因是更密的 footer 使每文件 4 MiB 偏移索引上限被击穿，退回顺序扫描。将每文件上限调整到 12 MiB，保持全局 32 MiB 限额；最终 1024 窄查询恢复至 0.89ms。新增有界升/降序读取一致性修复：块按时间范围筛选，重叠区间以 manifest 写入优先级合并，等于 LIMIT 界限的块仍可贡献同时间字段/Series，迟到缓冲值不遮盖更新的历史时间戳。保留存在删除/重叠时原始合并语义。


另作完整写入与排空校验：原配置 8192、新配置 1024 和 InfluxDB 1.12.4 均使用同一输入 SHA-256、单客户端、同步 WAL、每批约 9955 点。停止重启后校验 2000 Series、全库 12,941,500 点、精确原始时间/值、聚合和 LAST。下表是一次独立端到端写入（非多轮因果测量；原始配置最后阶段与短时构建/下载重叠）：

| 指标 | 原配置 | 1024 点在线归并 | InfluxDB 1.12.4 |
|---|---:|---:|---:|
| HTTP ACK 点/秒（不含客户端生成） | 221,987 | 211,507 | 256,189 |
| 生成+写入总秒数 | 77.45 | 80.79 | 71.61 |
| 排空秒数 | 4.07 | 5.90 | 12.04 |
| 生成+写入+排空 点/秒 | 158,754 | 149,273 | 154,704 |
| HTTP p95 ms | 95.31 | 104.58 | 89.62 |
| 停止后实际磁盘分配 bytes | 41,385,984 | 45,678,592 | 64,675,840 |

1024 点选项的 ACK 吞吐相对原配置下降 4.72%，含排空吞吐下降 5.97%，HTTP p95 增加约 9.72%，磁盘增加约 10.37%。绝非零代价；故默认仍为 8192。保留 WAL fsync、值与时间戳精度。对写入密集或单 Series 长历史为主的实例，优先维持默认或试 2048；聚合仪表盘为主可试 1024。尚待真实负荷下 4/16 并发及百 GB 级冷查询验证。

复现：先用 `industrial-storage-bench.py --keep` 生成 MiniInflux/InfluxDB fixture，再运行（均为独立临时数据目录；路径替换为本地文件）：

```bash
python scripts/industrial-layout-bench.py --mini /path/to/MiniInflux.dll \
  --ctl /path/to/miniinfluxctl.dll --influx /path/to/influxd --dotnet /path/to/dotnet \
  --mini-fixture /path/to/industrial-bench-mini --influx-fixture /path/to/industrial-bench-influx \
  --work-root /path/to/bench --output /path/to/layout-results.json --points 2048 1024
Storage__CompactionBlockPoints=1024 python scripts/industrial-storage-bench.py \
  --engine mini --binary /path/to/MiniInflux.dll --dotnet /path/to/dotnet \
  --output /path/to/write-1024.json --work-root /path/to/bench
```

最终本地全量回归 662 项通过（原 653 + 9 项新用例）；1024 在线数据目录的 `inspect storage` 校验 2 个已登记段、0 孤儿段、12,941,500 个字段采样，16,014 列块且最大 1024 点。真实 InfluxDB 1.12.4 portable 烟测通过：默认导入及 1024 查询块导入，再离线 repack 为 512 点，验证 140,000 bulk 行、整数 >2^53、字符串/布尔/浮点、RP、删除、正倒序 LIMIT 与边界、源备份和源段 SHA-256 不变。Native AOT 继续由 GitHub Actions 门控。


### 2026-12-31 首次宽范围聚合与并发冷读

基线 main `062a0dd`，同一 1 GiB LP（1,073,914,330 B，2000 序列、12,941,500 数据点，与前述 SHA-256 相同），在线配置 1024 点/块生成同一份已归并数据。所有 MiniInflux 查询进程分别复制该原始布局，文件 SHA-256 前后相同；不更改格式、写入配置或压缩等级。另独立写入同样 LP 的官方 InfluxDB 1.12.4 作为参考。在同一台 Linux 云机（9 个逻辑 CPU，.NET 10 Release 托管程序，非正式 Native AOT）按基线/串行/并行、并行/串行/基线、基线/串行/并行交替三轮；每项 3 次预热、7 次计时，共每版本每热查询 21 次。每轮另外全新进程执行 4 路不同且重叠时间窗的并发首次请求；逐个按确定性样本核对 COUNT/SUM/MEAN/MIN/MAX、时间桶、标签及原始行。本机 HTTP 请求至完整响应，排除文件复制和结果校验；未清空 OS 页缓存，首次请求包括 .NET JIT、首次 CRC 和块缓存空缺。

| 查询（ms） | 原版 p50 / p95 | 新版串行 p50 / p95 | 新版 4 工作者 p50 / p95 | InfluxDB 1.12.4 p50 / p95 |
|---|---:|---:|---:|---:|
| 首次 2000 Series、20min/5min 聚合（3 次进程重启） | 1001.46 / 1354.59 | 580.80 / 712.34 | 588.10 / 651.99 | 234.68 / 246.95 |
| 4 路首次并发全部完成（3 轮） | 1277.63 / 1355.74 | 929.17 / 1041.45 | 852.31 / 874.66 | 722.68 / 756.43 |
| 4 路首次并发单请求（12 样本） | 1200.02 / 1353.89 | 859.73 / 1037.43 | 800.50 / 873.20 | 679.62 / 754.76 |
| 2000 Series 时间分组（热） | 100.13 / 252.63 | 111.31 / 222.63 | 61.81 / 386.34 | 141.73 / 177.98 |
| 2000 Series 按站点分组（热） | 24.67 / 50.79 | 27.91 / 65.76 | 30.90 / 40.78 | 163.97 / 257.05 |
| 单 Series 全量 6324 行（热） | 12.12 / 21.94 | 13.72 / 20.49 | 12.33 / 22.96 | 7.03 / 18.33 |
| 单 Series 20 行（热） | 0.80 / 2.45 | 0.87 / 2.38 | 0.83 / 1.61 | 0.50 / 0.89 |
| 16 Series 时间+sensor 分组（热） | 14.29 / 30.40 | 14.19 / 26.86 | 17.79 / 26.65 | 114.05 / 179.11 |
| 单 Series 时间分组（热） | 3.25 / 7.35 | 2.79 / 9.99 | 3.34 / 5.74 | 10.18 / 20.62 |
| 进程启动到 /ping（6 次） | 625.87 / 1177.60 | 620.92 / 967.45 | 581.27 / 853.64 | 102.52 / 153.11 |


首次查询每组仅三次（此时 p95 实为最大值，不作稳态尾延迟保证）：基线 1001/750/1355ms，新版 4 工作者 588/652/457ms，原版与新版启动中位数 626/581ms（未把预读或解码挪到启动）。首次宽查询 p50 降约 41.3%，四并发全部返回的中位墙钟时间降约 33.3%。首次宽查询仍约为此轮 InfluxDB 2.5 倍，4 路并发墙钟接近但尚落后约 18%。热查询：2000 序列时间聚合并行版 p50 降 38.3%，但 p95 从 252.63 到 386.34ms，不能声称无尾延迟退化；按站点、16 测点聚合的中位数分别增 6.23/3.50ms，其他小幅波动。首次查询串行新版 p50 580.80ms 与 4 工作者 588.10ms 接近，且热宽查询 p95 222.63ms 更稳。为避免将本轮并行尾延迟波动强制引入既有实例，最终默认保持串行解码（`Storage.ReadDecodeParallelism=1`），但快速无损解码和冷块/CRC 协调默认启用。聚合密集、并发时延及热查询中位数优先的实例可试配 4 工作者，并用实际业务 p95 校验。此为小样本共享机测量，不外推百 GB 或冷盘。

实现：span varint 与整字 Gorilla 位窗口替代每 bit/byte 的流调用；V4 已知数值块样本数时在受限租用缓冲区直接解 Brotli，验证长度/计数，保持所有 codec ID、编码器及位精度，无损整数、IEEE-754 位模式、纳秒时间戳不变。宽范围单字段无冲突投影顺序读编码数据，最多 64 块/约 8 MiB scratch 批次进行解码；每进程仅持有一个并行租约，其他查询串行。固定数量分片锁协调同一冷列块与大段 CRC，避免多个查询并发重复 CPU 工作且不引入无界锁表。初次未加共享冷块协调的候选，4 路冷并发 p50 墙钟为 1044.91ms；最终为 852.31ms（两轮环境波动，不作为单项因果证据）。


#### 完整写入回归与逆序复验

对两版分别完整写入相同 1 GiB LP（点数和输入 SHA-256 均完全一致），1024 点/块、同步 WAL，单客户端，等待排空及稳定归并；停止重启后逐项校验。第一轮旧→新，候选 ACK 吞吐下降约 24%、p95 上升，不接受以一次结果断言无退化。保持格式、写入及归并参数一致，再按新版（默认串行解码）→旧版逆序复测。写入阶段没有客户端历史查询，查询并行度不影响其写入配置。四次实际输出如下：

| 指标 | 首轮旧 | 首轮新 | 逆序新 | 逆序旧 |
|---|---:|---:|---:|---:|
| ACK 点/秒（不含客户端生成） | 234,828 | 179,282 | 231,241 | 231,280 |
| 生成+写入+排空 点/秒 | 165,255 | 134,544 | 165,577 | 164,442 |
| 写入总秒数（含生成） | 73.53 | 90.87 | 73.71 | 74.21 |
| 排空秒数 | 4.78 | 5.31 | 4.45 | 4.49 |
| HTTP p95 ms | 88.84 | 147.10 | 91.19 | 91.72 |
| 停止后实际分配 bytes | 46,125,056 | 50,929,664 | 46,125,056 | 45,785,088 |
| 落盘段文件数 | 2 | 11 | 2 | 3 |


逆序相邻复验 ACK 差异约 -0.02%，含排空吞吐 +0.69%，HTTP p95 -0.58%，不复现首轮明显退化。首轮慢候选的归并输出形状为 11 段，逆序候选为 2 段，后者实际磁盘占用与首轮旧版完全一致；归并策略与编码器代码未改，归并时机/共享机负荷有变，无法将首轮差异归因于某一个因素。四轮数据点和查询均正确，但仅有两对单客户端运行，不能保证长期混合负载无性能波动。复测用默认串行配置；并行只作用于宽历史查询，不改写入参数。

最终默认配置全量 672 项回归通过（新增 10 项；包含随机浮点位模式、Int64 极值、Gorilla 时间差边界、错误计数/截断/Brotli 扩展上限，冷块并发、取消、CRC 损坏拒绝）。真实 InfluxDB 1.12.4 portable 默认导入、1024 导入/512 repack、140,000 行精确值、删除、RP、ASC/DESC LIMIT 边界和原始 SHA-256 验证通过。Native AOT 仍以 CI 门控。

运行新脚本（受控隔离 fixture；旧版与新版读取相同 Segment 文件）：

```bash
python scripts/industrial-cold-bench.py --baseline /path/to/old/MiniInflux.dll \
  --candidate /path/to/new/MiniInflux.dll --influx /path/to/influxd --dotnet /path/to/dotnet \
  --mini-fixture /path/to/industrial-bench-mini --influx-fixture /path/to/industrial-bench-influx \
  --work-root /path/to/bench --output /path/to/cold-results.json --rounds 3 --workers 4 --iterations 7
```


### 2026-12-31 Native AOT 冷查询剖析及编码负载复用

基线 `69678d1`；同一 1,073,914,330 字节 LP、2000 Series、12,941,500 个采样，SHA-256 `38185687155dad250904b45933986ac1ae87a3d0b7e6200af80c8d20b442f16e`。MiniInflux 同一停止且已归并的 1024 点/块 fixture（各次临时复制，段文件 SHA-256 前后不变）；官方 InfluxDB 1.12.4 用相同输入独立建库。Linux x64、.NET 10.0.405，基线真实 JIT 和真实 Native AOT（ELF 原生执行文件；基线/候选均用同一 GCC 链接工具链，因云环境 MSBuild TaskHost 无法连接，使用单独本地 ILLink targets 副本仅改为进程内执行任务，正式项目及 CI 不改）。每组交替三轮，每个热场景 2 次预热、5 次计时；不清空 OS 页缓存。HTTP 耗时排除数据复制和客户端核对，逐行校验时间、标签及 COUNT/SUM/MEAN/MIN/MAX。

| 查询（ms） | 基线 JIT p50 / p95 | 基线 Native AOT p50 / p95 | 新版 Native AOT p50 / p95 | InfluxDB 1.12.4 p50 / p95 |
|---|---:|---:|---:|---:|
| 启动到 /ping（3 次） | 612.23 / 624.07 | 106.99 / 107.26 | 105.94 / 106.34 | 102.35 / 157.98 |
| 首次 2000 Series/20min/5min 聚合（3 次） | 720.25 / 726.87 | 175.03 / 191.18 | 161.77 / 324.47 | 111.58 / 128.81 |
| 2000 Series 时间聚合（热） | 105.96 / 128.98 | 27.79 / 153.94 | 30.13 / 38.47 | 94.04 / 112.88 |
| 2000 Series 按站点聚合（热） | 65.46 / 98.01 | 26.60 / 32.50 | 25.50 / 44.49 | 126.53 / 142.76 |
| 16 Series 聚合（热） | 41.72 / 110.38 | 11.05 / 20.98 | 11.26 / 31.40 | 81.85 / 133.31 |
| 单 Series 聚合（热） | 4.72 / 6.41 | 1.80 / 2.44 | 1.72 / 2.21 | 9.76 / 12.58 |
| 单 Series 全量（热） | 12.54 / 16.66 | 4.63 / 9.67 | 4.76 / 6.22 | 6.69 / 14.01 |
| 单 Series 20 行（热） | 0.78 / 3.58 | 0.42 / 0.99 | 0.41 / 0.56 | 0.45 / 1.00 |


Native AOT 本身使基线启动中位数由 612.23ms 降至 106.99ms（约 -82.5%），首次宽查询从 720.25ms 降至 175.03ms（约 -75.7%），说明此前 JIT HTTP 对比不能直接代表原生发布版。新版首次宽查询中位 161.77ms，但三次中最慢 324.47ms（基线最慢 191.18ms），故不以这一轮三样本推断尾延迟无退化。原生热宽聚合中位 27.79→30.13ms，站点 26.60→25.50ms；16 Series p95 有波动。MiniInflux 原生热宽/站点仍明显快于 InfluxDB 参考耗时，但首次宽查询仍落后。

单独用全新 AOT 进程执行 `EXPLAIN ANALYZE` 的阶段中位数（三次，非普通 HTTP 计时；基线为仅插入诊断的独立构建，诊断计时有自身成本）：

| 阶段（ms，重叠，不可相加） | 基线 | 新版 |
|---|---:|---:|
| EXPLAIN HTTP | 194.94 | 154.80 |
| 投影总读 | 178.38 | 139.04 |
| 元数据筛选 | 1.13 | 0.71 |
| CRC 校验（大段含顺序读） | 7.90 | 9.28 |
| 选中列负载读取和缓存查找 | 5.30 | 5.58 |
| 列解码/缓存访问 | 127.63 | 100.44 |
| 投影聚合 | 13.13 | 13.59 |


新旧首次均读 2000 列、返回 39,821 个实际时间窗内的采样用于聚合、4 个时间桶。新版每次命中 1,665 次时间编码负载与 981 次数值编码负载复用，列解码中位数 127.63→100.44ms（约 -21.3%）。CRC 仅约 8–9ms，元数据筛选约 1ms；无需牺牲完整性验证或抢在启动时预读整库。实现仅针对至少 64 个候选列块的宽投影；每段/每次扫描的 memo 上限 2MiB 且划自现有 scratch 预算，按 codec、压缩、字段种类、点数和完整 payload 字节比较。命中返回独立列表，不向全局缓存添加额外容量，不使用哈希作为唯一等价判据；非重复/超预算/字符串负载走原解码逻辑。没有变更磁盘布局、编码输出、WAL 或默认并行度。

复现（使用本节脚本及停止的 fixture；`--profile-baseline` 可选，需为仅增加阶段诊断而未做复用的原生基线）：

```bash
python scripts/industrial-phase-bench.py --jit /path/to/managed/MiniInflux.dll \
  --native-baseline /path/to/baseline/MiniInflux --native-candidate /path/to/candidate/MiniInflux \
  --profile-baseline /path/to/profile-only/MiniInflux --dotnet /path/to/dotnet \
  --mini-fixture /path/to/industrial-bench-mini --influx /path/to/influxd \
  --influx-fixture /path/to/industrial-bench-influx --work-root /path/to/bench \
  --output /path/to/native-phase.json --rounds 3
```

#### 原生写入对照

候选→基线相邻单客户端运行，双方同样启用同步 WAL、1024 点/块、输入精确 1 GiB；完全排空后重启核对 12,941,500 个点、样本内容与聚合。没有与查询测速或编译并行。以下为本轮实际测量，不宣称写入优化来自读路径：

| 指标 | 基线 Native AOT | 候选 Native AOT |
|---|---:|---:|
| ACK 点/秒（不含客户端生成） | 154,239 | 165,829 |
| 生成+写入+排空 点/秒 | 119,639 | 125,421 |
| HTTP p95 ms | 166.44 | 148.68 |
| 停止后实际分配 bytes | 48,205,824 | 48,369,664 |
| 落盘段文件数 | 4 | 4 |

本次没有观察到写入吞吐或 p95 退化，实际磁盘分配相差约 0.34%；单次相邻测试不能保证真实持续混合负载性能。后续额外明确排除字符串负载的 memo 路径（固定宽度预算不适用于字符串），上述全浮点工业数据未使用该路径。

#### 最终原生冷查询重复验收

加上字符串防御后的最终源码重新编译 Native AOT。针对最关键的 2000 Series 首次宽查询，按旧→新、新→旧交替八轮（每组 8 个新进程；1 次预热后再计 1 次热查询），所有源段哈希和查询值通过校验：

- 冷首查 p50 / p95（8 样本时 p95 即最大）：184.54 / 299.00ms → 159.32 / 202.37ms，中位降低 13.7%，本轮最大值降低 32.3%。首次查询仍约为 InfluxDB 初始三轮中位的 1.43 倍。
- 启动 p50：106.50→107.33ms，没有将解码转移到启动；本轮候选最大启动耗时 243.22ms。
- 单次预热后热查询 p50 / p95：29.88 / 42.57ms → 38.57 / 44.55ms，短预热中位增加约 8.7ms，需与稳定热查询分开判断。

复测参数：上面脚本加 `--native-cold-only --rounds 8 --warmups 1 --iterations 1`，不需 InfluxDB 或 profile-only 二进制。最终全量 677 项测试通过（新增 5 项：查询诊断隔离、完整字节复用、不同负载和有限预算淘汰、并发独立结果、字符串排除）。真实 1.12.4 portable 导入和 repack 回归通过；最终源码 Native AOT 服务端实际编译成功。

由于短预热存在波动，另以最终原生构建交替四轮，每个进程预热 5 次、计时 12 次（每版本 48 个稳态热样本）。热宽聚合 p50 / p95 33.51 / 48.43ms → 29.61 / 66.18ms：中位改善约 11.6%，p95 增加约 17.75ms（36.7%）；不能声称所有尾延迟均改善。该轮首查 p50 210.77→177.08ms，再次确认冷读收益。与上一轮短预热波动一起保留原始结论，默认仍串行，后续需要以真实业务混合负载持续验证。

### 持续写入期间的历史/实时混合查询（2027-01-01）

同一 2,000 Series、12,941,500 点、1,073,914,330 字节（约 1 GiB）的确定性 Line Protocol 历史数据重新独立写入 MiniInflux 和官方 InfluxDB 1.12.4，输入 SHA256 均为 `38185687155dad250904b45933986ac1ae87a3d0b7e6200af80c8d20b442f16e`。Mini 的历史 compaction 使用 1024 点/块（既有选项）；两个 Mini 版本均为 Linux x64 Native AOT，保持同步 WAL、串行解码和默认缓存预算。使用每次独立复制的停止态 fixture，无生产数据；没有清 OS 页缓存。9 个可见逻辑 CPU、约 9.7 GiB RAM 的共享 Linux 测试环境。

`industrial-mixed-bench.py` 启动一个受控写入客户端（每 200ms 一个约 1,991 点的完整 sweep；压力过大时不堆积无界请求）及 4/8/16 个闭环查询客户端。按固定随机种子，40% 为轮换 8 个历史 20 分钟窗口的 2000 Series 聚合，20% 为单站 100 Series 聚合，20% 为历史单 Series 原始查询，20% 为已 ACK 的最近 5 个 sweep 聚合。同一 measurement 的写入持续触发正常 flush/compaction。每条查询校验 count/min/max/原始值，sum/mean 使用浮点容差核对；结束后检查总点数、重启后核对总点数、历史聚合及新写入的完整单 Series。采样 RSS、CPU、WAL、段数、缓冲点数、compaction backlog；新版脚本另记录健康端点的维护失败计数。QPS 为闭环吞吐，不等同开环 SLA；写入计划速率相同但实际 ACK 数量可能随负载不同。

#### 第一阶段：缓冲范围裁剪验证

活动/刷盘缓冲在原有每 RP 锁下保存真实时间上下界。仅当整个 generation 与查询的闭区间完全不相交时才跳过；迟到写入扩张范围，WAL 回放、失败 flush 合回、删除后的索引重建、全部刷盘与重建数据库均维护范围；generation 标识、点数不吻合或缺失时禁止裁剪。保持 LWW、tombstone 与文件格式语义。以下每配置独立运行 60 秒，候选仅包含范围裁剪（尚无后述发布公平性修复），旧版为 `3614d19`。延迟单位 ms，RSS 单位 MiB。

| 并发读 | 版本 | 查询 QPS | ACK 点/秒 | 写 P95/P99 | 历史宽 P50/P95/P99 | 实时宽 P50/P95/P99 | 单站/原始 P95 | 峰值 RSS |
|---:|---|---:|---:|---:|---:|---:|---:|---:|
| 4 | 旧 Mini | 46.6 | 9968 | 105.2/128.4 | 163.5/294.7/415.6 | 35.3/109.6/142.7 | 70.3/7.84 | 885 |
| 4 | 范围裁剪 Mini | 46.3 | 9933 | 99.4/168.0 | 160.8/324.0/446.9 | 31.2/108.7/187.2 | 72.2/11.01 | 851 |
| 4 | InfluxDB 1.12.4 | 18.7 | 9904 | 134.8/200.4 | 401.5/586.4/712.1 | 112.0/292.0/432.1 | 159.9/15.79 | 2398 |
| 8 | 旧 Mini | 58.1 | 9924 | 128.8/171.1 | 274.5/428.7/529.8 | 54.0/140.3/192.7 | 108.1/32.94 | 883 |
| 8 | 范围裁剪 Mini | 62.5 | 9935 | 118.7/153.2 | 257.2/386.8/438.9 | 55.7/130.1/203.0 | 98.3/32.18 | 859 |
| 8 | InfluxDB 1.12.4 | 18.6 | 8771 | 371.5/512.7 | 783.7/1227.9/1469.5 | 293.5/799.6/1116.4 | 294.2/69.08 | 3993 |
| 16 | 旧 Mini | 64.8 | 9450 | 277.9/357.8 | 487.8/766.2/971.8 | 70.4/291.2/378.6 | 200.9/155.31 | 971 |
| 16 | 范围裁剪 Mini | 69.0 | 9542 | 251.4/353.4 | 454.6/702.0/801.9 | 74.0/266.6/373.1 | 200.5/142.86 | 1033 |
| 16 | InfluxDB 1.12.4 | 19.7 | 7059 | 656.8/1388.0 | 1435.2/2519.1/2989.1 | 494.0/1578.1/2112.4 | 856.8/165.81 | 6245 |

九组均完成逐查询和重启校验，没有查询超时。4 并发的历史宽查询 P95/P99 小幅变差；8 并发 QPS 增 7.6%，历史宽 P95 降约 9.8%，16 并发 QPS 增 6.5%，历史宽 P95 降约 8.4%。16 并发峰值 RSS 较旧 Mini 高约 6.4%，并非所有指标均改善。本机该工作负载下 Mini 的闭环查询吞吐明显高于 InfluxDB，不能外推到所有查询或硬件。单次 60 秒不是长期稳定性结论。

#### 第二阶段：持续压力暴露发布饥饿

反向顺序（范围裁剪→旧版）每组连续运行 180 秒、8 并发读，约 1.78 百万新增点；旧版和范围裁剪版均没有完成一次后台 compaction 任务，峰值分别 35/36 个 segment。旧版 QPS 56.1、历史宽 P95/P99 455.8/634.2ms；范围裁剪版 56.9、444.1/528.6ms。说明只改善缓冲扫描不解决连续读的发布饥饿；旧版发布 gate 允许所有独立新读无限插队，长时间读流量可能使发布等待超时。

修复：服务器独立 SELECT（含普通/分块/快速 JSON/EXPLAIN ANALYZE）在 compaction 发布待命时暂缓进入；已持有读 lease 的请求中，内部嵌套读仍可继续，避免互锁，且读取 lease 仍可跨线程释放。等待/取消/超时会正确解除 admission 阻塞；不改变原有 30 秒 publish 超时或持久化安全策略。发布尚未开始即失败时删除本次未注册输出，保留所有注册输入；合并任务后续可重试。应用内部默认兼容已有嵌套调用，服务器及 CQ 独立入口使用公平 admission。

额外大缓冲专项（仅测试用 `MiniInflux__FlushThreshold=1000000`，非默认）：先写 298,650 点留在内存，8 并发继续混合 45 秒，活动缓冲峰值约 73–74 万点。旧/范围裁剪版 QPS 69.9/56.3，历史宽 P95 412.0/468.5ms，写入 ACK 9,710/9,821 点/秒，写 P95 208.7/165.9ms，RSS 1366/1307MiB，健康失败 0，重启校验均通过。本轮读吞吐反而下降约 19.6%，不能将范围裁剪描述为普遍提升；该设置下实时宽查询仍需遍历真正相交的大缓冲。未将大阈值改为默认。

#### 第三阶段：最终公平发布版 Native AOT

同一停止态 Mini fixture，按默认 50,000 点刷盘阈值、约 1 万点/秒同步 WAL、8 路读、持续三分钟再次验证。三个版本在独立进程运行，前两次顺序为范围裁剪→旧版，最终版单独复验；未与编译、其他引擎或数据生成并行。最终版原生 ELF 直接运行，无 dotnet/JIT 子进程。

| 指标 | 旧 Mini | 范围裁剪版 | 最终公平发布版 |
|---|---:|---:|---:|
| 查询 QPS | 56.1 | 56.9 | 64.1 |
| 写入 ACK 点/秒 | 9,903 | 9,923 | 9,943 |
| 写 HTTP P95/P99 (ms) | 164.4/239.7 | 141.8/207.8 | 123.2/155.6 |
| 历史宽 P50/P95/P99 (ms) | 282.1/455.8/634.2 | 281.6/444.1/528.6 | 254.7/385.9/458.2 |
| 实时宽 P50/P95/P99 (ms) | 60.8/167.9/250.4 | 60.8/152.7/212.1 | 54.0/135.7/194.5 |
| 峰值 RSS MiB | 972 | 1006 | 950 |
| 运行中完成合并任务 | 0 | 0 | 4 |
| 运行中段文件峰值 | 35 | 36 | 14 |
| 最终重启数据点数 | 14,725,436 | 14,729,418 | 14,733,400 |

最终版实际执行并校验 11,553 次查询和 900 次写入（1,791,900 新点），采样及最终健康失败次数为 0；历史宽 P99 降 27.8%，QPS 增 14.2%，写 P99 降 35.1%，段文件峰值降 60%。在写入持续进行时后台确实完成合并，未通过停写/停查或延迟到关闭来制造结果。末次采样仍有 1 个待合并任务，属持续写入期间正常新增，需继续关注长周期 backlog 而非要求始终为零。此前两版未采集健康失败计数，不据此推断其确切失败次数。

最终版 16 路并发独立 120 秒：8,202 次已逐项校验的查询（68.1 QPS）、584 次写入（9,659 ACK 点/秒），写 P95/P99 237.2/328.4ms，历史宽 465.9/714.5/838.0ms，实时宽 70.0/244.0/353.9ms（P50/P95/P99）；峰值 RSS 960MiB、14 段，运行中完成 1 次合并，健康失败/查询超时均为 0，重启后精确核验 14,104,244 点。与第一阶段 16 路 60 秒相比趋势良好，但运行时长不同，不能作严格等时同比。

大缓冲专项反向复测（最终版→旧版，同样预写 298,650 点、8 路/45 秒、100 万点测试阈值；定时负载结束后显式 flush 再做总数检查，flush 不计入负载延迟）：旧/最终 QPS 67.2/77.4，写入 ACK 9,665/9,836 点/秒，写 P95 204.6/141.2ms，历史宽 P95 456.9/369.2ms，实时宽 P95 263.1/202.5ms，峰值 RSS 1367/1413MiB，健康失败和查询超时均为 0，全部重启校验通过。前次下降没有在最终版的反向复测中重现；但 RSS 本轮略增且短时混合负载明显受缓存与共享机波动影响，仍保留默认刷盘阈值，不承诺特殊大缓冲配置全面无退化。

复现（同一停止态 fixture，以 Native AOT 可执行文件为输入；建议等时交替两轮）：

```bash
Storage__CompactionBlockPoints=1024 python scripts/industrial-mixed-bench.py \
  --baseline /path/to/old/MiniInflux --candidate /path/to/new/MiniInflux \
  --mini-fixture /path/to/industrial-bench-mini \
  --influx /path/to/influxd --influx-fixture /path/to/industrial-bench-influx \
  --work-root /path/to/bench --output /path/to/mixed.json \
  --readers 4 8 16 --seconds 180 --rounds 2
```

本阶段 683 项 xUnit 全通过；包含迟到覆盖、WAL 回放/flush、独立读 admission 与嵌套读、取消/超时释放、分块/普通查询及发布失败保留输入和清理输出。未使用实际 21.2GB 或百 GB 现场数据，也未测试多小时/日的连续运行；下一阶段优先用实站备份或更大合成历史、不同字段类型和长时间并发复测缓存淘汰、查询内存与 compaction/WAL backlog，不再以压缩率作为优化目标。

### 4 GiB 逻辑数据 / 5,000 测点扩容验收（2027-01-01）

本轮把上一轮 2,000 Series/约 1 GiB 的工业数据规模扩大到 5,000 Series/10,400 个 nominal sweep，共 51,765,860 个实际采样点（包含不规则时刻及稀疏缺点），两端重新从同一确定性生成器写入。原始 Line Protocol 流 **4,295,688,449 字节（4.0007 GiB）**，SHA256 均为 `ee2fdfd340bd18e1dc3f055bcdf9e41279d3b36074a39b7ed7b87970b5c9f0ac`。不落盘原始 4 GiB 文本文件，只流式写入隔离实例；合成数据物理占用远小于用户真实 21.2GB 数据目录，不能等同于 4 GiB 物理数据库或推断现场压缩率。Linux x64 Native AOT，官方 InfluxDB 1.12.4、同步 WAL、Mini 已有 1024 点/块历史布局，均独立写入并排空，完整核对 Series/点数/原始值/聚合。

| 初始 fixture | MiniInflux 8a30ce6 | InfluxDB 1.12.4 |
|---|---:|---:|
| ACK 点/秒（不含客户端生成） | 176,482 | 366,360 |
| 生成和写入点/秒 | 140,898 | 251,106 |
| 写后排空 (s) | 4.27 | 15.07 |
| 停止后磁盘实际分配 MiB | 175.29 | 246.84 |
| 段 / TSM 文件 | 13 | 3 |
| 首次重启 /ping (ms) | 260.5 | 257.7 |

写入为单次独立 fixture 生成结果，Mini 单客户端批量 ACK 仍落后于 InfluxDB，不能宣称读取优化同时消除了写入差距。压缩、编码输出、WAL、默认读解码并行度未修改。

#### 实际暴露的读瓶颈与修复

- 70,118 个历史列块分布于 13 个段；按旧 offset cache 估算需 32.41 MiB，略超固定全局 32 MiB，热单 Series 全历史查询跨段时反复淘汰。同样的磁盘布局，紧凑 offset 结构每块只保留查询需要的字段引用、时间边界、点数、ordinal、payload offset；每段内部名称去重，一个 Series 的连续物理段使用起点/长度、只有不连续部分才存额外 ordinal。保守估算 25.13 MiB，可在既有 32 MiB 全局、12 MiB 单文件上限内保留；不增加全局预算。冷构建直接解析经过 CRC 验证的 v4 headers，常见短名称使用栈缓冲和 span lookup，避免每块生成离线 repack 对象。独立同段冷请求以有界 striped single-flight 协调。已经存在 offset index 且选择稀疏时顺序 seek 读取目标列；密集扫描和旧格式保留原有顺序读。EXPLAIN ANALYZE 增加 offset_index_build_ms/calls 与 offset_index_block_reads。
- 同一字段的多个简单流式聚合（count/sum/mean/min/max）共用同一个累加器，保留原有时间顺序及浮点精度，异字段各自状态。
- 大库写入中的全历史 COUNT 出现秒级乃至合并发布超时。原聚合重复判断每个缓冲点线性扫描全部历史元数据（O(buffer × blocks)）。现在按 measurement/series/field 建排序区间，以二分证明是否可能重叠；重叠仍使用现有 LWW 准确路径。按 Series 筛选的 metadata pushdown 不再以文件路径覆盖同文件其他 Series；存在删除标记不得误用未过滤的 footer 汇总；COUNT fallback 先捕获缓冲再列举段，避免 flush 代际切换漏读，过滤删除并检查取消。
- 686 项 xUnit 全通过，新回归含超过旧索引容量的 28,000 blocks、不连续物理顺序、宽窄投影一致、dense fallback、CRC 身份变化、同字段别名/异字段、同文件多测点、迟到覆盖/删除。无格式、压缩或默认缓存容量变更。

#### 全历史 COUNT 与实时缓冲的专项复现

在同样停止态 fixture 的独立复制库中，写入 3 个额外 sweep 共 14,932 点（Mini 默认 50,000 点 flush 阈值以下），执行完整 `SELECT count(value) AS c FROM telemetry` 两次，并停止、重启再次验证，所有版本返回 **51,780,792**。以下普通查询为实测 HTTP 耗时，不含客户端生成、数据校验与进程启动：

| 版本 | 实时缓冲 COUNT P50 / P95 (ms) | 重启后 COUNT (ms) |
|---|---:|---:|
| 旧 Mini 8a30ce6 | 11,527.4 / 11,554.5 | 35.5 |
| 最终 Mini | 116.3 / 132.9 | 61.9 |
| InfluxDB 1.12.4 | 825.2 / 875.4 | 776.8 |

旧 Mini 和最终 Mini 的健康状态均为 ready/0 失败；实时缓冲 COUNT P50 降约 99%，重启后的纯历史 COUNT 本次则由 35.5→61.9ms，属于独立两次低样本测量。该结果不代表任意高重叠/删除/部分覆盖 COUNT 都能走元数据快路径。

#### 4 路持续混合读写（每个实例 90 秒）

写入一个 5,000 测点 sweep/200ms（理论约 24,888 点/秒），同时运行历史宽/站点/原始/最近已 ACK 窗口的闭环查询，历史窗口在 8 个时间段轮转。真实 ACK 速率随压力变化。下表旧版与中间 offset-only 版先后运行，最终版在补齐冷索引、共享累加及 COUNT 范围判断后单独复测；同一 fixture 但非严格同时测量。所有结果核对与重启总点数通过；维护失败统计包含结束后全历史 COUNT 验证（旧版脚本仅在最终 health 中记录到该错误）。

| 指标 | 旧 Mini | 中间 offset-only | 最终 Mini | InfluxDB 1.12.4 |
|---|---:|---:|---:|---:|
| 查询 QPS | 10.46 | 14.54 | 17.03 | 7.50 |
| 写入 ACK 点/秒 | 21,751 | 23,531 | 24,111 | 22,588 |
| 历史宽 P95/P99 (ms) | 1370.1/1665.8 | 974.8/1424.8 | 698.6/796.4 | 1427.2/2944.1 |
| 实时宽 P95/P99 (ms) | 499.0/782.0 | 348.8/581.6 | 285.3/358.1 | 613.8/701.0 |
| 写入 P95/P99 (ms) | 332.9/502.8 | 258.3/394.5 | 231.7/343.3 | 273.3/533.6 |
| 峰值 RSS MiB | 1345 | 982 | 1074 | 4316 |
| 运行中完成 compaction | 3 | 3 | 3 | — |
| 结束健康失败计数 | 1 | 2 | 0 | — |

最终版实际新写入 2,175,162 个点、重启精确核对 53,941,022 点，结束后的实时缓冲全库 COUNT 215.7ms、重启后 COUNT 89.8ms。旧版和中间版结束后的 health 记录 `compaction_publish`，最终版为 0。本轮最终版 4 路读吞吐较旧版增约 62.7%，历史宽 P99 降 52.2%；不外推为所有查询倍数提升。

#### 8/16 路与内存容量边界

同一 4 GiB 逻辑 fixture、同步 WAL、约 24,888 点/秒目标写入。8 路旧版/第一次和反向复测候选均为 90 秒；候选 16 路 120 秒。这里的候选为紧凑索引+共享聚合+索引化重叠判断版本；下一节进一步对更大数据规模的内存防护进行验证。

| 版本/并发 | 查询 QPS | ACK 点/秒 | 历史宽 P95/P99 (ms) | 峰值 RSS MiB | 结束 COUNT (ms) | 存储失败 |
|---|---:|---:|---:|---:|---:|---:|
| 旧 Mini / 8 | 20.91 | 23,099 | 1050/1400 | 982 | 27,378 | 0 |
| 候选 / 8 | 20.07 | 23,062 | 1117/1222 | 1010 | 173.3 | 0 |
| 候选 / 8 复测 | 21.68 | 23,450 | 1015/1133 | 1006 | 227.3 | 0 |
| 候选 / 16 | 22.61 | 18,443 | 1915/2113 | 1166 | 211.7 | 0 |

8 路 InfluxDB 对照在采样 RSS 达 6,632 MiB 时触发预设 5,500 MiB 软停止阈值，实测只持续 4.86 秒，不将短时 QPS/P99 当作同等 90 秒比较。已确认该次写入及重启后的点数正确。上述机器可见内存约 9.7 GiB，未设置 InfluxDB 独立硬限制，软阈值仅用于停止继续发请求。16 路 Mini 下写入速率从 8 路约 23k 下降至 18.4k 点/秒、历史宽 P95 接近 2 秒，表明并发饱和之后应限制同时执行的大查询并观察写入延迟，不应仅追求更多查询并发。

#### 读范围与冷/热偏移索引

同一 5000 Series 的轮转历史窗、原始查询、单站及全 Series 查询，使用相同停止态文件，fresh process 首次查询并非 OS 冷盘。最终冷索引处理与聚合状态共享后，正向及反向各一轮（5/8 次热样本）；以下为各轮 P50，不以两轮小样本推断生产 P99：

| 场景 | 旧 Mini 正向 / 反向 ms | 候选正向 / 反向 ms | InfluxDB 正向 ms |
|---|---:|---:|---:|
| 冷首宽聚合 | 461.7 / 279.5 | 403.2 / 331.4 | 529.6 |
| 全单 Series 首次 | 77.8 / 50.3 | 102.8 / 64.7 | 15.8 |
| 全单 Series 热 | 27.9 / 25.3 | 8.4 / 7.6 | 15.5 |
| 轮转宽聚合热 | 215.7 / 234.9 | 209.2 / 221.8 | 420.4 |
| 轮转站点热 | 10.0 / 12.6 | 7.0 / 7.6 | 5.8 |
| 窄原始热 | 0.75 / 0.78 | 0.84 / 0.75 | 0.64 |

全单 Series 热读持续提升，但首次建索引的查询仍慢于 InfluxDB，短样本热宽查询亦出现波动，不声称每个读场景都无退化。当前目标是大库连续读写性能、精确结果、内存安全及运行中合并稳定性。

### 发布候选补强：更大历史、重复写入及内存安全

4 GiB 逻辑 fixture 的 70,118 块元数据估算约 41MiB（包括 Series 索引预算）。如果仅把历史时长按同一合成模式等比例增加，20 GiB 逻辑约 2.59 亿点、35 万块；100 GiB 逻辑约 12.94 亿点、175 万块，旧的无界驻留元数据可能达约 1GiB。这是按本 fixture 的压缩/分块模式外推，不是实站物理容量、启动时间或吞吐量承诺。

- **重叠 COUNT**：原时间戳 fallback 会将所有历史块解码后保留在全库 HashSet 中。现先拍摄活动缓冲、按 series/field 的相交区间建立计划；单块且无缓冲重叠时流式解码并直接算 distinct，不保留整库集合；相连重叠区间（含部分时间窗和缓冲覆盖）按查询内存预算分批精确去重。规划/解码/集合内存保守计入查询预算，一个病态巨大重叠区间超预算时明确返回 memory limit，不以 OOM 或静默重复计数作为代价。保留 CRC、LWW、纳秒时间戳、旧格式顺序读取和删除语义。
- **元数据驻留**：默认估算预算 256MiB，`Storage.MaxSegmentMetadataCacheBytes` 可调，0 禁用保留；超预算的段仍被完整恢复及读取，RP 标记不完整，查询按段过滤所有目标 Series，不使用部分索引。正常 compaction 移除替换段及空索引记录；尚未引入自动 LRU 淘汰，超过预算的旧历史可能需要重复读取 footer。通过 stats/vars/metrics 观察预算及不完整 RP 数，避免把估算值当成整个进程 RSS 硬限制。
- **并发保护**：正值 `Storage.MaxConcurrentQueries` 现在覆盖独立服务端 SELECT（含普通、分块、快速原始查询），在持有 segment lease 前排队，取消/超时释放名额，嵌套读不重新排队；0 保留默认。16 客户端、显式上限 8 的 120 秒测试与默认无限制入口的前次测试相比，写 ACK 18,443→20,235 点/秒、查询 QPS 22.6→17.2，历史宽 P95 1915→2273ms，显示限流可让出部分写入能力但增加排队延迟，并非所有场景越小越好。两次健康失败都为 0；按业务写入 SLA 和查询长尾选择配置。
- **查询正确性**：标签索引已解析出空 Series 集合时，活动/刷盘缓冲也必须按空集合返回，避免无匹配标签的 count/sum 误算全部缓冲记录。相交谓词、多 Series 同段、迟到覆盖、删除和重启均有回归。

#### 精确最终源码的重叠与预算验收

在 51,765,860 历史点的独立复制库内，按同样的时间戳写入 4977 个覆盖值，点数必须保持不变。查询内存预算显式设为 128MiB；比较之前的时间戳全库集合实现与最终分批版本。启动、COUNT、覆盖后的原始值及重启 COUNT/原始值全部核对，源文件 SHA256 未改变：

| 指标 | 改造前（紧凑索引版） | 最终版默认元数据预算 | 最终版 8MiB 元数据预算 |
|---|---:|---:|---:|
| 重叠 COUNT (ms) | 8741.7 | 1527.9 | 1365.3 |
| 进程采样峰值 RSS MiB | 2550.1 | 484.7 | 468.2 |
| COUNT 估算查询峰值 bytes | 未计入完整集合 | 134,203,376 | 134,203,376 |
| 元数据估算驻留 bytes | 无界 | 42,966,594 | 6,129,076 |
| 标记不完整的 RP | — | 0 | 1 |
| 重启后重叠 COUNT (ms) | 5166.2 | 1725.6 | 1804.5 |
| 重启后实际 distinct 点数 | 51,765,860 | 51,765,860 | 51,765,860 |

查询内存预算控制估算的单次工作集合，不包含整个进程运行时、共享缓存等；旧版实际 RSS 约 2.49GiB，即使配置了 128MiB 也没有正确限制该 fallback。最终版同时减少内存与耗时，8MiB 是故意施压而非建议默认值。最终源码另行复验 8 路、90 秒、4GiB：19.46 QPS、22,746 ACK 点/秒，历史宽 P95/P99 1130.2/1297.9ms、RSS 峰值 1140MiB，运行中 3 次合并，存储失败/查询超时为 0，结束后 COUNT 311.4ms、重启核对 53,831,516 点。相较旧版等时 8 路，QPS 本轮低约 7%，P99 仍改善，写入小幅波动，属共享环境的一次压力复验；不承诺每轮吞吐或 RSS 都改善。

同时回归旧 1GiB/2000 Series 只读场景，精确最终版与 8a30ce6 对照一轮：冷宽 182.7→140.8ms，热宽（索引暖后）31.3→25.4ms，旋转宽 P50 120.9→64.1ms，单 Series 全量热 5.22→4.94ms；源文件及查询结果全通过。样本较少，不能当作生产长期尾延迟保证。

复现主要场景：

```bash
# 两端分别独立生成完全相同的 4GiB 逻辑 fixture（--keep 保留停止态目录）
Storage__CompactionBlockPoints=1024 python scripts/industrial-storage-bench.py \
  --engine mini --binary /path/to/MiniInflux --series 5000 --samples 10400 \
  --batch-samples 4 --work-root /path/to/bench --output /path/to/mini.json --keep
python scripts/industrial-storage-bench.py --engine influx --binary /path/to/influxd \
  --series 5000 --samples 10400 --batch-samples 4 --work-root /path/to/bench \
  --output /path/to/influx.json --keep

Storage__CompactionBlockPoints=1024 python scripts/industrial-scale-bench.py \
  --baseline /path/to/old/MiniInflux --candidate /path/to/new/MiniInflux \
  --influx /path/to/influxd --mini-fixture /path/to/industrial-bench-mini \
  --influx-fixture /path/to/industrial-bench-influx --work-root /path/to/bench \
  --output /path/to/scale.json --series 5000 --samples 10400 --live-count-sweeps 3

Storage__CompactionBlockPoints=1024 python scripts/industrial-count-overlap-bench.py \
  --baseline /path/to/old/MiniInflux --candidate /path/to/new/MiniInflux \
  --fixture /path/to/industrial-bench-mini --work-root /path/to/bench \
  --output /path/to/overlap.json --series 5000 --samples 10400 \
  --memory-mib 128 --metadata-budget-mib 256
```

#### 发布前验收结论（本地）

- 692 项 .NET/xUnit 全通过（无失败/跳过）；既有 OfflineRepackTests 的 xUnit2031 建议警告仍在，不影响测试。
- 精确最终源码 Linux x64 Native AOT 服务端和 CLI 实际发布构建成功，原生 ELF 运行；现有 `release-smoke.py` 验证 0.11.0 版本的两种可执行文件通过。
- 官方 InfluxDB 1.12.4 portable 备份、原生 CLI 导入、源备份 SHA256、删除、RP、标签、纳秒/字段类型和 14 万点历史布局查询全部通过；目标非空/破损 gzip 正确拒绝。
- 4 GiB/5000 点源数据、混合并发、重叠 COUNT、受限元数据、重启与旧 1 GiB 回归均在已验证范围无发布阻塞。未改文件格式、压缩策略、WAL 默认值或发布版本号。
- 真实 21.2GB 物理数据、百 GB 及多小时/日压测仍需要实站验收；启动仍需逐段读取 footer（保留内存有界不等于启动时间恒定），大范围无界查询仍受每查询内存/超时约束。建议作为下一版本候选进入常规发布流程，CI 及 Windows/Linux 正式打包冒烟全通过后再发布，不能把本机 Linux 测试替代 Windows 包验收。
