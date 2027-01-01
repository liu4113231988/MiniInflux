# MiniInflux.Net10

[English](#english) | [中文](#中文说明)

> 写入格式限制：一条 WAL 记录最多容纳 65,535 个序列，同一序列在单批中最多 255 个标签和 255 个字段；单个名称或字符串值最多 65,535 UTF-8 字节。超出上限返回错误，不会截断后确认成功。高基数批次可拆分重试。
> 含逗号的标签键或值、含等号的标签键，使用无歧义存储编码。旧版无法正确读取这种新版编码；回滚应使用升级前备份。

## English

MiniInflux.Net10 is a small single-node time-series database built with .NET 10 and ASP.NET Core Minimal API. It implements a practical subset of InfluxDB 1.x: Line Protocol writes, InfluxQL subset queries, WAL + segment storage, continuous queries, a small admin UI, and an offline management CLI.

### Highlights

- HTTP endpoints: `GET /ping`, `GET /health`, `GET /debug/stats`, `GET /debug/benchmark`, `GET /metrics`, `POST /write`, `POST /api/v2/write`, `GET|POST /query`, `POST /api/v3/query_influxql`
- InfluxQL subset: `CREATE DATABASE`, `SHOW ...`, `SELECT` (incl. `AS` aliases), `GROUP BY time(...)`, `fill(...)`, `SELECT ... INTO ...`, `DELETE`, `DROP SERIES`, `CREATE|SHOW|DROP CONTINUOUS QUERY`; `format=csv` server-side CSV output on both query endpoints
- Parameterized queries: `$name` placeholders in WHERE predicates bound per request on `/query` and `/api/v3/query_influxql` (no SQL text concatenation, parse-tree cached)
- Storage path: write queue, WAL recovery, segment compaction, schema registry, manifest/index metadata
- Offline InfluxDB 1.12 portable backup import with the official local `influx_inspect` decoder; no running InfluxDB is needed.
- Operations: admin UI at `/admin`; the separately published `miniinfluxctl` provides `benchmark`, `inspect`, `validate`, `repair`, `compact`, `backup`, and `restore`
- AOT-friendly: `PublishAot`, trimmed publish, source-generated JSON metadata

### Quick Start

```bash
dotnet run -c Release --project .\MiniInflux\MiniInflux.csproj
```

Default HTTP listen address is `http://0.0.0.0:8086`.

Build the standalone Native AOT management CLI:

```bash
dotnet publish .\MiniInflux.Cli\MiniInflux.Cli.csproj -c Release -r win-x64
miniinfluxctl inspect manifest --data ./data
```

`miniinfluxctl` takes an exclusive data-directory lock for all commands other than help. Stop the server before using it, so offline maintenance never races WAL or segment writes.

The checked-in [`appsettings.json`](../MiniInflux/appsettings.json) contains no credentials and leaves authentication disabled for local development. When authentication or TLS is disabled, MiniInflux logs a startup warning; enable them with environment variables or a secret file before exposing the service publicly.

Write a point:

```bash
curl -i -XPOST "http://localhost:8086/write?db=metrics&precision=ns" \
  -u admin:replace-with-a-strong-password \
  --data-binary "cpu,host=s1,region=cn value=0.64,temp=42i,ok=true 1710000000000000000"
```

Run a query:

```bash
curl -G http://localhost:8086/query \
  -u admin:replace-with-a-strong-password \
  --data-urlencode "db=metrics" \
  --data-urlencode "q=SELECT mean(value),max(temp) FROM cpu GROUP BY time(1m)"
```

Run a parameterized query (v1):

```bash
curl -G http://localhost:8086/query \
  -u admin:replace-with-a-strong-password \
  --data-urlencode "db=metrics" \
  --data-urlencode "q=SELECT value FROM cpu WHERE host = \$host AND value >= \$min" \
  --data-urlencode 'params={"host":"s1","min":0.5}'
```

Or via the v3 endpoint:

```bash
curl -XPOST http://localhost:8086/api/v3/query_influxql \
  -u admin:replace-with-a-strong-password \
  -H "Content-Type: application/json" \
  -d '{"db":"metrics","q":"SELECT value FROM cpu WHERE host = $host AND value >= $min","params":{"host":"s1","min":0.5}}'
```

### Configuration Notes

- `Data.Dir` controls the data directory and is preferred over legacy `MiniInflux:DataPath`
- `Data.BackupDir` enables managed online backup/restore paths; leave it empty to disable those HTTP endpoints
- `Http.BindAddress` is converted into ASP.NET Core `Urls`
- `Auth.Enabled` is the main auth switch; `Http.AuthEnabled` only exists for backward compatibility
- `ContinuousQuery.*` controls the CQ scheduler and catch-up behavior
- `Write.*`, `Wal.*`, and `Storage.*` provide request, durability, and query guardrails
- `Logging.FileMaxBytes` and `Logging.FileRetainedFileCount` control file-log rotation
- `Tls.Enabled` uses only the HTTPS listener on `Tls.Port`; disabled TLS emits a startup warning

### Current Scope

MiniInflux is usable as an InfluxDB 1.x compatible subset for small single-node workloads. It is not a full replacement for InfluxDB 1.x: advanced compatibility edges, long-running soak validation, and broader production features are still intentionally out of scope.

## 中文说明

一个使用 .NET 10 / ASP.NET Core Minimal API 实现的 InfluxDB 1.x 兼容子集时序数据库。

## 功能

- `GET|HEAD /ping`（返回 204，并带 `X-Influxdb-Version` 头；`GET /` 重定向到 `/admin`）
- `GET /debug/stats`：设置启动环境变量 `MiniInflux__WriteDiagnostics=true` 可启用写入/flush 分阶段累计计时，返回 `WriteDiagnosticsEnabled`、`WritePhaseMilliseconds` 和 `WritePhaseCounts`。默认关闭；计数为进程级，重启清零，阶段可能嵌套或并行，不能相加当成总耗时或 CPU 占比。该开关仅从环境变量读取。
- `POST /write?db=metrics&precision=ns|u|ms|s|m|h`
- `POST /api/v2/write?bucket=metrics&org=&precision=...`（v2 兼容写入，`bucket` 支持 `db/rp` 形式，接受 `Authorization: Token xxx`）
  - `org` 按 InfluxDB 2.x 必填参数接收，但服务端没有 org 模型，值会被忽略；鉴权只认 token 与 `bucket`
- `GET|POST /query?db=metrics&q=...&format=csv`（`format=csv` 返回服务器端 CSV）
- `POST /api/v3/query_influxql`（JSON 请求体 `{db, q, params?, format?(json|csv), epoch?}`）
- Line Protocol 写入
  - 首次向不存在的 `db` 写入时会自动创建数据库和默认 RP `autogen`
- InfluxQL 子集：
  - `CREATE DATABASE name`
  - `SHOW DATABASES`
  - `SHOW MEASUREMENTS`
  - `SHOW FIELD KEYS`
  - `SHOW TAG KEYS FROM measurement`
  - `SHOW TAG VALUES FROM measurement WITH KEY = tagKey`
  - `CREATE CONTINUOUS QUERY ... BEGIN SELECT ... INTO ... END`
  - `SHOW CONTINUOUS QUERIES`
  - `DROP CONTINUOUS QUERY ... ON db`
- `SELECT * FROM measurement [WHERE ...] [GROUP BY time(1m[, offset])] [tz('zone')] [ORDER BY time DESC] [LIMIT n]`
  - 支持 `FROM (<select ...>)` 聚合型子查询第一版
  - 聚合函数：`count,sum,mean,min,max,first,last,spread,stddev,median,percentile`
  - 序列函数：`difference,derivative,non_negative_derivative,moving_average,cumulative_sum,integral,elapsed`
  - 采样/排名函数：`top,bottom,sample`
  - 已支持 `GROUP BY time(...)`、`GROUP BY tag`、`GROUP BY time(...),tag`
  - 已支持 `GROUP BY time(1h, 30m)` bucket 偏移与 `GROUP BY time(1h) tz('Asia/Shanghai')` 时区输出（负偏移亦可）
  - `HOLT_WINTERS` / `HOLT_WINTERS_WITH_MONTHLY` 提供基础序列预测；`HISTOGRAM(field, bound)` 返回小于或等于边界的数值计数，不是完整分桶直方图。
  - `FROM m1,m2`、`FROM /regex/`、嵌套聚合及未知函数（例如误写 `MEEN`）返回明确查询错误，不返回伪正常的空值。
  - 已支持 `GROUP BY *`，用于在 `SELECT INTO` / Continuous Query 中保留源 tags
  - 已支持 `fill(none|null|previous|linear|zero)`、`ORDER BY time DESC`、`SLIMIT`、`SOFFSET`
  - 已支持 `AS` 别名（`SELECT mean(value) AS m FROM cpu`）；`time = X` 相等过滤（min=max 区间）
- `SELECT ... INTO ...`
  - 支持写回 `measurement`、`db.measurement`、`db.rp.measurement`
- `DELETE` / `DROP SERIES`
  - 支持 `DELETE FROM measurement ...`
  - 支持 `DELETE FROM rp.measurement ...`
  - 支持 `DROP SERIES FROM m1,m2 WHERE ...`
- 查询保护与观测
  - chunked query response
  - gzip 边界：仅当请求带 `Accept-Encoding: gzip`（`q=0` 视为拒绝）且路径属于 `/query`、`/api/v3/query_influxql`、`/admin/api`、`/metrics`、`/debug/stats`、`/debug/benchmark` 时压缩响应体；请求体仅在带 `Content-Encoding: gzip` 时解压（当前用于写入）。空响应（204/304）会在开始发送前撤销 `Content-Encoding`，不压缩静态资源、`/ping`、`/health`
  - query count / error / timeout / rows / scanned points / duration buckets
  - `MaxQueryDuration`、`MaxQueryPoints`、`MaxResponseRows`、`MaxQueryMemoryBytes`
- 写入保护
  - `MaxRequestBodyBytes`、`MaxBufferPoints`、`MaxBufferBytes`
  - 磁盘空间门控：空闲空间低于 `MinFreeDiskBytes` 时写入直接返回 503（5s 缓存探测），并在存储故障解除后周期探测自动恢复写路径
- 权限与认证
  - HTTP Basic 认证（全权）；query 参数认证默认关闭，仅兼容模式启用
  - `Authorization: Bearer/Token` 命名 token（`POST/GET /admin/api/tokens`、`DELETE /admin/api/tokens/{id}`），创建时可指定权限分级 `all`（默认）/`read`/`write`：`read` 仅可查询与只读管理，`write` 仅可写入；存量 token 缺省按 `all` 处理
  - 配置文件中的单一超级管理员账号
  - 不支持运行时创建用户、改密或按 db 授权
- WAL + Segment 存储
  - 查询保留 compaction 旧段直到读取结束；合并编码可并行，发布、元数据缓存失效与旧段删除在读取完成后进行。长时间查询或未释放的流式枚举会延后合并发布；这不提供与并发写入、删除之间的完整事务快照。
- Segment v4 列编码（codec 字节自 v3 引入）：时间戳 `delta-of-delta/Gorilla`、浮点 `legacy XOR/Gorilla`、整数 delta、bool bit-pack、string 字典
- 自适应浮点压缩策略：热数据保持 `legacy_raw`、`legacy_brotli`、`gorilla_raw` 的体积/速度折中选择；L2 历史重编码仅在候选显示明显可压缩性时尝试 `gorilla_brotli`，避免为很小的节省增加解码 CPU。所有候选继续使用 v4 既有编码标识。
- 存储健壮性
  - 在线备份一致性：备份前 flush + WAL checkpoint，备份期间暂停 compaction/shard 过期，manifest 最后拷贝并补齐引用段
  - 墓碑 GC：compaction 全量重写 shard 后回收已应用的 delete 覆盖范围，DELETE 不再留下永久读放大
  - 部分过期：compaction 合并时丢弃早于 `now - duration` 的点（有界 RP），shard 内数据不再陪跑到整 shard 老化
  - 损坏段隔离：结构校验失败（magic/尺寸/CRC/元数据/长度前缀/截断）的 segment 进入 quarantine，不再被查询反复读取；瞬时 IO 错误（共享违例、磁盘抖动）不隔离，该次读取跳过、下次重试，`/debug/stats` 报告计数
  - 缓存上限：CRC 校验缓存与 Last Value Cache 均有逐出上限（`LastValueCacheMaxEntries`），超限回退全扫保证正确性
- 独立管理 CLI `miniinfluxctl`：`benchmark`、`inspect`、`validate`、`repair`、`compact`、`backup`、`restore`
- Native AOT 友好：无动态代理、JSON Source Generator

## 运行

```bash
dotnet run -c Release --project .\MiniInflux\MiniInflux.csproj
```

默认监听 `http://0.0.0.0:8086`。当前配置同时兼容旧版 `MiniInflux:DataPath`，也支持更接近 InfluxDB 1.x 风格的 `Data`、`Http`、`Logging` 段。

独立 CLI 的 AOT 发布与使用：

```bash
dotnet publish .\MiniInflux.Cli\MiniInflux.Cli.csproj -c Release -r win-x64
miniinfluxctl inspect manifest --data ./data
```

除 `help` 外，CLI 会独占锁定数据目录；执行离线检查、修复、压缩、备份或恢复前应先停止服务端，避免与 WAL 或段文件写入并发。

仓库内提交的 [`appsettings.json`](../MiniInflux/appsettings.json) 不含可用密码，且默认关闭认证；认证或 TLS 关闭时启动会输出 Warning。对外暴露前请通过环境变量或 secret 文件启用认证与 TLS。

## Docker 部署与恢复

```bash
docker build -t miniinflux:local .
export Auth__Password='<设置一个独立的强密码>'
docker run -d --name miniinflux \
  -p 127.0.0.1:8086:8086 -v miniinflux-data:/app/data \
  -e Auth__Enabled=true -e Auth__Password -e Wal__SyncOnWrite=true \
  -e Data__BackupDir=/app/data/backups miniinflux:local
```

- 容器在 Production 环境运行，必须显式配置认证。TLS 部署还须设置 `Tls__Enabled`、`Tls__CertPath` 和 `Tls__Password`，映射 HTTPS 端口（默认 `8087`）；镜像探针自动使用实际监听端口和协议。
- 将卷挂载到 **`/app/data`，而非 `/app/data/instance`**。实际数据库在子目录 `instance`，待恢复目录和锁文件是它的同卷兄弟路径；重启切换时不重命名挂载点。自定义 `MINI_INFLUX_DATA` 时也要遵循这个布局，宿主机绑定目录须允许镜像内置的非 root `app` 用户写入。
- 如果旧镜像把 `db`、`meta`、`wal` 直接写在卷根目录，新镜像会拒绝启动，避免误建空库。先停旧服务并保留整卷备份，再离线将数据库树移至同一卷的 `instance` 子目录，或将原生 MiniInflux 备份恢复到新卷。若有未应用的旧版恢复任务，先用原环境处理，不要直接搬动正在运行的卷。
- 使用 `/admin/backup?path=名称` 和 `/admin/restore?path=名称`（POST，管理员认证）；恢复请求只暂存，随后重启容器完成切换。对已配置的 Docker 备份目录定期做离线副本。

## 从 InfluxDB 1.x 迁移

### 离线导入 InfluxDB 1.12 portable 备份

`miniinfluxctl` 可直接读取 `influxd backup -portable` 目录中的 `.manifest`、`.meta` 和 shard 归档。它调用指定的 InfluxDB 1.12 官方 `influx_inspect` 离线校验和解码 TSM，不需要启动或还原到 InfluxDB 服务。这不是 MiniInflux 原生 `restore` 命令。

```bash
miniinfluxctl import influxdb-portable --path /backups/plant \
  --db plant --data /srv/miniinflux/plant-imported --influx-inspect /opt/influxdb-1.12/influx_inspect --dry-run
miniinfluxctl import influxdb-portable --path /backups/plant \
  --db plant --data /srv/miniinflux/plant-imported --influx-inspect /opt/influxdb-1.12/influx_inspect
```

- `--path` 可传入备份目录或对应的 `.manifest` 文件；若目录里有多个清单，请传具体文件。只导入该清单列出的分片，不会自动重组增量备份链；不支持 legacy 格式。Windows 请传本机可信的 `influx_inspect.exe` 的绝对路径。
- `--db NAME` 可选，按大小写精确匹配源数据库名，只导入该库在所选清单中的分片，不改名。省略时导入清单中的全部库。指定库在清单中没有分片时会报错，不创建目标库。
- 保留数据库和保留策略名称、纳秒时间戳、标签和支持的字段类型（有符号整型、浮点、布尔、字符串），不把已删除的点重新导入。为保护历史数据，新库的保留时长为无限；源库用户、连续查询和保留时长不迁移，需另行配置。
- `--data` 必须是新目录或空目录，且不能在备份目录内。备份只读，导入先在目标同卷暂存，成功后才切换到目标路径。`--dry-run` 也会读取、验证和暂存数据，但不会保留结果。所需空间包括目标库及当前解压的分片，请为大备份提前留足空间。
- 导入期间会在暂存库内按分片分批归并小段文件，完成最后一轮归并后才写入目标目录。归并单批最多读取 32 个输入段；需要短暂同时保留输入和输出。不要删除运行中的 `.influx-import-*` 或其中的 `.seg`。文件数量和实际大小取决于数据分布、压缩率及窗口。
- 默认在终端 stderr 输出带时间的阶段日志（计划、解压、TSM 校验、解码写入、分批归并、最终归并、保存元数据、发布、清理），每 10 秒输出一次心跳，包括当前源分片、已完成/总分片数、累计暂存字段值、平均处理速率、总耗时和阶段耗时（切换时还记录上一阶段用时）。分片百分比只表示已处理的源归档比例；100% 后仍需等待最终归并和发布，不能据此判断整个任务完成。最终归并记录当前目标分片和归并前后的文件/字节数。
- 成功时 stdout 输出 `import complete`（或 dry-run 验证结果）、目标路径、分片数和字段值数；`--format json` 的 stdout 仍是单个 JSON 结果。使用 `--quiet` 可关闭进度日志，错误仍写 stderr。需要保留日志时可使用 shell 重定向：例如 PowerShell 将上面的导入命令末尾追加 `2>&1 | Tee-Object -FilePath .\import.log`（文本输出）；日志文件应位于备份和目标目录之外。脚本消费 JSON 时用 `> result.json 2> progress.log`。只有退出码为 0 且成功结果输出后才认为导入完成。

- 用新目录启动独立 MiniInflux 验证后再切换生产。核对分库、保留策略、时间范围、标签和字段类型；不要覆盖正在使用的数据目录。

### 在线迁移或旧版 gzip 文件

`InfluxMigrator` 通过 InfluxDB 1.x HTTP API 查询并传输数据。其原始导出保留纳秒时间戳和系列标签，按源库字段类型编码；降采样模式按时间桶有意改写时间戳。同一字段存在多种类型或无符号整型等不兼容类型时会报错，不会静默转换。旧版无精度标记的 gzip 文件仍按毫秒导入，其中已经丢失的精度或类型只能从原库重新导出。

## 查询、写入与调度能力

- `GROUP BY` 支持 `time`、`tag`、`time+tag`、`GROUP BY *`、`fill`、`SLIMIT/SOFFSET`、`top/bottom/sample` 等常用组合。
- `SELECT INTO` 支持将查询结果写回目标 measurement，并保留纳秒级时间戳。
- Continuous Query 支持基础调度、`RESAMPLE EVERY/FOR`、最近 bucket 受控重算，以及按 CQ 维度导出运行指标。
- 查询执行路径支持聚合下推、字段范围 predicate skip、regex tag 候选预筛选，以及 segment 内按 `measurement/tag/time` 的列级解压前跳过。 对符合条件的无重叠数字单字段历史数据，支持直接列投影与时间桶聚合；数值 epoch JSON 不重复格式化时间戳。
- 写入不存在的数据库时，会自动创建数据库和默认 RP `autogen`，对齐 InfluxDB 1.x 常见使用方式。

## 配置

默认 `appsettings.json`：

```json
{
  "MiniInflux": {
    "DataPath": "./data",
    "FlushThreshold": 50000
  },
  "Data": {
    "Dir": "./data",
    "QueryLogEnabled": true
  },
  "Http": {
    "Enabled": true,
    "BindAddress": "0.0.0.0:8086",
    "AuthEnabled": false,
    "LogEnabled": true,
    "SuppressWriteLog": false,
    "AccessLogPath": "",
    "AccessLogStatusFilters": [],
    "WriteTracing": false
  },
  "Auth": {
    "Enabled": false,
    "Username": "admin",
    "Password": "",
    "AuditFailures": true,
    "AllowQueryCredentials": false,
    "TrustedProxyAddresses": [],
    "MaxFailedAttempts": 5,
    "FailureWindowMs": 60000,
    "LockoutMs": 300000
  },
  "Logging": {
    "Level": "Information",
    "SystemLevel": "Warning",
    "ConsoleEnabled": true,
    "FileEnabled": false,
    "FilePath": "./logs/miniinflux.log",
    "FileMaxBytes": 10485760,
    "FileRetainedFileCount": 5
  },
  "ContinuousQuery": {
    "Enabled": true,
    "CheckIntervalMs": 5000,
    "MaxCatchUpRunsPerCycle": 8,
    "RecomputeRecentBuckets": 0,
    "InitialBackfillDuration": "0s"
  },
  "Wal": {
    "Fsync": true,
    "FsyncIntervalMs": 1000,
    "SyncOnWrite": false,
    "MaxWalFileBytes": 16777216
  },
  "Write": {
    "QueueCapacity": 100000,
    "BatchSize": 10000,
    "MaxRequestBodyBytes": 26214400
  },
  "Storage": {
    "RpCheckIntervalMs": 60000,
    "MaxSeriesPerDatabase": 10000000,
    "MaxFieldsPerMeasurement": 1024,
    "MaxResponseRows": 100000,
    "MaxQueryPoints": 1000000,
    "MaxBufferPoints": 1000000,
    "MaxQueryDurationMs": 30000,
    "MaxConcurrentQueries": 0,
    "MaxBufferBytes": 0,
    "MaxQueryMemoryBytes": 536870912,
    "MaxSegmentMetadataCacheBytes": 268435456,
    "MinFreeDiskBytes": 1073741824,
    "LastValueCacheMaxEntries": 1000000,
    "FlushColdDurationMs": 600000,
    "CompactionTargetBytes": 536870912,
    "CompactionBlockPoints": 8192,
    "ReadDecodeParallelism": 1,
    "MaxSegmentFileBytes": 536870912,
    "MinSegmentFileBytes": 0,
    "MinSegmentFillRatio": 0.5,
    "CompactionMaxWriteBytesPerSecond": 0
  },
  "Tls": {
    "Enabled": false,
    "Port": 8087,
    "CertPath": "",
    "Password": ""
  },
  "Urls": "http://0.0.0.0:8086"
}
```

说明：

- 仓库配置不含可用密码；生产环境请通过 `Auth__Password` 注入 secret
- `Http.AuthEnabled` 仍然保留在示例中，是为了说明旧配置兼容路径；实际优先读取的是 `Auth.Enabled`

设计参考了 InfluxDB 官方配置/日志项思路，但当前只实现了与 MiniInflux 现阶段能力匹配的子集：

- `Data.Dir`：数据目录；优先级为 `MINI_INFLUX_DATA` 环境变量 > `Data:Dir` > 旧版 `MiniInflux:DataPath` > `./data`
- `Data.QueryLogEnabled`：是否记录查询语句
- `Data.BackupDir`：在线管理接口允许使用的备份根目录；留空时禁用在线备份与恢复
- `Http.Enabled`：是否启用 HTTP 服务；关闭后仍可使用管理 CLI
- `Http.BindAddress`：监听地址，会自动映射成 ASP.NET Core 使用的 `Urls`
- `Auth.Enabled`：认证总开关，启用后 `/write`、`/query`、诊断接口和管理台均要求认证
- `Http.AuthEnabled`：旧版兼容开关；仅在未配置 `Auth.Enabled` 时作为回退
- `Auth.Username`：唯一超级管理员用户名
- `Auth.Password`：唯一超级管理员密码；启用认证时不能为空
- `Auth.AuditFailures`：是否记录认证失败和限流审计日志
- `Auth.AllowQueryCredentials`：允许 `u` / `p` query 参数认证的兼容开关，默认关闭
- `Auth.TrustedProxyAddresses`：允许使用 `X-Forwarded-For` 的反向代理 IP 白名单；留空时只使用连接 IP
- `Auth.MaxFailedAttempts`：单个客户端地址在窗口期内允许的最大失败次数，`0` 表示关闭限流
- `Auth.FailureWindowMs`：失败计数窗口，默认 `60000`
- `Auth.LockoutMs`：触发限流后的锁定时长，默认 `300000`
- `Http.LogEnabled`：是否启用访问日志
- `Http.SuppressWriteLog`：是否抑制 `/write` 请求访问日志
- `Http.AccessLogPath`：访问日志文件路径；留空时写到应用 logger
- `Http.AccessLogStatusFilters`：按状态码筛选访问日志，例如 `["4xx","5xx","503"]`
- `Http.WriteTracing`：记录 `/write` 原始请求体，便于排障，默认应关闭
- `Logging.Level`：应用日志级别，支持 `Trace`、`Debug`、`Information`、`Warning`、`Error`、`Critical`
- `Logging.SystemLevel`：框架/系统日志级别，默认为 `Warning`，用于压制 ASP.NET Core 等框架日志噪声
- `Logging.ConsoleEnabled`：是否输出到控制台
- `Logging.FileEnabled`：是否输出到文件
- `Logging.FilePath`：应用日志文件路径
- `Logging.FileMaxBytes`：单个日志文件触发滚动的大小，`0` 表示关闭大小滚动
- `Logging.FileRetainedFileCount`：保留的历史滚动日志数量
- `ContinuousQuery.Enabled`：是否启用 Continuous Query 后台调度器
- `ContinuousQuery.CheckIntervalMs`：调度扫描周期
- `ContinuousQuery.MaxCatchUpRunsPerCycle`：单次扫描最多补跑多少个 bucket
- `ContinuousQuery.RecomputeRecentBuckets`：每轮额外重算最近多少个已关闭 bucket，默认 `0` 关闭
- `ContinuousQuery.InitialBackfillDuration`：当 CQ 未显式声明 `RESAMPLE FOR` 时，首次创建或长时间停机恢复后默认允许补跑的窗口
- `Storage.MinFreeDiskBytes`：健康检查要求的数据卷最小剩余空间；Production 必须设置为非零值
- `Storage.MaxQueryDurationMs`：单次查询的时间上限（毫秒）；`0` 表示不限制。仓库默认配置为 `30000`，未配置时的代码默认值为 `10000`
- `Storage.MaxConcurrentQueries`：独立服务端 SELECT 请求并发上限（普通、分块和快速查询均适用）；`0` 表示不限制入口请求，慢路径仍有内部并发保护。排队计入查询超时，取消会释放名额。
- `Storage.MaxSegmentMetadataCacheBytes`：段 footer 元数据及 Series 索引的估算保留预算，默认 256 MiB，`0` 禁用保留。超预算时继续恢复完整 Series/Schema，并对不完整 RP 回退到按文件读取 footer，不能把部分索引当作完整索引；不会无限保留新历史块元数据。正常 compaction 回收已替换段的缓存。该值是保守估算预算，不是进程 RSS 硬上限。可通过 `/debug/stats`、`/debug/vars`、`/metrics` 观察预算、估算使用量和不完整 RP 数量。
- `Storage.MaxSegmentFileBytes`：单个 segment 文件的目标大小上限，默认 512 MiB
- `Storage.MinSegmentFileBytes`：flush 门控——估算字节低于该值的缓冲数据暂不生成 segment（避免小文件散射），累积到更大体积或冷数据超时后再落盘；`0` 表示不限制。WAL 已持久化这些点，延迟只推迟 WAL 截断，不丢数据
- `Storage.MinSegmentFillRatio`：普通 flush 和旧版物化归并的尾合并填充率下限，不用于过滤输入 segment。现代在线/离线归并以实际编码字节及索引大小切分输出，最后一个文件允许小于目标；单个无法拆分的块可能超出目标。
- `Storage.CompactionMaxWriteBytesPerSecond`：分层压缩的写入限速（字节/秒）；`0` 表示不限速
- `Storage.LastValueCacheMaxEntries`：last-value 缓存的最大条目数
- `Storage.FlushColdDurationMs`：低于 `FlushThreshold` 的缓冲数据连续无写入多久后生成 segment；默认 10 分钟，期间数据已由 WAL 持久化且查询可见
- `Storage.CompactionTargetBytes`：分层压缩每批目标大小；默认 512 MiB，用于减少小 segment 数量，并受单个 shard 实际数据量限制
- `Storage.CompactionBlockPoints`：现代归并后的单字段列块点数上限（256–8192，默认 8192）；读密集、多测点窄时间窗可试 1024 或 2048，以更多块头/索引换取更少无关解码。不主动重写已有段，不改变 WAL 或热写入刷盘策略。
- `Storage.ReadDecodeParallelism`：宽范围数字单字段投影解码的最大并行工作数（1–8，默认 1 即串行，实际不超过 CPU 核数；4 可作为聚合密集实例的试配值）。顺序读取相关编码块，每批最多 64 个且受 8 MiB 解码临时预算约束；同一进程最多一个查询进入并行区，其他查询继续串行。已缓存的列块直接复用，并发冷读共享解码与 CRC 校验。不会预读整库、增加压缩等级，或修改 v4 段格式。宽范围（至少 64 个候选列块）查询中的 v4 数值投影，在现有临时预算中最多划出 2 MiB，按 codec、压缩方式、类型、样本数和完整编码字节复用相同块的解码结果；查询结束即释放，各列仍独立，非重复块正常解码。
- `EXPLAIN ANALYZE SELECT ...`：投影读路径额外给出元数据计划、段打开、CRC、编码负载读取、解码及聚合的毫秒数和调用次数，以及相同时间戳/数值块复用命中数。内层阶段与外层阶段重叠；并行解码为各块累计 elapsed 时间（可超过总墙钟耗时），不能直接相加。普通查询不启用计时；`EXPLAIN` 不执行查询。
- `Wal.Fsync`：是否启用 WAL 定时刷盘（`SyncOnWrite=false` 时生效）。默认写入确认不等待 fsync，进程或系统崩溃可能丢失已确认的写入。
- `Wal.SyncOnWrite`：启用后，写入队列在确认成功前等待该 WAL 批次执行 `Flush(true)`，代替定时刷盘。建议不接受已确认写入在进程崩溃时丢失的场景设置 `Wal__SyncOnWrite=true`，并对实际卷测试写入延迟和吞吐。该选项不提供副本，也不承诺所有文件系统、卷或硬件在断电后都能恢复。
- `Wal.FsyncIntervalMs`：WAL fsync 定时器周期，默认 `1000`；仅在定时刷盘模式生效，调度周期不是严格的数据丢失时间上限。设为 `0` 会停用定时刷盘，只在轮转（包括回收当前 WAL 的 checkpoint）及正常关闭时刷盘。
- `Wal.MaxWalFileBytes`：单个 WAL 文件轮转阈值，默认 16 MiB；checkpoint 之前的旧 WAL 文件会被删除

环境变量兼容：

- `MINI_INFLUX_DATA` 可继续覆盖数据目录

## 单一超级管理员认证

MiniInflux 使用配置驱动的单一超级管理员模型，不维护数据库内用户表，也不读取数据目录中的旧 `meta/auth.json`。

启用认证：

```json
{
  "Auth": {
    "Enabled": true,
    "Username": "admin",
    "Password": "replace-with-a-strong-password"
  }
}
```

启用后，`/write`、`/query`、诊断接口和 `/admin` 管理台均使用同一账号认证。支持两种凭据形式：

- HTTP Basic（超级管理员账号）：`curl -u admin:replace-with-a-strong-password "http://localhost:8086/query?q=SHOW%20DATABASES"`
- 命名 token（`Authorization: Bearer <token>` 或 `Authorization: Token <token>`）：通过 `POST /admin/api/tokens` 创建，可指定权限分级 `all`（默认）/`read`/`write`；`read` 仅可查询与只读管理，`write` 仅可写入。存量 token 缺省按 `all` 处理

`/ping` 与 `/health` 不要求认证：启用认证后 `/health` 只返回 `ready`/`unhealthy` 与 `pass`/`fail`，不再暴露失败组件名、失败次数与失败时间；未启用认证时返回完整诊断信息。

若必须兼容旧客户端，可显式配置 `Auth.AllowQueryCredentials=true`；此模式会增加 URL 泄露风险，不建议在生产环境使用。

账号或密码修改后需要重启服务。`CREATE USER`、`ALTER USER`、`DROP USER`、`GRANT`、`REVOKE`、`SHOW USERS` 和 `SHOW GRANTS` 不受支持。

当同一客户端地址在 `Auth.FailureWindowMs` 窗口内连续失败达到 `Auth.MaxFailedAttempts` 后，系统会在 `Auth.LockoutMs` 内拒绝新的认证尝试，并在日志中记录失败与锁定事件。管理台登录页会直接提示剩余等待时间。

生产环境建议使用 ASP.NET Core 标准环境变量覆盖明文配置：

```text
Auth__Enabled=true
Auth__Username=admin
Auth__Password=<strong-password>
```

## 日志示例

只输出到控制台：

```json
"Logging": {
  "Level": "Information",
  "ConsoleEnabled": true,
  "FileEnabled": false,
  "FilePath": "./logs/miniinflux.log"
}
```

同时输出到文件：

```json
"Logging": {
  "Level": "Debug",
  "ConsoleEnabled": true,
  "FileEnabled": true,
  "FilePath": "./logs/miniinflux.log"
}
```

只记录异常访问请求：

```json
"Http": {
  "LogEnabled": true,
  "SuppressWriteLog": true,
  "AccessLogPath": "./logs/access.log",
  "AccessLogStatusFilters": ["4xx", "5xx", "503"]
}
```

说明：

- 应用日志和访问日志是分开的；`Logging.*` 控制应用 logger，`Http.*` 控制 HTTP 访问日志
- `SuppressWriteLog=true` 适合高吞吐写入场景，避免 `/write` 访问日志过大
- `WriteTracing=true` 会记录原始写入内容，只建议在短时排障时开启
- `QueryLogEnabled=true` 会记录查询语句，便于排查查询行为和性能问题

## AOT 发布

```bash
dotnet publish -c Release -r linux-x64
# 或
dotnet publish -c Release -r win-x64
```

## 基本使用

```bash
curl -G http://localhost:8086/query --data-urlencode "q=CREATE DATABASE metrics"

curl -i -XPOST "http://localhost:8086/write?db=metrics&precision=ns" \
  --data-binary "cpu,host=s1,region=cn value=0.64,temp=42i,ok=true 1710000000000000000"

curl -G http://localhost:8086/query \
  --data-urlencode "db=metrics" \
  --data-urlencode "q=SELECT * FROM cpu LIMIT 10"

curl -G http://localhost:8086/query \
  --data-urlencode "db=metrics" \
  --data-urlencode "q=SELECT mean(value),max(temp) FROM cpu GROUP BY time(1m)"
```

说明：

- 如果 `metrics` 还不存在，上面的第一次 `/write?db=metrics` 会自动创建数据库和默认 RP `autogen`。
- 也仍然支持显式执行 `CREATE DATABASE metrics`，便于与 InfluxDB 1.x 的常见运维流程保持一致。

## 参数化查询

`/query` 与 `/api/v3/query_influxql` 支持在 WHERE 谓词中使用 `$name` 占位符，请求时通过 `params` 绑定实际值：

```bash
# v1 /query：params 为 JSON 对象（query string 或 form）
curl -G http://localhost:8086/query \
  --data-urlencode "db=metrics" \
  --data-urlencode "q=SELECT value FROM cpu WHERE host = \$host AND value >= \$min" \
  --data-urlencode 'params={"host":"s1","min":0.5}'

# v3 端点：params 放在 JSON 请求体内
curl -XPOST http://localhost:8086/api/v3/query_influxql \
  -H "Content-Type: application/json" \
  -d '{"db":"metrics","q":"SELECT value FROM cpu WHERE host = $host AND value >= $min","params":{"host":"s1","min":0.5}}'
```

绑定规则与限制：

- 值在解析树级别绑定，永不拼回查询文本，因此不存在注入面；`' OR 1=1 --` 这类值只会被当作普通字面量过滤
- 字符串 / 布尔 / null 值绑定 tag 谓词，数值绑定 field 谓词；`=~` / `!~` 仅接受字符串（正则）；范围操作符要求数值
- `time` 的占位符接受 RFC3339 时间字符串或数值时间戳，并与查询内字面量时间范围取交集
- 缺少参数返回错误 `missing parameter: $name`；OR 谓词与非 SELECT 语句中的占位符不支持
- 相同查询文本的解析结果跨请求缓存复用，不同参数值只做绑定，不重复解析

## Continuous Query

支持：

- `CREATE CONTINUOUS QUERY`
- `SHOW CONTINUOUS QUERIES`
- `DROP CONTINUOUS QUERY`
- 后台按 `GROUP BY time(...)` 周期调度
- `SELECT ... INTO ...` 结果自动回写

示例：

```sql
CREATE CONTINUOUS QUERY cq_cpu_1m ON metrics
BEGIN
  SELECT mean(value) INTO cpu_1m FROM cpu GROUP BY time(1m),host
END
```

也支持显式指定调度周期：

```sql
CREATE CONTINUOUS QUERY cq_cpu_10s ON metrics
RESAMPLE EVERY 10s
BEGIN
  SELECT max(value) INTO cpu_10s FROM cpu GROUP BY time(10s),host
END
```

也支持基础窗口补跑语义：

```sql
CREATE CONTINUOUS QUERY cq_cpu_10s ON metrics
RESAMPLE EVERY 10s FOR 30s
BEGIN
  SELECT max(value) INTO cpu_10s FROM cpu GROUP BY time(10s),host
END
```

也支持单个 CQ 的独立重算策略：

```sql
CREATE CONTINUOUS QUERY cq_cpu_10s ON metrics
RESAMPLE EVERY 10s FOR 30s RECOMPUTE 2
BEGIN
  SELECT max(value) INTO cpu_10s FROM cpu GROUP BY time(10s),host
END
```

查看与删除：

```sql
SHOW CONTINUOUS QUERIES
DROP CONTINUOUS QUERY cq_cpu_1m ON metrics
```

当前限制：

- CQ body 需要是 `SELECT ... INTO ...`
- CQ body 需要包含 `GROUP BY time(...)`
- 已对齐常用 `RESAMPLE` 语义：`FOR >= EVERY`、`FOR >= GROUP BY time(...)`，且 `EVERY < GROUP BY` 时会按当前 `GROUP BY` bucket 重算
- 未显式声明 `FOR` 时，会回退到 `ContinuousQuery.InitialBackfillDuration`
- 可通过 `ContinuousQuery.RecomputeRecentBuckets` 对最近已关闭 bucket 做受控重算
- 已暴露 CQ 运行指标到 `/debug/stats` 与 `/metrics`
- 单个 CQ 也可通过 `RESAMPLE ... RECOMPUTE n` 覆盖全局重算策略
- `/metrics` 已支持按 `db`、`name` label 导出 CQ 明细指标

## 管理 CLI

```bash
dotnet run -- benchmark --points 10000 --concurrency 1 --format text
dotnet run -- inspect wal --data ./data
dotnet run -- inspect segment --path ./data/db/metrics/autogen/shards/000001/xxx.seg
dotnet run -- inspect manifest --data ./data
dotnet run -- inspect schema --data ./data
dotnet run -- inspect tombstone --data ./data
dotnet run -- validate data-dir --data ./data
dotnet run -- validate data-dir --data ./data --format json
dotnet run -- repair --data ./data
dotnet run -- compact --data ./data
dotnet run -- backup --data ./data --path ./backup
dotnet run -- backup verify --path ./backup
dotnet run -- restore --data ./data --path ./backup
```

说明：

- `benchmark` 会输出写入、查询、恢复、compaction 的基线指标。
- `benchmark` 还会输出 `CodecComparison` 与 `FloatStrategyBenchmarks`，用于比较 `legacy` 和 `Gorilla` 在规则时间序列上的体积、编码耗时、解码耗时，以及 `adaptive` 策略在不同 workload 下的最终选择。
- `inspect wal` 用于查看 WAL 文件数量、checkpoint 位置和可回放记录数。
- `inspect segment` 用于查看 segment 元数据、列数、时间范围、字段统计和 codec 选择。
- `inspect manifest` 用于离线查看数据库 / RP / shard / measurement / CQ 的 manifest 摘要。
- `inspect schema` 用于查看 field schema，支持按 `--db`、`--measurement` 过滤。
- `inspect tombstone` 用于查看 delete tombstone 摘要和明细，支持按 `--db` 过滤。
- `validate data-dir` 用于检查 manifest、schema、tombstone 与磁盘 segment 的基本一致性，并提示缺失文件、孤儿 segment、临时文件和 restore 残留目录。
- `repair` 会离线执行恢复流程并刷新 WAL/内存状态；当 `manifest.json` 与 `.bak` 均不可读（引擎无法启动）时，会先按 `db/<db>/<rp>/shards/*/*.seg` 重建目录（保留损坏文件为 `manifest.json.corrupt-*`），重建时 RP 时长与连续查询无法推断，需事后手工恢复，输出 `manifest_rebuilt=true` 及重建计数。
- `compact` 会离线触发 compaction。
- `backup verify` 会离线校验备份元数据、文件长度和 SHA256。
- `backup` / `restore` 使用带元数据校验的备份恢复流程。注意两条路径语义不同：HTTP 在线备份（`/admin/backup`）会 flush + WAL checkpoint 并暂停 compaction/shard 过期后拷贝；CLI `backup` 是离线路径（先恢复+flush 再释放引擎独占锁），执行前应已停止服务端。
- 除 `benchmark` 支持 `text/json/prometheus` 外，其余管理 CLI 也已支持稳定的 `--format json` 输出，便于脚本消费；所有顶层 JSON 结果当前都带 `SchemaVersion=1`；`repair`、`compact`、`restore` 同时支持 `--dry-run`。
- CLI 不读取 `appsettings.json` 或环境变量。通过 `--data PATH` 指定目标数据目录；`repair` 与 `compact` 如需匹配服务端的离线引擎设置，可传入 `--flush-threshold`、`--wal-fsync`、`--wal-fsync-interval-ms`、`--wal-sync-on-write`、`--wal-max-file-bytes`、`--storage-max-series-per-database`、`--storage-max-fields-per-measurement`、`--storage-max-buffer-points` 和 `--storage-max-buffer-bytes`。CLI 会先锁定 `--data` 指定的目录，再执行命令。

## Benchmark 输出重点

`benchmark --format json` 里与压缩策略相关的关键字段：

- `CodecComparison.Legacy` / `CodecComparison.Gorilla`
- `FloatStrategyBenchmarks[].BestBySize`
- `FloatStrategyBenchmarks[].BestByEncode`
- `FloatStrategyBenchmarks[].BestByDecode`
- `FloatStrategyBenchmarks[].Strategies[]`

当前经验解释：

- `smooth_linear` 往往更偏向 `legacy_brotli`
- `repeating_plateau` 往往更偏向 `gorilla_raw`
- `noisy_sine` 这类高波动序列通常更偏向 `legacy_raw`

## 测试

```bash
dotnet build .\MiniInflux.slnx -nologo --no-restore
dotnet test .\MiniInflux.Tests\MiniInflux.Tests.csproj -nologo --no-restore
```

## 说明

这是一个完整可运行的工程包，但仍是 InfluxDB 1.x 的兼容子集，不是完整替代品。生产增强建议包括：更完整的 InfluxQL 语义、更完善的 LSM compaction、在线一致性备份、多节点副本等。

## 压测结果

- 完整压测记录已拆分到 [benchmark.md](benchmark.md)。

### 大数据目录启动

服务在接收请求前先回放 WAL、读取 v4 文件尾部的列元数据并重建去重后的 series、标签和字段索引，
不扫描 v4 历史测点正文。归并、保留策略清理和定时刷新在恢复后启动。启动日志
`Storage recovered: WAL …; segments …` 分别报告 WAL 回放和 segment 恢复用时、文件数与可直接读取的 footer 数。
旧格式缺少 footer 时仍会完整验证文件并以有界内存读取。查询首次访问某个 segment 时继续验证正文 CRC32C，
支持的 x64/ARM64 CPU 会使用硬件加速；文件格式、数据和校验值保持兼容，不需要重新导入。

### 离线存储空间分析

停止服务后，可对完整数据目录检查每类文件的占用、已登记段文件与孤儿文件、v1–v4 块点数分布以及各编码载荷和元数据的占用。分析读取文件框架并校验 CRC，不解码全部测点，也不恢复、修改或重新打包源数据。

```powershell
.\miniinfluxctl.exe inspect storage --data "D:\MiniInflux\data" --format json
```

根据 `wal`、`meta` 与段文件占用、短块数量、时间戳/值压缩载荷及真实业务查询延迟，再决定是否离线 `repack --reencode` 或使用 `--high-compression`。目录中未登记的段或损坏文件不会被当作健康数据报告。

### 离线归并已导入的 MiniInflux 数据

先停止对源目录写入的 MiniInflux 服务。对已经完成导入的完整数据目录运行：

```powershell
.\miniinfluxctl.exe repack --data "D:\MiniInflux\data" --output "D:\MiniInflux\data-repacked" --db ofm_tsdb --target-mib 256
.\miniinfluxctl.exe validate data-dir --data "D:\MiniInflux\data-repacked"
```

`--data` 填服务启动日志 `MiniInflux started with data dir …` 中的绝对路径，而不是程序安装目录、
单个数据库目录或 InfluxDB 备份目录。该路径下应有 `meta/manifest.json`；若主清单丢失或损坏，
可使用同目录的可读 `manifest.json.bak`，仅在输出副本中恢复主清单，不修改源目录。

不需要 InfluxDB、原备份或 `influx_inspect`。不原地覆盖；`--output` 必须是尚不存在的独立路径。
`--db` 和 `--rp` 仅限制归并范围，未选中的数据库、保留策略仍完整复制到输出。
输出所在卷要有足够空间容纳整库副本和正在归并的最大分片输出。命令会报告归并前后的文件数和字节数。
确认验证结果及查询无误后，让服务指向新目录；原目录保留用于回退。

普通导入也会在正式目录交付前按 shard 完成最终打包。目标值以实际编码后的 MiB 计算，
默认 512，可选 1–512；目标不是最小文件大小，末尾或小分片可更小，单个不可拆的编码块也可超出目标。
现有 v4 段格式不变。离线打包时直接搬运不重叠的块，重叠块解码去重。导入最后一轮也启用短块重编码。在线归并按实际编码字节（含页尾索引）打包，默认输出列块最多 8,192 点（可配置 `Storage.CompactionBlockPoints`）；L2 对无删除标记、无限保留期、无时间重叠且已有界的 v4 块可直接搬运或合并短块。保留策略裁剪、重叠去重和旧格式继续走解码归并路径。

如果目标是减少实际字节数，而不仅是文件数，`repack` 可加 `--reencode`。它会尝试把相同 series/field
中连续的短数值或布尔编码块合并（最多 8,192 点），比较实际编码体和索引的大小，只有缩小才采用。
普通 `repack` 不对非重叠块重编码；该模式不跨 shard、不合并字符串块和大跨度间隔，不改源目录或 v4 格式。
离线转换更耗 CPU，不保证不同数据分布都能明显缩小；用 `bytes_before` / `bytes_after` 看选定范围的 segment 字节数，
另用整个目录的文件大小求和对比 `wal`、`meta` 和未选中的内容。

对已经归并的大段，可单独使用 `repack --high-compression`。该选项以 Brotli quality 6 重新压缩已有的
Brotli 时间戳和值载荷，逐个载荷保留体积更小的版本。原始载荷继续使用原来的解码路径，输出仍是 v4 段。
高压缩增加离线归并的 CPU 时间。上线前可用典型时间窗口验证查询延迟，并用 `bytes_before` 和
`bytes_after` 核对实际收益。

```powershell
.\miniinfluxctl.exe repack --data "D:\MiniInflux\data" --output "D:\MiniInflux\data-dense" --db ofm_tsdb --high-compression
```


#### 查询优先：缩短历史列块

多测点的短时间窗口查询可能需要解码大量窗口外样本。若需要优先降低此类延迟，可在停服后使用：

```powershell
.\miniinfluxctl.exe repack --data "D:\MiniInflux\data" --output "D:\MiniInflux\data-query" --db ofm_tsdb --query-block-points 1024
.\miniinfluxctl.exe validate data-dir --data "D:\MiniInflux\data-query"
.\miniinfluxctl.exe inspect storage --data "D:\MiniInflux\data-query" --format json
```

`--query-block-points 256..8192` 与普通减容模式不同：即使选定分片只有一个文件或输出字节数增加，仍按指定点数拆分过长的 v4 列块。保留无损字段与纳秒时间戳，重叠数据仍按最后写入获胜处理，删除标记和保留策略仍然有效。不与 `--high-compression` 同时使用；不会增加压缩等级。输出文件仍按 `--target-mib` 打包，列块变多不等同于 segment 文件变多。源目录不变，请在验证输出目录且完成真实业务查询对照后再切换。

如需让后续在线归并保持相同粒度，将服务配置改为 `Storage.CompactionBlockPoints=1024`（环境变量 `Storage__CompactionBlockPoints=1024`）；配置保持默认 8192 时，后续归并可能重新合成较长的块。对于尚未导入的备份，可在 import 命令增加 `--storage-compaction-block-points 1024`，直接生成相同上限的历史列块；离线 compact 也接受该设置，但只处理满足归并条件的段，已有大块应使用 repack。
