# ThetaData 全量美股期权链采集器

本项目通过官方 `thetadata` Python SDK 获取多个美股标的的历史期权链。可将 OHLC、Quote 和 Greeks 按合约分钟拼接为 CSV 或 ClickHouse 宽表，也可将七项原始数据分表直写 ClickHouse。

## 安装

要求 Python 3.12 或更高版本。

```powershell
python -m venv venv
.\venv\Scripts\python.exe -m pip install -r requirements.txt
```

复制 `config.example.toml` 为 `config.toml` 可同时支持旧宽表和按数据集采集。真实配置已被 `.gitignore` 忽略。仅使用 `--dataset` 时，最小配置如下。

```toml
api_key = "your_api_key"
symbols = ["NVDA", "AAPL", "CBRS", "NBIS"]

[clickhouse]
host = "your_clickhouse_host"
port = 9000
user = "your_clickhouse_user"
password = "your_clickhouse_password"

[lark]
webhook_url = "your_lark_webhook_url"
```

## 运行

日期范围首尾均包含，格式必须是 `YYYY-MM-DD`：

```powershell
.\venv\Scripts\python.exe main.py --start-date 2026-09-15 --end-date 2026-09-15 --storage csv
```

未指定 `--dataset` 时，存储默认为 `csv`。CSV 模式下，有有效完成标记的 `symbol + data_date` 会在调用数据接口前直接跳过。需要重新获取上游修订数据时使用 `--force`：

```powershell
.\venv\Scripts\python.exe main.py --start-date 2026-09-15 --end-date 2026-09-15 --force
```

仅指定 `--storage clickhouse` 时沿用原宽表流程，同样实时调用 ThetaData，不读取或生成 CSV。`--force` 不允许用于此模式：

```powershell
.\venv\Scripts\python.exe main.py --start-date 2026-09-15 --end-date 2026-09-15 --storage clickhouse
```

CSV 和 ClickHouse 宽表模式通过 `option_list_expirations()` 获取全部到期日，再用 trade/quote 两类 `option_list_dates()` 判断哪些到期日在指定范围内有数据。三个历史接口固定传入：

- `interval="1m"`
- `strike="*"`
- `right="both"`

程序不传 `start_time` 和 `end_time`，由 ThetaData SDK 使用默认美东时间 `09:30:00–16:00:00`。API 返回的 timezone 不做转换；CSV timestamp 会保留原始本地时间及 UTC offset，例如 `2026-09-15T09:30:00-0400`。

### 按数据集采集

使用 `--dataset` 时必须同时指定 `--interval 1m` 或 `--interval 1h`，包括只选日表或 EVENT 的任务。漏传或值无效时返回退出码 2。原有分钟采集命令需补上 `--interval 1m`。不带 `--dataset` 的旧期权链入口不接受 `--interval`。

分表模式直写 ClickHouse，可显式指定 `--storage clickhouse`。数据集名称不区分大小写，可用空格、逗号分隔或重复传参。`all` 单独使用，包含 EVENT。分表模式不支持 CSV 和 `--force`。

```powershell
# 只采分钟盘口
.\venv\Scripts\python.exe main.py --dataset quote --interval 1m --start-date 2026-09-15 --end-date 2026-09-15

# 四项小时行情与两项日级数据，不含 EVENT
.\venv\Scripts\python.exe main.py --dataset activity quote bar greeks iv oi --interval 1h --start-date 2026-09-15 --end-date 2026-09-15

# 全部七项
.\venv\Scripts\python.exe main.py --dataset all --interval 1m --start-date 2026-09-15 --end-date 2026-09-15
```

| `--dataset` | 采集内容 | `us_market` 目标表 |
|---|---|---|
| `activity` | 报价和成交合约清单 | `td_option_activity_1d` |
| `quote` | 盘口快照 | `td_option_quote_1m` 或 `td_option_quote_1h` |
| `bar` 或 `ohlc` | 成交 K 线 | `td_option_ohlc_1m` 或 `td_option_ohlc_1h` |
| `greeks` | 全量 Greeks | `td_option_greeks_1m` 或 `td_option_greeks_1h` |
| `iv` | 独立隐含波动率 | `td_option_iv_1m` 或 `td_option_iv_1h` |
| `oi` | 未平仓量 | `td_option_oi_1d` |
| `event` | 指定截点前的最后报价 | `td_option_quote_event` |

沿用 `config.toml` 的 `symbols`、`api_key`、并发、超时和 Lark 配置。`[clickhouse]` 只需提供 `host`、`port`、`user`、`password`。只校验所选业务表和 `td_option_sync_progress`，不建表、不改表。采集行情和 EVENT 时会按需查询交易日历、合约清单、到期日和可用日期。未选 `activity` 时，发现合约所用的清单仅保留在内存中。请确保同一标的和日期只有一个采集进程在写入。

- QUOTE、BAR、GREEKS、IV 直接按指定粒度请求 ThetaData。ACTIVITY 和 OI 共用日表，EVENT 使用固定截点。按美东交易日请求，时间戳统一存为 UTC 毫秒。原接口未提供 PIT 时间时写 `0 / UNKNOWN`。每次实际插入均由 ClickHouse 生成新的 `updated_at`。
- 首次采集 `1h` 时，同一交易日、来源代码和行情数据集有多个到期日时合并为一次 `expiration="*"` 请求，响应按到期日校验、写入和记录进度。响应超限时回退到逐到期日请求，缺少预期合约时仅补查对应到期日。已有分片进度的任务只补未完成或签名失效的分片。`1m` 仍按到期日请求。
- QUOTE、BAR、GREEKS、IV 遇到 ThetaData 的 `Corrupt FIT data` 或 `Wrong number of data fields` 解析错误时，直接缩小请求范围。全到期日请求先拆到期日，单个到期日再拆 CALL 和 PUT，仍失败的方向按行权价单独请求。仅最终失败的分片记为 `FAILED`，对应整日保留 `PARTIAL`。重跑会复用已确认的分片。不会自动用其他粒度替代原始行情。
- 小时行情的整日和分片进度使用 `QUOTE_1H`、`BAR_1H`、`GREEKS_1H`、`IV_1H`。分钟行情及共享数据集沿用原标识和签名。两次任务均选择 `activity` 和 `oi` 时，切换粒度会复用有效日级进度和已保存的合约清单。
- OI 按下一交易日的报告查询，可能超出命令的结束日。有效分片独立完成。报告日前到期的系列在通配报告有数据且定向补查仍为空时记为 `NO_DATA`。报告未到、报告日当天缺少独立清单或仍缺未到期系列时，整日保留 `PENDING_OI`，用原持仓日重跑会继续查询迟到报告。仅在标的曾换代码时需要额外指定 `[[dataset.symbol_history]]`，其中 `ticker` 为任务标的，`symbol` 为历史代码，`start` 和 `end` 为有效期的起止日期。
- EVENT 只调用 `option_at_time_quote`，按到期日和截点查询美东截点前 1 毫秒的报价。正常交易日每个未拆分的到期日发出 8 次单点请求，提前收盘时跳过收盘后的截点。合约发现、重试及超限拆分另计。单点失败只重试该单点，不请求逐笔行情。
- 每个截点独立使用接口返回的报价和原始时间。缺少预期合约时记 `NO_PRIOR_QUOTE`，不沿用其他截点的报价。无法判定同毫秒内是否还有其他报价。时钟来源尚未确认时保留数据并标记 `PARTIAL / CLOCK_UNKNOWN`。
- 兼容已含 `tie_candidates` 的 EVENT 表，单点结果写空数组。更早的表若缺少该列，手动执行 `docs/us-options-collection/clickhouse_raw_add_event_candidates.sql`。本次切换更新 EVENT 和 ALL 的进度签名，其他六项仍复用有效进度。重跑后同键旧候选会被新报价替换，本次未返回的旧键不会自动删除。
- 不落盘暂存。写入缓冲总额为 1,024 MiB，包括排队、写入和重试中的批次。SDK 响应、转换和驱动另占内存。每批最多 250,000 行或 128 MiB，最长组批 5 秒。
- 业务批次和进度使用独立的 ClickHouse 连接。保留写入前的列和业务键检查。同步 `INSERT` 成功且驱动返回行数符合预期即确认，业务表和进度表均不做写后回读。分片所有批次均成功后才能登记完成。断连或超时会重试原批次，最多尝试 5 次。若服务端已写入但回执丢失，重试可能留下同键物理重复，需即时去重时用 `FINAL`。
- 全部完成返回 `0`。有未决缺口或采集失败返回 `1`，可查看进度表的 `status` 和 `last_error` 后重跑。不支持 `--force`。每个数据集用自己的 `DAY` 记录判断完成状态。所选各项均已完成且签名匹配时，跳过认证和所有 ThetaData 请求。先采 `quote` 再采 `quote iv`，只补 IV 和必要的发现信息。七项全选时，分钟和小时任务分别维护 `ALL / DAY` 和 `ALL_1H / DAY` 汇总。未完成的日期会重新核对发现信息。待补 OI 日会重新获取通配报告并重写其中返回的系列，以保留迟到消息。其他数据集跳过已确认分片。EVENT 仅缺时钟依据且签名未变时复用已核验的报价，整日仍为 `PARTIAL`。存在缺失报价的分片会重新查询各适用截点。

### ThetaData 并发

`max_concurrent_requests` 控制同一个已认证 ThetaClient session 内的最大并发请求数。VALUE、STANDARD、PRO 期权订阅的官方上限分别为 2、4、8；配置缺失时默认为 1，以保持旧配置的串行行为。

七表直写模式按标的和交易日推进。报价和成交合约清单可以同时获取。继续查询到期日全集，只对当日清单未覆盖的标的、到期日和请求类型查询可用日期。

QUOTE、BAR、GREEKS、IV 和 EVENT 共用一个线程池，优先处理合约较多的到期日。不同到期日的 EVENT 可并发，同一分片的截点仍按时间顺序请求。并发大于 1 时多用一个工作线程，让数据转换与下一次请求重叠。SDK 调用统一受 `max_concurrent_requests` 限制，包含拆分补查和重试。配置为 1 时串行执行。已有进度和请求签名继续有效。

每个采集日的日志记录并发上限 `max_workers`、实际 SDK 调用峰值 `api_peak`、平均并发 `api_avg`（累计调用时间除以当日采集耗时）、写缓冲等待 `capacity_wait_ms` 和进度写入 `progress_write_ms`。各数据集还记录主接口调用次数、峰值与累计耗时 `api_calls/api_peak/api_ms`、数据转换及质量统计 `transform_ms`、写入批次和耗时 `write_batches/write_ms`。API 耗时按尝试累计，退避等待另计。写入耗时包含重试及退避。并发时各项耗时有重叠，总耗时看 `ms`。

CSV 和宽表模式下，每个 `expiration + data_date` 内的 OHLC、Quote、Greeks 仍依次请求，避免嵌套并发超过订阅上限。CSV 使用有界任务队列并发处理历史批次。ClickHouse 宽表先统一发现日期，再严格按 `data_date` 顺序同步。当天不同 expiration 最多并发到配置上限，当天全部任务结束并成功写入数据和进度、删除当天 Arrow 临时分片后，才开始下一天。

`grpc_request_deadline_seconds` 是每次 ThetaData gRPC stream 的总时限，默认 300 秒，有效范围为 30–3600 秒。超过时限后 gRPC 会取消当前 stream 并返回 `DEADLINE_EXCEEDED`，随后进入现有的最多 5 次重试，避免单个 worker 永久卡住。该值是整个 RPC 的总 deadline，不是空闲超时；如果正常的大响应确实需要更长时间，应适当调高。

### AWS Linux 服务管理

服务器需要 Python 3.12 或更高版本。脚本默认读取项目根目录的 `config.toml`，也可用 `--config PATH` 指定其他配置，相对路径从项目根目录解析。首次启动会创建 `.venv` 并安装依赖。后续启动若发现 ThetaData SDK 缺失或版本与 `requirements.txt` 不符，会自动执行 `pip install -r requirements.txt`。

下列 `start` 命令任选一条。`--dataset all` 只采集七项数据集。单独指定 `--storage clickhouse` 仍采集原期权链宽表。

```bash
chmod +x scripts/theta-harvest.sh

./scripts/theta-harvest.sh start 2026-09-15 2026-09-15 --dataset quote --interval 1m
./scripts/theta-harvest.sh start 2026-09-15 2026-09-15 --dataset activity quote bar greeks iv oi --interval 1h
./scripts/theta-harvest.sh start 2026-09-15 2026-09-15 --dataset all --interval 1m --config config.prod.toml

./scripts/theta-harvest.sh start 2026-09-15 2026-09-15
./scripts/theta-harvest.sh start 2026-09-15 2026-09-15 --storage csv --force
./scripts/theta-harvest.sh start 2026-09-15 2026-09-15 --storage clickhouse

./scripts/theta-harvest.sh status
./scripts/theta-harvest.sh stop
```

任务通过 `nohup` 在后台运行，SSH 断开不会终止采集。日志保存在 `logs/`，当前任务 PID 保存在 `run/theta-harvest.pid`。若任务在启动检查时已结束，脚本会清理 PID 文件并返回采集程序的退出码。`start` 会拒绝重复启动。`stop` 在确认 PID 属于本项目后发送 `SIGTERM`，最多等待 30 秒，不会自动强制终止其他进程。

## CSV 存储与完成标记

每个 symbol 每个数据日期保存一个文件，目录格式为 `data/YYYY/MM/DD/SYMBOL.csv`：

```text
data/
  2026/
    09/
      15/
        .AAPL.complete.json
        .NVDA.complete.json
        AAPL.csv
        NVDA.csv
      16/
        .AAPL.complete.json
        AAPL.csv
```

CSV 唯一键是 `symbol, expiration, strike, right, timestamp`，`data_date` 保存该文件对应的数据日期。只有该日的到期日发现、三个历史接口、CSV 合并和原子落盘全部成功后，才会原子写入 `.SYMBOL.complete.json`。

完成标记记录格式版本、请求签名、symbol、日期、状态、完成时间、CSV 文件名、文件大小、行数，以及已检查和实际写入的到期日。普通运行会验证标记版本及 CSV 文件大小：标记损坏、版本不符、CSV 缺失或大小变化时，该日会重新完整抓取。所有列表请求均成功且确认无数据时写入 `no_data` 标记，不创建 CSV。

完整成功的日期使用本次结果重建当日 CSV，不保留上游已经移除的数据。请求或写入失败的日期不会生成完成标记；本次成功的部分数据可以落盘，并保留未成功刷新的旧到期日数据，下次普通运行仍会完整重抓该日。已有 CSV 但没有完成标记时，也会重新抓取一次。

写入过程使用无压缩 Arrow 临时分片和 Polars 流式 CSV 输出，不再通过 Python 逐行解析及写入。正式 CSV 和完成标记都先写同目录临时文件，再原子替换目标文件。

旧版 `data/<year>/<symbol>.csv` 文件不会自动迁移或参与新日文件去重。修复时间范围和时区后，应重新抓取所需日期生成新的日文件。

## ClickHouse 宽表存储与进度（未指定 `--dataset`）

先执行 [clickhouse_schema.sql](clickhouse_schema.sql) 创建并核对正式表。程序启动时也会执行相同的 `CREATE TABLE IF NOT EXISTS`，随后严格检查列类型、引擎、分区键和排序键；不兼容时立即退出，不会自动修改表。

ClickHouse 模式将每个完整日期的 Arrow 临时分片通过 Native TCP、LZ4 和 columnar insert 分批写入 `thetadata_options_chain_1m`，成功后才写 `thetadata_options_chain_1m_progress`。每个日期写入完成后立即清理该日临时分片，长日期范围不会在 `/tmp` 累积整个范围的数据。已有进度的 `symbol + data_date` 在创建 ThetaData client 前跳过。确认无数据时只写 `no_data` 进度。

数据表使用无版本列的 `ReplacingMergeTree()`。人工删除某日进度后再次同步，不会删除旧数据；相同排序键在后台 merge 后保留后写入记录。merge 前要求立即去重的查询应使用 `FINAL`。如果新版彻底缺少旧唯一键，旧行不会自动消失，这类修复需要人工删除对应数据分区行后再同步。

ClickHouse 只保存键、OHLC、Quote，以及 `delta, gamma, theta, vega, rho, underlying_time, underlying_price`。NaN 和正负无穷写为 `NULL`，合法零值保留。时间列使用 `America/New_York`。

## Lark 任务汇总

通过 Python 或 `theta-harvest.sh` 启动的采集任务结束后，会用现有的 `[lark].webhook_url` 发送一次汇总，保留原有即时错误告警。即使全部命中已完成进度也会发送。内容过长时会拆成多条消息。

- 使用 `--dataset` 时，按标的、日期和所选数据集统计。CSV 和旧 ClickHouse 宽表按标的、日期统计。重试、多次报错和 `ALL` 汇总标记都不会重复计数。
- 汇总列出总耗时、成功项及确认行数、无数据和已跳过项。成功行数包含本次完成日中复用的已确认分片，不能当作新增行数。
- 失败明细包含标的、日期、数据集、出错操作和原因。有分片信息时会列出到期日、期权方向等。接口或写入失败计入失败，数据库仍保留原有进度状态，供下次重跑。
- 单独列出部分完成、等待 OI 的原因。任务异常中断时会报告出错阶段，尚无最终结果的项列为未确认。进程被强制终止或无法读取有效 Webhook 时，可能无法发送汇总。

## 错误和重试

首次登录和普通临时网络错误最多尝试 5 次，使用指数退避。ThetaData gRPC 请求还受 `grpc_request_deadline_seconds` 限制，超时产生的 `DEADLINE_EXCEEDED` 与其他临时网络错误一样进入重试。日志包含请求上下文、异常类型、源文件和代码行号。单个批次最终失败后会跳过该完整批次并继续处理，程序结束时汇总失败并返回非零退出码。

错误通过配置的 Lark webhook 即时发送。有重试的操作只在第 5 次仍失败时告警；拼接、暂存、CSV/ClickHouse 写入和未处理异常发生时立即告警。`option_list_dates` 以及 OHLC、Quote、Greeks 历史接口的 `NoDataFoundError` 属于正常空结果，不重试或告警；三类历史结果仍按全外连接合并，同日其他 expiration 的有效数据会正常写入。Lark 自身失败只记本地日志，不递归告警。Webhook、API key 和 ClickHouse 密码不会写入日志或消息。

采集中遇到 `UNAUTHENTICATED` 或 `Invalid session ID` 时，由一个线程立即重新认证，其余线程在发送新请求前等待。重新认证失败时每隔 10 秒重试，直到恢复或手动停止。取得新会话后自动重发原请求。如果新会话又被拒绝，两次重新认证至少间隔 10 秒。会话恢复不占用普通请求的 5 次尝试额度。多个进程使用同一 API key 可能导致会话反复失效，请检查是否有其他终端在运行。接口明确返回 `PERMISSION_DENIED` 时仍按权限不足处理。

从首次会话失效开始，所有线程共用一个计时器。每次重新认证失败或新会话再次被拒绝时检查经过时间。连续失败超过 60 秒就向 Lark 发一次告警，并从这次告警重新计时。恰好 60 秒时不会触发。当前会话首次请求成功或返回正常空结果后，清除累计时间。告警在后台发送，发送失败也不会中止重新认证或改变任务汇总。

官方 SDK 和 HTTP 客户端的 INFO 日志已关闭，避免日志输出账户资料；API key 不写入日志、CSV 或完成标记。

## 真实 API 测试

测试不使用 mock，会读取 `config.toml` 并调用生产 API。测试数据写入 pytest 临时目录，不会修改正式 `data/`：

```powershell
.\venv\Scripts\python.exe -m pytest -m live -s
```

真实测试会完整抓取配置中四个 symbols 在 `2026-09-15` 的全部可用期权链，验证完成标记；随后普通重复运行验证零写入和文件修改时间不变，再使用 `--force` 进行第二次真实抓取。全量数据很大，且运行时间受 ThetaData 服务和网络代理稳定性影响，测试可能持续数小时并产生数 GB 临时文件。
