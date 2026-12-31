# Project Progress

## Current Status

1h 和 1m 的解析错误拆分已覆盖 `expecting 11, got 8`。此前 290 项离线测试通过，本次首次采集和已有失败进度两项专项回放均通过。真实接口验证 NVDA 2021-09-20 的三项小时行情各恢复 2,533 份合约，仍缺 2022-09-16 到期的 180 PUT。按用户决定暂不使用 1s 补采。客户端已关闭，本次未改代码、未部署、未写入真实数据库或发送 Lark。

## Completed

- 保留多 symbols、日期范围、1m OHLC/Quote/Greeks、全外连接、全部 strike/right 和 ThetaData 默认美东请求时段。
- CSV 继续按 `data/YYYY/MM/DD/SYMBOL.csv` 写入，保留 API timestamp，不进行上海时区转换。
- CSV 完成标记继续按 `symbol + data_date` 校验和跳过；`--force` 仅用于 CSV。
- CLI 新增 `--storage csv|clickhouse`，默认 `csv`；ClickHouse 与 `--force` 组合会在加载配置前拒绝。
- ClickHouse 模式不读取或生成 CSV/CSV 完成标记，进度完成时可在创建 ThetaData client 前跳过。
- 新增 `clickhouse_schema.sql`，数据表为无版本列 `ReplacingMergeTree()`，月分区且完整唯一键进入排序键；进度表为 `ReplacingMergeTree(completed_at)`。
- 程序只执行 `CREATE TABLE IF NOT EXISTS`，并校验列类型、引擎、分区键、主键和排序键，不自动修改已有表。
- 正式 `laevitas.thetadata_options_chain_1m` 与进度表已创建/确认兼容；校验兼容 ClickHouse 将 `toYYYY()` 规范化为 `toYear()` 的行为。
- ClickHouse 仅保存键、OHLC、Quote、`delta/gamma/theta/vega/rho/underlying_time/underlying_price`；`underlying_timestamp` 映射为 `underlying_time`。
- NaN/正负无穷转换为 `NULL`，合法零值保留；Call/Put 规范化为表内 `CALL/PUT` Enum。
- 写入采用本地无压缩 Arrow 分片、Polars streaming batches、约 250,000 行批次和 clickhouse-driver columnar insert，关闭逐值类型检查。
- 数据全部批次成功后才写 `complete` 进度；确认无数据只写 `no_data`；插入中断或部分 API 失败不写进度。
- 进度缺失时直接重新采集并插入，不执行数据 DELETE；同键数据由 `ReplacingMergeTree()` 后台合并。
- Lark 告警包含模式、日期、上下文、操作、异常类型和截断 traceback；重试操作仅在最终耗尽时发送一次。
- Lark 最多尝试 3 次，发送失败只写日志；API key、ClickHouse 密码和 Webhook 会从消息中脱敏。
- AWS 管理脚本 `scripts/theta-harvest.sh` 支持透传 `--storage csv|clickhouse` 和 `--force`。
- `config.toml` 已写入正式 ClickHouse/Lark 配置且仍被 `.gitignore` 忽略；`config.example.toml` 只含占位值。
- 新增 clickhouse-driver LZ4 和 httpx 依赖，当前本地虚拟环境已安装 ClickHouse 驱动。
- 非 live 测试通过：`19 passed, 1 deselected`，覆盖字段白名单、时间映射、NaN/零值、列式插入、失败不写进度、no_data、FINAL 进度查询、CLI 互斥和本地 HTTP Lark 重试。
- 真实测试首次写入时，ThetaData 全部 26 个相关到期日检查和 25 个有数据到期日暂存成功；ClickHouse 第二批因原 120 秒读写超时失败，已验证只残留首批 53,958 行且进度表没有误写完成。
- ClickHouse `send_receive_timeout` 已提高到 900 秒；失败后普通重跑会完整重新采集，不删除旧行，并由 `ReplacingMergeTree()` 合并相同键。
- 修正后真实全链写入成功：本轮写入 1,584,332 行，进度为 `complete`，`checked_expiration_count=26`、`written_expiration_count=25`。
- 正式表验收通过：原始行数与 `FINAL` 行数均为 1,584,332，复合唯一键数同为 1,584,332；包含 25 个到期日、279 个行权价及 `CALL/PUT`。
- 真实时间范围为 `2026-09-15 09:30:00-04:00` 至 `16:00:00-04:00`，最早到期日 `2026-09-16`，最晚 `2029-01-19`。
- 同日期第二次运行约 6.4 秒完成，明确输出“请求范围内所有 symbol/date 均已同步，不创建 ThetaData client”，没有重复采集或写入。
- 测试后 `config.toml` 的 symbols 已恢复为 `NVDA, AAPL, CBRS, NBIS`。
- 新增 `max_concurrent_requests` 配置，范围 1–8；缺失时默认为 1，正式 PRO 配置为 8。
- 并发分为日期发现和历史批次两阶段；不同到期日并发，每个 `expiration + data_date` 内 OHLC/Quote/Greeks 仍串行，避免嵌套超限。
- 有界任务调度器最多保留 workers 个运行中或待消费结果；主线程按完成顺序立即写 Arrow，CSV/ClickHouse 完整性语义保持不变。
- `RefreshingThetaClient` 并发 session 失效测试通过：多个旧 session 请求同时失败时只创建一个新 client。
- 并发失败测试通过：任一历史任务最终失败时，ClickHouse 不写数据和进度；CSV 并发写入仍生成完整、排序正确的日文件和 marker。
- CSV 合并已改为显式按 `timestamp, expiration, strike, right` 排序，消除并发完成顺序对文件行序的影响。
- 真实并发测试 `NVDA / 2026-09-16`：26 个日期发现任务 15.396 秒全部成功；25 个历史批次 545.007 秒全部成功；ClickHouse 写入 1,599,972 行耗时 85.239 秒；总耗时 648.189 秒。
- 并发真实数据核验通过：`FINAL` 行数与唯一键均为 1,599,972，25 个有数据到期日、279 个行权价、CALL/PUT，美东时间严格为 09:30–16:00，进度为 `complete`。
- 真实并发期间没有 `UNAUTHENTICATED` 或订阅限流；首次 expirations 请求的一次本机 SOCKS 握手中断由原有重试恢复。
- 同日期第二次运行直接显示“所有 symbol/date 均已同步，不创建 ThetaData client”。
- `option_list_dates()` 返回 `NoDataFoundError` 时不再执行五次重试或发送 Lark 告警，而是将对应 `trade`/`quote` 类型视为空集合并继续查询另一类型；两类均无数据时视为该到期日已成功检查。
- 新增日期发现回归测试，覆盖单侧无数据仍使用另一侧日期，以及 trade/quote 均无数据的正常空结果；非 live 测试现为 `21 passed, 1 deselected`。
- ClickHouse 长日期范围改为逐日同步：日期发现仍只执行一次，历史任务按 `data_date` 分组，每天内部最多 8 个 expiration 并发；当天成功写入数据和进度后立即删除当天 Arrow 分片，再开始下一天。
- 历史任务失败的日期不写 ClickHouse 或进度，已暂存的当日分片也会清理；处理结束后按现有容错语义继续下一天。
- 新增跨日调度回归测试，确认下一天请求开始前上一天已经写入且临时分片已删除；非 live 测试现为 `22 passed, 1 deselected`，`compileall` 通过。
- OHLC、Quote、Greeks 历史接口返回 `NoDataFoundError` 时不再重试或发送 Lark，而是将该接口视为空 DataFrame 并继续请求及全外连接另外两个接口。
- 单个 `expiration + date` 三个历史接口均为空时，该批次正常产生 0 行；只要同日其他 expiration 有数据，仍会写入 ClickHouse 并在整日成功后写完成进度。
- 新增混合空数据回归测试，覆盖“OHLC 为空但 Quote/Greeks 有数据”及“一个 expiration 全空、其他 expiration 有数据”；非 live 测试现为 `23 passed, 1 deselected`，`compileall` 通过。
- 新增 `grpc_request_deadline_seconds` 配置，默认及正式配置均为 300 秒，有效范围 30–3600 秒；旧配置缺失时自动使用默认值。
- 新增 `DeadlineStubProxy`，在不修改第三方 SDK 的情况下为 ThetaData stub 的所有 unary-stream RPC 注入总 deadline；显式 timeout 保持不变。
- CLI 的 client factory 会为首次认证和 session 失效后重新创建的 client 应用相同 deadline；`DEADLINE_EXCEEDED` 由原有最多 5 次重试和 Lark 耗尽告警处理。
- 新增 deadline 注入、显式 timeout、重试耗尽、重新认证后 deadline 保留和配置边界测试；非 live 测试现为 `26 passed, 1 deselected`，`compileall` 通过。
- 已删除旧兼容脚本 `scripts/start_aws_linux.sh`，README 仅保留正式管理脚本 `scripts/theta-harvest.sh` 的使用说明。
- 使用 SDK 1.0.19 实测 NVDA 和 SPY。ACTIVITY 报价及成交清单各返回 4,460 和 2,259 行，NVDA 单合约四个分钟接口各 391 行，GREEKS 为 31 列，IV 为 14 列。SPY 10:30 前最后报价为 10:29:59.720 ET 的 1.81 / 1.82，报告 OI 为 97,863。
- 新增 `美股期权数据采集技术方案.md`，设计覆盖全部到期日的七张业务表与一张分片进度表。八表统一使用 `ReplacingMergeTree(updated_at)`，首次写入和同一份数据重写均由服务端重新生成 UTC 微秒时间，不建视图。已通过 ClickHouse 26.3.9.8 的只读 `EXPLAIN AST` 检查。
- 将七张业务表和一张进度表的 DDL 单独保存到 `clickhouse_raw_schema.sql`。离线比对确认，相对上次只读解析的版本，仅删除 EVENT 的响应行序字段，保留全部 13 个原始报价字段。未执行 SQL 文件。
- 更新《美股期权数据采集技术方案》第 4 至 6 节，明确 1 GB 缓冲限额、内存重试、分片提交顺序、EVENT 中断恢复和 `ALL / DAY` 整日标记。整日已完成且签名匹配时，在创建 ThetaData 客户端前跳过。
- 同步更新 `clickhouse_raw_schema.sql` 和文档中的七张业务表，新增 `clickhouse_raw_add_availability.sql` 供已建表手动补列。离线比对八条 DDL 一致，去掉新增 14 列后与上一版 SQL 完全相同。按旧列清单模拟两次补列，结果与新建表列定义及顺序一致。
- 将本次需求的三个文件集中存放在 `docs/us-options-collection/`，保留方案内的相对链接。Git 仅忽略该需求子目录，其他需求可在 `docs/` 下独立建目录。现有采集程序依赖的 `clickhouse_schema.sql` 保留在项目根目录。
- 新增独立 SDK 请求、字段转换、合约发现、OI 归属、EVENT 截点、内存批量写入及进度恢复。更新 README、示例配置和 Linux 脚本帮助。原始模式不依赖本地 SQL 文件，不执行 DDL。
- 使用 ClickHouse 只读连接核对八张预建表的列、PIT 默认值、引擎、分区及键，并检查进度、合约和七张业务表的回读查询。业务数据和进度的 INSERT 均省略 `updated_at`。
- 新模式单进程共享 1,024 MiB 写入缓冲，不生成本地数据暂存文件。所有业务批次均收到成功回执后才提交分片完成进度，整日签名匹配且为 `COMPLETE` 时不创建 ThetaData 客户端。
- 模拟测试覆盖七项采集、命令行重跑零 API 请求、慢写限流、跨批失败、进度写入重试、合约清单恢复、报告日换代码、延迟 OI、EVENT 中断重算及同毫秒冲突。
- 更新 CLI、脚本、配置示例和技术方案。`--dataset` 支持空格、逗号、重复参数及大小写混用，`ohlc` 映射到 `bar`。单独使用 `--storage clickhouse` 继续走原宽表流程。
- 只校验所选业务表和进度表，只写入所选数据集。新增按数据集的 `DAY` 进度和全量 `ALL / DAY` 汇总。覆盖单项重跑、组合增量、跨组合补齐汇总、子集变更使旧汇总失效，以及 OI 报告日历故障隔离。
- 保留 EVENT 表的来源和依据字段，程序忽略配置文件中的手动时钟值。示例仅列兼容各模式所需的字段。实际配置删除与默认值相同的输出目录和请求超时，保留并发 8 以及旧宽表配置。
- 启动脚本支持 `--config PATH` 和 `--config=PATH`，按 `requirements.txt` 检查既有虚拟环境的 ThetaData SDK。启动检查时任务已结束的，清理 PID 文件并返回原退出码。补充 README 的单项、多项及全量启动示例。
- 新增 8 个脚本回归用例，在临时目录模拟采集和 pip，覆盖参数透传、版本不匹配、快速完成及失败退出。另模拟首次创建虚拟环境、安装失败、重试成功和复用已安装版本。
- 复用现有 Lark Webhook，在任务返回或抛出异常后发送结果和耗时，保留原即时错误告警。整日标记全部命中也发送汇总。长消息分条发送，脱敏后再分条，发送失败不改变采集退出码。
- 按标的、日期和所选数据集统计，原期权链按标的及日期统计。成功项统计已确认行数，单列无数据、已跳过、失败、部分完成、等待 OI 和未确认项。接口或写入失败在通知中显示失败，原整日进度仍可保留 PARTIAL 供重跑。
- 模拟验证混合结果、失败分片定位、重试根因、跨日期合并、整日及部分跳过、写入中断、脱敏和长消息。README 已写明统计口径。
- 移除即时告警的 hostname 字段和任务汇总末尾的主机行。使用模拟主机名验证两种通知均不附带机器标识。
- 复核 2026-12-29 运行日志，OI 有 24 个到期日返回 3,745 行，仅持仓日到期系列为空。EVENT 有 25 个冲突分片，产出 28,839 行，缺 2,889 个合约截点。已在本地 docs/us-options-collection 记录排查结果和修复方案。

- EVENT 优先用截点前 1 毫秒的单点报价缩小逐笔查询范围，覆盖不全则补取。按截点核对合约，同毫秒异值全部写入同一业务键的 `tie_candidates`，不指定权威报价。已更新建表和手动升级 SQL，验证了 ClickHouse 驱动的内存编解码。
- 实测 NVDA 2029-01-19 到期的 156 个合约和 8 个截点，1,248 个位置均有结果。1,122 个位置报价唯一，126 个位置有 269 条不同候选。缩窗后逐笔范围合计约 47 分 13 秒，未推算整日流量或速度。
- 修复 OI 同日全体等待，复用持仓日清单，待补日复查通配报告。用真实报告模拟美东报告日 10:00，24 个系列共 3,745 行完成，另 1 个已到期系列补查为空，整日 COMPLETE。已更新 OI、EVENT 和 ALL 进度签名，保留其他五项。

- 已将两次运行的逐到期日耗时、单点与逐笔查询的取舍和验证方法记录到 [EVENT 单点报价与采集耗时分析](docs/us-options-collection/NVDA-20261228-EVENT单点报价与采集耗时分析.md)。12 月 30 日的日志中，OI 有 24 个 COMPLETE 和 1 个 NO_DATA 分片，合计 3,745 行。

- 正常交易日每个未拆分到期日按 8 个截点分别查询 `option_at_time_quote`，查询时刻为截点前 1 毫秒。提前收盘跳过不适用截点。临时异常仅重试单点，缺报独立记为 `NO_PRIOR_QUOTE`。
- 更新 EVENT 与 ALL 进度签名，忽略旧逐笔拆分计划，保留其他六项的有效进度。单点分片仅缺时钟依据时，同签名重跑复用已核验结果。离线模拟重跑验证未重复请求报价。
- 已同步 README、技术方案及两份历史分析的版本说明。现有包含 `tie_candidates` 的表无需改动。
- 2026-12-30 的 08:37 与 13:41 两次运行中，前 7 个到期日各合计 8,992 行，分片累计耗时从 2,404.805 秒降至 334.680 秒。新版这 7 个分片均仅报 `CLOCK_UNKNOWN`，重试 0 次。到 13:48:06 共记录 62 个单点截点，均无缺报，第 8 个到期日已返回 6 个截点。此前模拟 25 个到期日、3,966 个合约共得到 31,728 行，发出 200 次单点请求、0 次逐笔请求。
- 优化前的 NVDA 2026-12-28 日志从任务启动到最后一个 IV 分片为 279.3 秒，GREEKS 与 IV 两个阶段合计 180.9 秒，包含处理、写入与核验时间。
- QUOTE、BAR、GREEKS、IV 按到期日交错调度。25 个模拟到期日共 100 次分钟请求，四种接口并发执行，全局峰值为 8。六项同参数重跑新增 API 请求和写入批次均为 0。标的及日期仍依次处理。
- 业务写入和进度各用独立连接。保留写前校验、分片签名及失败重试。离线覆盖回执缺失、断连、超时、写入失败和跨日指标重置。README 与本地技术方案已同步。
- 报价与成交清单并发获取，保留全量到期日发现，仅对清单缺失的方向查可用日期。分钟和 EVENT 交错处理，合约较多的到期日优先。同一 EVENT 分片保持截点顺序。并发大于 1 时允许一个额外工作线程重叠处理，SDK 并发含重试与补查仍受配置限制。保留 1 GiB 写入缓冲上限。
- 覆盖限流时间延长后再次等待、退避释放名额、活动清单重试计数、缺失方向补查、跨到期日和跨数据集并发。EVENT 鉴权失败时停止分派，等待已发任务并登记收到写入确认的分片。离线验证重跑复用已确认的 QUOTE。
- 真实 API 对照采用内存接收器。NVDA 2026-12-28 的三个到期日六项均完成，561,744 行，耗时从 489.112 秒降至 230.697 秒，峰值均为 8，平均并发从 4.97 升到 6.46。原版三次重试，新版无重试。去除重试后请求数从 23 降到 17。
- ACCO 同日全部四个到期日，两个版本各三次，六表行数和内容校验值一致，每轮 36,034 行、零重试。平均耗时从 14.193 秒降至 13.670 秒，API 请求从 30 次降至 24 次。单轮结果受网络和服务端波动影响。
- NVDA 同日最近 8 个到期日的 EVENT 从 605.146 秒降至 122.173 秒，平均并发从 1.01 提升到 5.51。两版均为 64 次单点请求、10,720 行、零重试，业务内容校验值一致，仅有 `CLOCK_UNKNOWN`。本地实测报告保存在 `docs/us-options-collection/ThetaData并发优化实测.md`。

- 增加四张小时表路由。QUOTE、BAR、GREEKS、IV 使用所选粒度，ACTIVITY、OI 与 EVENT 保留原表和进度。小时行情使用 `*_1H` 分片及整日标识，七项汇总使用 `ALL_1H`。保留 1m 标识、签名和旧期权链命令。日志和 Lark 汇总可识别粒度。
- 用 ThetaData SDK 1.0.19 查询 NVDA 2026-12-31 到期的 150 CALL。2026-12-21 四个小时接口各返回 7 条，2026-12-24 提前收盘时各返回 4 条，均可按现有字段映射处理。只读校验了两种粒度的六项数据表和进度表。NVDA 2026-12-21 旧六项进度签名均匹配，切换 1h 仅四项小时行情待采。
- 离线测试覆盖命令缺参、两种粒度双向切换、共享日表、OI 延迟发布、失败分片补采、整日零请求重跑和共享数据变更后两套汇总失效。
- 2026-12-31 使用 SDK 1.0.19 对照 2026-12-21 和 12-22 的四项 1h 行情。主对照逐到期日用时 519.56 秒，全到期日逐天用时 264.80 秒，两天并发用时 280.71 秒。原始行数、业务键、合约覆盖和全部规范化字段均已核对。详见 `docs/us-options-collection/ThetaData-20261231-1h全到期日与跨日并发实测.md`。
- 仅在 1h 交易日、来源代码、行情数据集没有分片进度且有多个到期日时合并请求。整包超限回退逐到期日，再按需拆方向和行权价。缺少预期合约时仅补对应到期日，整包范围异常时拒绝写入。只在写入回执成功后确认进度。
- 只读提取 NVDA 2020-10-05 和 10-06 的六项数据，用新调度在内存中回放。四项小时行情共 8 次模拟请求，151,375 行全字段一致。模拟持续缺失 2020-10-09 到期的一个 IV 合约后，仅该片待补。恢复后只重取该片，第三次执行零 API 请求。离线测试另验证单分片写入未确认时其他到期日仍可完成。

- 2026-12-31 使用 ThetaData SDK 1.0.19 实测。NVDA 2021-08-18 的 16 个到期日中，三个 1h 接口仅 2022-01-21 的 115 CALL 失败。该合约单独请求 1m 也返回 `Corrupt FIT data`，位置 3368。另在交易日 2021-02-24、到期日 2021-03-12 的三个 1m 接口复现 `Wrong number of data fields`。
- 两类明确的记录错误直接拆到期日、方向、行权价。模拟旧版整批失败进度恢复和单行权价重新采集，真实接口验证三项各 20,797 行、零重复键，重跑各只发一条历史行情请求。详见 `docs/us-options-collection/NVDA-20210818-FIT异常实测与分片恢复.md`。

- 2026-12-31 只读核对 NVDA 2021-09-20。生产 QUOTE_1H、GREEKS_1H 和 IV_1H 均为 PARTIAL、0 行，ACTIVITY、BAR_1H 和 OI 已完成。使用真实 API、当日清单的 16 个到期日和内存存储验证现有修复，三项各 17,731 行，无重复业务键，重跑各仅请求失败合约一次。该合约当天的 BAR、同到期同价 CALL 报价和前后交易日的 PUT 报价均正常。

## In Progress

无。

## Known Issues

- NVDA 2021-08-18 的 2022-01-21 到期 115 CALL 报 FIT 错误，2021-09-20 的 2022-09-16 到期 180 PUT 报字段数不符。两份合约在各自交易日的 QUOTE、GREEKS、IV 原生 1h 和 1m 接口仍失败。保留 PARTIAL，ThetaData 内部原因需由服务方确认。
- SPY 首次对照发生会话失效，接入现有会话刷新封装后完成测试。真实接口计时只覆盖四项行情和内存接收，六项并发采集、真实落库及中断恢复仍需在部署环境验证。
- 同步写入成功但回执丢失时，重试可能产生同键物理重复。写入路径不再检查库内最终业务值，需要立即去重时按键使用 `FINAL`。
- 在报告日单采 OI 且缺少独立合约清单时，有效系列可以完成，整日仍待补。报告日缺少未到期系列或通配报告为空时也需复查。
- 纯单点只保存接口选出的报价，无法还原同毫秒的其他候选。新写入的 `tie_candidates` 为空，重跑后同键旧候选会被替换，未返回的旧键不会自动清理。
- To Confirm：非零 `available_at` 建议使用 UTC Unix 毫秒。现有七项实测样本均未发现明确的源端 PIT 时间，不能用事件或入库时间推算。
- 新方案的缓冲限额不含 SDK 返回的 DataFrame、转换及驱动开销，进程峰值需实测。进程退出后未确认的分片可能需要重新请求，未完成的 EVENT 单元从首个截点重算。
- 新模式按最后写入时间取同键值，较旧载荷后写可能覆盖较新行情。真实合并和重写尚未做数据库写入验证。避免多个进程同时采集同一标的和日期。
- To Confirm：ThetaData 的单点报价时间戳来自 SIP 还是参与者。仅缺 `CLOCK_UNKNOWN` 时，重跑复用已核验的截点报价，整日仍为 `PARTIAL`，会重新检查日历及发现信息。
- SDK 1.0.19 原生 gRPC 抽样曾成功，安装后复核出现连接超时和一次会话失效。使用同一官方端点的 HTTP/2 传输配合 SDK 编解码、重新认证后补验通过，生产网络代码未修改。
- 如果另一台机器持续使用同一 ThetaData API key，多个独立登录仍会互相使 session 失效；本轮已确认测试期间没有其他任务占用。
- `ReplacingMergeTree()` 只替换相同排序键；新版彻底缺少的旧唯一键不会自动删除，需要人工清理对应 symbol/date 后重同步。
- 后台 merge 完成前查询可能看到同键多行；需要即时去重时使用 `FINAL`。
- 现有 ClickHouse 宽表模式在数据写入成功但进度写入失败时，下次会重写整日，最终由 ReplacingMergeTree 合并。该模式未实现单 expiration/API 的跨进程断点。
- 本机真实测试经过 `127.0.0.1:10809` SOCKS 代理，8 workers 会共享代理/下行带宽；本机总耗时较此前本机串行约 13 分钟改善约 20%，未达到理论 2–3 分钟，AWS 直连效果需单独测量。
- gRPC deadline 是整个 stream 的总时限，不是无数据空闲时限；若正常超大响应超过 300 秒，需要按实际耗时提高 `grpc_request_deadline_seconds`。

## Next Steps

- 在获准写入的环境部署后分别定向补采 NVDA 2021-08-18 和 2021-09-20 的 `--dataset quote greeks iv --interval 1h`，确认健康分片完成和异常合约的实际进度。既有生产数据本次未改动。
- AWS 部署后沿用 `--dataset activity quote bar greeks iv oi --interval 1h`，核对正常交易日、提前收盘日和已有部分进度日期的请求数及断点续采。暂不启用跨日并发。
- 在允许写入的部署环境对比 NVDA 全部到期日的整日耗时，核对 `api_peak`、`api_avg`、`transform_ms`、`write_ms`、`capacity_wait_ms` 和 `progress_write_ms`。
- 用本次纯单点任务的完整日志复核整日截点数、行数、缺报、重试及总耗时。对照同版本重跑日志，确认仅缺时钟依据且签名相同的分片未重复请求报价。
- 在获准发送通知的环境核对真实 Lark 群中的成功、部分失败和全部跳过汇总。
- 获得可靠的报价时钟依据后，更新采集器对源端时间戳的判定，再重跑受影响的 EVENT。
- 在获准写入的测试环境执行七项单标的、单日验收，核对同键重写、进度恢复、整日重跑、峰值内存和吞吐。
- 在 Amazon Linux 上验证旧虚拟环境的 SDK 更新和后台任务的 `start`、`status`、`stop`，真实采集仅在获准写入的环境执行。
- 在 AWS 直连环境记录 8 workers 的阶段耗时；若服务端或网络争用导致收益有限，只需将 `max_concurrent_requests` 调整为 4。
- 原宽表模式下，NVDA 2026-09-15 和 2026-09-16 已有完成进度。七表直写模式使用独立进度。
- 如需验证人工重同步，可删除目标 symbol/date 的进度后再运行，并分别用普通查询和 `FINAL` 检查物理重复及合并结果。
- 将本次 `NoDataFoundError` 分类修复部署到 AWS 后，复跑此前失败日期，确认日志只输出一次“按空结果处理”且继续完成其他到期日。
- 在 AWS 使用长日期范围观察新的“开始历史日批次/历史日批次完成”日志，确认 `/tmp` 只保留当前日期分片并监控内存峰值。
- 部署历史接口空结果修复后重跑 `NVDA / 2026-02-10`，确认不再发送 `NoDataFoundError` Lark 告警，并能为同日其他 expiration 写入数据及进度。
- 将 deadline 版本部署至 AWS 并重启旧进程；通过日志确认卡住的请求在 300 秒后产生 `DEADLINE_EXCEEDED` 并进入第 2/5 次重试。
