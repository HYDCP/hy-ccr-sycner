# 更新日志

# hy-ccr-3.0.6-rc10

基于 `hy-ccr-3.0.6-rc08.3` 的下一个 3.0.6 功能版本，合入监控观测底座（原 rc09 线 S1–S3 与密码脱敏）、多项数据一致性与恢复修复、面向 Doris 3.1 的分区状态令牌与逻辑摘要开关，以及 `/job_lags` 同步位置字段。不移动历史 tag。

### Feature

- 从已冻结的 rc09 线迁入平台监控首批能力 S1–S3（HYDCP/hy-ccr-sycner#34）：显式上报 `BINLOG_TOO_OLD_COMMIT_SEQ`（`binlog_gap_suspected`）；`POST /job_status` 暴露最近同步错误与连续失败统计；新增 `GET /job_lags` 批量延迟与错误摘要接口及 `-feature_job_lags` 开关（默认 `true`）。
- `GET /job_lags` 零额外 RPC 补充 `next_commit_seq`（已计算时必出，无积压显式输出 `0`）与 `last_binlog_timestamp_ms`（`> 0` 时输出毫秒时间戳，未知省略），打通 `ccr-platform` 数据校验同步位置判定（HYDCP/hy-ccr-sycner#86）。
- 增量提交传递分区状态令牌并新增 `-resync_not_continuous_partitions` 开关（默认 `false`），支持等待最终连续性结果并重做不连续分区；同步补齐表级 `LockBinlog` 表名参数与目标表归属/DDL 冲突清理保护（HYDCP/hy-ccr-sycner#26）。
- 新增 `-backup_logical_digest` 启动参数（默认 `false`），按需在全量与部分同步备份属性中携带 `logical_digest`（HYDCP/hy-ccr-sycner#39）。

### Fix

- TxnInsert 子事务按源端语句顺序提交，修复同一事务多条语句写同一主键导致目标端数据不一致（HYDCP/hy-ccr-sycner#31）。
- 表级任务切换源表 ID 时立即按「先进度、后任务定义」持久化；推进 `PersistRestoreInfo` 前强制确保新源表 ID 落盘，重试仅补写元数据不重复备份/恢复，关闭 #69（HYDCP/hy-ccr-sycner#38、HYDCP/hy-ccr-sycner#99）。
- 数据源与元数据库密码不再写入日志与错误；Job JSON 反序列化失败时不再输出含明文密码的整份 JSON，改为输出任务名、原因、字节长度、字节偏移与字段路径（HYDCP/hy-ccr-sycner#34、HYDCP/hy-ccr-sycner#36、HYDCP/hy-ccr-sycner#51）。

### Compatibility / Known limitations

- **目标库须由 CCR 独占**：不建议外部并发对目标库执行同名 DDL（非独占目标库下外部并发改名/同名替换存在回退全量误删风险，见 HYDCP/hy-ccr-sycner#84）。
- **新开关默认关闭且向后兼容线上 Doris FE**：未升级配套 Doris FE 前严禁开启 `-resync_not_continuous_partitions`（需 `hy-doris` #160/#161 且两端先全量对齐）与 `-backup_logical_digest`（需双端 FE 含 `hy-doris` #151，否则备份直接报错）。
- **与 `ccr-platform` 数据校验联用**：`ccr-platform` 已在 `main`（HYDCP/hy-ccr-platform#484，`v1.4.0-rc.4` 及之后版本包含）适配 `rc10` `/job_lags` 同步位置；若生产平台仍为 `v1.4.0-rc.1`～`v1.4.0-rc.3`，升级 Syncer 至 `rc10` 前须先升级平台或临时关闭数据校验。
- 完整变更、升级与回退步骤见 [发布说明](doc/releases/hy-ccr-3.0.6-rc10.md)。

# hy-ccr-3.0.6-rc08.3

`hy-ccr-3.0.6-rc08.2` 的补丁版本，仅包含 HYDCP/hy-ccr-sycner#24。不移动 `hy-ccr-3.0.6-rc08.2` tag。

### Fix

- FE 返回不带 master 地址的 `NOT_MASTER` 时（follower 未就绪、原 master 重启后未追上元数据、选举中），任务不再进入 panic 并永久停止，改为本轮失败、下一轮重试，FE 恢复后自动继续。原先只能重启 Syncer 恢复（HYDCP/hy-ccr-sycner#24）。

### Compatibility / Known limitations

- 该场景的日志关键字从 `job panic` 变为 `job sync failed`，错误文本 `not master compatible` 不变；按 `job panic` 配置的告警在这个场景下不再触发。
- 不缩短故障期间的同步中断时间：被请求的 FE 未就绪期间同步仍然失败，只保证 FE 恢复后任务自动继续。
- 没有元数据、参数、接口变更；从 rc08.2 升级只需替换二进制并重启。详见 [发布说明](doc/releases/hy-ccr-3.0.6-rc08.3.md)。

# hy-ccr-3.0.6-rc08.2

`hy-ccr-3.0.6-rc08.1` 的补丁版本，仅包含 HYDCP/hy-ccr-sycner#19。不移动 `hy-ccr-3.0.6-rc08.1` tag。

### Fix

- BE 列表缓存有效期改为启动参数 `-backends_cache_ttl`（`start_syncer.sh --backends_cache_ttl`），**默认 `0s` = 手动模式**：只在首次使用、`POST /invalidate_backends_cache`、重启时刷新；`60s` 即 rc08 / rc08.1 的自动刷新；负数启动失败（HYDCP/hy-ccr-sycner#19）。
- 刷新期间调用 `/invalidate_backends_cache` 不再被已读到旧拓扑的查询覆盖：增加失效代数，过期结果丢弃并重查，最多 3 次（HYDCP/hy-ccr-sycner#19）。

### Compatibility / Known limitations

- 默认行为从 60 秒自动刷新变为手动模式；BE 扩缩容、换 IP 后要在每台 Syncer 调 `POST /invalidate_backends_cache`。增量 ingest 每次现取 BE 列表，不受影响。
- 参数值要带单位（`60s`）；`config_file` 中的同名配置覆盖命令行。
- 回退到 rc08.1 时 `start_syncer.sh` 要一起换回，否则旧二进制因未知参数启动失败。
- `start_syncer.sh --daemon` 启动阶段失败仍返回 0（原有行为，HYDCP/hy-ccr-sycner#20）。详见 [发布说明](doc/releases/hy-ccr-3.0.6-rc08.2.md)。

# hy-ccr-3.0.6-rc08.1

`hy-ccr-3.0.6-rc08` 的补丁版本，仅包含 HYDCP/hy-ccr-sycner#7（dev 上 #6 的 backport）。不移动 `hy-ccr-3.0.6-rc08` tag。

### Fix

- 原子替换 BE 缓存：`UpdateBackends` 原先先赋新 map 再逐条填充，而 `GetBackendId` 读 `BackendHostPort2IdMap` 不持锁，填充窗口内读者会触发 `concurrent map read and map write`（fatal，无法 recover）。现在两个 map 在锁外构建后一次性替换，读路径统一持锁（HYDCP/hy-ccr-sycner#7）。
- FE 返回空 BE 列表时不再清空缓存：原先会导致缓存永远无效（每次调用都打 FE）、建 job 报 `replication N exceeds available BE 0`、restore 可能拿到不完整的 BE network map。现在按刷新失败上报并保留上一轮缓存（HYDCP/hy-ccr-sycner#7）。
- `GetBackendMap` 返回快照而非内部 map，避免调用方持有会被下次刷新替换的缓存状态（HYDCP/hy-ccr-sycner#7）。

### Compatibility / Known limitations

- `UpdateBackends` 在 FE 返回空列表时返回错误，调用方会把错误上抛；BE 全量下线的集群会保留最后一次已知列表，直到 FE 再次返回至少一个 BE。
- `GetBackendMap` 的快照是浅拷贝，`*base.Backend` 指针仍与缓存共享，调用方需按只读对待。
- TTL、失效语义和 `/invalidate_backends_cache` 行为不变；rc08 的已知限制全部继续适用。
- 构建必须用 Go 1.20，更高版本编译失败（`choleraehyq/pid` 的 arm64 汇编）。详见 [发布说明](doc/releases/hy-ccr-3.0.6-rc08.1.md)。

# hy-ccr-3.0.6-rc08

基于 `3.0.6-rc07-node-info-add`，包含 HYDCP/hy-ccr-sycner#2 和 #1；保留 `/node_info`，不包含 `/migrate`、`/notify_update`。

### Fix

- 检查 FE GetBinlogLag 返回状态，避免非 OK 响应被显示为正常的 `lag=0`；`/get_lag` 返回错误 envelope，任务列表的不可用 lag 显示为 `-1`（HYDCP/hy-ccr-sycner#1）。
- lag 不可用时保留已有 Prometheus lag gauge，同步状态 gauge 仍从持久化 progress 刷新；首次采集也能创建状态指标（HYDCP/hy-ccr-sycner#1）。
- 为 BE 元数据缓存增加 60 秒 TTL 和主动失效能力，重建 BE 映射，并简化 replication_num 校验（上游 selectdb/ccr-syncer#651，经 HYDCP/hy-ccr-sycner#2 移植）。
- 缓存失效接口仅接受 POST；拒绝畸形 JSON、null、未知字段和尾随内容，分别返回 HTTP 400/405，避免误触发全量缓存失效（HYDCP/hy-ccr-sycner#2）。

### Compatibility / Known limitations

- `/get_lag` 的 HTTP 状态仍为 200，调用方必须检查 `success` / `error_msg`；保留的 lag gauge 不代表数据仍新鲜，监控应结合错误/可用性信号。
- 自动 gap 全量恢复不在本版范围内；`BINLOG_TOO_OLD_COMMIT_SEQ` 仍可能使同步循环停滞，但 lag 查询会暴露异常。
- 缓存刷新与主动失效的竞态、多 syncer 指定 job 时的 owner 自动路由保留为后续工作。指定 job 的失效请求应发送到所属节点；空 body 只失效当前节点管理的 job。
- 使用单个 Git tag `hy-ccr-3.0.6-rc08`。构建、验证和升级说明见 [发布说明](doc/releases/hy-ccr-3.0.6-rc08.md)。

# 3.0.6-rc06

### Fix

- 修复在 TableSync 模式下 partialSync 后未持久化 Dest.TableId 的问题，导致 syncer 重启后出现 "can't find table id" 错误 (selectdb/ccr-syncer#672)
- 修复当目标事务不存在时触发快照的问题 (selectdb/ccr-syncer#673)
- 修复移除 job 的问题 (selectdb/ccr-syncer#659)

### Feature

- 新增 `flagMaxBackupRestoreConcurrencyPerTarget` 标志位，用于控制每个目标的 backup&restore 并发数 (selectdb/ccr-syncer#674)

# 3.0.7/2.1.11

### Fix

- 修复 `SHOW TABLES` 模糊查询返回错误结果的问题 (selectdb/ccr-syncer#627)
- 修复整数除零错误 (selectdb/ccr-syncer#628)
- 修复 ARM(Kunpeng 9200) 架构下 sonic 版本兼容性问题 (selectdb/ccr-syncer#631)
- 修复任务状态获取失败的问题 (selectdb/ccr-syncer#653)
- 修复 JobCollector FE RPC 连接泄漏问题 (selectdb/ccr-syncer#645)
- 修复影子索引清理和保存相关的问题 (selectdb/ccr-syncer#623, selectdb/ccr-syncer#621)
- 修复冗余表属性问题 (selectdb/ccr-syncer#622)
- 修复跳过创建 Elasticsearch 记录的问题 (selectdb/ccr-syncer#619)
- 修复各种潜在问题 (selectdb/ccr-syncer#640)

### Feature

- 支持为下游集群自定义 replication_num (selectdb/ccr-syncer#649)
- 为 API 使用增加 type=json 支持 (selectdb/ccr-syncer#629)
- 暴露 feature_enable_snapshot_compress 标志位 (selectdb/ccr-syncer#635)
- 为 TableRecord String() 方法增加 delta rows 字段 (selectdb/ccr-syncer#638)
- 在并行测试中增加 drop key column 支持 (selectdb/ccr-syncer#657)

### Improve

- 改进错误监控：为错误指标添加名称，优化错误面板显示，增加数值映射 (selectdb/ccr-syncer#630)
- 在日志提交后记录影子索引 ID (selectdb/ccr-syncer#620)

# 3.0.6/2.1.10

### Fix

- 修复 alias table sync 下 replace table/partial sync 失败的问题 (selectdb/ccr-syncer#382,selectdb/ccr-syncer#379)
- 修复 alias table sync 下复用 restore job 出错的问题 (selectdb/ccr-syncer#412)
- 修复 RPC 连接泄漏的问题 (selectdb/ccr-syncer#435)
- 过滤 ALTER JOB 中涉及的 partition storage_policy (selectdb/ccr-syncer#480)
- 修复 DROP INDEX 导致 UPSERT 找不到 index 的问题 (selectdb/ccr-syncer#490)
- 修复 unknown column 导致的 VIEW 无法创建的问题 (selectdb/ccr-syncer#510)
- 修复 gls 未释放导致的内存泄漏问题 (selectdb/ccr-syncer#576)
- 使用 `force_replace` 修复 VIEW schema 不一致无法同步的问题 (selectdb/ccr-syncer#579)
- 构建 table mapping 前检查 table 是否已经被删除 (selectdb/ccr-syncer#612)

### Feature

- 支持 txn insert (selectdb/ccr-syncer#290,selectdb/ccr-syncer#592)
- 支持 lock binlog，提前释放不需要的 binlog，避免占用上游资源 (selectdb/ccr-syncer#399, selectdb/ccr-syncer#406, selectdb/ccr-syncer#407)
- 支持一批获取多个 binlog (selectdb/ccr-syncer#400)
- 增加 `metrics` 接口用于获取 ccr metrics (selectdb/ccr-syncer#402, selectdb/ccr-syncer#461)
- 支持修改 view comment (selectdb/ccr-syncer#408)
- 支持幂等性 (selectdb/ccr-syncer#409, selectdb/ccr-syncer#416, selectdb/ccr-syncer#415, selectdb/ccr-syncer#424, ...)
- 增加 `desync.sh` 脚本 (selectdb/ccr-syncer#452)
- 支持 pipline txn（并行 ingest，串行提交）(selectdb/ccr-syncer#585)
- 增加 `/view` 接口，用于获取 JOB 状态（支持 terminal, table, html）(selectdb/ccr-syncer#588)

### Improve

- 增加 flag `log_retain_num` 和 `log_retain_days` 用于控制日志保留时间和天数 (selectdb/ccr-syncer#368)
- 保存最近一次触发 fullsync 的原因，可以通过 `job_progress` 接口查询 (selectdb/ccr-syncer#389)
- `get_lag` 接口返回更详细的信息 (selectdb/ccr-syncer#395)
- restore 增加 `force_replace` 参数，直接跳过 signature 不匹配的 table/view (selectdb/ccr-syncer#396)
- non-strict 或者 tmp partition 替换时，使用 partial sync (selectdb/ccr-syncer#455)
- 根据 UPSERT delta rows 估算超时时间 (selectdb/ccr-syncer#476)
- 增加 label name 检查 (selectdb/ccr-syncer#474)
- 中断 job routine 避免阻塞用户 API 请求 (selectdb/ccr-syncer#496)
- 允许不等待事务 publish 就执行下一条 ingest (selectdb/ccr-syncer#502)
- 过滤跟 async mv 相关的 binlog (selectdb/ccr-syncer#509)


## 3.0.4/2.1.8

注意：从这个版本开始 doris 和 ccr-syncer 的 2.0 版本将不再更新，需要使用 ccr-syncer 的需要先升级到 2.1 及以上版本。


这次引入了一个 behavior change: 创建同步 JOB，需要上游的表开启 `light_schema_change` 属性 (selectdb/ccr-syncer#283)。

### Fix

- 修复 alter table 时 default value 和 varchar 冲突的问题 (selectdb/ccr-syncer#361, selectdb/ccr-syncer#362)
- 创建 table 时使用默认的 storage medium (selectdb/ccr-syncer#358)
- 过滤所有 materialized view 相关的 binlog (selectdb/ccr-syncer#350)
- 修复 replace table 部分同步问题 (selectdb/ccr-syncer#348)
- 支持同步 unicode column name (selectdb/ccr-syncer#341)
- 过滤 partial sync 期间删除的 table (selectdb/ccr-syncer#330)
- 过滤依赖 UDF 的建表语句 (selectdb/ccr-syncer#328)
- 修复 view signature not matched 导致 fullsync 无法继续的问题 (selectdb/ccr-syncer#329)
- 修复 create table sql 的语法错误 (selectdb/ccr-syncer#292)
- 修复 syncer crash 导致 database deadlock 的问题 (selectdb/ccr-syncer#294)
- 修复 alter column default value CURRENT_TIMESTAMP 的语法错误 (selectdb/ccr-syncer#293)
- 修复 inverted index 上下游 ID 不一致的问题，需要修改 doris 配置 `restore_reset_index_id=false` (selectdb/ccr-syncer#306, selectdb/ccr-syncer#332)
- 修复 RPC 连接泄漏的问题 (selectdb/ccr-syncer#299)
- 修复 fullsync with views commit seq 没有更新的问题 (selectdb/ccr-syncer#297)
- 支持同时 add/drop 多个 inverted index (selectdb/ccr-syncer#296)
- 通过 partial sync 同步部分依赖 session variable 的 create table sql (selectdb/ccr-syncer#286,selectdb/ccr-syncer#331)
- 修复 create table 语句 infinity partition key 语法错误的问题 (selectdb/ccr-syncer#284)
- 修复处理 upsert binlog 时因 fe meta 变化而触发全量同步的问题 (selectdb/ccr-syncer#282)
- 修复 table name 中带 `-` 无法同步的问题 (selectdb/ccr-syncer#168)
- 修复部分同步下可能同步多次增量数据的问题 (selectdb/ccr-syncer#186)
- 修复 create 又立即 drop 的情况下无法找到 table 的问题 (selectdb/ccr-syncer#188)
- 跳过不支持的 table 类型，比如 ES TABLE
- 避免在同步快照、binlog 期间对上游 name 产生依赖 (selectdb/ccr-syncer#205, selectdb/ccr-syncer#239)
- 修复全量同步期间 view 的别名问题 (selectdb/ccr-syncer#207)
- 修复 add partition with keyword name 的问题 (selectdb/ccr-syncer#212)
- 跳过 drop tmp partition (selectdb/ccr-syncer#214)
- 修复快照过期的问题，过期后会重做 (selectdb/ccr-syncer#229)
- 修复 rename 导致的上下游 index name 无法匹配的问题 (selectdb/ccr-syncer#235)
- 修复并行创建 table/backup 时 table 丢失的问题 (selectdb/ccr-syncer#237)
- 修复 partial snapshot 期间，上游 table/partition 已经被删除/重命名/替换的问题 (selectdb/ccr-syncer#240, selectdb/ccr-syncer#241, selectdb/ccr-syncer#249, selectdb/ccr-syncer#255)
- 检查 database connection 错误 (selectdb/ccr-syncer#247)
- 过滤已经被删除的 table (selectdb/ccr-syncer#248)
- 修复 create table 时下游 table 已经存在的问题 (selectdb/ccr-syncer#161)

### Feature

- 支持同步 modify table property binlog，过滤不支持的属性 (selectdb/ccr-syncer#353)
- 支持从 config file 中读取 flags (selectdb/ccr-syncer#340, selectdb/ccr-syncer#357)
- 支持在创建 job 时设置上 reuse_binlog_label，ingest 时会直接使用上游的 label (selectdb/ccr-syncer#324)
- 支持在创建 job 时设置上 private/public IP 的映射 (selectdb/ccr-syncer#288)
- 支持 atomic restore，全量同步期间下游仍然可读 (selectdb/ccr-syncer#166)
- 支持处理包装在 barrier log 中的其他 binlog （主要用于在 2.0/2.1 上增加新增的 binlog 类型）(selectdb/ccr-syncer#208)
- 支持 rename table (2.1) (selectdb/ccr-syncer#209)
- 跳过 modify partition binlog (selectdb/ccr-syncer#213)
- 支持 modify comment binlog (selectdb/ccr-syncer#140)
- 支持 replace table binlog (selectdb/ccr-syncer#245)
- 支持 drop view binlog (selectdb/ccr-syncer#138)
- 支持 modify view def binlog (selectdb/ccr-syncer#184)
- 支持 inverted index 相关 binlog (selectdb/ccr-syncer#252)
- 支持 table sync 下的 txn insert (WIP) (selectdb/ccr-syncer#234, selectdb/ccr-syncer#259)
- 支持 rename partition/rollup binlogs (selectdb/ccr-syncer#268)
- 支持 add/drop rollup binlogs (selectdb/ccr-syncer#269)
- 支持 modify view/comment in 2.1 (selectdb/ccr-syncer#270, selectdb/ccr-syncer#273)
- 支持 table sync 下的 replace table (selectdb/ccr-syncer#279)

### Improve

- 增加 API /job_skip_binlog，用于在同步出现问题时跳过 (selectdb/ccr-syncer#356)
- 允许配置 ccr store 的 db name (selectdb/ccr-syncer#355)
- 允许设置 mysql/doris connection 数量限制 (selectdb/ccr-syncer#305,selectdb/ccr-syncer#314,selectdb/ccr-syncer#317)
- 优化 /get_lag 接口，避免阻塞 (selectdb/ccr-syncer#311)
- 支持同步 rename column，需要 doris xxxx (selectdb/ccr-syncer#139)
- 支持在全量同步过程中，遇到 table signature 不匹配时，使用 alias 替代 drop (selectdb/ccr-syncer#179)
- 增加 monitor，在日志中 dump 内存使用率 (selectdb/ccr-syncer#181)
- 过滤 schema change 删除的 indexes，避免全量同步 (selectdb/ccr-syncer#185)
- 过滤 schema change 创建的 shadow indexes 的更新，避免全量同步 (selectdb/ccr-syncer#187)
- 增加 `mysql_max_allowed_packet` 参数，控制 mysql sdk 允许发送的 packet 大小 (selectdb/ccr-syncer#196)
- 限制一个 JOB 中单个 BE 的 ingest 并发数，减少对 BE 的连接数和文件描述符消耗 (selectdb/ccr-syncer#195)
- 避免在获取 job status 等待锁 (selectdb/ccr-syncer#198)
- 避免 backup/restore 任务阻塞查询 ccr job progress (selectdb/ccr-syncer#201, selectdb/ccr-syncer#206)
- 避免将 snapshot job info 和 meta （这两个数据可能非常大）持久化到 mysql 中 (selectdb/ccr-syncer#204)
- 上游 db 中没有 table 时，打印 info 而不是 error (selectdb/ccr-syncer#211)
- 在 ccr syncer 重启后，复用由当前 job 发起的 backup/restore job (selectdb/ccr-syncer#218, selectdb/ccr-syncer#224, selectdb/ccr-syncer#226)
- 支持读取压缩后的快照/恢复快照时压缩，避免碰到 thrift max message size 限制 (selectdb/ccr-syncer#223)
- API job_progress 避免返回 persist data (selectdb/ccr-syncer#271)

## 2.0.15/2.1.6

### Fix

- 修复 `REPLACE_IF_NOT_NULL` 语句的默认值语法不兼容问题 (selectdb/ccr-syncer#180)
- 修复 table sync 下 partial snapshot 没有更新 dest table id 的问题 (selectdb/ccr-syncer#178)
- **修复 table sync with alias 时，lightning schema change 找不到 table 的问题** (selectdb/ccr-syncer#176)
- 修复 db sync 下 partial snapshot table 为空的问题 (selectdb/ccr-syncer#173)
- 修复 create table 时下游 view 已经存在的问题（先删除 view），feature gate: `feature_create_view_drop_exists` (selectdb/ccr-syncer#170,selectdb/ccr-syncer#171)
- 修复 table not found 时没有 rollback binlog 的问题
- **修复下游删表后重做 snapshot 是 table mapping 过期的问题 (selectdb/ccr-syncer#162,selectdb/ccr-syncer#163,selectdb/ccr-syncer#164)**
- 修复 full sync 期间 view already exists 的问题，如果 signature 不匹配会先删除 (selectdb/ccr-syncer#152)
- 修复 2.0 中 get view 逻辑，兼容 default_cluster 语法 (selectdb/ccr-syncer#149)
- 修复 job state 变化时仍然更新了 job progress 的问题，对之前的逻辑无影响，主要用于支持 partial sync (selectdb/ccr-syncer#124)
- 修复 get_lag 接口中不含 lag 的问题 (selectdb/ccr-syncer#126)
- 修复下游 restore 时未清理 orphan tables/partitions 的问题 (selectdb/ccr-syncer#128)
    - 备注： 暂时禁用，因为 doris 侧发现了 bug (selectdb/ccr-syncer#153,selectdb/ccr-syncer#161)
- **修复下游删表后重做 snapshot 时 dest meta cache 过期的问题 (selectdb/ccr-syncer#132)**

### Feature

- 增加 `/force_fullsync` 用于强制触发 fullsync (selectdb/ccr-syncer#167)
- 增加 `/features` 接口，用于列出当前有哪些 feature 以及是否打开 (selectdb/ccr-syncer#175)
- 支持同步 drop view（drop table 失败后使用 drop view 重试）(selectdb/ccr-syncer#169)
- 支持同步 rename 操作 (selectdb/ccr-syncer#147)
- schema change 使用 partial sync 而不是 fullsync (selectdb/ccr-syncer#151)
- partial sync 使用 rename 而不是直接修改 table，因此表的读写在同步过程中不受影响 (selectdb/ccr-syncer#148)
- 支持 partial sync，减少需要同步的数据量 (selectdb/ccr-syncer#125)
- 添加参数 `allowTableExists`，允许在下游 table 存在时，仍然创建 ccr job（如果 schema 不一致，会自动删表重建）(selectdb/ccr-syncer#136)

### Improve

- 日志输出 milliseconds (selectdb/ccr-syncer#182)
- 如果下游表的 schema 不一致，则将表移动到 RecycleBin 中（之前是强制删除）(selectdb/ccr-syncer#137)

## 2.0.14/2.1.5

### Fix

- 过滤已经删除的 partitions，避免 full sync，需要 doris 2.0.14/2.1.5 (selectdb/ccr-syncer#117)
- 过滤已经删除的 tables，避免 full sync (selectdb/ccr-syncer#123)
- 兼容 doris 3.0 alternative json name，doris 3.0 必须使用该版本的 CCR syncer (selectdb/ccr-syncer#121)
- 修复 list jobs 接口在高可用环境下不可用的问题 (selectdb/ccr-syncer#120)

## 2.0.11

对应 doris 2.0.11。

### Feature

- 支持以 postgresql 作为 ccr-syncer 的元数据库 (selectdb/ccr-syncer#77)
- 支持 insert overwrite 相关操作 (selectdb/ccr-syncer#97,selectdb/ccr-syncer#99)

### Fix

- 修复 drop partition 后因找不到 partition id 而无法继续同步的问题 (selectdb/ccr-syncer#82)
- 修复高可用模式下接口无法 redirect 的问题 (selectdb/ccr-syncer#81)
- 修复 binlog 可能因同步失败而丢失的问题 (selectdb/ccr-syncer#86,selectdb/ccr-syncer#91)
- 修改 connect 和 rpc 超时时间默认值，connect 默认 10s，rpc 默认 30s (selectdb/ccr-syncer#94,selectdb/ccr-syncer#95)
- 修复 view 和 materialized view 使用造成空指针问题 (selectdb/ccr-syncer#100)
- 修复 add partition sql 错误的问题 (selectdb/ccr-syncer#99)


## 2.1.3/2.0.3.10

### Fix

- 修复因与上下游 FE 网络中断而触发 full sync 的问题

### Feature

- 增加 `/job_progress` 接口用于获取 JOB 进度
- 增加 `/job_details` 接口用于获取 JOB 信息
- 保留 job 状态变更的各个时间点，并在 `/job_progress` 接口中展示

### Fix

- 修复若干 keywords 没有 escape 的问题

## 2.0.3.9

配合 doris 2.0.9 版本

### Feature

- 添加选项以启动 pprof server
- 允许配置 rpc 合 connection 超时

### Fix

- restore 每次重试时使用不同的 label 名
- update table 失败时（目标表不存在）会触发快照同步
- 修复同步 sql 中包含关键字的问题
- 如果恢复时碰到表 schema 发生变化，会先删表再重试恢复

## 0.5

### 支持高可用
- 现在可以部署多个Syncer节点来保证CCR功能的高可用。
- db是Syncer集群划分的依据，同一个集群下的Syncer共用一个db。
- Syncer集群采用对称设计，每个Syncer都会相对独立的执行被分配到的job。在某个Syncer节点down掉后，它的jobs会依据负载均衡算法被分给其他Syncer节点。

## 0.4
* 增加 enable_db_binlog.sh 方便用户对整库开启binlog

## 0.3

### LOG

- 更新日志格式，提高日志可读性，现在日志的格式如下，其中hook只会在 `log_level > info`的时候打印：

  ```bash
  #        time         level        msg                  hooks
  [2023-07-18 16:30:18] TRACE This is trace type. ccrName=xxx line=xxx
  [2023-07-18 16:30:18] DEBUG This is debug type. ccrName=xxx line=xxx
  [2023-07-18 16:30:18]  INFO This is info type. ccrName=xxx line=xxx
  [2023-07-18 16:30:18]  WARN This is warn type. ccrName=xxx line=xxx
  [2023-07-18 16:30:18] ERROR This is error type. ccrName=xxx line=xxx
  [2023-07-18 16:30:18] FATAL This is fatal type. ccrName=xxx line=xxx
  ```
- 现在可以指定log的等级和log文件的路径  
  `--log_level <level>`：  
  level可以是trace、debug、info、warn、error、fatal，log的数量依次递减。默认值为 `info`  
  
  `--log_dir </PATH/TO/LOG/FILE>`：  
  log文件路径包括路径+文件名，如：/var/myfile.log，默认值为 `log/ccr-syncer.log`  
  
  例：  

  ```bash
  sh start_syncer.sh --daemon --log_level trace --log_dir /PATH/TO/LOG/FILE
  ```
- 非守护进程状态下会在日志打印到终端的同时利用tee将其保存在 `log_dir`中
- 在日志中屏蔽了用户的敏感信息

### BD

- 现在可以指定syncer持久化DB的文件路径  
  `--db_dir </PATH/TO/DB/FILE>`：  
  DB文件路径包括路径+文件名，如：/var/myccr.db，默认值为 `db/ccr.db`  
  
  例：  

  ```bash
  sh start_syncer.sh --daemon --db_dir /PATH/TO/DB/FILE
  ```
