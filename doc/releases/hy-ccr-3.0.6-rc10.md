# hy-ccr-3.0.6-rc10

HYDCP 3.0.6 发布线的下一个功能版本，发布分支为 `release/3.0.6-rc10.x`，唯一 Git tag 为 `hy-ccr-3.0.6-rc10`。不移动、不覆盖历史 `hy-ccr-3.0.6-rc08.*` 与 `hy-ccr-3.0.6-rc09` tag。

验证结论、发布产物与 SHA256 以 GitHub Release 为准，本文只记录工程事实与不随时间变化的升级说明。

## 代码范围

- 基线：`hy-ccr-3.0.6-rc08.3@06f69d11`（含 rc08、rc08.1、rc08.2、rc08.3 的全部改动，包括 BE 列表缓存手动模式 `#19` 与 `NOT_MASTER` 无主地址不再 panic `#24`）。
- 相对 `hy-ccr-3.0.6-rc08.3` 新增以下改动（不含发版文档准备 PR 本身）：

| PR | 提交 | 内容 |
| --- | --- | --- |
| [#31](https://github.com/HYDCP/hy-ccr-sycner/pull/31) | `6bd29fd` | TxnInsert 子事务按语句顺序提交，修复同事务多条语句写同一主键导致目标端数据不一致 |
| [#34](https://github.com/HYDCP/hy-ccr-sycner/pull/34) | `5c2278d`、`29c9a44`、`fc62465`、`32f0461` | 从已冻结的 rc09 线（#13 S1–S3、#14）迁入：上报 `BINLOG_TOO_OLD_COMMIT_SEQ`、`/job_status` 暴露同步错误、新增 `GET /job_lags` 与 `-feature_job_lags`、数据源与元库密码脱敏 |
| [#38](https://github.com/HYDCP/hy-ccr-sycner/pull/38) + [#99](https://github.com/HYDCP/hy-ccr-sycner/pull/99) | `7512a36`、`41dc2ef` | 完整移植 #29（并关闭 [#69](https://github.com/HYDCP/hy-ccr-sycner/issues/69)）：表级任务切换源表 ID 时立即持久化；推进 `PersistRestoreInfo` 前强制落盘新源表 ID，重试仅补写元数据不重复备份/恢复 |
| [#36](https://github.com/HYDCP/hy-ccr-sycner/pull/36) + [#51](https://github.com/HYDCP/hy-ccr-sycner/pull/51) | `21ef27f`、`b164836` | Job JSON 反序列化失败时不再在错误与日志中输出含明文密码的整份 JSON，保留任务名、原因、字节长度、字节偏移与字段路径 |
| [#39](https://github.com/HYDCP/hy-ccr-sycner/pull/39) | `138882e` | 新增 `-backup_logical_digest` 启动参数（默认 `false`），按需在备份属性中携带 `logical_digest` |
| [#26](https://github.com/HYDCP/hy-ccr-sycner/pull/26) | `635c978` | 表级 `LockBinlog` 补传表名；传递分区状态令牌并新增 `-resync_not_continuous_partitions`（默认 `false`）；加固目标表归属核验与 DDL 冲突/清理保护 |
| [#86](https://github.com/HYDCP/hy-ccr-sycner/pull/86) | `1674b93` | `GET /job_lags` 零额外 RPC 补充 `next_commit_seq` 与 `last_binlog_timestamp_ms`，打通平台数据校验同步位置判定 |

- rc08.3 及之前版本的改动与说明见 [hy-ccr-3.0.6-rc08.3.md](hy-ccr-3.0.6-rc08.3.md) 与 [hy-ccr-3.0.6-rc08.2.md](hy-ccr-3.0.6-rc08.2.md)。

## 改动内容

### 1. 数据一致性与恢复稳定性修复（#31、#38、#99）

- **TxnInsert 子事务按语句顺序提交（#31）**：原先构造 `TSubTxnInfo` 列表时遍历 Go map 导致同一事务内多条语句提交顺序随机，写同一主键时目标端可能出现旧值覆盖新值。现在按源端语句顺序提交子事务，保证目标端结果与源端一致。
- **表级任务换表立即持久化源表 ID 与落盘门禁（#38、#99，关闭 #69）**：
  - 表级任务在 `REPLACE_TABLE`、部分同步及全量 `GetSnapshotInfo` 切换源表 ID 时，通过 `ResetSrcTableIdAndNewSnapshot` 按「先写全量进度、再写任务定义」的顺序立即持久化，避免全量期间 `get_lag`、`job_list` 与采集器持续查询已删除旧表 ID 而报 `BINLOG_NOT_FOUND_TABLE`。
  - 若首次 `UpdateJob` 失败，通过 `srcTableIdPersistPending` 持续追踪，在 `GetSnapshotInfo` 后重试，并在 `WaitRestoreDone` 推进到 `PersistRestoreInfo` 前强制要求新源表 ID 落盘成功，避免晚期检查点重启回退旧 ID。
  - 若恢复已完成而仅元数据落盘失败，通过 `restoreFinished` 标记使重试只补写元数据，即使快照或 FE restore 记录已过期也不重复触发备份/恢复。

### 2. 平台监控观测与降压底座（#34、#86）

完整纳入监控诊断方案 S1–S3，并补齐面向数据校验的同步位置字段：

- **`BINLOG_TOO_OLD_COMMIT_SEQ` 显式上报（S1）**：收到该状态码时记 ERROR 日志并在任务内存标记 `binlog_gap_suspected`（附带 `binlog_gap_first_seen_at`、`binlog_gap_commit_seq`），不再静默吞掉数据缺口信号；随后续全量同步完成或进程重启清除。
- **`POST /job_status` 暴露同步错误详情（S2）**：新增错误统计在任务内存独立小锁中维护与读取，暴露 `last_error`（按 UTF-8 截断至 1KB）、`last_error_category`、`last_error_at`、`first_failure_at`、`consecutive_failures`、`last_success_at`、`panicked` 及最近 10 条合并去重后的 `recent_errors`，不额外访问元库、不增加 `JobManager` 锁争用（`/job_status` 请求路由与任务查找沿用原有逻辑）。
- **`GET /job_lags` 批量延迟与同步位置接口（S3、#86）**：
  - JobCollector 每轮构建完整快照并通过原子指针整体替换发布；`/job_lags` 仅读快照与任务内存错误摘要，无元库和 FE 访问、不持有 `JobManager` 锁，按任务名排序返回本节点全部未删除任务（不做 303 转发）。
  - 由启动参数 `-feature_job_lags`（默认 `true`）控制，并在 `GET /features` 中声明；设为 `false` 时返回 `success:false`，平台自动回退至逐任务 `/get_lag`。
  - 新增两个由 `feRpc.GetBinlogLag` 同笔 RPC 返回、零额外开销的同步位置字段（#86）：
    - `next_commit_seq`（`*int64`，`omitempty`）：`computed_at` 非空时必出，无积压时显式输出 `0`，从未计算或无快照时省略，用于区分「已计算无积压（`0`）」与「旧版 Syncer 无该字段」。
    - `last_binlog_timestamp_ms`（`*int64`，`omitempty`）：`> 0` 时输出 Unix 毫秒时间戳，`<= 0`（如 `-1`）或从未计算时省略。
  - 某轮采集失败时保留上一次成功计算的 `lag`、`next_commit_seq`、`next_binlog_timestamp_ms`、`last_binlog_timestamp_ms`、`commit_seq`、`computed_at`，同时附带 `lag_error`（截断至 200 字符）。

### 3. 日志与错误脱敏（#34 中的 #14、#36、#51）

- `/create_ccr`、`updateFrontends`、`GetMysqlDB`、`NewMysqlDB` 以及 `-config_file` 加载日志与错误均不再输出数据源或元数据库明文密码。
- `NewJobFromJson` 反序列化失败时不再把整份任务 JSON（含明文密码）拼进错误和日志；改为输出任务名（恢复路径）、解码原因、JSON 字节长度、语法/类型错误字节偏移以及字段路径，既防止凭据泄露又保留定位受损记录的能力。

### 4. 分区状态令牌、逻辑摘要备份与目标表归属加固（#26、#39）

- **表级 `LockBinlog` 补传表名（#26）**：兼容按表名鉴权的 FE，避免被拒绝（`table is required`）。
- **分区状态令牌与不连续分区重做（#26）**：
  - 增量 upsert 提交通过可选 Thrift 字段（7601）传递分区状态令牌，并读取返回的 `ccr_not_continuous_partition_ids`。
  - 新增启动参数 `-resync_not_continuous_partitions`（默认 `false`）；开启后带令牌提交等待事务可见以获取最终连续性结果，对不连续分区持久化重做计划并执行部分同步重做（必要时退回全量）。
- **逻辑摘要备份开关（#39）**：新增启动参数 `-backup_logical_digest`（默认 `false`），开启后在全量与部分同步的 `BACKUP SNAPSHOT` 语句 `PROPERTIES` 中追加 `"logical_digest" = "true"`。
- **目标表归属核验与 DDL 安全加固（#26）**：
  - 在 `DROP`、`RENAME`、`REPLACE_TABLE`、部分同步及全量回退路径核对目标表/视图 ID 与归属，查询并缓存目标 FE 的 `lower_case_table_names` 规则，持久化受管表冲突与待清理状态，防止误覆盖目标端独立对象。

## 行为变化与升级前必看

1. **目标库须由 CCR 独占（对应 #84 边界）**：
   - 不建议外部并发对 CCR 目标库执行同名 DDL（例如外部改名或同名替换受管表/视图）。
   - 在非独占目标库且发生外部并发改名/同名替换的交错时序下，回退全量清理旧对象路径存在误删风险（跟踪单 [#84](https://github.com/HYDCP/hy-ccr-sycner/issues/84)）；目标库由 CCR 独占且无外部 DDL 时不触发。
2. **新功能开关默认关闭，未升级配套 Doris FE 前严禁开启**：
   - 保持 `-resync_not_continuous_partitions=false` 与 `-backup_logical_digest=false`（默认）时，本版**完全向后兼容线上 Doris FE**（旧 FE 自动忽略可选 Thrift 7601 字段，且备份 SQL 与旧版逐字一致）。
   - 开启 `-resync_not_continuous_partitions` 需目标 FE 包含 `hy-doris` #160/#161 且两端先完成一次全量同步对齐，并且带令牌提交会等待事务可见（忽略 `-feature_skip_waiting_txn_publish`），同步吞吐会下降。
   - 开启 `-backup_logical_digest` 强依赖**源端与目标端 FE 均升级到包含 `hy-doris` #151 的版本**，否则旧 FE 会直接报 `Unknown backup job properties` 导致备份失败。
3. **与 `ccr-platform` 联用数据校验的兼容要求**：
   - `ccr-platform` 已在 `main` 分支（[HYDCP/hy-ccr-platform#484](https://github.com/HYDCP/hy-ccr-platform/pull/484)，`v1.4.0-rc.4` 及之后版本包含）完成对 Syncer `rc10` `GET /job_lags` 同步位置字段（`next_commit_seq`、`last_binlog_timestamp_ms`）的适配。
   - **若生产 `ccr-platform` 仍停留在 `v1.4.0-rc.1`～`v1.4.0-rc.3`**：这些版本遇到 `/job_lags` 给出的同步位置会按「拿不到」处理，库级任务有积压时数据校验不再等待追平，可能把尚未同步到的新表/新分区提前报成严重异常。升级 Syncer 至 `rc10` 前，**须先升级平台至包含 #484 的版本，或临时关闭平台数据校验**（`monitoring.features.data_verification: false`）。
   - 未启用数据校验时，Syncer 升级到 `rc10` 后平台无需重启，约 10 分钟内自动从 `/get_lag` 切换至 `/job_lags`，并解锁「持续报错」「疑似数据缺口」与诊断面板「最近错误」。
4. **日志格式变化（#14、#36、#51）**：
   - `/create_ccr` 与 `updateFrontends` 日志中 `src`/`dest` 格式改为 `Spec.String()` 脱敏输出；Job JSON 解析失败日志不再输出原文 JSON，改为包含任务名、字节长度、偏移与字段路径的诊断摘要。依赖旧日志文本匹配的告警或脚本需同步调整。
   - 仅影响升级后新产生的日志；旧日志文件里已写入的明文密码不会因升级自动清理。
5. **进度 JSON 新增可选字段（向后兼容）**：
   - `JobProgress` 新增 `ccr_resync`、`pending_create`、`pending_create_cleanup`、`guard_replace_restore`、`replace_table_conflict`、`pending_drop_dest_tables`、`retained_managed_dest_tables` 等 `omitempty` 可选字段；未启用相关路径时不写入，旧版 Syncer 反序列化时会自动忽略未知字段。

## 已知限制

- rc08 / rc08.1 / rc08.2 / rc08.3 的已知限制继续适用（详见 [hy-ccr-3.0.6-rc08.3.md](hy-ccr-3.0.6-rc08.3.md#已知限制) 与 [hy-ccr-3.0.6-rc08.2.md](hy-ccr-3.0.6-rc08.2.md#已知限制)）。
- `/job_detail` 响应仍返回含明文密码的完整 Job JSON（跟踪单 [#16](https://github.com/HYDCP/hy-ccr-sycner/issues/16)）。
- `/job_status` 的 `commit_seq` 是任务内存值，`/job_lags` 的 `commit_seq` 是元数据库已持久化值，两者口径不同；`binlog_gap_suspected` 与同步错误摘要均为内存态，重启后重置。
- 非独占目标库下外部并发改名/同名替换导致的回退全量误删风险（[#84](https://github.com/HYDCP/hy-ccr-sycner/issues/84)）、CREATE 发布回执丢失后被快照接管的残留清理（[#85](https://github.com/HYDCP/hy-ccr-sycner/issues/85)）、目标 FE `lower_case_table_names=1` 别名切换后表映射刷新（[#48](https://github.com/HYDCP/hy-ccr-sycner/issues/48)）、部分同步冲突转全量归属校验及旧快照过期恢复（[#49](https://github.com/HYDCP/hy-ccr-sycner/issues/49)）以及存量全仓稳定性治理项（[#52](https://github.com/HYDCP/hy-ccr-sycner/issues/52)）均留待后续 `rc10.1` 等补丁版本持续收敛。
- 开启 `-resync_not_continuous_partitions` 时，表级任务在级联拓扑下无法发现分叉（FE 侧限制）；且提交回包丢失而回滚时事务已可见的场景仍按原有逻辑重放。

## 构建与验证

必须使用 **Go 1.20**（与 CI 一致）。**不要用 Go ≥1.21 工具链**：依赖 `choleraehyq/pid` 的 arm64 汇编会被新汇编器拒绝（`expected pseudo-register; found R13`），编译直接失败。SQLite 后端需要 CGO 和匹配目标平台的 C 工具链。

```sh
export GOTOOLCHAIN=local
go build ./pkg/... ./cmd/ccr_syncer
go vet ./pkg/ccr ./pkg/rpc ./pkg/service ./pkg/storage ./cmd/ccr_syncer
go test -count=1 $(go list ./... | grep -v /cmd | grep -v kitex_gen) ./cmd/ccr_syncer
go test -race -count=1 ./pkg/ccr ./pkg/service ./cmd/ccr_syncer
```

发布二进制从 `hy-ccr-3.0.6-rc10` tag 的干净检出构建，通过 Makefile 注入版本信息：

```sh
make ccr_syncer
bin/ccr_syncer -version    # 期望输出 hy-ccr-3.0.6-rc10:<commit-sha>
make tarball
```

## 升级与回退检查

### 从 `hy-ccr-3.0.6-rc08.3` 升级

1. 升级前先核对 `ccr-platform` 版本：若平台开启了数据校验且版本处于 `v1.4.0-rc.1`～`v1.4.0-rc.3`，先升级平台至包含 `HYDCP/hy-ccr-platform#484` 的版本，或临时关闭数据校验。
2. 确认目标库由 CCR 独占，并记录当前启动参数（含 `-backends_cache_ttl`）、元库备份与运行任务清单。
3. 保持 `-resync_not_continuous_partitions` 与 `-backup_logical_digest` 为默认关闭（不额外传入），逐台替换二进制并重启滚动升级。
4. 升级后检查：
   - `GET /version` 返回的 `version` 字段为 `hy-ccr-3.0.6-rc10:<commit-sha>`；
   - `GET /features` 包含 `feature_job_lags`（`true`）；
   - `GET /job_lags` 返回本节点任务列表，已计算任务带 `next_commit_seq`（无积压为 `0`），有最新源端时间时带 `last_binlog_timestamp_ms`；
   - `POST /job_status` 返回错误摘要字段，既有增量/全量任务推进正常。
5. 若从 `rc08.1` 或更早版本跳升，须同时核对 [hy-ccr-3.0.6-rc08.2.md](hy-ccr-3.0.6-rc08.2.md)（BE 列表缓存默认改为手动模式）与 [hy-ccr-3.0.6-rc08.3.md](hy-ccr-3.0.6-rc08.3.md) 的升级说明。

### 回退到 `hy-ccr-3.0.6-rc08.3`

- 没有元库表结构变更，原有启动参数与 `start_syncer.sh` 兼容。
- 停止新进程，若曾传入本版新增参数（`-feature_job_lags`、`-resync_not_continuous_partitions`、`-backup_logical_digest`），先从启动脚本或 `config_file` 中移除，换回 `rc08.3` 二进制并启动。
- 不要用旧备份覆盖仍在使用的共享元库；`rc08.3` 反序列化 progress 时会忽略本版新增的可选字段。回退后 `/job_lags` 返回 404，平台在下一轮采集即自动回退到 `/get_lag`（后续按约 10 分钟周期重新探测 `/job_lags`）。
