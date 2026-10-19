<<<<<<< HEAD
# tidbx-ultra BR/Lightning 当前未纳入 CI 的 Case

## 范围

`supported_cases.tsv` 是当前 tidbx-ultra BR/Lightning CI baseline 的执行列表。
本文记录当前代码里存在 `run.sh`，但暂未纳入 `supported_cases.tsv` 的 case 及原因。

这些 case 没有进入 baseline 不等于永久不支持。部分 case 是 tidbx-ultra 当前行为差异，
部分是 playground 拓扑暂时不满足，部分是原测试脚本假设了经典 TiDB/TiKV/TLS/日志形态，
还有少数 case 目前只确认未纳入，失败点需要后续单独复测。

当前统计：

| suite | 当前已纳入 | 当前总数 | 当前未纳入 |
| --- | ---: | ---: | ---: |
| BR | 50 | 80 | 30 |
| Lightning | 89 | 106 | 17 |
| Total | 139 | 186 | 47 |

## 当前已支持功能速览

这里的“已支持”指相关 case 已纳入当前 tidbx-ultra BR/Lightning CI baseline，
并在现有 playground 拓扑下验证通过。它不覆盖本文后面列出的 unsupported 场景，
也不代表所有参数组合都已验证。

### BR 已支持的主要能力

- 基础备份恢复：
  已覆盖 full backup/restore、库级恢复、单表恢复、空库备份、按库表过滤、range restore。
  代表 case：`br_full`, `br_db*`, `br_single_table`, `br_backup_empty`, `br_table_filter`, `br_range`。

- 增量备份恢复：
  已覆盖增量数据、增量 DDL、只含 DDL 的增量、同表增量、恢复后继续写入等路径。
  代表 case：`br_incremental*`, `br_insert_after_restore`, `br_history`。

- 常见表结构和 SQL 特性：
  已覆盖 auto ID、auto random、clustered index、普通/分区索引、分区表、外键、MV index、TTL、view/sequence、GBK 字符集、大小写敏感等。
  代表 case：`br_autoid`, `br_autorandom`, `br_clustered_index`, `br_full_ddl`, `br_full_index`, `br_partition_add_index`, `br_table_partition`, `br_foreign_key`, `br_mv_index`, `br_ttl`, `br_views_and_sequences`, `br_charset_gbk`, `br_case_sensitive`。

- 校验和恢复控制：
  已覆盖 checksum、跳过 checksum、重复表检查、新 collation 检查、stats、physical restore、GC safepoint、replica read 等。
  代表 case：`br_check_dup_table`, `br_check_new_collocation_enable`, `br_skip_checksum`, `br_stats`, `br_restore_physical`, `br_z_gc_safepoint`, `br_replica_read`。

- 调度、placement 和存储路径：
  已覆盖 shuffle leader/region、region rule、placement policy、S3、EBS、crypter 加密参数等。
  代表 case：`br_shuffle_leader`, `br_shuffle_region`, `br_region_rule`, `br_tidb_placement_policy`, `br_s3`, `br_ebs`, `br_crypter*`。

### Lightning 已支持的主要能力

- 基础导入和后端路径：
  已覆盖 local backend、restore、incremental import、distributed import、TiDB duplicate data、row ID 相关路径。
  代表 case：`lightning_local_backend`, `lightning_restore`, `lightning_incremental`, `lightning_distributed_import`, `lightning_tidb_duplicate_data`, `lightning_tidb_rowid`。

- 文件格式和数据类型：
  已覆盖 CSV 常见变体、压缩导入、Parquet、ORC、BOM、字符集、各种类型、超宽表、row-format-v2。
  代表 case：`lightning_bom_file`, `lightning_character_sets`, `lightning_import_compress`, `lightning_parquet`, `lightning_orc*`, `lightning_various_types`, `lightning_too_many_columns`, `lightning_row-format-v2`。

- 表结构和 SQL 特性：
  已覆盖 auto column、auto random 默认值、common handle、generated column、partition table、view/view dependency、foreign key、TTL。
  代表 case：`lightning_auto_columns`, `lightning_auto_random_default`, `lightning_common_handle`, `lightning_generated_columns`, `lightning_partitioned-table`, `lightning_partition_incremental`, `lightning_view`, `lightning_view_dependency`, `lightning_foreign_key`, `lightning_ttl`。

- checkpoint 和错误处理的稳定子集：
  已覆盖 checkpoint column/engine/timestamp/parquet/orc、checksum mismatch、partial imported、fail fast、error summary 等路径。
  代表 case：`lightning_checkpoint_columns`, `lightning_checkpoint_engines`, `lightning_checkpoint_parquet`, `lightning_checkpoint_timestamp`, `lightning_orc_checkpoint`, `lightning_checksum_mismatch`, `lightning_check_partial_imported`, `lightning_fail_fast*`, `lightning_error_summary`。

- duplicate detection/resolution 的稳定子集：
  已覆盖 duplicate detection/new、incremental/replace 等 resolution 正常路径；`lightning_duplicate_detection` 和 `lightning_duplicate_resolution_merge` 在当前 Ultra 分支的并发冲突结果与原测试预期不一致，暂列在 unsupported。
  代表 case：`lightning_duplicate_detection_new`, `lightning_duplicate_resolution_incremental`, `lightning_duplicate_resolution_replace_*`。

- 路由、配置和资源控制：
  已覆盖 route/file routing/source linkfile、命令行覆盖、配置校验、磁盘 quota、write batch/limit/timeout、unused config keys、scheduler key range。
  代表 case：`lightning_routes*`, `lightning_file_routing`, `lightning_source_linkfile`, `lightning_cmdline_override`, `lightning_config_*`, `lightning_disk_quota`, `lightning_write_*`, `lightning_unused_config_keys`, `lightning_disable_scheduler_by_key_range`。

## 功能支持边界速览

下面是从当前未纳入 case 归纳出的主要边界，方便先判断“哪些 BR/Lightning 功能现在不能承诺支持 tidbx-ultra 集群”。逐 case 的原始原因仍以本文后面的明细为准。

### 当前不建议承诺支持的功能

- BR PITR / log backup / checkpoint：
  多个 PITR 或 log backup 场景观察到 checkpoint 不推进、超时，相关恢复和 filter/failpoint 场景当前不能作为支持能力承诺。
  相关 case：`br_blocklist`, `br_parallel_restore`, `br_pitr*`, `br_restore_checkpoint`, `br_restore_log_task_enable`。

- BR RawKV / TxnKV：
  RawKV helper 会 panic，TxnKV 路径命中 storage V2 key mode 不匹配，当前不能确认 RawKV/TxnKV 备份恢复兼容 tidbx-ultra。
  相关 case：`br_rawkv`, `br_txn`。

- BR 系统表和 full cluster restore 边界：
  系统表 restore/filter、临时系统表 checksum、full cluster restore 数据边界仍有差异或稳定失败。
  相关 case：`br_systables`, `br_split_region_fail`, `br_full_cluster_restore`。

- BR 元数据和配置边界：
  incompatible config、placement attributes、backupmeta/move backup/debug meta 等元数据恢复边界尚未稳定确认。
  相关 case：`br_incompatible_tidb_config`, `br_merge_option_attributes`, `br_move_backup`, `br_other`。

- Lightning auto ID / auto-random：
  local backend 部分路径在 post-process auto ID rebase 或 auto-random 读取阶段失败。
  相关 case：`lightning_checkpoint`, `lightning_csv`, `lightning_max_random`。

- Lightning duplicate resolution：
  duplicate resolution 相关场景实际错误和原测试预期不一致，当前不能按原错误语义承诺兼容。
  相关 case：`lightning_duplicate_resolution_error*`。

- Lightning GC 元数据假设：
  部分 case 依赖 `mysql.tidb.tikv_gc_life_time`，当前 tidbx-ultra 环境不满足该系统表记录假设。
  相关 case：`lightning_add_index`, `lightning_concurrent-restore`。

### 当前主要受 playground 或 CI 拓扑限制

- TiFlash / S3 / disaggregated 拓扑：
  当前 baseline playground 不提供完整 TiFlash + S3/disaggregated 环境，TiFlash 相关 BR/Lightning case 暂不能覆盖。
  相关 case：`br_tiflash`, `br_tiflash_conflict`, `lightning_tiflash`。

- 对象存储、TLS、KMS、外部服务：
  GCS、S3、KES/TDE、TLS cert reload 等依赖外部服务或 TLS 组合，当前 CI harness 尚未稳定。
  相关 case：`br_gcs`, `br_restore_TDE_enable`, `lightning_s3`, `lightning_reload_cert`。

- 多 PD / 独立 TiKV 故障注入：
  当前 tidbx-ultra playground 不覆盖多 PD leader switch，也不能按原 case 方式单独制造 TiKV outage。
  相关 case：`lightning_pd_leader_switch`, `br_tikv_outage*`。

### 当前更像测试方法或稳定性问题

- 原 case 假设经典集群地址、TLS 或固定端口：
  测试 helper 或脚本需要 ultra 专用适配；这类失败不能直接等同于产品功能不支持。
  相关 case：`br_key_locked`。

- 原因还不够明确，需要单独复测：
  已知未进入 baseline，但还需要继续区分是产品差异、测试适配问题还是环境问题。
  相关 case：`br_encryption`。

## BR 未纳入 Case

- `br_blocklist`
  当前未纳入原因：涉及 PITR/log backup 路径，当前观察到 checkpoint 不推进或超时。
  后续处理建议：等 PITR/log backup checkpoint 行为修复后复测。

- `br_encryption`
  当前未纳入原因：目前没有完整归因，可能涉及加密参数、TLS 或当前 wrapper/topology 适配问题。
  后续处理建议：单独复测，先确认失败发生在测试适配还是 BR 加密能力本身。

- `br_full_cluster_restore`
  当前未纳入原因：修掉脚本管道 SIGPIPE 后，真实失败为 full/incremental restore 后数据行数和预期不一致，例如 `db2.t1` 期望 3 行、实际 5 行。
  后续处理建议：继续定位 full cluster restore 的数据边界差异，确认是产品行为还是测试预期需要调整。

- `br_gcs`
  当前未纳入原因：依赖 `fake-gcs-server`、旧 `brv4.0.8` 和 TLS 路径，当前外部工具与 wrapper 组合不稳定。
  后续处理建议：先稳定 GCS 外部服务和旧 BR 工具调用，再复测。

- `br_incompatible_tidb_config`
  当前未纳入原因：restore incompatible TiDB config 的边界行为和原测试预期不同。
  后续处理建议：对齐 tidbx-ultra 上该配置边界的预期，再决定修产品还是修测试。

- `br_key_locked`
  当前未纳入原因：原 case 的 `locker` helper 依赖 TLS 证书和固定 `https://<host>:10080/schema/...`，不适配当前 tidbx-ultra 非 TLS、端口 offset 的 playground；为避免改变原 BR 测试语义，暂不修改原 case。近期传统集群复测中该场景还进入 `incomplete-ranges=1` 长时间重试，稳定性也需要单独确认。
  后续处理建议：后续如果要覆盖锁冲突备份场景，建议新增 tidbx-ultra 专用 helper/wrapper 或独立 case，先确认锁写入、BR backup 重试退出和恢复校验都稳定后再加入 baseline。

- `br_merge_option_attributes`
  当前未纳入原因：测试要求 `ALTER TABLE ... ATTRIBUTES='merge_option=allow'` 在备份恢复后同步到 `information_schema.attributes` 和 PD placement rule；当前 baseline 尚未覆盖该元数据恢复边界。
  后续处理建议：单独复测，确认 attributes/placement rule 在 tidbx-ultra 上的恢复行为。

- `br_move_backup`
  当前未纳入原因：涉及 backupmeta/move backup 元数据处理，当前行为和原测试预期不同。
  后续处理建议：继续定位 backupmeta 迁移语义，再决定是否适配测试。

- `br_other`
  当前未纳入原因：涉及 debug backupmeta validate 等元数据边界，当前未稳定通过。
  后续处理建议：拆分子场景定位失败点，能稳定通过的子路径再考虑纳入。

- `br_parallel_restore`
  当前未纳入原因：同时启动多种 restore，并混合 PITR/log backup、restore registry、failpoint 和并发冲突检测；当前受 PITR checkpoint 不推进及并发恢复边界影响。
  后续处理建议：等 PITR/log backup 基础路径稳定后，再单独验证并发 restore 语义。

- `br_pitr`
  当前未纳入原因：PITR/log backup checkpoint 不推进或超时。
  后续处理建议：等 PITR/log backup 修复后复测。

- `br_pitr_duplicate_database`
  当前未纳入原因：依赖 PITR restore、restore registry、failpoint 和重复 database 恢复冲突检测；当前基础 PITR/log backup 路径尚不稳定。
  后续处理建议：先修复 PITR checkpoint，再复测重复 database 恢复语义。

- `br_pitr_failpoint`
  当前未纳入原因：依赖 PITR failpoint 路径，当前仍受 log backup/checkpoint 不推进影响。
  后续处理建议：等 PITR/log backup 修复后复测。

- `br_pitr_gc_safepoint`
  当前未纳入原因：log backup 任务状态可进入 `NORMAL`，但 checkpoint 长时间停在 `start_ts`。
  后续处理建议：定位 checkpoint 不推进原因后复测。

- `br_pitr_log_restore_backup_compatibility`
  当前未纳入原因：PITR restore 前 checkpoint 不推进，无法进入后续兼容性验证。
  后续处理建议：等 PITR/log backup checkpoint 修复后复测。

- `br_pitr_long_running_schema_loading`
  当前未纳入原因：PITR/schema loading 路径仍受 log backup checkpoint 不推进影响。
  后续处理建议：等 PITR 基础路径稳定后复测。

- `br_pitr_online_table_filter`
  当前未纳入原因：online table filter 的 PITR 路径 checkpoint 不推进。
  后续处理建议：等 PITR 基础路径稳定后复测。

- `br_pitr_table_filter`
  当前未纳入原因：table filter 的 PITR 路径 checkpoint 不推进。
  后续处理建议：等 PITR 基础路径稳定后复测。

- `br_rawkv`
  当前未纳入原因：去掉 TLS 参数后仍在 rawkv checksum helper 中 panic，可能和 storage V2 或 API key mode 适配有关。
  后续处理建议：继续定位 rawkv helper 与 tidbx-ultra storage V2 的兼容性。

- `br_restore_TDE_enable`
  当前未纳入原因：依赖 MinIO KES/TLS setup，当前非 TLS harness 下外部服务组合不稳定。
  后续处理建议：先稳定 KES/TLS/MinIO 环境，再复测。

- `br_restore_checkpoint`
  当前未纳入原因：restore checkpoint/PITR 相关路径 checkpoint 不推进。
  后续处理建议：等 checkpoint 相关路径修复后复测。

- `br_restore_log_task_enable`
  当前未纳入原因：依赖 log restore task 和 external helper，当前工具链与 log backup 路径未稳定。
  后续处理建议：等 log restore task 相关工具和基础 log backup 路径稳定后复测。

- `br_split_region_fail`
  当前未纳入原因：split-region failpoint 触发的 not-leader/server-busy retry 日志可以出现，但在 tidbx-ultra 上 restore 会稳定失败于 `__TiDB_BR_Temporary_mysql.user` 系统表 checksum，表现为 `expected total kvs=2, actual=1`。单独复跑原始 case 3 次均失败；临时加 `--fast-load-sys-tables=false` 也不能稳定通过。
  后续处理建议：暂不纳入 baseline。后续如果要覆盖 split-region retry，建议新增 tidbx-ultra 专用变体，只备份和恢复测试库，避免把 `mysql` 系统表带入该 failpoint 场景；同时需要单独定位系统表 restore/checksum 兼容性。

- `br_systables`
  当前未纳入原因：系统库表 restore/filter 边界行为和原测试预期不同。
  后续处理建议：对齐 tidbx-ultra 上系统表恢复的支持范围后复测。

- `br_tiflash`
  当前未纳入原因：TiFlash binary 可启动，但 restore 后等待 TiFlash replica ready 一直 `AVAILABLE=0, PROGRESS=0` 到超时；当前需要更完整的 TiFlash/S3/disaggregated 拓扑。
  后续处理建议：等 CI playground 支持对应 TiFlash/S3 拓扑后复测。

- `br_tiflash_conflict`
  当前未纳入原因：依赖 TiFlash conflict 场景，当前 TiFlash 拓扑未满足。
  后续处理建议：等 TiFlash/S3 拓扑补齐后复测。

- `br_tikv_outage`
  当前未纳入原因：原 case 依赖独立 TiKV 进程故障注入；tidbx-ultra playground 里 TiKV 能力由 tidbx-server 内嵌，不能按原方式单独制造 TiKV outage。
  后续处理建议：如需覆盖该风险，需要设计 tidbx-ultra 专用故障注入方式。

- `br_tikv_outage2`
  当前未纳入原因：同样依赖独立 TiKV 进程故障注入，当前 playground 拓扑不支持。
  后续处理建议：如需覆盖该风险，需要设计 tidbx-ultra 专用故障注入方式。

- `br_tikv_outage3`
  当前未纳入原因：同样依赖独立 TiKV 进程故障注入，当前 playground 拓扑不支持。
  后续处理建议：如需覆盖该风险，需要设计 tidbx-ultra 专用故障注入方式。

- `br_txn`
  当前未纳入原因：去掉 TLS 参数后失败为 `Key mode mismatched with the request mode ... storage: V2`，txnkv helper/test path 与 tidbx-ultra storage V2 不兼容。
  后续处理建议：定位 txnkv helper 的 key mode 适配后复测。

## Lightning 未纳入 Case

- `lightning_duplicate_detection`
  当前未纳入原因：并发 local backend 导入完成后，`conflict_error_v4` 缺少原测试预期的部分冲突行，`verify_detected_rows ta` 失败。
  后续处理建议：对齐 tidbx-ultra 并发 duplicate detection 的冲突记录语义后复测。

- `lightning_duplicate_resolution_merge`
  当前未纳入原因：并发导入完成后 `lightning_task_info.conflict_error_v4` 实际为 0，原测试期望 4，case 失败。
  后续处理建议：对齐 tidbx-ultra duplicate resolution merge 的冲突分类语义后复测。

- `lightning_multi_valued_index`
  当前未纳入原因：local backend 导入完成后，`ADMIN CHECK TABLE` 在 tidbx-ultra playground 上稳定报 `PD server timeout`；当前 case 需要的校验路径在该拓扑下不稳定。
  后续处理建议：定位该校验路径的 PD 超时原因，或为 Ultra 增加等价的稳定校验后复测。

- `lightning_add_index`
  当前未纳入原因：依赖 `mysql.tidb.tikv_gc_life_time` 记录，当前 tidbx-ultra 环境里没有该行。
  后续处理建议：确认 GC lifetime 元数据在 tidbx-ultra 上的预期，再修测试或产品行为。

- `lightning_checkpoint`
  当前未纳入原因：local backend post-process auto ID rebase 阶段命中 `autoid service leader not found`。
  后续处理建议：修复或适配 autoid service/keyspace 路径后复测。

- `lightning_checkpoint_chunks`
  当前未纳入原因：数据和 checksum 校验通过，但期望的 checkpoint backup 文件 `cpch.pb.1234567890.bak` 没有生成。
  后续处理建议：确认 checkpoint backup 文件生成语义是否变化，再调整测试或修复实现。

- `lightning_concurrent-restore`
  当前未纳入原因：依赖 `mysql.tidb.tikv_gc_life_time`，当前 tidbx-ultra 环境不满足该系统表记录假设。
  后续处理建议：对齐 GC lifetime 元数据后复测。

- `lightning_csv`
  当前未纳入原因：local backend 导入后在 auto ID allocator rebase 阶段命中 `autoid service leader not found`。
  后续处理建议：修复或适配 autoid service/keyspace 路径后复测。

- `lightning_duplicate_resolution_error`
  当前未纳入原因：原测试期望 duplicate conflict error，实际返回 invalid key 或 checksum mismatch。
  后续处理建议：对齐 tidbx-ultra 上 duplicate resolution 的错误语义后复测。

- `lightning_duplicate_resolution_error_pk_multiple_files`
  当前未纳入原因：同 duplicate resolution error 路径，实际错误和原测试期望不一致。
  后续处理建议：对齐错误语义后复测。

- `lightning_duplicate_resolution_error_uk_multiple_files`
  当前未纳入原因：同 duplicate resolution error 路径，实际错误和原测试期望不一致。
  后续处理建议：对齐错误语义后复测。

- `lightning_duplicate_resolution_error_uk_multiple_files_multicol_index`
  当前未纳入原因：同 duplicate resolution error 路径，实际错误和原测试期望不一致。
  后续处理建议：对齐错误语义后复测。

- `lightning_max_random`
  当前未纳入原因：导入和行数校验通过，但后续 insert 命中 `ERROR 8059 Failed to read auto-random value from storage engine`。
  后续处理建议：定位 auto-random 从存储引擎读取失败的原因后复测。

- `lightning_pd_leader_switch`
  当前未纳入原因：依赖多 PD、TLS、进程重启和 leader switch；当前 tidbx-ultra playground 拓扑不支持。
  后续处理建议：等 playground 支持多 PD/TLS 或设计专用覆盖方式后复测。

- `lightning_reload_cert`
  当前未纳入原因：依赖 TLS cert reload；当前 baseline 使用非 TLS playground。
  后续处理建议：等 TLS playground/harness 支持后复测。

- `lightning_s3`
  当前未纳入原因：依赖 MinIO/S3 复杂路径和外部服务清理，当前 harness 尚未稳定。
  后续处理建议：先稳定 S3/MinIO 环境，再复测。

- `lightning_tiflash`
  当前未纳入原因：启动真实 TiFlash 后，强制 TiFlash 读失败：`storage disaggregated mode must with S3`；当前需要对象存储/S3 拓扑。
  后续处理建议：等 TiFlash/S3/disaggregated 拓扑补齐后复测。

## 更新规则

- 如果某个 case 后续修复或确认可稳定通过，从本文移除，并加入 `supported_cases.tsv`。
- 如果失败原因是测试方法不适配，先修测试或 wrapper，再复测稳定后加入 baseline。
- 如果失败原因是 playground 拓扑缺失，例如 TiFlash/S3、多 PD、TLS 或独立 TiKV outage，等 CI 拓扑支持后再复测。
- 如果当前只写了“尚未确认”或“需要单独复测”，后续定位到明确原因后应及时补充本文，避免 unsupported 清单失去可追踪性。
||||||| 642f201ad6
=======
# tidbx-ultra BR/Lightning/Dumpling 当前未纳入 CI 的 Case

## 范围

`supported_cases.tsv` 是当前 tidbx-ultra BR/Lightning CI baseline 的执行列表。
`dumpling_supported_cases.tsv` 是当前 tidbx-ultra Dumpling CI baseline 的执行列表。
本文记录当前代码里存在 `run.sh`，但暂未纳入 `supported_cases.tsv` 的 case 及原因。

这些 case 没有进入 baseline 不等于永久不支持。部分 case 是 tidbx-ultra 当前行为差异，
部分是 playground 拓扑暂时不满足，部分是原测试脚本假设了经典 TiDB/TiKV/TLS/日志形态，
还有少数 case 目前只确认未纳入，失败点需要后续单独复测。

当前统计：

| suite | 当前已纳入 | 当前总数 | 当前未纳入 |
| --- | ---: | ---: | ---: |
| BR | 50 | 80 | 30 |
| Lightning | 92 | 106 | 14 |
| Total | 139 | 186 | 47 |

Dumpling baseline 目前只纳入 13 个纯功能 case，并按独立的 4 组 CI 执行。它不计入上表的
BR/Lightning 统计。

## 当前已支持功能速览

这里的“已支持”指相关 case 已纳入当前 tidbx-ultra BR/Lightning CI baseline，
并在现有 playground 拓扑下验证通过。它不覆盖本文后面列出的 unsupported 场景，
也不代表所有参数组合都已验证。

### BR 已支持的主要能力

- 基础备份恢复：
  已覆盖 full backup/restore、库级恢复、单表恢复、空库备份、按库表过滤、range restore。
  代表 case：`br_full`, `br_db*`, `br_single_table`, `br_backup_empty`, `br_table_filter`, `br_range`。

- 增量备份恢复：
  已覆盖增量数据、增量 DDL、只含 DDL 的增量、同表增量、恢复后继续写入等路径。
  代表 case：`br_incremental*`, `br_insert_after_restore`, `br_history`。

- 常见表结构和 SQL 特性：
  已覆盖 auto ID、auto random、clustered index、普通/分区索引、分区表、外键、MV index、TTL、view/sequence、GBK 字符集、大小写敏感等。
  代表 case：`br_autoid`, `br_autorandom`, `br_clustered_index`, `br_full_ddl`, `br_full_index`, `br_partition_add_index`, `br_table_partition`, `br_foreign_key`, `br_mv_index`, `br_ttl`, `br_views_and_sequences`, `br_charset_gbk`, `br_case_sensitive`。

- 校验和恢复控制：
  已覆盖 checksum、跳过 checksum、重复表检查、新 collation 检查、stats、physical restore、GC safepoint、replica read 等。
  代表 case：`br_check_dup_table`, `br_check_new_collocation_enable`, `br_skip_checksum`, `br_stats`, `br_restore_physical`, `br_z_gc_safepoint`, `br_replica_read`。

- 调度、placement 和存储路径：
  已覆盖 shuffle leader/region、region rule、placement policy、S3、EBS、crypter 加密参数等。
  代表 case：`br_shuffle_leader`, `br_shuffle_region`, `br_region_rule`, `br_tidb_placement_policy`, `br_s3`, `br_ebs`, `br_crypter*`。

### Lightning 已支持的主要能力

- 基础导入和后端路径：
  已覆盖 local backend、restore、incremental import、distributed import、TiDB duplicate data、row ID 相关路径。
  代表 case：`lightning_local_backend`, `lightning_restore`, `lightning_incremental`, `lightning_distributed_import`, `lightning_tidb_duplicate_data`, `lightning_tidb_rowid`。

- 文件格式和数据类型：
  已覆盖 CSV 常见变体、压缩导入、Parquet、ORC、BOM、字符集、各种类型、超宽表、row-format-v2。
  代表 case：`lightning_bom_file`, `lightning_character_sets`, `lightning_import_compress`, `lightning_parquet`, `lightning_orc*`, `lightning_various_types`, `lightning_too_many_columns`, `lightning_row-format-v2`。

- 表结构和 SQL 特性：
  已覆盖 auto column、auto random 默认值、common handle、generated column、partition table、view/view dependency、foreign key、TTL。
  代表 case：`lightning_auto_columns`, `lightning_auto_random_default`, `lightning_common_handle`, `lightning_generated_columns`, `lightning_partitioned-table`, `lightning_partition_incremental`, `lightning_view`, `lightning_view_dependency`, `lightning_foreign_key`, `lightning_ttl`。

- checkpoint 和错误处理的稳定子集：
  已覆盖 checkpoint column/engine/timestamp/parquet/orc、checksum mismatch、partial imported、fail fast、error summary 等路径。
  代表 case：`lightning_checkpoint_columns`, `lightning_checkpoint_engines`, `lightning_checkpoint_parquet`, `lightning_checkpoint_timestamp`, `lightning_orc_checkpoint`, `lightning_checksum_mismatch`, `lightning_check_partial_imported`, `lightning_fail_fast*`, `lightning_error_summary`。

- duplicate detection/resolution 的稳定子集：
  已覆盖 duplicate detection/new、incremental/replace 等 resolution 正常路径；`lightning_duplicate_detection` 和 `lightning_duplicate_resolution_merge` 在当前 Ultra 分支的并发冲突结果与原测试预期不一致，暂列在 unsupported。
  代表 case：`lightning_duplicate_detection_new`, `lightning_duplicate_resolution_incremental`, `lightning_duplicate_resolution_replace_*`。

- 路由、配置和资源控制：
  已覆盖 route/file routing/source linkfile、命令行覆盖、配置校验、磁盘 quota、write batch/limit/timeout、unused config keys、scheduler key range。
  代表 case：`lightning_routes*`, `lightning_file_routing`, `lightning_source_linkfile`, `lightning_cmdline_override`, `lightning_config_*`, `lightning_disk_quota`, `lightning_write_*`, `lightning_unused_config_keys`, `lightning_disable_scheduler_by_key_range`。

## 功能支持边界速览

下面是从当前未纳入 case 归纳出的主要边界，方便先判断“哪些 BR/Lightning 功能现在不能承诺支持 tidbx-ultra 集群”。逐 case 的原始原因仍以本文后面的明细为准。

### 当前不建议承诺支持的功能

- BR PITR / log backup / checkpoint：
  多个 PITR 或 log backup 场景观察到 checkpoint 不推进、超时，相关恢复和 filter/failpoint 场景当前不能作为支持能力承诺。
  相关 case：`br_blocklist`, `br_parallel_restore`, `br_pitr*`, `br_restore_checkpoint`, `br_restore_log_task_enable`。

- BR RawKV / TxnKV：
  RawKV helper 会 panic，TxnKV 路径命中 storage V2 key mode 不匹配，当前不能确认 RawKV/TxnKV 备份恢复兼容 tidbx-ultra。
  相关 case：`br_rawkv`, `br_txn`。

- BR 系统表和 full cluster restore 边界：
  系统表 restore/filter、临时系统表 checksum、full cluster restore 数据边界仍有差异或稳定失败。
  相关 case：`br_systables`, `br_split_region_fail`, `br_full_cluster_restore`。

- BR 元数据和配置边界：
  incompatible config、placement attributes、backupmeta/move backup/debug meta 等元数据恢复边界尚未稳定确认。
  相关 case：`br_incompatible_tidb_config`, `br_merge_option_attributes`, `br_move_backup`, `br_other`。

- Lightning auto ID / auto-random：
  local backend 部分路径在 post-process auto ID rebase 或 auto-random 读取阶段失败。
  相关 case：`lightning_checkpoint`, `lightning_csv`, `lightning_max_random`。

- Lightning duplicate resolution：
  duplicate resolution 相关场景实际错误和原测试预期不一致，当前不能按原错误语义承诺兼容。
  相关 case：`lightning_duplicate_resolution_error*`。

- Lightning GC 元数据假设：
  部分 case 依赖 `mysql.tidb.tikv_gc_life_time`，当前 tidbx-ultra 环境不满足该系统表记录假设。
  相关 case：`lightning_add_index`, `lightning_concurrent-restore`。

### 当前主要受 playground 或 CI 拓扑限制

- TiFlash / S3 / disaggregated 拓扑：
  当前 baseline playground 不提供完整 TiFlash + S3/disaggregated 环境，TiFlash 相关 BR/Lightning case 暂不能覆盖。
  相关 case：`br_tiflash`, `br_tiflash_conflict`, `lightning_tiflash`。

- 对象存储、TLS、KMS、外部服务：
  GCS、S3、KES/TDE、TLS cert reload 等依赖外部服务或 TLS 组合，当前 CI harness 尚未稳定。
  相关 case：`br_gcs`, `br_restore_TDE_enable`, `lightning_s3`, `lightning_reload_cert`。

- 多 PD / 独立 TiKV 故障注入：
  当前 tidbx-ultra playground 不覆盖多 PD leader switch，也不能按原 case 方式单独制造 TiKV outage。
  相关 case：`lightning_pd_leader_switch`, `br_tikv_outage*`。

### 当前更像测试方法或稳定性问题

- 原 case 假设经典集群地址、TLS 或固定端口：
  测试 helper 或脚本需要 ultra 专用适配；这类失败不能直接等同于产品功能不支持。
  相关 case：`br_key_locked`。

- 原因还不够明确，需要单独复测：
  已知未进入 baseline，但还需要继续区分是产品差异、测试适配问题还是环境问题。
  相关 case：`br_encryption`。

## Dumpling v1 Baseline 与未纳入范围

Dumpling ultra baseline 当前覆盖 source ultra dump、target ultra Lightning import、以及
sync-diff 校验的功能性路径。已纳入 case：

- `empty_database`, `file_size`, `null_unique_index`, `quote`, `naughty_strings`
- `sequences`, `placement_policy`,
  `all_generate_column`, `ignore_generate_column`
- `rows`, `e2e`, `e2e_foreign_key`, `e2e_csv`

以下 Dumpling case 暂不纳入 v1 baseline：

- `basic`
  当前未纳入原因：release-pk-9.1 版本包含负向、failpoint 或混合路径，不适合作为首批纯功能 baseline。
- `chaos`, `conn_timeout`, `consistency`
  当前未纳入原因：属于故障、超时或鲁棒性路径，不符合本 CI v1 的功能性范围。
- `external_storage`, `s3`
  当前未纳入原因：依赖外部存储服务或对象存储环境，当前 ultra Dumpling harness 不覆盖。
- `tls`
  当前未纳入原因：依赖 TLS 组合，当前 baseline 使用非 TLS ultra playground。
- `views`
  当前未纳入原因：当前 tidbx-ultra/TiDB snapshot dump 路径在 Dumpling 枚举 view 字段时会执行 `SHOW COLUMNS FROM views.v`，触发 server 侧 view plan rebuild/MDL 路径的 `[planner:1356]`，内部错误为 `[schema:1050] Table 't' already exists`。上游默认 case 跑 MySQL 不触发该 TiDB 行为，待 server 侧兼容性修复后复测恢复。
- `specified_table_view`
  当前未纳入原因：该 case 同样在 Dumpling 枚举指定 View 的字段时执行 `SHOW COLUMNS FROM specified_table_view.v`，当前 tidbx-ultra/TiDB 返回 `[planner:1356]`。这是与 `views` case 相同的 View plan rebuild/MDL 兼容性问题，待 server 侧修复后复测恢复。
- `primary_key`
  当前未纳入原因：原 case 的 `pk_case_3` 依赖 MySQL `geometry` 列和
  `ST_GeomFromText`，当前 tidbx-ultra/TiDB SQL 路径不支持该列类型建表。
- `non_exist_tables`, `no_table_and_db_name`
  当前未纳入原因：偏负向参数/错误语义验证，不纳入首批兼容性功能 baseline。
- `rows_extreme_int`
  当前未纳入原因：偏边界压力/极值路径，待基础 rows/e2e 功能路径稳定后再评估。
- `partition_table` 和 Parquet 相关 e2e 扩展
  当前未纳入原因：属于 master-only 内容或 release-pk-9.1 未包含的测试变体，不在本分支 v1 范围。

## BR 未纳入 Case

- `br_blocklist`
  当前未纳入原因：涉及 PITR/log backup 路径，当前观察到 checkpoint 不推进或超时。
  后续处理建议：等 PITR/log backup checkpoint 行为修复后复测。

- `br_encryption`
  当前未纳入原因：目前没有完整归因，可能涉及加密参数、TLS 或当前 wrapper/topology 适配问题。
  后续处理建议：单独复测，先确认失败发生在测试适配还是 BR 加密能力本身。

- `br_full_cluster_restore`
  当前未纳入原因：修掉脚本管道 SIGPIPE 后，真实失败为 full/incremental restore 后数据行数和预期不一致，例如 `db2.t1` 期望 3 行、实际 5 行。
  后续处理建议：继续定位 full cluster restore 的数据边界差异，确认是产品行为还是测试预期需要调整。

- `br_gcs`
  当前未纳入原因：依赖 `fake-gcs-server`、旧 `brv4.0.8` 和 TLS 路径，当前外部工具与 wrapper 组合不稳定。
  后续处理建议：先稳定 GCS 外部服务和旧 BR 工具调用，再复测。

- `br_incompatible_tidb_config`
  当前未纳入原因：restore incompatible TiDB config 的边界行为和原测试预期不同。
  后续处理建议：对齐 tidbx-ultra 上该配置边界的预期，再决定修产品还是修测试。

- `br_key_locked`
  当前未纳入原因：原 case 的 `locker` helper 依赖 TLS 证书和固定 `https://<host>:10080/schema/...`，不适配当前 tidbx-ultra 非 TLS、端口 offset 的 playground；为避免改变原 BR 测试语义，暂不修改原 case。近期传统集群复测中该场景还进入 `incomplete-ranges=1` 长时间重试，稳定性也需要单独确认。
  后续处理建议：后续如果要覆盖锁冲突备份场景，建议新增 tidbx-ultra 专用 helper/wrapper 或独立 case，先确认锁写入、BR backup 重试退出和恢复校验都稳定后再加入 baseline。

- `br_merge_option_attributes`
  当前未纳入原因：测试要求 `ALTER TABLE ... ATTRIBUTES='merge_option=allow'` 在备份恢复后同步到 `information_schema.attributes` 和 PD placement rule；当前 baseline 尚未覆盖该元数据恢复边界。
  后续处理建议：单独复测，确认 attributes/placement rule 在 tidbx-ultra 上的恢复行为。

- `br_move_backup`
  当前未纳入原因：涉及 backupmeta/move backup 元数据处理，当前行为和原测试预期不同。
  后续处理建议：继续定位 backupmeta 迁移语义，再决定是否适配测试。

- `br_other`
  当前未纳入原因：涉及 debug backupmeta validate 等元数据边界，当前未稳定通过。
  后续处理建议：拆分子场景定位失败点，能稳定通过的子路径再考虑纳入。

- `br_parallel_restore`
  当前未纳入原因：同时启动多种 restore，并混合 PITR/log backup、restore registry、failpoint 和并发冲突检测；当前受 PITR checkpoint 不推进及并发恢复边界影响。
  后续处理建议：等 PITR/log backup 基础路径稳定后，再单独验证并发 restore 语义。

- `br_pitr`
  当前未纳入原因：PITR/log backup checkpoint 不推进或超时。
  后续处理建议：等 PITR/log backup 修复后复测。

- `br_pitr_duplicate_database`
  当前未纳入原因：依赖 PITR restore、restore registry、failpoint 和重复 database 恢复冲突检测；当前基础 PITR/log backup 路径尚不稳定。
  后续处理建议：先修复 PITR checkpoint，再复测重复 database 恢复语义。

- `br_pitr_failpoint`
  当前未纳入原因：依赖 PITR failpoint 路径，当前仍受 log backup/checkpoint 不推进影响。
  后续处理建议：等 PITR/log backup 修复后复测。

- `br_pitr_gc_safepoint`
  当前未纳入原因：log backup 任务状态可进入 `NORMAL`，但 checkpoint 长时间停在 `start_ts`。
  后续处理建议：定位 checkpoint 不推进原因后复测。

- `br_pitr_log_restore_backup_compatibility`
  当前未纳入原因：PITR restore 前 checkpoint 不推进，无法进入后续兼容性验证。
  后续处理建议：等 PITR/log backup checkpoint 修复后复测。

- `br_pitr_long_running_schema_loading`
  当前未纳入原因：PITR/schema loading 路径仍受 log backup checkpoint 不推进影响。
  后续处理建议：等 PITR 基础路径稳定后复测。

- `br_pitr_online_table_filter`
  当前未纳入原因：online table filter 的 PITR 路径 checkpoint 不推进。
  后续处理建议：等 PITR 基础路径稳定后复测。

- `br_pitr_table_filter`
  当前未纳入原因：table filter 的 PITR 路径 checkpoint 不推进。
  后续处理建议：等 PITR 基础路径稳定后复测。

- `br_rawkv`
  当前未纳入原因：去掉 TLS 参数后仍在 rawkv checksum helper 中 panic，可能和 storage V2 或 API key mode 适配有关。
  后续处理建议：继续定位 rawkv helper 与 tidbx-ultra storage V2 的兼容性。

- `br_restore_TDE_enable`
  当前未纳入原因：依赖 MinIO KES/TLS setup，当前非 TLS harness 下外部服务组合不稳定。
  后续处理建议：先稳定 KES/TLS/MinIO 环境，再复测。

- `br_restore_checkpoint`
  当前未纳入原因：restore checkpoint/PITR 相关路径 checkpoint 不推进。
  后续处理建议：等 checkpoint 相关路径修复后复测。

- `br_restore_log_task_enable`
  当前未纳入原因：依赖 log restore task 和 external helper，当前工具链与 log backup 路径未稳定。
  后续处理建议：等 log restore task 相关工具和基础 log backup 路径稳定后复测。

- `br_split_region_fail`
  当前未纳入原因：split-region failpoint 触发的 not-leader/server-busy retry 日志可以出现，但在 tidbx-ultra 上 restore 会稳定失败于 `__TiDB_BR_Temporary_mysql.user` 系统表 checksum，表现为 `expected total kvs=2, actual=1`。单独复跑原始 case 3 次均失败；临时加 `--fast-load-sys-tables=false` 也不能稳定通过。
  后续处理建议：暂不纳入 baseline。后续如果要覆盖 split-region retry，建议新增 tidbx-ultra 专用变体，只备份和恢复测试库，避免把 `mysql` 系统表带入该 failpoint 场景；同时需要单独定位系统表 restore/checksum 兼容性。

- `br_systables`
  当前未纳入原因：系统库表 restore/filter 边界行为和原测试预期不同。
  后续处理建议：对齐 tidbx-ultra 上系统表恢复的支持范围后复测。

- `br_tiflash`
  当前未纳入原因：TiFlash binary 可启动，但 restore 后等待 TiFlash replica ready 一直 `AVAILABLE=0, PROGRESS=0` 到超时；当前需要更完整的 TiFlash/S3/disaggregated 拓扑。
  后续处理建议：等 CI playground 支持对应 TiFlash/S3 拓扑后复测。

- `br_tiflash_conflict`
  当前未纳入原因：依赖 TiFlash conflict 场景，当前 TiFlash 拓扑未满足。
  后续处理建议：等 TiFlash/S3 拓扑补齐后复测。

- `br_tikv_outage`
  当前未纳入原因：原 case 依赖独立 TiKV 进程故障注入；tidbx-ultra playground 里 TiKV 能力由 tidbx-server 内嵌，不能按原方式单独制造 TiKV outage。
  后续处理建议：如需覆盖该风险，需要设计 tidbx-ultra 专用故障注入方式。

- `br_tikv_outage2`
  当前未纳入原因：同样依赖独立 TiKV 进程故障注入，当前 playground 拓扑不支持。
  后续处理建议：如需覆盖该风险，需要设计 tidbx-ultra 专用故障注入方式。

- `br_tikv_outage3`
  当前未纳入原因：同样依赖独立 TiKV 进程故障注入，当前 playground 拓扑不支持。
  后续处理建议：如需覆盖该风险，需要设计 tidbx-ultra 专用故障注入方式。

- `br_txn`
  当前未纳入原因：去掉 TLS 参数后失败为 `Key mode mismatched with the request mode ... storage: V2`，txnkv helper/test path 与 tidbx-ultra storage V2 不兼容。
  后续处理建议：定位 txnkv helper 的 key mode 适配后复测。

## Lightning 未纳入 Case

- `lightning_duplicate_detection`
  当前未纳入原因：并发 local backend 导入完成后，`conflict_error_v4` 缺少原测试预期的部分冲突行，`verify_detected_rows ta` 失败。
  后续处理建议：对齐 tidbx-ultra 并发 duplicate detection 的冲突记录语义后复测。

- `lightning_duplicate_resolution_merge`
  当前未纳入原因：并发导入完成后 `lightning_task_info.conflict_error_v4` 实际为 0，原测试期望 4，case 失败。
  后续处理建议：对齐 tidbx-ultra duplicate resolution merge 的冲突分类语义后复测。

- `lightning_multi_valued_index`
  当前未纳入原因：local backend 导入完成后，`ADMIN CHECK TABLE` 在 tidbx-ultra playground 上稳定报 `PD server timeout`；当前 case 需要的校验路径在该拓扑下不稳定。
  后续处理建议：定位该校验路径的 PD 超时原因，或为 Ultra 增加等价的稳定校验后复测。

- `lightning_add_index`
  当前未纳入原因：依赖 `mysql.tidb.tikv_gc_life_time` 记录，当前 tidbx-ultra 环境里没有该行。
  后续处理建议：确认 GC lifetime 元数据在 tidbx-ultra 上的预期，再修测试或产品行为。

- `lightning_checkpoint`
  当前未纳入原因：local backend post-process auto ID rebase 阶段命中 `autoid service leader not found`。
  后续处理建议：修复或适配 autoid service/keyspace 路径后复测。

- `lightning_checkpoint_chunks`
  当前未纳入原因：数据和 checksum 校验通过，但期望的 checkpoint backup 文件 `cpch.pb.1234567890.bak` 没有生成。
  后续处理建议：确认 checkpoint backup 文件生成语义是否变化，再调整测试或修复实现。

- `lightning_concurrent-restore`
  当前未纳入原因：依赖 `mysql.tidb.tikv_gc_life_time`，当前 tidbx-ultra 环境不满足该系统表记录假设。
  后续处理建议：对齐 GC lifetime 元数据后复测。

- `lightning_csv`
  当前未纳入原因：local backend 导入后在 auto ID allocator rebase 阶段命中 `autoid service leader not found`。
  后续处理建议：修复或适配 autoid service/keyspace 路径后复测。

- `lightning_duplicate_resolution_error`
  当前未纳入原因：原测试期望 duplicate conflict error，实际返回 invalid key 或 checksum mismatch。
  后续处理建议：对齐 tidbx-ultra 上 duplicate resolution 的错误语义后复测。

- `lightning_duplicate_resolution_error_pk_multiple_files`
  当前未纳入原因：同 duplicate resolution error 路径，实际错误和原测试期望不一致。
  后续处理建议：对齐错误语义后复测。

- `lightning_duplicate_resolution_error_uk_multiple_files`
  当前未纳入原因：同 duplicate resolution error 路径，实际错误和原测试期望不一致。
  后续处理建议：对齐错误语义后复测。

- `lightning_duplicate_resolution_error_uk_multiple_files_multicol_index`
  当前未纳入原因：同 duplicate resolution error 路径，实际错误和原测试期望不一致。
  后续处理建议：对齐错误语义后复测。

- `lightning_max_random`
  当前未纳入原因：导入和行数校验通过，但后续 insert 命中 `ERROR 8059 Failed to read auto-random value from storage engine`。
  后续处理建议：定位 auto-random 从存储引擎读取失败的原因后复测。

- `lightning_pd_leader_switch`
  当前未纳入原因：依赖多 PD、TLS、进程重启和 leader switch；当前 tidbx-ultra playground 拓扑不支持。
  后续处理建议：等 playground 支持多 PD/TLS 或设计专用覆盖方式后复测。

- `lightning_reload_cert`
  当前未纳入原因：依赖 TLS cert reload；当前 baseline 使用非 TLS playground。
  后续处理建议：等 TLS playground/harness 支持后复测。

- `lightning_s3`
  当前未纳入原因：依赖 MinIO/S3 复杂路径和外部服务清理，当前 harness 尚未稳定。
  后续处理建议：先稳定 S3/MinIO 环境，再复测。

- `lightning_tiflash`
  当前未纳入原因：启动真实 TiFlash 后，强制 TiFlash 读失败：`storage disaggregated mode must with S3`；当前需要对象存储/S3 拓扑。
  后续处理建议：等 TiFlash/S3/disaggregated 拓扑补齐后复测。

## 更新规则

- 如果某个 case 后续修复或确认可稳定通过，从本文移除，并加入 `supported_cases.tsv`。
- 如果失败原因是测试方法不适配，先修测试或 wrapper，再复测稳定后加入 baseline。
- 如果失败原因是 playground 拓扑缺失，例如 TiFlash/S3、多 PD、TLS 或独立 TiKV outage，等 CI 拓扑支持后再复测。
- 如果当前只写了“尚未确认”或“需要单独复测”，后续定位到明确原因后应及时补充本文，避免 unsupported 清单失去可追踪性。
>>>>>>> aa4666ba407cb6a8d539771580127f75711bd670
