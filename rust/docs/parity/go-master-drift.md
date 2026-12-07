# Go master drift register

Unresolved Go master changes since the branch's merge-base (b94006d3abf, 2026-07-10). Unresolved only: a row leaves when its change is ported or proven present.

Candidates come from `tidb-wt/tools/drift/audit.py`: each non-merge Go master commit touching non-test `pkg/` code (parser excluded) whose added string literals and new func/type/const names are mostly (>= 50%) absent from `rust/`. A candidate is not proof; its count is missing/total tokens. Regenerated 2026-11-27 against gomaster e722f8f1541: 208 flagged, of which the Held list below and the verified gaps are taken out.

A second, function-level list: `python3 -I rust/scripts/go-func-drift.py ../gomaster` names each Go master commit that changed a Go function some Rust file ports (by its ``Go `Name` `` citation) and that no Rust commit message cites, with the Rust files to revisit. A drift port's commit message cites the Go SHA; that citation is what takes the commit off both lists.

## Verified gaps

Sysvars: `python3 -I rust/scripts/go-vardef-audit.py ../gomaster` lists the Go `tidb_vars.go` sysvar names `tidb-vardef` lacks (12 on 2026-12-07: `tidb_dml_max_execution_time` (defined outside vardef), `tidb_enable_shared_lock_upgrade`, `tidb_enable_tikv_short_circuit_expression`, `tidb_txn_file_min_mutation_size`, the seven `tidb_exp_embed_*` keys and base, `tidb_ttl_enable_index_scan`) and compares literal defaults (0 of 183 differ); its baseline ratchets both counts.

Replay audit against Go master's corpus (`INTEGRATIONTEST_DIR=<gomaster>/tests/integrationtest`, the two topics Go master dropped copied in; 2026-11-28 at 727915525b9): each row below is a statement that diverges from, or is refused against, Go master's recording.

Unenrolled-topic replay against Go master 727915525b9 (2026-12-06; the 73 clean topics are enrolled, 232 in all). Each row is a verified divergence or refusal:
- bf712cf67f6 (database-level read-only mode): ALTER DATABASE ... READ ONLY, the job's drain, the statement guard, SCHEMATA_EXTENSIONS and the FK-cascade check are ported (`ddl/db_read_only` replays clean); still unported: the replica-writer bypass of IMPORT INTO, of MV refresh/compare/purge internal sessions and of the CREATE MATERIALIZED VIEW build (5d20b5fc6c4: the job-carried `__tidb_mview_build_read_only_schema` authorization and its schema-mismatch check), BR restore's bypass, `activateSchemaReadOnlyWrite` for batch (non-transactional) DML and LOAD DATA, `checkLatestSchemaReadOnly` for local temporary DDL, `tryLockMDLAndUpdateSchemaIfNecessary`'s non-MDL related tables, `ShowInternalTxnList` (internal sessions' transactions in TIDB_TRX), the TTL delete error, and `hasSequenceWrite` in the plan cache.
- Statement RU v3 (31c9768698c, 17daba3dfde, a85e0fd5dfa, 60755c4a3c7, dec6661486e, fe7ae3611c8, 2d74e8cae90, 470dbf70499, 0d9f21a0701, d2bab8dfce4, 02e5d7b3ecf, 8b5d44780e5, d85afde3fd9, 74dc8d6e872, a75d9afa40b, 664fc744de5): ported -- the evidence layer, the flat-plan walk (`statement_ru_{plan_walk,mpp,reporting,result}.rs`), `metrics/ru_v2.go`, the terminal (eligibility, root EOF, slow log / summary / Top SQL / `LastQueryInfo`), `EXPLAIN ANALYZE FORMAT='RU'` (pinned to `executor/ru_write_units.result`) and ANALYZE scan bytes (`Analyze.ID()`, the raw select result's `RecordAnalyzeScanBytes`). Unported: joined-rows evidence from Rust's `JoinExec` (it merges Go's `MergeJoinExec`, `HashJoinV1Exec` and nested-loop paths into one non-Go-shaped executor), the scalar-subquery trees of the statement (the walk gets none), the cursor status flag and `resultset.CursorRUV2Tracker`, `RUConsumptionReporter`, DDL RU (`ddl/job_worker.go` `currentDDLRUWeights`), the raw analyze result's root `selectResultRuntimeStats` / `ExecDetails` merge and unconsumed-stats collection (the Rust `kv.Response` has no `CollectUnconsumedCopRuntimeStats`).
- 8936d7bdcb1 remainder: the `TIKV_STORAGE_CLASS_TRANSITIONS` table and `SHOW STORAGE_CLASS TRANSITIONS` it hides are unported (with c767f6fd8c0's transition manager), so only the DDL admission half applies.
- `planner/core/casetest/predicate_simplification`: `t1.col1 < c and t2.col1 in (...)` over a join, Rust prunes the OR list propagated to t1 where Go keeps it. Go's `unsatisfiable` pairs columns by `Column.Equals`, which compares the lazily set `coerInit` bit; `Column.Coercibility()` sets it in place on a `*Column` the rewriter shares with the schema and every predicate naming that column, and only the propagated copy stays unset. Rust's columns are values: caching the derived coercibility per copy (a literal port) makes the common single-table `a < c and a in (...)` diverge instead, so `coercibility_of` stays uncached until expressions share Go's pointer identity.
- `planner/core/plan`: hypothetical expression indexes refused.
- Keywords: the lexer's token maps and `INFORMATION_SCHEMA.KEYWORDS` are this branch's `misc.go` / `keywords.go` (pinned by `keyword_tables_are_this_branchs_misc_go_token_maps`). Go master adds 25 unreserved keywords (ALERT, ASYNC, AUTO, COMPARE, COMPLETE, DELTA, FAST, the seven geometry names, IMMEDIATE, MATERIALIZED, OPERATE, OUTPUT, PLACE, RESULT, RETURN, SRID, TRANSITIONS, VIEWS) that KEYWORDS does not list; the parser matches them as bare words (`is_word_at`, quoted spellings refused as Go's grammar refuses an identifier there).

- b82bed1eca2 / cfb54f9e87c remainder: Go's pre-Open `checkMaxExecutionTimeExceeded` (Rust's watchdog clock starts at executor build), `NormalizeStmtCancellationError` (finishStmt, recordSet.Next) and the non-batch cop request's deadline cause (Rust answers the transport's deadline text, Go `ErrMaxExecTimeExceeded`).
- Skip index scan: f840673761d's `tidb_opt_enable_skip_scan` is ported, its `SKIP_SCAN` / `NO_SKIP_SCAN` table hints wait on the hparser branch's grammar (with the hint plumbing in `util/hint`), and 5d9691285f3's planner half (`SkipScanInfo` on the physical property, stream-aggregate skip-scan requests, `matchesSkipScanPath` / `estimateSkipScanNDV` in skyline pruning, `applySkipScanToCopTask`, the scans' `skip scan:true` explain text) is unported, so turning the variable on changes no plan.
- 51945ff0b92 remainder: `tos://` parses to an S3 backend with the `tos-sdk` provider, redacts, formats and passes the SEM checks as Go's does, but Go's native client (`objstore/tosstore`: `client.go`, `credential.go`, `store.go`) is unported, so creating the storage is refused.
- f611a281c40 (detect TLS client disconnects with a single packet reader): the connection still checks liveness with the previous non-consuming peek of the raw socket (`ConnectionAliveProbe`, Go's removed `conn_alive_unix.go`), which a TLS close_notify can leave looking alive; Go's `packetio` reader goroutine, `BufferedReadConn` rewrite and the dispatch loop's use of them are unported.
- 30455d447d6 (POST /keyspaces/jobs/active, NextGen keyspace active DDL/IMPORT job counts) and c6fe1f54aa5 (cancelable cross-keyspace acquisition, stable metrics): not ported; both build on 3dcda00bafb's cross-keyspace runtime lifecycle (Candidates). f40c81944cc's keyspace_jobs half (4x CPU worker cap, `Release(true)`) lands with 30455d447d6.
- dae13f380e6 (ALTER TABLE ... AFFINITY_POLICY): only the statement surface is left -- the grammar (`AlterTableAffinityPolicy` / `AlterTablePartitionAffinityPolicy` specs), `ast.NormalizeTableAffinityPolicy`, `executor.AlterTableAffinityPolicy` (its `ErrRunMultiSchemaChanges` refusal and the AFFINITY='table' note) and the schema tracker case must come from the hparser branch. The job (`onAlterTableAffinityPolicy`), TRUNCATE's policy inheritance, enabling AFFINITY setting `auto`, SHOW AFFINITY's `Balance_policy` and BR's skip are ported; the session tests submit the job the executor builds.
- Column masking (ff28966df44 on master, 83866d9bd59 its release-8.5 twin, and 0f46bfd13f8): ported are the `MASK_*` builtins, `meta/masking`'s codec (`tidb-meta-masking`), the infoschema policy cache (`infoschema/masking_policy*.go`), and ff28966df44's DDL half (job rescheduling/rebinding, alter actions, `getMaskingPolicyByNameForDDL`, the dynamic privileges and their checks, recover-table restore, exchange/repartition rebinding, flashback checks, the MODIFY COLUMN shape guard, `maskingPolicyTxn`). Unported: (1) the `GRANT`/`REVOKE {CREATE|ALTER|DROP} MASKING POLICY` grammar (Go master parser.y; must come from the hparser branch), so the privileges can be checked but not granted; (2) `issyncer/masking_policy.go` (preload before publish, `LoadHistoricalWithTS`), the domain's snapshot-TS updates and `SessionExtendedInfoSchema`'s MDL policy schemas; the cache's internal SQL cannot be cancelled mid-query (the session seam has no context); (3) the planner's masking projection and restrictions (`masking_policy_projection.go`, `masking_policy_restrict.go`, `masking_policy_expr_cache.go`, expression_rewriter/logical_plan_builder/point_get changes) and the executor/point-get/SHOW halves, so stored policies are not applied to query results.
- 2098c6222d2 remainder (the step outcome contract, entry-baseline restore with step diagnostics, inner sub-job panic recovery and the multi-schema keep/discard outcomes are ported): `compactCancelledJobArgsForHistory` (a cancelled job whose history row or meta entry is too large is retried with compacted args) and `handleUpdateJobError`'s reopen-and-`checkJobMetaUnchanged` retry; Go's `TestStorageClassMultiSchemaBatchFailureRollbackAndRetry` / `KVDiskFullPausePrefix` and the ErrEntryTooLarge subtests of `TestStepSavepointPanicAndErrEntryTooLarge` are unported.
- 5c31cfcf50a remainder (DXF owner daemons, import GC-barrier keeper, orphan data cleaner ported): the GC-barrier daemon's PD calls (`LoadKeyspace`, `SetGCBarrier`) run on the store runtime without the call context, so `gcBarrierTaskTimeout` bounds only the task-table lookups.
- 17fb68617f7 remainder (the parse-time sequence check, memory-schema-id virtual tables, the captured resource group, the worker's column-count check and `InitQuerySource` are ported): `BuildQueryImportPlan` with `newQuerySourceAtSnapshot` and `resolveStmtOptions` (a plan built without planning the SELECT) is not; Go has no production caller of it yet, and its test needs a fake S3 sort store.
- 35232111b23: NextGen starter privilege reset after branch or restore.
- Bootstrap upgrade steps stop at version 263; every later master upgrade step (`upgradeToVer318` of 93a01d31f6d among them) is unported.
- 09d214004a2 / 6eff5759c9b: DXF backfill honors the job's `ReorgMeta.UseNewCollate` (`getUserTableFromTaskStore`'s `TableFromMetaWithCollate`, `NewReorgContext`'s `WithNewCollationEnabled`), with failpoints `beforeGetUserTableForBackfillStep`, `overrideDefaultUseNewCollateForBackfillStep`, `afterResolveUserTableNewCollateForBackfillStep` (Go `TestBackfillingSchedulerLocalMode`). Rust records the flag in the reorg meta but every DDL path reads the process-wide `new_collation_enabled()`: equal within one keyspace, different only for a cross-keyspace task.
- 3305e7995d3 (`br/pkg/task/restore.go`, `br/pkg/restore/indexrepair`): after restoring partition IDs, snapshot restore rebuilds the affected global indexes (`indexrepair.RepairIndexes`, with its checkpoint manager) before `run-snapshot-restore-about-to-finish`; Rust has no index-repair step.
- 25050b53f84: needs storage constructors that may fill or clear the backend's credentials (`SendCredentials`).
- 6775607e08c: a parser grammar change the Rust parser takes from the Go hparser branch.
- ab7355f7981 (rest; its affinity cleanup, job-step state restore, flashback order and multi-schema diff are ported): Rust has no `handleUpdateJobError`, so a job row too large to write (`kv.ErrEntryTooLarge`) neither cancels the job nor cleans up its affinity groups; the `afterAsyncNotifyEvent` failpoint and the storage-class half of `checkpointStorageClassTransitionStep` have no Rust site.
- Placement bundles and label rules are sent to PD at commit time (`real_tikv_ddl` delivery), so a PD refusal retries the step where Go's `onCreateTable` / `onTruncateTable` cancel the job.
- 7193401b674 (keyspace half; SHOW AFFINITY's lookup of only its groups is ported): NextGen affinity group ids (`_tidb_ks{id}_...`) and keyspace-encoded group key ranges. The DDL job steps have no keyspace codec: label rules use `CodecV1` too, so both are keyspace-unaware under NextGen.
- c09f6278deb: needs hypothetical expression indexes, which Rust refuses.
- c767f6fd8c0: the storage-class transition manager is unported, and with it 56ee5bb2684's transition-completion half, 64e8c4c05ec, and the next-gen TiKV transition that 74567244061's `ActionRecalculateStorageClassInterval` job stages (`prepareExplicitStorageClassTransition`); `tidb_storage_class_transition_history_size` is defined but nothing reads it.
- 3189a0ef128 remainder: generated columns and expression indexes capture `default_week_format` (ported), but jobs do not record it in `Job.SessionVars` (Go `DoDDLJobWrapper`'s `AddSystemVars`), and `mergeCreateTableJobs` does not key on it: Rust has no single submission point that sees every job beside its session, and several job builders replace `session_vars` after the literal.
- 15c040c615d: a partial index `WHERE c IS NOT NULL` whose only non-key column is `c` (tested by the query's matching `IS NOT NULL`) is read with an IndexReader in Go master (gorun-master: `select a from typed force index(ix) where v is not null` -> `IndexReader` over `Projection`); Rust keeps the IndexLookUp. Needs `AccessPath.NotNullPredicate`, `DataSource.PartialIndexParentSchema`, `NotNullIndexSchema` / `HasMatchedNotNullNonKeyPredicate` and the find_best_task / column-prune hooks, plus TableSample keeping its filters above the sample.
- `DO` warns on truncation (`do cast('1a' as signed)` leaves 1292) where Go's `ResetContextOfStmt` puts it in the `default` branch (`WithIgnoreTruncateErr`, gorun-master: no warning): Rust runs `DO` as an internal SELECT projection, so its context takes the SELECT policy. SET follows Go.
- `EXPLAIN ANALYZE ALTER TABLE` runs the DDL through the server node's own DDL route before the EXPLAIN renders, so the slow log, statement summary and executed-statement count see two statements where Go's `handleNoDelay` runs one.
- Point get / batch point get have no `singlePartID`: a global-index point read under static pruning does not check the pruned partition.
- `PointGetPlan.PrunePartitions`' `_tidb_rowid` + one PARTITION arm: Go plans a TableDual when that partition is DDL-ignored; Rust keeps a Point_Get.
- Go `ddl/mockDMLExecution` in `addIndexTxnWorker` / `cleanUpIndexWorker` `BackfillData` has no Rust injection site, so Go tests driving DML mid-backfill (`TestGlobalUniqueIndexDeleteGuardAfterValidatedExchange`) cannot be ported.
- Go `db_partition_test.go`'s global-index-during-DDL tests `TestGlobalIndexLookUpInDropPartition`, `TestGlobalIndexUpdateInTruncatePartition` and the rest are unported; `checkGlobalIndexCleanUpDone` (a raw index KV scan) has no test-side counterpart.
- Deliberate divergence: GRANT ... REQUIRE TOKEN_ISSUER alone stores `{}` where Go stores `''` (Go then fails SHOW CREATE USER and panics in SHOW GRANTS); both load as REQUIRE NONE.

## Candidates (unverified)

- c50aae2b1b2 2026-07-13 5/5 pkg/objstore: suppress expected S3 region redirect warning (#69551)
- a9e28f252ed 2026-07-20 8/8 session: reserve bootstrap versions for release-nextgen-202603 (#69886)
- 7f48017da68 2026-07-24 2/2 objstore: abort GCS multipart upload on error path (#69988)
- 2ddad9e3a5c 2026-07-28 3/3 session: retry waiting for SYSTEM keyspace bootstrap (#70085)
- 93f713cf551 2026-07-29 3/3 statistics: split OutOfRangeRowCount into count-independent shape and scaling (#70178)
- 2f3246dadb6 2026-07-29 1/1 memory: mark approximate pool allocation reads as norace (#70205)
- 19a41f0d4a3 2026-07-31 1/1 planner: estimate index join probe-side row count from the join keys the access path can u
- c25caa6b2d2 2026-08-02 1/1 executor: remove unnecessary ordering from full-sampling Analyze requests (#70275)
- fac4601cc60 2026-08-02 1/1 planner: propagate recursive index estimates in exponential backoff (#69949)
- 807e18edaff 2026-08-04 2/2 importinto: log chunk count and size (#70271)
- 70323e9d84c 2026-08-06 2/2 resource group: starter mode support degrade to default RU group (#68105)
- bff12635288 2026-08-06 1/1 server: limit the size for COM_STMT_SEND_LONG_DATA in each connection (#70350)
- 3f3660863c5 2026-08-13 3/3 ingestor: wait for region job workers to exit on cancellation (#70180)
- bbd051d8a6b 2026-08-26 1/1 parser: add direct in-place AST visitor traversal (#70624)
- f5cf8f63376 2026-09-08 6/6 executor: track window memory usage (#70630)
- 198387411d2 2026-09-09 14/14 importsdk, mydump: support Aurora snapshot automatic mapping (#70585)
- d5973687617 2026-09-11 1/1 ddl: allow explicit region split options when split-table is disabled (#70919)
- 880120aa23f 2026-09-11 2/2 ingestor: wait for global-sort buffers before resizing (#70944)
- 22958d6535e 2026-09-14 4/4 importer: add disk quota support for IMPORT INTO SELECT FROM (#71048)
- 773fbc3b160 2026-09-20 1/1 lightning: support OSS sources and preserve OSS URIs (#71316)
- bb80c86a127 2026-09-22 4/4 sessionctx: add a switch for TiKV short-circuit expression evaluation (#70272)
- 64e8c4c05ec 2026-09-22 1/1 ddl: preserve replica counts for superseded storage class transitions (#71366)
- 13103a00793 2026-09-23 3/3 lightning: check downstream table after create failure (#71497)
- bc2f3a5f675 2026-09-23 1/1 ddl: propagate table range scan error in distributed add index (#71522)
- bfcc826f420 2026-09-23 1/1 executor: make PLAN REPLAYER LOAD work with read-timestamp overrides in the dump (#71125)
- 29ddfb9e404 2026-09-24 4/4 ddl: account RU for partition and modify column reorg jobs (#71516)
- e953a09d9d5 2026-09-30 2/2 planner: cache numeric COALESCE updates with matching column types (#71710)
- 518bfd82dcf 2026-10-08 2/2 statistics: refactor FM sketch merging in ANALYZE (#71784)
- 9e298833cf8 2026-10-08 1/1 planner: do not build index join ranges below an aggregation on ungrouped columns (#71736)
- c765e5bb969 2026-10-12 3/3 statistics: estimate NDV from FM sketches of sampled rows (#71806)
- 9763d73e48b 2026-10-13 2/2 config: support log timeout action (#68964)
- b8214940378 2026-10-13 1/1 store/copr: start the paging pre-charge EMA at zero (#71834)
- ebf1b032a5e 2026-10-15 2/2 *: Support `RECOMMEND INDEX RETURN RESULT FOR` statement in TiDB (#71876)
- 523e0f0d2eb 2026-10-19 5/5 BR&PiTR: support restore to a different schema or table. (#70590)
- d886456a5e4 2026-10-19 2/2 SQL: Diagnostic mode SQL whitelist (#72101)
- 1b411ad3e11 2026-10-20 1/1 Startup, Diagnostic: enable diagnostic startup and integration coverage (diagnostic-split-
- 0766a90d525 2026-10-22 1/1 ddl: retry NextGen add-index on TiKV disk full (#72154)
- f137844d4ff 2026-10-23 4/4 sessionctx: preserve variables and read timestamps during session migration (#72050)
- 74dc8d6e872 2026-10-26 2/2 executor: use backend scan bytes for NextGen statement RU (#71976)
- 9f32fa65d03 2026-10-29 1/1 crossks, executor: give runtime sessions an auto-ID client and an MPP server ID (#72507)
- 79dd4407009 2026-10-29 2/2 server, config: allow non-root diagnostic mode with skip-grant-table (#72431)
- 8d826c0273a 2026-11-03 2/2 stmtsummary: preserve history across ambiguous rotation times (#72596)
- 3a025027921 2026-11-04 4/4 ddl: preserve foreign key bindings across table renames (#71092)
- 4fb7a0cda19 2026-11-05 1/1 ddl: preserve in-flight backfill errors on worker downscale (#71073)
- 50f33bcf3ed 2026-11-05 2/2 planner: use range conditions on the trailing non-array column of a multi-valued index (#7
- 72c1e55f5d8 2026-11-05 1/1 test: stabilize flaky TestDumpStatsDeltaMergeKeepsEarliestInitTime (#68710)
- b98174386ec 2026-11-07 2/2 statistics: defer auto analyze until materialized views are ready (#72678)
- 93855ad9651 2026-11-10 1/1 expression: use a UniqueID set in GetUsedList for wide schemas (#72824)
- ac53e23b5a2 2026-11-10 3/3 table: speed up MV index consistency check with per-row sorted elemen… (#72574)
- 5cf03a50bc2 2026-11-10 2/2 session: allow `recommend index return result for` statement in diagnostic mode tidb (#727
- 33bdc22d43d 2026-11-16 12/12 executor: adapt LIMIT for ordered IndexJoin outer inputs (#72863)
- 8ee91eaa0f6 2026-11-18 8/8 session: preserve Classic bootstrap in Starter NextGen keyspaces (#72654)
- cd9601b3f2f 2026-11-18 1/1 executor: grow adaptive lookup batches after zero-output windows (#73339)
- dfb1cb4001a 2026-11-19 1/1 planner: build IN subquery join conditions column by column (#73470)
- 455bee4611b 2026-11-24 2/2 ddl: support partial indexes with fast reorg on unistore (#73649)
- e722f8f1541 2026-11-25 2/2 globalsort: stream cleanup in bounded batches (#73658)
- 28be764dba4 2026-11-25 3/3 store: initialize PD client options from TiDB defaults (#72439)
- fa3d56e6c65 2026-09-28 20/21 ddl: convert persisted region split policy bounds to column types (#71515)
- 0b505ecc58b 2026-09-22 57/60 executor: add adaptive admission control for ordered LIMIT scans (#70252)
- 46e92282380 2026-08-14 18/19 executor: report provisional statement RU v3 metrics for simple SELECT (#70422)
- 9453792437d 2026-10-26 14/15 ddl: improve readability of partition reorganization (#72213)
- 51a1a4abfc1 2026-09-30 41/44 client: guard PD and TiKV RPCs in diagnostic mode (#71676)
- 415c3464629 2026-09-15 11/12 ddl: account RU for add index jobs (#71029)
- d2d8d42b916 2026-11-23 11/12 ddl: set PD GC barrier and delete gc_delete_range inside txn during RECOVER (#73526)
- fe1f4b41b44 2026-07-27 21/23 server: warn when the advertised status endpoint cannot identify the same TiDB (#69880)
- 0b1a05761ed 2026-08-14 17/19 executor, session: add dark statement RU terminal plan walk (#70421)
- 0419c93284f 2026-08-25 8/9 planner: fill "explain format='ru'" results (#70631)
- 35599163cae 2026-11-12 8/9 session: initialize MDL before starting the DDL scheduler during upgrade (#70464)
- f840673761d 2026-11-23 8/9 session variable: Add the skip index scan variable and hint (#73436)
- bd9159edd1e 2026-08-07 30/34 executor: support auto-embedding generated columns (#70344)
- 8947a33f183 2026-11-11 15/17 server: skip small packets and pool zlib and zstd compressors in the compressed protocol (
- ea373a0d839 2026-08-05 48/55 executor: Support disk spilling for parallel Distinct Aggregate (#69591)
- 2ecc7c3422a 2026-09-11 6/7 ddl, executor: account and show RU for general DDL jobs (#70997)
- a7c3c9bab33 2026-09-14 12/14 resourcegroup, config, executor: unify statement weights under ruv2 (#71047)
- f7676f04786 2026-09-15 30/35 *: rename RUV3 to RUV2 (#71102)
- a75d9afa40b 2026-10-21 6/7 executor: account for join candidates before residual filtering (#71918)
- e48ac5fef19 2026-10-26 6/7 distsql, executor: skip minimal concurrency for scan-limit when unique-key points bound th
- 193e3a5a1fc 2026-11-10 6/7 infoschema: batch metadata reads for table-name predicates (#72631)
- c11efc57f0e 2026-07-27 121/143 inference: add embedding provider adapters (#69981)
- 38c41935a58 2026-08-16 11/13 executor: report statement RU for unary operators (#70482)
- e2f259adf7d 2026-10-26 11/13 planner: support TiFlash LM filter hint (#72191)
- 3dcda00bafb 2026-11-25 22/26 domain: coordinate cross-keyspace runtime lifecycle and release (#73595)
- 05b396fb663 2026-07-25 5/6 executor: expose read pool task details in diagnostics (#69971)
- ab79433f43c 2026-07-29 5/6 importer, mydump: preload small parquet files in a single read (#68250)
- 1f946991340 2026-08-26 15/18 session,txn: support file-based transaction (txn file) for large transactions (#70468)
- db35d470666 2026-08-31 15/18 executor, distsql: collect runtime evidence for joins and aggregations (#70638)
- 788ad51619d 2026-10-10 5/6 objstore: retry transient OSS credential fetch failures and make them retryable in IMPORT 
- 9abd970a126 2026-10-13 15/18 planner: enable non-prepared plan cache for eligible multi-statements (#71831)
- 34195a95cf0 2026-11-18 5/6 dumpling, objstore: prefer direct I/O for local data output (#73226)
- cbfe9c66f17 2026-08-19 9/11 ‎pkg/objstore: Support tencentcloud COS for metering-storage-uri and CLOUD_STORAGE_URI (#7
- 9fed09dc9d5 2026-07-17 49/60 session: support starter bootstrap file (#69525)
- bf712cf67f6 2026-11-21 78/96 ddl: support database-level read-only mode (#72912)
- f6c6d1adba7 2026-09-08 16/20 planner: add more metrics for RU V3 (#70926)
- 8bccb81a1c0 2026-09-15 4/5 *: remove deprecated RU v2 code (#71056)
- aabfb399a8c 2026-09-24 12/15 ddl, expression, executor, meta: evaluate materialized schedules in UTC (#71616)
- 3c54db9b782 2026-10-09 4/5 coprocessor: skip empty tidb nodes (#71404)
- f40ad1d845c 2026-10-17 12/15 statistics: add sampling-based NDV analysis (#71520)
- c5c97d97a64 2026-09-10 58/73 ttl: enhance TTL scan with secondary index (#68397)
- f0a0a80a340 2026-10-30 22/28 server: RegionCache status/refresh HTTP APIs after TiKV leader eviction (#71179)
- 304f32814d4 2026-09-16 14/18 executor, distsql: account for TiFlash MPP in statement RU (#71069)
- 2f29996dd99 2026-11-09 7/9 ddl: clarify partition effects and replacement index cleanup (#72588)
- f8848b3cf13 2026-08-03 87/112 inference: add runtime and EMBED_TEXT support (#70139)
- f31b27fd750 2026-08-07 16/21 autoid: fail fast after repeated RPC errors (#69961)
- b36863fbed7 2026-07-22 52/69 inference: add embedding provider foundation (#69903)
- 531e40cd259 2026-07-15 3/4 session: initialize masking policy table before upgrade DDL (#69763)
- 5da082e132b 2026-09-22 3/4 TTL: use 15m default TTL interval in starter mode (#71445)
- f8ed56a44b8 2026-11-23 72/96 importinto: add SHOW RAW IMPORT JOB(S) for machine-readable stats (#66502)
- 88d75cb0335 2026-10-20 17/23 executor: add complete delta apply executor builder (#72127)
- bc048138870 2026-08-28 5/7 distsql, executor, planner: collect ANALYZE execution details (#70659)
- e63714fd000 2026-09-07 5/7 dxf, server: add DXF nodes HTTP API (#70704)
- cce8ac7d6fe 2026-09-29 5/7 ddl: account RU for add-index temp-index merge (#71650)
- a17d9ca1220 2026-08-07 49/69 statistics: replace separate TopN merge with combined TopN+histogram merge for global stat
- 6e7213df1bb 2026-10-14 12/17 statistics: save sampled FM sketches and merge them across partitions (#71882)
- 0b84b155df1 2026-07-24 2/3 objstore: add concurrent Azure block upload (#69887)
- 4fc95de7828 2026-07-24 12/18 dumpformat: extract CSV framing from dumpling (#69187)
- 4b2a5bb6c33 2026-08-10 2/3 sessionctx, config: gate FK shared-lock sysvar on next-gen (#70328)
- cd642588cdc 2026-09-11 2/3 statistics: use an index hint when querying mysql.stats_meta for updating stats cache (#64
- 168ddea3785 2026-10-20 2/3 executor: make DISTRIBUTE TABLE keyspace-aware (#71970)
- d0665b07134 2026-10-22 8/12 ddl, infoschema: stream table metadata for DROP DATABASE (#72141)
- 44538075bdf 2026-10-26 4/6 stmtsummary: prefilter history digests before full record decoding (#71601)
- 63cd22c529a 2026-11-02 4/6 planner: prune statement summary history for prepared time parameters (#71707)
- fc5b8af42e4 2026-08-12 20/31 domain: warn when multiple TiDB instances advertise the same status endpoint (#69899)
- 6386e98af5d 2026-10-19 9/14 session: add diagnostic bootstrap and metadata readers (#71981)
- 57fb61f655e 2026-09-13 26/41 executor, metrics: separate RUv3 result and full reporting (#71007)
- c3321d346d1 2026-08-11 25/40 ttl: introduce starter ttl external worker (#69672)
- c6054025ed4 2026-09-01 43/70 ddl: add auto split hot region for add index (#69425)
- b1daa76b65a 2026-08-28 4/7 *: batching analyze requests (#69686)
- 2e2d28848a0 2026-09-11 4/7 executor: extract RU v3 model (#71022)
- 94eb995357f 2026-09-02 5/9 *: support shared lock upgrade (#69559)
- d1f1bd2b2a1 2026-10-27 17/31 ddl: refactor partition metadata helpers with explicit ownership (#72422)
- e35ad93664b 2026-07-22 6/11 *: enable global memory arbitration in priority mode by default (#69638)
- 11a74344310 2026-11-10 68/133 ddl: protect NextGen built-in tables by canonical names (#72781)
- b76bfbc56bc 2026-08-06 2/4 planner: support EXPLAIN ANALYZE FORMAT='ru' (#70371)
- 454d7010a45 2026-08-18 1/2 executor: allow uncompress in import into assignments (#70513)
- 92b9c752bca 2026-09-20 1/2 executor: unify RU v1 and v2 fields in slow logs and statement summaries (#71389)
- 524b942f909 2026-09-21 1/2 ddl: preserve scatter scope for region pre-split (#71311)
- 3425d786055 2026-09-29 5/10 config: add diagnostic mode state (diagnostic-split-01) (#71654)
- e2162cacbec 2026-10-19 4/8 HTTP: expose diagnostic HTTP endpoints (#72112)
- 7fa5afdeb84 2026-10-26 1/2 build: upgrade Go to 1.27.3 (#72180)
- da76b94491e 2026-10-26 1/2 statistics: build auto-analyze jobs during the table scan (#72229)
- 23184f3f3f6 2026-11-02 1/2 server: share statement retry and TiFlash fallback execution (#72589)
- 8c05d01e496 2026-11-17 1/2 bindinfo: preserve binding snapshots and optimize cache updates (#73245)
- dbbbaf900ca 2026-11-17 2/4 planner: bind duplicate expression indexes to one hidden generated column (#70715)

## Held

Ported or not applicable, though the audit still flags them (keep them out of the candidates on a rerun): 0386d784bc8 07b758bf938 143374f759f 1d19049f6e3 22fd1ac756e 3bd6b6d4d63 4c0e2c06244 56ee5bb2684 592082dee72 655769534b4 70970592ab0 7981253e7c3 87d45a1d703 8cde78af3c5 8d5a3a1908f a40e9d6e76f adee1920e10 ed2376acc6e 92fc143fe36 8bab3c26d76 ab4e1dcf964 59f6e85cd01 5ccce269d2b 57b5f226809 130cbb64478 66be7a615be 8c9b48508c8 b0f09ba1ea4 d3928d5c659 d880d7fabe5 032f17c27bc 1de639d2b41 c96e91d48a8 ae5be6915c7 095cb8b517b. fa2f007e452 128073829d4 5b1bb528c61 f964de317be 714f6ac2deb 75aa4a15261 727915525b9 6cc48a0c639

Not this port's: `index_merge`'s SHOW CREATE VIEW, where Go master restores `USE_INDEX_MERGE(`t1` )`. The hparser branch's own Go (`pkg/parser/ast/misc.go`, `TableOptimizerHint.Restore`) writes the table-to-index space only before an index list, and the Rust parser follows that Go (see `STALE_RECORDINGS`).
