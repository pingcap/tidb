# Add Index Deep Dive (online DDL + reorg/backfill)

This doc focuses on **`ActionAddIndex`** (and closely related `ActionAddPrimaryKey`). Add index is special because it’s a **reorg/backfill** DDL: it needs a schema state machine + background data backfill while DML continues.

## Entry points (start here)

SQL → DDL module:

- SQL dispatch: `pkg/executor/ddl.go` (`type DDLExec`, `(*DDLExec).Next`)
- Statement → job: `pkg/ddl/executor.go:CreateIndex`, `pkg/ddl/executor.go:createIndex`

Job creation (what’s persisted):

- Job skeleton: `pkg/ddl/executor.go:buildAddIndexJobWithoutTypeAndArgs`
- Job version: `job.Version = model.GetJobVerInUse()` (inside `createIndex`)
- Job type: `job.Type = model.ActionAddIndex` (inside `createIndex`)
- Reorg meta init: `pkg/ddl/reorg_util.go:initJobReorgMetaFromVariables`
- Args (v2 typed job args): `model.ModifyIndexArgs` with `OpType = model.OpAddIndex` (inside `createIndex`)

## Job args and features (global/partial/expression/presplit)

Add index is a “normal” DDL action in terms of SQL surface, but the job args carry a lot of complexity:

- Global index validation: `pkg/ddl/executor.go:checkCreateGlobalIndex`
- Partial index predicate:
  - Build: `pkg/ddl/index.go:CheckAndBuildIndexConditionString`
  - Apply: `pkg/ddl/index.go:checkAndBuildIndexInfo` (restores `ConditionExprString` and builds `AffectColumn` before checking implicit primary-key visibility)
- Expression / generated-key indexes may introduce hidden columns:
  - Build: `pkg/ddl/executor.go:checkIndexNameAndColumns`
  - Publish: `pkg/ddl/index.go:moveAndUpdateHiddenColumnsToPublic` (done when moving `StateNone` → `StateDeleteOnly`)
- Pre-split index regions (optional `PRE_SPLIT_REGIONS` index option):
  - Manual forms persist either a region count, explicit `BY` values, or `BETWEEN` bounds with a region count in each `model.IndexArgSplitOpt`.
  - `PRE_SPLIT_REGIONS AUTO` persists a per-index AUTO marker and derives boundaries only from the leading index column's existing Analyze V2 statistics.
  - AUTO is best-effort: ineligible statistics or failures while loading, decoding, or planning the complete leading-column distribution, or while splitting or scattering, are logged and do not fail add-index. AUTO never plans with a partial distribution. It may skip partitioned or partial indexes, leading string prefix indexes, small tables, or missing, pseudo, outdated, unhealthy, or non-V2 statistics. Therefore, successful add-index does not guarantee that AUTO split any Regions.
  - One shared AUTO deadline starts before the first index and covers all AUTO indexes. Its duration is the 30-second statistics-load allowance plus `tidb_wait_split_region_timeout`. Manual pre-splitting keeps its original context and per-index timeout, but its wall time consumes the shared AUTO budget.
  - AUTO samples the distribution at fixed 2% intervals, producing at most 49 distribution-derived split keys per index, plus an index-start key where applicable. Every eligible AUTO index is split and scattered separately, so a multi-index statement can multiply the number of Regions even when indexes share the same leading column.
  - Fast reorg splits the temporary index keyspace. After GC removes the temporary index data, empty Regions may remain until PD's `split-merge-interval` has elapsed (one hour by default); actual merging remains subject to PD's normal merge conditions.
  - Manual pre-splitting is strict: invalid options or runtime split failures are returned to the add-index job instead of being ignored.
  - Parse: `pkg/ddl/executor.go:buildIndexPreSplitOpt`
  - Execute: `pkg/ddl/index_presplit.go:preSplitIndexRegions`

Owner scheduling + worker:

- `pkg/ddl/job_scheduler.go` dispatches reorg jobs to `reorgWorkerPool` (`addIdxWorker`). Next-gen routes standalone add-index and add-primary-key jobs to `bgJobWorkerPool` (`backgroundWorker`).
- For Classic scheduling limits and precautions, see [Raising concurrency for a Classic DXF index build](#raising-concurrency-for-a-classic-dxf-index-build).
- Add-index handler: `pkg/ddl/index.go:onCreateIndex`

The `reorg` routing flag is decided at submission time:

- Insert path: `pkg/ddl/job_submitter.go:insertDDLJobs2Table` (`jobW.MayNeedReorg()` → `mysql.tidb_ddl_job.reorg`)

## State machine: index visibility (online DDL)

The add-index job drives an **index state** and a corresponding **job schema state**. The core transitions happen in `pkg/ddl/index.go:onCreateIndex`:

- `StateNone` → `StateDeleteOnly`
- `StateDeleteOnly` → `StateWriteOnly`
- `StateWriteOnly` → `StateWriteReorganization` (reorg/backfill)
- `StateWriteReorganization` → `StatePublic`

The job records the corresponding “schema state” on `job.SchemaState` (e.g. `StateDeleteOnly`, `StateWriteOnly`, `StateWriteReorganization`) so other parts of the framework can reason about compatibility windows.

At each boundary, the worker updates table metadata and schema version so all nodes observe the same compatibility window before the next step.

## Replacing a primary key in one statement

`ALTER TABLE ... DROP PRIMARY KEY, ADD PRIMARY KEY (...)` (in either order) is checked up front by `pkg/ddl/executor.go:checkReplacePrimaryKeyInOneStatement`:

- Clustered primary key (`PKIsHandle` or `IsCommonHandle`): rejected with `ErrUnsupportedModifyPrimaryKey`. The key is the row handle, so replacing it rewrites every row and index key; no online table-rebuild path exists.
- Partitioned table: rejected; run the two clauses as separate statements.
- Nonclustered primary key: a multi-schema change with an `ActionDropPrimaryKey` sub-job and an `ActionAddPrimaryKey` sub-job. Sub-jobs find their index by name, so the new key is built as `replacingPrimaryKeyName` while the old `PRIMARY` index still exists, and both indexes have `Primary` set until the old one is removed.
  - The new key becomes public in the same schema version in which the old key stops being public. In that version, `publishReplacingPrimaryKey` swaps the names and positions of the two keys, so `PRIMARY` (for example in `USE INDEX (PRIMARY)` and `SHOW INDEX`) and `GetPrimaryKey`/`FindPrimaryIndex` always refer to the public key.
  - The old key is the index named `PRIMARY` before the swap, and the one with the temporary name and the smaller index ID after it (`findPrimaryKeyToDrop`). The drop sub-job looks it up in every step, because the keys swap their names while the sub-job runs.
  - `multiSchemaPlanner.buildGraph` adds no name-release edge between the two clauses, because the new key does not take the `PRIMARY` name until it is published. The sub-jobs keep the clause order of the statement unless another dependency, such as an added column in the new key, reorders them.
  - Another DDL job can change the table after the statement is submitted. If the table has no `PRIMARY` key when the add sub-job starts, `checkAndBuildIndexInfo` cancels the statement with `ErrCantDropFieldOrKey`, so the drop sub-job never finds only the new key. If the other job replaced the primary key, the statement replaces that new key.
  - A duplicate entry found by backfill is reported for `PRIMARY` (`renameReplacingPrimaryKeyInDupErr`). If the add sub-job fails or is cancelled before it becomes public, the multi-schema rollback keeps the old key.

## Reorg stage = backfill + optional ANALYZE

`StateWriteReorganization` is not “just backfill”. In `pkg/ddl/index.go:onCreateIndex`, the worker:

1. Runs reorg/backfill until done: `pkg/ddl/index.go:doReorgWorkForCreateIndex`
2. Decides whether to run `ANALYZE` (based on job vars and job context):
   - State machine: `job.ReorgMeta.AnalyzeState` (see `pkg/ddl/index.go:onCreateIndex`)
   - Execution: `pkg/ddl/index.go:startAnalyzeAndWait`

Only after analyze is **done/skipped/timeout/failed** does the worker finalize the index to `StatePublic` and finish the job. The worker waits for the analyze with no time limit; `timeout` occurs only in jobs from earlier versions. If the job finishes first, for example after a cancel, the worker stops the analyze (`pkg/ddl/ddl.go:removeJobCtx`). The analyze scans with the `tidb_distsql_scan_concurrency` of the session that submitted the DDL, which the job records, not with `tidb_sysproc_scan_concurrency`. Jobs from earlier versions do not record it and use the default, 15.

## Reorg meta: what controls backfill mode

Before the job is submitted, add index initializes `job.ReorgMeta` from global/session variables:

- Implementation: `pkg/ddl/reorg_util.go:initJobReorgMetaFromVariables`
- Key toggles:
  - `tidb_ddl_enable_fast_reorg` (`vardef.EnableFastReorg`)
  - `tidb_enable_dist_task` (`vardef.EnableDistTask`) — **requires** fast reorg; otherwise the job rejects (`ErrUnsupportedDistTask`)

`job.ReorgMeta` also carries persisted reorg parameters (concurrency, batch size, max write speed) and (for dist-task) target scope / max node count.

## Raising concurrency for a Classic DXF index build

**Only raise these limits during an offline maintenance window with application traffic stopped.** Keep application traffic off until you restore both limits and the batch has drained. TiDB does not check for application traffic before applying either setting.

TiDB applies `tidb_ddl_reorg_task_concurrency_limit` (0–128) to **all** reorg jobs, including local index builds and materialized view creation. `tidb_dxf_task_concurrency_limit` (0–1000) applies independently to all DXF tasks, including imports. Each scheduler uses the larger of its normal limit and the configured value. Both default to 0.

Account for load on the DDL owner before choosing a batch size.

- Avoid overlapping the batch with local reorg jobs. Local ingest readers and writers share the DDL owner's pool of up to 1024 sessions. Too many concurrent local builds can exhaust the pool and stall DDL. The DXF task limit cannot protect that pool.
- For **unique indexes with DXF local sorting**, the DDL owner checks for duplicates on TiKV after distributed backfill. Each job can check up to twice its `tidb_ddl_reorg_worker_cnt` Regions concurrently, outside DXF slot accounting. Start with a smaller batch of unique indexes and monitor the owner and TiKV during this phase. Non-unique indexes and DXF global sorting skip this owner-side check.
- With `tidb_stats_update_during_ddl = ON` and `tidb_analyze_version = 2`, the owner can run `ANALYZE` after backfill on non-partitioned tables, even for non-unique indexes. These scans run outside DXF slot accounting. Each job uses the submitting session's `tidb_distsql_scan_concurrency` (default 15). If statistics can wait, keep `tidb_stats_update_during_ddl` at its default of `OFF` for the batch. Otherwise, allow for overlapping scans when sizing the batch.

1. Record the persisted values of both flags and both limits from `mysql.global_variables` for use in step 5. A TiDB instance can still report an older value through `@@GLOBAL` while a change is propagating. If a variable has no row, record `DEFAULT` for it.

   Check both the DDL and DXF queues. `ADMIN SHOW DDL JOBS` does not list independent DXF tasks such as `IMPORT INTO`. Raising the DXF limit can start queued imports even when application traffic has stopped.

   ```sql
   SELECT variable_name, variable_value
   FROM mysql.global_variables
   WHERE variable_name IN (
       'tidb_ddl_enable_fast_reorg', 'tidb_enable_dist_task',
       'tidb_ddl_reorg_task_concurrency_limit', 'tidb_dxf_task_concurrency_limit'
   );
   ADMIN SHOW DDL JOBS;
   SELECT type, state, COUNT(*) FROM mysql.tidb_global_task GROUP BY type, state;
   ```

2. Enable fast reorg and DXF before submitting new index builds. Changing these flags does not convert existing jobs.

   ```sql
   SET GLOBAL tidb_ddl_enable_fast_reorg = ON;
   SET GLOBAL tidb_enable_dist_task = ON;
   ```

3. Global changes propagate asynchronously. Run the following query in **each submitting connection**, including after reconnecting. Record the session settings and wait until both global flags read `1` on every connection before raising the limits or submitting jobs.

   ```sql
   SELECT @@GLOBAL.tidb_ddl_enable_fast_reorg, @@GLOBAL.tidb_enable_dist_task,
          @@SESSION.tidb_ddl_reorg_worker_cnt, @@SESSION.tidb_max_dist_task_nodes,
          @@SESSION.tidb_stats_update_during_ddl, @@SESSION.tidb_analyze_version,
          @@SESSION.tidb_distsql_scan_concurrency;
   ```

   For example, on 16 eligible TiDB nodes with 64 CPU cores each, apply these settings in each submitting session. By default, a DXF task can use multiple nodes and consume slots on each. Optionally limit each task to one node to favor more independent builds at once. This can increase the time for an individual build.

   ```sql
   SET SESSION tidb_ddl_reorg_worker_cnt = 16;
   SET SESSION tidb_max_dist_task_nodes = 1;
   ```

4. Run a representative build at normal concurrency first. Once the backfill mode is selected, check `COMMENTS` in `ADMIN SHOW DDL JOBS` for both `ingest` and `DXF`. An `ingest` label alone means local ingest. The `cloud` label is optional.

   For **DXF local sorting** (`ingest, DXF` without `cloud`), monitor free space on each eligible TiDB node's ingest volume before and during the batch. When the read-index step starts, free space must exceed 10% of the volume's capacity plus 2 GiB per runtime slot. TiDB caps the extra allowance at `tidb_ddl_disk_quota`. Four 16-slot tasks can all pass with just over 32 GiB above the 10% threshold because the check reserves no space. If earlier tasks consume that headroom, a later index build can fail without retrying.

   Recheck both queues from step 1. Let local or unidentified reorg jobs and competing DXF tasks finish before raising the limits. For a batch of DXF index builds only, **raise both limits to the same value**, increasing them gradually as resources permit. Raise the DXF limit first, then the DDL limit.

   When fewer schedulers are active than the effective DXF limit, each round scans the front of the queue. The scan covers up to twice the effective limit and includes other DXF workloads. For example, with 64 unfinished tasks and a DXF limit of 24, DXF checks the first 48. If all slots are busy, pause or cancel requests for tasks farther back can wait until earlier tasks finish.

   With one node per task and 16 slots per task, the example targets 64 concurrent builds across the cluster, or four per node on average. Available slots and job conflicts determine actual placement and concurrency.

   ```sql
   SET GLOBAL tidb_dxf_task_concurrency_limit = 64;
   SET GLOBAL tidb_ddl_reorg_task_concurrency_limit = 64;
   ```

5. If local jobs appear, resource pressure rises, or the batch ends, stop submitting jobs and restore the DDL and DXF limits recorded in step 1. The following example assumes both limits were `0`.

   ```sql
   SET GLOBAL tidb_ddl_reorg_task_concurrency_limit = 0;
   SET GLOBAL tidb_dxf_task_concurrency_limit = 0;
   ```

   Lowering the limits does not cancel running jobs. The DDL owner keeps the expanded worker pool and any sessions held by its workers until it gives up ownership or shuts down.

   Wait for the full batch, including any duplicate checks and `ANALYZE` operations, to finish. Use `SET GLOBAL` to restore any flags changed in step 2 to the values recorded in step 1, restoring `tidb_enable_dist_task` before `tidb_ddl_enable_fast_reorg`. Restore the session settings recorded in step 3 on each reused connection.

   Rerun the `mysql.global_variables` query from step 1 and confirm that both flags and both limits match the recorded values. For any variable recorded as `DEFAULT`, expect `ON` for a flag or `0` for a limit.

   Before resuming application traffic, allow at least 30 seconds after the last `SET GLOBAL` for the changes to propagate. TiDB refreshes its system variable cache on etcd notifications and uses a 30-second fallback timer. Propagation can take longer if a refresh is delayed or fails.

   **Optional per-instance check.** If you need to confirm propagation before resuming traffic, run the following query directly on each TiDB instance. Check that all four values match the restored settings. The query returns `1` for `ON` and `0` for `OFF`.

   ```sql
   SELECT @@GLOBAL.tidb_ddl_enable_fast_reorg, @@GLOBAL.tidb_enable_dist_task,
          @@GLOBAL.tidb_ddl_reorg_task_concurrency_limit, @@GLOBAL.tidb_dxf_task_concurrency_limit;
   ```

## Choosing a backfill process (txn vs txn-merge vs ingest)

The reorg/backfill implementation picks a reorg type once and persists it in `job.ReorgMeta.ReorgTp`:

- Selection logic: `pkg/ddl/index.go:pickBackfillType`

High level:

- If fast reorg is **disabled** → `ReorgTypeTxn` (traditional transactional backfill)
- If fast reorg is **enabled**:
  - If ingest/Lightning environment is available → `ReorgTypeIngest`
  - Else → fallback to `ReorgTypeTxnMerge` (still a fast-reorg pipeline, without Lightning)

The reorg loop itself is coordinated from `pkg/ddl/index.go:doReorgWorkForCreateIndex`.

## Backfill-merge process (temporary index + BackfillState)

Fast-reorg pipelines use a **backfill-merge** state machine persisted on the index (`IndexInfo.BackfillState`):

- Definition and semantics: `pkg/meta/model/reorg.go:BackfillState`
- Driver: `pkg/ddl/index.go:doReorgWorkForCreateIndex`

States:

- `BackfillStateRunning`: backfill is running; writes/deletes are redirected to (or maintained in) a *temporary index*.
- `BackfillStateReadyToMerge`: temp index is ready; **publish this state** so all TiDB nodes start copying writes/deletes for merge safety.
- `BackfillStateMerging`: merge temp index records back to the origin index.
- `BackfillStateInapplicable`: exit the backfill-merge process (and prevent double-write on the temp path).

This state machine exists to keep correctness under: cross-node schema propagation, online writes during backfill, retries, and owner transfer.

## Persistence: where “progress” lives

For resumability (owner transfer/retry), progress must be persisted. Add index uses:

- Job record: `mysql.tidb_ddl_job` (`job_meta`, `reorg`, `processing`)
- Reorg handle table: `mysql.tidb_ddl_reorg` (range + element + reorg meta)
  - Access helpers: `pkg/ddl/job_scheduler.go:getDDLReorgHandle`, `pkg/ddl/job_scheduler.go:initDDLReorgHandle`, `pkg/ddl/job_scheduler.go:deleteDDLReorgHandle`

If you change what’s stored for reorg/backfill, ensure it’s:

- encoded/decoded compatibly across job versions,
- written transactionally with the step’s meta updates,
- sufficient to continue without re-scanning from zero.

## Failure, cancellation, rollback (what to keep invariant)

Add index must be safe under partial failure and retries:

- A job step may be re-run (owner transfer, retryable errors). Treat each step as **idempotent**.
- If backfill fails with non-retryable error (including duplicate key in ingest), the code may convert to rollback:
  - See rollback conversion usage in `pkg/ddl/index.go` (e.g. `convertAddIdxJob2RollbackJob` call sites).

When adding new fast-reorg/ingest behavior, also verify rollback paths don’t leak temp index artifacts and that `BackfillState` transitions remain monotonic and persisted.

## Practical debugging anchors

SQL:

- `ADMIN SHOW DDL JOBS`
- `ADMIN SHOW DDL JOB QUERIES`
- `ADMIN CANCEL DDL JOBS <job_id>`

Tables:

- `mysql.tidb_ddl_job` (queue)
- `mysql.tidb_ddl_history` (history)
- `mysql.tidb_ddl_reorg` (reorg handle/progress)

Code:

- Job creation and args: `pkg/ddl/executor.go:createIndex`
- State transitions: `pkg/ddl/index.go:onCreateIndex`
- Reorg/backfill loop: `pkg/ddl/index.go:doReorgWorkForCreateIndex`
- Ingest backend: `pkg/ddl/ingest/*` (see also `docs/design/2022-06-07-adding-index-acceleration.md`)

## Common pitfalls checklist (before you send a PR)

- Backfill progress or `BackfillState` not persisted → reorg restarts or double-writes after retry.
- Missed schema sync boundary when transitioning index states → nodes observe incompatible DML rules.
- Job args incompatibility across versions (v1/v2) → existing jobs can’t be decoded after upgrade/downgrade.
- Adding a partial index requires fast reorg to be enabled. The supported backfill paths are ingest and `ReorgTypeTxnMerge` on standalone TiDB backed by unistore. The standalone transactional path rejects `TIMESTAMP` comparison predicates before publishing the index because backfill and DML can use different time zones; `IS NULL` and `IS NOT NULL` predicates remain supported. Transactional backfill evaluates each supported index predicate against the decoded row, including default column values.
