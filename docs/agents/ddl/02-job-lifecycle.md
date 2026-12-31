# DDL Job Lifecycle (state machine, versions, schema sync, owner failover)

This doc focuses on the persistent “job” as the unit of DDL execution.

## Job record and versions

DDL jobs are persisted as `model.Job` (`pkg/meta/model/job.go`).

- The job record is durable: it lives in system tables and survives owner transfer / restart.
- Job arguments have *versions*:
  - `JobVersion1`: legacy, args stored as an untyped array (pre-v8.4.0).
  - `JobVersion2`: typed args structs (from v8.4.0).
  - See `pkg/meta/model/job.go` (`type JobVersion`, `JobVersion1`, `JobVersion2`, `GetJobVerInUse`).

**Practical implication for developers:** when adding/changing job arguments, check whether the job type is already migrated to v2; ensure decoding/encoding is compatible and test both versions if needed.

## Job state vs schema state

There are two related but distinct “state” dimensions:

1. **Job state** (conceptually): whether the job is running/rolling back/done, etc.  
   Implemented by `model.JobState` and helper methods like `job.IsRunning()` / `job.IsRollingback()`.

2. **Schema state** (online DDL state machine): how visible the schema change is to SQL.  
   For many DDLs, the state sequence follows (simplified):

   - `none`
   - `delete only`
   - `write only`
   - `reorg` (reorganization / backfill)
   - `public`

The submitter-side wait loop assumes this simplified sequence (see the comment in `pkg/ddl/executor.go:DoDDLJobWrapper`).

**Why schema states exist:** to keep DML and queries safe while the schema is changing, by gradually changing allowed operations and ensuring all nodes see each transition before the next.

## Owner election and failover (why “job-based” matters)

- Only the **DDL owner** runs scheduler + workers (`pkg/ddl/job_scheduler.go:OnBecomeOwner`).
- Non-owners can still accept DDL statements: they create jobs and submit them.
- If the owner changes mid-job:
  - the new owner reloads runnable jobs from system tables,
  - continues from the persisted job state/progress.

**Developer implication:** each job step must be:

- idempotent (safe to retry),
- resumable (persist progress needed for the next step),
- safe under partial failures (e.g., crash after meta write but before schema sync).

Internal SQL can move earlier metadata writes out of the current statement buffer
(so `sess.Reset()` alone cannot discard them). All DDL actions run under the
unified step-boundary contract (`stepSavepoint` and `stepOutcome` in
`pkg/ddl/step_savepoint.go`): before `runOneJobStep`, `transitOneJobStep`
captures a `MemDBCheckpoint` (when `txn.Len() == 0`), `TransactionContext`
savepoint, and immutable entry job bytes. On error, cancellation, or panic,
`applyStepOutcome` discards uncommitted and statement-committed writes — either
in-place on the same optimistic TSO or by rolling back, reopening, and verifying
`checkJobMetaUnchanged` — and restores a fresh `*model.Job` baseline from the
captured bytes. Rollback converters that intentionally publish rollback metadata
and a schema version before returning their trigger error explicitly opt into
keeping those writes via `keepRollbackTransition`.

Restoring the entry baseline preserves error accounting, standalone reorg row
counts, durable `ReorgMeta` choices (`UseCloudStorage`, terminal `AnalyzeState`
transitions, and retryable reorg warnings), `ErrDDLReorgElementNotExist`
handle-recreation resets, and cancellation or non-panicked rollback state
transitions. When a multi-schema rollback or non-revertible step panics, the worker discards its partial writes
and keeps retrying from the persisted state even past the DDL error limit, so
pending rollback cleanup and irreversible roll-forward work are never abandoned
with residual non-public metadata.

`ALTER SCHEMA ... READ ONLY` retains `StatePendingReadOnly` after a failed or
panicked step so `rollbackModifySchemaReadOnly` can distinguish a job that
attempted a metadata change from a job cancelled while queued.

If a partition-affinity table has gained partitions since job submission,
TRUNCATE TABLE first reserves the missing replacement IDs and persists them
with the job in one transaction, before any external group creation. Retries
and cancellation reload these IDs from the committed job arguments.

Rolling back the DDL transaction does not undo changes a step has made in PD.
Affinity groups of tables and partitions follow two rules:

- Groups that the new metadata replaces stay until the job commits as done.
  `ALTER TABLE ... AFFINITY` deletes the old groups in the done-job branch of
  `transitOneJobStep`. `DROP TABLE` (including materialized views and logs),
  `DROP DATABASE`, `TRUNCATE TABLE`, `TRUNCATE PARTITION`, and materialized view
  out-of-place cutover defer deletion until `GCWorker.doGCAffinityGroups` runs
  after the GC safe point. Single-table jobs rebuild group IDs from the finished
  job's table and partition metadata. `DROP DATABASE` records tri-state
  `HasAffinityTables` (`*bool`) alongside `AllDroppedTableIDs`: explicitly
  `false` skips PD affinity listing altogether, while `true` and `nil` (for
  example after an older DDL owner re-encodes `DropSchemaArgs` without the
  flag) list the PD affinity groups of the current keyspace via
  `affinity.GetGroupsByPrefix` (older PD ignores the prefix and returns all
  groups), filter locally by keyspace and `AllDroppedTableIDs`, and keep
  `mysql.gc_delete_range` rows pending on transient PD errors so later GC
  passes retry and delete every retired group. Keeping retired groups until GC
  allows `RECOVER` and `FLASHBACK` within the GC window to retain both the
  groups and their PD balance policies. During a rolling upgrade, if an older
  GC leader consumes `mysql.gc_delete_range` rows without deleting retired PD
  affinity groups, any unused retired groups left behind in PD (as well as
  active groups missing in PD) are later reconciled by the DDL owner's
  background affinity reconciler (`pkg/ddl/affinity_reconcile.go`). Groups that
  this reconciler creates use the default balance policy.
- When a CREATE TABLE, materialized view shadow creation, batch create,
  TRUNCATE TABLE, TRUNCATE PARTITION, or ALTER TABLE ... AFFINITY job ends
  cancelled, `deleteAffinityGroupsOfCancelledJob` runs before cancellation commits. It
  deletes groups identified by the job arguments that the metadata in that
  transaction does not use. If the job-row write returns `kv.ErrEntryTooLarge`,
  the worker rolls back the step and runs the same cleanup in the new
  transaction that records the cancellation. For truncate jobs, cleanup reads
  the arguments from before the job-row update so it can find the replacement
  IDs even if encoding wrote finished arguments. The history entry still uses
  the encoded job arguments when they fit; if recording a cancelled job in
  history still hits `kv.ErrEntryTooLarge` after cleanup has run,
  `AddHistoryDDLJob` compacts or clears the job arguments (retaining compact
  `NewMLogID` args for cancelled `ActionMViewRefreshOutOfPlaceCutover` jobs so
  deferred placement GC can still clean up the replacement log, while
  `GetRenameTableArgs` rejects null V2 args so `ADMIN SHOW DDL JOBS` and
  `INFORMATION_SCHEMA.DDL_JOBS` fall back to `job.TableName`) and retries so
  cancellation stays bounded. For partition truncation, cleanup preserves groups
  for IDs already in committed definitions.
  The helper covers PD committing only part of a creation request, groups left
  by an earlier attempt, and cancellation by `ADMIN CANCEL DDL JOBS` or the
  error count limit.
  PD deletion is best effort and uses a 10-second timeout from the DDL owner's
  context. If deletion fails or times out, the worker logs the failure and
  continues cancellation; any leftover orphan groups in PD are later reclaimed
  by the DDL owner's background affinity reconciler (`pkg/ddl/affinity_reconcile.go`).

The affinity groups of an affinity table group (`pkg/ddl/affinity_table_group.go`)
belong to no table, so the reconciler and GC do not touch them. The jobs clean up
themselves:

- `CREATE AFFINITY TABLE GROUP` reserves its physical IDs when the job is
  submitted. The owner creates the PD groups in one step, reads them back, and
  then publishes the metadata. `skip_exist_check` only compares IDs, so the owner
  compares the key ranges from the region label rules. Cancellation, the error
  count limit, a range conflict, or a request that PD rejects moves the job to
  `JobStateRollingback`, because a cancelled job never runs again. The rollback
  step deletes only groups whose ID and range both match. It retries transient PD
  errors without a limit and keeps the error that started the rollback as the
  job result.
- Creating a member table (`CREATE TABLE ... AFFINITY TABLE GROUP = g`) takes a
  member slot in the transaction that submits the job. The slot determines the
  partition IDs, while the table ID is an ordinary global ID. Slots are never
  returned, even if the job is cancelled. Such a job is submitted alone, so it is
  not merged by fast create table, and `BatchCreateTableWithInfo` rejects member
  tables. It depends on the group in shared mode, and the
  owner checks the group and the partition IDs again. A member has no PD groups of
  its own, so the table affinity paths above, including the reconciler, skip it.
- `DROP AFFINITY TABLE GROUP` fails while the group has member tables. It can be
  cancelled while the group is public. Its second step runs in the delete-only state: it deletes the PD groups by ID,
  checks that they are gone, and removes the metadata. Errors in this state are
  retried until the job finishes.
- `RECOVER TABLE`, `FLASHBACK TABLE`, and `FLASHBACK DATABASE` check each
  historical member table by its `GroupID` on the owner (`recoverTable`).
  `RecoverTable` takes a shared dependency on the table's group name, while
  `RecoverSchema` takes a shared wildcard dependency (`AffinityTableGroup: "*"`)
  so it serializes against concurrent `DROP AFFINITY TABLE GROUP` jobs even
  when `LoadTablesOnExecute` defers loading table definitions until execution.
  If the group is still `StatePublic`, the table is recovered as a member with
  its original physical partition IDs (verified per ordinal against `NextSlot`,
  without requiring all partitions to share one slot and without consuming a new
  slot). If the group is missing or `StateDeleteOnly`, `TableInfo.Affinity` is
  cleared so the table is recovered as a regular HASH-partitioned table with its
  physical IDs and data intact, and a bounded `job.Warning` is propagated to the
  submitting session.

## Schema version + diff and cluster-wide synchronization

After schema changes, TiDB relies on a global schema version + per-job synchronization to coordinate all nodes.

Key pieces:

- Global version update + wait: `pkg/ddl/job_worker.go:updateGlobalVersionAndWaitSynced`
- Waiting logic: `pkg/ddl/schema_version.go:waitVersionSynced`
- Sync mechanism: `pkg/ddl/schemaver/syncer.go` (`Syncer.WaitVersionSynced`)

At a high level:

1. Owner updates global schema version in etcd (`OwnerUpdateGlobalVersion`).
2. Followers watch global schema version, reload InfoSchema, and report their own versions (`UpdateSelfVersion`).
3. Owner waits until all relevant followers report version ≥ target (`WaitVersionSynced`).

When MDL is disabled, some paths fall back to lease-based waiting (see `waitVersionSyncedWithoutMDL` in `pkg/ddl/schema_version.go`).

## Job tables and storage access

DDL job persistence is backed by system tables under `mysql.*` (job queue, history, MDL info, …).

The storage access layer is abstracted by `pkg/ddl/systable/manager.go` (`type Manager`), used by scheduler/worker to read job and MDL information.

**Tip:** if you need to change how jobs are stored/loaded, start from `systable.Manager` and track call sites from scheduler/worker.

## Waiting and notifications back to SQL sessions

The submitting session waits in `pkg/ddl/executor.go:DoDDLJobWrapper` via:

- A per-job notification channel stored in `ddlJobDoneChMap` (wired in `pkg/ddl/ddl.go:NewDDL`).
- A ticker polling loop as a fallback.

This dual approach is important:

- The in-process channel makes owner-local jobs return quickly without waiting for the next polling tick.
- Polling is required for cross-node execution (submitter is not owner), and also covers cases where in-process notifications can’t be delivered (e.g. owner transfer).

## Common lifecycle pitfalls (checklist)

- Job args not persisted / not decodable after restart → owner failover breaks the DDL.
- Meta change committed but global schema version not updated → followers don’t reload; SQL sees inconsistent schema.
- Schema version updated but `WaitVersionSynced` skipped incorrectly → nodes observe incompatible states.
- Reorg progress not persisted → reorg restarts from scratch after retry.
