# Structural findings register

Where the Rust rewrite's structure still differs from the Go owner it ports.
Re-audited against the tree on 2026-11-23; the [JSON register](structural-findings.json) holds the same
rows. A repaired finding is removed, not kept. The method and the live probes behind the rows
are in [structural-audit-2026-11-23.md](structural-audit-2026-11-23.md).

**8 unresolved: 8 open, 0 partial.**

A row states the remaining gap only.

## Unresolved


### Structure: Go's shape before more ports

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### System tables and startup

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Privileges, wire and administration

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### DDL

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Planner and bindings

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Executor, DML and expressions

T26-T33 (2026-11-29): Rust takes a lock where Go hands a pointer to one goroutine at a time, or checks where Go does not. Found by `rust/scripts/go-lock-audit.py` (each mutex field on the statement path against its Go field) and confirmed by reading both sides.

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
| T26 | open | An executor's child sits behind `Arc<Mutex<Box<dyn Executor>>>` and every `Next` locks it: `HashAggExec.child` (the serial path too), `UnionExec.children`, `ParallelNestedLoopApplyExec.outer_exec`, `MinMaxRecomputeSingleRowWorker.exec`, `ProbeFetcher.source`, the index-join inner `IndexLookupSource` (`IndexLookUpJoin`, `IndexNestedLoopHashJoin`, `HashJoinInnerWorker`), `SharedShuffleReceiver.receiver`. Go hands the executor to one goroutine at a time and never locks it; the owner moves it to the worker and takes it back after the wait. | `executor.HashAggExec`, `unionexec.UnionExec`, `executor.ParallelNestedLoopApplyExec`, `join.IndexLookUpJoin`, `executor.ShuffleExec` |
| T27 | open | Chunks passed between threads live inside a `Mutex`: `ProjectionOutput.chk` (Go sends `*chunk.Chunk` through `inputCh`/`outputCh`; the receiver owns it), `StmtContextData.result_write_chunk`. | `executor.projectionOutput`, `executor.projectionInput` |
| T28 | open | `CorrelatedColumn.data` is `Arc<RwLock<Datum>>`, locked on every set and every evaluation. Go's is `*types.Datum`; a parallel apply gives each worker its own inner plan and correlated columns (`ParallelNestedLoopApplyExec.corCols[i]`). | `expression.CorrelatedColumn`, `executor.ParallelNestedLoopApplyExec` |
| T29 | open | A column aliased between chunks (`MakeRef`, `SwapColumn`, a projection's column evaluator) becomes `ColumnSlot::Shared(Arc<SharedOwner { RwLock<Column> }>)`, read-locked on every access. Go shares the `*Column` pointer. | `chunk.Chunk.MakeRef`, `chunk.Column` |
| T30 | open | Session-owned statement fields sit behind `Arc<Mutex<_>>` in `StmtContextData` / `StmtSessionVars` and are locked per row: `last_insert_id`, `current_insert_values`, `row_id_shards`, `retry_auto_ids`, `reserved_row_id_alloc`, `rand_seeded`, `table_runtime_statistics`, `block_as_names`, `telemetry_info`, `skip_plan_cache_reason`. Go keeps them as plain `StatementContext` / `SessionVars` fields; its `mu` guards warnings and the row counters only. | `stmtctx.StatementContext`, `variable.SessionVars` |
| T31 | open | Each staged write takes two locks, `MutationBuffer.state` and then the bound native access, which locks `SessionTransactionState`. Each snapshot read locks `ClusterTableStorage.snapshot: Arc<Mutex<dyn ClusterSnapshot>>`. Go writes to the transaction's MemDB (one RWMutex, skipped while one goroutine owns it) and reads through the transaction's snapshot pointer. | `driver/txn.tikvTxn`, client-go `unionstore.MemDB`, `txnsnapshot.KVSnapshot` |
| T32 | open | Statement kill checks Go does not make: an up-front `memory.check()` in `ExpandExec.Next` and in each loop turn of `IndexMergeReaderExecutor.Next`. Go checks in `exec.Next` (`HandleSQLKillerSignal`, before and after) and inside `Tracker.Consume`; a check right after a `Consume` is the port of the latter and stays. | `exec.Next`, `memory.Tracker.Consume` |
| T33 | open | `ShuffleExec` serializes every splitter's evaluation behind one `Arc<Mutex<C>>` evaluation context. Go's splitter goroutines evaluate concurrently. | `executor.ShuffleExec`, `executor.partitionHashSplitter` |

### Domain and process services

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Statistics

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
