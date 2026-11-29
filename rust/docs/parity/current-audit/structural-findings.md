# Structural findings register

Where the Rust rewrite's structure still differs from the Go owner it ports.
Re-audited against the tree on 2026-11-23; the [JSON register](structural-findings.json) holds the same
rows. A repaired finding is removed, not kept. The method and the live probes behind the rows
are in [structural-audit-2026-11-23.md](structural-audit-2026-11-23.md).

**3 unresolved: 3 open, 0 partial.**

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

T28, T32, T33 (2026-11-29/30): Rust takes a lock where Go hands a pointer to one goroutine at a time. Found by `rust/scripts/go-lock-audit.py` (each mutex field on the statement path against its Go field) and confirmed by reading both sides.

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
| T28 | open | Go shares a pointer that one goroutine at a time uses; the Rust ports share the same object and need interior mutability for it: `CorrelatedColumn.data` (`Arc<RwLock<Datum>>`), an aliased chunk column (`ColumnSlot::Shared`, `RwLock<Column>`), `StmtContextData`'s per-statement fields (`last_insert_id`, `current_insert_values`, `row_id_shards`, `retry_auto_ids`, `reserved_row_id_alloc`, `rand_seeded`, `result_write_chunk`, ...), the shuffle receiver the planner stub and the worker tree both hold, the MV recompute worker slots, `HashAggRuntimeStats.partial_stats` / `final_stats` (Go appends in `Open`; each worker then owns its `*AggWorkerStat`), the unistore cop handler's range `counts` (`Rc<RefCell<RangeCounts>>`; Go aliases one `[]int64` between the builder and the scan). The structure is Go's; a scalar field can take an atomic, the rest a lock, unless the single-goroutine discipline is expressed with `unsafe`. | `expression.CorrelatedColumn`, `chunk.Chunk.MakeRef`, `stmtctx.StatementContext`, `executor.shuffleReceiver`, `mvdeltamergeagg.MinMaxRecomputeSingleRowWorker`, `aggregate.HashAggRuntimeStats`, unistore `cophandler` scan executors |
| T32 | open | Each snapshot read locks `ClusterTableStorage.snapshot: Arc<Mutex<dyn ClusterSnapshot>>` for the whole RPC, because `ClusterSnapshot` reads take `&mut self` and the real one reads through client-rust `Transaction` (`get`/`batch_get_with_options`/`scan`, all `&mut`), whose snapshot settings and cache live in the transaction. Go's `KVTxn` holds a `*txnsnapshot.KVSnapshot` that concurrent readers share: its reads are pointer-receiver methods taking only `KVSnapshot.mu` (options, cache) briefly. Client-rust's `KvSnapshot` ports it for point reads only. | client-go `txnsnapshot.KVSnapshot` (`snapshot.go`, `scan.go`), `KVTxn.GetSnapshot`, `driver/txn.tikvSnapshot` |
| T33 | open | Go runs each arbitration round under one `execMu` (`tick`), and the round state lives under it: `privilegedEntry`, `underKill`, `underCancel`, `entryMap.quotaShards` ("controlled by arbitrator") and each entry's `arbitratorMu` ("mutable for arbitrator"). Rust keeps `exec_mu` but gives each of these its own lock taken inside the round (`MemArbitrator.privileged_entry` / `under_kill` / `under_cancel`, `EntryMap.quota_shards`, `RootPoolEntry.arbitrator_mu`). `MemArbitrator.actions` / `await_free` are set under `controlMu` before the goroutine starts and read without a lock; `ArbitrationContext.arbitrate_helper` is immutable after `NewArbitrationContext` (the Rust setter serves tests). | `util/memory.MemArbitrator`, `rootPoolEntry`, `entryMap`, `ArbitrationContext` |

### Domain and process services

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Statistics

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
