# Differences from Go made for performance

Go TiDB defines behaviour. This lists where the Rust server reaches the same
result by another mechanism because it is faster. None changes a SQL result, a
default or a protocol. Remove a row when its difference goes; add one, with a
reason and a measured gain, in the commit that makes a new difference. One
without a gain is removed.

Rules for performance work:

- No new `unsafe`, second code path or difference from Go without a measured
  gain and a written reason. Otherwise the simpler code stays.
- `GoPlain` holds only fields where a lock costs something measurable; a bool
  or an integer is an atomic.
- `#[inline(never)]` carries its reason on the same line or above it.

| Difference | Where | Why | Gain | Commit |
| --- | --- | --- | --- | --- |
| A goroutine stays on the worker it started on; Go moves goroutines between threads. | `tidb-goruntime/src/proc.rs` | Rust stacks hold values and thread-local addresses that must not change thread; a prototype that moved them crashed. | Needed for correctness. | `501f1f20ed` |
| Each worker has its own socket selector and its own TiKV connections; Go has one netpoller and shared connections. | `tidb-goruntime`, `tikv-client-rs` | With pinned goroutines a shared selector costs two thread wakes per packet. | Point select, 16 threads: 28.0k to 30.0k QPS. | `6a76bd74c5`, `c03cb4c5d8` |
| While goroutines queue for workers, all workers send through one shared pool per store. | `proc::saturated`, client `connection_thread` | A TiKV message costs about 45 us of CPU; sharing puts more requests in one. | Point select, 256 threads: 89.2k to 100.2k QPS. | `3b27602c65` |
| Run queues have priority classes. | `tidb-goruntime/src/proc.rs` | Internal SQL yields to user statements; a session runs at its resource group's `PRIORITY`. | read_write as text at 256 threads, builds not alternated: without them p99.9 180-344 ms and p99.99 253-390 (3 rounds); with them 123-204 and 140-240 (8 rounds, two builds). TPS within 2%. Weak evidence: the ranges of p99.9 overlap. | `9fa3d32535`, `04dfbb1226` |
| Active start timestamps are registered in 32 shards; Go reads every session's start time. | `ACTIVE_START_TS` | One lock for every connection cost 15 us per read-only transaction. | Those 15 us. | `692f06cb7c` |
| A session's statement contexts are a free list; Go alternates between two. | `CachedStmtCtxPool` | A context the process list still reads made every later statement build its own. | Prepared point read: 119 to 106 allocations. | `c4ce25a9f4` |

## Not ported yet

These do change what a user sees. Remove a row when it is ported.

| Go behaviour | Where in Go | What Rust does | What it needs |
| --- | --- | --- | --- |
| Batch DML: with `tidb_enable_batch_dml` and `tidb_batch_insert` / `tidb_batch_delete` on (all off by default), an autocommit INSERT ... SELECT or DELETE commits every `tidb_dml_batch_size` rows; a later failure is error 8119 and leaves the finished batches. | `doBatchInsert`, `doBatchDelete` | Accepts the variables and runs the statement as one transaction: all or nothing, and it can meet the transaction size limit. | A statement that can commit and reopen its transaction while its executor runs; today the executor holds the session exclusively. |
| ADD INDEX run by a NextGen service node reads through a session of the task's keyspace. | `backfillDistExecutor`, `TaskRuntime.SysSessionPool()` | Reads and writes the task's store, but takes the scan's start timestamp from a session of its own keyspace; timestamps are cluster-wide. | The task's session pool passed to the scan operator. |
