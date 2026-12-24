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
| Run queues have priority classes. | `tidb-goruntime/src/proc.rs` | Orders the runtime's own work. | Not measured apart from the run queue it came with. | `9fa3d32535` |
| Active start timestamps are registered in 32 shards; Go reads every session's start time. | `ACTIVE_START_TS` | One lock for every connection cost 15 us per read-only transaction. | Those 15 us. | `692f06cb7c` |
| A session's statement contexts are a free list; Go alternates between two. | `CachedStmtCtxPool` | A context the process list still reads made every later statement build its own. | Prepared point read: 119 to 106 allocations. | `c4ce25a9f4` |
| The reader of an unordered coprocessor read does one worker's part; Go starts a goroutine per task. | cop runtime in `tidb-copr` | The reader has nothing to take until the first response. | Not measured alone yet. | `3d29165a14` |
