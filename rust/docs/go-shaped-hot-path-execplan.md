# Close the point-select gap structurally: client-go's read path and single-owner statement state

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).
It holds remaining work only; finished steps live in commit messages.

## Purpose / Big Picture

On the Azure testbed (16-vCPU Xeon Platinum 8573C TiDB pods, 3 TiKV, sysbench
`oltp_point_select`, 64 threads, 32 tables of 10M rows) Rust TiDB serves
54-58k queries per second where Go TiDB master serves 73-77k: 74-75% of Go.
Both are CPU-bound. Rust spends ~237 us of TiDB CPU per query (190 user, 44
kernel), Go ~177 (138 user, 39 kernel). Kernel time and TiKV batching are
the same (3.3-3.4 requests per BatchCommands message on both, measured on
the client and on TiKV), so the gap is ~52 us of user-space work per query.

That work has no single hotspot. A frame-pointer profile shows it spread
over the whole statement in two families:

1. The point Get through the vendored TiKV client costs ~44 us/q against
   Go's ~32 (`KVSnapshot.Get`). The Rust Get builds a request plan from
   generic combinators on every call (`Dispatch` -> `ResolveLock` ->
   `RetryableMultiRegion` -> `execute_once`), wraps it in trace and
   task-local futures, and bridges from the synchronous statement into async
   code (`safe_block_on`). client-go runs one plain loop.
2. Per-statement state is shared where Go's is owned. Go's session and
   `StmtCtx` are plain structs owned by the connection's goroutine. Ours
   keep per-statement data behind `Arc`, `Mutex` and atomics
   (`StmtContextData` has 81 `Arc` fields copied on write through
   `Arc::make_mut`). This surfaces as scattered costs: goroutine-runtime
   locks 3.6% of CPU (dozens of call sites, almost all uncontended),
   memmove 3.6%, malloc/free 2.8%, statement-context build ~12 us/q (Go
   4.4), executor build/open ~15 us/q.

After this plan, a point Get runs client-go's loop on the caller's goroutine
with no plan objects or futures on its normal path, and a statement's own
state is owned by its session the way Go's is. The observable result is
Rust's point-select throughput at or above Go's on the same testbed, with
fewer atomics, locks and allocations per query than Go.

## Terms

- Goroutine: a task of Rust TiDB's own runtime (`rust/crates/tidb-goruntime`).
  Goroutines are stackful (each runs on its own stack, `corosensei`), so
  ordinary synchronous code can park the goroutine and resume it later,
  exactly as a Go goroutine blocks. Nothing on a goroutine has to be `async`.
- client-go: Go TiKV client, the source of truth for the vendored Rust client
  `rust/third_party/tikv-client-rs`. The version Go master pins is in
  `tidb-wt/gomaster/go.mod` (`github.com/tikv/client-go/v2
  v2.0.8-0.20261209112022-04ee9c45a7b9`); its source is under
  `~/go/pkg/mod/github.com/tikv/client-go/v2@v2.0.8-0.20261209112022-04ee9c45a7b9`.
- `KVSnapshot.get`: client-go `txnkv/txnsnapshot/snapshot.go` (lines ~815-990
  of that version): build a `GetRequest` once, then loop: `LocateKey`,
  `ClientHelper.SendReqCtx`, on a region error `MayBackoffForRegionError` and
  retry, on a key error extract the lock, resolve it (`ResolveLocksWithOpts`)
  and back off for its TTL, otherwise return the value.
- Backoffer: client-go `retry.Backoffer`, the per-operation retry budget,
  passed by pointer. Rust `rust/third_party/tikv-client-rs/src/retry.rs`
  (`RetryBackoffer`), today shared as `Arc<tokio::sync::Mutex<..>>`.
- RegionRequestSender: client-go `internal/locate/region_request.go`, which
  picks the replica, sends, and handles region errors. Rust
  `rust/third_party/tikv-client-rs/src/region_request.rs`
  (`send_req_ctx_with_stats`, async).
- Batch client: the one gRPC stream per TiKV connection that carries many
  requests per message. Rust `src/store/batch.rs`; a request is queued with
  `enqueue` and its response arrives on a `oneshot` channel.
- StmtContext: `rust/crates/tidb-sessionctx/src/stmt_context.rs` (Go
  `stmtctx.StatementContext`), built per statement by
  `rust/crates/tidb-executor/src/stmt_ctx_build.rs`.
- Per-query counts: atomics, lock acquisitions and allocations one point
  select performs. These are the per-change measures (see Measuring); QPS
  drifts +-5% run to run on the testbed and is the per-milestone check.

## Measuring (read before changing anything)

The client alone, in process, stable to ~1% (run from the worktree root):

    cd rust/third_party/tikv-client-rs
    cargo test --release --lib bench_snapshot_get -- --ignored --nocapture --test-threads=1

It prints `bench_snapshot_get: median N ns` for one autocommit Get against a
mock store (no network). Baseline at the start of this plan: see Progress.

Per-query allocations: the bench-only counting allocator
(`tidb-jemalloc` feature `count-allocations`, `rust/docs/statement-weight-execplan.md`
names the alloc-site tooling). Atomics: perf uprobes on the
`__aarch64_*` helpers on an arm64 Linux build, or `perf stat -e
mem_inst_retired.lock_loads` on x86. Locks: the goroutine runtime counts
contended acquisitions (`golock::SPINS`, `PARKS`); total acquisitions need a
temporary counter in `golock::RawMutex::lock_at` (do not commit it).

Mac end to end: `tidb-wt/bench/bench.sh` with interleaved old/new runs, as
`rust/docs/statement-weight-execplan.md` describes.

Testbed (Azure; kubeconfig at `/Users/qiliu/projects/kubeconfig.yml`; the
helper scripts and their use are in the scratchpad notes of the session that
wrote this plan, and are simple Kubernetes exec/upload wrappers): build a
release binary on pod `tc-tidb-1` (Rocky 9; it needs `gcc gcc-c++ make cmake
perl git unzip openssl-devel pkgconf-pkg-config`, protoc 33.4 from the
official protobuf release, and rustup), copy it to
`/var/lib/tidb/log/rust/tidb-server` on `tc-tidb-2` (replace with `cp` to a
new name then `mv`, the running file is busy), and restart that container
(`kill 1` inside it). The operator is paused (`spec.paused: true` on
TidbCluster `tc`) and the start script in ConfigMap `tc-tidb-3934623` runs
that file when it exists; deleting the file and restarting returns the pod
to Go. Measure Rust on `tc-tidb-2` and Go on `tc-tidb-0` back to back with
`sysbench oltp_point_select --tables=32 --table-size=10000000 --threads=64
--time=60 --rand-type=uniform` from pod `benchtoolset-0`; report the ratio.
Profile with `perf record -F 999 -e cpu-clock -g -p 1` inside the pod (frame
pointers are on for Linux builds since commit ad2e93b67f).

## Plan of Work

Part A ports client-go's point read path. Part B makes statement state
single-owner. A is smaller, self-contained and measurable on its own, so it
lands first.

### Part A: client-go's `KVSnapshot.get`, synchronous, on the caller's goroutine

A1 (prototype, decides the shape). Write a synchronous `KvSnapshot::get`
loop in `src/transaction/kv_snapshot.rs` behind the existing entry point,
for the common case only (leader read, no interceptor, no runtime stats):
build the `GetRequest` once; look the region up in the region cache without
`async` (add the cache-only lookup that client-go's `LocateKey` does first;
fall back to the existing async PD path through `safe_block_on` on a miss);
queue the request on the store's batch client and park on its reply;
return the value. Measure `bench_snapshot_get` against the baseline. The
prototype answers two questions recorded in the Decision Log: how much of
the 44 us the plan/future layers cost (the expected answer is most of the
gap), and whether the batch client can be entered synchronously without a
`tokio` context (it uses `tokio::sync::oneshot`, whose receiver can be
waited on by parking the goroutine).

A2. Backoffer by `&mut`. Give `retry.rs` a Backoffer owned by the operation
and passed as `&mut`, as client-go passes `*Backoffer`; its sleeps park the
goroutine. Keep the `Arc<Mutex<..>>` form for the async callers that still
need it until they move.

A3. `RegionRequestSender.SendReqCtx`, synchronous. Port client-go
`internal/locate/region_request.go` `SendReqCtx` and its leader-read
replica selection and `onRegionError` handling as synchronous functions in
`src/region_request.rs`, reusing the existing pure helpers (error
classification, region-cache updates). Keep Go's names.

A4. The full `KVSnapshot.get` loop: region errors (`MayBackoffForRegionError`
and retry), key errors (`ExtractLockFromKeyErr`, `RecordResolvingLocks`,
`ResolveLocksWithOpts`, `BackoffWithMaxSleepTxnLockFast`, the autocommit
MaxTS lock-skipping rule), stale reads, replica-read adjuster, interceptors,
runtime stats, `CheckVisibility`, the snapshot cache update. Lock resolution
is rare; it may call the existing async resolver through `safe_block_on`.

A5. Switch `KvSnapshot::get` and `Transaction::get` to the loop and delete
the `PointGet` request-plan code for Get. Run the client's own suite in the
upstream clone (the TiDB workspace never compiles the vendored client's
tests) and the TiDB crates that read through it
(`tidb-store-driver-txn`, `tidb-executor`, `tidb-session`). Port client-go's
Get tests that are missing (`txnkv/txnsnapshot` and
`internal/locate` tests that exercise region errors and lock resolution
during Get). Upstream to `ngaut/client-rust` master (procedure in the
client-rust memory notes; do it in a fresh clone under
`rust/third_party/.scratch`).

A6. Measure: `bench_snapshot_get`, Mac interleaved bench, testbed ratio and
profile. Expected: the client's share drops from ~44 to ~30 us/q or below.

### Part B: single-owner session and statement state

B0 (inventory, decides the order). On the Mac, count per point select:
lock acquisitions by call site (temporary counter), atomics, allocations by
site, and `Arc` clone/drop pairs on `StmtContextData`. Compare with Go's
numbers for the same statement (Go `StatementContext` fields that are atomic
or mutex-guarded are the only ones Go shares). Write the list into
Surprises & Discoveries, largest first.

B1. The goroutine runtime's `Mutex::lock` takes its uncontended path inline,
as Go's `sync.Mutex.Lock` does (a CAS, then the out-of-line slow path). This
is a runtime parity fix that every remaining lock benefits from.

B2. StmtContext owned by the session. `StmtContextData` becomes plain fields
reset in place per statement (Go `StmtCtx.Reset`); the session holds it by
value and code reaches it through `&mut Session`. The few values other
goroutines read (the kill signal, the process-list snapshot, the memory
tracker, top-SQL tags) move to explicit shared handles, exactly where Go
uses atomics or its `mu`.

B3. Session state the same way: per-session values guarded by locks today
that only the connection goroutine touches become plain fields.

B4. Go's point-plan short path: a cached point plan reuses its executor
(`ExecStmt.PointGet`, `IsSafeToReusePointGetExecutor` in Go
`pkg/executor/adapter.go` and `point_get.go`) instead of building and
opening one per execution (executor build/open ~15 us/q today).

B5. Measure as in A6 and record per-query counts against Go.

## Progress

- [x] A0 baseline (2026-12-17, Mac, ad2e93b67f): `bench_snapshot_get` median 1881 ns
  one thread, 5324 ns per Get at 12 threads sharing a client.
- [x] A1 the Get's first pass sends its request itself (54fbe924bc,
  527b9b40c4): one `Dispatch`, located, sent and answered with nothing
  around it; any other answer continues in the retry layers from that same
  send (`FirstAttempt`, `RetryableMultiRegion::resume_once`,
  `Plan::resume_attempt`), so nothing is sent twice and client-go's request
  sequences hold. `bench_snapshot_get` 1854 -> 1193 ns; server point select
  +3%. A transaction's Gets take it too since 527b9b40c4 (its kill handler
  was read as a kill). Not the shape first planned (a synchronous loop with
  a `&mut` Backoffer): the first pass is where the time was, and the retry
  layers stay the tested ones.
- [ ] A2 `&mut` Backoffer.
- [ ] A3 synchronous `SendReqCtx`.
- [ ] A4 full `KVSnapshot.get` loop.
- [ ] A5 switch over, delete the Get plan, tests, upstream.
- [ ] A6 measurements.
- [ ] B0 per-query inventory.
- [ ] B1 inline uncontended lock path.
- [ ] B2 single-owner StmtContext.
- [ ] B3 single-owner session state.
- [ ] B4 point-plan short path (reused PointGet executor).
- [ ] B5 measurements.
- [x] Runtime, server shape (2026-12-18): connections spread over the
  workers (c978a6a26b), Go's cgroup worker count (4b4ef33d8e), one socket
  selector per worker (1c0bcb2e98), the program's code on huge pages
  (b37283645c).
- [x] Build (2026-12-18, a8bca19f7c): fat LTO over one codegen unit per
  crate.

## Surprises & Discoveries

- 2026-12-17: the CPU profile endpoint crashed a loaded server (libgcc's
  unwinder in the SIGPROF handler faulted on a goroutine's stack switch).
  Fixed in ad2e93b67f by walking frame pointers with validated reads; frame
  pointers are now on for Linux builds. The endpoint still under-samples
  (one process-wide `setitimer` signal, which the kernel coalesces when
  many threads run; Go uses per-thread timers) and omits the leaf frame.
  Use `perf` for analysis until that is fixed.
- 2026-12-17: why the laptop shows Rust ahead and the server Go ahead
  (same workload on both: point select, 16 threads, 4x100k rows). Three
  measured causes, none a laptop misconfiguration:
  (1) Connection packing. Four connections shared a worker, a ratio tuned
  where a statement costs ~60 us of CPU; on the Xeon it costs ~200 us, the
  worker saturates, and since goroutines are pinned a ready connection
  waits behind the others (caller resumed 125 us after TiKV's reply was
  in; Go 4.5 us). Fixed by spreading (c978a6a26b): 20.8k -> 28.1k QPS;
  Go's worker-count rule (4b4ef33d8e, 15 workers not 14): 28.5k; Go 33.2k.
  (2) Two thread wakes per socket event: one shared selector, so the
  polling worker wakes the pinned owner (Go's polling M runs the goroutine
  itself). Probe (`TIDB_GOROUTINE_SCHED_LATENCY`): 1.36 remote goroutine
  wakes a query averaging ~22 us, plus the transport task's wake. A parked
  thread wakes in ~10 us on both machines, so this is hops, not the VM.
  (3) Atomics cost 5x more on the Xeon: `fetch_add` 10.0 ns vs 2.0 ns on
  the M4, `Arc` clone+drop 20 vs 6 ns, lock+unlock 17 vs 8 ns
  (single-threaded, uncontended). At ~1,250 atomic operations a point
  select that is ~12 us a query on the server and ~2.5 us on the laptop:
  Part B's payoff is architecture-specific.
  Left at 16 threads (Rust 562 us a query, Go 481): ~39 us of statement
  CPU, ~35 us on the MySQL-socket side, ~7 us in the TiKV round trip.
  Not levers: idle spin (0 vs 50 us: -2.5% QPS once spread), io_uring
  (kernel time is equal to Go's), VM wake cost.
- 2026-12-17: where the Get's ~41 us/q go (testbed perf, frame pointers):
  `TikvSnapshot::get` 21.5% of TiDB user CPU; below `UnionStore::get`
  (20.2%) the send itself (`Dispatch::send_physical`) is 7.5% (transport
  dispatch 3.3, resource control ~1.5, stats hooks ~1); the other 13.1%
  (~25 us/q) is the layers: dozens of leaves of 0.1-0.5% each -- region
  routing recomputed per call (`map_region_to_route`, `route_replica`,
  `leader_store_state`, `region_for_key` ~1.2% together), the polls and
  drops of `RetryableMultiRegion`/`ResolveLock`/`Dispatch`/`Traced`/`Map`/
  `Either`/`TaskLocalFuture`, the plan builder, settings copies
  (`read_settings`), metric-observer lookups, memmove/malloc ~1.5%. The
  in-process bench shows 1.9 us per Get because it is hot and polls once;
  on the server each Get polls the stack at least twice with cold caches.
- 2026-12-17: TiDB installs a resource-group tagger on every read
  (`TikvSnapshot::prepare_read`), which sends every Get down the client's
  slow branch (`read_settings`: an owned `PointGet`, string clones) instead
  of the borrowed fast path in `get_with_options_key`.
- 2026-12-17: per-statement `ArbitrationContext` dropped an `ArcSwap`
  (3.4% of CPU, a walk of every thread's reader list); fixed in ad2e93b67f.

- 2026-12-18: where a point select's time is, 16 threads (Go's numbers;
  Rust's are within a few us): 481 us = 93 us sysbench and its network +
  ~120 us in TiDB outside the KV call + 268 us for the Get (72 us in TiKV,
  ~90 us of network round trip -- 85-115 us measured on an idle keep-alive
  connection -- the rest the gRPC stacks of both sides). TiDB's own code is
  a quarter of the latency, so at 16 threads even a server twice as lean
  gains ~15%. At 64 threads the pod is at its CPU quota and QPS is 14.2
  cores / CPU per statement: that is where a leaner server shows.
- 2026-12-18: the statement path is flat. `perf` at 64 threads: 1,155
  functions with samples, half the time in the top 64, none above 3% but
  drop glue (8% together, over ~150 types: every statement builds and tears
  down its context, snapshot, executors, memory trackers, process-list
  entry), memmove 3.2% (153 call sites), mutex 3.2% + rwlock 1.1%
  (uncontended; ~400 lock pairs a statement), malloc/free 2.8%, clock reads
  2% (~100 a statement). By stage (% of user CPU): open 26 (plan cache
  4.7, statement context 6.8, executor build and open 8, read-statement
  begin 2.8), the Get 20, transport tasks 15, close 5.8 + finish 4.3 + drop
  3, scheduler 3.9. No stage has a dominant function. This is why the
  largest single gain was the compiler's (fat LTO, +14% at 64 threads over
  thin LTO with 16 units) and why optimizing for size lost 16%.
- 2026-12-18: batching KV requests per worker does not pay. With one pool
  per worker a batch holds 1.02 requests at 64 threads (Go: 1.80, one pool
  for all goroutines). Deferring the transport behind the worker's runnable
  goroutines, with a socket poll first, raised it to 1.18 and changed
  neither QPS nor CPU per statement (207.2 vs 207.4 us); reverted. Go's
  lower kernel time at 64 threads (42 vs 49 us a statement) is its 0.9
  fewer packets a statement; reaching it needs connections shared across
  workers, which costs a second thread wake per reply when workers are idle
  (the shared-selector result above).
- 2026-12-18: an idle wake costs ~20 us per socket event in this VM (no
  cpuidle driver: an idle vCPU halts). Spinning 300 us instead of 50 gains
  4% QPS at 16 threads for 15% more CPU; not adopted.
- 2026-12-18: measurement traps. A probe of mine left spinning on the pod
  took one core of its 14.2-core quota and throttled every 64-thread run
  for hours (`cpu.stat`: 248 of 250 periods throttled; Go's pod: 0). Check
  the container's idle CPU and `nr_throttled` before trusting a number, and
  run one measurement at a time against the test instance.

## Decision Log

- 2026-12-17: structural ports over point patches (user: "instead of tiny
  patch, what is the best solution"). The gap is spread over the whole
  statement; patches recover 1-2% each.
- 2026-12-17: the Get path is synchronous on the goroutine, not a leaner
  async pipeline: goroutines are stackful, client-go's loop is synchronous,
  and the sync-to-async bridge itself is part of the cost.
- 2026-12-17: the loop is one straight-line `async fn` driven once by the
  goroutine bridge TiDB installs (`sync_client::safe_block_on`'s
  `BLOCKING_BRIDGE`, which parks the goroutine): the client has no park
  primitive of its own, and on a stackful goroutine one state machine
  polled by that bridge is what a synchronous Go loop is.
- 2026-12-17: Part A before Part B: A is self-contained and measurable in
  process; B touches most of the statement path and needs B0's inventory to
  order it.

## Outcomes & Retrospective

(none yet)
