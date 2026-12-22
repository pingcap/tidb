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
pointers are on for Linux builds).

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

B0 (done 2026-12-21, testbed g34, write_only, us per transaction of 1,570
user): lines that are atomic operations cost 230 us (15%): Arc reference
counts 108, locks 90, other atomics 47, arc_swap loads 10; drop glue 154.
Go pays none of the reference counts or locks: it hands out plain pointers
and keeps plain fields. A count on an object every session shares (config,
store client, region cache entries, table metadata) moves its cache line
between cores. The atomics are spread over ~100 files, none above 6 us, so
Part B is a rewrite of shapes, worked down a ranked ledger
(`scratchpad cen34/atomic-ledger.txt`, rebuilt from a line-level profile
with `chain.py`).

B1. `tidb_hack::go_plain::GoPlain<T>`: Go's plain field on an object
several goroutines reach (a statement context its workers read). Plain
load/store; debug builds mark every access and panic on an overlapping
write ("Go data race"), so the gate's tests check the contract Go's race
detector checks. Fields Go keeps under `stmtCtxMu`, `WarnHandler` or an
atomic keep their lock or atomic.

B2. The statement context in Go's shape. B2.1: the session lends its
statement-lifetime handles by reference (`StmtContextSessionState<'_>`);
the pooled context keeps a handle that did not change (a pointer
comparison), so a steady session pays no reference counts for the ~25
handles each statement used to clone and drop (Go `InitStatementContext`
reuses the cached `StmtCtx`). B2.2: StmtCells fields Go keeps plain become
`GoPlain`. B2.3: the context's handles collapse into the session-owned
data they mirror.

B3. Session state the same way: per-session values behind locks that only
the connection goroutine touches become plain fields; shared ones keep Go's
lock.

B4. Go's point-plan short path (reused PointGet executor).

B5. Measure on the testbed after each of B2.1, B2.2, B3: the atomic ledger
and CPU per transaction against Go.

### Part C: what the server measurements of 2026-12-18 add

C1. Connections that can move between statements. Placement is decided
once, at accept, by count, and a started goroutine never moves. The right
number of connections on a worker depends on the machine and the load: the
laptop is fastest at four to a worker (statement ~60 us of CPU, round trip
~100 us: the worker stays hot, nothing sleeps, requests batch; 59.8k QPS
against 50.7k spread), the server at one (statement ~180 us: four to a
worker queue; 20.8k against 28.1k). No constant serves both. The scheduler
already measures what decides it (each worker's busy share and how long a
ready goroutine waits); what is missing is the move. A stackful goroutine
cannot change threads (its frames may hold thread-local addresses), so the
connection has to: its state handed to a goroutine on another worker
between two commands. That needs `Session` to be `Send` (it is
deliberately not: thread-local `Rc` caches, `RefCell` state) and the command
loop to return its state. This is Part B's direction (state owned by the
session, shared only where Go shares it) plus the hand-over. With it:
pack while ready goroutines do not wait, spread when they do.

C2. One batch connection per store for all workers at saturation. Each
worker batches its own requests; Go batches all goroutines' (1.80 against
1.02 requests a message at 64 threads). A message costs ~45 us of CPU
(two packets through the pod's network stack, the HTTP/2 and gRPC layers,
the task hand-offs), so this is Go's remaining advantage wherever a worker
has few connections. `transport_readied` recovers it where a worker has
many (256 threads: 1.96 a message). The shared form needs the reply to
reach the caller's worker without a second thread wake when workers are
idle (the shared-selector result), so it belongs with C1's load signal.

C3. A transport with fewer hand-offs. A request crosses four tasks each
way (batch loop, request stream, HTTP/2 pipe, connection) and tonic's,
hyper's and h2's generic layers: ~15% of user CPU in the tasks and ~9% in
the caller's send. One connection-owned writer that the caller fills and a
reader that wakes callers directly would halve it; the HTTP/2 framing for
one long-lived stream is small, but flow control, pings, TLS and the
failure paths make it a project of its own.

### Part D: the write path and what every statement carries (2026-12-18)

Measured on the server (sysbench `oltp_write_only`, Go master on the same
pod shape): Rust 31.6k QPS against 35.3k at 64 threads and 29.0k against
45.1k at 256; CPU per statement 439 and 460 us against 376 and 306. Every
function is 16-22% slower at 256 threads than at 64, the signature of a
working set that no longer fits the core's cache, not of one hot spot.

D0. One Go `tikvStore`. Its two halves are two Rust types: `TikvStore`
(tidb-kv, the `*tikv.KVStore` side) and `TikvStorage` (tidb-store-driver-txn,
`Begin`, `GetSnapshot`, the coprocessor store). Merge them into the one type
Go has.

D1. Stack and copy footprint. A write transaction copies 1.43 MB through
`memcpy` and its lock RPC runs 72 frames and 225 KB deep (a point select:
71 KB, 84 KB deep); each connection's stack keeps ~109 KB resident, so 256
connections overflow the per-core cache. Causes: the client's lock,
prewrite and commit layers move 1-15 KB plans and futures by value at every
step; frames of 18-26 KB in the connection loop (`serve_connection_inner`),
the RPC dispatch (`dispatch_without_bg_cancel`) and the commit path.
Measure with the `memcpy` counter and the frame-size listing (Measuring).

D2. Go-shaped write actions. Lock, prewrite and commit cost ~1,230 us of
CPU per write transaction against Go's ~530. Give them what Part A gave the
Get: client-go's `handleSingleBatch` as a straight-line first send of one
`Dispatch`, the retry layers taking over from that send only when its
answer needs them.

D3. Statement state built and dropped per statement: 9-12% of CPU on every
workload (drop glue alone 9%), structs of ~1.5 KB moved six times per
statement in `summary_stmt`. This is B2/B3 with the server's numbers.

D4. Fewer locks and shared reference counts per statement: ~400 lock pairs
(3-4% of CPU) and counters written from every core. This is B1 plus the
shared counts.

D5. DML executors: update, delete and insert cost ~290 us more per
transaction than Go's outside the client. Profile them on their own.

D7. Helpers waited for an empty worker. Found by comparing per-phase
metrics with Go at 256 threads (sysbench `oltp_write_only`): every RPC took
as long as Go's (Prewrite and Commit ~7.5 ms, PessimisticLock ~3.5 ms,
TSO ~1.5 ms), yet `COMMIT` took 29 ms against Go's 15, and Rust's QPS fell
from 64 to 256 threads with the pod's CPU not saturated while Go's rose. A
goroutine started with `go()` stayed unstarted until its worker had nothing
else to run or an idle worker took it after 100 us; under saturation
neither happens, so a commit's per-region prewrites waited behind every
connection on the worker. Go's `newproc` puts the new goroutine in
`runnext`. Fix: while `saturated()`, a worker starts its own unstarted
goroutines at its next pick in that order.

D6. An adaptive idle spin: at 16 threads on `write_only` the spin burns
21% more CPU for 1% more QPS (`TIDB_GOROUTINE_IDLE_SPIN_US=0`: 12.6k QPS at
454 us against 12.7k at 578). Efficiency, not throughput.

### Part E: five levers toward "much faster than Go" (plan of 2026-12-18)

Where we stand (16-vCPU pod, Go master): point select +5% / +20% at 64 /
256 threads, read_only level, read_write -10% / -16%, write_only -9% /
-22%. From 64 threads the pod is CPU-bound (QPS = 14.2 cores / CPU per
statement), so "much faster" means 30-50% less CPU per statement; at 16
threads TiDB is ~25% of a query's latency. Per write transaction at 256
threads: allocate/free/drop/copy ~750 us against Go's ~200; lock and 2PC
request layers 441 + 709 us against 156 + ~360 (the direct sends address
part of it); statement overhead at parity; a KV batch message ~45 us of
tidb-server CPU whatever its size.

E0. Measurement base, before any lever.
- Allocations per write transaction, Rust (the counting allocator,
  `tidb-jemalloc` `count-allocations`) against Go (testkit probe,
  `runtime.MemStats` Mallocs/TotalAlloc around the same statements).
- The CPU stage table of a write and a read transaction, Rust against Go,
  from one profile each (the method of Part D).
- A/B protocol: on the pod a workload's run-to-run spread is +-5% at 256
  threads, so a change is two alternating runs of each build; on the
  laptop, runs start only below load 3 and never right after a build.
- Settle the short lane first: the laptop shows read_only -14% and p99
  doubled with it (two runs), the server +3%. Fix its budget (a time slice
  shared with the ordinary class, as Go's runnext inherits one) or drop it.

E1. Prepared statements reuse their executor and statement state (idea 2).
- Go has it for one case: `PlanCacheStmt.PointGet.Executor`, a cached
  `PointGetExecutor` that `Recreated` re-initialises per execution for
  MaxTS point reads (pkg/executor/adapter.go, point_get.go). The port
  keeps only the plan-derived part on the cached plan
  (`PointGetPlan::exec_memo`, the row decoder) and builds the executor on
  every execution. Port the executor cache first, exactly, with Go's
  invalidation (plan invalid, not MaxTS).
- Then the same contract for prepared point DML (UPDATE/DELETE by primary
  key): keep the executor tree on the cached plan, re-initialise it in
  place per execution (handle, lock, snapshot, runtime stats, index-usage
  reporter, as `Recreated` does), drop it whenever the cached plan is
  invalidated. Go rebuilds these; this is implementation, not behaviour,
  and every field `Recreated` resets is the checklist.
- Statement context: reset the remaining per-statement fields in place
  (D3). Today the pooled context still rebuilds trackers, runtime stats
  roots and drops ~0.4% in field drops per statement.
- Verify: Go's PointGetExecutorCache tests ported; allocation budgets must
  fall (prepared point select, prepared update); full workspace suite and
  the corpus replay; a test that changes the schema, statistics and
  session variables between executions and checks the reused executor
  sees each.
- Expect: -5-10% CPU on point and DML statements.

E2. A thin client transport (idea 5).
- Go's shape, per TiKV connection: batchSendLoop and batchRecvLoop, and
  under them grpc-go's loopyWriter and http2Client.reader: two goroutines
  that do the I/O. The port has four tasks each way (batch loop, request
  stream, HTTP/2 pipe, connection) plus tonic/hyper/h2's generic layers.
- Target: the batch loop encodes BatchCommandsRequest straight into the
  connection's write buffer as HTTP/2 DATA frames of the one long-lived
  stream (a writer the loop owns), and one reader decodes DATA frames and
  completes the waiting callers directly. HTTP/2 connection setup,
  SETTINGS, flow-control window updates, PING keepalive, GOAWAY and TLS
  stay correct; unary and cold RPCs keep tonic.
- First step: profile one message end to end at 64 threads (encode,
  hand-offs, h2, syscalls) to size each part; build only if hand-offs and
  generic layers are at least half of the ~45 us.
- Verify: the client suite; the batch transport's failure tests (stream
  reset, connection loss, flow control at the window edge, TLS); realtikv
  tests against a real TiKV; a soak run with TiKV restarts.
- Expect: -10-15% CPU at low and mid concurrency on every workload, less
  at 256 threads where batches are already ~7 requests.

E3. Fewer copies, reference counts and locks (idea 4).
- Count lock acquisitions per statement by site (~400 pairs today) and
  remove the ones Go does not take; per-thread children for counters
  written from every core; large structs passed by reference in the
  summary and observation path.
- Expect: -2-4%; a stream of small commits, each with a test or budget.

E4. One request sender for every command (idea 3).
- The request plan is compiled per request type (RetryableMultiRegion,
  ResolveLock, Dispatch: ~36 MB of client machine code). Make the retry
  and sender layers operate on a type-erased request, as client-go's
  tikvrpc.Request does, keeping typed builders and responses at the
  edges.
- After E2 (it changes the dispatch interface E4 would erase over).
- Verify: client suite, binary size, CPU per statement on write_only and
  read_write. No PMU on the pod, so the cache effect shows only as time.
- Expect: -1-3% CPU, 15-20 MB less code.

E5. Per-statement arenas (idea 1), only if E0 and a profile after E1-E3
still put allocation churn on top: transient plan, expression and request
objects from a bump arena the statement context owns, reset at statement
end. Expect: -5-8%; the largest refactor of the five.

Combined expectation: -20-30% CPU per statement on the write path, enough
to lead Go at every concurrency; with E5, more.

Review of this plan (2026-12-18):
- Order follows evidence and risk, not size: E0 first because E5's case and
  every gain claim depend on it; E1 before E2 because it is smaller and
  Go has the pattern; E4 after E2 because both touch the dispatch path.
- The predictions were revised down once already (arenas do not remove
  copies; boxing futures measured neutral), so each lever gets its own
  build and A/B before the next starts; a lever that measures inside the
  spread is dropped, not kept on faith.
- Behaviour: E1's DML reuse goes beyond Go; it is acceptable only if every
  observable (warnings, runtime stats, index usage, MDL, locks, killed
  checks) matches a fresh build, so its test list is the Recreated field
  list plus schema/stats/variable changes. E2 must keep every gRPC failure
  path client-go relies on; a missed one is a correctness bug, not a
  slowdown.
- Upstream: E2 and E4 change the vendored client and go to
  ngaut/client-rust with their tests.
- Gaps: no PMU on the pod (cache effects show only as time); the laptop
  co-locates TiKV, so it ranks changes but does not size them; 16-thread
  latency is ~75% network and TiKV, so no lever here moves it much.

### Part F: client-go's synchronous transaction stack, end to end (2026-12-20, governs A2-A6, D0, D2, E4)

Why. The per-statement census of 2026-12-20 (testbed, 256 threads, build
g30 against Go master, profiles in `tidb-wt/bench/testbed` tools): Rust is
cheaper than Go in every statement stage except the KV and transaction
layers. Excluding runtime and kernel time a write transaction does ~1,450
us of work against Go's ~1,255; the excess is KV send (+130 us/txn, 16.5 us
per request against 7.8) and session/transaction glue (+231 us/txn). The
line-level profile shows what that is: no hot line, but per transaction
~77 us of lock fast paths (~200 locks a point select, ~43 of them in the
layers between the session and the client transaction), ~56 us of `Arc`
count updates, ~70 us of drop glue and ~80 us of `memmove`, much of it async
futures and request plans moved through the client's layers. Go runs that
whole path as plain synchronous code on one goroutine:
`session.LazyTxn` -> `store/driver/txn.tikvTxn` -> `transaction.KVTxn` ->
`twoPhaseCommitter` / `txnsnapshot.KVSnapshot` -> `locate.RegionRequestSender`
-> `client.Client` (batch). The port has async request plans
(`Dispatch`, `ResolveLock`, `RetryableMultiRegion`, task locals,
cancellation futures, a goroutine per shard, type-erased responses), a
`block_on` bridge at every call from TiDB, and ~6 `Arc`/`Mutex` layers
(`ClusterTableStorage`, `SwappableSnapshot`, `SessionSnapshot`,
`MaxTsSnapshot`, `SessionTransaction`, `TikvTxn`) where Go has three plain
ones. Trimming sites inside that shape has run out (A1, D2, D13, D15:
each 1-3%).

Target. The vendored client's transactional path becomes client-go's,
synchronous, on the caller's goroutine, under client-go's names and file
layout, ported one Go package at a time:
- `internal/client`: `Client.SendRequest` waits for its batch entry by
  parking the goroutine (the embedder's blocking bridge), with client-go's
  timeout and context cancellation.
- `config/retry`: `Backoffer` owned by the operation and passed `&mut`;
  `Fork`/`Clone` as Go; sleeps park the goroutine.
- `internal/locate`: `RegionRequestSender.SendReqCtx` with the
  `replicaSelector`, `onSendFail`, `onRegionError`; `RegionCache.LocateKey`
  with the cache hit inline and a PD load behind the bridge.
- `txnkv/txnsnapshot`: `KVSnapshot.Get` / `BatchGet` loops.
- `txnkv/transaction`: `twoPhaseCommitter` (`doActionOnMutations`,
  `groupMutations`, `doActionOnBatches` with the `batchExecutor`'s
  goroutines and rate limit), each action's `handleSingleBatch`
  (prewrite, commit, pessimistic lock and rollback, cleanup), `KVTxn`'s
  `LockKeys`, `Commit`, `Rollback`.
- `txnkv/txnlock`: `LockResolver` for the paths above.
- TiDB: `store/driver/txn` `tikvTxn` / `tikvSnapshot` as Go's thin
  wrappers calling the synchronous client directly, owned by the session's
  `LazyTxn`; the intermediate storage layers and the `store_runtime`
  bridges go.
Coexistence: the async request plans stay for callers not yet moved
(coprocessor, raw KV, DDL and BR helpers); each milestone moves a set of
callers and deletes the async code it replaced. The synchronous stack
asserts it runs on a goroutine (a blocking wait on a tokio worker would
stall it).

Milestones (each lands with its client-go tests ported, the client suite in
the upstream clone, the TiDB suites of the crates that call it, realtikv
tests where behaviour depends on TiKV, and a testbed A/B; failpoints keep
client-go's paths):
- F1 `Client.SendRequest` synchronous; the existing first sends (A1, D2)
  call it.
- F2 `Backoffer` by `&mut`.
- F3 `RegionRequestSender.SendReqCtx` + `replicaSelector` (leader, follower,
  stale read, forwarding) + `RegionCache.LocateKey` fast path.
- F4 `KVSnapshot.Get` / `BatchGet`; delete the Get and BatchGet plans.
- F5 2PC and pessimistic lock actions; `KVTxn.LockKeys` / `Commit` /
  `Rollback`; `LockResolver` on the same stack; delete their plans.
- F6 TiDB's `tikvTxn` / `tikvSnapshot` / `LazyTxn` in Go's shape; delete
  the intermediate layers and bridges.
- F7 the remaining commands on the one sender (E4); delete the plan
  machinery.
- F8 measure: per-transaction table and stage table against Go.
Expected: KV send at or below Go's own work (-100 us/txn), the seam's locks
and bridges gone (-60..-100 us/txn), fewer copies and drops; together
-12..-18% CPU per write transaction, -8..-10% per point select. Beyond the
numbers: a client that reads as client-go line for line, so client-go's
later changes and tests port mechanically, and the goroutine runtime's
scheduling applies to every KV wait.

## Progress

- [x] A0 baseline (2026-12-17, Mac): `bench_snapshot_get` median 1881 ns
  one thread, 5324 ns per Get at 12 threads sharing a client.
- [x] A1 the Get's first pass sends its request itself: one `Dispatch`,
  located, sent and answered with nothing around it; any other answer continues in the retry layers from that same
  send (`FirstAttempt`, `RetryableMultiRegion::resume_once`,
  `Plan::resume_attempt`), so nothing is sent twice and client-go's request
  sequences hold. `bench_snapshot_get` 1854 -> 1193 ns; server point select
  +3%. A transaction's Gets take it too (its kill handler, installed on
  every statement, had been read as a kill; sysbench read_only +4% at 64
  threads). Not the shape first planned (a synchronous loop with
  a `&mut` Backoffer): the first pass is where the time was, and the retry
  layers stay the tested ones.
- [ ] A2 `&mut` Backoffer.
- [ ] A3 synchronous `SendReqCtx`.
- [ ] A4 full `KVSnapshot.get` loop.
- [ ] A5 switch over, delete the Get plan, tests, upstream.
- [ ] A6 measurements.
- [x] B0 per-query inventory (2026-12-21: atomic ledger, 230 us/txn).
- [ ] B1 `GoPlain` (Go's plain field).
- [ ] B2 single-owner StmtContext.
- [ ] B3 single-owner session state.
- [ ] B4 point-plan short path (reused PointGet executor).
- [ ] B5 measurements.
- [x] Runtime, server shape (2026-12-18): connections spread over the
  workers, Go's cgroup worker count, one socket selector per worker, the
  program's code on huge pages.
- [x] Build (2026-12-18): fat LTO over one codegen unit per
  crate.
- [ ] D0 merge `TikvStore` and `TikvStorage` into Go's one `tikvStore`.
- [ ] D1 stack and copy footprint. First batch (`Dispatch` behind one
  pointer, request plans run on the heap, lock and per-region futures
  boxed: 1.43 MB -> 1.15 MB copied per write transaction) measured
  neutral (write_only -2%/-4%, read_write +2% at 64/256 threads) and adds
  an allocation per request: dropped. The footprint is not what limits
  the write path (see D7).
- [x] D7 a saturated worker starts its goroutines' helpers in Go's
  `newproc` order: write_only at 256 threads 27.9k -> 34.3k QPS (Go 45.1k),
  latency 55 -> 45 ms; 64 threads unchanged (31.0k). Rust is now CPU-bound
  there (412 us a statement against Go's 306).
- [ ] PD client goroutines on the goruntime: tried and reverted. Pinned to
  one worker beside ~17 busy connections, the TSO dispatcher waited behind
  them (cross-worker wakes queue at the tail): read_write at 256 threads TSO
  wait 1.5 -> 10.8 ms (Go 3.3), BEGIN ~2 -> 10.7 ms, QPS -8%. Needs
  goroutines that can move between workers (C1) or cross-worker wakes that
  run next, first.
- [ ] D2 Go-shaped first sends. Done, not yet measured: a one-key
  pessimistic lock sends its own request (`send_pessimistic_lock_first`),
  and every shard's first send skips the sender's handlers
  (`RetryableMultiRegion::send_shard_first`); both resume the retry layers
  from that same send on any answer they handle.
- [ ] D3 statement state reset in place (B2/B3).
- [ ] D4 locks and shared counts per statement (B1).
- [ ] D5 DML executors profiled and fixed.
- [ ] D6 adaptive idle spin.
- [x] D8 goroutine stacks from a global pool (2026-12-18, build sp1 = e2
  plus this). Go's `stackpool` behind the per-worker cache. sysbench at 256
  threads: page faults 18.4 -> 0.1 per write transaction, system CPU 537 ->
  369 us (Go 293), user 1,950 -> 1,833 (Go 1,577), voluntary switches 6.3
  -> 4.3; write_only 30.3k / 35.3k -> 31.9k / 38.8k QPS at 64 / 256 threads
  (e2 rerun in the same chain: 31.1k / 34.1k), read_write 35.3k / 37.6k ->
  36.3k / 43.6k (Go 39.4k / 45.7k).
- [x] D9 guards for what the allocation budgets cannot see (2026-12-18):
  `statements_stay_within_their_stack_budgets` (tidb-session; stack per
  statement shape by painting, `tidb_goruntime::proc::stack_used_by`:
  point select 49.8 KB, index read 146.5 KB, autocommit update 179.6 KB, a
  sysbench-style write transaction 265.5 KB), `rust/scripts/stack-chain.sh`
  (each frame of a statement's deepest chain, from an overflow under lldb:
  the update's 180 KB is `commit_txn` 40.8 KB + `execute_commit` 36.1 KB +
  `commit_mutations` 23.2 KB + smaller ones),
  `rust/scripts/stack-frame-audit.py` (frame sizes in a binary), and the
  per-transaction system table for every testbed comparison (user and
  system CPU, page faults, context switches, batch size; tools in
  `tidb-wt/bench/testbed`, README there).
- [ ] D10 frames of the write path. Done: `BatchCommandRequest::
  from_store_request` converts in a function per request type (16.8 KB of
  slots -> under 1 KB), `KvRpcClient::send_request` keeps only the batch
  hot path (closed pool, full queue, timeout, unary and debug paths in
  functions of their own), the ResolveLock collapse path is out of
  `dispatch_without_bg_cancel`, a fan-out shard's future is boxed once
  before its context wrappers (`single_plan_handler` 39 KB -> 21 KB of
  slots). Open: `commit_txn`, `execute_commit`, `commit_mutations`, the
  pessimistic lock layers (17-31 KB each), the 128-byte `Error`.
- [x] D11 an idle worker serves a busy one's I/O (2026-12-18, build g1 with
  the settings; default in g2). A transport task is stealable after 10 us
  instead of 100, and an idle worker polls the sockets of a worker that is
  running a goroutine; both only while the workers are not saturated (forced
  on at 256 threads write_only fell from 6,863 to 6,588-6,632 TPS, because a
  transport task taken early breaks the requests' shared batch; point select
  at 256 rose instead, so the rule under saturation stays open). write_only
  at 64 threads: 4,982 -> 5,270-5,338 TPS (Go 5,620), the PessimisticLock
  request 781 -> 626-650 us (Go 553), queue wait 77 -> 44-60 us (Go 32);
  read_write at 64: 1,840 -> 1,963 TPS (Go ~1,970). Cost at 16 threads:
  3,990 us of CPU per transaction against 3,370 (idle workers spin and poll
  more), for +1-3% TPS.
  2026-12-19 (builds g3, g4): the saturated flag was the wrong condition (it
  is already set at 64 sysbench threads, so build g2 ran with both off:
  4,976 TPS). The rule is now the asking worker's own idle time: after 20 us
  out of work it takes another's transport task after 10 us and polls its
  sockets. write_only at 16 / 32 / 64 / 256 threads, pushed tree -> g3:
  2,016 -> 2,274, 3,406 -> 3,868, 4,933 -> 5,369, 6,820 -> 7,321 TPS. A
  second sign of spare CPU (a fifth of the workers out of work at once) was
  built and measured in g4 with 0 / 2 / 3 / 4 workers: no difference beyond
  the run-to-run spread at 16, 64 or 256 threads; dropped.
- [x] D12 the PD client's gRPC and the transaction heartbeat on the workers
  (2026-12-18, build g1; heartbeat in g2). PD's connections use the
  embedder's sockets (`go::transport` dial; tonic keeps TLS, HTTP/2 and the
  codec), its goroutines are shared transport tasks
  (`proc::spawn_io_shared`: each wake runs on the waking worker), its sleeps
  and timeouts use the embedder's timers. The background tokio threads went
  from 64-105 us and 3.0-4.9 voluntary switches per write transaction to
  23-26 us and 2.3; what was left was `start_auto_heartbeat`'s
  `tokio::spawn` per pessimistic transaction, now a goroutine (client-go
  `go tm.keepAlive`). Throughput: neutral at 64 threads (KV requests get
  faster, TSO wait rises 403 -> 540 us, Go 619), +2% write_only and +4% point
  select at 256, read_write at 256 within noise.
- [x] D14 Go `main`'s GOMAXPROCS (2026-12-19, build g4). Go's server calls
  automaxprocs' `maxprocs.Set` (the cgroup quota rounded DOWN: 14 Ps on the
  14.23-CPU pod), then `runtime.GOMAXPROCS(cfg.Performance.MaxProcs)`, and
  `setCPUAffinity` caps it. The Rust server kept the Go runtime's default
  (rounded up, 15 workers) and never applied `max-procs` or the affinity
  list to its workers, and `tidb_cpu` reported 15 where Go's
  `cpu.GetCPUCount` reports 14. `install_cpu_count` now computes Go's value
  and sets it with `proc::set_gomaxprocs` before the first goroutine. With
  15 workers plus two background threads the pod was CPU-throttled in
  89-100% of the scheduler periods at 256 threads (Go: 1%).
- [ ] D13 the client's request path (2026-12-18, an Opus worker's eight
  commits, merged; measured in g2): routing borrows the replica settings and
  selector state, `ReplicaRouting` without boxed futures, the lock request
  prepared in place, lock/commit details charged without copying the trace
  context, one clock read per send for the counter and timer, no
  `Arc<dyn KvClient>` clone on the intercepted send, the resource group name
  borrowed, a pool's first store's metrics observers borrowed. Allocations
  per statement: prepared point select 208 -> 203, prepared update 586 ->
  571. Not done: the lock call's request clone per attempt, the route held
  twice (plan and sender), `PdClient` still `#[async_trait]`, the global
  resource-control handle cloned per send.
  Second round (2026-12-19, five commits, measured in g4):
  `PdClient::region_for_key` and `map_region_to_store_with_replica` return
  unboxed futures (the region lookup keeps its cache hit inline and its PD
  load behind one box, or a point select's stack grows 49,096 -> 58,376
  bytes), a lock call builds its request once, a fan-out goroutine is one
  allocation with one shared completion queue, a thread's own handle to the
  global resource controller, no box for a send under a background owner.
  KV send in the 256-thread write profile: 340 -> 264 us per transaction
  (Go 238 including 107 of scheduler time). Still open: the route held
  twice, `Cancellation::cancel_requested`'s box per parent level.
- [x] D15 the write path by measured cause (2026-12-19, builds g7 and g9;
  29 commits). Three measurements replaced estimates:
  (1) the compiler's type sizes (`cargo rustc -p tidb-session --lib --
  -Zprint-type-sizes`): the pessimistic lock call was ten nested async
  functions of ~10.5 KB each, every layer holding the next inline, so each
  layer that moved its future copied 10 KB, and an update needed 180 KB of
  stack. The cold retry tail now sits behind one box and pure forwarders
  return the inner future: lock futures 2.4-4 KB, `commit_txn` 7.2 -> 4.8
  KB, the explicit transaction's stack 268 -> 129 KB, an autocommit
  update's 177 -> 131 KB; the leader route is a plain function (no
  allocation, no stack growth).
  (2) a line-table build (`CARGO_PROFILE_RELEASE_DEBUG=line-tables-only`,
  the testbed's standard build now) with every drop / copy / compare /
  allocation sample attributed to the source line that causes it
  (`bench/testbed/callers.sh`, `droptypes.sh`, `callsites.py`): drop glue is
  12.3% of the server's CPU on write_only, copies 5.8%, allocation 1.8%,
  compares 1.8%, clock reads 0.9%; by caller the client 7.4%, tidb-session
  3.6%, tidb-executor 2.5%, store driver 1.4%, statement context 1.2%.
  No source line of the session, executor or server crates is above 0.26%
  in its own instructions. From that list: a cached prepared DML rebinds
  the tree its previous execution ran instead of cloning and dropping the
  AST; the plan privilege check, the process info's runtime statistics,
  the statement's KV values, the metadata-lock names and the table storage
  handle are kept or borrowed instead of rebuilt per statement; six
  variables every statement read by name are typed `SessionVars` fields
  as in Go. A prepared update allocates 528 times (571 on the pushed
  tree), a point select 299 (311).
  (3) batch sizes per transaction (write_only; Rust g4 / Go): requests per
  send 3.5 / 2.05 at 64 threads and 13.2 / 5.7 at 256; responses per
  receive 1.85 / 1.60 and 2.34 / 1.95; a request waits 79 us in the batch
  queue at 64 threads against 32.
  Testbed, g7 (before the session cuts), three alternated rounds against
  Go, write_only QPS at 16 / 64 / 256 threads: 12.2k / 34.3k / 48.0k
  against 12.1k / 35.9k / 47.5k (level on 6% less CPU, -4.5%, +1% at equal
  CPU per statement and equal p95).
- [ ] D16 priority for receive loops (2026-12-19, in build g9, not yet
  measured). `proc::set_priority` is the scheduler's whole interface, for
  a goroutine or a transport task: a `High` transport task reads what
  goroutines wait for, runs ahead of its worker's goroutines and is never
  held for a batching wait. gRPC's HTTP/2 connection task, client-go's
  `batchRecvLoop` and PD's `tsoStream.recvLoop` set it (the client through
  its one `Spawner::set_priority` hook); senders stay `Normal` so requests
  still share a batch. The worker loop's tunables are one private struct;
  `TIDB_GOROUTINE_RECEIVERS_FIRST=0` and `TIDB_GOROUTINE_BATCHING_BACKLOG`
  exist to measure this and the batching threshold in one build and go
  once measured, as does the server's `TIDB_GOROUTINE_TXN_PRIORITY`
  experiment (a connection inside a transaction in the High class).
- [x] E0 measurement base (2026-12-18).
  Allocations per transaction under sysbench at 64 threads (jemalloc
  `nrequests` with the `stats` feature in a measurement-only build, minus
  an idle run; Go's `go_memstats_mallocs_total` delta): write_only Rust
  2,991 vs Go 2,559; read_only Rust 5,270 vs Go 5,364. Count and cost per
  allocation are at parity (~60 vs ~54 ns); what Rust pays that Go does not
  is drop glue (~370 us per write transaction, ~12%), so E5 shrinks to
  "stop dropping the largest per-statement structures" (overlaps E1c).
  Sized from profiles: E1a (Go's point-get executor cache) <= ~1.5-2% of
  point select; E1c (in-place context reset) ~1-1.5%; E2 removable part
  ~5% of point select at 64 threads (body pipe 2.5%, queue 1.2%, part of
  tonic's decode), ~2% at 256. The short lane measured neutral everywhere
  (server 16/64/256 threads, laptop when quiet; the laptop's -14% was
  load noise) and stays by decision. A table handle cached on point plans
  was dropped: the session overlay (local temporary tables) and
  cross-session plan sharing make it unsafe for ~0.5%.
- [ ] E1 prepared executor and statement-state reuse (Go PointGetExecutorCache first).
- [x] E2 thin client transport (measured 2026-12-18: +1-3% on reads,
  nothing on writes, see Surprises). Built: the embedder drives `h2` directly
  (one connection task with grpc-go's keepalive; unary bodies written in
  the call's own future; redial when the connection ends), and
  BatchCommands writes and reads a raw stream itself
  (`tikv_client::go::grpc_stream`: framing, flow control, gzip responses,
  trailers to status), requests published while it opens held and written
  first. Tests: window edge both ways, redial after a dropped connection,
  mutual TLS, keepalive timeout, stream recovery after a dropped connection.
- [ ] E3 copies, reference counts and locks.
- [ ] E4 one request sender for every command.
- [ ] E5 per-statement arenas (only if E0 and the post-E3 profile call for it).
- [ ] F1 `Client.SendRequest` on the caller's goroutine (2026-12-20, in
  progress): `tikv_client::context::Context` (Go `ctx`: the operation's
  cancellation and the store's; `scope` installs them as the async scopes
  for a bridged path), `go::block_on` (parks the goroutine through the
  embedder's `BlockingBridge`, whose `run` no longer takes a tokio handle),
  `KvRpcClient::send_request_blocking` (batch submit, park on the reply with
  client-go's timer and `ctx.Done()` select; ResolveLock collapse, client
  spans, dialling, unary, debug and a full queue go through the async path
  under the same ctx). No caller yet.
- [x] F3/F4 first slice (2026-12-21, 70aa983eb9): `Dispatch::execute_attempt_blocking`
  (validateReadTS parks only if it must ask PD; settlement shared with the
  async attempt as `settle_send`), `KvClient::send_request_blocking`,
  `PointGet::run_entry_direct_blocking` + `DirectGetAttempt::run` (built
  under the trace scope, run outside it: a synchronous task-local scope must
  never stay installed across a park), `KvSnapshot::get_blocking`,
  `UnionStore::get_blocking`; TiDB's `TikvSnapshot::get` takes it on a
  goroutine without a trace span. Attempts under a client span, an
  execution-details tracer or an active interceptor still wait for the
  async attempt.
- [ ] F5 design note (2026-12-21): every write RPC passes TiDB's
  `CallInterceptor`, which emulates Go's `ctx` (the statement's deadline
  and cancellation, and the statement's own RPC interceptor, TopSQL's KV
  counter) because the async client API has no ctx. On the synchronous
  stack TiDB passes them in `Context` (Go `LockKeys(ctx, ...)`,
  `Commit(ctx)`): `sendBatchRequest` selects on `ctx.Done()` and the
  attempt runs `interceptor.GetRPCInterceptorFromCtx(ctx)` as client-go's
  `interceptedClient` does, through a synchronous `RpcInterceptor::wrap`
  (client-go's `RPCInterceptorFunc` is a plain function). The call
  interceptor then serves only the async paths.
- [x] F5 lock and commit (2026-12-21, faeadf0ade, b6f53555bd): Go's ctx values
  live on the goroutine (`go::GoroutineLocalSlot`, lent by TiDB's runtime;
  `trace::with_trace_context_blocking`; readers take an async scope first,
  then the slot), so a synchronous call can park without exposing them to
  the worker's other goroutines. `KVTxn.LockKeys` and `KVTxn.Commit` run as
  synchronous twins of their chains (generated by
  `scratchpad/twin/twin.py`-style rewriting: chain calls synchronous, every
  other wait parks on its future, async scopes kept where a reported span
  needs one). Stack on a goroutine: writes ~120 -> ~92 KB; the budgets now
  measure on a goroutine. Still async under one wait: the request plans
  (`RetryableMultiRegion` and its inner plans), region-error handling, lock
  resolution, TSO.
- [x] F7 first part (2026-12-21, 4941a768b2, b2b12e61df, 9b61558c9d): request
  plans run synchronously: `Plan::execute_attempt_blocking` (Dispatch,
  ResolveLock, PreserveShard), `PlanOnce::execute_once_blocking`,
  `RetryableMultiRegion::execute_once(_with_target)_blocking` (twins of the
  shard loop: each shard goroutine runs its first send synchronously);
  prewrite and the primary commit build and run their plans so;
  interceptors have a synchronous form (`wrap_blocking`,
  `supports_blocking`, pass-through members skipped; the primary commit's
  ambiguity tracker supports it); client-go's `SendReqCtx` is synchronous
  (`send_req_ctx_with_stats_blocking`) and TiDB's coprocessor send takes it.
  Stack on a goroutine: autocommit update 76 KB, write transaction 90 KB.
- [x] BatchGet synchronous (2026-12-21): the snapshot's BatchGet and the union
  store's.
- [x] Goroutine-aware task-locals (2026-12-21, 282e106c5e): the testbed's
  first Part F build (g33) collapsed on multi-key writes (update_index
  23.6k -> 5.0k TPS, write_only 8.3k -> 3.0k, read_write 2.6k -> 0.9k; point
  select and update_non_index unchanged or better). A goroutine parked
  inside a tokio task-local's poll (a prewrite shard under its trace scope)
  left the value in the worker thread, so other sessions wrapped another
  commit's ctx: the chain grew three values per commit and its walks took
  most of the CPU. `go::TaskLocal` keeps tokio's API with the value on the
  goroutine (the embedder's slot), and all client task-locals use it; the
  synchronous scopes are its `sync_scope`. Local reproduction (playground,
  sysbench update_index, 64 threads): TPS decayed 4.9k -> 2.3k in 15 s
  before, steady 5-6k after.
- [x] After the fix (2026-12-21, g34 = 282e106c5e, testbed, 256 threads,
  TPS g34 / g30 / Go): point_select 123k / 123k / 90k, read_only 4.2k /
  4.2k / 3.4k, read_write 2.6k / 2.6k / 2.3k, write_only 8.26k / 8.34k /
  7.42k, update_index 23.2k / 24.0k / 22.6k, update_non_index 39.1k / 37.7k /
  36.4k; CPU per transaction 3% (10% on update_non_index) below g30. Every
  server saturates the pod's 14 cores, so TPS follows CPU per transaction.
  write_only by stage (us/txn, Rust user vs Go user+sys): Rust is cheaper
  everywhere but session/txn glue (421 vs 242: statement context 53,
  observation publish 58, finish 36, MDL recording 25, all spread over
  hundreds of functions; drop glue, Arc counts and lock CASes are its
  largest lines) and the client's own send work (169 vs 87). The
  goroutine task-locals cost ~48 us/txn in g34; 74f6757b23 and 13f604fde4
  cut their allocations and absent-value lookups. A read statement's
  transaction ended through the committer's async rollback (ce2c899b06
  ends it as Go does: no committer, no request).
- [ ] Remaining Part F work, by value: TiDB's statement ctx in `Context` (deadline,
  cancellation, TopSQL's interceptor) so statements with
  `max_execution_time` or TopSQL keep the synchronous attempt (today their
  call interceptor is active and not synchronous-capable); the rollback and
  cleanup paths; region-error handling and lock resolution synchronous (cold
  paths, waiting on the async code today); deleting the async plans TiDB no
  longer uses; F8 measurement.
- [ ] F7 (superseded by the entry above) the request plans synchronous: `Plan::execute_attempt_blocking`
  (default waits for the async attempt; `Dispatch`, `ResolveLock`,
  `PrewriteLockConflict` and the source-retry-owner wrapper override it),
  `RetryableMultiRegion`'s shard loop as twins (each shard goroutine runs
  client-go's `handleSingleBatch` synchronously), `Merge` / `ExtractError`
  `execute_once_blocking`; prewrite, commit, cleanup and BatchGet take them.
- [ ] F3 rest: the per-attempt layer synchronous. `Dispatch::execute_attempt`
  and `send_admitted` are mostly synchronous logic around five awaits, each
  needing its synchronous form: (1) `acquire_dispatch_token`'s read-timestamp
  validator (PD; only for validated reads: bridge), (2) `admit_wait` (a
  resource group out of tokens: bridge), (3) the `KvClient` trait's
  `dispatch_patched` (add `send_request_blocking` to the trait, default =
  the async dispatch bridged, so mocks keep working; `KvRpcClient` overrides
  with F1), (4) the interceptor chain (`RpcInterceptorChain::dispatch` is
  async with an async `next`; client-go's interceptors are plain functions,
  and TiDB's `call_interceptor` is active on every write RPC: give the chain
  a synchronous `dispatch_blocking` with a synchronous `next`), (5) the
  task-local scopes the send reads (`execution_details_trace_handler`,
  `with_rpc_send_async`, the trace context, the client span, the RPC
  cancellation): fields of `Context`. The region lookups
  (`region_for_key`, `map_region_to_store_with_replica`) already return
  their cache hit without suspending: `go::block_on` of a ready future.
  Then `PointGet::run_entry_direct` and `send_pessimistic_lock_first` /
  `send_shard_first` call the synchronous attempt, and TiDB's
  `TikvSnapshot::get` calls a synchronous `KvSnapshot::get` without the
  `store_runtime` closure, `Traced` and task-local wrappers.
- [ ] G1 (2026-12-21) point_select worst-case latency: testbed g45 at 256
  threads, max 52 ms against Go's 30 ms (p99 4.1 ms against Go's 9.2;
  write_only max 118 ms against 113). Find what stalls a worker for tens of
  milliseconds at 132k queries/s (a background loop, a schema or stats
  reload, a stack growth, a long goroutine poll without a preemption point)
  with `sysbench --histogram` plus sysmon's blocked-worker reports, then fix
  the cause.
- [ ] G2 (2026-12-21) write_only stage gap against Go (g45, us/txn Rust/Go):
  session glue 468/243, kv send 282/224, lock keys 51/12, memmove 114/49,
  drop glue 154/0. Done in fbb6cdf307: synchronous 2PC key grouping (17 us),
  slab timer heap (~0.9 us per RPC). Left, in order:
  (a) the RPC wait in `KvRpcClient::send_batch_blocking`: a `select!` over a
  timer future, `ctx.done()` and the scoped deadline per RPC (~20 us/txn
  after the heap); client-go waits once on the entry's channel and a timer.
  (b) the statement context's session handles: `StmtContextSessionState`
  clones ~20 `Arc`s per statement and `reset_fields` drops the previous
  ones (~40 atomics per statement); borrow them and keep a pooled
  context's handles while unchanged (the `sticky` group, generalized).
  (c) the client's per-read and per-request settings copies (an 800-byte
  `PointGet`, a cloned plan per shard) that the drop-glue and memmove
  columns show across the kv send stage.
  (d) dropped: warnings are drained on every `Next` (6 locks per
  statement), but a cursor fetch's EOF reports the count so far (Go reads
  `sc.WarningCount()` live), so draining only at EOF would change it.
  (e) done: g46 read_only 4,349/4,364 TPS against Go's 3,412-3,444 (3,614
  against ~4,620 us/txn); read_write 2,682/2,742 against 2,309-2,319.
  Read stages against Go (us/txn, Go without its runtime column): glue 923
  against ~448, table reader 668 against 491 (open 228 against 99: a
  synchronous region walk, b7fdb1d82a; the cluster id read per transport);
  sort comparisons ~67 (80303c58a4); start-ts registry lock (692f06cb7c).
  The per-statement glue (~41 us point select, ~58 read_only, against Go's
  ~28) is the common gap: a flat tail of Arc clones and lock pairs.
- [ ] G4 (2026-12-22) goal: G3's 1.5x Go on every workload WITHOUT PGO, by
  generic code changes (no workload-specific settings). Normal-build state
  (g53nofp/g52): point select ~141k (1.59x), write_only ~9.8k (1.28x),
  read_only ~4.78k (1.39x), read_write ~2.9k (1.25x). Build settings
  measured and kept as they are: opt-level 2 is 2-6% slower on every
  workload, frame pointers cost 1-2%, inline-threshold 500 no gain, huge
  text already on. What PGO's 35-45% CPU cut points at is layout and
  inlining, not one function: even untouched C (memcmp, malloc) ran ~40%
  faster per transaction under it. In the normal build, refcount and lock
  atomics are the largest generic pool: Arc/atomic leaves 164 us and drop
  glue 146 us of a write transaction's ~1,290 us user CPU (Arc drops 31,
  Option drops 28, lock guards 26; golock acquire/release ~46), with
  shared singletons cloned per request (PD client, KV clients, lock
  resolver, store handles) the costliest because their counts bounce
  between cores. Done so far: SipHash/byte-wise FNV maps on hot paths
  moved to foldhash/FxHash, FieldType's resolved charset kept with its
  name, HashAgg groups' results in place and its spill check one flag,
  lock_keys reads a key's flags once, one clock reading per scheduler
  turn, store health/token handles as references.
  State at g56 (f305f87728, 2026-12-22): point select ~137k (1.54x),
  write_only ~10.3k (1.34x), read_only ~4.6-4.9k (1.38-1.42x), read_write
  ~3.09k (1.34x); g55 and g56 each beat their predecessor in every
  alternating pair (+0.5..1.5%). Measured and ruled out since: jemalloc
  percpu/decay/16 arenas, lld --icf=all (.text 142.9 -> 141.1 MB, mixed),
  non-PIE (a cdylib dependency cannot link static). Contention is not the
  cost: perf profiles of write_only at 4 and 256 sysbench threads give the
  same per-stage CPU per transaction (glue 327/313 us, executor 163/155,
  kv send 207/195). Against Go's stages per write transaction every stage
  is 1.2-6x ahead except session/txn glue (313 against 241 us): with glue
  at 1.5x Go the write gap closes. Same RPC counts as Go per transaction
  (2 TSO, ~3 pessimistic locks, ~4.7 prewrite and ~4.7 commit RPCs).
  Next, structural (each its own commit series, one gate and A/B):
  (1) one bound statement: execute_general, StatementLifecycle,
  plan_and_execute and the compile funnel each re-read session state (the
  catalog lock ~7x per statement); bind it once as Go's ExecStmt does.
  (2) the statement context references the session's handles instead of
  copying ~40 of them in and out per statement. (3) flatten the
  transaction driver (ClusterTableStorage, SwappableSnapshot,
  SessionTransaction, SessionSnapshot, TikvTxn: 53 against Go's ~18 us per
  write transaction). (4) the client's five pessimistic-lock layers (~25
  against client-go's ~8 us). (5) the port's 60 s transaction deadline
  (Go has none; client-go bounds each RPC with ReadTimeoutShort), which
  keeps the RPC interceptor off its pass-through path.
- [x] G3 (2026-12-22) goal: every sysbench workload at least 1.5x Go's TPS.
  Met with a profile-guided build (scripts/pgo-build.sh; profile from the
  four workloads): g51 with the profile ran point select 182.9k (2.07x),
  write_only 14,227 (1.86x), read_only 6,941 (2.02x), read_write 4,660
  (2.01x), against 138.6k / 9,594 / 4,699 / 2,983 without it. Same queries
  per transaction, no errors. x86-64-v3 on top of the profile measured
  neutral (point select +1%, read_only +2%, write_only -3%, read_write
  -2%, within run noise), so builds stay portable. The head at 7424321659
  built by scripts/pgo-build.sh with that older profile (g53p) held it:
  point select 182.1k (2.06x), write_only 14,452 (1.89x), read_only 6,984
  (2.04x), read_write 4,562 (1.97x). The notes below are the
  state before PGO.
  Earlier text: goal: every sysbench workload at least 1.5x Go's TPS
  (Go: point select 88.5k, write_only ~7,650, read_only ~3,430, read_write
  ~2,314). g51 (bacd15815a + THP): point select 138.6k (1.57x), read_only
  4,699 (1.37x), read_write 2,983 (1.29x), write_only 9,594 (1.25x).
  Done: shared-count writes per statement (make_mut/unique_mut by loads,
  buffer reads in place, lazy activation options; 3aff1d2c63), lock-free
  reads of process-wide state (masking policies, standby controller,
  installed oracle, safe point, plan replayer tasks, runaway manager),
  sharded per-statement counters, per-thread statement context ids,
  histogram shards in their own lines, jemalloc THP and larger tcaches
  (malloc_conf in tidb-jemalloc). Refcount traffic was 13% of read-only CPU
  and locks 6.7%. In flight: PGO (profile from the four workloads) and
  x86-64-v3 on top, built on tc-tidb-1. Left: (b) above; the table reader's
  open (196 against Go's 99 us/txn: DAG to_pb + encode ~9 us per reader,
  not cacheable because to_pb reads the statement context); the
  multi-shard fan-out runs every shard on a spawned goroutine (client-go
  too); ~14 histogram observes per statement (Go's metrics stage is
  larger).

## Surprises & Discoveries

- 2026-12-17: the CPU profile endpoint crashed a loaded server (libgcc's
  unwinder in the SIGPROF handler faulted on a goroutine's stack switch).
  Fixed by walking frame pointers with validated reads; frame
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
  in; Go 4.5 us). Fixed by spreading: 20.8k -> 28.1k QPS;
  Go's worker-count rule (15 workers not 14): 28.5k; Go 33.2k.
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
  (3.4% of CPU, a walk of every thread's reader list); fixed (a plain field, as in Go).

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
- 2026-12-18: KV batching is a saturation effect. With one pool per worker
  a message holds 1.02 requests at 64 threads and 1.12 at 256 (Go, one pool
  for all goroutines: 1.80 and ~2.6), and a message costs ~45 us of CPU
  (256 threads: 178 -> 160 us a statement for 0.38 fewer messages).
  Letting the transport a goroutine readied wait for the goroutines already
  runnable on its worker gives ~2 a message at 256 threads (79.9k -> 89.2k
  QPS; Go 85.9k) and +3% at 128. It must not be done on an unsaturated
  worker: waiting for a single runnable goroutine cost ~1% at 64 threads,
  and also polling the sockets before the flush ~3% (the worker's
  connections, answered together, start arriving together, and the worker
  idles between bursts). Hence the backlog of two.
  sysbench read_write at 256 threads is where the rest shows: 1.30 requests
  a message against Go's 2.65, 35.6k against 45.2k QPS (Part C2).
- 2026-12-18: an idle wake costs ~20 us per socket event in this VM (no
  cpuidle driver: an idle vCPU halts). Spinning 300 us instead of 50 gains
  4% QPS at 16 threads for 15% more CPU; not adopted.
- 2026-12-18: measurement traps. A probe of mine left spinning on the pod
  took one core of its 14.2-core quota and throttled every 64-thread run
  for hours (`cpu.stat`: 248 of 250 periods throttled; Go's pod: 0). Check
  the container's idle CPU and `nr_throttled` before trusting a number, and
  run one measurement at a time against the test instance.

- 2026-12-18 (evening), the write gap by measurement, sysbench write_only
  at 256 threads, per transaction, normalised to the pod's 14.2 cores
  (`/proc/<pid>/stat` user and system ticks around 20 s of load; scripts
  `usys.sh`, `flt.sh`, `thr.sh` in the session scratchpad): Rust (build
  e2) 1,950 us user + 537 us system at 5.7k TPS; Go 1,577 + 293 at 7.3k.
  Batching is not the cause: Rust sends 11.5-13 requests per BatchCommands
  message and 1.3-1.45 messages per transaction, Go 5.7 and 2.8 (16.7 and
  16.3 KV requests per transaction). Context switches per transaction:
  Rust 6.3 voluntary and 1.7 involuntary over 190 threads, Go 1.2 and 0.1
  over 24. By thread class: the 15 goroutine workers 1,917 user + 481
  system, 1.5 voluntary; the two tokio threads (PD/TSO, timers) 81 us of
  CPU but 3.5 voluntary and 0.9 involuntary switches.
- Page faults: Rust 104,500 minor faults per second (18.4 per
  transaction), Go 2 per second. `perf record -e page-faults:u -g`
  (allowed at perf_event_paranoid 2): 88% in the client's per-region helper
  goroutines (`GoSet::spawn`), on stacks mapped anew: a worker's stack cache
  held 32 and unmapped the rest, and helpers end and start in bursts (a
  batch response completes a dozen). Fixed by Go's global stack pool
  (commit "goruntime: a worker's full stack cache gives its stacks to a
  global pool"); build sp1 measures it.
- Stack frames on the write path are far larger than Go's (true frame
  sizes from the binary, `memtrace/frames.sh`): `pessimistic_lock_impl`
  30.8 KB, `commit_txn` 22.9 KB, `pessimistic_lock_impl_with_retry_owner`
  21.8 KB, `prewrite_with_retry_owner` 20.8 KB, `execute_commit` 18.5 KB,
  `KvRpcClient::dispatch_without_bg_cancel` 17.7 KB (entered by every KV
  request), `execute_pessimistic_lock_request` 16.9 KB,
  `commit_secondary_in_background` 15.7 KB, `single_plan_handler` 13.8 KB,
  the four `lock_keys_*` layers ~11 KB each: one lock request descends
  ~145 KB of stack. The optimized IR's stack slots (`allocas.py` over
  `--emit=llvm-ir`) show what fills them: one slot per `?`/`map_err` site
  for the 128-byte `Error` (47 in `send_request`), per-arm request copies
  (`BatchCommandRequest::from_store_request`: 29 arms, 16.8 KB, inlined
  into the dispatch), batch entries (7 x 712 bytes), and whole inner
  futures built on the stack before they move into the state (4 x 4.9 KB
  in `single_plan_handler`). This is where the copy row (+114 us against
  Go), part of the request layer's self time (+219) and the helper
  goroutines' faults come from; D1's boxed futures did not touch it.
- CPU categories per write transaction, Rust user-only against Go (its
  rows include kernel time), from one profile each (`cat.py`): request and
  transaction layer 358 vs 139, drop 200 vs 0 (Go GC 88), session/server/
  observability 409 vs 260 (the e2 tree predates the latest observability
  commits), copies 157 vs 43, std 117 vs 54, PD client 68 vs 20, batch
  connection 63 vs 33; Rust ahead on scheduler/runtime (182 vs 542),
  allocation (107 vs 148), protobuf (20 vs 52), planner (44 vs 70).
- E2 measured (build e2 against f2, 64/256 threads): point select 81.6k /
  104.5k vs 79.2k / 103.5k, read_only 47.7k / 51.5k vs 47.1k / 49.9k,
  read_write 35.3k / 37.6k vs 35.3k / 38.0k, write_only 30.3k / 35.3k vs
  30.3k / 35.1k: +1-3% on reads, nothing on writes, inside the spread.

- 2026-12-18 (night), the full picture on the pushed tree (build b3),
  sysbench write_only, per transaction. Tools: `ctx.sh` (per-thread
  switches, time slices, run-queue wait from `/proc/<pid>/task/*/schedstat`,
  cgroup `cpu.stat` throttling), `latrep.py` (latency split from the
  metrics both servers export), `stage.py` / `stagemod.py` (CPU by stage
  from call stacks; Go's via `gofold.py` over `pprof -traces`).
  - CPU, 256 threads: Rust 1,757-1,816 us user + 361-368 system; Go 1,624
    + 303. 64 threads: Rust 2,084-2,111 + 468-473; Go 1,941 + 438.
  - Work by stage at 256 threads (own code, allocation, drop, copy, std;
    Rust / Go): session and transaction glue 456 / 160, KV send 299 / 120,
    lock keys 71 / 8, commit 41 / 15, statement observability 88 / 67,
    executor 196 / 189, batch transport 128 / 135, planner 67 / 106,
    metrics 24 / 77; scheduler and runtime 168 / 555. The glue is a flat
    tail (116 functions above 1 us against Go's 32): session statement
    path 191 / 64, storage driver layers 72 / 15, statement context 62 / 10,
    infoschema 39 / 18. Most of each gap is own code, not copies.
  - Stack frames are not a throughput cost once stacks are warm: 15 KB less
    in a frame entered 17 times per transaction measured nothing (b3
    against sp1). Go's goroutine stacks average ~15 KB; a Rust session
    goroutine reaches 180-265 KB, which matters for memory per connection.
  - Quota: the pod allows 14.23 cores. Go runs 14 Ps (automaxprocs floors;
    `go_sched_gomaxprocs_threads 14`) and is throttled in 1% of periods;
    Rust runs 15 workers plus two tokio threads and is throttled in
    89-100%, with 306-341 us of run-queue wait per transaction against 26.
    `GOMAXPROCS=14` cuts the throttled time by two thirds (137 -> 45 us per
    transaction) and changes throughput by nothing measurable.
  - Context switches, voluntary per transaction: 256 threads Rust 3.5-4.4
    (workers 0.3, the two tokio threads 3.0-4.0), Go 1.0; 64 threads Rust
    8.3-8.6 (workers 2.9-3.5, tokio 4.7-5.5), Go 3.0. The tokio threads
    cost 64-117 us per transaction, half of it kernel time.
  - 64 threads is not CPU-bound (Rust uses 12.6 cores, Go 13.0) and the
    gap there is waiting: transaction latency 12.77 against 11.38 ms, of
    which CPU is 0.17 ms. Inside statements +0.67 ms, all in the statements
    that lock (Update 1,100 against 788 us; the PessimisticLock request
    842 against 553); between statements +0.72 ms. Per KV request: batch
    queue wait 89 against 32 us, sent-to-reply 3,875 against 3,749, time
    outside TiKV 748 against 468. Begin, Commit and TSO wait are faster
    than Go's. At 8 and 16 threads, where no two connections share a
    worker, Rust equals Go (lock request 351 / 362 and 363 / 363 us; TPS
    -2%). So the wait is "ready, but its own worker is busy": each socket
    belongs to one worker's poller and each goroutine to one worker, where
    any idle Go P takes ready I/O and ready goroutines. More workers do not
    help (32 and 64 workers at 64 threads: 4,263 and 3,767 TPS against
    5,010; they exceed the quota).
  - Go's scheduling-latency histogram is too coarse as exported to compare
    goroutine wake latency directly (61% within 7 us, 19% in 82-917 us).
  - Open: PD's gRPC is the last tenant of the tokio threads; moving it to
    the goroutine transport needs ready I/O served by any free worker
    first, or TSO wait grows as in the earlier attempt.

- 2026-12-19, the picture on build g4 (this plan's commits through D14).
  - Same hour, same harness, Go on the neighbouring pod (QPS at 16 / 64 /
    256 threads, Rust against Go): point select 36.6k / 84.8k / 107.8k
    against 33.6k / 78.7k / 88.9k (+9%, +8%, +21%; p95 at 256 threads 3.4 ms
    against 6.3); read_only 25.3k / 51.5k / 60.3k against 23.2k / 49.3k /
    54.4k (+9%, +4%, +11%); read_write 16.6k / 40.6k / 47.2k against 16.9k /
    40.3k / 46.5k (-2%, +1%, +2%); write_only 12.4k / 32.3k / 45.0k against
    12.9k / 35.5k / 45.4k (-4%, -9%, -1%).
  - Write runs are not repeatable to better than 4-7%: the same g4 binary
    at 16 threads gave 2,130 and 2,282 TPS (the Commit statement 4.45 and
    3.95 ms, the difference in TiKV's reply time), and at 64 threads 5,384
    to 5,795 over five runs. Three alternated pairs in one harness settle
    it (Go repeats within 1% there): write_only 35.2k against 36.6k QPS at
    64 threads (-3.6%) and 44.0k against 45.2k at 256 (-2.6%; p95 52 ms
    against 45; CPU 317 us a statement against 305); read_write 40.7k
    against 40.4k and 45.8k against 46.7k. A write-path change worth less
    than ~5% needs alternated runs to show.
  - At 256 threads the server is CPU-bound (13.84 of 14 workers busy), and
    throughput is cores over CPU per transaction: 1,585 us user + 298 us
    system (the pushed tree: 1,758 + 355; Go 4% less in total). Rust
    spends 9.5 ms per transaction between statements against Go's 5.0 while
    its statements total 25.4 ms against 31.1: that is where the queue of a
    saturated server stands (each connection waits for its own worker), not
    lost throughput. "Much faster than Go" on writes is CPU per transaction.
  - Where that CPU is, work only (no scheduler, no kernel), Rust against Go
    per write transaction: session and transaction glue 420 against 160
    (498 functions, the largest 15 us), KV send 234 against 120, lock keys
    61 against 8, commit 37 against 16; planner, metrics and transport cost
    less than Go's. Go pays 555 us of scheduler and GC that Rust does not
    (141).
  - A statement cannot start on the least busy worker without a redesign of
    connection state: `CommandConnection` is not `Send` (`LazyCursorState`),
    and the server session borrows from its goroutine's stack. Placement
    stays per connection.
  - Memory under the 256-thread write load: 572 MB resident (235 MB before
    it, 424 MB after), Go's long-running server 3.6 GB.

- 2026-12-19: a goroutine's "short" classification (runs under 20 us on
  average: woken from another thread it runs before the worker's ordinary
  goroutines) took each run's wall-clock length at a quarter weight, so one
  run in which the kernel descheduled the worker (a time slice elsewhere, a
  quota throttle) made a 3 us goroutine long for nine wakes. A run now
  counts for at most twice the threshold. Found by a stress run: the
  ordering test failed 39 of 300 runs on the pushed tip, 0 of 300 after.
- 2026-12-19: an idle worker spins 20 us, not 50 (CPU per point select at
  16 threads 274 -> 226 us for under 1% QPS; Go 244), and Go `main`'s
  GOMAXPROCS (the quota rounded down) is the worker count.
- 2026-12-19: encoding a batched request at submit (no copy) cost 4% at
  256 threads on the testbed, because the per-worker pools went through
  tonic's typed stream: the encoded frame was decoded back and encoded
  again (prost merge under the body's poll, 0.8% of CPU). Two root causes:
  tonic needed a codec over the encoded type, and the raw stream opener
  asked for the pool's connector, which only the shared pool holds, so the
  worker pools never used raw streams at all. Profiles taken with the code
  on huge pages show no symbols: profile with `TIDB_HUGE_TEXT=0`.
- 2026-12-19: same-instance repeated runs differ less than the cluster
  drifts over minutes (one process: 46.5k-48.9k QPS within 15 minutes), so
  variants are compared in alternated rounds; and a stopped measurement
  script left its server holding the port, so a whole comparison measured
  the previous build (rt.sh now kills by executable and checks the pid).
- 2026-12-19: a statement takes hundreds of locks (sysbench's write
  transaction 2,259), 4.8% of CPU at 256 threads, none above 0.4%.
  tidb-session's lock budgets count them (`lock_sites_of_a_statement`
  lists them by caller); most are Go-faithful mutexes on session-owned
  state, the shared ones (resource-group metadata, histogram shards that
  shared cache lines) were the costly ones.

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

2026-12-18, Azure testbed (16-vCPU Xeon 8573C pods, 14.2-core quota, three
TiKV), sysbench 4 tables x 100k rows, Rust at the tip of this plan's
commits against Go master on the neighbouring pod, interleaved runs:

    point select   16 thr   64 thr   128 thr   256 thr
    Rust           33.9k    76.4k    82.9k     89.2k    QPS
    Go             32.6k    75.5k    82.3k     85.9k

    read_only      16 thr   64 thr   256 thr      read_write   16 thr   64 thr   256 thr
    Rust           21.3k    46.3k    47.7k        Rust         16.6k    35.6k    34.4k
    Go             20.8k    47.1k    52.4k        Go           16.7k    39.4k    45.7k

(update_index is bound by TiKV: 3.8k against 3.5k at 16 threads.) The
session started at 20.8k QPS for point select at 16 threads, 63% of Go.

What moved it, in order of size: connections spread over the workers
(+35%), whole-program optimization (+14% at 64 threads), one selector per
worker (+7%), the code on huge pages (+6%), the Get's first pass sending
its own request (+3%; +4% on read_only once a transaction's Gets took it),
batching on saturated workers (+12% at 256 threads).

What it did not reach: a server much faster than Go. Three reasons, each
measured above. At 16 threads TiDB's own time is a quarter of the latency.
At saturation the CPU per statement decides, and the statement path is flat:
1,155 functions and no stage with a dominant one, so the gains left are
structural (Part B's single-owner state, Part C's transport and batching),
not local. And the write path is behind: read_write costs 400 us a
statement against Go's 351 at 64 threads and 417 against 306 at 256, of
which batching explains about a quarter. Memory went the other way: under
the 64-thread point-select load the server holds 317 MB (139 MB of it the
code on huge pages) where Go's holds 2.8 GB.

The laptop lost what the server gained: spread connections run point
select at 50.7k QPS and 137 us of CPU a statement on the M4, the packed
build 59.8k and 58 us (Go 50.2k). Part C1 is the change that lets one
binary do both.
