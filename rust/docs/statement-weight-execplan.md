# Make a statement cheaper than Go's

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).
It holds remaining work only; finished steps live in commit messages.

## Purpose / Big Picture

The goroutine runtime (`goroutine-runtime-execplan.md`) removed the threading
overhead: at low and medium load Rust TiDB now spends less CPU per query than
Go (one thread, sysbench `oltp_point_select`: 62 us against Go's 81 us). The
remaining gap is the work on a statement's own path. One point select's
synchronous path costs about 38 us of CPU in Rust and about 19 us in Go (Go's
figure omits its syscalls, so the real gap is near 16 us). At one thread that
work is the latency difference (Rust ~124 us per point select, Go 104 us); at
64 threads, where the machine is CPU-bound, it is the throughput difference
(`oltp_read_only` tidb CPU 132 us per query against Go's 116 us, Rust 6%
fewer TPS).

The cause is not design: the port follows Go's structure, but several Rust
shapes add work Go does not do. After this plan, Rust's per-statement CPU is
below Go's at every load, and `oltp_read_only` at 64 threads is faster than
Go.

## Terms

- Per-query CPU: the tidb-server process CPU time divided by queries, as
  `bench.sh` prints it (`tidb_cpu_us/q`).
- StmtContext: `tidb-sessionctx/src/stmt_context.rs`, the statement's state
  (Go `stmtctx.StatementContext`). Built by
  `tidb-executor/src/stmt_ctx_build.rs` (`session_statement_context`) at each
  statement boundary.
- Plan cache hit: a prepared statement whose cached physical plan is reused
  (`tidb-planner/src/plan_cache.rs`, `get_plan_from_plan_cache`).
- Batch commands: client-go's single gRPC stream per TiKV connection that
  carries many requests per message (`third_party/tikv-client-rs/src/store/batch.rs`).

## Measuring (read before changing anything)

Server runs are noisy: the same binary varies ~6% between single runs. Compare
two binaries by alternating them twice each and reading `tidb_cpu_us/q`
(same-binary runs then agree within 0.3 us):

    cd /Users/qiliu/projects/tidb-wt/bench
    for i in 1 2; do for k in OLD NEW; do THREADS=1 DUR=20 \
      WORKLOADS="oltp_point_select oltp_read_only" zsh bench.sh $k out/x$i-$k; done; done

Binaries are release builds copied to `bench/bin/tidb-server-<kind>`. A run
with `KEEP=1` leaves a server holding the spill directory: kill it, or later
runs fail to start and silently measure the leftover.

For the TiKV client alone use the in-process benchmark (stable to ~1%):

    cd rust/third_party/tikv-client-rs
    cargo test --release --lib bench_snapshot_get -- --ignored --nocapture

Profiles: `bench/xprof-t.sh <kind> <outdir> <workload>` (XT=threads) records
xctrace; attribute with the scratch tools (`tpcat.py`, `owner.py`, `kids.py`,
generic-stripped children of a frame). Profile the client benchmark by
launching its test binary under xctrace.

## Plan of Work

Five independent costs, largest first. Each milestone ends with a measured
per-query reduction and the crate suites green.

Milestone 1, StmtContext reuse (~5-6 us/q). Each statement rebuilds dozens of
session-derived values (privilege-check closures that clone the privilege
registry, cop response sink, phase observer, restricted SQL issuer, runaway
deriver, view definer check) and drops the previous statement's, which costs
5.7 us to build and ~3.5 us to drop at 64 threads. Go keeps one StmtCtx per
session and resets it (`SessionVars.InitStatementContext`); its checks call
back into the session. Make the session keep these values and hand the
statement an `Arc` clone, rebuilding one only when its inputs change. Each
cached value names its inputs explicitly (identity, active roles, privilege
registry identity, bypass flags, auth plugin, extension checks) and compares
them at the boundary; a privilege check that could go stale is a security bug,
so the tests change each input and assert the next statement sees it.

Milestone 2, a cheap clock (~3 us/q). A statement reads `Instant::now` about
100 times; on macOS std's `Instant` costs ~20 ns (`mach_absolute_time` 5 ns, a
raw counter 0.3 ns). Provide one monotonic clock in `tidb-goruntime`
(`nanotime`, which already reads the generic timer on aarch64) with an
`Instant`-like type, and move the per-statement and per-RPC readers to it.
Durations reported to users or metrics must stay correct (same units, same
monotonicity); tokio timers keep std `Instant`.

Milestone 3, plan cache hit path (~2-3 us/q). `get_plan_from_plan_cache`
costs 4.6 us at 64 threads: `bind_inner` 3.1 us (in-place plan rebuild 1.0,
stats-version key 0.7, LRU lookup 0.7), `configure_session_plan_cache` 0.8.
Compare each step with Go's `GetPlanFromPlanCache` and remove work Go does not
do (for example the stats-version lookup builds pseudo-stats input on every
hit; Go passes the table info).

Milestone 4, async future layout in client-rust (~3-5 us/q of memcpy). Each
await copies the callee's future into its caller; tracing wrappers copy again.
Use `-Zprint-type-sizes` to find multi-KB futures on the Get, BatchGet and
coprocessor paths and box only where a future is several KB and awaited under
several layers (boxing a small one costs more than the copy it saves:
measured). Measure every step with `bench_snapshot_get` and an equivalent
coprocessor benchmark.

Milestone 5, batching without tokio's wake cost (TiKV -6 us/q, fewer syscalls).
Rust batches 1.5 requests per gRPC message at 64 threads, Go 6, because each
goroutine worker owns a private TiKV connection. Routing reads through the
shared batch loop raised batches to 4.2 and cut TiKV CPU, but its tokio
multi-thread runtime added ~5 us/q of park/unpark. Drive the shared batch send
and receive loops on goroutine workers instead (Go runs them as goroutines on
its own scheduler), so a hand-off is a goroutine wake, then route reads through
them at high load.

## Progress

- [x] M1 (2026-12-14): privilege checks share one per-statement account; the
  cop sink and restricted-SQL issuer read typed values; sysvar name lookups
  hit a per-thread cache. Open: the remaining StmtContext field copies.
- [x] M2 (2026-12-14): `tidb_goruntime::time::Instant` and client-rust
  `util::monotonic::Instant` on the statement, observation, connection, txn
  event, planner and RPC paths. Open: region cache, read deadlines.
- [x] M3 (2026-12-14): the stats-version key reads the cache before building
  pseudo-stats input (Go `GetPhysicalTableStats`); the instance plan cache
  switch is typed. Open: in-place rebuild (Go does it too).
- [x] M4 (2026-12-14, partly): Get path futures (see client commits). Open:
  cop task-local wrappers (~0.1 us each).
- [x] M5 (2026-12-14): one batch pool per store, homed on the goroutine
  worker that dialed it; its send loop is a goroutine there
  (`go::go_local`), so callers on every worker share one queue (client-go
  `batchConn`) and cross threads only as goroutine wakes. Replaces the
  per-worker private pools. 64 threads: tidb CPU 99.8 -> 93.2 us/q
  (point_select), 133.4 -> 127.9 (read_only); read_only TPS +4.3%.

- [x] M6 (2026-12-14): thread wakes on the statement path. Placement spreads
  connections over workers (packed four per worker, 16 connections ran on
  4 workers). A goroutine fed from every worker once per statement (the
  usage collector's merge loop) defers remote wakes to its next turn or
  sysmon. A descriptor keeps its deadline timer armed between waits; the
  client's per-RPC timeouts are Go timers (`go::timer`, now with Stop), so
  tokio's wheel never wakes its own driver for them. 16 threads: kevent
  20.6 -> 16.1 us/q.
- [ ] M7 StmtContext lifecycle (~15 us/q of the connection's 61 at 16
  threads): reused `RuntimeStatsColl` (Go `NewRuntimeStatsColl(reuse)`) and
  privilege checks kept while their inputs are unchanged (done); next:
  in-place reset in `CachedStmtCtx::acquire` (Go `StmtCtx.Reset`), shared
  statement strings (`Arc<str>`) from the prepared statement through the
  observation, summary and process info, the per-statement observer
  closures, the process-list plan copy.
- [x] M8 (2026-12-14): 16-thread latency. Go's `/sched/latencies` ported
  as `TIDB_GOROUTINE_SCHED_LATENCY` (sysmon prints runnable-to-running by
  wake kind): remote wakes to a parked worker waited ~23 us (Go's metric
  starts after netpoll, so it hides the thread wake). The worker homing a
  store's batch pool gets no placed goroutines (`reserve_worker_for_netpoll`):
  its send and receive loops no longer wait behind a connection's
  statement. point_select 47.0k -> 48.1k TPS, Get RPC 251 -> 241 us (Go
  51.1k, 225). Then the batch loop's Go form: the turbo trigger's arrival
  interval runs from the newest collected request (Go
  `batchCommandsBuilder.push`), and its yield is Go's `Gosched` (a goroutine
  yield, 0.1 us; tokio's `yield_now` on a goroutine waited 36 us for the
  worker's other loops and I/O, so each batch overshot its wait size and the
  size fed the next wait): 49.5k TPS, Get 233 us. The batch wait's timer
  is its worker's (`proc::sleep_on_worker`, Go's per-P timers): it fires
  ~11 us late (was ~21; Go ~12). Probed side by side with Go: arrivals
  reach the send loop 14 us after they are made (Go 4), because the
  store's home worker is ~50% busy, 17 points of it in one `kevent`
  trigger per response (the caller's parked worker; Go readies the caller
  on the receive loop's P). Open: that wake. Measure stages as
  deltas over the run (`bench/netlat2.sh`); the batch send-loop step means
  include the store's mostly idle shared-pool loop, whose rare iterations
  last seconds.

- [x] M9 (2026-12-15): transport and connections colocated. Transport
  futures (HTTP/2 connection, buffer, body pipes, batch receive loop) are
  goroutines on the dialing thread (0348231fa2: a goroutine a tokio task
  woke waited 16 us for tokio's other tasks and an I/O turn); connections
  pack onto gomaxprocs/4 workers, each with its own store pool and queue
  (c0d40ba957). 16 thr point 58.9k vs Go 49.4k; 1 thr 80.0 vs 86.6 us.
  Measured and explained (not levers): co-located connections never batch
  (no other goroutine runnable at 78% of sends: they wait on TiKV); TiKV
  reports transport_layer_load 0, so client-go's overload wait never fires.
  Polling the reactor instead of parking right after activity
  (`rerun` while active within 50/100 us) raised latency (1 thr 85-86 vs
  83 us, 16 thr 230 vs 219): each poll is a user-event trigger plus a
  zero-timeout kevent through tokio's park, so readiness is seen no
  sooner than a blocking kevent wakes.
- [ ] M10 point Get in client-go's shape (~5 us/q). The Get runs through
  Dispatch -> ResolveLockForRead -> RetryableMultiRegion -> shard handler ->
  send_req_once (7.5 us of layers on the connection goroutine; Go's
  KVSnapshot.get layers ~2.2). Port `KVSnapshot.get`'s loop directly
  (LocateKey, SendReqCtx, region error, key error -> resolve), reusing the
  leaf functions the plan handlers use, and build the request once per
  snapshot read instead of a plan per call.
- [ ] M11 cached point plan open (~4 us/q): Go's point-plan short path
  (`ExecStmt.PointGet`, `IsSafeToReusePointGetExecutor`) and the
  statement-context acquire (1.75 us) in place.
- [ ] M12 plan-cache hit and statement setup (~4 us/q): bind 1.7, reset 1.1,
  implicit transaction 0.7.
- [ ] M13 gRPC transport (~3 us/q): tonic + h2 8.6 us/q vs Go's grpc ~5.
- [ ] M14 allocation and copies (~10 us/q spread): count allocations per
  query and remove them path by path.

- [x] M15 (2026-12-15): a cached UPDATE shares its prepared plan with the
  process list (e64520204d): DML source writers read the plan, the root is
  prepared once; zero plan copies per execution (`deep_clone_count`).
- [x] M16 (2026-12-15): TSO wait on writes 50.4 -> 32.1 us (Go 34.7): the
  per-thread TSO stream's receive loop and connection run as goroutines on
  their thread (71acacf6f7). Undetermined-prewrite tracking is a typed chain
  hook (c6e363bd61). A prepared write defers its binding text (289ac9a543).
  1 thr update 3113 QPS vs Go 3121. Open: commit plumbing 12.3 us vs Go's
  KVTxn.Commit 6.7 (the send itself 4.8 vs 4.0; the rest spread: future
  memmoves 0.9, shard apply, drops).

- [x] M17 (2026-12-15): TSO stream monotonicity checked in answer order
  (cf09e74884: goroutine wake order exposed a resumption-order check that
  re-dialed PD per request; 16 thr update 11.9k -> 18.6k). Span slot read
  without the owner lock; point reader close moves its options. Probed again
  on the current code: 4 connection workers stay best (5 even, 6 worse).
- [ ] M18 statement-context handles (~1-1.3 us/q of the 2.0): StmtContextData
  carries ~70 session-derived Arc/Option fields, each cleared at statement
  end (StmtContext::drop 0.75 us) and cloned again at acquire (0.56) plus
  ~100 sysvar copies (0.7). Move the session-constant ones into one
  session-owned Arc bundle (rebuilt when an input changes, like the
  StatementVarSnapshot generation), so a statement clones one Arc. Per-txn
  and per-statement fields (txn_store, prepared_params, point_plan_val,
  latest_info_schema...) stay. Measure at 16 threads, where the connection
  workers run ~94% busy (each us of their CPU is ~1.5% TPS).
  2026-12-16 progress: the scalar setters inline under thin LTO, so the
  copies left are the per-statement allocations and the Arc handles. Done:
  user/login/database names and the request-source label are shared, not
  copied; the session-lifetime closures (built-in usage, column-stats usage,
  TiFlash cluster view) are built once in `StatementHandles`; the
  pipelined-DML decision reads the variable snapshot; the KV context
  publishes in place; the client's heartbeat control shares `TxnFlags`.
  Not done: one bundle for the ~20 session-lifetime handles. The pooled
  context clears them because the session resets several in place
  (`Arc::get_mut`/`make_mut` on `shared`, `runaway`, `mpp_query_info`); a
  bundle the pool keeps would turn those resets into copies. It needs each
  handle's reset audited first.
- [x] M19 (2026-12-15): allocation sweep by exact call-site counts (bench-only
  counting allocator on the statement threads). 1-thread point select 436 ->
  389 allocs/query, cached point UPDATE 942 -> 779; UPDATE `execute_general`
  61.6 -> 54.6 us/q (fc7607ca33). End-to-end 1-thread TPS and tidb CPU/q vary
  +-10% run to run on the same binary, so per-thread profile time and alloc
  counts are the measure.
- [ ] M20 remaining UPDATE copies: catalog copy-on-write on every row write
  (`get_rows_mut_in` -> `schema_mut`/`database_mut` + `make_mut(KvTable)`,
  ~21 allocs; Go writes through a shared `table.Table`, Rust's table writes
  take `&mut TableCommon`); the cached DML `Stmt` cloned per execution (13;
  preprocess mutates it); `stored_column_metadata` rebuilt per statement (12;
  Go reads `t.WritableCols()`); each RPC request copied twice (resource
  control `to_mut` + `from_store_request`, ~12); privilege `(String, String)`
  map keys (7-10).

## Decision Log

- 2026-12-14: M5 homes the shared pool on a goroutine worker instead of the
  tokio multi-thread runtime (where a cross-thread wake unparked an idle
  worker: +8 us/q) or one private pool per worker (1.46 requests per batch
  against Go's 6). Measured once at 64 threads (one binary, a temporary
  switch); the switch is gone.
- 2026-12-14: the five milestones land as one batch: each change is verified by
  its own tests (and the client benchmark when instant), then one release build,
  one alternating server measurement and one gate for the whole batch.
- 2026-12-14: the shared batch path alone is not a win (TiKV -6 us/q, tidb +8
  us/q from tokio park/unpark); it waits for M5.
- 2026-12-14: spinning before parking a worker gave no latency gain at one
  thread; the single-thread gap is statement-path work, not wake latency.
- 2026-12-14: one batch pool per worker (no cross-thread hop on an RPC)
  removed 92% of remote wakes but lost cross-worker batching: TiKV CPU
  101 -> 174 us/q, tidb 90 -> 117, TPS flat. Batching is worth more than
  the hop; reverted.
- 2026-12-15: two batch homes per store (each 2 of the 4 connections,
  caller threads split in turn; `connection_thread::set_homes`, one per 8
  workers) halve the network thread's wake load: Get RPC 226 -> 214 us,
  batch_wait 45 -> 33, point_select 50.4k -> 51.0-51.2k (Go 51.07k). Cost,
  profiled: +5.4 us/q kernel parks (a second network thread parks and
  wakes; context switches 3.25 -> 3.85 per query) and smaller batches (5.3
  -> 2.4 requests: tidb +4 us/q, TiKV 99 -> 116 us/q; Go 3.3 and 120).
  Kept (user: the direction is right, fix its cost). Then one queue per
  store (client-go's one batchCommandsCh), homes' loops collecting in turn:
  batches 2.4 -> 3.05 (Go 3.3), tidb CPU 104.6 -> 100.2 us/q (Go 101), Get
  212 -> 222 us (Go 225; bigger batches take longer in TiKV: send-to-recv
  129 -> 134, Go 155), TPS 50.2k (Go 51.07k). The gap left is outside the
  RPC: the statement path (~95 us of the query against Go's ~85).
- 2026-12-15: shared cache lines. A parallel Get benchmark over the real
  `PdRpcClient` (`bench_pd_rpc_client_get_parallel`) took 2.8 us per Get on
  one thread and 33 us on twelve: per-request clones of process-wide Arcs
  (the PD client at every plan layer, region stream and routing call; six
  Arcs per `ResolveLocksContext` copy; the default `Variables`; a global
  Backoffer id counter) and ~6 std `RwLock` reads per route. Requests now
  borrow (`&self` routing, `BoxStream<'a>` shards), the lock resolver's
  store-wide state is one Arc, each route reads its leader store and its
  target once, and the hot caches take a reader-sharded lock: 33 -> 5.7 us.
  The server gained only 1.6 us/q: at 16 threads a thread Gets every ~320 us,
  so contention is rare there; the bench finds sharing, the server profile
  ranks it.
- 2026-12-15: oltp_update_non_index is where Rust trails Go (TPS -4%, tidb
  CPU 289 vs 233 us/q). Every prepared UPDATE missed the plan cache under
  the binary protocol: the context-free probe bound the Dml assignments
  (a deferred `cast(?)` needs the statement), so a second statement context
  and bind followed, counted as a miss. Go's `rebuildRange` rebuilds an
  Update through its SelectPlan only; so does Rust now (d6669cdcb1, -5.75
  us/q). `RegionWithLeader` became a shared copy-on-write value (client-go
  `*Region`): warm Get 2.79 -> 2.37 us, server -0.65 (point) / -1.6 (update)
  us/q; the hot region's shared count costs nothing measurable at server
  duty. Open, ranked: the DML path deep-copies its plan for the process row
  (`publish_physical_process_info`; the SELECT path shares the Arc) and
  drops it at the next statement (~3 us/q of an update; sharing needs the
  executor to read the plan after `prepare_execution_plan`, which runs
  twice, and a spare plan buffer in the cache entry so the next bind does
  not copy what the process row holds); the per-RPC sender (~15 us for a Get
  or a 1PC prewrite, Go ~8); transaction activation (9 vs 3.9 us).
