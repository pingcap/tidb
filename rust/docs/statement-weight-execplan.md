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

The open milestones in Progress, largest per-query cost first. Each ends with
a measured per-query reduction (interleaved runs, see Measuring) and the crate
suites green.

## Progress

- [ ] M7 StmtContext lifecycle (~15 us/q of the connection's 61 at 16
  threads): in-place reset in `CachedStmtCtx::acquire` (Go `StmtCtx.Reset`),
  shared statement strings (`Arc<str>`) from the prepared statement through
  the observation, summary and process info, the process-list plan copy.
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
- [ ] M22 commit plumbing: 12.3 us vs Go's `KVTxn.Commit` 6.7 (the send
  itself 4.8 vs 4.0; the rest spread: future memmoves 0.9, shard apply,
  drops); the per-RPC sender (~15 us for a Get or a 1PC prewrite, Go ~8);
  transaction activation (9 vs 3.9 us).
- [ ] M23 the store home worker's wake: arrivals reach the batch send loop
  14 us after they are made (Go 4), because the home worker spends ~17
  points in one `kevent` trigger per response readying the caller's parked
  worker (Go readies the caller on the receive loop's P).
- [ ] M24 the one statement copy per cached DML EXECUTE (the compile funnel
  takes `Stmt` by value).
- [ ] M25 small leftovers: monotonic clock in the region cache and read
  deadlines; cop task-local wrappers (~0.1 us each).

- [ ] M26 AST storage. Done: name paths (`NamePath`), literal texts,
  function/aggregate/window names, aliases and `TypedString` are
  `tidb_ast::Name` (`SmolStr`, 23 bytes inline); `Expr` 168 -> 88 bytes
  (window definition and GROUP_CONCAT separator boxed, offset by the names
  they no longer allocate); `NodeBox` one pointer (text in the payload box);
  node source text inline up to 16 bytes; token buffer reused per thread;
  `TableIdentity` a block-allocated id. Parse bench vs 8065877119: PointGet
  17 -> 7 allocs, 625 -> 546 ns; TPC-H Q3 89 -> 37, 3572 -> 2931 ns.
  Left: `is_kw` compares token text (a keyword id on the token would make it
  an integer compare); lexer scan is ~27% of parse; `SelectStmt` is 1240
  bytes (`from` 456, `into_outfile` 176, `limit` 176); the select-field
  vectors start at capacity 4; statement text over 16 bytes allocates. Each
  step adds no allocation or copy on any path (per-hunk audit).

## Findings

- Measure by interleaved runs of two binaries: end-to-end 1-thread TPS and
  tidb CPU/q drift +-5-10% run to run on the same binary. Per-thread profile
  time and exact allocation counts (bench-only counting allocator) are the
  per-change measures.
- Context switches are not the 1-thread UPDATE gap: Go switches 10.1 times per
  UPDATE at 16 threads and 34.6 at 1, with 234 and 200 us CPU; Rust ~2.9 with
  ~149 us.
- Scheduling latency is measured by `TIDB_GOROUTINE_SCHED_LATENCY` (Go's
  `/sched/latencies`, by wake kind; Go's metric starts after netpoll and hides
  the thread wake). Stage deltas over a run: `bench/netlat2.sh`.
- Not levers: co-located connections never batch (they wait on TiKV); TiKV
  reports transport_layer_load 0, so client-go's overload wait never fires;
  polling the reactor instead of parking raised latency; spinning before
  parking gave nothing at one thread.

## Decision Log

- 2026-12-14: M5 homes the shared pool on a goroutine worker instead of the
  tokio multi-thread runtime (where a cross-thread wake unparked an idle
  worker: +8 us/q) or one private pool per worker (1.46 requests per batch
  against Go's 6). Measured once at 64 threads (one binary, a temporary
  switch); the switch is gone.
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
