# Run connections on goroutines, not OS threads

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).
It holds remaining work only; finished steps live in commit messages.

## Purpose / Big Picture

Go TiDB runs every client connection, its packet read loop and every TiKV
request on goroutines: cheap user-space tasks that Go's runtime multiplexes
over a few OS threads. The Rust port runs each connection on an OS thread
(`sql_node.rs`, `tidb-sql-connection-N`), its read loop on a second OS thread
(`packet_read_loop.rs`), and every TiKV request as a future driven on a
separate tokio runtime (`tidb-kv/src/driver/tikv_store.rs`,
`block_on_runtime`). Every hand-off between those threads is a kernel park and
wake.

Measured on one Mac (bench harness below, sysbench `oltp_point_select`,
16 threads, PD + TiKV playground): Go 50.5k TPS at 102 us of tidb CPU per
query, Rust 45.0k TPS at 201 us. A 30 s CPU profile of the Rust server split
its CPU: thread park/wake 38%, MySQL connection read/write path 37%, tokio
TiKV I/O 7%, everything else (parse, plan, execute, encode) 17%, about
29 us per query. Rust's real work is already as cheap as Go's; the gap is
the threading model.

Outcome: a connection, its read loop and its TiKV requests run as stackful
goroutines on one tokio runtime, so a hand-off is a task switch on a busy
worker instead of a kernel wake, and Rust's tidb CPU per point select drops
below Go's.

## Terms

- Goroutine (here): a stackful coroutine (`corosensei`), with its own stack,
  that runs inside one tokio task. Code inside it is ordinary synchronous
  Rust; a blocking operation suspends the coroutine, the task returns
  `Pending`, and the waker resumes it, possibly on another worker thread.
- Worker: a tokio runtime thread (Go's P + M). There are `go_max_procs()`.
- Park/wake: a thread sleeping in the kernel (futex/`__ulock_wait` on macOS)
  and another thread waking it; ~5-10 us of CPU per round trip on macOS.
- Goroutine-aware primitive: a lock, channel, wait group or sleep that
  suspends the goroutine when called on one and blocks the thread when
  called on a plain OS thread, so the same code runs in both places.

## Bench harness

`/Users/qiliu/projects/tidb-wt/bench/bench.sh <go|rust> <outdir>` starts a
fresh PD + TiKV playground, one tidb-server on port 4100, loads sysbench
(4 tables x 100k rows) and records TPS, tidb CPU us/query (`ps -o time`) and
context switches/query. `WORKLOADS=oltp_point_select THREADS=16 DUR=60`
narrows it. `profile.sh <go|rust> <outdir>` adds a 30 s `/debug/pprof/profile`
taken while sysbench runs; read it with `go tool pprof -top`. The Rust binary
is `cargo build --release -p tidb-server` copied to `bench/bin/tidb-server-rust`.

## Milestones (remaining)

State (2026-12-13, after 9855b47ef4): workers wake by Go's wakep rule
(Parking); the PD client's goroutines run on a Dedicated thread; the PD
oracle dispatches on the caller. Interleaved A/B, 16 threads, tidb CPU
us/query: update 265.6 (Go 226.6), insert 401 (Go 315), point select 95.0
(Go 100.7), read_only 169.7 at 1.8k TPS (Go 133 at 2.5k TPS).

Measured with ps user/sys and xctrace (see Findings), the remaining gap is
user CPU, not wakes or syscalls (update: user 185 vs 131, sys 82 vs 101).

1. Per-statement SQL-layer state (update: Rust SQL layer ~70 us/query of
   self time vs Go ~21): statement observation begin+finish 19 us
   (begin_process_plan_info drops the previous ProcessPlanInfo, 8 us, whose
   plan-source closure captures a whole statement context; summary_stmt
   3.8; log_slow_query 1.3), get_plan_from_plan_cache 17 us
   (session_statement_context 11.5, bind 6 of which
   get_latest_version_from_stats_table 1.7), the remaining 18 us of
   execute_cached_prepared_dml_for around the update itself. Port each
   against Go's per-statement work (Go builds far less per statement).
2. KV client user CPU 30 us/query vs Go's ~14 (client-go + grpc + proto).
3. Allocation and copying 37 us/query vs Go's ~20 (malloc + GC).
4. Resource-group tagger: Go snapshots the plan digest into a tag builder
   when the option is set (stmtctx GetResourceGroupTagger); the port locks
   the session's plan cell on every RPC. Port Go's value semantics.
5. read_only throughput (1.8k vs 2.5k TPS): latency, not CPU; profile the
   range queries.
6. Batching: Rust sends 1.51 TiKV batches per update query (avg batch
   1.33) where Go sends 1.05 (avg 1.91): per-worker transports only batch
   their own worker's goroutines.
7. Remaining thread-blocking waits on the statement path; blocking
   watchdog for debug and test builds.

## Findings

- 2026-12-13: pprof on macOS (Rust's :10180 and Go's alike) attributes
  samples to threads blocked in kevent/condvar waits: process-wide SIGPROF
  goes to whichever thread the kernel picks. Go's own profile showed 90% in
  usleep/pthread_cond_wait/kevent. Wake costs looked like 30% of update
  CPU; removing most of them (Parking, PD home) gained 3%. Measure with
  `ps -o utime,time` per query and Instruments (`xcrun xctrace record
  --template 'Time Profiler' --attach PID`), aggregated by
  tidb-wt/bench/tools/tp.py and tpcat.py.

- Per-worker TiKV transports (client-rust connection_thread with a
  per-worker reactor hook) made point select worse: 43.7k TPS, 166 us, and
  TiKV CPU 100 -> 159 us/query (private streams barely batch). Not landed.
- stacker on goroutine stacks grew a fresh segment per parser/rewriter call
  (fixed: proc::maybe_grow; insert 703 -> 451 us/query).


Spike (connections on goroutines, 16 workers, point select 16 threads):
157 us/query and 46.9k TPS before the client bridge; 156 us/query and
50.2k TPS with it (Go 102 us, 50.5k TPS). With one connection per worker
every worker still parks per query: the gain needs the remaining
cross-thread hops gone (milestone 6).


Rust profile buckets (point select, 16 threads, 223 s of samples in 28.8 s):
tokio park 41 s, mutex unlock slow path and condvar broadcast 25 s, tokio
schedule/oneshot wakes 18 s; `BufferedReadConn::fill` 41 s cumulative,
`ReadConnState::set_read_deadline` 19.7 s flat (a wake-socket write on every
deadline change, several per command), `ClientStream::write` 23 s. Go spends
~46 us per query in its scheduler (usleep spinning, condvar, kevent) and
~29 us in all syscalls.

## Decision Log

- 2026-12-13: the PD client's goroutines (TSO dispatcher, stream receive
  loops, gRPC connections) run on one Dedicated thread (client-rust
  pd::home): as store-runtime tasks every hand-off could wake another
  thread. Not a goroutine worker: a running goroutine would delay TSO for
  every session.
- 2026-12-13: a worker's runtime is unparked only while the worker is
  parked (Parking, Go's wakep rule), via tokio's before_park/after_unpark
  hooks; tokio's current-thread scheduler unparks its driver on every
  remote wake otherwise.

- 2026-12-13: goroutines run as tasks of their worker's runtime (reversing
  "goroutine code outside any runtime context"): tokio wakes a
  current-thread runtime from outside its scheduler with a driver-unpark
  syscall, 26 us per point select. Runtime blocking calls go through
  proc::GoBlockOn; block_in_place helpers check is_goroutine first.
- 2026-12-13: packed placement instead of round-robin: one goroutine per
  worker woke a parked thread on every hand-off (kevent 34 us/query).

- 2026-12-12: a goroutine's client socket is O_NONBLOCK (set on its first
  wait, shared by every handle on the socket): macOS blocks a large send
  despite MSG_DONTWAIT, on TCP and Unix sockets alike (checked in C). A
  plain thread on such a socket waits in poll for the socket's timeout.

- 2026-12-12: goroutines are pinned to their worker (Go migrates them): a
  suspended stack holds `!Send` state (lock guards, thread-local addresses
  the compiler keeps across calls; the prototype segfaulted on exactly
  that). Pinning trades deadlock risk for UB risk, and the deadlocks go away
  with goroutine-aware locks (milestone 1).
- 2026-12-12: goroutine code runs outside any tokio runtime context; the
  worker's current-thread runtime is entered only while a goroutine polls a
  descriptor or timer. client-rust's `SyncTransactionClient` refuses to run
  inside a runtime context, and every `Handle::try_current()` branch keeps
  its OS-thread meaning.

- 2026-12-12: stackful coroutines on tokio (not async end to end): executors
  keep Go's synchronous shape (95 `Executor::next` impls), and Go's goroutine
  semantics map one to one. A goroutine is a tokio task so TiKV futures are
  polled in place on the same worker as the code awaiting them.
