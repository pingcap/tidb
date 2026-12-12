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

Landed: the read-deadline fix (201 -> 177 us/query); the runtime core
(`tidb-goruntime/src/proc.rs`: pinned goroutines, per-worker netpoller,
`block_on`, `block_on_in`, `Fd`, `sleep`, `spawn`, `spawn_local`); the read
loop and `BufferedReadConn` goroutine modes; goroutine-aware TiKV waits
(`block_on_runtime`, `wait_with_call`, client-rust's `BlockingBridge`).

1. Goroutine-aware locks (Go's `sync`): `tidb_goruntime::sync::{Mutex,
   RwLock, Condvar}` with std's API (no poisoning, as Go), built on tokio's
   semaphore-based locks through `block_on`; then every workspace crate
   switches from `std::sync`'s, enforced by clippy `disallowed-types`. Why:
   a std lock held across a wait (the catalog reload lock,
   `tidb-ddl/src/worker.rs` `reload_catalog`) deadlocks two goroutines on one
   worker; with `GOMAXPROCS=4` sysbench prepare hung there.
2. Goroutine-aware channels, `thread::sleep`, `JoinHandle::join` on the
   statement path (same deadlock when the producer is a goroutine on the
   caller's worker; a stall otherwise).
3. Thread-local audit: the scoped flags (`constant_fold`, privilege
   `READ_VIEW_DEPTH`, tracing spans and regions, cpuprofile labels,
   `query_metrics::COMMAND_FAILED`, `driver::HELD_OPTIMIZE_REGION`,
   `relevant_opt::RECORDING`) become goroutine-local; caches stay.
6. Contended locks. Goroutine-aware locks (async-lock) cost more than
   pthread's under contention (event-listener's notify takes a mutex):
   `ProcessRegistry`'s global map lock, taken several times per statement,
   showed as 6.6% of point-select CPU. Remove such per-statement global
   locks (Go keeps the process info per session); a faster raw lock
   (`tidb-wt/rawlocks/`, spin + waiter queue) cut point
   select to 156 us but hung `oltp_read_only` (a lost wakeup not found by
   its stress tests) and is shelved until reproduced in a test.
7. Blocking watchdog for debug and test builds.

## Findings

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
