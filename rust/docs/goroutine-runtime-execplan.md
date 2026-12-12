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

1. Measure the read-deadline fix (`buffered_read_conn.rs`: the wake socket is
   written only when it shortens a blocked `poll`) with bench.sh.
2. Runtime core in `tidb-goruntime`: `goroutine::spawn` (coroutine inside a
   tokio task on the runtime the server owns), in-place `block_on(future)`
   (polls the future with the task's waker; no spawn, no oneshot), and
   goroutine-aware park/unpark, mutex, condvar-style notify, channels,
   wait group and sleep. Each works on plain threads exactly as today.
   Prototype first: a micro-benchmark of ping-pong between two goroutines vs
   two OS threads, and a goroutine awaiting a tokio TCP echo.
3. Convert the waits on the statement path (cop result channels, executor
   worker channels, `WaitGroup`, `GoHandle::join`) to the goroutine-aware
   primitives while everything still runs on OS threads; suites stay green.
4. Thread-local audit: the 38 `thread_local!` sites. Per-connection state
   (for example `connection_thread::in_serve`) moves to goroutine-local
   storage swapped on resume; per-thread caches stay, holding no reference
   across a blocking point.
5. Connection on goroutines: the connection job and its read loop run as
   goroutines; the client socket waits on tokio readiness; read deadlines are
   tokio timers. `block_on_runtime` polls in place when on a goroutine.
   Measure and profile.
6. Blocking watchdog (debug and test builds): a worker that runs one task
   longer than a threshold logs the goroutine's stack site, so an unconverted
   blocking call is found, not deadlocked on.

## Findings

Rust profile buckets (point select, 16 threads, 223 s of samples in 28.8 s):
tokio park 41 s, mutex unlock slow path and condvar broadcast 25 s, tokio
schedule/oneshot wakes 18 s; `BufferedReadConn::fill` 41 s cumulative,
`ReadConnState::set_read_deadline` 19.7 s flat (a wake-socket write on every
deadline change, several per command), `ClientStream::write` 23 s. Go spends
~46 us per query in its scheduler (usleep spinning, condvar, kevent) and
~29 us in all syscalls.

## Decision Log

- 2026-12-12: stackful coroutines on tokio (not async end to end): executors
  keep Go's synchronous shape (95 `Executor::next` impls), and Go's goroutine
  semantics map one to one. A goroutine is a tokio task so TiKV futures are
  polled in place on the same worker as the code awaiting them.
