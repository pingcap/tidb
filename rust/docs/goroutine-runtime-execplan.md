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
7. One blocking design (decided 2026-12-13, see Decision Log). Rule: code
   on a goroutine never blocks its OS thread (a short critical section of a
   lock nobody holds across a wait excepted). Steps:
   a. DONE: `tidb_goruntime::chan` is Go's
      hchan/selectgo (bounded, unbounded, rendezvous, `select!`,
      `select_biased!`, after/tick/never/at); worker_pool's submit, spawn,
      spawn_lane, map and TaskGroup wait through it; sort, top-N and the
      join probe pipeline use it.
   b. DONE (aaedb51ac3): every crate's channels and selects are chan
      (89 crates; tidb-wt/scripts/chan-convert.py, then hand edits);
      crossbeam-channel remains only under tidb-goruntime. chan gained
      Sender::send_unless / send_unless_timeout (Go's cancellable send; a
      select arm cannot reuse a moved send value) and same_channel.
   c. DONE: thread::sleep -> proc::sleep, thread::scope ->
      tidb_goruntime::thread::scope (joins park a goroutine), futures
      block_on -> proc::block_on. scripts/go-blocking-audit.py counts each
      kind in production code outside tidb-goruntime; the gate's --check
      holds every count at 0. Not covered textually: std JoinHandle::join
      and other OS waits (milestone d's watchdog catches them at runtime).
   d. DONE: proc::sysmon (Go's), one thread every 10 ms: a poll still
      running since its last look sets the worker's preempt flag
      (preempt_point reads it; the resume path reads no clock, only bumps
      schedtick); worker load is thread CPU over wall time (thread_info on
      macOS, pthread_getcpuclockid on Linux); a poll still running, off
      CPU, with a pending wake for >= 1 s is reported with the goroutine's
      spawn location, and debug builds abort at 20 s.
   e. DONE (run queue): each worker runs Go's schedule loop as its tokio
      root future: G entries with an atomic state, a local run queue per
      Priority class (High/Normal/Low; every 16th pick scans from Low), an
      inject queue for wakes and spawns from other threads, 256 polls per
      root poll; yield_now is Go's goschedImpl (a flag, no wake); chan waits
      are gopark/goready (the waiter's waker is set before it is queued, no
      lock). Goroutine state is owner-only (a remote wake swaps one flag);
      Go's runnext; the root yields to tokio by time (100 us), and re-runs
      through tokio's own waker (re-waking through Parking made tokio park
      and unpark, ~13 us per turn: most of a yield's cost). Release, one
      worker: yield 231 -> 21 ns (Go 35), unbuffered round trip 957 ->
      136 ns (Go 140); bare corosensei switch pair 1.55 ns. A statement sets
      its goroutine's class (Session::statement_goroutine_priority):
      internal SQL Low, else its resource group's PRIORITY.
   f. Executor workers become goroutines (Go's model) instead of exec-pool
      and lane threads, removing the session <-> worker thread hops.
      DONE for lanes (HashAgg fetch/partial/final, IndexLookUp table
      workers): proc::go queues a goroutine unstarted on the caller's
      worker, which runs it when idle; an idle worker takes one that waited
      100 us (Go runqsteal), woken by the busy worker or sysmon. Needed the
      per-worker stack cache first: a fresh 32 MB stack per goroutine (mmap,
      mprotect, munmap) cost ~900 us per DISTINCT. read_only 159 -> 126
      us/query, context switches 5.4 -> 2.7 (Go 136). DONE for client-go's
      request goroutines in client-rust (tikv_client::go: GoSet for the
      multi-region fan-outs, go_detached for the secondary commit and async
      rollback; tidb-kv installs proc::go entered into the store runtime):
      insert 413 -> 288 us/query (Go 332). They must be goroutines, not
      tasks on a worker's runtime: entering the worker runtime instead hung
      insert, because a secondary-commit task called
      Session::publish_kv_context, whose goroutine-aware Mutex parks a
      non-goroutine thread -- the worker the lock holder runs on. DONE for
      the concurrent cop workers (spawn_cop_worker): read_only 126 -> 107
      us/query. The stack cache evicts its oldest stack when full (a burst
      of 1 MB client stacks left lanes mapping 32 MB ones).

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

- 2026-12-13: read_only sysbench hung (16 conns, 50 min, idle): a parallel
  sort goroutine waited for its pool jobs in a crossbeam recv, blocking its
  worker; a goroutine on that worker waiting on the pool's async_lock queue
  mutex held the starvation hand-off (async-lock 3.5 marks a waiter starved
  after 500 us; new lockers then queue behind it), so the pool thread never
  took the queue. Test: worker_pool
  a_goroutine_waiting_on_the_pool_leaves_its_worker_to_the_others.
- 2026-12-13 channel costs (release; Go 1.26 same cases): uncontended
  send+recv chan 6 ns, crossbeam 9, Go 15; thread<->thread unbuffered round
  chan 0.74 us, crossbeam 3.4 us; goroutine<->thread round chan 6.9 us, Go
  (peer LockOSThread) 7.0 us; two goroutines on one worker round chan
  0.62 us, Go (one P) 0.14 us. The last gap is the runtime switch (tokio
  task wake + LocalSet poll + corosensei switch + periodic driver poll),
  not the channel: milestone 7e's own run queue is where it goes.
  std Mutex on macOS is a lazily allocated pthread mutex (init/destroy per
  waiter showed at 19% of a hand-off): chan uses parking_lot.

## Decision Log

- 2026-12-13: a goroutine worker keeps its own TSO stream to the leader
  (client-rust pd/tso/local.rs), its channel and receive loop homed on the
  worker's runtime; any failure drops it and the request goes to the shared
  dispatcher. Each timestamp through the PD home thread cost two
  cross-thread wakes (~16 us per TSO RPC vs ~3 us in client-go, two TSOs
  per autocommit write). Timestamps from any stream are ordered by PD's one
  allocator. Only PD's own TSO in the default keyspace group takes it.

- 2026-12-13: helpers start unstarted on the caller's worker and move only
  when starved (proc::go): pinned to the caller (spawn_local) a short
  statement's lanes hand off on one thread, but a long aggregate loses its
  parallelism; spread at spawn (place) every hand-off wakes a thread. An
  unstarted goroutine is a Send job, so taking it is safe where moving a
  running one is not; 100 us of waiting lets a short statement's helpers
  run first.

- 2026-12-13: one blocking design for the port: Go's channels and select
  (runtime/chan.go, select.go) in tidb_goruntime::chan, parking a goroutine
  or a thread alike, instead of crossbeam/std mpsc plus per-site goroutine
  shims. Rejected: migrating goroutines off a blocked thread (Go's handoff):
  suspended stacks hold !Send state, and unannotated blocking would still
  escape. chan keeps two crossbeam behaviors callers rely on: dropping the
  last Sender closes; with every Receiver gone a send fails instead of
  blocking.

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
