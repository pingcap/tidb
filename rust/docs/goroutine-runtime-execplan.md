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

Per-statement CPU, the KV client's CPU, allocations and batching moved to
`statement-weight-execplan.md`. The blocking rule (code on a goroutine never
blocks its OS thread) is in the Decision Log and gated by
`scripts/go-blocking-audit.py`.

1. Resource-group tagger: Go snapshots the plan digest into a tag builder
   when the option is set (stmtctx `GetResourceGroupTagger`); the port reads
   the session's plan cell on every RPC (`SessionStatementTagger::plan_digest`).
   Port Go's value semantics.
2. read_only throughput at 16 threads (was 1.8k vs Go 2.5k TPS): latency,
   not CPU; re-measure, then profile the range queries.
3. No tokio runtime in a SQL server (Go has one runtime). Measured
   2026-12-20 on a fresh playground (1 PD, 1 TiKV) with `sample <pid>`,
   counting threads with a `tokio::runtime` frame: 40 at idle before this
   milestone, 17 after the etcd step, 2 after the HTTP step (the
   goroutine runtime's own `tidb-background` runtime; idle server on a
   fresh playground, 2026-12-20). Done: hot-path tokio mpsc/Notify
   (7ce87d9961), the HTTP/2 driver as `tidb-grpc-transport` (078257c83f),
   etcd on goroutines over generated stubs (5d9bed9117), TopSQL sink on
   goroutines, autoid and diagnostics runtimes started on first use
   (1ea7920d8d); then `tidb-go-http` (Go's net/http client on goroutines)
   for the internal HTTP client, PD's HTTP API and the endpoint check; the
   status listener (HTTP + gRPC) on goroutines with hyper hooks
   (`tidb_go_http::rt`); host lookup (`proc::lookup_host`) and TLS file
   reads without the background runtime; the client's task runtime started
   on first use.
   Remaining: `tidb-background` (2 threads) is the store runtime that
   `TikvStore::runtime()` hands to every synchronous transaction
   (`SyncTransaction`), the GC worker, log backup, resource-group control
   and batch coprocessor tasks, for plain-thread callers. It goes once
   those callers are goroutines (milestone 4) and the plumbing passes no
   runtime.
4. Background loops as goroutines. 2026-12-20: the ~140 loops Go runs
   as goroutines (owner campaign and lease, DDL syncer and schedulers,
   reloaders, stats, TTL, timers, DXF managers, MV service, TopSQL, log
   backup advancer, memory and CPU monitors, ...) start through
   `tidb_goruntime::go::Builder` (std's Builder shape; `sql_worker_thread`
   returns it). An idle server after DDL, analyze and point selects on a
   playground: 31 threads (16 goroutine workers), was 179.
   Still OS threads, each for a reason: the SQL accept loop (a blocking
   `accept`; move it to the poller as the status listener did), signal
   handlers, the CPU profiler, the DNS resolver, and per-job workers that
   run backfill and ingest (DDL job worker, DXF task executor and
   scheduler): the ingest path's TiKV import client blocks on tokio
   (`tidb-ingestor-ingestctrl/src/region_job.rs`), which held a goroutine
   worker for the whole ingest (sysmon caught it). They become goroutines
   once that client runs on `tidb-grpc-transport`.
   The blocking audit (`scripts/go-blocking-audit.py`) now also matches
   multi-line `use std::sync::{...}` imports: one hid a std channel a
   converted loop blocked its worker on.

## Findings

- 2026-12-17: follow-up to #125 (`4b686a87`). Each worker keeps one
  finished scheduler entry. Only `Arc::get_mut` permits reuse, so a retained
  waker or queued wake keeps its original target. `go` borrows the worker
  while enqueueing, and only thieves need to check a helper's age.
  With two workers the single spin slot can still belong to the worker
  just woken. On the first chunk only, try up to eight pause instructions
  to acquire a released slot. The limit and deadline stay the same.
  This can cost extra idle CPU under contention. Zero spin skips the retry.

  Medians in ns/op from 11 alternating pairs on x86-64 Linux. Build each
  revision with `cargo test --locked --release -p tidb-goruntime --no-run`
  and run each test binary with `GOMAXPROCS=2 ROUNDS=2000000 taskset -c 0,2
  "$binary" bench_vs_go --ignored --nocapture --test-threads=1`.

  | Operation | #125 | Follow-up |
  | --- | ---: | ---: |
  | go + join | 200.7 | 170.9 |
  | go + WaitGroup | 222.0 | 193.5 |
  | spawn_local + join | 155.2 | 118.9 |
  | Cross-worker ping-pong | 735.7 | 319.6 |
  | Same-worker ping-pong | 152.5 | 149.6 |
  | Yield pair | 39.8 | 40.1 |
  | Buffered send + recv | 12.3 | 12.5 |
  | Contended mutex | 4.6 | 4.5 |

  Cross-worker timings varied widely (262–917 ns before, 262–704 ns
  after). A separate 31-pair run with the filter `bench_vs_go_cross`
  gave medians of 722.0 and 608.4 ns (16% lower). Use the larger sample
  for this comparison and remeasure on the target host.

- 2026-12-17: primitives against Go 1.25 on one machine (2-vCPU x86-64 KVM,
  `cargo test --release -p tidb-goruntime bench_vs_go -- --ignored
  --nocapture --test-threads=1`, and the Go side below run with
  `go test -bench . -benchtime 2000000x` in a scratch module (kept out of
  the tree: a Go file here would need Bazel metadata); medians of 5
  interleaved runs, ns/op,
  before -> after this change, Go): same-worker unbuffered round 353 -> 250
  (Go 401); yield pair 38 -> 28 (Go 202); uncontended send+recv 30 -> 30
  (Go 38); contended mutex 15 -> 14 (Go 24); go+WaitGroup 635 -> 388 (Go
  398); go+join 469 -> 375; spawn_local+join 302 -> 239; cross-worker
  round 27,833 -> 3,288 (Go 337). Callgrind: a same-worker round went from
  ~2,080 to ~1,320 instructions. What changed:
  - a lone `send`/`recv` queues its sudog under the lock its attempt took
    (Go `chansend`/`chanrecv`) instead of a second lock and the select
    engine; its sudog skips the `selected` CAS (nothing else can claim it);
    a completion wakes the owner through the waiter it already holds (no
    waker clone and drop); a goroutine keeps its own waiter between waits.
  - goroutine start: `JoinHandle` is one shared slot (was a tokio oneshot
    plus a flag), the task lives in its scheduler entry (was boxed), the
    goroutine state box is recycled with its stack (Go's `gfree`).
  - `WaitGroup` is an atomic counter plus a waiter list taken only at zero
    with waiters (was a lock and a condvar; then event-listener, which
    allocated a listener per wait).
  - `nanotime` reads the TSC on x86-64 Linux where the kernel's
    clocksource is `tsc` and `rdtsc` is enabled for the process (31 -> 17
    ns on the VM; aarch64 already read its counter), calibrated between
    preemption-checked pairs; `TIDB_GOROUTINE_NO_TSC` turns it off.
  - per-turn checks inlined (timers, inject flag); remote wakes find the
    scheduler through a `const` thread-local; the inject queue is double
    buffered (taking it left it without capacity: an allocation per remote
    wake, freed on the other thread).
  - idle spinning (Go's spinning M), `TIDB_GOROUTINE_IDLE_SPIN_US` (default
    50, 0 off), at most half the workers: a worker out of goroutines spins
    in 10 us chunks, giving tokio a turn between them, before parking, so a
    cross-worker hand-off that comes back within the budget costs no kernel
    wake. Instrumented: ~2 spins per round find their work and 1-2% of
    wakes still reach the kernel; the remaining ~1.5 us per hand-off is
    10-15 dependent cache-line moves between cores (~100 ns each on the VM;
    the raw two-thread flag round trip is 165 ns). Go is at 350 ns there
    because it moves the woken goroutine to the waker's P; pinned stacks
    rule that out, so placement (connections with their helpers) stays the
    way to keep hand-offs on one worker. Padding `Shared` by writer showed
    no change and was not kept. Spin time is left out of `busy_permille`.
    Not yet measured: the CPU the spin adds at low load, on sysbench.
  - then: remote wakes push onto a lock-free intrusive stack per worker
    (one CAS; the mutex-guarded inject queue keeps spawns and deferred
    wakes), and the join handle's slot is a state word instead of a lock:
    cross-worker round 3,578 -> 2,454, spawn_local+join 257 -> 217, others
    within noise (medians of 5 interleaved runs). Tried and dropped, no
    measurable change: inlining the channel's locked helpers (1,073 ->
    1,078 instructions a round), reading `Parking::pending` before
    swapping it on a remote wake.

  The Go side (`main_test.go`, with `go.mod` naming any module):

  ```go
  package goruntimebench

  import (
  	"runtime"
  	"sync"
  	"testing"
  )

  // Same-P unbuffered ping-pong round (two goroutines, GOMAXPROCS=1).
  func BenchmarkSamePPingPong(b *testing.B) {
  	prev := runtime.GOMAXPROCS(1)
  	defer runtime.GOMAXPROCS(prev)
  	a, c := make(chan int), make(chan int)
  	go func() {
  		for v := range a {
  			c <- v
  		}
  	}()
  	b.ResetTimer()
  	for i := 0; i < b.N; i++ {
  		a <- i
  		<-c
  	}
  	close(a)
  }

  // Two goroutines on one P alternating Gosched.
  func BenchmarkSamePYield(b *testing.B) {
  	prev := runtime.GOMAXPROCS(1)
  	defer runtime.GOMAXPROCS(prev)
  	done := make(chan struct{})
  	n := b.N
  	go func() {
  		for i := 0; i < n; i++ {
  			runtime.Gosched()
  		}
  		close(done)
  	}()
  	b.ResetTimer()
  	for i := 0; i < n; i++ {
  		runtime.Gosched()
  	}
  	<-done
  }

  // Uncontended buffered send+recv on one goroutine.
  func BenchmarkUncontendedSendRecv(b *testing.B) {
  	ch := make(chan int, 1024)
  	for i := 0; i < b.N; i++ {
  		ch <- i
  		<-ch
  	}
  }

  // go + join (WaitGroup) of an empty goroutine.
  func BenchmarkSpawnJoin(b *testing.B) {
  	var wg sync.WaitGroup
  	for i := 0; i < b.N; i++ {
  		wg.Add(1)
  		go func() { wg.Done() }()
  		wg.Wait()
  	}
  }

  // Contended Mutex across goroutines on all Ps.
  func BenchmarkMutexContended(b *testing.B) {
  	var mu sync.Mutex
  	x := 0
  	b.RunParallel(func(pb *testing.PB) {
  		for pb.Next() {
  			mu.Lock()
  			x++
  			mu.Unlock()
  		}
  	})
  }

  // Unbuffered ping-pong round between goroutines free to run on any P
  // (GOMAXPROCS = cores), the counterpart of a cross-worker hand-off.
  func BenchmarkCrossPPingPong(b *testing.B) {
  	a, c := make(chan int), make(chan int)
  	go func() {
  		for v := range a {
  			c <- v
  		}
  	}()
  	done := make(chan struct{})
  	n := b.N
  	b.ResetTimer()
  	go func() {
  		for i := 0; i < n; i++ {
  			a <- i
  			<-c
  		}
  		close(done)
  	}()
  	<-done
  	close(a)
  }
  ```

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
