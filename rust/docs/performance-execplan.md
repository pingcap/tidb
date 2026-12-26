# At least 1.5 times Go's throughput on every sysbench workload

This ExecPlan is a living document (`PLANS.md`). It holds remaining work only;
finished steps live in commit messages, and mechanisms that differ from Go on
purpose in `differences-from-go.md`.

## Purpose

Every sysbench workload runs at 1.5 times Go TiDB's transactions per second or
more, with lower CPU per transaction, latency and memory, on an ordinary release
build: no profile-guided build, no workload-specific setting, no change of a
default, and no code that is harder to maintain than Go's shape.

## State

Testbed (16-vCPU Xeon 8573C TiDB pod, three TiKV), 256 threads, build
`3772cd62e6`, median of at least three rounds, against the stored Go baseline:

| Workload | Rust / Go TPS | Ratio |
| --- | --- | --- |
| point select, text protocol | 126.5k / 64.8k | 1.95 |
| point select | 159.3k / 96.6k | 1.65 |
| write only | 12,551 / 8,153 | 1.54 |
| read write | 3,834 / 2,505 | 1.53 |
| read write, text protocol | 2,491 / 1,724 | **1.44** |

Below the goal in earlier runs, mostly limited by TiKV: `update_non_index` 1.31,
insert 1.19, delete 1.11, `bulk_insert` 0.88.

## Remaining

- [ ] Text read/write needs about 4% more. The profile is flat, so this is the
  statement path as a whole, not one function: P3 of
  `go-shape-refactors-execplan.md` (one bound statement, a statement context that
  refers to the session's state instead of copying it) and P4 (two transaction
  layers instead of four).
- [ ] The four TiKV-limited workloads: how much of each is TiDB's.
- [ ] Write only, p99.99: one round of three measured 227 ms, the others 47 and 49 ms;
  the cause is not known.
- [ ] No tokio runtime in the server (Go has one runtime). What is left is
  `tidb-background`, two threads, which `TikvStore::runtime()` gives to
  synchronous transactions, the GC worker, log backup and resource-group control.
- [ ] Per-job DDL and import workers are still OS threads, because the ingest path's
  TiKV import client blocks on tokio (`tidb-ingestor-ingestctrl/src/region_job.rs`).

## Measuring

- A change first shows its effect in the statement budgets
  (`tidb-session/src/tests_allocation_budget.rs`): allocations, locks and requests
  per statement, which repeat exactly. `allocation_sites_of_a_statement` lists the
  sites.
- The client alone: `cargo test --release --lib bench_snapshot_get -- --ignored
  --nocapture` in `third_party/tikv-client-rs`; stable to 1%. The goroutine
  runtime against Go's: `bench_vs_go` in `tidb-goruntime`.
- Throughput is judged on the testbed only, builds alternated; one run drifts by
  5%. Measure the new build alone and compare with the stored results. Report
  TPS, QPS, latency, CPU and memory.

## Tried without gain; do not repeat

- Build settings: opt-level 2 is 2-6% slower; a higher inline threshold, x86-64-v3
  and identical-code folding are within noise. Removing frame pointers gains 1-2%.
- jemalloc: per-CPU arenas, decay times, 16 arenas.
- One TiKV connection pool per worker: 92% fewer remote wakes, but it loses
  batching and TiKV's CPU per query rises from 101 to 174 us.
- Polling the reactor instead of parking; spinning before parking at one thread.
- Moving a goroutine to another worker: suspended stacks hold values and
  thread-local addresses that must not change thread; the prototype crashed.
- Draining warnings only at the end of a result: a cursor's packets report the
  count so far.
