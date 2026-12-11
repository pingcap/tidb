# Make verification 10x faster on one machine

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).
It holds remaining work only; finished steps live in commit messages.

## Purpose / Big Picture

A change to this workspace is verified by a gate (`tidb-wt/scripts/gate-scoped.sh`:
build, every test of the changed crates and their reverse dependencies, then the
integration-corpus replay). On one 16-core Mac the gate is CPU-bound: its test run
keeps the cores ~95% busy (70% user, 25% system), so tuning alone tops out near
2x. The target is 10x on the common change: run only the tests a change can
affect, keep the full run as a periodic safety net, and remove work nobody needs
(empty test binaries, serial phases, oversized test crates).

Observable outcome: a gate after a typical change (one or two crates touched)
finishes in ~1-2 minutes instead of ~14, and a planner edit reaches a running
`tidb-session` test in a few seconds.

## Terms

- Test-seconds: the sum of every test's own run time in a nextest log; divided by
  the job count it bounds the run's wall time.
- Test-impact selection (TIA): run only the tests whose recorded coverage
  includes a file the change touched.
- Coverage map: for each test, the workspace source files its run executed,
  recorded with an instrumented build (`cargo llvm-cov`), refreshed periodically.

## Measurements (2026-12-10, gate r726, 13,518 tests)

Test build 5m13s for a wide change; test run 197 s (3,840 test-seconds at -j20);
replay 2m51s (slowest topic `ddl/column_type_change` 155 s); planner edit to a
runnable `tidb-session` test 14 s (cargo start 2 s, planner 2.1, executor 1.6,
session lib 2.2, session lib-test 6.1 of which link 0.6) plus 1.5 s macOS
first-run scan of each new binary.

## Milestones (remaining)

1. Measure the overlapped replay (`GATE_REPLAY=1` in gate-scoped.sh: test
   binaries built first, the replay binary runs beside nextest).
2. Test-impact selection:
   a. (done 2026-12-11: 18,881 tests, 107k spans; probes below) finish the workspace record (`python3 -I scripts/tia.py record`, ~1 h,
      map at `~/.cargo/tidb-tia-map.json`) and validate it with panic
      mutations in several crates (every failing test must be selected);
   b. first selected gates: gate-scoped.sh runs the selection whenever a map
      exists, a full run every fifth gate (`~/.cargo/tidb-tia-gates`) or with
      `GATE_FULL=1`; measure gate wall time on a typical body-only commit;
   c. refresh policy: re-record when the map's commit falls far behind
      (selection widens as the diff from the map grows), off the critical
      path.
3. Split `tidb-session`'s in-crate tests (~200k lines) into several test
   crates so the post-edit test build parallelizes.

## Findings

- Coverage tooling: rustc's LLVM 22 profiles read fine with Homebrew LLVM 23
  (`llvm-profdata`, `llvm-cov`). A raw profile is ~14 MB (every counter of the
  binary), so each is reduced at once (`merge -sparse` ~0.33 s, ~15 KB) to the
  functions it executed and deleted; `llvm-cov export -format=lcov` maps
  functions to files once per binary.
- Prototype (`scripts/tia.py`, `-p tidb-planner`, 997 tests): record 55 s;
  panic-mutation checks in three files selected 218, 183 and 997 tests, and
  every test the full suite failed was selected (0 missed). File granularity is
  coarse for files every test runs (column_resolver.rs: all 997); function
  granularity (the map already holds executed functions) is the next step.

- Selection rule (scripts/tia.py): a changed line inside a recorded
  function's span selects exactly the tests that executed it; a changed line
  anywhere else (a type, a const, a signature, a macro, a function no test
  ran) and any non-Rust, new or deleted file fall back to the crate, whose
  dependents run whole; a change outside the crates runs everything. Replay
  topics are selected the same way, all of them when any crate falls back.

- Map validation (2026-12-11, three panic probes, full workspace runs): a
  tidb-expr constant-propagation function (190 failing tests, 252 selected,
  0 missed), the executor's FK-cascade DML (40 failing, 42 selected, 0
  missed), tidb-stats `append_bucket` (229 failing, 259 selected, 8
  missed). The 8 misses are data-dependent coverage: ANALYZE's random
  sample put every value in TopN during the record, so `build_hist` (and
  `append_bucket` under it) never ran for those tests; in the probe run it
  did. Selecting callers too (a textual call graph) closes it but selects
  3,934-5,439 tests at depth 1 (callers are hot); file granularity selects
  ~6,000. Kept function-level selection; full gates run every fifth gate.
  Next: union each test's coverage across records (paths that vary by data
  accumulate).

- Measured gates (2026-12-11): a typical body-only commit (one tidb-planner
  function, 73 recorded tests) gated in 1 min 45 s (audits 7 s, test build
  58 s, 74 of 9,656 tests 40 s, replay skipped) against ~29 min before this
  plan; a full workspace gate (18,604 tests + replay) 9.3 min with a
  test build from scratch. Remaining fixed costs: cargo's per-invocation
  file listing in the fork (`SharedUnits::new` -> gix dirwalk per package,
  ~1.4 s of 2.1 s), and the test build compiling every scoped package's
  test binaries before selection.
- Edit loop (tidb-session, one-line body edit to runnable test binary):
  60-72 s -> 10.3 s (incremental, gate profile, no crate-local ThinLTO);
  the test crate is 6.0 s of it (codegen 1.5, expansion 1.0, link 1.0,
  dep-graph save 0.8). Splitting the in-crate tests (R4) would save
  ~2-3 s per iteration for many days of work: not a speed item.

## Decision Log

- 2026-12-10: no extra machines; the user left the long-term call to the
  maintainer. TIA is the only 10x lever for a CPU-bound single machine; the full
  run stays as the safety net.
