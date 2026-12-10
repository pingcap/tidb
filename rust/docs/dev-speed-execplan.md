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

## Milestones

1. Overlap the replay with the test run: build every test binary first, then run
   nextest and the replay binary concurrently (no cargo in between).
2. Drop test targets that hold no tests (`[lib] test = false` where `cargo
   nextest list` reports zero tests), and merge small integration-test targets.
3. Coverage map + selection:
   a. prototype: instrumented build of one crate's tests, per-test profiles,
      file sets; measure overhead;
   b. a script that builds the map for the whole workspace (run off the
      critical path) and one that, given `git diff`, lists the tests to run;
   c. gate-scoped.sh runs the selected tests; a full gate runs every N gates
      and whenever the map is older than the change base or a non-Rust input
      (testdata, Cargo.toml, build scripts) changed.
4. Split `tidb-session`'s in-crate tests (~200k lines) into several test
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

## Decision Log

- 2026-12-10: no extra machines; the user left the long-term call to the
  maintainer. TIA is the only 10x lever for a CPU-bound single machine; the full
  run stays as the safety net.
