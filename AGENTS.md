# AGENTS.md

Guidance for agents working in this repository. MUST is required, SHOULD is the default unless there is a concrete reason. A deeper `AGENTS.md` takes precedence for its subtree.

## Non-negotiables

1. Correctness first: small changes can alter SQL semantics, consistency or cluster behavior.
2. Go TiDB (`pkg/`) is the source of truth. The Rust rewrite (`rust/`) reads and ports the owning Go code, one whole Go package at a time, and follows Go's structure; do not invent APIs, defaults, protocol behavior or test workflows.
3. Keep diffs minimal: no unrelated refactors, renames or formatting churn.
4. Do not hand-edit generated code; regenerate it.
5. A bug fix adds a regression test that fails before the fix and passes after it, or states why that is infeasible.
6. Before pushing a branch with `rust/` changes, `cd rust && cargo check --locked -p tidb-server --bin tidb-server` passes. A test build turns on the test features, so a product call of test-only code compiles there; `pre-gate.sh` and the gate check the plain build.
7. Never put credentials or secrets (storage URLs with keys, passwords, tokens) into logs, errors or metric labels; redact URLs first (`ast.RedactURL`).

## Work Efficiently

- Start long jobs (builds, gates, benchmarks) in the background and work on the next change; do not wait on them.
- `cargo check -p <crate> --tests` first: it catches most mistakes in seconds.
- While iterating, build and run only the test binary that covers the change: `cargo nextest run --cargo-profile gate -p <crate> --lib -E 'test(<name>)'` (or `--test <target>`).
- Use one build setting for everything, `CARGO_INCREMENTAL=1` and the `gate` profile: another setting rebuilds every workspace crate.
- Write an implementation once: look for it before adding a helper (`rust/scripts/go-copy-audit.py GO_MASTER_TREE --list` shows copies; the pre-gate refuses a new one) and move a shared one to the lowest crate its callers use.
- MUST NOT repeat work whose result is already recorded: a benchmark, profile, build, gate or test run of an unchanged commit. Record each result with its commit and settings, run only what is new, and compare with the stored result. A benchmark measures the new build alone, not the old one (or Go) beside it. Repeat a run only when its own result is invalid (a disturbed environment, a crash) or the setup changed, and say so.
- `python3 -I rust/scripts/tia.py select --base <commit>` lists the tests that a change can affect; run those instead of whole suites when the map (`~/.cargo/tidb-tia/map.sqlite`) exists.
- Before a commit, run the suites of the crates whose behavior changed. Workspace-wide runs and the integration-corpus replay (`cargo test -p tidb-server --lib integration_corpus_matches_recordings -- --ignored`) are milestone checks.
- A pure move or rename needs only `cargo check --tests`; batch several before a test run.
- A test that also fails on the unchanged tip is not yours: confirm that once and move on.
- MUST NOT run `make bazel_lint_changed` unless the user asks.

## Go Gates

Only when Go or Bazel files change. A Go code change is complete only with `make lint`. `make bazel_prepare` MUST run, and its Bazel metadata changes MUST be committed, when:

- a Go file is added, removed or moved, or its imports change;
- a new top-level `func TestXxx(t *testing.T)` is added to an existing test file;
- Bazel files, test targets, `go.mod` or `go.sum` change;
- the clone is fresh or Bazel reports a toolchain error.

`.agents/skills/tidb-bazel-prepare-gate` is the checklist.

## Task -> Validation Matrix

Command playbooks: `docs/agents/testing-flow.md`.

| Change scope | Minimum validation |
| --- | --- |
| `rust/` crate code | That crate's targeted tests while iterating, its suite before commit |
| `pkg/planner/**`, `pkg/expression/**`, `pkg/executor/**`, `pkg/session/**` | Targeted unit tests; `tests/integrationtest` for user-visible SQL behavior |
| `pkg/ddl/**` | DDL unit/integration tests; read `docs/agents/ddl/README.md` first |
| `pkg/store/**`, `pkg/kv/**` | Targeted unit tests; RealTiKV tests if behavior depends on real TiKV |
| `pkg/parser/**` | `make parser`, `make parser_fmt`, `make parser_unit_test` |
| `tests/integrationtest/t/**` | Record with the command in `docs/agents/testing-flow.md`, not `-record`, and check the result files |
| `tests/realtikvtest/**` | Playground in the background, scoped tests, then clean up playground and data |
| Fmt-only change | Compilation only; no `realtikvtest` |
| Docs only | None |

Go unit tests in a package that uses failpoints MUST enable failpoints before the run and disable them afterwards.

## Working Method

- Multi-step work uses an ExecPlan (`PLANS.md`), kept current as work proceeds.
- `docs/agents/architecture-index.md` maps subsystems to paths. Skills live in `.agents/skills`.
- DDL changes: treat `docs/agents/ddl/*` as hypotheses to verify in code, and update them when the code differs.
- When finishing, report what changed, the exact verification commands, and what was not verified.

## Rust Conventions

- Port Go failpoints through `tidb-failpoint` with Go's full path (`github.com/pingcap/tidb/pkg/<pkg>/<name>`): `tidb_failpoint::eval`/`inject` at Go's `Inject` site, `tidb_failpoint::enable_for_test(path, terms)` with Go's terms in the test. Do not hand-write seam modules.
- Every binary and test target runs on jemalloc. A new crate adds the `tidb-jemalloc` dev-dependency (a normal one if it has binaries) and `#[cfg(test)] use tidb_jemalloc as _;` in its library root; a new integration test, bench or bin target adds `use tidb_jemalloc as _;`.
- After adding a crate, dependency or feature, rerun `python3 rust/scripts/dev-unify.py`; the gate refuses a stale feature set.
