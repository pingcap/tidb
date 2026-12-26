# AGENTS.md

Guidance for agents working in this repository. MUST is required, SHOULD is the default unless there is a concrete reason. A deeper `AGENTS.md` takes precedence for its subtree.

## Non-negotiables

1. Correctness first: small changes can alter SQL semantics, consistency or cluster behavior.
2. Go TiDB (`pkg/`) is the source of truth. The Rust rewrite (`rust/`) reads and ports the owning Go code, one whole Go package at a time, and follows Go's structure; do not invent APIs, defaults, protocol behavior or test workflows.
3. Keep diffs minimal: no unrelated refactors, renames or formatting churn.
4. Do not hand-edit generated code; regenerate it.
5. A bug fix adds a regression test that fails before the fix and passes after it, or states why that is infeasible.
6. Before pushing a branch with `rust/` changes: `cd rust && cargo build --locked -p tidb-server` passes. A test build does not show it: it turns on the test features, so a product call of test-only code compiles there. `pre-gate.sh` checks the plain build.
7. Never put credentials or secrets (storage URLs with keys, passwords, tokens) into logs, errors or metric labels; redact URLs first (`ast.RedactURL`).

## Work Efficiently

- Do not sit waiting on builds or tests. Start long jobs in the background and keep working; read the result when it lands.
- Check before running: `cargo check -p <crate> --tests` catches most mistakes in seconds.
- While iterating, run only the tests that cover the change, and build only the test binary that holds them: `cargo nextest run -p <crate> --lib -E 'test(<name>)'` (or `--test <target>`). Without it every test binary of the package is relinked and scanned by macOS on first run (~1.5 s each): a `tidb-session` edit-to-test loop is ~16 s with `--lib`, ~23 s without.
- Write an implementation once: look for it before adding a helper (`rust/scripts/go-copy-audit.py GO_MASTER_TREE --list` shows copies; the pre-gate refuses a new one) and move a shared one to the lowest crate its callers use.
- After adding a crate, a dependency or a feature, rerun `python3 rust/scripts/dev-unify.py` (one test feature set; the gate refuses a stale one).
- Before a commit, run the suites of the crates whose behavior changed. Workspace-wide runs and the integration-corpus replay (`cargo test -p tidb-server --lib integration_corpus_matches_recordings -- --ignored`) are milestone checks, not per-commit ones.
- A pure move or rename (behavior unchanged) is verified by `cargo check --tests` alone; batch several such steps before any test run.
- Build with one setting throughout: `CARGO_INCREMENTAL=1` for checks and tests alike (switching rebuilds every workspace crate). Incremental cuts a one-crate edit's rebuild of the `tidb-session` tests from ~60 s to ~11 s at the same test speed, for ~8 GB more target. Iterate under `--profile gate` / `--cargo-profile gate`, the profile the gate uses.
- MUST NOT repeat work whose result is already recorded: a benchmark, profile, build, gate or test run of an unchanged commit. Record each result with its commit and settings, run only what is new, and compare with the stored result. A benchmark measures the new build alone, not the old one (or Go) beside it. Repeat a run only when its own result is invalid (a disturbed environment, a crash) or the setup changed, and say so.
- A test failure that also fails on the unchanged tip is not yours; confirm that once and move on.
- MUST NOT run `make bazel_lint_changed` unless the user asks.

## Go Gates

Only when Go or Bazel files change. `make bazel_prepare` MUST run, and its Bazel metadata changes MUST be committed, when a Go file is added, removed or moved; a Go file's imports change; a new top-level `func TestXxx(t *testing.T)` is added to an existing test file; Bazel files or test targets change; `go.mod` / `go.sum` change; or after a fresh clone or a Bazel toolchain error. `.agents/skills/tidb-bazel-prepare-gate` is the checklist. A Go code change is complete only with `make lint`.

## Task -> Validation Matrix

Command playbooks: `docs/agents/testing-flow.md`.

| Change scope | Minimum validation |
| --- | --- |
| `rust/` crate code | That crate's targeted tests while iterating, its suite before commit |
| `pkg/planner/**`, `pkg/expression/**`, `pkg/executor/**`, `pkg/session/**` | Targeted unit tests; `tests/integrationtest` for user-visible SQL behavior |
| `pkg/ddl/**` | DDL unit/integration tests; read `docs/agents/ddl/README.md` first |
| `pkg/store/**`, `pkg/kv/**` | Targeted unit tests; RealTiKV tests if behavior depends on real TiKV |
| `pkg/parser/**` | `make parser`, `make parser_fmt`, `make parser_unit_test` |
| `tests/integrationtest/t/**` | Record with the command in `docs/agents/testing-flow.md` (not `-record`) and check the result files |
| `tests/realtikvtest/**` | Playground in the background, scoped tests, then clean up playground and data |
| Fmt-only change | Compilation only; no `realtikvtest` |
| Docs only | None |

Go unit tests in a package that uses failpoints MUST enable failpoints before the run and disable them afterwards.

## Working Method

- Multi-step work uses an ExecPlan (`PLANS.md`), kept current as work proceeds.
- `docs/agents/architecture-index.md` maps subsystems to paths. Skills live in `.agents/skills`.
- Rust ports of Go failpoints use `tidb-failpoint` with Go's full failpoint path (`github.com/pingcap/tidb/pkg/<pkg>/<name>`): `tidb_failpoint::eval`/`inject` at the Go `Inject` site, `tidb_failpoint::enable_for_test(path, terms)` with Go's terms in the test. Do not hand-write seam modules.
- DDL changes: treat `docs/agents/ddl/*` as hypotheses to verify in code, and update them when the code differs.
- Every Rust binary and test target runs on jemalloc: a new crate adds the `tidb-jemalloc` dev-dependency (a normal one for a crate with binaries) and `#[cfg(test)] use tidb_jemalloc as _;` in its library root; a new integration test, bench or bin target adds `use tidb_jemalloc as _;`.
- When finishing, report what changed, the exact verification commands, and what was not verified.
