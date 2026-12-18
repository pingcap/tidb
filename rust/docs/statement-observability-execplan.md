# Statement observability without per-statement churn

This ExecPlan is a living document. Keep `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` up to date as work proceeds.


## Purpose / Big Picture

Every SQL statement the Rust TiDB server runs is observed: its runtime statistics, resource units (RU), statement summary record, slow-log candidate, Top SQL sample, metrics and process-list row. Go TiDB builds this state per statement too, but Go strings and pointers are shared references and Go's garbage collector reclaims the state for free. The Rust port builds about fifteen heap objects per statement, copies texts and names into each consumer, and shares state through `Arc<Mutex<..>>` so several closures can reach it. On the Azure 16-vCPU testbed at 256 threads, observability code is about 8.8% of TiDB CPU (`read_write`), and about 3% of that is this per-statement construction, copying and teardown.

After this plan, a statement's observation state is allocated once per session and reset in place, its facts are computed once and borrowed by every consumer, and session variables are read as typed fields. Nothing user-visible changes: every metric, summary row, slow-log line and process-list row stays the same. The change is visible as fewer allocations per statement (the budgets in `rust/crates/tidb-session/src/tests_allocation_budget.rs` go down) and as less CPU per statement on the server testbed.


## Terms

Observation: the per-statement state `StatementObservation` (defined in `rust/crates/tidb-executor/src/exec_stmt_observation.rs`), created by `Session::begin_statement_observation` and consumed by `Session::publish_statement_observation_inner` (both in `rust/crates/tidb-session/src/observation.rs`).

Publish: the end of a statement, when `FinishExecuteStmt::finish_execute_stmt` feeds the slow log, the statement summary (`tidb-stmtsummary`), Top SQL, last-query info and metrics. Go's equivalent is `ExecStmt.FinishExecuteStmt` in `pkg/executor/adapter.go`.

KV-shared block: the objects that threads other than the session's write during a statement: `RuDetails` and `ExecDetails` (written by the KV client through the session's `StatementKvContextCell`), `StatementCopStats` (written by coprocessor response readers through `CopResponseSink`), `RUV2Metrics`, and the Top SQL `KvExecCounterHandle`.

Stale writer: a thread still holding a previous statement's KV-shared block after that statement published, for example a coprocessor worker finishing late, an async-commit secondary, a pipelined flush or an async pessimistic rollback. In Go such a writer writes into garbage; in Rust it must not write into the next statement's state.

Reuse-if-unique: reset an `Arc` in place only when `Arc::get_mut` succeeds (no other strong or weak handle); otherwise allocate a fresh one. `Tracker::init_in_place` in `rust/crates/tidb-memory/src/tracker.rs` already does this for statement memory trackers.


## Context and Orientation

The lifecycle today, in `rust/crates/tidb-session/src/observation.rs`:

`begin_statement_observation(sql)` takes the server door's pending details (normalized text, digest, `RuDetails`, `ExecDetails`) or makes fresh ones, then allocates: `Arc<str>` texts, `Arc<RUV2Metrics>`, `Arc<StatementRunaway>` (with a `RunawayDeriver`), `Arc<StatementCopStats>`, `Arc<Mutex<StatementPhases>>`, and publishes a `StatementKvContext` with a new `Arc<SessionStatementTagger>` (`publish_kv_context`). `statement_hooks()` then builds an `Arc<SessionStatementHooks>` that clones the digest, normalized text, `RuDetails`, the Top RU user `String` and the process updater. `plan_privilege_check()` (`rust/crates/tidb-session/src/identity.rs`) builds a closure that copies the user, host, active roles and local temporary tables, and clones the phases `Arc` so it can record the statement's tables.

`StatementPhases` sits behind `Arc<Mutex<..>>` because three holders share it: `SessionStatementHooks`, the pipelined-DML decision (`PipelinedDmlDecision::from_session` in `rust/crates/tidb-session/src/lib.rs`, which reads the statement's tables) and the privilege closure. The hooks and the privilege closure are stored in the statement's `StmtContext` (`with_statement_hooks`, `with_plan_privilege_check_any` in `rust/crates/tidb-sessionctx/src/stmt_context.rs`), which is `Send + Sync`, is reached by executor worker goroutines (`build_with_state` in `rust/crates/tidb-executor/src/driver/physical_builder.rs` hands the hooks to executors for Top SQL registration), and can outlive the statement (a plan context kept for deferred rendering, a plan-cache miss context). So these holders cannot borrow the session; they need an owned handle.

The server door builds part of the state twice: `context_with_initialized_exec_details_inner` (`observation.rs`) allocates `RuDetails`, normalizes the text and calls `publish_kv_context`, and `begin_statement_observation` calls `publish_kv_context` again, allocating a second tagger. A test can also hand in its own `ExecDetails` (`set_ctx_exec_details_for_test`), which the session does not own.

Several observations can be alive at once on one session: an internal statement run on the current session suspends the outer one (`session.statement_observation.take()` in `rust/crates/tidb-session/src/domain/cluster_session_node/mod.rs`, the `use_cur_session` path), routed executions nest (`routed_statement_observation_depth`), and a detached or streaming result set publishes at close.

At publish, `rust/crates/tidb-executor/src/exec_stmt_observation.rs` copies facts per consumer: `summary_stmt` clones the plan digest (twice), index names, plan hints, plan source and binding from `ProcessPlanInfo` (`rust/crates/tidb-stmtctx/src/process_plan.rs`), reads `character_set_connection` and `collation_connection` by name, and builds an `Arc<StmtSummaryStmtCtx>` and an `Arc<LazyStatement>`. `log_slow_query`, `record_last_query_info` and Top SQL read the same facts again through their own accessors. `redact_log_mode()` compares the sysvar string twice on each of several calls.

Commit `b8679e6fe6` already removed the eager SQL-text copies (one lazily rendered `StatementLogText` per statement), the per-call metric label lookups on the hot sites, the summary's user and keyspace copies and the `get_global_config()` reference-count write.


## Plan of Work

Milestone 0 (baseline). Record the current allocation counts and add a byte count. `tidb_jemalloc::thread_allocations()` (`rust/crates/tidb-jemalloc/src/lib.rs`, feature `count-allocations`) counts allocations only; add `thread_allocated_bytes()` beside it. Bytes allocated is a proxy: copies into an existing buffer stay invisible, so Milestone 3 also lists the remaining per-statement `clone`/`to_owned` calls by reading the publish path. Run, from `rust/`:

    cargo nextest run --cargo-profile gate -p tidb-session --lib -E 'test(statements_stay_within_their_allocation_budgets)' --no-capture

and record each statement's count in `Surprises & Discoveries`. Then extend `tests_allocation_budget.rs` to also report bytes allocated per statement (the counting allocator in `tidb-jemalloc` with the `count-allocations` feature records sizes), with a budget per case. Acceptance: the test passes and prints counts and bytes for all five statements.

Milestone 1 (prototype: one shared block, reuse-if-unique). Before restructuring anything, prove the shape is safe and measure what reuse is possible. Add `StatementShared`, one `Arc` holding everything another goroutine or a `StmtContext` reaches: `RuDetails`, `ExecDetails`, `StatementCopStats`, `RUV2Metrics`, the Top SQL counter, `StatementPhases` (its own uncontended `Mutex`, written by the session goroutine and read by hooks), the digest and normalized text (`Arc<str>`), the Top RU user and the tagger's plan cell. The hooks, the tagger and the privilege closure become thin handles holding a clone of that one `Arc`, so a statement makes one allocation where it makes about fifteen today. The server door creates the block once (it already runs first) and `begin_statement_observation` adopts it; `publish_kv_context` runs once per statement. At the next door, `Arc::get_mut` on the session's previous block: if unique, assign each part its default in place (`*part = Default::default()`, no allocation; this needs no client change); otherwise allocate a new block. A test-supplied `ExecDetails` is caller-owned and is never reset. Count both outcomes with a debug counter.

Acceptance: the existing observation suites pass. A new test keeps a coprocessor sink alive across two statements and shows that the second statement got a fresh block and that the late write landed only in the first. Record the reuse rate for `select c1 from t where id = 3` repeated in `Surprises & Discoveries`. If something retains the previous statement's handles (for example a plan context kept for deferred rendering in `ProcessPlanInfo`), the rate will be near zero. Then find the retainer and release it at the next statement, which is Go's lifetime too, or accept fresh allocation: one allocation instead of about fifteen is still the main win.

Milestone 2 (session-owned record). The session-only part of `StatementObservation` (labels, flags, binding, original hints, the `StatementLogText` from commit `b8679e6fe6`) becomes a `StatementRecord` held in a small per-session stack with a free list of reset records, so suspended (`use_cur_session`) and nested (routed) observations keep working; the cross-goroutine part is the Milestone 1 block. The privilege closure stops copying the identity per plan build: the session keeps its identity snapshot (user and host `Arc<str>`, active roles `Arc<[..]>`, local temporary tables) as one `Arc`, rebuilt only when it changes, and the closure clones that `Arc`. Statement table names become `tidb_ast::Name` (inline for short names) instead of two `String`s per table. Acceptance: no per-statement `Arc::new` remains in `begin_statement_observation`, `statement_hooks` or `plan_privilege_check` except the Milestone 1 fallback; allocation budgets drop; all `tidb-session` observation tests pass (`tests_observation_batch`, `masking_policy_*`, `tests_explain`, statement summary and slow-log tests).

Milestone 3 (statement facts, borrowed). Add `StatementFacts<'a>` computed once at publish: user, current database, digests, plan digest, index names, tables, resource group, keyspace, charset and collation, prepared parameters, RU totals. `log_slow_query`, `summary_stmt`, `record_last_query_info` and Top SQL take `&StatementFacts`. `ProcessPlanInfo` publishes `plan_digest: Arc<str>`, `index_names: Arc<[String]>` and `plan_hints`/`plan_source` behind `Arc`, so a summary copies only when its digest's record is first created (the summary already borrows through `Cow`). Acceptance: `summary_stmt` and `log_slow_query` contain no `.clone()` of a `String` or `Vec` on the per-statement path (slow-statement-only branches excepted); budgets drop.

Milestone 4 (typed session variables). The per-statement name lookups become typed fields maintained by `SetSession` hooks, the pattern `SessionVars` already uses for `sql_mode` and `max_allowed_packet` (`rust/crates/tidb-variable/src/vars.rs`): `character_set_connection`, `collation_connection`, the redact-log mode (an enum, not a string compared per call), and the instance switches read through `instance_switch_on`. Acceptance: the sysvar test suites in `tidb-variable` and `tidb-session` pass, including SET round trips; no `system_value("...")` call remains on the publish path.

Milestone 5 (measure once). Build the release binary and run the testbed `read_write` and `point_select` at 64 and 256 threads against Go, back to back, as `server-vs-laptop-perf` in the memory notes describes. Profile once and recompute the observability share with the script used for the 8.8% baseline. Acceptance: observability own CPU below 6% at `read_write` 256; QPS not lower than before.


## Concrete Steps

All commands run from `rust/` under `/Users/qiliu/projects/tidb-wt/scripts/cargo-serial.sh` with `CARGO_INCREMENTAL=1 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0` and `--cargo-profile gate`. Per milestone: `cargo check --workspace --tests`, then the suites of the changed crates (`tidb-session`, `tidb-executor`, `tidb-stmtctx`, `tidb-stmtsummary`, `tidb-variable`, `tidb-sessionctx`), then `cargo build --locked -p tidb-server` before any push.


## Validation and Acceptance

Behavior must not change. The existing suites are the oracle for that: statement summary (v1 and v2 readers), slow log, Top SQL, process list, last-query info, RU, masking diagnostics and the integration replay (`cargo test --profile gate -p tidb-server --lib integration_corpus_matches_recordings -- --ignored`), which must stay at its baseline divergence count. Performance is accepted by the allocation and byte budgets (per commit) and the single testbed measurement (Milestone 5).


## Idempotence and Recovery

Each milestone is one commit or a short series that compiles and passes on its own; a milestone can be reverted alone. Milestone 1 keeps the fresh-allocation path, so disabling reuse is a one-line change if a stale-writer problem appears.


## Progress

- [ ] Milestone 0: baseline counts and byte budgets.
- [ ] Milestone 1: KV-shared block, reuse-if-unique, stale-writer test.
- [ ] Milestone 2: session-owned record stack; phases without `Arc<Mutex>`.
- [ ] Milestone 3: `StatementFacts`; `ProcessPlanInfo` shared fields.
- [ ] Milestone 4: typed session variables on the publish path.
- [ ] Milestone 5: one testbed measurement and profile.


## Surprises & Discoveries

- 2026-12-18: the per-statement profile cost is spread thin (`publish_statement_observation_inner` 0.35% self), so it never ranks in a top-N profile; the allocation counter misses copies into existing buffers and string-keyed lookups. Use the budgets plus a per-function inventory, not profile ranking.


## Decision Log

- 2026-12-18: reuse only when unique (`Arc::get_mut`), never reset a shared block in place. Rationale: KV threads can outlive the statement (late coprocessor responses, async commit secondaries, pipelined flush); Go's fresh allocation makes their late writes harmless, and reuse-if-unique keeps exactly that.
- 2026-12-18: a per-session stack of records, not one slot, because an internal statement on the current session suspends the outer observation and routed executions nest.
- 2026-12-18 (plan review): the hooks, tagger and privilege closure live in `StmtContext`, which executor workers reach and which can outlive the statement, so they stay owned handles; they become clones of one `StatementShared` `Arc` instead of separate objects copying the digest, user and texts. The first draft's "borrowed view" would not compile against those holders.
- 2026-12-18 (plan review): the door and `begin_statement_observation` both built KV-context state; the block is created once at the door and adopted.
- 2026-12-18 (plan review): reuse is measured before it is relied on (Milestone 1 records the rate); one allocation per statement is the guaranteed part of the win, reuse is a bonus.
- 2026-12-18 (plan review): Milestone 4 (typed variables) depends on nothing above and can land first or in parallel.


## Outcomes & Retrospective

(none yet)
