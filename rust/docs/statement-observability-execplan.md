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

Milestone 1a (plan facts once per plan). Measured first: per point select, the plan digest work (`physical_normalized_info`, `normalize_plan_node`, `normalize_flat_plan`, `table_access`, the `tidb_plancodec` encoders) makes about 11 allocations and the process-list plan info (`process_plan_info_over` in `rust/crates/tidb-executor/src/explain.rs`) about 7, every statement, for a plan whose shape repeats. Read Go first: where Go computes `StmtCtx.GetPlanDigest` and `ProcessInfo.Plan` (`pkg/planner/core`, `pkg/executor/adapter.go`), what it caches with a cached plan, and what it defers until a reader asks (`EXPLAIN FOR CONNECTION`, the summary's first record of a digest). Then compute these facts once per plan where Go's semantics allow it (with the plan-cache entry, or for the fast point plan keyed by its shape), and lazily otherwise. Acceptance: the point-select and prepared-point-select budgets drop by those sites' counts; `tests_explain`, process-list, summary and Top SQL tests pass.

Milestone 1b (KV request tagging once per statement). Each statement encodes its resource-group tag (`ResourceGroupTagBuilder::encode_tag_with_key`, `set_sql_digest`, `set_plan_digest`, the `tipb::ResourceGroupTag` encode) and links an RPC interceptor chain for the Top SQL KV counter (`RpcInterceptorChain::link`, `new_rpc_interceptor_with_passthrough`, `CallSlot::interceptor`): about 10 allocations for a point select, more for a statement with more requests. Go encodes the tag per request too (`ResourceGroupTagger`), but the bytes depend only on the statement's digests and the request's key label, so encode the digest part once per statement and the label per request; build the interceptor once per statement. Acceptance: budgets drop; Top SQL and resource-group tests (`tidb-topsql-*`, `tidb-session` Top SQL tests) pass.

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

- [x] Milestone 0: baseline counts and byte budgets; `allocation_sites_of_a_statement` (ignored test in `tests_allocation_budget.rs`) lists a statement's allocation sites.
- [x] Milestone 1a: process-list plan renderers shared (the plan digest needs no change, see Surprises).
- [x] Milestone 1b: resource-group tag encoded directly (5 allocations to 1 per request); interceptor function held inline. Open: the interceptor chain's `Arc<Vec>` (2 per snapshot read) and the call and Top SQL interceptors (1 each per statement).
- [ ] Milestone 1: shared block, reuse-if-unique, stale-writer test. Handed off 2026-12-18 to Part E1 of `rust/docs/go-shaped-hot-path-execplan.md` (prepared statements reuse executor and statement state).
- [ ] Milestone 2: session-owned record stack; phases without `Arc<Mutex>`. Handed off with Milestone 1.
- [ ] Milestone 3: `StatementFacts`; `ProcessPlanInfo` shared fields.
- [ ] Milestone 4: typed session variables on the publish path.
- [ ] Milestone 5: one testbed measurement and profile.


## Surprises & Discoveries

- 2026-12-18 Milestone 0 baseline (allocations, bytes per statement, after commit `b8679e6fe6`): point select `select c1 from t where id = 3` 337 / 44,088 B; `select *` 390 / 61,289 B; index lookup 1,081 / 245,173 B; range count 1,727 / 400,771 B; 50-column `select *` 853 / 216,519 B; prepared point select 228 / 29,953 B; prepared update 643 / 124,077 B. Byte counts repeat to within 0.1% run to run; byte budgets sit about 1% above them.
- 2026-12-18 Milestone 0 attribution (`allocation_sites_of_a_statement`, point select, about 348 allocations): observability is about 75 of them. SQL digest normalization about 15 (`digest_normalized`, `Normalizer`), observation lifecycle about 15 (`begin_statement_observation` 5, door 4, `finish_execute_stmt` 3, hooks, pending digest, process retain), plan digest about 11, KV request tagging about 10, runtime-stats wrappers about 7, process-list plan info 7. The first draft of this plan assumed the lifecycle was the bulk; it is a fifth, so Milestones 1a and 1b come first. The rest of the statement is transaction and KV (about 47), session and statement context (about 46), planning (about 35), executor build and run (about 30), parsing (about 12).
- 2026-12-18 Milestone 1a: a cached prepared execution already reuses the plan digest, as Go's plan cache does (`stmt.NormalizedPlan`, `stmt.PlanDigest`), and a text-protocol statement recomputes it in Go too (the non-prepared plan cache is off by default), so the digest work stays. `process_plan_info_over` built five lazy renderers (encodings, two brief plans, a pending cell, hints); the encodings and the end-of-statement brief plan now share one `StatementPlanRenderer` (`rust/crates/tidb-executor/src/explain.rs`): 3 fewer allocations and about 350 bytes per text-protocol statement. Lesson, the Milestone 1 risk in practice: merging the running brief plan into that shared renderer broke the session's statement-context pool (the prepared point select went from 228 to 266 allocations), because the process list keeps the running brief plan until the next statement publishes, and the renderer held the statement's pooled context. A source's holder decides what it may capture: a long-lived holder gets its own renderer over a derived context.
- 2026-12-18 Milestone 1b: `ResourceGroupTagBuilder` copied both digests into `Vec`s, copied them again into a `tipb::ResourceGroupTag` and encoded it: 5 allocations per tagged request. The digests now live inline in the builder and `encode_tag_with_key` writes the protobuf fields straight into one buffer; `the_tag_encodes_as_the_message_does` checks byte equality with prost across 324 field combinations. client-rust's `ConditionalRpcInterceptor` held its function in a second `Arc`. Point selects 5 fewer allocations, the prepared update 13 fewer.
- 2026-12-18: the test process logs at Debug, and at Debug Go and this port force the slow-log entry for every statement; the budget test sets the level to Info, as a server runs.
- 2026-12-18: the per-statement profile cost is spread thin (`publish_statement_observation_inner` 0.35% self), so it never ranks in a top-N profile; the allocation counter misses copies into existing buffers and string-keyed lookups. Use the budgets plus a per-function inventory, not profile ranking.


## Decision Log

- 2026-12-18: reuse only when unique (`Arc::get_mut`), never reset a shared block in place. Rationale: KV threads can outlive the statement (late coprocessor responses, async commit secondaries, pipelined flush); Go's fresh allocation makes their late writes harmless, and reuse-if-unique keeps exactly that.
- 2026-12-18: a per-session stack of records, not one slot, because an internal statement on the current session suspends the outer observation and routed executions nest.
- 2026-12-18 (plan review): the hooks, tagger and privilege closure live in `StmtContext`, which executor workers reach and which can outlive the statement, so they stay owned handles; they become clones of one `StatementShared` `Arc` instead of separate objects copying the digest, user and texts. The first draft's "borrowed view" would not compile against those holders.
- 2026-12-18 (plan review): the door and `begin_statement_observation` both built KV-context state; the block is created once at the door and adopted.
- 2026-12-18 (plan review): reuse is measured before it is relied on (Milestone 1 records the rate); one allocation per statement is the guaranteed part of the win, reuse is a bonus.
- 2026-12-18 (plan review): Milestone 4 (typed variables) depends on nothing above and can land first or in parallel.
- 2026-12-18 (user): the statement-lifecycle reuse (Milestones 1 and 2) moves to Part E1 of the hot-path ExecPlan, which starts from Go's point-get executor cache, so one plan owns the reuse contract.
- 2026-12-18 (after Milestone 0): order by measured allocations, not by the profile's inclusive time: plan facts (1a) and KV tagging (1b) before the lifecycle block (1).


## Outcomes & Retrospective

2026-12-18, after Milestones 0, 1a and 1b (commits `7e072e42dd`, `3ac7d88ac5`, `33fef658d4`, `0c7e59e7b2`; client-rust `e2e4b1f`): point select 337 to 328 allocations (44.1 to 43.6 KB), prepared point select 228 to 222, prepared update 643 to about 629 (it varies 628 to 630 run to run, so its budget keeps 2 of headroom). Earlier the same day `b8679e6fe6` removed the contended metric lookups, the global-config reference-count write and three SQL-text copies per statement, which the allocation count does not show.

What is left is a flat tail: no TiDB-side site of the prepared point select is above 6 allocations. The remaining observability items are each 1 or 2 allocations (the door's tagger and SQL copy, the interceptor chain's `Arc<Vec>`, the Milestone 1 shared block for about 8 more). The largest remaining sites are elsewhere and need the same reuse-if-unique design and its lifetime care: the MaxTS point read builds a full snapshot graph per read (`TikvTxn::max_ts_snapshot` 6, `TxnManager::enter_new_txn` 5, `ClusterTableStorage::clone_box` 4), and client-rust copies each request once to apply the resource-control patch (`clone_request` 5), because the plan keeps the request for retries while the batch transport needs its own; client-go mutates the request in place. Two cautions for the next reader of the tracer: a unistore session runs without 1PC and async commit (Go's bootstrap turns both on only for a TiKV store), so pass `TRACE_SETUP='set tidb_enable_1pc = 1;set tidb_enable_async_commit = 1'` for the server's write path; and the test transport (`tidb_unistore::redirector::RedirectedClient`) copies each request to apply the resource-control patch, which the production batch transport folds into the one copy it makes anyway. With 1PC a prepared one-row update makes about 529 allocations, 178 in client-rust; its largest production-path cluster is MemDB iteration at commit (`ArtIterator::new`, `BaseIter::seek`, `iter_with_flags`, `commit_mutations_from_memdb_with_filter`, about 16), where the iterator keeps its stack in two `Vec`s and copies each key and value that Go's iterator reads from the arena. Since then the iterator keeps its DFS stack and its key and value copies inline (`smallvec` 1.16.6, spilling to the heap only for a deep tree or a long key or value): 11 fewer allocations per one-row update (629 to 618 without 1PC, 529 to 518 with it), for about 500 more bytes per iterator. Milestones 1, 2, 3 and 4 stay open; take them up when the CPU they save is worth more than the remaining scheduler and transport work.
