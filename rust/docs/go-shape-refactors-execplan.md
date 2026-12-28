# Remove the layers and duplicates between Go-shaped code and its callers

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).
It holds remaining work only; finished steps live in commit messages.

## Purpose / Big Picture

Most Go mismatches and slow ports come from three kinds of debt:

1. **Layers**: a Rust-only vocabulary or wrapper between a Go-shaped type and its
   callers, such as four transaction layers where Go has two. Every Go call site
   needs a second translation, and differences hide in the wrapper.
2. **Duplicate ports**: one Go function or helper written more than once, drifting
   apart.
3. **Merged functions**: one Rust function that holds what Go writes as many, so
   it cannot be compared with Go, and hides what was left out.

The goal: a Go call site ports as written. One Go package is one crate, each
Go concept has one Rust port, callers hold client-go's types (`Backoffer`,
`KVTxn`), errors pass through whole, one `context.Context`.

## Progress

### Order of work (user, 2026-12-26: "a plan to fix the structural divergence and remove duplicated implementations")

This section orders the lettered items below; their details stay there.
Measured on 2026-12-27 (`docs/parity/go-shape.tsv`, `go-copy.tsv`):

- Copies: 1,629 known: 274 idle ports, and 1,355 others, including the helper names
  and messages that several crates repeat, and look-alikes not yet judged.
- Shape: 238 known: oversized functions, functions that merge several Go functions,
  and Go functions ported twice (the last judged: what is left are the layers of one
  port that name the same Go function).
- Layers: a transaction has four layers (Go two); statement state is copied
  through `StmtContext`'s 240 setters and three snapshot types; cancellation has
  `CancelHandle`, the client's `Cancellation` and `TraceContext` beside Go's one
  `context.Context`; `TikvStore` stands for client-go's
  `KVStore` in 51 files.

Rules for every step:

1. Compare the copies with Go before merging them. Where they differ, one is a
   bug: a recorded Go answer or Go's own test fails first, then the copy that
   matches Go stays, in the crate of the Go package that owns it. If a caller
   cannot depend on that crate, the crate boundary is wrong: fix it or record it,
   do not add a shared helper crate Go does not have.
2. A move and a behaviour change are separate commits.
3. A split takes Go's function names, signatures and file. The Go tests of the
   functions it creates are ported in the same step (about half of Go's 10,377
   tests have no Rust test of their name).
4. The baselines only shrink, but zero is not the goal: the copy check also lists
   code that only looks alike (signed and unsigned twins, wrappers, `match`
   lists). Each entry is judged once: merged, or kept with a written reason.
5. A step on a statement's hot path compares the statement budgets before and
   after, and allocates nothing new. A testbed run closes P2, P3 and P4.
6. One commit per family or Go file, one gate and push per six to ten commits,
   with the whole suite, corpus replay and random plans before the gate.

Steps:

- [ ] P0 The checks see more. Done: `go-copy-audit.py` reports a port that Go calls
  and Rust does not (`idle`). Some have a live function that cites the same Go
  function; the rest are dead, live under another name, or unported behaviour, and
  each is read against Go's caller. `go-metric-audit.py` compares
  the metric families with Go's, `go-log-audit.py` the log messages and the names of recovered panics
  (`docs/parity/go-log.tsv`), `go-unported-audit.py` the functions and tests Rust
  never names (`docs/parity/go-unported.tsv`), and `difftests/compare-*.py` two
  running servers: statements, random plans, metrics, system variables. The copy check's `std` kind names Go standard-library behaviour
  written outside its shared crate (strconv, URLs, hex, base64, JSON). Open:
  configuration defaults written as constants beside the setting; the Go commit
  ledger; reading the 3,900 Go tests Rust never names, package by package; random plans in the pre-gate (F7).
- [ ] P1 Copies between crates (G6), bugs first. It starts by rechecking the 36
  groups found by reading (12 already lost at least one copy) and listing the
  open ones here:
  a. the 280 idle ports, those with a live twin first;
  b. statement semantics written twice between planner, executor and DDL;
  c. standard-library behaviour still written in place: quoting, times, varints;
  d. autoid, statistics, import and task-framework helpers, with B4 (the second
     region scan of the ingestor, which retries at a fixed second where Go backs off
     from 10 ms);
  e. messages and records declared twice; the missing log messages, one Go file at a
     time, with the product `eprintln!` lines that bypass the logger.
  Found, open: Go's one `ddl/util.Watcher` is written in `tidb-schemaver` and in
  `tidb-ddl-serverstate`, over two etcd interfaces.
  Merged so far: the etcd session and its keepalive (8 copies), autoid's
  `RunInNewTxn` loops, the statement count of a transaction, the plan decoding of
  the statement summary, panic texts, log-field constructors, request-source
  options, the etcd watch error, partition definitions, region-split keys, strconv,
  URL forms, hex, base64, the JSON null rules, the timer's JSON decoder.
  Done: every entry between crates is merged or has its reason.
- [ ] P1b Before any split: port the newer Go commits and move the pin (H3), so
  that P2 splits against today's Go; then finish the audit's open packets and
  the areas the search for duplicates did not reach (ranges, cost and selectivity, partition pruning, chunk, spill and sort, BR and
  ingest, object stores, PD access, status routes, collation, histogram blobs).
  A wrong answer there matters more than the shape of a function.
  Unported and found by the metric and idle checks: the global memory arbitrator,
  NextGen ingest through the TiKV worker (`pkg/ingestor/ingestcli`), the affinity
  reconciler, the instance plan cache's eviction and metrics.
  About 40 product sites drop the stop that `tracker.consume` returns, where Go's
  `Consume` panics at once; Rust stops only at the next check.
- [ ] P2 The merged and oversized functions, with their files (F6, G5).
  The copies inside one crate go with the function that holds them; what is
  left is merged at the end of the step. In this order:
  a. (done) INSERT, REPLACE and LOAD DATA: `insert_common.rs`, `insert.rs`,
     `replace.rs`, `batch_checker.rs`;
  b. (done) DDL: the submitter is `Executor` with one method per Go executor method.
     The owner's worker is `job_worker.rs`, with one `run_one_job_step` for jobs and
     sub-jobs, and its steps are Go's functions in Go's files, over one
     `update_schema_version`. CREATE TABLE is built by `create_table.rs`, partitions
     are built and checked by `partition.rs`, in Go's order;
  c. (done) plan search: attaching to tasks is `tidb-planner/src/task.rs`, enumerating
     candidates `find_best_task/exhaust_physical_plans.rs` and the operators' files in
     `tidb-planner-core-operator-physicalop`, the cost model `plan_cost_ver1.rs` and
     `plan_cost_ver2.rs` over the state in `find_best_task/coster.rs`;
  d. (done) the connection is `clientConn` in `conn.rs`, `conn_stmt.rs` and
     `conn_stmt_retry.rs`; `show/exec.rs` is `ShowExec.fetchAll` over one function
     per SHOW; the columns of fixed results are in `tidb-planner/src/show_schema.rs`;
  e. (done) executor building: `ExecutorBuilder` in `tidb-executor/src/builder.rs` has
     one method per Go `executorBuilder` method, and each reader's own code is in Go's
     file (`point_get.rs`, `mem_reader.rs`, `index_merge_reader.rs`, ...). UPDATE and
     DELETE are `update.rs` and `delete.rs`, the joins `merge_join.rs`,
     `hash_join_v1.rs`, `hash_join_v2.rs` and the index joins' files;
  f. the rest by size.
  Not here: functions P3 removes or rewrites (`execute_general`,
  `plan_and_execute_parsed_statement`).
  Done: no merged function; no function over twice Go's length without a reason.
- [ ] P3 Statement state (E2-E5): one `StmtCtx` per statement, session variables
  read instead of copied, one `ExecuteStmt` and one `Compile`.
  Two halves that touch different files: the statement context and the session
  variables (E2, E4), and the one `ExecuteStmt`/`Compile` (E3, E5).
  Order of the first half:
  a. what a statement writes into its context although only a `SET`, a `USE` or
     a login changes it moves to one shared value the context points at. This is
     the part a statement pays for: of the 158 us per read_write_text
     transaction that `statement_context_of` takes (7.4 us per statement,
     g142a), about 48 us are these writes and the context's reset. Trackers and
     runtime statistics, about 50 us, are reset per statement in Go too;
  b. `StmtVars` and `StatementVarSnapshot` become one struct of typed values
     behind that pointer, filled by the variables' `SetSession` hooks as Go's
     `SessionVars` fields are, one family per commit. `session_stmt_vars` fills
     `StmtVars` in one struct literal and `StatementVarSnapshot` keeps only what
     the context does not hold; both run only after a `SET`, so this is for
     maintenance, not speed;
  c. (done) `PlanBuilder` reads the statement context.
- [ ] P4 Transactions and cancellation (R2b-5, R2e, R3, B2.3): `LazyTxn` over
  `tikvTxn`, one `kv.Transaction`, one `context.Context`, client-go's `KVStore`
  in the coprocessor and transaction code. Client changes go upstream together.
  A locking point read is wrapped in `SelectLockExec` over a widened schema
  (`point_get.rs`, `with_select_lock`); Go's `PointGetExecutor` locks its own key, also
  in an optimistic transaction, where it flags it.
- With P3 and P4: the remaining assert sites (R5-47) and testkit (E6, R4). In every
  step: the failpoints of the Go functions it touches (R5). F7 belongs to P0.
- [ ] P5 Read everything P1-P4 changed against Go once more, until a pass finds
  nothing.

Why this order: P1 removes copies a split would otherwise carry along, and
copies that differ from Go are bugs users can hit. P2 makes each function comparable with Go, which
P3 and P4 need, since they change the signatures of the same functions. P3 comes
before P4 because the statement owns the context that P4 passes down.

Differences kept on purpose are in `docs/differences-from-go.md` and are not part
of this plan.

### B. Package boundaries and duplicates

- [ ] B2.3 Store-driver modules out of `tidb-kv`. Not a pure move: a move of
  `driver/tikv_store` into `tidb-store-driver` is a cycle (`tidb-store-driver`
  depends on `tidb-copr` and `tidb-store-driver-txn`, which use `TikvStore`).
  The cycle is a mismatch: Go's `pkg/store/copr` and `pkg/store/driver/txn`
  hold client-go's `*tikv.KVStore`; only `pkg/store/driver`'s `tikvStore`
  wraps it. Rust's `TikvStore` (54 files, 17 crates) is used as client-go's
  `KVStore` plus a runtime. So B2.3 is a layer removal (like R1): copr and
  txn take client-go's `KvStore`, and only Go's `tikvStore` moves to
  `tidb-store-driver`, with `gc_state` and `tikv_region_store`.
  Recon: `TikvStore` = client-go's `KVStore` (`store`, `pd_http_client` =
  Go `KVStore.pdHttpClient`) + Go `tikvStore`'s `meta_service_info` + a
  Rust tokio `runtime`. Copr and txn use `.store()`, `block_on`/`runtime`,
  `check_visibility` and `cluster_id`: client-go `KVStore` calls and the
  sync-over-async glue. Step 1: copr and txn hold client-go's `KvStore`
  (which already owns its `StoreRuntime`); step 2 (with R3): the runtime glue.
  Found 2026-12-01: client-rust's `StoreRuntime` holds PD, the safe point and
  the cluster id but no tokio runtime, so copr / txn's `block_on` (10 sites)
  and `runtime()` (3) still need the one `TikvStore` carries; step 1 cannot
  drop `TikvStore` from them before the sync-over-async glue has a home.
  B2.3 therefore rides with R3-5 (one client context, whose calls the
  blocking callers wait on).
- [ ] B4 (found 2026-12-11) The ingestor scans regions through its own
  `localhelper::SplitClient` and a per-key `ImportClient::get_region`, retried
  a fixed second at a time up to 20 times (`region_job.rs`
  `generate_region_jobs`). Go `generateJobForRange` (ingestctrl/local.go)
  calls br's `split.PaginateScanRegionWithCodecAware` over `split.SplitClient`
  (10 ms -> 2 s backoff, 1800 attempts), both already ported in
  `tidb-br::restore::split`. Port: the ingestor holds `tidb_br`'s
  `SplitClient`, `generateJobForRange` + `newRegionJobs` as Go writes them,
  and the local trait goes. Visible cost today: `region_job::tests::
  test_do_import` waits 40 s on the fixed retries.

### C. Commit error path (R2 continued, after B)

- Held (2026-12-01): fair locking starts at the first lock of a
  statement (the provider sets the switch; the driver arms it), not in
  `OnPessimisticStmtStart` itself: Rust runs that hook before the executor
  build that activates the transaction, while Go runs it after (so Go's
  `p.txn != nil` always holds there). Equivalent; moving the hook after the
  build is part of the adapter's restructure.
- [ ] R2b-5 `SessionTransaction` (state behind a Mutex) against Go
  `LazyTxn`: the fourth layer folds or becomes `LazyTxn`'s shape.
  Recon 2026-12-01: the stack is `LazyClusterTransaction` (session, 710
  lines: Go `LazyTxn`'s pending state) -> `dyn OpenClusterTransaction`
  (domain-core) -> `SessionTransaction` (store-driver-txn, Mutex'd
  `Optimistic | Pessimistic{lock_values} | Finished`) -> `TikvTxn`; Go is
  `LazyTxn` -> `tikvTxn{*KVTxn}`. `OpenClusterTransaction` (34 methods:
  activation, snapshot, commit / rollback, the lock family,
  for-update-ts, option setters) is a second Go `kv.Transaction` beside
  `tidb_kv::kv_storage::Transaction`. Order: (1) one `kv.Transaction`
  trait in `tidb-kv` with Go's method names, the lock family as Go's
  `LockKeys(ctx, lockCtx, keys)` with `LockCtx`; (2) `TikvTxn` implements
  it (Go `tikvTxn`), and `SessionTransaction`'s per-state fields
  (`lock_values` = `LockCtx.Values`, fair locking, assertion level) move to
  where Go keeps them; (3) `LazyClusterTransaction` holds it as `LazyTxn`
  holds `kv.Transaction`, and `SessionTransaction` goes.
  Step 1b (recon 2026-12-01): Go `newLockCtx` (`executor/select.go:339`)
  is built in `TikvTxn::acquire` from the applied `StatementKvContext`
  (killed, lock_expired, lock_wait_start, max_execution_deadline, tagger)
  and the transaction's own `for_update_ts` / `check_existence`. In Go the
  executor builds it from `sessionVars` and
  `TxnManager.GetStmtForUpdateTS()`, and `OnDeadlock` pushes the deadlock
  history (Rust records it in `acquire_statement_locks`). Order: (i)
  `new_lock_ctx` in `tidb-executor` from the statement's inputs, the
  session's `lock_txn_keys` / `lock_pessimistic_statement_with` call one
  `OpenClusterTransaction::lock_keys(lock_ctx, keys)`; (ii) the statement's
  `for_update_ts` moves to the txn provider (session), where Go's
  `GetStmtForUpdateTS` reads it; (iii) `StatementKvContext` splits into
  ctx values (R3-5) and the session vars `newLockCtx` reads. Found after
  1b-1: (ii) comes first. The two live lock sites are the session's
  statement lock (`lock_txn_keys`) and the executor's in-execution lock
  (`TableStorage::lock_keys_for_read`, `access_path.rs`, Go
  `PointGetExecutor.lockKeyIfNeeded`); the executor cannot build a
  `LockCtx` until it can read the statement's `for_update_ts`, which today
  only `TikvTxn` holds.
- [ ] R2e `kv.Transaction` / `kv.Storage` with Go's method set in `tidb-kv`
  (B2 puts them there): writes through the MemBuffer's `Set` / `Delete`;
  `Commit(ctx)` takes no mutations. Left: `Storage::begin_read_only`
  (Go `GetSnapshot` returns a `Snapshot`, not a transaction). After R3:
  the reads take Go's `ctx`; the generic
  `kv_api::Snapshot` (associated types, not object-safe) is the Go
  interface the object-safe one should become; `scan` / `scan_regions`
  are Go `Iter` drained.

### F, G, H. Planner files, the other files, newer Go commits

- [ ] F6 `find_best_task.go`, `exhaust_physical_plans.go` and `task.go`:
  one Rust file per Go file, functions under Go's names
  (`scripts/go-name-audit.py`).
- [ ] F7 Random tables and queries against Go: plans, rows, warnings.
  `difftests/compare-plans.py` does it with two running servers; wiring it into
  the pre-gate is open.
- [ ] G5 Files: `tidb-sessionctx/src/stmt_context.rs`, then `tidb-session`: one Rust
  file per Go file.
- [ ] G7 ADD INDEX reads its rows as Go does. Go's `tableScanWorker` sends a
  coprocessor table scan (`buildTableScan`, `buildDAGPB`) with the index condition
  and the generated columns' cheap expressions pushed down
  (`pkg/ddl/copr/projection.go`), and its ingest worker encodes the chunk. Rust
  scans whole rows as KV pairs (`table_backfill.rs`, `fetch_ingest_rows`) and
  decodes them on the node; `tidb-ddl-copr` holds an older `CopContext` that
  nothing uses. `buildOneRowTableScan` (`reorg.go`) belongs to it.
- [ ] G6 The copies `go-copy-audit.py --list` reports between crates, each moved
  to the lowest crate its callers share, a wrong copy replaced by the right one.
- [ ] H3 Port Go master's commits after the pinned one, then move the pin.
- [ ] H4 Read again what the fixes changed; repeat until a pass finds nothing.

### D. Continuous

- [ ] R3-3 `CancelHandle` (83 references in 29 files) goes for
  `tidb_gocontext::Context`; the client's `Cancellation` is derived per call with
  `AfterFunc(ctx, cancellation.cancel)`, as client-go's `client_async.go:142`
  bridges its own. Not Go, kept: `Context::without_deadline` and the per-call
  `WithTimeout`s (Go runs these calls on the statement `ctx`).
- [ ] R3-5 client-rust: `async_util::Cancellation` (423 refs) and
  `trace::TraceContext` (122) are one Go `context.Context` in client-go;
  in TiDB crates every client `Cancellation` is `default()` (Go
  `Background()`). One context type in client-rust, upstreamed, that
  `tidb_gocontext` re-exports; `AfterFunc` lands with it.
- [ ] R3-6 The DDL notifier's running statement is not cancelled at shutdown (Go
  cancels its context), so a shutdown can wait for a leftover lock's TTL (12 s seen).
- [ ] R3 One `context.Context`: the existing `tidb-gocontext` (do not write
  another) in place of `CancelHandle`;
  client `Cancellation` derives from it, retiring `mpp_backoff`'s external
  wait.
- [ ] R4 Tests on `tidb_session::testkit`, placed by Go test file.
- [ ] R5-47 Go `sessiontxn/failpoint.go`'s assert sites that have no Rust
  counterpart:
  `...InRebuildPlan`, `assertStmtCtxIsStaleness`, `assertTxnManagerForUpdateTSEqual`,
  `assertTSONotRequest`, the replica-option and prepare-staleness asserts,
  `AssertTxnManagerReadTS`, `AddAssertEntranceForLockError`, `ExecTestHook`, with
  the Go tests that enable them.
- [ ] R5 Audits as gates: every Go `failpoint.Inject` in a ported package has
  a `tidb_failpoint` site; no `#[cfg(test)]` failpoint emulation; B1's census.
  `scripts/go-failpoint-audit.py --list` names the 118 of 858 failpoints without
  a Rust site; the count only falls.

### E. Statement spine (new, 2026-12-05; after the calc-found-rows port)

Why: the Go files with the most master churn since 2026-07-10 are
`session.go` (43 commits), `planbuilder.go` (35), `sysvar.go` (32) and
`tidb_vars.go` (30). Their Rust counterparts carry the thickest copy layers.
Porting Go's one-field `StmtCtx.IgnoreCalcFoundRows` touched 11 files, and two
of its bugs came from the split pipeline: a per-statement reset ran after
preprocess, and DDL dropped the walk's noop warnings.
Root cause: Rust inverts Go's crate direction (`tidb-sessionctx` depends on
`tidb-variable`, and `tidb-stmtctx` is a 437-line stub). `StmtContext` is a
copy-on-write `Arc` (~298 fields, 216 `with_*` setters; Go has 142 fields), so
per-statement state lives in session-owned cells. Session variables are copied
through `StatementVarSnapshot` (~130 fields), `StmtSessionVars`,
`StmtCtxSession` (105 methods). Go's `ExecuteStmt` →
`ResetContextOfStmt` → `Compile` → `runStmt` runs as two orchestrators
(`dispatch.rs` and the cluster node's `run_statement`), three compile
functions and about 20 entry points.
Deferred: stable AST node ids. The marker scheme covers Go's pointer-keyed
maps, and the one painful identity match (the precompiled walk found by deep
AST equality) disappears with E3.

- [ ] E2 One StmtCtx per statement:
  - E2.0 Classify every `StmtContextData` and `Session` field as a Go
    `StatementContext` field, a SessionVars snapshot, an expression-context
    property, a session handle, `TxnCtx`, or `session`.
  - `StmtCtxShared` (Go `stmtCtxMu` plus the atomics) is fresh at the
    `ResetContextOfStmt` boundary (`begin_statement_execution`). Move the
    remaining cells into it, one per slice: plan-cache-unqualified, related table ids, affected rows, statement kind,
    `in_set_session_states_stmt` (a Go StmtCtx field; set by SimpleExec, read
    at other statements' boundaries, so it waits for E3). Each slice deletes
    the session field, the session-state field, the accessor and the manual
    reset.
  - Then typed sysvars behind one copy-on-write `Arc`, one family per slice,
    with a sysbench ladder before and after.
- [ ] E3 One `ExecuteStmt`/`Compile`:
  - A `CompiledStmt` (Go `ExecStmt`) carries the walked statement and the
    preprocess answers; `precompiled`/`take_precompiled_preprocess` go.
  - One `execute_stmt` in `executeStmtImpl` order; the node's `run_statement`
    keeps connection-level work only.
  - The four inlined `GetPlanFromPlanCache` step-3 sites become one call.
- [ ] E4 One `planner.Optimize` entry. Today: `optimize_query`, `optimize_dml`, `insert_plan` and `optimize_stmt` (SHOW, IMPORT's query, ADMIN SHOW DDL JOBS), all over one `PlanState`; joining them waits for the one `Compile` (E3).
- [ ] E5 Statement `context.Context` (with R3): the StmtCtx owns a cancel
  context; `Executor::open/next` take it; port Go's `ctx.Err()` sites and
  cancel-mid-statement tests.
- [ ] E6 Testkit parity (R4): streaming `tk.exec` record sets,
  `ExecWithContext`, `MockSessionManager`, the instance-plan-cache key.

Gates: one revertable commit per slice, with nextest on its crates. Each phase
ends with the scoped gate and replay; E2 and E3 also run the realtikv
transaction runners and sysbench. Sharing changes pass the stress rule.

## Surprises & Discoveries

- A sharing refactor can break correctness silently: T32 made the
  transaction's snapshot shared but kept per-read retargeting
  (`SetSnapshotTS`), a race that passed its gate by timing.
- Some Go tests are racy in Go too (`TestMemoryControlWithUpdate`: ristretto
  admits the first of several queued sets of one key).
- An out-of-memory action runs under its tracker's action lock, which an
  allocation under way takes next: it must never wait for that allocation. The
  row container's own spill states did, and spilling statements could hang.
- Two test failures seen once and not explained: `tests_explain::
  a_parallel_projection_swaps_in_its_last_output_like_go` (4.25 KB for 3.92), and
  `a_statements_requests_carry_its_label_as_their_source` (three requests without
  a source while `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` ran; Go labels every
  internal request).

## Decision Log

- A sharing or ownership refactor (`&mut` -> `&self`, a handle shared by
  readers) states Go's ownership of each shared object (per reader, per
  statement, or shared and immutable) and stress-runs the tests on that path
  (30 runs under load) before it is pushed.
- A Go test that is racy in Go is reproduced under stress, its interleaving
  identified, and the Rust test pins the interleaving the test describes,
  citing Go's race; the product code stays Go's.

## Context and Orientation

The transaction path: Go `pkg/kv`, `pkg/store/driver/{txn,error,backoff}`,
`pkg/sessiontxn/isolation`, client-go `txnkv/transaction`, `config/retry`; Rust
`tidb-kv`, `tidb-store-driver-txn`, `tidb-store-driver-error`, `tidb-copr`,
`third_party/tikv-client-rs`.

## Validation and Acceptance

Each step: the suites of every changed crate, a regression test that fails before
any behavior change, then the gate and the integration replay (no divergence).
Pure moves: `cargo check --tests`, batched, one gate per batch. Sharing
changes: the stress rule above. Commit error text: real-TiDB captures (the
replay compares no error text).
