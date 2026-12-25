# Remove the layers and duplicates between Go-shaped code and its callers

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).

## Purpose / Big Picture

Most slow ports and most recent Go mismatches came from three kinds of debt:

1. **Translation layers**: a Rust-only vocabulary or wrapper between a
   Go-shaped type and its callers (the schema-lease error slot;
   `RegionBackoffBudget` halving Go's backoff budget; four transaction layers
   where Go has two). Every Go call site needs a second translation and
   divergences hide in the wrapper.
2. **Duplicate ports**: one Go concept ported twice, in two crates, drifting
   apart (`pkg/kv/key.go` in `tidb-kv` and `tidb-txnkv`; `pkg/kv` errors as
   generated terrors in `tidb-kv` and a hand-written `KvError` in
   `tidb-txnkv`; client-go's `tikverr` as `tikv_client::Error` and
   `StorageDriverError`).
3. **Crate boundaries that are not Go packages**: Go `pkg/kv` is split
   across `tidb-kv` and `tidb-txnkv`, with the dependency inverted
   (`tidb-kv` depends on `tidb-txnkv`), so a Go-shaped fix in one is blocked
   by the other (the `KvError` dedup could not use `tidb_kv::kv_errors` from
   inside `tidb-txnkv`).

The goal: a Go call site ports as written. One Go package is one crate, each
Go concept has one Rust port, callers hold client-go's types (`Backoffer`,
`KVTxn`), errors pass through whole, one `context.Context`.

## Progress

### B. Package boundaries and duplicates (new; next)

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
  the reads take `UnaryCallContext` where Go takes `ctx`, and the generic
  `kv_api::Snapshot` (associated types, not object-safe) is the Go
  interface the object-safe one should become; `scan` / `scan_regions`
  are Go `Iter` drained.

### F. Table access planning in Go's shape (user's decision, 2026-12-25)

`find_best_task_4_logical_data_source_paths` (`tidb-planner/src/find_best_task/
dispatch.rs`, 2,257 lines) holds what Go writes as `skylinePruning`,
`convertToPointGet`, `convertToBatchPointGet`, `convertToTableScan`,
`convertToIndexScan`, `convertToIndexMergeScan`, `constructDS2TableScanTask` and
`constructDS2IndexScanTask` (`find_best_task.go`, `exhaust_physical_plans.go`).
Facts Go keeps on `util.AccessPath` are looked up again by index id, and
`matchProperty` is ported twice. Done when each of those Go functions has one
Rust function of its name, which reads its facts from the path or the candidate
it is given. No behaviour of our own; moves and behaviour changes are separate
commits.

- [x] F1 One `match_property(ds, path, prop)`; `ConstCols` by position on the
  path (`const_col_ids` goes); Go 36e8a30ec4 (NULLs-high order) lands on it.
- [x] F2 `CandidatePath` (Go `candidatePath`: path, match result, matched sort
  columns, column maps) built once by `get_table_candidate` /
  `get_index_candidate` in `skyline_pruning`, and passed to every conversion.
- [x] F3 `convert_to_point_get` / `convert_to_batch_point_get` out of the loop.
- [x] F4 `convert_to_table_scan` (TiKV and TiFlash) and `convert_to_index_scan`,
  with `add_pushed_down_selection_4_physical_*`.
- [x] F5 `construct_ds_2_table_scan_task` / `construct_ds_2_index_scan_task`:
  the index-join probe leaves the ordinary conversions.
- [ ] F6 `find_best_task.go`, `exhaust_physical_plans.go` and `task.go`:
  one Rust file per Go file, functions under Go's names
  (`scripts/go-name-audit.py`).
- [ ] F7 Random tables and queries against Go: plans, rows, warnings (the
  planner's counterpart of `difftests/compare-parsers.py`), in the pre-gate.
  `difftests/compare-plans.py` exists (two running servers, seeds 13-16: at
  most 3 of 800 plans differ, no rows); wiring it into the pre-gate is open.

- [x] F8 (user's todo, 2026-12-25; moved before F2 on the user's "we must make
  sure the code shapes are aligned with Go") The harness finds shape
  debt itself. The 2,257-line function above passed every gate: the checks
  compare answers and narrow rules (locks, failpoints, blocking calls), never
  the shape of a function against Go's. A `scripts/go-shape-audit.py` ratchet
  in the pre-gate, with a baseline that may only shrink, reports:
  1. a Rust function much longer than the Go function it ports (length
     against Go's, not a fixed limit: Go has long functions too);
  2. one Rust function that cites many Go functions which have no Rust
     function of their own (merged ports);
  3. a Go function ported twice (two bodies citing it as their source);
  4. a Go function of an audited file with no Rust counterpart by name.
  Its first run lists the next restructuring targets outside the planner; it
  must report this function on the commit before F1, or it is not done.

- [x] F9 (user, 2026-12-25: "detect that a single implementation with multiple
  copies") `scripts/go-copy-audit.py` in the pre-gate: a run of code shared by
  two functions, a helper's name or a message in more crates than Go has it.
  Run on the commit before the errno text was merged, it reports that helper.

- [x] F10 (user, 2026-12-26: "find many more duplicate implementations") The
  copy check also reports: a copy whose helpers, types and texts were renamed
  (`same`), an edited copy (`near`), a small helper written again in another
  crate (`tiny`), a record declared twice (`type`), a constant table, and long
  texts of few words. `scripts/tests/test_go_copy_audit.py` plants one copy for
  each; the check before this missed six of its ten cases. The four new kinds
  hold 667 of the 1,287 known copies: they are G6's list too.

### G. The other merged functions (user, 2026-12-25; after F)

Measured on 2026-12-25 against Go master: 47 Rust functions over 400 lines, 17 in
Go. `match` tables are fine; these merge Go functions and are split one Rust
function per Go function, moves and behaviour changes in separate commits:

- [ ] G1 The rest of the plan search: `exhaust_physical_plans` (894 lines),
  `attach2_task_in` (973), `price_uncached` (803): one function per operator.
- [ ] G2 `run_insert_rows` (`tidb-executor/src/driver/dml.rs`, 1,299 lines, names
  33 Go functions): Go's `InsertValues`, `InsertExec`, `ReplaceExec`.
- [ ] G3 `plan_persisted_alter_table_job_step` (877), `build_alter_table_spec`
  (920), `on_reorganize_partition` (559, Go's 93): Go's `onXxx` job functions.
- [ ] G4 `serve_connection_inner` (663; Go `clientConn.Run`, `dispatch`) and
  `build_with_state` (526; Go's `buildXxx`).
- [ ] G5 Files: `tidb-sessionctx/src/stmt_context.rs`,
  `tidb-executor/src/driver/physical_builder.rs`, then `tidb-session`: one Rust
  file per Go file.
- [ ] G6 The copies `go-copy-audit.py --list` reports between crates, each moved
  to the lowest crate its callers share, a wrong copy replaced by the right one.
  First: Go's `strconv.Quote` and JSON quoting (5), durations (5), `datum_u64`
  and its kin (7), `net.SplitHostPort` (4), `path.Clean` (3), base64 and hex (3
  each), account host matching (2), auto_random and resource-group checks (2).

### H. Fix round for the rechecked findings (user, 2026-12-25)

The 463 medium and minor findings of the first audit were rechecked against
today's Rust and Go master: about 190 are fixed, about 245 are open in full or
in part, and about 45 new differences were noticed (`recheck` reports, one per
area). They are fixed in one round by one agent per area, in parallel.

How the round is run:
- One shared working tree and one build tree (a second build tree per agent
  does not fit the disk). Each agent owns the files it claims first; builds and
  test runs go through the build lock, type checks do not.
- The storage client is fixed in its own clone and copied into
  `third_party/tikv-client-rs` and its upstream together.
- Every fix has a test that fails before it: a recorded Go answer
  (`tidb-session/testdata/fix_<area>_go.txt`, sections registered in
  `unistore_cop/fix_<area>.rs`) or a unit test beside the code with Go's values.
- Skipped on purpose: Go's own defects, and differences that exist only
  because of a Go commit newer than the pinned one (H3 ports those).

- [x] H0 Table access planning committed; whole-workspace run on that base.
- [ ] H1 Areas in work: plan builder; physical planning and rules; built-in
  functions; expression core; types and codecs; DML and point reads; joins,
  aggregates and sorts; admin and SHOW; DDL; task framework, ingest and import;
  statistics and TTL; domain, schemas and tables; parser, hints and bindings;
  storage client. Sessions and the protocol start when their recheck is in.
- [ ] H2 Integration, by the coordinator: review every diff against Go, one
  commit per area, the changes agents could not make (another area's file,
  Cargo, baselines), whole-workspace tests, pre-gate, corpus replay, random
  plan comparison, each area's statements on a rebuilt server against Go,
  gate, push (both remotes and the client's upstream).
- [ ] H3 Port Go master's commits after the pinned one, then move the pin.
- [ ] H4 Read again what the fixes changed; repeat until a pass finds nothing.

### D. Continuous

- [ ] R3-3 (recon 2026-12-01) `UnaryCallContext` (236 refs / 42 files),
  `UnaryCancellation` (48) and `CancelHandle` are Go's `ctx` on the kv
  path: a deadline, cancellation, and the statement's RPC interceptor —
  which client-go carries as a `ctx` value
  (`interceptor.WithRPCInterceptor`, `tikvrpc/interceptor/interceptor.go:207`).
  Steps: (1) done 2026-12-01: `tidb_gocontext` has an async `Done()`
  (wakers, no thread per wait); Go's `context.AfterFunc` lands with its
  first caller in step 3; (2) done 2026-12-01: `UnaryCallContext` /
  `UnaryCancellation` are gone for `tidb_gocontext::Context`; the
  interceptor is a context value (`with_rpc_interceptor` /
  `get_rpc_interceptor_from_ctx`), `CancelHandle` is a `WithCancel` scope,
  `wait_with_call` selects on `Done()` and returns Go's `CtxError`
  (`CompletionError` went); the 10 ms / 5 ms cancel polls in cluster_peer
  and the autoid client are Go `select`s. Not Go, kept:
  `Context::without_deadline` (scans keep the caller's cancellation past
  the Rust-only per-call deadline) and the per-call `WithTimeout`s
  themselves (Go runs these calls on the statement `ctx`); (2) `UnaryCallContext` becomes `tidb_gocontext::Context`
  (deadline = `Deadline()`, interceptor = a context value), callers that
  build one take a `WithTimeout` child; (3) client-rust's `Cancellation`
  (its own context stand-in, 423 refs, upstream) is derived per call with
  `AfterFunc(ctx, cancellation.cancel)`, as client-go's `client_async.go:142`
  bridges its own; `CancelHandle` and `MppContext::check` go.
  Found 2026-12-01: client-rust splits Go's `ctx` in two of its own —
  `trace::TraceContext` (values: trace id, the RPC interceptor chain;
  122 refs there, 125 here) and `async_util::Cancellation` (423) — with
  deadlines passed beside them. The end state is one `Context` type in
  client-rust (client-go's `context.Context`), upstreamed, that
  `tidb_gocontext` re-exports; until then step 2 bridges at the client
  call (interceptor value -> `with_rpc_interceptor(TraceContext)`,
  cancellation -> a per-call `Cancellation`).
- [ ] R3-5 client-rust: `async_util::Cancellation` (423 refs) and
  `trace::TraceContext` (122) are one Go `context.Context` in client-go;
  in TiDB crates every client `Cancellation` is `default()` (Go
  `Background()`). One context type in client-rust, upstreamed, that
  `tidb_gocontext` re-exports; `AfterFunc` lands with it.
- [ ] R3 One `context.Context`: adopt the existing `tidb-gocontext` (do not
  write another) in place of `schemaver::Context`, serverstate
  `SleepContext`, `UnaryCallContext`, `CancelHandle`, `MppContext::check`;
  client `Cancellation` derives from it, retiring `mpp_backoff`'s external
  wait.
- [ ] R4 Tests on `tidb_session::testkit`, placed by Go test file.
- [ ] R5-1 (recon 2026-12-01) `pkg/sessiontxn/isolation`'s seven
  failpoints come with Go's TSO-count tests
  (`pkg/sessiontxn/txn_rc_tso_optimize_test.go`,
  `TestRcTSOCmdCount*`), a precise differential of when the providers
  request timestamps. Go counts `requestTsoFromPD` in `newOracleFuture`
  (the request is sent when the future is made): `prepareTxn` (the start
  ts), RR `getForUpdateTs`, RC `getOracleFuture` (made by
  `prepareStmtTS`, which the warm-up runs: `AdviseWarmup` from the
  planner's `AdviseTxnWarmup` and from
  `AdviseOptimizeWithPlanAndThenWarmUp`, after the advice may already have
  set the constant future); `RequestTsoFromPD` counts `updateForUpdateTS`
  (`CurrentVersion`, not a future). Rust requests lazily (the deferred
  snapshot's source asks at its first read), so its count differs where a
  statement prepares but does not use a timestamp. Steps: (a) Go
  `sessiontxn/failpoint.go`'s counters as session state (`TsoCounters`, Go
  keeps them in `sctx` values) reached through `TxnContext`; (b)
  `TxnContext::new_oracle_future` starts the request when made
  (`get_timestamp_async`) and the RC provider's `prepareStmtTS` makes it at
  warm-up, as Go; (c) the four failpoint sites plus
  `CallOnStmtRetry`, `injectTSOWaitDelay`,
  `injectOptimisticTxnRetryable`; (d) port the four `TestRcTSOCmdCount*`
  tests and fix what they show.
  Done (a)+(c) (2026-12-01): `tidb_sessiontxn::failpoint::TsoCounters` on
  the session, through `TxnContext::tso_counters`; all seven Go sites
  (`requestTsoFromPD` in `new_oracle_future` and the start-ts openers,
  `RequestTsoFromPD` in `updateForUpdateTS` through
  `TxnContext::current_version`, `waitTsoOfOracleFuture`,
  `tsoUseConstantFuture`, `CallOnStmtRetry`, `injectTSOWaitDelay`,
  `injectOptimisticTxnRetryable`). Ported
  `TestRcTSOCmdCountForTextSQLExecuteNormal`, ignored until (b): Rust
  requests 198 timestamps where Go requests 495 (2 per iteration, Go 5):
  Go also warms up in the planner (`optimize.go:361`, every plan that is
  not a fast plan) and read committed's `AdviseWarmup` makes the statement's
  oracle future at once (`prepareStmtTS`), before the advice can replace it
  by the constant one.
  Done (b) (2026-12-01): `ClusterTransactions::timestamp_future` (Go
  `GetTimestampAsync`) and `TxnContext::oracle` send the request when the
  future is made; the RC provider keeps Go's `stmtState`
  (`stmtUseStartTS` when the statement started before the transaction was
  prepared, the warm-up's oracle future, the advice's constant one) and its
  deferred snapshot waits on it; `StmtContext::advise_txn_warmup` (Go
  `AdviseTxnWarmup`) runs where Go's `Optimize` does for a plan past
  `TryFastPlan` (queries, DML, INSERT, a plan-cache miss) and for COMMIT /
  ROLLBACK, which now start on the provider (`onTxnManagerStmtStartOrRetry`)
  before they end the transaction. Go `TestRcTSOCmdCountForTextSQLExecute{Normal,Extra}`
  pass with Go's exact counts (495; all eleven Extra sections).
  Done (e) (2026-12-01): a prepared write starts its provider before the
  plan-cache lookup (Go `ExecuteStmt`'s one `OnStmtStart`), and the
  adapter's later event finds it started (it no longer starts a statement
  twice); `TestRcTSOCmdCountForPrepareExecuteNormal` passes (398).
  Done (f) (2026-12-01): a cacheable prepared DML is looked up inside the
  statement lifecycle, as a SELECT is, so a miss's subquery reads the bound
  snapshot; all four `TestRcTSOCmdCount*` pass with Go's counts.
  Was open (f): a prepared UPDATE whose WHERE holds a scalar subquery failed
  with "no statement snapshot is bound": its plan-cache miss evaluates the
  subquery (Go `EvalSubqueryFirstRow` during `Optimize`, reading through
  the provider) before the DML lifecycle binds the statement snapshot;
  queries look up inside the lifecycle. `...PrepareExecuteExtra` ported,
  ignored on it.
  Was open (e): EXECUTE looks up the plan cache before the provider's
  `OnStmtStart` publishes the advisor, so a miss's warm-up is lost
  (`cluster_session_node::execute_prepared`: a query starts its provider
  before the lookup, a write only after; a deferred "pending warm-up" flag
  run at the advisor's publication did not reach the prepared INSERT's
  miss -- the write's provider start must move before the lookup, as Go's
  `ExecuteStmt` orders it)
  (`TestRcTSOCmdCountForPrepareExecuteNormal` 397 vs 398, ignored;
  `...PrepareExecuteExtra` not yet ported, same cause). Not isolated by a
  test: `stmtUseStartTS` (mutant survives; the ported tests run explicit
  transactions).
- [ ] R5-47 (in progress; `txn_context_test.go` fully ported, all 19 tests.
  Landed: `RecordAssert`, `AssertTxnManagerInfoSchema`, the Compile / RunStmt /
  ShortPointGet / AfterBuildExecutor / AfterPessimisticLockErrorRetry sites,
  `pkg/testkit/stepped.go`, and the mismatches the tests found: `PrepareTxnCtx`'s
  schema refresh before a transaction statement; `PlanCacheStmt.SnapshotTSEvaluator`
  (a statement PREPAREd under `@@tx_read_ts` read the latest data); PREPARE's stale
  read processor (names resolve against the stale schema, `AS OF` refusals);
  a protocol PREPARE builds its plan (a missing table is 1146 at PREPARE); the
  `autocommit = 0` transaction enters unprepared (`isTxnPrepared`); `PrepareTxnCtx`
  enters nothing over a valid or pending transaction. Left: the sites
  `...InRebuildPlan`, `assertStmtCtxIsStaleness`, `assertTxnManagerForUpdateTSEqual`,
  `assertTSONotRequest`, the replica-option and prepare-staleness asserts,
  `AssertTxnManagerReadTS`, `AddAssertEntranceForLockError`, `ExecTestHook`, with
  the Go tests that enable them.)
  Go `sessiontxn/failpoint.go`'s assert machinery
  (`RecordAssert`, `AssertTxnManagerInfoSchema`, `AssertTxnManagerReadTS`,
  `AddAssertEntranceForLockError`, `ExecTestHook`) on the session's value
  map, its sites (`assertTxnManagerInRunStmt`, `...InCompile`,
  `...InRebuildPlan`, `...InShortPointGetPlan`, `...AfterBuildExecutor`,
  `...AfterPessimisticLockErrorRetry`, `assertStmtCtxIsStaleness`,
  `assertTxnManagerForUpdateTSEqual`, `assertTSONotRequest`,
  `assert{Batch,}PointReplicaOption`,
  `assertExecutePrepareStatementStalenessOption`), and Go
  `sessiontxn/txn_context_test.go` as its test.
- [ ] R5 Audits as gates: every Go `failpoint.Inject` in a ported package has
  a `tidb_failpoint` site; no `#[cfg(test)]` failpoint emulation; B1's census.
  2026-12-01: the census and the lock audit already gate;
  `scripts/go-failpoint-audit.py` (a ratchet on
  `go-failpoint-audit.baseline`) now gates the first: 534 of the 858
  failpoints in claimed Go packages have no Rust site (`--list`: ddl 96,
  executor 82, executor/join 32, session 22, store/copr 20, ...). The one
  `cfg(test)` emulation found (`tidb-placement`'s `MockMarshalFailure`
  thread-local) is a `tidb_failpoint` site now. Left: porting the missing
  sites (the count only falls).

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
`StmtCtxSession` (136 methods) and `PlanBuilder` fields. Go's `ExecuteStmt` →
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
    remaining cells into it, one per slice: `planned_apply`,
    plan-cache-unqualified, related table ids, affected rows, statement kind,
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
- [ ] E4 `PlanBuilder` reads its statement context instead of copied fields;
  one `planner.Optimize` entry (about 14 today).
- [ ] E5 Statement `context.Context` (with R3): the StmtCtx owns a cancel
  context; `Executor::open/next` take it; port Go's `ctx.Err()` sites and
  cancel-mid-statement tests.
- [ ] E6 Testkit parity (R4): streaming `tk.exec` record sets,
  `ExecWithContext`, `MockSessionManager`, the instance-plan-cache key.

Gates: one revertable commit per slice, with nextest on its crates. Each phase
ends with the scoped gate and replay; E2 and E3 also run the realtikv
transaction runners and sysbench. Sharing changes pass the stress rule.

## Surprises & Discoveries

- Go `pkg/kv` lives in two crates with the dependency inverted: `tidb-kv`
  (3.4k lines) depends on `tidb-txnkv` (14.3k lines, mostly `pkg/kv`
  modules plus store-driver pieces and the Rust facade). `pkg/kv/key.go` is
  ported in both; `pkg/kv/error.go` in both (generated terrors in `tidb-kv`,
  hand-written `KvError` in `tidb-txnkv`).
- Eleven error vocabularies on the kv / txn path where Go has one interface
  (references / files): `StorageError` 641/84, `KvError` 208/22,
  `TransactionCause` 130/24, `OptimisticCoordinatorError` 127/14,
  `StorageDriverError` 123/15 (gone), `LockSqlError` 120/16,
  `PessimisticLockFailure` 72/9, `ConvertedDriverError` 47/10,
  `TikvTransactionError` 45/4, `DuplicateKeyHint` 23/6, `ExtractedKeyError`
  (gone).
- A session's transaction is four layers where Go has two
  (`SessionTransaction` -> `TikvTxn` -> `TikvTransactionDriver` (folded) ->
  `SyncTransaction`; Go `LazyTxn` -> `tikvTxn{*tikv.KVTxn}`).
- Ports off the live path: `extract_key_err` (Go `extractKeyErr`) was used
  only by its test; commits went through `classify_cause`.
- A sharing refactor can break correctness silently: T32 made the
  transaction's snapshot shared but kept per-read retargeting
  (`SetSnapshotTS`), a race that passed its gate by timing.
- client-rust's typed errors are `#[error(transparent)]` variants, whose
  `source()` skips the typed error; Go's `errors.As` finds it. `chain` steps
  into them.
- `RegionBackoffBudget` set `backoff_weight: 1` (Go's nil vars weigh 2), and
  the batch-cop builders made their own budgets instead of the caller's.
- Some Go tests are racy in Go too (`TestMemoryControlWithUpdate`: ristretto
  admits the first of several queued sets of one key).

## Decision Log

- 2026-12-05: statement spine (E) next, from a reviewed plan: E0/E1 first
  (small, measurable), then E2 (the root), E3, E4. Stable AST node ids
  rejected for now. EXPLAIN ANALYZE's direct drain stays (Go
  `executeAnalyzeExec` drains too).

- 2026-11-30: package boundaries (B) before the rest of R2. R2b-3 was
  blocked by the inverted `tidb-kv` -> `tidb-txnkv` dependency, R2e needs the
  traits in `tidb-kv`, and migrating R2d's 30 caller files before the crates
  move would churn them twice.
- B2 by pure moves first, dedupe second (B3): a move is verified by
  `cargo check --tests`; a dedupe changes behavior where the copies drifted
  and needs tests.
- A sharing or ownership refactor (`&mut` -> `&self`, a handle shared by
  readers) states Go's ownership of each shared object (per reader, per
  statement, or shared and immutable) and stress-runs the tests on that path
  (30 runs under load) before it is pushed.
- A Go test that is racy in Go is reproduced under stress, its interleaving
  identified, and the Rust test pins the interleaving the test describes,
  citing Go's race; the product code stays Go's.
- R1 keeps the externally driven wait (`prepare_backoff` /
  `finish_backoff`) until R3 gives the backoffer the statement's ctx.

- 2026-11-30: B2.3 waits for R3. `TikvStore`'s runtime is process-global
  (`store_runtime()`, the stand-in for Go's scheduler), so the move is mostly
  placement (54 files) and touches the same copr / txn callers R3 rewrites;
  C fixes behavior (commit error codes and texts) and goes first.

## Outcomes & Retrospective

(at completion)

## Context and Orientation

Go owners: `pkg/kv`, `pkg/store/driver/{txn,error,backoff}`,
`pkg/sessiontxn/isolation`, client-go `txnkv/transaction`, `config/retry`.
Rust: `tidb-kv`, `tidb-txnkv`, `tidb-store-driver-txn`,
`tidb-store-driver-error`, `tidb-copr`, client-rust (`rust/third_party`).

## Validation and Acceptance

Each step: crate suites of every changed crate, a mutation-checked regression
test for any behavior change, then the scoped gate (tidb-server,
tidb-session) and the integration replay (baseline 11 divergences, 9 stale).
Pure moves: `cargo check --tests`, batched, one gate per batch. Sharing
changes: the stress rule above. Commit error text: real-TiDB captures (the
replay compares no error text).
