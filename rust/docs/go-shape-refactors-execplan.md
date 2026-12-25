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

### Order of work (user, 2026-12-26: "a plan to fix the structural divergence and remove duplicated implementations")

This section orders the lettered items below; their details stay there.
Measured on 2026-12-26 (`docs/parity/go-shape.tsv`, `go-copy.tsv`):

- Copies: 1,641 known: 383 idle ports, and 1,258 others including 269 helper names and 154 messages that several
  crates repeat; about two fifths of the pairs of code lie between crates.
- Shape: 166 oversized functions, 46 that merge several Go functions, 61 Go
  functions ported twice.
- Layers: a transaction has four layers (Go two); statement state is copied
  through `StmtContext`'s 209 setters and three snapshot types; cancellation has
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
  and Rust does not (`idle`, 383). Of these 68 have a live function that cites the
  same Go function; the rest are dead, live under another name, or unported
  behaviour, and each is read against Go's caller. Open: constants and idioms
  rewritten beside their helper. The Go test ledger and the Go commit
  ledger join the source checks.
- [ ] P1 Copies between crates (G6), bugs first. It starts by rechecking the 36
  groups found by reading (12 already lost at least one copy) and listing the
  open ones here:
  a. the 383 idle ports, those with a live twin first; the 61 functions ported twice;
  b. statement semantics written twice between planner, executor and DDL;
  c. standard-library behaviour: quoting, URLs, base64 and hex, times, varints;
  d. autoid, statistics, import and task-framework helpers, with B4 (the second
     region scan of the ingestor, which retries at a fixed second where Go backs off
     from 10 ms);
  e. messages and records declared twice.
  Done: every entry between crates is merged or has its reason.
- [ ] P1b Before any split: port the newer Go commits and move the pin (H3), so
  that P2 splits against today's Go; then finish the audit's open packets and
  the areas the search for duplicates did not reach (ranges, cost and selectivity, partition pruning, chunk, spill and sort, BR and
  ingest, object stores, PD access, status routes, collation, histogram blobs).
  A wrong answer there matters more than the shape of a function.
- [ ] P2 The merged and oversized functions (G1-G4), with their files (F6, G5).
  The 497 copies inside one crate go with the function that holds them; what is
  left is merged at the end of the step. In this order:
  a. INSERT and REPLACE: `run_insert_rows` (994 lines, 16 Go functions);
  b. ALTER TABLE: `build_alter_table_spec` (873),
     `plan_persisted_alter_table_job_step` (808), `on_reorganize_partition` (524);
  c. plan search: `attach2_task_in` (835), `exhaust_physical_plans` (773),
     `price_uncached` (699);
  d. the connection and SHOW: `serve_connection_inner` (563), `fetch_show`;
  e. executor building: `build_with_state` (478); then the rest by size.
  Not here: functions P3 removes or rewrites (`copy_statement_vars`,
  `execute_general`, `plan_and_execute_parsed_statement`).
  Done: no merged function; no function over twice Go's length without a reason.
- [ ] P3 Statement state (E2-E5): one `StmtCtx` per statement, session variables
  read instead of copied, one `ExecuteStmt` and one `Compile`.
- [ ] P4 Transactions and cancellation (R2b-5, R2e, R3, B2.3): `LazyTxn` over
  `tikvTxn`, one `kv.Transaction`, one `context.Context`, client-go's `KVStore`
  in the coprocessor and transaction code. Client changes go upstream together.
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
- [ ] R3 One `context.Context`: the existing `tidb-gocontext` (do not write
  another) in place of `CancelHandle`;
  client `Cancellation` derives from it, retiring `mpp_backoff`'s external
  wait.
- [ ] R4 Tests on `tidb_session::testkit`, placed by Go test file.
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
- Five error vocabularies on the kv / txn path where Go has one interface
  (references / files): `StorageError` 642/86, `KvError` 160/12, `LockSqlError`
  113/18, `ConvertedDriverError` 46/11, `TikvTransactionError` 37/4.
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
