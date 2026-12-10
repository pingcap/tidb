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

### A. Layers (done so far)

- [x] R0 (2026-11-30) Schema-lease error is the commit's error
  (`tikv_client::Error::External`; `TikvTxn.schema_error` gone).
- [x] R1 (2026-11-30) `RegionBackoffBudget` deleted: MPP / batch-cop callers
  hold client-go's `Backoffer`, built as Go builds it
  (`cop_client::new_backoffer_with_vars`, nil vars = `kv.DefaultVars`); the
  task builders back off on the caller's `bo`; `mpp_backoff` is Go
  `bo.Backoff`.
- [x] R2a (2026-11-30) `tidb-terror::error_equal` (Go `ErrorEqual`);
  `tikv_client::Error::External` exposes the hook error as its `source()`.
- [x] R2b-1 (62cde5b2262) `TikvTransactionDriver` folded into `TikvTxn`
  (`kv_txn` = Go's embedded `*tikv.KVTxn`; `new_tikv_txn` = `NewTiKVTxn`).
- [x] Race fix (d6d9080866c) `TikvTxn::snapshot_at` is Go `getSnapshotByTS`:
  a reader at another timestamp reads its own snapshot instead of moving the
  shared one (TestUnionIssue failed 6 runs in 8).
- [x] R2b-2 (352c55b97fb) `to_tidb_err` is Go `ToTiDBErr` over client-go's
  errors (client-rust `error::chain` = Go `errors.Is`/`As`);
  `StorageDriverError` gone; `extract_key_err` is Go `extractKeyErr`.

### B. Package boundaries and duplicates (new; next)

- [x] B1 (2026-11-30) `rust/scripts/go-port-census.py`, a ratchet in the gate
  (`go-port-census.baseline`). First counts: 28 Go files claimed by modules in
  two or more crates, 247 TiDB / client-go symbols claimed in two or more
  crates, 35 crates claiming more than one Go package, 608 claimed Go
  functions with no caller outside tests, 34 stdlib symbols ported more than
  once. Leading findings: Go's one `sessionctx.Context` interface has eight
  stand-in types in eight crates, `kv.Storage` eight, `table.Table` four;
  `oracle.GetTimeFromTS` four copies; `context.*` five (R3); `pkg/kv/kv.go`
  claimed by `tidb-kv`, `tidb-txnkv` and `tidb-distsql`.
- [x] B2.1 (42a869eaede) Direction reversed after a dependency check:
  `tidb-kv`'s dependencies never reach `tidb-txnkv`, so `tidb-kv`'s 13
  modules folded into `tidb-txnkv` (no cycle); moving the other way would
  have made one.
- [x] B2.2 (2026-11-30) The merged crate is `tidb-kv` (Go `pkg/kv`); the old
  name is gone from manifests, sources, scripts and `gate.sh`.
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
- [x] B3 (2026-11-30) `key.go` once (674badd1622: meta prefix scans end at
  Go's `PrefixNext`); `KvError` deleted: `pkg/kv/error.go`'s values are the
  generated terrors, its functions (`IsTxnRetryableError`, `IsErrNotFound`,
  `GenKeyExistsErr`) are ported once over them. `KvError`'s `Display` was the
  bare message where a terror's is Go's `Error()` (`[kv:8025]...`), so every
  site that made a SQL message from a kv error now uses `MysqlError::from_terror`
  (Go `ToSQLError`); one arm that gave a kv error code 1105 keeps Go's code.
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

- [x] R2b-4 steps 1-2 (2026-11-30): `TikvTxn::go_commit` (Go
  `tikvTxn.Commit`) with `idxNameCache` on the transaction (set from the
  buffer's cache at commit) and `tikvTxn.extractKeyErr` /
  `extractKeyExistsErr`; `commit_bound_buffer` converts once
  (`commit_sql_error`: `handleAssertionFailure` then `ToSQLError`);
  `deferred_duplicate_hint` deleted. `ErrRetryable` is Go's
  `ErrTxnRetryable` terror (the `TransactionError::Retryable` variant went).
  SQL-visible, as Go: latch conflicts are 8005, lock-not-found retries 8022,
  unconverted errors 1105 with their own text (no `transaction failed: `).
  client-rust `chain` walks into the first of `MultipleKeyErrors` /
  `ExtractedErrors` (client-go returns `keyErrs[0]`). Step 3 waits for R2d:
  `TikvTxn::commit` and `commit_outcome_to_sql_error[_with_hint]` still
  serve meta_txn, autoid, the opener, domain and dxf.
- [x] R2b-5 step 1a (2026-12-01): `TikvTxn::lock_keys(lock_ctx, keys)` is
  Go `tikvTxn.LockKeys`: client-go's `LockKeys`, `extractKeyErr`, then
  `generateWriteConflictForLockedWithConflict` as Go's `ErrWriteConflict`
  terror (key named by `prettyWriteKey`, `primary=<unknown>`), which the
  session classifies like any write conflict. `AcquiredLocks.keys` /
  `.locked_with_conflict` and `LockKeysOutcome`'s `newly_locked` (read by
  nothing but mocks) go, with `locked_with_conflict_error` and the
  test-only driver `lock_keys` (tests lock through the real one with Go's
  initial `LockCtx`).
- [x] R2b-5 step 1b-0 (2026-12-01): a second, dead port of Go
  `handlePessimisticDML` goes (`commit_pessimistic_statement`,
  `lock_pessimistic_statement[_with]`, `stage_pessimistic_statement`,
  `PessimisticStatementTransactionError`, `overlay_staged_mutations`): the
  live one is the executor adapter's. Its tests move onto the live types
  (the retry limit onto `PessimisticStatementRetry`, the existence check
  onto SQL DML, the tombstone reinsert onto `stage_mutations`). Found with
  it: the live path never recorded its retry count, so
  `StatementPessimisticRetryCount` was never observed; the adapter now
  records it where Go's `ExecStmt.Exec` observes `a.retryCount`.
- [x] R2b-5 step 1b-1 (2026-12-01): the lock family's dead entry points
  go: `OpenClusterTransaction::lock_staged_keys` / `_with_values` /
  `_with_values_if_exist` (no caller: point-get's return values and read
  committed's lock-if-exists lock inside execution, through the
  snapshot, as Go's `PointGetExecutor.getAndLock` does) and
  `SessionTransaction::lock_key_if_exists` / `lock_keys_with_values`. The
  live surface is `lock_staged_keys_with_assertions` and
  `lock_staged_keys_in_share_mode` (Go `LockKeys` with `InShareMode`).
- [x] R2b-5 step (ii) (2026-12-01): Go's pessimistic providers own the
  for-update timestamp. (a)+(b): the RR / RC providers keep
  `latest_for_update_ts`, run `updateForUpdateTS` at
  `OnStmtErrorForNextAction(AfterPessimisticLock)` and promote it with
  `RetryFairLocking` at `OnStmtRetry`; the transaction only takes
  `set_for_update_ts` (Go `SnapshotTS`) and `retry_fair_locking`.
  (c): the deferred statement snapshot keeps its laziness (Rust binds the
  snapshot before the executor builder advises the plan) but asks a
  `ForUpdateTsSource` the provider installs (Go RR `getForUpdateTs`, RC
  `getStmtTS`) at its first read: a fresh TSO from
  `TxnContext::new_oracle_future`, or the current for-update timestamp
  when the plan advisor set RR `optimizeForNotFetchingLatestTS` / RC
  `checkTSInWriteStmt` (both cleared at `OnStmtStart` / `OnStmtRetry`).
  `TikvTxn::fetch_for_update_ts` and the snapshot's `advance_on_first_read`
  are gone; the snapshot's advice hook is `set_check_ts_in_write_stmt`
  (RC's `RCCheckTS` read only).
- [x] R2b-5 step 1b(i) (2026-12-01): Go `newLockCtx`
  (`executor/select.go:339`) is `tidb_executor::select_lock::new_lock_ctx`,
  built by each lock site from the statement's for-update timestamp
  (`GetStmtForUpdateTS`) and the session's statement kv context (kill
  signal, lock expiry, lock wait start kept for retries, `max_execution_time`
  deadline, resource group tagger, `OnDeadlock` -> deadlock history). Every
  lock is Go's `txn.LockKeys(ctx, lockCtx, keys)`: `TableStorage` /
  `ClusterSnapshot::lock_keys(lock_ctx, keys)` (point reads set
  `InitReturnValues` / `LockOnlyIfExists`, `SelectLockExec`, foreign-key
  checks, multi-statement prefetch) and `OpenClusterTransaction::lock_keys`
  (the statement's lock step, shared keys under `InShareMode`), down to
  `TikvTxn::lock_keys_in_statement`; internal callers build their own
  `kv.NewLockCtx`. Gone: `lock_keys_for_read`, `do_lock_keys`,
  `lock_staged_keys_*`, `TikvTxn::acquire*`, the driver-side deadlock record.
  `tidb_kv::LockCtx` is Go's `kv.LockCtx`. Held: `InitCheckExistence` stays in
  `TikvTxn` (it holds the statement's assertion level). Tests added: kill
  during a lock wait (1317), deadlock history recorded, lock requests
  tagged with the SQL digest. Not unistore-testable (mutants survive):
  `InShareMode` (unistore has no shared locks; realtikv), `LockExpired`,
  the wait start kept across retries; `Killed` is also reached through
  `KVVars.Killed`, as in Go.
- [x] R2b-5 step 2a (2026-12-01): Go `TxnCtx`'s pessimistic lock cache
  (`pessimisticLockCache` / `CurrentStmtPessimisticLockCache`) is
  `tidb_kv::pessimistic_lock_cache::PessimisticLockCache`, one per
  transaction, shared with its statement snapshots, which read it where
  Go's `BufferBatchGetter` reads `PessimisticLockCacheGetter` (after the
  MemBuffer, only `if e.lock`) and fill it from a locking point read's
  returned values (`IterateValuesNotLocked`); the providers own its
  lifecycle as Go's base providers do (`OnPessimisticStmtEnd` flushes or
  clears, `OnStmtRetry` clears). `SessionTransactionState::Pessimistic`
  no longer carries `lock_values`. Held: the cache is filled by the lock
  call that asked for values rather than by the executor after it (only
  Go's PointGet / BatchPointGet ask, so the two coincide). Test: a
  successful statement's value answers the next locking read with no read
  RPC; a failed statement's does not. The retry clear has no observable
  beyond one read RPC (mutant survives).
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
- [x] R2c done (2026-11-30): client-rust marshals Go's `TxnInfo` struct;
  `SessionVars.last_txn_info` is a `LastTxnInfo` cell the hook shares;
  `SessionTransactionOptions.commit_hook` (Go `kv.CommitHook`) is set at
  activation and handed to `set_commit_callback`; the mock cluster calls it
  as `onCommitted` does; `ClusterTransaction::commit` returns `CommitTS()`.
  `CommittedTxnInfo`, `CommittedProtocol`, the `commit_mode` slot and the
  receipt's protocol fields are gone. SQL-visible, as Go: a failed commit
  records its `error` (client-go `TxnInfo.ErrMsg`). Regression: Go
  `TestTiDBLastTxnInfo` ported (`executor_test_executor_executor_test.rs`).
  `Undetermined` / `CleanupFailed` stay with the outcome types (R2d).
- [x] R2d-1 (2026-11-30): `kv_storage::Transaction::commit` and
  `TikvTxn::commit` are Go's `Commit(ctx)` then `CommitTS()` (the old
  outcome-returning `commit` is deleted; `go_commit` took its name);
  `SessionTransaction::commit[_with]` return the commit ts. Callers test
  Go's error: autoid, sequence and meta retry on `kv.IsTxnRetryableError`
  (`RunInNewTxn`; they retried on any non-commit before), the conflictedkv
  deleter on `IsTxnRetryableError || common.IsRetryableError`, the
  autocommit restricted commit and bootstrap convert through
  `commit_sql_error` (Go `ToSQLError`). `TransactionError::WriteConflict`
  carries its `ErrWriteConflict` as its cause, so `IsTxnRetryableError`
  holds for it.
- [x] R2d-2 (2026-11-30): the session tests' mock cluster publishes
  Go's commit errors (and calls the commit hook on failure too, as
  `onCommitted(err)`); the tests that pinned SQL messages build them from
  client-go errors through `extractKeyErr` + `commit_sql_error`.
  `OptimisticCommitOutcome`, `CommittedTransaction`, `RolledBackTransaction`,
  `CleanupFailedTransaction`, `UndeterminedTransaction`,
  `SecondaryCommitFailure`, `CleanupBatchFailure`,
  `commit_outcome_to_sql_error[_with_hint]`, `cluster_commit_error`,
  `TikvTxn::commit_staged` / `commit_mutations` / `finish_commit` are gone.
  `TransactionCause` stays: the pessimistic-lock path still speaks it.
- [x] R2g-1 (2026-11-30): `TikvTxn`'s lock calls (`acquire*`,
  `finish_statement`, `advance_for_update_ts`) return Go's error
  (`extractKeyErr`, with the SQL buffer's table infos as `idxNameCache`, so
  a lock-time duplicate is named as the commit's is); the session
  classifies it (`lock_error_action`: write conflict / retryable deadlock
  retry, `ErrKeyExists` / no-wait / lock-wait / killed fail the statement)
  and converts it (`lock_error_to_sql_error`: deadlock is
  `exeerrors.ErrDeadlock`, any other `ToSQLError` through
  `go_error_to_sql_error`). Held Go difference, not changed here: Rust ends
  the transaction for a lock error outside the statement-scoped set; Go's
  `handlePessimisticLockError` only fails the statement.
- [x] R2g-2 (2026-11-30): `PessimisticLockFailure`, `TransactionCause`,
  `lock_failure_to_sql_error`, `transaction_cause_to_sql_error`,
  `is_retryable_statement_failure`, `classify_cause` /
  `classify_client_cause`, `duplicate_key_sql_error` / `duplicate_cause`
  are gone. Snapshot reads find an exhausted backoff with
  `exhausted_backoff`; the pipelined flush's write conflict goes through
  `extractKeyErr`; the session tests' mock lock fails with client-go's
  error.
- [x] R2e-1 done (2026-11-30): `kv_storage::Transaction` has `stage`
  (a `BufferMutation` with its flags and assertion) and Go's `set` /
  `delete`; `commit(self, call)` and `TikvTxn::commit(self, call)` take no
  mutations. Autoid, sequence and the conflictedkv deleter write with
  `set` / `delete` (Go `HSet` / `txn.Delete`); meta, bootstrap, the
  autocommit restricted commit and `SessionTransaction::commit_with` stage
  their mutations, then commit. Tests stage through
  `cluster_storage_test_util::CommitMutations`.
- [x] (2026-11-30) The held lock-error difference, settled from Go: a
  lock error only retries or fails the statement
  (`handlePessimisticLockError`); the transaction rolls back after the
  statement, from its final error, for `ErrSharedLockLost` or a
  pessimistic transaction's `ErrDeadlock` (`autoCommitAfterStmt`'s
  `shouldRollbackTxnOnError`, `pkg/session/tidb.go`), in
  `with_bound_statement` beside the lazy-uniqueness rollback. Before, Rust
  ended the transaction for assertion / region / PD lock errors (Go fails
  only the statement) and kept it after a deadlock (Go rolls it back).
- [x] R2e-2 (2026-11-30): reads and begins return Go's error.
  `tidb_kv::Error` (Go `error`) replaces `OptimisticCoordinatorError`
  (deleted) on `kv_storage::Transaction` / `Storage` and `TikvTxn`; the
  driver's read errors are `derr.ToTiDBErr(err)` (`into_tidb_err`), as
  `tikvSnapshot` returns. `VisibilityError` is deleted: the store's
  `CheckVisibility` returns client-go's `ErrTxnAbortedByGC` /
  `ErrPDServerTimeout`, which `ToTiDBErr` maps to 9006 / 9001;
  `coordinator_sql_error`, `exhausted_backoff`, `client_backoff_terminal`
  go. Consumers read the terror cause (`root_cause`) for a SQL identity.
- [x] R2e-3 (2026-12-01): `finish_without_writes` is Go's `Rollback()
  error`; `ReadOnlyTransaction` and `OptimisticTransactionState` go. A
  failed rollback keeps its error's identity (`classify`), not its text.
- [x] R2e-4 (2026-12-01): `TikvTxn::commit` is Go's `Commit(ctx)` then
  `CommitTS()`, as the trait's; `OptimisticTransactionReceipt` (and the
  full MemDB scan that filled its primary key and count on every commit)
  goes.
- [x] R2e-5 (2026-12-01): `kv::Storage::mvcc_commit_ts` /
  `oldest_schema_version` go. `as_helper_storage` is Go's
  `store.(helper.Storage)`; `HelperStorage` is Go's `helper.Storage` with
  `Helper.GetMvccByEncodedKeyWithTS`. `meta.GetSchemaDiffCommitTS` and
  `meta.GetOldestSchemaVersion` are ported once in `tidb-meta` over it (the
  opener's copy of `GetOldestSchemaVersion` and meta's stand-in
  `MvccReader` / `MvccInfo` / `MvccWrite` go; kvrpcpb's types serve).
- [ ] R2e `kv.Transaction` / `kv.Storage` with Go's method set in `tidb-kv`
  (B2 puts them there): writes through the MemBuffer's `Set` / `Delete`;
  `Commit(ctx)` takes no mutations. Left: `Storage::begin_read_only`
  (Go `GetSnapshot` returns a `Snapshot`, not a transaction). After R3:
  the reads take `UnaryCallContext` where Go takes `ctx`, and the generic
  `kv_api::Snapshot` (associated types, not object-safe) is the Go
  interface the object-safe one should become; `scan` / `scan_regions`
  are Go `Iter` drained.
- [x] R2f-1 (2026-12-01): `StorageError::Retryable` and the text
  heuristic behind it go: a storage error whose text mentioned
  region / epoch / lock / leader / stale / budget / deadline became 9005
  (`ErrRegionUnavailable`) and txn-retryable, which Go never does. A
  failure with a TiDB identity is `Sql`; any other is `Backend` (its text,
  Go `ToSQLError`'s 1105). An exhausted region backoff still reaches 9005
  through `ToTiDBErr`.
- [x] R2f-2 (2026-12-01): `StorageError` is Go's error set as text:
  `Sql` (a TiDB identity), `NotFound` (`kv.ErrNotExist`, 8021 through
  `to_mysql_error`, Go `ToSQLError`), `Backend` (1105 with its text).
  `InvalidIterator` goes: an iterator stepped past its end returns
  client-go's own error text (`scanner iterator is invalid`,
  `Art: iterator is finished`). An operation on a finished transaction is
  client-go's `ErrInvalidTxn` (`kv.ErrInvalidTxn`), not a Rust sentence;
  `engine_sql_error` and its `transaction failed: ` prefix go.
  `StorageError` keeps `Clone + Eq` and text, which is what Go's
  `ToSQLError` sends.
- [x] (2026-11-30) The copr client path converts every client error
  through `ToTiDBErr`, as Go's `handleTaskOnce` does (it converted only
  exhausted backoffs; a no-wait lock failure now reaches the client as
  3572, not 1105).

### D. Continuous

- [x] R3-1 (2026-12-01): `tidb_timeutil::SleepContext` / `SleepError`
  go; `timeutil.Sleep` takes `tidb_gocontext::Context` (Go's
  `select` on the timer and `ctx.Done()`), and `Context::deadline` is Go's
  `ctx.Deadline()`. The DDL server-state syncer runs under a
  `WithCancel` context its `stop` cancels.
- [x] R3-2 (2026-12-01): `tidb_schemaver::Context` / `CtxError` (a second
  hand-written context: 2 ms polling sleep, a cancel that did not reach
  derived contexts) go for `tidb_gocontext`; the schema syncer's owner
  keeps Go's `CancelFunc`.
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
- [x] R3-4 (2026-12-01, done as below) `tidb_kv::MppContext` (60 refs, 8 files)
  bundles three Go values: the coordinator's `ctxChild, cancelFunc =
  context.WithCancel(ctx)` (Rust: `CoordinatorContext.closed`), the
  statement's `SQLKiller.HandleSignal()` and the memory tracker the packets
  charge. In Go, copr's `DispatchMPPTask` / `EstablishMPPConns` take only
  `Param.Ctx`; the coordinator charges `memTracker` in `sendToRespCh` and
  checks `SQLKiller` in its receive loop (`local_mpp_coordinator.go:537,
  870`). So the work is an ownership move: copr's MPP calls take
  `tidb_gocontext::Context`, the coordinator charges and checks.
  Done: `MppContext`, `BackgroundMppContext`, `MppError::after_stop`, the
  batch cop's `RequestContext` and `StatementMemory`'s impl go; copr's MPP
  stream reports `packet_size` (Go `MemSize`) and charges nothing; the
  coordinator's `WithCancel` ctx is cancelled by `closeWithoutReport`;
  `mpp_setup`'s 10 ms stop poll is a `select` on `Done()`. A kill now
  surfaces the way Go's does: the coordinator's 3 s tick reports
  `ErrQueryInterrupted` and its close cancels the ctx.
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
- [x] R5-2 (2026-12-01) `pkg/session` commit failpoints and the commit-ts
  order checks: `mockCommitError` (+ `tikvclient/mockCommitErrorOpt`),
  `mockCommitError8942`, `mockCommitRetryForAutoIncID` /
  `...AutoRandID` (with Go's process-global mock counters) and
  `mockFutureCommitTS` in one `commit_lazy_txn` both commit paths call;
  Go's `txn commit_ts:%d is before session last_commit_ts:%d`
  (`doCommitWithRetry`) and `txn start_ts:%d is before session
  last_commit_ts:%d` (`ActivateTxn`, at every oracle opener). Found on the
  way: a refused activation made the executor build read at timestamp 0
  (an empty result instead of the error) -- `getSnapshotTS` now takes the
  fallible `stmt_read_ts` (Go `GetStmtReadTS`). Test: Go
  `TestCommitTSOrderCheck`. Not test-reachable: the commit-ts check (every
  later activation fails first).
- [x] R5-3 (2026-12-01) `pkg/session` `txnFutureWait` (every oracle
  opener), `beforeLockKeys` (the lazy transaction's `LockKeys`),
  `mockSleepBeforeTxnCommit` (a commit without temporary-table data);
  `pkg/table/tables` `addRecordForceAssertExist`,
  `updateRecordForceAssertNotExist`, `removeRecordForceAssertNotExist`
  (the assertion a client connection's write carries). Test: Go
  `TestTxnAssertion` (both levels, lock / lockIdx / common handle, the
  redacted error), mutation-checked. Left in `pkg/session` (need Go
  mechanisms Rust lacks: ctx-scoped injection, `TxnCtx.Cleanup` timing,
  the internal-session flag): `mockGetTSFail`, `keepHistory`,
  `assertTSONotRequest`, `finishStmtError`.
- [x] R5-4 (2026-12-01) every failpoint of `pkg/util/chunk` (5),
  `pkg/executor/sortexec` (4 + the two `SignalCheckpointForSort` kill
  sites and the per-comparison `+1024`, which replaced an approximated
  checkpoint), `pkg/executor/aggregate` (9: `enableAggSpillIntest`'s four
  hooks and `failpointError`, `ConsumeRandomPanic` at all 14 sites) and
  `pkg/executor`'s `mockProjectionExec`/`mockSelectionExecBaseExecutorOpenReturnedError`.
  The chunk sort-error hook was a `#[cfg(test)]` field; it is the Go
  failpoint now. Go's `sortNoLock`, `fetchChunks` and `executeTopN`
  recover a panic into the error; the Rust TopN and serial sort partition
  now do too. Tests: Go `TestSpillActionDeadLock`, `TestPanicWhenSpillToDisk`,
  `TestPanicDuringSortedRowContainerSpill`, `TestSignalCheckpointForSort`,
  `TestTopNSpillDiskFailpoint`, `TestIssue24210`, `TestIssue50849`,
  `TestStreamAggPendingMemDeltaBatching`, `TestParallelHashAggClose`,
  `TestUnparallelHashAggClose`, `TestGetCorrectResult`, `TestRandomFail`
  (the last two over sum/count, not Go's eleven functions), plus unit
  tests for the reader's `get-chunk-error` (Go tests it only through a
  server cursor) and the serial sort's kill site (Go reaches it only with
  `IsUnparallel`). Not ported yet: Go `TestRandomPanicConsume` (needs the
  `store/copr` and `executor/join` `ConsumeRandomPanic` sites).
- [x] R5-5 (2026-12-01) `pkg/executor/join`: 30 of 32 failpoints. Hash
  join V2 (`triggerIntest`/`issue59377Intest` at every Go call site, the
  fetchers' `ConsumeRandomPanic`/`issue30289`/`issue51998`/`issue42662_1`/
  `errorFetchBuildSideRowsMockOOMPanic`, the build/probe/createTasks
  panics, the spill helper's), V1 (`killedInJoin2Chunk*` as the per-probe-
  chunk kill check, `testRowContainerSpill`, `issue60926`), the index
  lookup and index hash joins, and the merge join. `tidb-failpoint` now
  gives a `panic` term Go's message (`failpoint panic: <val>`, Go
  `actPanic`). The index joins' recovered worker panics carried a
  `outerWorker panicked: ` (etc.) prefix Go does not have
  (`GetRecoverError` / `fmt.Errorf("%v", r)`); removed. Sites with nothing
  to do in Rust (the merge/V1 `ActionSpillForTest` choice: the spill is
  synchronous; `TestIssue49692`: no context-cancel race) are kept as
  documented empty injects. Left: `mockIndexMergeJoinOOMPanic`,
  `testIssue18068` (Go `IndexLookUpMergeJoin`, which has no Rust
  executor). Tests: Go `TestSplitPartitionPanic`,
  `TestProcessOneProbeChunkPanic`, `TestCreateTasksPanic`,
  `TestBuildHashTablePanic`, `TestIssue30289`, `TestIssue51998`,
  `TestIssue20270`, `TestIssue18572_1/2/3`, `TestIssue31129`,
  `TestIssue20779`, `TestIssue30211`, `TestIssue59377`,
  `TestHashJoinRandomFail` (on the existing spill harness).
- [x] R5-6 (2026-12-01) `pkg/ttl/ttlworker`: the eleven interval
  getters' failpoints were a hand-written seam (an `AtomicU64` table set
  through `set_failpoint`); they are `tidb_failpoint` sites now, and
  `boostJobScheduleForTest` enables them as Go does (and disables them on
  drop). Also `ttl-finish` (`InjectCall` with the finish transaction's
  result) and `getTTLDeleteError`. Untested here: Go `TestFinishError`
  (needs the job manager's test exports: `LockJob`, `CheckFinishedJob`,
  `RescheduleJobs`, `UpdateHeartBeat`) and `TestTTLDeleteError` (read-only
  DDL).
- [x] R5-7 (2026-12-01) `pkg/planner/core`: 8 of 9 failpoints
  (`DisableProjectionPostOptimization` at both passes -- the inject pass
  documented it as "not reproduced" -- `ConsumeVolcanoOptimizePanic`,
  `mockTiFlashStreamCountUsingMinLogicalCores`, `mockPreferredBuildIndex`,
  `MockOnlyEnableIndexHashJoinV2`, `forceIndexMergeKeepOrder`,
  `CheckMPPWindowSchemaLength`, `BuildDataSourceFailed`); the dispatch
  context now carries `InRestrictedSQL`, which two of them read
  (`mockPlanRowCount` followed in R5-11). Tests: Go `TestIssue52902`,
  `TestIndexMergeLimitNotPushedOnPartialSideButKeepOrder`,
  `TestShowColumnsWithSubQueryView`. Found by the last: a view's column
  types were built with subquery preprocessing on (Go builds them with
  `PlanBuilderOptNoExecution`), so `SHOW COLUMNS` ran the view's scalar
  subqueries; fixed.
- [x] R5-8 (2026-12-01) `pkg/session` non-transactional DML: `batchDMLError`
  and `CheckMaxExecutionTime`. Found by the second: Go keeps
  `MaxExecutionTime` at 0 until `buildShardJobs` returns (a deferred
  restore after the failpoint); Rust restored it before building the jobs.
  Tests: Go `TestNonTransactionalDMLErrorMessage` (a first-job failure is
  the cause the server sends, not Go testkit's annotation) and
  `TestNonTransactionalDmlIgnoreMaxExecutionTime`. Structural, not site
  ports (left): the `assertTxnManager*` family (Go's `Compiler.Compile` /
  `ExecStmt` / `runStmt` choke points are spread over the Rust session's
  per-statement dispatch paths; Go `txn_context_test.go`'s 18 tests need
  them), `txnRetryPreExecError` / `preCommitHook` (Go's transaction-history
  `session.retry`; Rust replays one statement), and the index merge
  reader's 19 (Go's worker goroutines; the Rust reader is serial).
- [x] R5-9 (2026-12-01) `pkg/statistics/handle/globalstats`: all six (the
  IO and CPU workers' panics and errors, `PanicSameTime`/`ErrorSameTime` in
  both). Tests: Go's six `TestGlobalStats*` failpoint tests (ANALYZE
  survives each).
- [x] R5-10 (2026-12-01) `pkg/statistics/handle/storage` (all six:
  `slowStatsSaving`, `failToSaveStats`, `injectGCStatsLastTSOffset`,
  `getColLengthTables`, `before{Histogram,TopN}FromStorageWithParams`) and
  `pkg/statistics/handle` (all four: `beforeInitStats(Lite)`,
  `mockBucketsLoadMemoryLimit`, `SkipSystemTableCheck`). Found by Go
  `TestTableRowsOnlySkipsColumnLengthRead`: Go master replaced the
  process-wide `cache.TableRowStatsCache` with a per-statement
  `storage.GetTableSizeStats(sctx, needColLength, ids)` and made
  `information_schema.PARTITIONS` column-prunable (issue 69818); Rust kept
  the old cache and read `mysql.stats_histograms` for a `TABLE_ROWS`-only
  query. Ported: the cache is gone, the size estimates moved to
  `tidb-stats-handle-storage::table_size_stats` (Go's package), the reader
  asks for column sizes only when a size column is requested, and
  PARTITIONS prunes its columns.
- [x] R5-11 (2026-12-01) the rest of `pkg/statistics` that Go master keeps
  (`StabilizeV1AnalyzeTopN`, `mockQueryBytesMaxUint64` -- the two seams'
  explicit parameters are gone --, `enableTopNNDV` under failpoint-ctl's
  prefixed name, syncload's three, the priority queue's two, lockstats'
  `mockStatsVersion`, autoanalyze's `DebugAnalyzeJobOperations`), five of
  `pkg/domain` (`skipLoadSysVarCacheLoop`, `deltaUpdateDuration`,
  `skipPeriodicStatsRefresh`, `afterDDLNotifierCreated`,
  `MockDisableDistTask`), and `errorInDecodeDecimal`, `initCap` /
  `maxChunkSize`, union's `issue21441` / `pauseUnionExecResultPuller`,
  `skipExtractor`, `mockPlanRowCount` (on the encoder's operator rows, the
  binary plan too, as Go's write to the plan's stats reaches both). Not
  ported: usage's `panic-when-record-historical-stats-meta` (Go master
  removed historical stats), `GetReplicaReadUnadjusted` (Rust adjusts the
  replica read at statement setup, not in one getter), autoid's
  `mockAutoIDChange` / `mockAutoIDCustomize` (the Rust allocator does not
  size steps with `NextStep`). The audit now takes `Eval` / `EvalContext`
  names as written (failpoint-ctl prefixes only the `Inject*` markers).
  Syncload's async path (Go `LoadNeededHistograms`) reads storage without
  syncload's failpoints, as in Go.
- [x] R5-12 (2026-12-01) the last `#[cfg(test)]` failpoint emulations are
  `tidb_failpoint` sites: calibrate resource's `mockClusterInfo` (Go
  `infoschema.GetClusterServerInfo`), `mockMetricsResponse` (base64, as
  Go), `mockGOMAXPROCS`, `mockMetricsDataFilter`; `mockClusterLogServerInfo`
  (Go's `parseFailpointServerInfo` triples); `mockMergeMockInspectionTables`,
  `mockMetricsTableData`, `mockMetricsPromData` (the data stays a
  process-wide stand-in for Go's context value, read only while the
  failpoint is on); `mppTaskGeneratorTableReaderCache{Hit,Miss}`
  (`inject_call`), and cophandler's `inject-index-lookup-handle-filter`
  (Go's `InjectCall(name, &handleFilter)`; the crate's `failpoints`
  feature is gone), and stmtsummary's `set_mock_now` hook
  (`mockTimeForStatementsSummary`). No `cfg(test)`-gated failpoint stand-in
  is left. Also ported: `util/memory` `ReadMemStats`, syssession
  `ForceBlockGCInTest` (both `WithForceBlockGCSession` loops),
  `overwrite-ttl-job-interval` (meta/model and timer/api; the timer port
  said no registry existed), replayer `InjectPlanReplayerFileNameTimeField`
  (Go `TestPlanReplayerDifferentGC` now names its files through it),
  runaway `FastRunawayGC` (manager, flusher, record), `skipFlush`,
  `checkThresholds` (its injected deadline error replaces the response's),
  workloadrepo `FastRunawayGC`, autoid service `mockErr` (Go
  `TestMockAutoIDServiceError`), cardinality `afterRecursiveIndexEstimation`
  (Go master `TestVirtualColumnIndexEstimation`'s `t3`) and
  `cleanEstResults`, pdhelper `calcSampleRateByStorageCount` (Go's own test
  enables a stale path; tested under the site's). Structural, left: util's
  `mockSessionPoolReturnError` (Rust serves Go's `util.NewSessionPool` with
  the syssession pool).
- [x] R5-13 (2026-12-01) `pkg/store/mockstore/unistore`'s `RPCClient`:
  `epochNotMatch`, `rpcTiKVAllowedOnAlmostFull`, `unistoreRPCSlowByInjestSleep`,
  `unistoreRPCSlowCop`, `rpcScanResult` / `rpcBatchGetResult` (`keyError`),
  `rpcPrewriteResult`, `rpcPrewriteTimeout`, `rpcCommitResult`,
  `rpcCommitTimeout`, `establishMppConnectionErr`, and
  `unistoreRPCClientSendHook`, which now gates the stored send hook as in Go
  (the tests that store one enable it). `pkg/server`: `FakeUser`,
  `FakeAuthSwitch`, `avoidEagerCursorFetch`. Structural, left:
  `unistoreRPCDeadlineExceeded` (client-rust requests carry no timeout),
  `unistoreRPCClientResponseHook` (no response hook yet), `FakeClientConn`
  (a Rust connection always has its packet writer), `ChangeUserAuthSwitch`
  (`COM_CHANGE_USER` itself is not ported: the command is refused),
  `fetchNextErr` (both result writers would need Go's `firstNext` /
  `validNextCount` tracking), `testCursorFetchSpill`, the status server's
  `beforeAutoIDService` / `beforeStatusServerInit`.
- [x] R5-14 (2026-12-01) failpoint names are literal full paths: the
  materialized-view refresh / purge / task / compare sites, the DDL's
  `createMaterializedViewBuild*Applied`, br's `hint-GetAllTiKVStores-*` and
  backup response errors built their names with `format!` and a prefix
  constant, which the audit (and a reader grepping for Go's name) cannot
  see. Go master's missing count fell 490 -> 438 with no new site. Left
  dynamic, as in Go: `breakpoint` and unistore's `BatchCopRpcErr<addr>`.
- [x] R5-15 (2026-12-01) `pkg/store/gcworker`: `overrideLoadKeyspacesBatchSize`
  and `getLoadKeyspacesBatchCount` replace the job context's two test
  fields (a seam for the same failpoints), `lowScanLockLimit`,
  `mockRunGCJobFail`, `ignoreDeleteRangeFailed`. Left: `mockHistoryJob` /
  `mockHistoryJobForGC` (they build a `model.Job` with `FillFinishedArgs`;
  the Rust tests inject the history job through the session seam).
- [x] R5-16 (2026-12-01) `pkg/executor/importer`: `amplifyRealSize`,
  `skipEstimateCompressionForParquet`, `setLastImportJobID` (with Go's
  `TestLastImportJobID`), `retryableError`, `errWhenChecksum` (Go
  `TestChecksumTable`'s retry cases), `mockImportFromSelectErr`. Left:
  `waitCtxDone` (Rust `VerifyChecksum` takes no context),
  `mockDataEngineImportErr`, `afterDiskQuotaImport`,
  `mockDisableAsyncPrepare`.
- [x] R5-17 (2026-12-01) `pkg/dxf/importinto`: `syncBeforeJobStarted` /
  `syncAfterJobStarted`, `clearLastSwitchTime`,
  `failWhenDispatchPostProcessSubtask`, `beforeSortChunk` /
  `syncBeforeSortChunk`, `syncBeforePostProcess`, `waitBeforePostProcess`.
  Left: `mockWriteIngestSpecs` (Go returns a fixed plan spec list).
- [x] R5-18 (2026-12-01) `pkg/store/copr`: `handleTaskOnceError`,
  `sleepCoprRequest`, `issue56916`, `batchCopRegionError`,
  `onBeforeSendReqCtx` (the limiter-free branch: Rust has no copr request
  limiter), `setRangesPerTask` with Go's `rangesPerTask` itself: a region's
  ranges split into tasks of at most 25,000 (paging size growing per task,
  Go's per-task row count hint), where Rust refused a read past 25,000
  ranges. Every cop read now carries the session's connection id and
  alias (Go `SetConnIDAndConnAlias`; Rust set them on TiFlash reads only).
  Tests: Go `TestCoprocessorBatchByStore`,
  `TestCoprocessorBlockIssues56916`. Left: `disable-collect-execution`
  (Rust collects cop runtime stats without Go's `worker.stats == nil`
  gate), `CtxCancelBeforeReceive` (no ctx on `Response::next`),
  `panicInSplitKeyRangesByBuckets` (no separate bucket-split pass),
  `ConsumeRandomPanic`, `onBeforeAcquireCoprRequestLimiter` (no limiter),
  the commented-out `ticase-*` / `testRateLimitAction*` tests.
- [x] R5-19 (2026-12-01) `pkg/executor`: the index merge reader's sites
  (`startPartialIndexWorkerErr`, the partial index/table workers' panic,
  copr-leak and error sites, the union and intersection process workers',
  the table scan worker's, `testIndexMergeMainReturnEarly`) with Go's
  `handleWorkerPanic` (a worker's panic is the read's error; Rust let it
  unwind); `shuffleError`, `shuffleExecFetchDataAndSplit`,
  `shuffleWorkerRun` replace the shuffle's `cfg(test)` stand-ins;
  `testCTESeedPanic`, `testCTERecursivePanic`,
  `handleForeignKeyCascadeError`, `buildProjectionForIndexJoinPanic`,
  `testIssue49033`. Go tests ported: `TestIndexMergePanic`,
  `TestIndexMergeError`, `TestIndexMergeCoprGoroutinesLeak`,
  `TestIndexMergeProcessWorkerHang`, `TestIntersectionWorkerPanic`,
  `TestIndexMergeReaderClose`, `TestShuffleExit`, `TestCTEPanic`,
  `TestHandleForeignKeyCascadePanic`, `TestBuildProjectionForIndexJoinPanic`,
  `TestIssue49033`. Left: `testIndexMergeResultChCloseEarly`, the
  `*Hang` sites and `testCancelContext` (Go channel and goroutine
  orderings the sequential Rust reader does not have),
  `testIndexMergeIntersectionConcurrency` (no intersection worker count).
  `pkg/distsql`: `mockNextRawError` (Go `TestAnalyzeNextRawErrorNoLeak`),
  `TryCopLiteWorker` (Go `TestIssue48756`; no test observes which worker
  runs, so its mutant survives).
- [x] R5-20 (2026-12-01) `pkg/expression`: `PushDownTestSwitcher` (Go
  `TestPushDownSwitcher`, with its ATAN2 signed-zero cases) and
  `forcePushDownTiKV` (its "narrowing" note removed). Left:
  `PanicIfPbCodeUnspecified` (Go's message is the builtin's Go type name),
  `jsonSchemaValidDisableCacheRefresh`; planner `checkOptimizeCountOne` /
  `failIfAlternativeLogicalPlanRoundTriggered` (the planner context has no
  statement text); table `corruptMutations` (needs Go's
  `MemBuffer.RemoveFromBuffer`; no Go test uses it),
  `duringTableCommonRemoveRecord`, `mockRenewLeaseABA*`.
- [x] R5-21 (2026-12-01) `pkg/ddl/jobsubmit`: `mockAddBatchDDLJobsErr`,
  `mockGenGlobalIDFail`, `mockGenGIDRetryableError` with Go's retry of a
  retryable error from the attempt (Rust retried only a commit conflict),
  `onGenGIDRetry` on both retries. Go tests ported: `TestGenGlobalIDFail`,
  `TestAddBatchJobError`, `TestGenGIDAndInsertJobsWithRetry` (its retry
  count; the done-channel and global-ID arithmetic are not checked).
- [x] R5-22 (2026-12-01) `pkg/infoschema/issyncer`: `MockTryLoadDiffError`
  (a failed diff load falls back to a full load, a new
  `FullReloadReason::DiffLoadFailed`), `afterLoadSchemaDiffs`;
  `tidb-failpoint` is a plain dependency (the `failpoints` feature only
  turns it on), so the `cfg(feature)` gates and the no-op
  `repair_fetch_create_table` twin are gone. Left:
  `failed-fetch-schemas-with-tables`, `mock-load-schema-long-time` (no Go
  test).
- [x] R5-23 (2026-12-01) `pkg/owner`: the mock manager's
  `MockNotSetOwnerOp`; `test_get_owner_op_value_before_set` is now Go's
  `TestGetOwnerOpValueBeforeSet` (mock manager, no etcd client) instead of
  a store-backed stand-in. Left: `MockDelOwnerKey` (Go's `mockDelOwnerKey`
  and the full `TestSetAndGetOwnerOpValue` are unported),
  `beforeElectionCampaign` (an etcd session argument).
- [x] R5-24 (2026-12-01) `pkg/ddl`: `renameTableErr`, which completes Go
  master `TestRenameTableRevision` and found a mismatch: Rust's batched
  rename writes turned a same-schema rename into `UpdateTable`, whose
  `Revision++` moved the table's revision by 2 where Go's
  `DropTableOrView` + `CreateTableOrView` moves it by 1. The rename's meta
  writes now replay Go's in order (`TableWrite::{Drop, Create, Update}`).
- [x] R5-25 (2026-12-01) `pkg/ddl`: `waitJobSubmitted` (once a job is
  submitted, before the wait), `afterFinishDDLJob` (before
  `AddHistoryDDLJob`), `mockFailedCommandOnConcurencyDDL` (`processJobs`).
  Each has a session test on the cop-backed stack; mutation-checked.
- [x] R5-26 (2026-12-01) `pkg/ddl`: `afterModifyColumnStateDeleteOnly`
  and `afterReorgWorkForModifyColumn` on both of Go's modify-column paths
  (data rewrite: `int` -> `varchar`; index-only reorg: `char` ->
  `varchar` in one collation, the case Go's `hasIncompatibleStatsEncoding`
  leaves on that path). Each of the four sites is mutation-checked.
- [x] R5-27 (2026-12-01) `pkg/ddl`: `beforeInitReorgMeta` (the hook may
  change the reorg meta the job carries; a session test sets concurrency
  1 and reads it back from the history job). Mutation-checked.
- [x] R5-28 (2026-12-01) `pkg/ddl`: `mockExceedErrorLimit` in
  `onDropIndex` (a panic at delete-reorg -> absent) and `onCreateTable`.
  Go `TestDDLExitWhenCancelMeetPanic` ported (error count 4, `ddl:-1`,
  Go's message; Go compares `err.Error()` with the "[ddl:-1]" prefix the
  wire message lacks), plus a create-table test. Both mutation-checked.
- [x] R5-29 (2026-12-01) `pkg/ddl`: `preSplitAndScatter`, which
  completes Go `TestCreateTableWithBR` (`preSplitCount` 0) and found a
  mismatch: under `StartMode::Br` Rust's `CreateTableWithInfo` both
  pre-split and rebased, where Go's `createTableWithInfoPost` only
  rebases ("BR applies its own split strategy"). Fixed in the executor
  path; the CREATE TABLE statement path (`pre_split_created_tables`)
  still pre-splits under BR (the session has no start mode; BR does not
  restore through statements).
- [x] R5-30 (2026-12-01) `pkg/ddl`: `mockPanicInRunDDLJob` under
  `runOneJobStep`'s recover; Go `TestRunDDLJobPanic` and
  `TestRunDDLJobPanicEnableFastCreateTable` ported (8214 "Cancelled DDL
  job"). Mutation-checked.
- [x] R5-31 (2026-12-01) `pkg/ddl`: `onRunOneJobStep` at the job's step and
  each sub-job's proxy step (`run_sub_job_step`, Go's recursive
  `runOneJobStep`); counts pinned to a Go master testkit probe (ADD
  COLUMN 8, two-column multi-schema change 25). Left: `beforePollDDLJob`
  (Go's step-context poller goroutine; Rust has none).
- [x] R5-32 (2026-12-01) `pkg/ddl`: `history-ddl-jobs-limit`
  (`ScanHistoryDDLJobs`' default limit; unit test), `mockModifyJobSchemaId`
  / `MockModifyJobTableId` (Go `injectFailPointForGetJob` in
  `deliveryJob`). Go `ddl_error_test.go`'s `TestTableError`,
  `TestForeignKeyError`, `TestIndexError`, `TestColumnError`,
  `TestCreateDatabaseError` ported. All mutation-checked.
- [x] R5-33 (2026-12-01) `pkg/ddl`: `onDDLCreateView` (`onCreateView`,
  with the job, before the exists check). Session test; mutation-checked.
- [x] R5-34 (2026-12-01) `pkg/ddl`: the reorganize-partition failure
  sites (`reorgPartCancel1`, `reorgPartFail1`-`5`, `reorgPartRollback1`-`4`)
  at Go master's step positions (#72213's helpers, mapped onto Rust's one
  state machine). Go `testReorganizePartitionFailures` and its eight tests
  (`TestReorgPartitionFailures`, `TestRemovePartitionFailures`,
  `TestPartitionByFailures`, `TestReorganizePartitionListFailures`,
  `TestPartitionByListFailures`, `TestAddHashPartitionFailures`,
  `TestCoalesceKeyPartitionFailures`, `TestPartitionByNonPartitionedTable`)
  ported, narrowed: no mock GC delete ranges, no leftover-table-key or
  placement-bundle checks, and the extra subtests of the first and fourth
  are not ported. Roll-forward cases also check the history job's error
  count (not in Go) so Fail4/Fail5 are observable; all ten sites are
  mutation-checked.
- [x] R5-35 (2026-12-01) `pkg/ddl`: `reorgPartitionAfterDataCopy` (at the
  start of the index phase, which follows the row copy) with Go
  `doPartitionReorgWork`'s recover: a panicking partition reorganization
  fails as `ErrCancelledDDLJob` "reorganize partition for table `t` panic"
  and rolls back (Rust had no recovery there). Go `TestReorgPartitionRollback`
  ported (SHOW CREATE TABLE in the server's `int` form; no leftover-key
  check). Mutation-checked.
- [x] R5-36 (2026-12-01) `pkg/ddl`: `exchangePartitionErr` (after the
  partition IDs are swapped; Go `TestHalfwayCancelOperations`' exchange
  case ported) and `errorBeforeDecodeArgs` in `onAddColumn` (Go
  `TestFailBeforeDecodeArgs` ported, plus a check that the step failed
  once). Both mutation-checked. Left: `errorBeforeDecodeArgs` in
  `onAddCheckConstraint`, `CheckPartitionByRangeErr` (a panic on the
  statement path).
- [x] R5-37 (2026-12-01) `pkg/ddl`: `mockConvertAddIdxJob2RollbackJobError`
  (`convertAddIdxJob2RollbackJob`); Go `TestCancelAddIndexJobError`
  ported (an ADD INDEX cancelled at delete only whose rollback conversion
  keeps failing ends "rollback DDL job error count exceed the limit 3,
  cancelled it now", history error count 4). Mutation-checked.
- [x] R5-38 (2026-12-01) `pkg/ddl`: `errorUpdateReorgHandle` (`getReorgInfo`,
  before `InitDDLReorgHandle`); Go `TestUpdateHandleFailed` ported. Go
  counts the failure on the job; Rust retried the owner-side reorg step
  uncounted (register T34, fixed in R5-39). Mutation-checked.
- [x] R5-39 (2026-12-02) T34: a `getReorgInfo` error (Rust `init_reorg`)
  while the node still owns DDL is the next step's own error
  (`ReorgResult::StepError`, counted by `countForError`, never routed
  through `runReorgJobAndHandleErr`), not a silent rerun. A persistent
  `errorUpdateReorgHandle` now fails the ADD INDEX past
  `tidb_ddl_error_count_limit` 3 with Go master's message and error
  count 5 (testkit probe); a single failure counts 1.
- [x] R5-40 (2026-12-02) `pkg/ddl`: `errorMockPanic` (txn backfill
  `BackfillData`) with Go `backfillWorker.run`'s recover: a panicking
  backfill task reports `ErrReorgPanic` (8211 "Reorg worker panic") and
  the ADD INDEX rolls back, error count 1 (Go master probe); Rust's
  workers had no recovery and the job hung. Go `TestCancelAddIndexPanic`
  ported too (its cancel lands before any backfill, so the probe-pinned
  test is what kills the mutants).
- [x] R5-41 (2026-12-02) executor / session / copr / ingest sites, with the
  mismatches they found: a panicking slow-log parse is the read's error
  (Go `parseLog`'s recover; Rust's worker panic took the statement down),
  `@@tidb_last_query_info` carries Go master's `ru_v2_consumption`
  (57214209653; 0 in the classic kernel, gorun-master), a detaching read's
  `finishStmt` failure is the execute's error on the read path too, and
  ingest's no-leader write error carries Go's annotation. Sites:
  `pointGetRepeatableReadTest-step1/2`, `batchPointGet...` (Go's ctx channel
  is step1's call), `mockFastCheckTableError`,
  `fastCheckTableAfterInitSessCtx`, `forceAdminCheckBucketed`,
  `mockFastCheckTableBucketedCalled`, `errorMockParseSlowLogPanic`,
  `mockOutputOfAttributes`, `finishStmtError`, `mockGetTSFail`,
  `DisablePaging` / `checkKeyRangeSortedForPaging` (one Go
  `BuildCopIterator` normalization for both copr entry points),
  `NoLeader`, `changeEpochVersion`, `BeforeCommitWork` / `CommitWorkError`
  / `commitOneTaskErr` (Go `TestIssue62673`), `checkDropGlobalIndex`; Go
  tests ported for each, every site mutation-checked.
- [x] R5-42 (2026-12-02) DDL sites with their Go tests, and two backfill
  mismatches they found: the txn backfill counted a task's rows only when
  its result reached the result loop (Go `rc.increaseRowCount` per committed
  batch, so `ADMIN SHOW DDL JOBS` moves while a task runs:
  `TestAddIndexRowCountUpdate`), and `writePhysicalTableRecord` persisted
  the reorg handle when the backfill stopped, failed or finished -- Go
  persists it only at the `4 x workers` checkpoint, so a run whose owner
  resigned (`TestModifyColumnReorgCheckpoint`) now resumes from that
  checkpoint instead of skipping the rest. Sites: `mockRunJobTime`
  (`TestDDLScheduling`), `analyzeTableDone` (`TestAnalyzeOwnerResignNoReRun`),
  `afterUpdateReorgMeta`, `afterLoadTableRanges`,
  `afterHandleBackfillTask`, `mockCommitFailedOnDDLCommand`
  (`TestPauseFailedOnCommit`). Also R5-41's `ru_v2_consumption` zero-value
  test, which the R5-41 gate caught.
- [x] R5-43 (2026-12-02) Go `DDLExec.toErr`, and the mock store's schema
  validator: a DDL that fails before its job is queued (or with
  `ErrTableNotExists` after) answers `ErrInfoSchemaChanged` when the
  statement's schema is outdated (Go `TestParallelDDLBeforeRunDDLJob`:
  Rust answered "Duplicate column name"). The unistore node built its
  validator but never bound it to its sessions, so mock-store commits also
  skipped Go's schema lease check; Go's mock domain has one. Sites:
  `afterGetSchemaAndTableByIdent`, `beforeDoModifyColumnSkipReorgCheck`,
  `afterDoModifyColumnSkipReorgCheck`, `modifyColumnTypeWithData`,
  `getModifyColumnType` (Go's deferred call over the step's own args);
  `TestModifyColumnWithSkipReorg`, `TestModifyColumnIndexReorgAllowsNull`.
  `IsDDLJobInQueue` is cleared when the DDL statement ends (Go
  `DDLExec.Next`'s defer), not when its job wait returns: the R5-43 gate
  caught 95 DDLs whose job failure read as never queued. Register T35
  (an unlabelled request under full-suite load) opened.
- [x] R5-44 (2026-12-02) `mockParallelSameDDLJobTwice` (the same job queued
  twice; Go `TestMultiSchemaChange{AddColumns,DropColumns,DropIndexes}Parallel`)
  found the owner's IF [NOT] EXISTS job warning built from the error's
  Display, so `SHOW WARNINGS` read "Note 1060 [schema:1060]Duplicate column
  name 'b'"; Go stores the error itself and shows its message.
- [x] R5-45 (2026-12-02) `exchangePartitionAutoID` (Go
  `TestExchangePartitionAutoID`: a row written into the partitioned table
  while the exchange step's transaction is open moves both tables' auto IDs
  past it); DXF's `initDistTaskLoop` transactions run under
  `kv.InternalDistTask` (the manager's context and the
  `InitializeRateLimiterParam` RunInNewTxn); register T35/T36 opened.
- [x] R5-46 (2026-12-02) `SetGlobalIndexVersion` (Go `setGlobalIndexVersion`);
  Go `TestGlobalIndexVersion0` ported: a legacy-format global index after
  EXCHANGE PARTITION collides on duplicate `_tidb_rowid`s (13 vs 14 rows,
  8223, assertion failures) exactly as Go's does.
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
- [x] R5-48 (2026-12-02) `mockCommitErrorInNewTxn` in `RunInNewTxn` (every
  `NewTxnError` builds Go's `ErrTxnRetryable` and a plain error); found Go's
  `mustGetStoreBootstrapVersion` runs retryable and Rust's read did not.
- [x] R5-49 (2026-12-02) `NextStep`'s `mockAutoIDCustomize` / `mockAutoIDChange`.
- [x] R5-50 (2026-12-02) `RemoveRecord`'s `duringTableCommonRemoveRecord`;
  `TestModifyColumnWithIndexesWriteConflict`.
- [x] R5-51 (2026-12-02) ANALYZE reads at the build's snapshot under
  `tidb_enable_analyze_snapshot` (it sampled at a later fresh ts);
  `injectAnalyzeSnapshot`, `injectBaseCount`, `injectBaseModifyCount`;
  `TestAutoAnalyzeAwareGlobalVariableChange`.
- [x] T-call (2026-12-03) `scripts/go-call-audit.py <go-master-tree>`: a
  Rust port of a Go function must reach the ports of the Go functions it
  calls (two helper hops). Go calls resolve as Go scopes them (same
  package, import alias, receiver/parameter type); Rust ports by citation
  or, uncited, by the Go-name convention (module's Go file/package +
  snake_cased name). Proven on ngaut/tidb#87: the tree before 4657c146f43
  reports `getTimestampWithRetry`'s port missing `Backoffer.Backoff`; the
  tree after does not. Measured precision (2026-12-03, two random samples
  of 20 "unexplained" edges verified by hand against Go and Rust): 1/20
  and 3/20 true. False positives are counterparts the audit cannot see:
  a renamed accessor or constructor (`get_datum` for `DatumWithBuffer`,
  `FieldType::new` for `NewFieldType`), input passed in resolved instead
  of looked up (`GetLatest`, `findColumnByName`), work moved to another
  layer or hook, and docs citing a Go function the fn only takes part in.
  Fixed from the samples: a one-pass Rust tokenizer (`//` inside strings
  had blanked whole bodies), citations must name the function and stop
  ("Go `X`'s ..." is not a port), metric calls skipped. Baseline 1679.
  The count is a ratchet, not a worklist; true finds so far:
  rebindDroppedResourceGroup's `SetTxnResourceGroup`, getAutoIncrementID's
  `TableIsCached`, and two documented narrowings (TableFromMeta,
  aggDefaultValueMap).
- [x] R-dup (2026-12-03) one port per Go function: kv.BackOff and
  IsEQCondFromIn merged into their Go homes (the clock-drawn BackOff never
  jittered at [0,2)/[0,4) ms); 19 delegating adapters and 42 snapshot /
  table-source accessors no longer claim the Go function in their first
  doc line; the census takes go-call-audit's citation rule. Census
  duplicates 244 -> 87; the rest are trait families (`Plan.ID` per plan
  layer), interface ports (`kv.Storage`), type adapters
  (`oracle.GetTimeFromTS` into four Rust time types) and two default
  stores for `variable.SetSysVar` (tidb-domain, tidb-variable: structural).
- [x] T-review (2026-12-03) `go-call-audit.py --changed BASE`: the ports a
  change touches (hunks inside the fn) that miss a Go call edge; the
  author answers each row (add the call, cite or Go-name the counterpart,
  or name the structure doing it). Go `defer` -> Rust `Drop`: a port that
  names a type reaches its `drop` body.
- [x] R-tiflash (2026-12-03) port pkg/ddl/tests/tiflash
  (ddl_tiflash_test.go, 32 tests, unported) with its failpoints
  (PollTiFlashReplicaStatusReplace{Cur,Prev}AvailableValue,
  PollAvailableTableProgressMaxCount, OneTiFlashStoreDown,
  BeforeRefreshTiFlashTickerLoop, waitForAddPartition, ...). Steps:
  [x] 1 infosync.MockTiFlash whole (sync status, HTTP status server,
  PD switch, delay, NotAvailable, NetworkError, stores, rule checks) and
  the mock manager routing to it; [x] 2 the DDL poller reaches PD and
  TiFlash through the infosync manager (Go's refreshTiFlashTicker calls
  infosync.*), so a mock-TiFlash stack drives it; [x] 3 every unistore
  stack runs PollTiFlashRoutine (Go's domain does), PollTiFlashInterval is
  settable, TestKit::new_with_tiflash_context is createTiFlashContext;
  [x] 4 the tests: all 32 ported. The three over Go's mock GC worker
  (TestTiFlashNoRedundantPDRules, TestSetPlacementRuleWithGCWorker,
  TestTiFlashReorgPartition) live in tidb-gcworker's test target (the GC
  worker sits above the session); TestKit reaches the store through
  Session::gc_worker_parts_for_test / mock_region_manager_for_test.
  ReorgPartition found: REORGANIZE PARTITION never split the new
  partitions' regions; Go's onReorganizePartition always does
  (splitPartitionTableRegion, ScatterTable, not gated by split-table), so
  the TiFlash replica wait saw region1's TiFlash peers and never waited. Batch 2 ported the poller's failpoints (OneTiFlashStoreDown x2,
  PollAvailableTableProgressMaxCount, waitForAddPartition,
  PollTiFlashReplicaStatusReplace{Prev,Cur}AvailableValue,
  skipUpdateTableReplicaInfoInLoop, BatchAddTiFlashSendDone,
  FastFailCheckTiFlashPendingTables), Go's PollTiFlashBackoffContext,
  TiFlashManagementContext and PollAvailableTableProgress whole, and the
  ddl's enableTiFlashPoll switch. Found and fixed: DROP TABLE kept the
  table's TiFlash progress (Go onDropTableOrView deletes it); a killed
  ALTER DATABASE SET TIFLASH REPLICA returned OK (Go convertKillFlag ->
  1317) and a cancelled/interrupted job counted as a failure (Go returns
  it); flashback's timestamp printed six fraction digits (Go
  TimeFSPFormat trims); a plain errors.Errorf refusal printed `[:1105]`
  (Go: bare message before the job, `[ddl:-1]` from a job -- toTError).
  Go-master drift noted, not ported: checkColumnarStorageEnabled in the
  batch loop (CSE columnar only).
  Found and fixed on the way: Go DoDDLJobWrapper's `case <-e.ctx.Done()`
  (a statement waiting for its job returns context canceled when the DDL
  closes; Rust waited forever, hanging teardown).
  Found and fixed: duplicate schema version (one CREATE TABLE lost in ~1
  of 16 Massive runs under 16-way load). Instrumented commits showed job
  271 BEGIN at a ts one tick past job 269's commit ts, yet read the old
  SchemaVersionKey and committed the same version with no conflict:
  unistore 1PC draws its commit ts from PD before its write lands (Go
  unistore's prewriteMutations has the same window), and the DDL step ran
  1PC because bootstrap_commit_protocol hard-coded store_is_tikv. Go
  turns async commit / 1PC on only when config.Store is TiKV
  (GlobalSystemVariableInitialValue); both Rust sites (the bootstrap
  protocol and tidb-variable's initial value, which hard-coded the
  opposite) now read config.Store and kerneltype. 48/48 Massive runs, 0
  duplicate versions in 15,309 committed steps.
  [x] 5 schemaVersionManager (Go ddl.go): one per DDL (the scheduler's,
  reached through the backfiller as Go's jobContext embeds ddlCtx's),
  lockSchemaVersion then GenSchemaVersion in its own RunInNewTxn, unlocked
  at every exit of the step (a drop guard in commit_cluster_ddl_phase).
  It exposed two loaders reading the raw SchemaVersionKey where Go reads
  GetSchemaVersionWithNonEmptyDiff (cluster_catalog's full load and
  load_executor_info_schema); both fixed. Tests that counted versions now
  count the one a failed attempt consumes, as Go does.
  [x] 6 CHECK constraint validation order: Go's onAddCheckConstraint /
  onAlterCheckConstraint run verifyRemainRecordsForCheckConstraint
  (restricted SQL on a pool session) BEFORE updateVersionAndTableInfo and
  set JobStateRollingback on a violation. Rust planned the step (generating
  the version) and validated afterwards through a CheckConstraintValidator
  seam; the validation now runs in the two arms, and the seam
  (trait, DdlWrite field, post-plan staging) is gone. The worker tests that
  hooked the seam drive real violations (a stored row) and Go's
  onRunOneJobStep for the pause/panic races.
  [x] 7 cluster_ddl::plan_persisted_ddl_job_failure retired: the
  error-identity test persists the error as countForError does; the
  ADD CHECK owner-restart rollback is the worker test over a real
  violation (job 704); ALTER CONSTRAINT ENFORCED over a violating row is
  a session test (alter_check_enforced_rollback_source, Go master
  confirmed: 3819, NOT ENFORCED kept, rollback done/write only).
- [x] R5-81 (2026-12-03) BR: hint-gc-{global-set-safepoint,
  global-delete-safepoint,keyspace-set-barrier,keyspace-delete-barrier}
  (Go tests them only in br integration scripts and realtikv brietest;
  here over the mock PD), listen_flush_stream with Go TestEncounterError,
  run-snapshot-restore-about-to-finish (realtikv pitr only). The drift
  register gains 3305e7995d3 (snapshot restore's global-index repair). No
  Rust site: br/pkg/task/stream.go's six and br/pkg/stream's
  load-ingested-ssts-err (RunStreamRestore unported, no SQL caller), the
  streamhelper advancer_* watch sites (callback watch; no
  WaitGlobalCheckpointAdvance), ingestctrl mockJobWgDone / fakeRegionJobs /
  injectVariables / skipStartWorker (hooks into Go's package-global test
  harness; Rust's TestDoImport port drives a mock import client).
- [x] R5-80 (2026-12-03) brie-task-register-{always-grant,keepalive-stop,
  failed-to-grant,failed-to-reput,retry-interval} with Go
  TestTaskRegisterFailedGrant / FailedReput (over a lease-aware fake etcd;
  the test holds the failpoints past one keepalive interval so the retry
  path runs, which Go's timing does not guarantee). Found: Rust's
  keepaliveLoop retried a failed grant or put at the next keepalive tick
  (TTL/3) instead of Go's RECREATE loop with `sleepRetryInterval`
  (`RegisterRetryInternal`, 10s); it now has Go's CONSUMERESP / RECREATE
  shape.
- [x] R5-79 (2026-12-03) mergeOverlappingFiles with Go TestAlterJobOnDXFWithGlobalSort's
  merge half (realtikv). Found: `admin alter ddl jobs ... thread` during the
  merge-sort step changed nothing: Rust's MergeOperator ran scoped threads.
  It is now Go's `AsyncOperator` over a tunable worker pool
  (`SimpleDataSource` -> `MergeOperator` pipeline), and the DDL merge-sort
  executor keeps it (`mergeOp`) for `ResourceModified`. The failed group's own
  error is still what `MergeOverlappingFiles` returns (callers match it).
- [x] R5-78 (2026-12-03) mockPrepareMeetsEpochNotMatch (Go tests it in
  realtikv flashbacktest only), checkImportIntoTableIsEmpty (realtikv
  importintotest only), reorgMetaRecordFastReorgDisabled (with the system-DB
  log line; Go asserts it in TestTiDBUpgradeToVer136, here an index job on a
  mysql table). Deferred: mockRandomPlanID (Rust's
  buildLogicalPlan has no PlanID.Store(0) point; Go TestNormalizedDigest
  unported), the DXF collation flag (drift register, 09d214004a2).
- [x] R5-77 (2026-12-03) COM_CHANGE_USER (Go `handleChangeUser`, master
  6c869bc1432 / 1bcfcd48663 / e5efa812b7c / f1be26c3f1c) with Go
  TestChangeUserAuth and TestChangeUserAuthSwitch over a socket. The
  handshake's inline authentication became `authenticate` (Go
  checkAuthPlugin + authSwitchRequest + authSha/authSM3 +
  openSessionAndDoAuth), shared by both callers over `AuthExchange`
  (the raw handshake reader or the command codec). Found: plugin
  negotiation compared against the server's default plugin; Go compares
  `cc.authPlugin`, which a completed switch changes (so a later change of
  user on the negotiated plugin needs no switch).
- [x] R5-76 (2026-12-03) mockCreateSystemTableSQL (Go
  TestBootstrapInNextGenInvalidSystemTable), managerAlreadyCreateSomeGroups
  (Go TestAlreadyExistsDefaultResourceGroup), skipInitGlobalVarFromSystemDB,
  checkOnlyDispatchToTiFlashComputeNodes (Go tests it in test-infra only),
  mockHighLoadForEachSQL/Plan (Go tests them through a server TopSQL
  harness). Found: Rust built system tables without Go
  checkSystemTableConstraint (no partitioning, no AUTO_ID_CACHE=1).
  Deferred: checkOptimizeCountOne and
  failIfAlternativeLogicalPlanRoundTriggered as one unit (optimize_query's
  13 callers pass a bare QueryStmt; Go compares node.Node.OriginalText(),
  which lives on the Stmt wrapper), mockHighLoadForOptimize (planner has no
  StmtCtx.OriginalSQL), NewImportPlan (Go's test panics in the callback and
  the statement still succeeds; the recover point is not yet traced),
  panicInSplitKeyRangesByBuckets / pauseCopIterTaskSender (no Go-shaped
  SplitKeyRangesByBuckets / copIteratorTaskSender), MockReplaceDDL (domain
  Init wiring), mockSessionPoolReturnError (no util.Pool port).
- [x] R5-75 (2026-12-03) DDL failpoints CheckPartitionByRangeErr,
  MockReorgTimeoutInOneRegion, addIndexTxnWorkerBackfillData,
  mockInfiniteReorgLogic, storeCloseInLoop, MockGetIndexRecordErr
  (getIndexRecord), mockInsertValueAfterCheckNull and
  mockDelayInModifyColumnTypeWithData, with Go TestPartitionAddPanic,
  TestModifyColumnTypeWhenInterception, TestModifyColumnWithIndex,
  TestCancelCTCInReorgStateWillCauseGoroutineLeak, TestDoDDLJobQuit and
  TestModifyColumnPartitionedTableRollbackCleanup. Found two mismatches:
  a panic in DDLExec.Next unwound through the session where Go's exec.Next
  recovers it into the statement's error (util.GetRecoverError), and a
  backfill's ErrWaitReorgTimeout rolled the job back where Go's
  runReorgJob callers keep the job's state and re-run it (now
  ReorgResult::Progress, the wait timeout's own outcome). Deferred: the
  reorg.go legacy-upgrade path as one unit (MockGetIndexRecordErr's two
  getReorgInfo sites, Go's ErrDDLReorgElementNotExist answer with
  SnapshotVer reset where Rust's get_ddl_reorg_handle answers an Encode
  error, and TestModifyColumnReorgInfo, the only test that drives it);
  PartitionBackfillData/NonClustered (multi_domain_test.go is unported).
- [x] R5-74 (2026-12-03) analyzeSamplingBuild{Before,After}ReleaseCollectorMemory
  with Go TestAnalyzeV2ReleaseColumnCollectorMemoryImmediately. Found: the
  Rust subBuildWorker charged nothing to the columns executor's tracker; Go
  charges each collector's mandatory bytes (EmptySampleItemSize = 96 per
  sample) and its collation-key or index-key bytes during the build,
  releases them after it, and keeps the histogram's and TopN's bytes, so
  tidb_mem_quota_analyze and the global analyze tracker saw the build.
  Deferred: mockAnalyzeMergeWorkerSlowConsume (Go's test drives the
  instance memory-limit handler over a live session manager, which the
  TestKit stack does not run).
- [x] R5-73 (2026-12-03) copr rate-limit failpoints (ticase-4169/4170/4171,
  testRateLimitActionMockConsumeAndAssert in copr and distsql,
  testRateLimitActionMockWaitMax) with Go TestCoprocessorOOMAction and
  TestCoprocessorOOMTicase. Found two mismatches: a cop response's MemSize
  left the request tracker when its worker drained it, not when the
  consumer took it (Go recvFromRespCh's memTrackerConsumeResp), so buffered
  responses never counted against tidb_mem_quota_query nor woke the
  rate-limit action; and into_tasks kept every task in one source at
  concurrency 1, so the rate-limit action retired (and destroyed tokens)
  once per request instead of once per task and never fell back to CANCEL.
- [x] R5-72 (2026-12-03) beforePollDDLJob (outermost non-rollback step;
  Go TestMultiSchemaChangePollJobCount: 30 runs, 10 polls) and
  checkOwnerCheckAllVersionsWaitTime (Go TestCreateTableNoBlock). Found:
  Rust cancelled a CREATE TABLE on any createTable error; Go cancels only
  placement, TiFlash and affinity failures, so a failed meta write or this
  failpoint is retried. Deferred: forceRowLevelChecksumOnUpdateColumnBackfill
  (Go's closure restores the variable before it is read; Rust's column
  backfill has no updateColumnWorker).
- [x] R5-71 (2026-12-03) DDL failpoints mockClearTablePlacementAndBundlesErr,
  mockRecoverTableCommitErr, updateVersionAndTableInfoErrInStateDeleteReorganization,
  mockVerifyRemainDataSuccess, with Go TestRecoverTableByJobIDFail /
  ByTableNameFail, TestFlashbackSchema, TestReorgPartitionFailures "notify
  after finalization retry" and TestAlterAddConstraintStateChange.
  clearTablePlacementAndBundles is its own Go-named step. The serial test
  binary never called client-go's EnableFailpoints (Go's main_test does),
  so client failpoints such as mockCommitError were inert there. Deferred:
  testIndexMergeIntersectionConcurrency (sequential reader),
  mockGetCurrentVersionFailed (fresh version read only after a restart).
  Fixed after: Go removes a recovered table's gc_delete_range rows in the
  step txn (removeRecoverGCDeleteRange / removeRecoverSchemaGCDeleteRange,
  mustRollbackTxnOnError) before recoverTable; Rust deleted them per table
  through the session pool, so a failed step lost them.
- [x] R-name (2026-12-03) named-class renames and citation fixes:
  `tidb_sqlexec::exec_sql` (Go `ExecSQL`); 104 `StmtCtx.X`/`TxnCtx.X`
  citations name the Go type (`StatementContext.X`/`TransactionContext.X`);
  adapters stop claiming the Go function they delegate to. The audit no
  longer resolves `Type.Name` to a same-named method of another package
  when `Type` has no such method (a field, or a type Go does not declare):
  1678 -> 1595 missing edges. Two mismatches the pass found:
  the ranger's ENUM IN member used ASCII case folding instead of Go
  `types.ParseEnumName`'s collator (pad space, Unicode folding: rows lost
  through an index), and the ALTER DATABASE placement job checked its
  policy by name where Go checks the reference's id
  (`checkPlacementPolicyRefValidAndCanNonValidJob`); both double ports
  folded into the Go-named one. Scoping untyped `x.M()` calls to imported
  packages was tried and rejected: it dropped true interface edges
  (`StmtCommit`, `CheckTableLocked`) whose implementation lives in a
  package the caller does not import.
- [x] T-recover (2026-12-03) `tidb_goruntime::recovered::sprint` is Go's
  `fmt.Sprint(recover())`; nine local copies with invented fallbacks gone;
  index join workers use `get_recover_error` (Go `util.GetRecoverError`).
- [x] T-bo (2026-12-03) the committer's timestamp retries spend the
  caller's Backoffer: the async-commit linearizability fetch and
  `prewriteMutations` share client-go's prewrite Backoffer (created
  first, as `execute` does), and actionCommit's retry spends the commit
  Backoffer; `BoSpanSlot` stays only where client-go has no Backoffer.
- [x] T-idiom (2026-12-03) `go-call-audit.py --idiom`: a port that checks
  `finished` where its Go function (or a callee) does not. On the tree
  before R5-70 it reports both index join inner workers; now only
  lightning's duplicate worker (polls `finished` set after every task is
  done, where Go selects on `taskCh`; same outcome). Baseline 1.
- [x] R5-70 (2026-12-02) `TestRandomPanicConsume` failed 2 in 16 copies:
  INL_JOIN reported "the index lookup join inner worker stopped without a
  result" instead of the panic's error. Go's `innerWorker.run` (and
  `indexHashJoinInnerWorker.run`) handles every task it takes from `taskCh`
  and exits only when `taskCh` closes or `ctx.Done()`; the Rust inner
  workers returned once `finished` was set, dropping queued tasks' result
  senders ahead of the outer worker's error task. Both now select on the
  task channel and the workers' context, which `Close` cancels (IndexHashJoin
  gained Go's worker context).
- [x] R5-69 (2026-12-02) `mock_cte_exec_panic_avoid_deadlock`
  (`TestCTEIssue49096`). Found two: a write executor's `Close` error
  (its source's included) failed the statement, where Go's
  `handleNoDelayExecutor` only logs `exec.Close(e)`; `GetRecoverError`
  turned an `error` panic value into "non-string panic payload" instead of
  that error. (The CTE producer's Rust mutex poisons where Go's does not,
  but Go's second reader reaches the same failpoint panic, so only the
  logged error differs; left as is.)
- [x] PR takeover (2026-12-02, ngaut/tidb #83-#88), reviewed against Go
  727915525b9. Landed #86 (Go `workerPool`: the index worker is the first
  pool task, table workers spawn by `needSpawn`) and #88 (prepared BEGIN/
  COMMIT/SAVEPOINT keep their PREPARE-time node; gorun-master confirms the
  ANSI_QUOTES savepoint case). Deviation kept on purpose: Go master
  deadlocks at `tidb_index_lookup_concurrency = 1` once table tasks exceed
  the 50-slot `resultCh` (1500 rows return, 1800 hang); the Rust index
  worker runs one queued table task when the channel is full. Rejected #83
  (count-only detacher API; Go composes), #84/#85 (env-var experiments with
  no Go counterpart). #87 is replaced by a port of client-go
  `getTimestampWithRetry` (Go retries with `BoPDRPC`; no Rust site did).
- [x] R5-68 (2026-12-02) `ConsumeRandomPanic` in projection (five sites; no Go
  test enables `pkg/executor`'s) and the copr iterator's `checkRespOOM`;
  `TestRandomPanicConsume`. Found: a coprocessor worker's panic reached the
  statement as "coprocessor worker panicked: <value>"; Go's
  `util.GetRecoverError` reports the value itself.
- [x] R5-67 (2026-12-02) DDL `mockErrEntrySizeTooLarge`
  (`TestDDLJobErrEntrySizeTooLarge`, `TestDDLJobErrorCount`). Found: a job
  update too large to save was returned as a step error (the job retried);
  Go's `handleUpdateJobError` cancels it, discards the step, cleans its
  binlog info and moves it to history with `ErrEntryTooLarge`, counted once.
- [x] R5-66 (2026-12-02) batch: `unistoreRPCDeadlineExceeded`
  (`TestTiKVClientReadTimeout`), `analyzeColumnsRequestBuilt`
  (`TestAnalyzeBuildsRequest`), `mockCopCacheInUnistore`
  (`TestIntegrationCopCache`); `TestTableSplit` without its split-policy
  tables (`SPLIT BETWEEN ... REGIONS` as a table option is not ported). Found
  and fixed: every new table got its own
  Region (Go's `preSplitAndScatter` gates on `ddl.EnableSplitTableRegion`,
  which only `setGlobalVars` turns on from `split-table`, so a Go test's
  tables share a Region); the copr sent every attempt with the statement's
  `tikv_client_read_timeout` (Go applies it per task and rebuilds retries with
  `ignoreTiKVClientReadTimeout`); client-rust's one-region sender retried a
  selector-exhausted region itself (client-go `SendReqCtx` answers its caller
  with `EpochNotMatch`, so copr rebuilds the task); copr made fresh RPC stats
  per send (Go keeps `worker.kvclient.Stats` across a task's region-error and
  lock retries); in-process reads had no coprocessor cache (Go's mock store
  builds one from config) and no read reported `CoprCacheHit`. Open: the
  realtikv harness (`realtikv_test_stack`) still runs `set_global_vars`, so
  its tables split where Go's `realtikvtest` harness does not.
- [x] R5-65 (2026-12-02) batch of eight, stale-read and replica asserts:
  `assertRequestBuilderReplicaOption`, `assertPointReplicaOption`,
  `assertBatchPointReplicaOption` (`TestStaleReadKVRequest`),
  `assertExecutePrepareStatementStalenessOption` (`TestStaleReadPrepare`),
  `assertStmtCtxIsStaleness` (Go's `TestStmtCtxStaleFlag` enables a misspelled
  path, so it never fires there either), `assertTSONotRequest`
  (`TestStaleReadNoExtraTSORequest`, also ported to the mock store),
  `assertTxnManagerInRebuildPlan` (enabled in `setupTxnContextTest` as Go does)
  and `dataLockWaitsSkipResolvingLocks`; `AssertStmtStaleness` reads the
  session's stale transaction (Go's `StalenessTxnContextProvider`). Found:
  every one-statement stale read requested a TSO -- the implicit provider's
  plan advisor stayed published after the statement turned stale (Go replaces
  the provider, whose `AdviseWarmup` is a no-op), and the `AS OF` /
  `tidb_read_staleness` evaluation planned a SELECT that warmed it up (Go
  evaluates the expression directly). Deferred (structural): the index merge
  reader's `testIndexMergeProcessWorkerUnionHang`,
  `testIndexMergeProcessWorkerIntersectionHang`,
  `testIndexMergeResultChCloseEarly`, `testCancelContext` and
  `testIndexMergeIntersectionConcurrency` (the port's reader is one thread with
  no result / work channels and no intersection worker pool).
- [x] R5-64 (2026-12-02) batch of eight: `mockRUConsumption`
  (`TestLastQueryInfo`), `assertSyncStatsFailed` / `assertSyncWaitFailed`
  (the sync-load timeout marks the statement; `MAX_EXECUTION_TIME` caps the
  wait), `mockClusterConfigServerInfo` (erases discovery's error, shares
  `parseFailpointServerInfo` with `mockClusterLogServerInfo`),
  `mockStoreServerInfo` (`GetStoreServerInfo`, also in CLUSTER_INFO),
  `forceRedactURL`, `assertIterTableSpillToDisk` (`TestCTEIterationMemTracker`)
  and `corruptMutations` / `injectMutationError` (`TableStorage::remove_from_buffer`
  over client-go's ART, which panics as Go's does). Found: `RemoveRecord`
  never ran `checkDataConsistency` (Go stages and checks it), and DELETE
  reported a table-layer error (8140, `ErrTempTableFull`) as a 1105.
  Deferred (no Rust call point): `mockGetServerInfo`, `mockGetTiProxyServerInfo`
  (Rust has no process-global `infosync.GetServerInfo` /
  `GetTiProxyServerInfo`; each crate reads its own syncer).
- [x] R5-63 (2026-12-02) copr `disable-collect-execution`; found the cop transport
  collected runtime stats with `EnableCollectExecutionInfo` off (Go's `it.stats`
  is nil then); `TestFix31038`.
- [x] R5-62 (2026-12-02) `GetReplicaRead`'s `GetReplicaReadUnadjusted`. Deferred:
  `mockRandomPlanID` (its test, `TestNormalizedDigest`, compares normalized plan
  digests this port does not expose).
- [x] R5-61 (2026-12-02) `PruneIndexesByWhereAndOrder`'s `InjectCheckForIndexPrune`;
  `TestIndexPruneWithSharedClusteredPrefix` (its first five queries, classic planner).
- [x] R5-60 (2026-12-02) cached table `mockRenewLeaseABA1` / `mockRenewLeaseABA2`
  (`TestMockRenewLeaseABA2`); `TestRenewLeaseABAFailPoint`.
- [x] R5-59 (2026-12-02) `json_schema_valid`'s `jsonSchemaValidDisableCacheRefresh`;
  `TestJSONSchemaValidCache` whole. Deferred: `PanicIfPbCodeUnspecified` (a Rust
  scalar function always carries a concrete signature).
- [x] R5-58 (2026-12-02) `GetMemTotalIgnoreErr` and its `GetMemTotalError`; the
  memory-limit validation and the MV backpressure probe read it.
- [x] R5-57 (2026-12-02) issyncer `failed-fetch-schemas-with-tables` and
  `mock-load-schema-long-time`.
- [x] R5-56 (2026-12-02) gcworker `mockHistoryJobForGC` (every Go variant) and
  `mockHistoryJob`; the tests' session-side history stand-in is gone;
  `TestGCPlacementRulesForCreateMaterializedViewRollback`.
- [x] R5-55 (2026-12-02) `campaignAndWatch`'s `beforeElectionCampaign`; found the
  campaign loop never refreshed its session on a lease-not-found campaign (Go's
  `leaseNotFoundCh`), retrying the revoked lease until keepalive noticed.
- [x] R5-54 (2026-12-02) `SetOwnerOpValue`'s `MockDelOwnerKey` (`mockDelOwnerKey`);
  the rest of `TestSetAndGetOwnerOpValue`.
- [x] R5-53 (2026-12-02) `GetStoreServerInfo`'s `mockStoreTombstone`.
- [x] R5-52 (2026-12-02) `SyncNormalRunning`'s `mockResumeAllJobsFailed`.
  Deferred (no Rust call point): `assertTxnManagerForUpdateTSEqual` (the
  deferred snapshot fetches the for-update ts; providers' `get_stmt_for_update_ts`
  has no caller), `afterFoundRowsLocked` (no `sc.mu` around found rows),
  `checkOptimizeCountOne` (counts by the optimized node's original text),
  `TxnResourceGroupChecker` (an RPC interceptor the transport does not expose),
  `afterFoundRowsLocked`, `MockReplaceDDL` (Go `Domain.Init` swaps in a prebuilt
  DDL), `mockSessionPoolReturnError` (`pkg/util`'s pool; the Rust domain pool is
  syssession's), `mockReadSlowLogSlow` (the slow log parses synchronously, with
  no cancellable task channel).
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
- [x] R6 (2026-12-01): the four local client-rust patches (tonic / prost
  0.14) are upstream as ngaut/client-rust 9b662cb (lib suite 1825 passed);
  the patch directory is gone and the vendored copy equals upstream.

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

- [ ] E0 Fence (no behavior change): a census "spine" section with a ratchet
  (`StmtContextData` fields, `with_*` setters, snapshot fields,
  `StmtCtxSession` methods, `Session` fields, copied `PlanBuilder` fields,
  `statement_context*` builders, record-set types); a vardef/sysvar drift
  check against `tidb_vars.go`/`sysvar.go`; a final replay verdict line.
- [ ] E1 Record set and builder init:
  - E1.1 `PendingQuery::collect` drains through the one `next` with one EOF
    hook, and `collect_with_found_rows` goes.
  - E1.2 `retain_chunks` keeps publishing nothing. Go's
    `runPessimisticSelectForUpdate` drains a statement-less `recordSet`, so
    FOR UPDATE keeps the preceding `FOUND_ROWS()` (verified with
    gorun-master; test `a_pessimistic_for_update_keeps_the_preceding_found_rows`).
  - E1.3 `Session::set_found_rows` is the only writer of `last_found_rows`.
  - E1.4 `planner_bridge.rs` and then `statement_plan.rs` call
    `PlanBuilder::init_session_vars()`. The second one changes behavior, so
    check it against gorun-master.
- [ ] E2 One StmtCtx per statement:
  - E2.0 Classify every `StmtContextData` and `Session` field as a Go
    `StatementContext` field, a SessionVars snapshot, an expression-context
    property, a session handle, `TxnCtx`, or `session`.
  - E2.1 A fresh `StmtCtxShared` (Go `stmtCtxMu` plus the atomics), created
    at the `ResetContextOfStmt` boundary (`begin_statement_execution`).
  - Then move one cell per slice: `ignore_calc_found_rows`, `found_rows`,
    `read_from_table_cache`, `short_point_get`, `planned_apply`,
    plan-cache-unqualified, related table ids, affected rows, statement kind,
    `preserve_found_rows`, `in_set_session_states_stmt` (a Go StmtCtx field).
    Each slice deletes the session field, the session-state field, the
    accessor and the manual reset.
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
