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
  claimed by `tidb-kv`, `tidb-txnkv` and `tidb-distsql`. Original scope:
- [ ] B1 scope (kept for reference):
  - Go symbols ported in two or more crates: module docs and item docs that
    cite the same Go file or `pkg.Symbol` from different crates.
  - Stand-in types: a Rust type whose doc says it mirrors a Go/client-go type
    that another crate already ports (`VisibilityError` for client-go's
    `CheckVisibility` errors; `PessimisticLockFailure`; `TransactionCause`).
  - Ports off the live path: a ported Go function with no non-test caller
    while a Rust-only path does its job (`extract_key_err` was test-only while
    `classify_cause` handled commits).
  - Crates whose modules cite more than one Go package.
  Output: a ranked register; the daily review task reads it.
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
  Original B2 scope:
- [ ] B2 One crate for Go `pkg/kv` (`tidb-kv`): move `tidb-txnkv`'s
  `pkg/kv` modules (`key`, `key_flags`, `kv_request`, `kv_response`,
  `kv_storage`, `option`, `mpp`, `handle`, `checker`, `cache_db`, `iteration`,
  `txn_scope`, `txn_source`, `version`, `variables`, `fault_injection`,
  `new_txn`, `error`, `retry`) into `tidb-kv`, and the dependency becomes
  Go's: `pkg/kv` depends on nothing in the store driver. Store-driver pieces
  (`driver/tikv_store`, `gc_state`, `tikv_errors`) move to the store-driver
  crates; the Rust facade vocabulary (`transaction/*`) stays until R2 deletes
  it. Pure moves first (`cargo check --tests` only, batched), one gate per
  batch.
- [x] B3 (2026-11-30) `key.go` once (674badd1622: meta prefix scans end at
  Go's `PrefixNext`); `KvError` deleted: `pkg/kv/error.go`'s values are the
  generated terrors, its functions (`IsTxnRetryableError`, `IsErrNotFound`,
  `GenKeyExistsErr`) are ported once over them. `KvError`'s `Display` was the
  bare message where a terror's is Go's `Error()` (`[kv:8025]...`), so every
  site that made a SQL message from a kv error now uses `MysqlError::from_terror`
  (Go `ToSQLError`); one arm that gave a kv error code 1105 keeps Go's code.
- [ ] B3 scope (kept for reference) Remove the duplicates B2 exposes: one `key.rs`; `KvError` deleted for
  the generated `kv_errors` terrors (was R2b-3; no orphan-rule workaround
  once both live in one crate); Go `GenKeyExistsErr`, `IsErrNotFound`,
  `IsTxnRetryableError` once, in `tidb-kv`.

### C. Commit error path (R2 continued, after B)

- [ ] R2b-4 design (2026-11-30 recon). Every caller commits through
  `SessionTransaction::commit` / `commit_with` (`cluster_table_storage.rs`),
  which returns `Result<Option<OptimisticCommitOutcome>, LockSqlError>`:
  the SQL-facing error, and the outcome only for last-txn info (R2c). Today:
  `TikvTxn::commit(mutations)` -> outcome -> `deferred_duplicate_hint` (the
  duplicate-entry text rebuilt from the SQL `MutationBuffer`'s table infos)
  -> `commit_outcome_to_sql_error_with_hint`. Go: `tikvTxn.Commit(ctx)` =
  `extractKeyErr(KVTxn.Commit)` (`extractKeyExistsErr` over the table infos
  the executor cached with `CacheTableInfo`) then the session's
  `ToSQLError`. Steps: (1) `TikvTxn` gets Go's `Commit(ctx) -> Result<(),
  error>` beside the old one; the table-info cache is the bound
  `MutationBuffer`'s (it is the SQL staging handle of the same MemDB), so
  `extractKeyExistsErr` reads it there; (2) `commit_bound_buffer` calls it
  and converts the Go error to `LockSqlError` once (terror ->
  `from_terror`; `ErrWriteConflict` keeps its retry arguments); the outcome
  is built from the commit ts until R2c; (3) delete `deferred_duplicate_hint`
  and `commit_outcome_to_sql_error_with_hint` once no caller uses them.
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
- [ ] R2b-4 `TikvTxn::commit(ctx) -> Result<(), error>`: `extractKeyErr`
  (`extractKeyExistsErr` over `CacheTableInfo` / `GetTableInfo`) then
  `ToTiDBErr`; old `commit()` a thin adapter while callers move;
  `DuplicateKeyHint` path deleted; `VisibilityError` deleted (the store's
  `CheckVisibility` returns client-go's error).
- [ ] R2b-5 `SessionTransaction` (state behind a Mutex) against Go
  `LazyTxn`: the fourth layer folds or becomes `LazyTxn`'s shape.
- [ ] R2c design (2026-11-30 recon). Go: `isolation/base.go:531` sets
  `kv.CommitHook` = `func(info, _) { sessVars.LastTxnInfo = info }`;
  client-go `KVTxn.onCommitted(err)` (`txn.go:1106`) calls it on success
  AND failure with `json.Marshal(TxnInfo)` (struct field order, `error`
  omitempty between `one_pc_fallback` and `pipelined`); `LazyTxn` keeps
  `lastCommitTS = CommitTS()`. Rust today: client-rust builds the JSON
  with `json!` (key order not Go's), `TikvTxn` parses it back into the
  `commit_mode` slot, the receipt carries it, `CommittedTxnInfo` carries it
  to the session, which re-formats Go's JSON on success only (a failed
  commit leaves the started-only info; Go records the error). Steps:
  (1) client-rust serializes a `TxnInfo` struct in Go's field order;
  (2) `SessionVars.last_txn_info` is a cell the hook shares (Go's closure
  captures `sessVars`); `SessionTransactionOptions.commit_hook` is Go's
  `kv.CommitHook`, set where `base.go` sets it; `TikvTxn` hands it to
  `set_commit_callback` (`txn_driver.go:258`); mock clusters call it with
  the same struct; (3) `ClusterTransaction::commit` returns the commit ts
  (Go `CommitTS()`, 0 when nothing committed); `CommittedTxnInfo`, the
  `commit_mode` slot, the receipt's protocol fields and
  `record_committed_txn_info` go.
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
- [ ] R2c (original scope) `@@tidb_last_txn_info` through Go's `kv.CommitHook` and
  `CommitTS()`: the receipt, `CommittedTxnInfo`, the `commit_mode` slot and
  `CleanupFailed` go; `Undetermined` is `terror.ErrResultUndetermined`.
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
- [ ] R2d (original scope) Callers per crate (autoid, ddl, domain, dxf, session, meta) test
  errors as Go does; then the outcome types and the adapter go.
- [ ] R2g The pessimistic-lock path speaks Go's errors (recon 2026-11-30).
  Go `tikvTxn.LockKeys` = `extractKeyErr(KVTxn.LockKeys)` then
  `generateWriteConflictForLockedWithConflict` (`txn_driver.go:89-113`);
  the session's `handlePessimisticLockError` tests the error
  (`ErrDeadlock`, `ErrWriteConflict`, lock-wait timeout, no-wait). Rust:
  `PessimisticLockFailure` (Deadlock / WriteConflict / NoWait /
  LockWaitTimeout / Interrupted / `Transaction(TransactionCause)`), built by
  `classify_client_cause`, read by `lock_failure_to_sql_error` and
  `is_retryable_statement_failure` (~70 sites in store-driver-txn and
  store-driver-error). Steps: (1) `TikvTxn::lock_keys` returns Go's error
  (`extract_key_err`, then the locked-with-conflict write conflict); (2) the
  statement retry and the SQL conversion test it as Go does; (3)
  `PessimisticLockFailure`, `TransactionCause` and `classify_client_cause`
  go.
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
- [ ] R2e-1 (recon 2026-11-30, kept for reference): `kv_storage::Transaction` gains Go
  `kv.Mutator`'s `Set` / `Delete` (and the flag/assertion setters the
  `BufferMutation` callers need: `SetWithFlags`, `SetAssertion`), and
  `commit(self, call)` takes no mutations. Callers that hand mutations to
  commit today: cluster_transactions (autocommit restricted), bootstrap
  publish, mysql_bootstrap jobs, cluster_table_storage (2), meta_txn,
  autoid (1), sequence (3), conflictedkv deleter; mocks in tidb-kv tests,
  ddl-session tests, conflictedkv tests, tidb-autoid's scripted store.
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
- [ ] R2e `kv.Transaction` / `kv.Storage` with Go's method set in `tidb-kv`
  (B2 puts them there): writes through the MemBuffer's `Set` / `Delete`;
  `Commit(ctx)` takes no mutations.
- [ ] R2f `StorageError`'s text variants carry the error value (641
  references; last).
- [x] (2026-11-30) The copr client path converts every client error
  through `ToTiDBErr`, as Go's `handleTaskOnce` does (it converted only
  exhausted backoffs; a no-wait lock failure now reaches the client as
  3572, not 1105).

### D. Continuous

- [ ] R3 One `context.Context`: adopt the existing `tidb-gocontext` (do not
  write another) in place of `schemaver::Context`, serverstate
  `SleepContext`, `UnaryCallContext`, `CancelHandle`, `MppContext::check`;
  client `Cancellation` derives from it, retiring `mpp_backoff`'s external
  wait.
- [ ] R4 Tests on `tidb_session::testkit`, placed by Go test file.
- [ ] R5 Audits as gates: every Go `failpoint.Inject` in a ported package has
  a `tidb_failpoint` site; no `#[cfg(test)]` failpoint emulation; B1's census.
- [ ] R6 client-rust: upstream the 7 locally patched files so the vendored
  copy round-trips without reverse patches.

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
