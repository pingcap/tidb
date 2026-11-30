# Remove the layers between Go-shaped code and its callers

This ExecPlan is a living document, kept current as work proceeds (`PLANS.md`).

## Purpose / Big Picture

Most slow ports and most recent Go mismatches came from translation layers:
a Rust-only vocabulary or wrapper sits between a Go-shaped type and its
callers, so every Go function needs a second translation and divergences hide
in the wrapper (the schema-lease error slot; `RegionBackoffBudget` forcing
backoff weight 1 and giving the task builders their own budgets). The goal is
that a Go call site ports as written: callers hold client-go's types
(`Backoffer`, `KVTxn`), errors pass through whole, one `context.Context`.

## Progress

- [x] R0 (2026-11-30) Schema-lease error is the commit's error
  (`tikv_client::Error::External`; `TikvTxn.schema_error` gone).
- [x] R1 (2026-11-30) `RegionBackoffBudget` deleted: MPP / batch-cop callers
  hold client-go's `Backoffer`, built as Go builds it
  (`cop_client::new_backoffer_with_vars`, nil vars = `kv.DefaultVars`); the
  task builders back off on the caller's `bo` (`sendBatch`, `ConstructMPPTasks`,
  the worker's on `retryBatchCopTask`); `mpp_backoff` is Go `bo.Backoff`.
- [ ] R2 Commit returns Go's `error`, replacing `OptimisticCommitOutcome` /
  `TransactionCause` / `OptimisticCoordinatorError` (about 550 references in
  30 files: autoid, ddl, domain, dxf, session, meta, store-driver-txn).
  - [x] R2a (2026-11-30) `tidb-terror::error_equal` / `error_not_equal` (Go
    `ErrorEqual`, terror.go:277: `Cause` both, identity, `RFCCode()` for two
    terrors, else `Error()` text) with Go `TestErrorEqual`. `errors.Cause` was
    already `root_cause` (the `source()` chain, Rust's one causer protocol);
    `tikv_client::Error::External` now exposes the hook error as its
    `source()`, as `Cause` unwraps `WithStack`. The carrier
    (`Box<dyn Error + Send + Sync>`; a newtype could not implement
    `std::error::Error`) lands with its first user in R2b.
  - Order after the step-2 census (bottom-up, so each layer hands Go values
    to the next): R2b-2 `ToTiDBErr` takes `tikv_client::Error` (client-go's
    `tikverr`) and `StorageDriverError` goes; R2b-3 `KvError` becomes a
    `TerrorError` of `ClassKV` as Go's kv errors are; R2b-4 `Commit(ctx)`
    returns the Go error; then R2c-R2e; `StorageError`'s text variants carry
    the error value instead of its text last (largest: 641 references).
  - [x] R2b-2 (2026-11-30) `to_tidb_err` is Go `ToTiDBErr` over any error
    (client-go's, found along client-rust's `error::chain`, Go's
    `errors.Is` / `errors.As` walk through native wrappers and transparent
    variants); `ConvertedDriverError::Passthrough` is Go's `return
    errors.Trace(err)`. `StorageDriverError` (a duplicate of `tikverr` with
    invented texts) is gone; `VisibilityError::into_client_error` hands its
    caller client-go's error; `extract_key_err` is Go `extractKeyErr` over
    client errors, returning Go's `error`. `ToTiDBErr` had a `SharedLockLost`
    arm Go's has not (it is `extractKeyErr`'s). The copr client path still
    converts only exhausted backoffs, as before.
  - [x] R2b step 1 (62cde5b2262): `TikvTransactionDriver` folded into
    `TikvTxn` (`kv_txn` = Go's embedded `*tikv.KVTxn`;
    `TikvTxn::new_tikv_txn` = Go `NewTiKVTxn`).
  - [ ] R2b One driver layer: `TikvTxn` + `TikvTransaction` collapse into Go's
    `tikvTxn`; `Commit(ctx) -> Result<(), Error>` = `extractKeyErr`
    (`extractKeyExistsErr` over `CacheTableInfo` / `GetTableInfo`) then
    `ToTiDBErr`. Old `commit()` stays as a thin adapter while callers move.
    `DuplicateKeyHint` path deleted.
  - [ ] R2c `@@tidb_last_txn_info` through Go's `kv.CommitHook` (client-go
    TxnInfo JSON) and `CommitTS()`: the receipt, `CommittedTxnInfo` and the
    `commit_mode` slot go. `CleanupFailed` goes (Go cleans up in the
    background and returns the original error); `Undetermined` is
    `terror.ErrResultUndetermined` from `ToTiDBErr` (error.go:204).
  - [ ] R2d Callers per crate (autoid, ddl, domain, dxf, session, meta) test
    errors as Go does; then delete the outcome types and the adapter.
  - [ ] R2e `Transaction` / `Storage` move to `tidb-kv` with Go's method set:
    writes through the MemBuffer's `Set` / `Delete`, `Commit(ctx)` takes no
    mutations.
  - Oracle for commit error text: real-TiDB captures (write conflict,
    duplicate entry, schema changed, undetermined); the replay compares no
    error text.
- [ ] R3 One `context.Context` (`tidb-go-context`): replaces
  `schemaver::Context`, serverstate `SleepContext`, `UnaryCallContext`,
  `CancelHandle`, `MppContext::check` polling; client `Cancellation` derives
  from it, so `Backoffer` sleeps end with the statement (Go `bo.Backoff`
  selects on `ctx.Done()`), retiring `mpp_backoff`'s external wait.
- [ ] R4 Tests on `tidb_session::testkit`, placed by Go test file.
- [ ] R5 Audits as gates: every Go `failpoint.Inject` in a ported package has
  a `tidb_failpoint` site; no `#[cfg(test)]` failpoint emulation.
- [ ] R6 client-rust: upstream the 7 locally patched files so the vendored
  copy round-trips without reverse patches.

## Surprises & Discoveries

- R2b step 2 recon: Go has one error interface; the Rust kv / txn path has
  eleven vocabularies (references / files): `StorageError` (tidb-kv, carries
  text in `Backend(String)` / `Retryable(String)`) 641/84, `KvError` 208/22
  (Go's kv errors are terrors, `ClassKV`; Rust's is its own struct, so
  `error_equal` does not see it as one), `TransactionCause` 130/24,
  `OptimisticCoordinatorError` 127/14, `StorageDriverError` (a stand-in for
  client-go's `tikverr`, duplicating `tikv_client::Error`) 123/15,
  `LockSqlError` 120/16, `PessimisticLockFailure` 72/9,
  `ConvertedDriverError` 47/10, `TikvTransactionError` 45/4,
  `DuplicateKeyHint` 23/6, `ExtractedKeyError` 6/1. Go `ToTiDBErr` exists
  (`to_tidb_driver_error`) but takes the `StorageDriverError` stand-in. A Go
  context port exists (`tidb-gocontext`), relevant to R3.
- R2b recon: a session's transaction is four layers where Go has two.
  `cluster_table_storage::SessionTransaction` (state behind a Mutex) ->
  `transaction/client.rs::TikvTxn` -> `driver/tikv_transaction.rs::
  TikvTransactionDriver` -> client `SyncTransaction` (Go: `LazyTxn` ->
  `tikvTxn{*tikv.KVTxn}`). `TikvTxn` and the driver layer share 8 method
  names (commit, rollback, finish_without_writes, mem_buffer, locked_keys,
  staged_value, staged_entries, set_commit_details) and `TikvTxn` makes 54
  `self.engine` calls. Go `KVTxn.GetSnapshot()` is emulated by beginning a
  second read-only transaction (`committed_snapshot_driver`) though `TikvTxn`
  already holds its `TikvSnapshot`. Target layout follows Go's flat
  `pkg/store/driver/txn`: `txn_driver.rs` (tikvTxn), `txn_error.rs`
  (error.go), `snapshot.rs`, `unionstore_driver.rs`.

- `RegionBackoffBudget` set `backoff_weight: 1`; Go's nil vars are
  `kv.DefaultVars` (weight 2), so every MPP / batch-cop budget was half of Go's.
- Go's batch-cop task builders take the caller's `bo`; the Rust builders made
  a fresh 5 s budget each, so a retried task got a separate budget instead of
  sharing the worker's 20 s one.
- A pipelined `BatchGet` reads the snapshot for remote-absent keys (client-go
  `BufferBatchGetter`); a client-rust source test contradicted that until
  d88390de139.

## Decision Log

- R1 keeps the externally driven wait (`prepare_backoff` / `finish_backoff`)
  because the statement's stop is polled (`MppContext::check`); R3 replaces it
  with the native `backoff().await` once the backoffer's cancellation is the
  statement's ctx.
- Order R2 before R3: R2 shrinks the signatures R3 must touch.

## Outcomes & Retrospective

(at completion)

## Context and Orientation

Go owners: `pkg/store/driver/backoff`, `pkg/store/driver/txn`,
`pkg/store/driver/error`, `pkg/kv`, client-go `txnkv/transaction`,
`config/retry`. Rust: `tidb-copr` (`cop_client`, `batch_coprocessor`,
`batch_cop_tasks`, `mpp_client`), `tidb-txnkv` (`transaction/state.rs`,
`kv_storage.rs`), `tidb-store-driver-txn`, `tidb-store-driver-error`.

## Validation and Acceptance

Each step: crate suites of every changed crate, a mutation-checked regression
test for any behavior change, then the scoped gate (tidb-server, tidb-session)
and the integration replay (baseline 11 divergences, 9 stale).
