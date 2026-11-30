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
- [ ] R2 Commit returns Go's `error`. `kv.Transaction.Commit(ctx) error`
  replaces `OptimisticCommitOutcome` / `TransactionCause` /
  `OptimisticCoordinatorError` (about 550 references in 30 files: autoid, ddl,
  domain, dxf, session, meta, store-driver-txn). Driver boundary is Go
  `derr.ToTiDBErr`; callers test errors as Go does (`kv.ErrWriteConflict`,
  `IsErrNotFound`, terror `Equal`). Undetermined stays Go's
  `terror.ErrResultUndetermined`.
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
