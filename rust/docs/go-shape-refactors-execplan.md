# The transaction write path in Go's shape (register T31)

This ExecPlan is a living document. Keep `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` up to date as work proceeds.

Reference: `PLANS.md` at the repository root; this plan must be maintained according to it.

## Purpose / Big Picture

A row write in Go TiDB is `txn.Set(key, value)` on `tikvTxn` (`pkg/store/driver/txn/txn_driver.go`), which reaches client-go's MemDB (`internal/unionstore/memdb_art.go`, `artDBWithContext`): one `sync.RWMutex`, taken by writes and by snapshot getters on other goroutines, skipped by the owner's own reads. A statement's rollback is `LazyTxn.cleanupStmtBuf` (`pkg/session/txn.go`): `buf.Cleanup(stagingHandle)`, whose vlog revert keeps only persistent flags on a key the statement created (`art.RevertVAddr`, `KeyFlags.AndPersistent`).

Rust (2026-11-29): each staged write locks `MutationBuffer.state` (`rust/crates/tidb-store-driver-txn/src/cluster_storage.rs`), then calls the bound `NativeMemBufferAccess` closure, which locks `SessionTransactionState` (the whole client-rust `Transaction`) to reach its MemDB. `BufferState` also holds a pre-activation local MemDB (an optimistic statement can stage before the store transaction opens; `take_native_buffer` hands it over at commit) and `changes`, a list of PresumeKNE marks the statement added, deleted on statement rollback. Neither exists in Go. Each snapshot read locks `ClusterTableStorage.snapshot: Arc<Mutex<dyn ClusterSnapshot>>`, where Go reads through `KVSnapshot` (internal `mu` for its options only).

After this plan: a staged write takes the MemDB's lock and nothing else; the SQL side reaches the MemDB through the transaction as Go's `GetMemBuffer` does; statement rollback is MemDB cleanup alone.

## Progress

- [x] (2026-11-29) S1 (client-rust): `MemDb`'s API is `&self`. Its ART lock (`Art` = `Arc<RwLock<ArtTree>>`, already there) is client-go `artDBWithContext`'s RWMutex, and the pipelined state sits behind `OnceLock<Mutex<_>>`, client-go `PipelinedMemDB`'s mutex: an ordinary MemDB pays one atomic load to find it absent. A flush rotation swaps the tree under the ART lock (`Art::take_generation`). `Buffer` holds `Arc<MemDb>` (client-go's `*MemDB`), and `Transaction::get_mem_buffer` returns it. TiDB's access closure now hands out `&MemDb`. The pre-activation hand-over that replaced the native MemDB through it is now an `adopt` callback the binder runs against the transaction (`adopt_pending_writes`, `replace_mem_buffer`, both deleted by S2). The write path still locks `SessionTransactionState`: S2 makes TiDB's buffer hold the transaction's `Arc<MemDb>`, which drops that lock.
- [x] (2026-11-29) S2a: `MutationBuffer` binds the transaction's MemDB itself (`Weak<MemDb>`, `NativeMemDb`) instead of a closure that locks `SessionTransactionState`. The transaction's end drops the MemDB, and that is how the buffer learns its transaction finished. A staged write then takes `MutationBuffer.state` and the ART lock.
- [x] (2026-11-29) S2b: statement rollback is MemDB cleanup alone, as `LazyTxn.cleanupStmtBuf`. `BufferState.changes` (the PresumeKNE marks a statement added, deleted on rollback) exists because Rust marks presume with a flag-only update before the write (`TableStorage::mark_presume_key_not_exists`), which no vlog revert undoes. Go attaches `SetPresumeKeyNotExists` / `SetNeedConstraintCheckInPrewrite` to the write (`addRecord`'s `WriteMemBufferEncoded(..., flags...)`, `index.create`'s `SetWithFlags`), and `art.RevertVAddr` keeps only persistent flags on a key the statement created. Steps: `TableStorage::set_with_flags` replaces `mark_presume_key_not_exists` + `set_with_constraint_check`'s flag; `changes` goes; `presume_not_exists_since` (the lock path's explicit existence set) becomes client-go `LockKeys`' per-key `NeedCheckExists` flag read; `preserve_statement_presumptions` becomes `flushStmtBuf`'s `FindKeysInStage` + `SetPreviousPresumeKeyNotExists`.
- [x] (2026-11-29) S2d: the lock path reads the MemDB's flags as client-go `LockKeys` does (`NeedCheckExists`, set with `SetPresumeKeyNotExists`), instead of TiDB passing a presume set that `acquire` re-applies as flags. The restricted-SQL mutation path (`run_pessimistic_statement`'s `build` -> lock -> stage) locks before staging. Go executes the statement into the MemDB, then `handlePessimisticDML` locks `KeysNeedToLock` from the stage, and cleans the stage up on a retry.
- [x] (2026-11-30) S2c: activation before the first write (Go `LazyTxn.Txn(true)`; `kv.RunInNewTxn` for internal writers). `ClusterWriteTxn` begins its store transaction, binds the buffer and commits through it; `ClusterTransactions::commit` (publishing an unbound buffer at a read ts), `commit_staged_buffer`, `take_native_buffer`, `adopt_pending_writes`, `set_pending_size_limits` and `replace_mem_buffer` are deleted. Binding is `init_stmt_buf`: it refuses pre-activation writes and carries a pending statement's staging handles. The DDL step session's transaction (`StepTransaction`) binds its buffer to the step transaction's MemDB, as Go's `w.sess.Txn()` is the step's; the step session ends before the step transaction does (`end_step_session`); a step discarding its writes restores to the step's checkpoint (`DdlStepWorker.step_start`) instead of resetting the buffer away from its transaction. A footprint hook installed while the transaction is pending lands on the transaction's MemDB at activation (Go `Txn(true)` -> `SetMemoryFootprintChangeHook`).
- [x] (2026-11-30) S2e: `MutationBuffer.state` holds only the binding (pending MemDB, bound `Weak<MemDb>`, pending footprint hook); it is an `ArcSwap<BufferState>` swapped whole on bind, reset and a finished transaction's detach, so a staged write takes the ART lock alone.
- [ ] S3: snapshot reads without the `ClusterSnapshot` mutex (Go `KVSnapshot`: `&self` reads, a lock on its options only). Moved to register row T32 (2026-11-30): it needs client-go `txnsnapshot.KVSnapshot` ported as the transaction's shared snapshot (client-rust keeps snapshot settings, cache and reads in `&mut Transaction`), a whole-package port of its own; T31 (the write path) closed with S2e.
- [ ] Each step: client-rust suite in the upstream clone, TiDB scoped gate + replay, push to both remotes, upstream to ngaut/client-rust with the round-trip check.

## Surprises & Discoveries

- `source_direct_mem_buffer_flush_rotates_the_authoritative_generation` (both cases) panics "Checkpoint is not supported for PipelinedMemDB" on pristine upstream too: the test takes a checkpoint of a pipelined MemDB. Not caused by S1.

- The mutation-plan path (`stage_mutations`, restricted SQL) builds its writes without the staged buffer, so the presumption is decided at staging: only a key the buffer misses (Go `index.create`'s `GetLocal` miss) gets `SetPresumeKeyNotExists`; a staged value or tombstone does not. The table layer decides it before the write, as Go does.

- S2c: the DDL step session shared the step's buffer handle, and its BEGIN (`new_txn` -> rollback -> `reset`) detached the step transaction's MemDB; its later statements staged into the pending MemDB. Before S2c the commit adopted those writes, which hid it.

## Decision Log

- Decision: three steps, each landing alone, MemDB lock first: it is client-rust's own shape and removes the session-state lock from every write without touching activation. Date: 2026-11-29.

## Outcomes & Retrospective

(not started)

## Context and Orientation

Go: `pkg/store/driver/txn/txn_driver.go` (`tikvTxn`), `pkg/store/driver/txn/unionstore_driver.go` (`memBuffer`), `pkg/session/txn.go` (`LazyTxn`: `initStmtBuf`, `flushStmtBuf`, `cleanupStmtBuf`). client-go (`~/go/pkg/mod/github.com/tikv/client-go/v2@v2.0.8-0.20261118060352-2e737721f509`): `internal/unionstore/memdb_art.go`, `art/art.go` (`Cleanup`, `RevertVAddr`), `membuffer_snapshot.go`. Rust: `tidb-store-driver-txn/src/cluster_storage.rs` (`MutationBuffer`, `NativeMemBuffer`), `cluster_table_storage.rs` (`SessionTransaction::bind_mutation_buffer`, the publication fallback), `tidb-session/src/lazy_transaction.rs` (`activate_in`), client-rust `src/transaction/buffer.rs` (`Buffer.memdb`), `transaction.rs` (45 `mem_buffer()` sites).

## Validation and Acceptance

Per step: `cargo nextest` of `tidb-store-driver-txn`, `tidb-session`, `tidb-domain-core`; the client-rust suite; the scoped gate and corpus replay; realtikv txntest / pessimistictest / pipelineddmltest on a fresh playground for S1 and S2.
