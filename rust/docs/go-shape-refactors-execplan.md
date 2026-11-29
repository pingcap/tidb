# Snapshot reads through a shared KVSnapshot (register T32)

This ExecPlan is a living document. Keep `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` up to date as work proceeds.

Reference: `PLANS.md` at the repository root; this plan must be maintained according to it.

## Purpose / Big Picture

Go TiDB reads a transaction's snapshot through `txn.GetSnapshot()`, a `*txnsnapshot.KVSnapshot` (client-go `txnkv/txnsnapshot/snapshot.go`) that every reader of the statement shares: executor workers call `Get`, `BatchGet` and `Iter` on it concurrently. Its reads are pointer-receiver methods; they copy their options under `KVSnapshot.mu` (`sync.RWMutex`: `cached`, `hitCnt`, `stats`, `replicaRead`, `taskID`, `resourceGroupTag`, `interceptor`, ...) and run the RPC without any lock. TiDB's driver wraps it as `tikvSnapshot` (`pkg/store/driver/txn/snapshot.go`).

Rust (2026-11-30): each read locks `ClusterTableStorage.snapshot: Arc<Mutex<dyn ClusterSnapshot>>` (`rust/crates/tidb-store-driver-txn/src/cluster_storage.rs`) for the whole RPC, because the `ClusterSnapshot` trait (`rust/crates/tidb-kv/src/cluster_storage.rs`) takes `&mut self` for reads. The real implementor (`StatementSnapshot`, `SessionSnapshot` in `cluster_table_storage.rs`) reads through `TikvTxn::snapshot_get_at` (`transaction/client.rs`), which runs client-rust `Transaction::get` / `batch_get_with_options` / `scan` (`rust/third_party/tikv-client-rs/src/transaction/transaction.rs`), all `&mut self`: the snapshot's settings and its read cache live as plain fields of the client-rust `Transaction`. Client-rust's `KvSnapshot` (`kv_snapshot.rs`) is a Go-shaped `KVSnapshot` (cache under a `Mutex`), but for point reads only.

After this plan: a statement's readers share one snapshot and read through `&self`; the only lock a read takes is the snapshot's own options/cache lock, held briefly as Go holds `mu`.

## Progress

- [x] (2026-11-30) S1.1: `KvSnapshot`'s settable options and read cache under one `RwLock` (Go `mu`), `&self` setters (501e51ab2cc).
- [x] (2026-11-30) S1.2: `KvSnapshot::batch_get` (cache hits counted, `UpdateSnapshotCache` eviction), `get` counts hits, `set_snapshot_timestamp`, `snap_cache_hit_count` / `snap_cache_size` (6fc4f28bef9); `BatchGet` request value shared with `Transaction::batch_get`, as `PointGet` is for get.
- [x] (2026-11-30) S1.2b: `KvSnapshot::scan` over a `SnapshotScan` request value shared with `Transaction::scan_inner`; client-rust suite 1825 passed (2 known upstream failures).
- [x] (2026-11-30) S1.3: `Transaction` holds `Arc<KvSnapshot>` (client-go `KVTxn.snapshot`); its snapshot fields moved into it and the setters delegate; Buffer's snapshot cache is gone, the snapshot's cache holds `ValueEntry` (commit ts included) (a8edb7a9bb3, 435bacf9dc5, 8ae314e53d4).
- [x] (2026-11-30) S1.4: one snapshot cache, the `KvSnapshot`'s; transaction reads are its union with the MemDB (31ad2481d4f).
- [x] (2026-11-30) S1.5/S1.6: `Transaction` reads take `&self`; `UnionStore` (client-go `KVUnionStore`) is the shared read view, `get_union_store()` / `SyncUnionStore` (8e0ab14e9c3, d1c73143308).
- [x] (2026-11-30) S2 (TiDB driver): `TikvTxn` reads through the union store with `&self` (c34d6732cc9); `TikvSnapshot` (Go `tikvSnapshot`) is the clonable read half every reader shares (044e79027f3).
- [x] (2026-11-30) S3 (TiDB seam): `ClusterSnapshot: Send + Sync` with `&self` reads and setters; `ClusterTableStorage.snapshot` is `Arc<dyn ClusterSnapshot>`; `SwappableSnapshot` binds under a `RwLock` held only to clone the bound `Arc`; `StatementSnapshot` / `SessionSnapshot` / `MaxTsSnapshot` keep their settings under their own short locks or atomics. `readers_of_one_statement_snapshot_overlap` is the acceptance test.
- [ ] Each step: client-rust suite in the upstream clone, TiDB scoped gate + replay, push to both remotes, upstream to ngaut/client-rust with the round-trip check.

## Surprises & Discoveries

- `source_direct_mem_buffer_flush_rotates_the_authoritative_generation` (both cases) fails on pristine client-rust upstream: the test checkpoints a pipelined MemDB.
- Committed-only reads (`SessionSnapshot::committed_reader`) still open a read-only transaction per read, as before; they now do it outside any shared lock.
- Moving traced reads onto the union store dropped the client spans until `SyncUnionStore::block_on` ran the read under the caller's span (`with_span_ctx`).

## Decision Log

- Decision: client-rust first (S1), whole `txnsnapshot` package as the unit, then the TiDB driver, then the seam; each lands alone. Date: 2026-11-30.

## Outcomes & Retrospective

(not started)

## Context and Orientation

client-go (`~/go/pkg/mod/github.com/tikv/client-go/v2@v2.0.8-0.20261118060352-2e737721f509`): `txnkv/txnsnapshot/snapshot.go` (`KVSnapshot`, `Get`, `BatchGet`, `batchGetSingleRegion`, `SetX` setters under `mu`), `scan.go` (`Scanner`), `client_helper.go`, `txnkv/transaction/txn.go` (`KVTxn.snapshot`, `GetSnapshot`). Go TiDB: `pkg/store/driver/txn/snapshot.go` (`tikvSnapshot`). Rust: client-rust `src/transaction/kv_snapshot.rs`, `snapshot.rs` (`Snapshot` wrapper over a read-only `Transaction`), `transaction.rs` (snapshot fields and reads near `set_snapshot_timestamp` .. `scan_keys_reverse_in_statement`, `PointGet`), `buffer.rs` (`get_or_else_with_cache`, the snapshot cache); TiDB `tidb-store-driver-txn/src/transaction/client.rs` (`TikvTxn`), `cluster_table_storage.rs`, `cluster_storage.rs` (`ClusterTableStorage`, `SwappableSnapshot`, `CacheTableSnapshot`, `CommittedOnlySnapshot`), `tidb-kv/src/cluster_storage.rs` (the trait).

## Validation and Acceptance

Per step: the client-rust suite (upstream clone); `cargo nextest` of `tidb-store-driver-txn`, `tidb-session`, `tidb-executor`, `tidb-domain-core`, `tidb-temptable`; the scoped gate and corpus replay. Acceptance for S3: no `Mutex<dyn ClusterSnapshot>` remains, and a test with two readers of one statement snapshot shows their RPCs overlap.
