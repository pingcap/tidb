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
- [ ] S1.3: `Transaction` holds `Arc<KvSnapshot>` (client-go `KVTxn.snapshot`): its snapshot fields (snapshot_timestamp, replica read config/adjuster, sample_step, key_only, scan_batch_size, runtime stats, variables, not_fill_cache, isolation_level, task_id, resource group tag/tagger, read timeout, validators, read_replica_scope, read_lock_context, enable_async_batch_get) move into it and the snapshot setters delegate; Buffer's snapshot cache goes (the snapshot's cache holds `ValueEntry`, commit ts included, as Go's `cached map[string]kv.ValueEntry`); the snapshot half of `get` / `batch_get` / `get_with_options` / `scan` reads through it, the union (MemDB first, pipelined tiers) stays in `Transaction`. `Transaction::get_snapshot()` returns the `Arc`. TiDB needs only `get`, `batch_get` and `scan` from it.
- [ ] S2 (TiDB driver): `TikvTxn`'s snapshot reads (`snapshot_get_at`, `snapshot_batch_get_at`, `snapshot_scan_at`, `prepare_read`) go through the `Arc<KvSnapshot>` with `&self`, as `tikvSnapshot` does.
- [ ] S3 (TiDB seam): `ClusterSnapshot` reads and setters take `&self`; `ClusterTableStorage.snapshot` is `Arc<dyn ClusterSnapshot>`; the 19 implementors keep any state they mutate under their own lock or atomics, as Go's do. `SwappableSnapshot`'s bind/unbind is the session's statement-scope boundary.
- [ ] Each step: client-rust suite in the upstream clone, TiDB scoped gate + replay, push to both remotes, upstream to ngaut/client-rust with the round-trip check.

## Surprises & Discoveries

- `source_direct_mem_buffer_flush_rotates_the_authoritative_generation` (both cases) fails on pristine client-rust upstream: the test checkpoints a pipelined MemDB.

## Decision Log

- Decision: client-rust first (S1), whole `txnsnapshot` package as the unit, then the TiDB driver, then the seam; each lands alone. Date: 2026-11-30.

## Outcomes & Retrospective

(not started)

## Context and Orientation

client-go (`~/go/pkg/mod/github.com/tikv/client-go/v2@v2.0.8-0.20261118060352-2e737721f509`): `txnkv/txnsnapshot/snapshot.go` (`KVSnapshot`, `Get`, `BatchGet`, `batchGetSingleRegion`, `SetX` setters under `mu`), `scan.go` (`Scanner`), `client_helper.go`, `txnkv/transaction/txn.go` (`KVTxn.snapshot`, `GetSnapshot`). Go TiDB: `pkg/store/driver/txn/snapshot.go` (`tikvSnapshot`). Rust: client-rust `src/transaction/kv_snapshot.rs`, `snapshot.rs` (`Snapshot` wrapper over a read-only `Transaction`), `transaction.rs` (snapshot fields and reads near `set_snapshot_timestamp` .. `scan_keys_reverse_in_statement`, `PointGet`), `buffer.rs` (`get_or_else_with_cache`, the snapshot cache); TiDB `tidb-store-driver-txn/src/transaction/client.rs` (`TikvTxn`), `cluster_table_storage.rs`, `cluster_storage.rs` (`ClusterTableStorage`, `SwappableSnapshot`, `CacheTableSnapshot`, `CommittedOnlySnapshot`), `tidb-kv/src/cluster_storage.rs` (the trait).

## Validation and Acceptance

Per step: the client-rust suite (upstream clone); `cargo nextest` of `tidb-store-driver-txn`, `tidb-session`, `tidb-executor`, `tidb-domain-core`, `tidb-temptable`; the scoped gate and corpus replay. Acceptance for S3: no `Mutex<dyn ClusterSnapshot>` remains, and a test with two readers of one statement snapshot shows their RPCs overlap.
