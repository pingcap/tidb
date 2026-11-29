# client-rust's lock resolver in client-go's shape (refactor 4)

This ExecPlan is a living document. Keep `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` up to date as work proceeds.

Reference: `PLANS.md` at the repository root; this plan must be maintained according to it.

## Purpose / Big Picture

Every read, write and GC pass in Rust TiDB that meets a lock goes through the vendored client's lock resolver (`rust/third_party/tikv-client-rs/src/transaction/lock.rs`). Its main body, `resolve_locks_with_context_body`, is one ~500-line function that reorganised client-go's `LockResolver.resolveLocks` (`txnkv/txnlock/lock_resolver.go`) into hint vectors, per-call commit caches and read-cleanup schedulers. Divergences found by reading (2026-11-29):

- D1: it takes a fresh PD TSO per call (and again in `get_txn_status_from_lock`); client-go takes the oracle's cached `GetLowResolutionTimestamp` per lock, or `MaxUint64` for a TTL-0 lock, and decides async-commit expiry with `oracle.IsExpired`.
- D2: `lite` is decided once for the whole batch (every lock below `ResolveLockLiteThreshold`); client-go decides per lock (`lite || l.TxnSize < threshold`), in both `resolve` and `resolveLock`.
- D3: client-go's `resolve` closure returns `needBatchLiteResolve` and the loop batches lite keys per transaction (deduplicated) for `batchLiteResolveLocks` after the status pass, for reads and writes alike; the port keeps separate read and write cleanup maps with their own rules.
- D4: the classification after `resolve` (`!forRead && ttl != 0` -> wait; MinCommitTSPushed / rolled back / committed after the caller -> ignore; committed at or before -> access; else wait) is spread over per-kind arms that also schedule cleanup.

After this plan, `rust/third_party/tikv-client-rs/src/txnkv/txnlock/lock_resolver.rs` holds client-go's functions under their names (`resolveLocks` with its `resolve` closure, `getTxnStatusFromLock`, `resolveAsyncCommitLock`, `checkAllSecondaries`, `batchLiteResolveLocks`, `resolveRegionLocks`, `resolveLock`, `resolvePessimisticLock`, `txnExpireTime`), `resolve_locks_with_opts` calls the new `resolve_locks`, and the old body and its read-cleanup schedulers are deleted. Behaviour that is observable from TiDB: fewer PD TSO RPCs per lock met, client-go's lite/region resolve choice per lock.

## Progress

- [x] (2026-11-29) Inventory. client-go's resolver tests: `txnkv/txnlock/*_test.go` and `integration_tests/lock_test.go` + `async_commit_test.go` (41 functions, 39 are ported in client-rust under their names; `TestLock`/`TestLockWithTiKV` are suite runners). Source read from a shallow clone of tikv/client-go@2e737721f509 (Go master's pin) in the session scratchpad.
- [x] (2026-11-29) R4.1 (in `transaction/lock.rs`; the move to `txnkv/txnlock/` is R4.3): `resolve_locks_with_context_body` is client-go `resolveLocks` (its `resolve` closure, `txnExpireTime`, `batchLiteResolveTxn`, the classification) over `ResolveLocksCall`; `resolveAsyncCommitLock`, `resolveLock` and `batchLiteResolveLocks` in Go's shape over the existing request helpers; client-go `TxnStatus` (independent `ttl` / `commitTS` / `action` / `primaryLock`) replaces the `TransactionStatusKind` enum; `getTxnStatusFromLock` reads the oracle's low-resolution timestamp per lock (MaxUint64 for TTL 0) and `getTxnStatus` takes no further TSO; expiry is `oracle.IsExpired` / `UntilExpired` (`StoreOracle`, which with no oracle keeps the last PD timestamp as `pdOracle`'s `lastTS`); `BatchResolveLocks` reads `status.primaryLock` / `status.ttl`; Go's `tryResolveLock`, `resolveLock`, `resolveAsyncCommitLockReturn` failpoints.
- [x] (2026-11-29) R4.2: client-go's request helpers by name over one `send_req` (client-go `lr.store.SendReq`: leader-not-found, gRPC and region errors backed off, a region error the sender hands back costing BoRegionMiss and a relocation): `resolveLock`, `resolveRegionLocks` (a region error regroups only its own keys), `batchLiteResolveLocks` with `inplaceOrScheduleAsync`, `resolveAsyncResolveData`, `asyncResolveData.addKeys` / `checkSecondaries` / `checkAllSecondaries` (the running commit-ts checks, `nonAsyncCommitLock`), `resolvePessimisticLock` (locate, clean check and send in one loop). Gone: `resolve_lock_with_retry_inner`, `resolve_lite_locks_with_retry_for_read_cleanup`, `schedule_grouped_read_cleanup`, the read-cleanup schedulers, `SecondaryLocksStatus` and its merge.
- [x] (2026-11-29) R4.3 (move): `transaction/lock.rs` is `txnkv/txnlock/lock_resolver.rs` (client-go `lock_resolver.go`), `ExtractLockFromKeyErr` / `ExtractLocksFromKeyErr` and their tests are `txnkv/txnlock/lock.rs` (`lock.go`); `transaction` keeps its re-exports through `transaction::lock`.
- [x] (2026-11-29) R4.4: `TxnStatus` (client-go `lock_resolver.go`) and its tests live in `txnkv/txnlock/lock_resolver.rs`; `Lock` already did. client-go `GetTxnStatus` stays unported: Go TiDB never calls it.
- [x] (2026-11-29) Refactor 1: one idiom for Go's "hand a value to a goroutine, get it back when it ends": `tidb_goruntime::goroutine::GiveBack<T>` replaces apply's `GiveBack`, hash agg's `FetcherChild`, union's `PulledChild` and the probe stage's `FetcherSource`. `rust/scripts/go-lock-audit.py --check` (allowlist `go-lock-audit.allow`, 44 GO_PLAIN fields, 6 with a reason, the rest unreviewed) runs in the scoped gate: a new lock on a field Go holds plain fails it.
- [x] (2026-11-29) Refactor 2: `Tracker::consume` (and `buffered_consume`, `replace_bytes_used`) is `#[must_use] -> Result<(), KillStop>`: a positive consumption whose session root's killer holds a signal returns Go's panic as the typed stop (`KillStop`, moved from `tidb-variable` to `tidb-memory`, one mapping with `StatementMemory::check`), before the limit actions run; releases and tracker-tree moves never check. 73 call sites propagate it (`?`); 137 drop it explicitly (`let _ =`: no `Result` to return there, a worker loop, a callback) and keep the old timing, the next `memory.check()` / `Next` seeing the kill. Converting those is per-site work: each needs its error path. Converted since (2026-11-29): HashAgg (unparallel path, fetcher, partial worker) and StreamAgg open, sort's `sortPartition.add`, the index joins' task charge (replacing their separate check), Projection (serial, fetcher, workers) and IndexLookUp's pending handles; each where Go's panic is recovered into the executor's or worker's error. Left as drops on purpose: the distsql / coprocessor / cluster-peer response readers (their error types would flatten the typed 8175 the join probe and the session match on; the executors above them check the killer per `Next`), `chunk.List` (only parallel apply tracks one, and its loop checks per chunk), statistics collection, and the test helpers.
- [x] (2026-11-29) Refactor 5: `tidb_txnkv::OptionKey` already mirrors Go `kv` option constants one to one (44, Go's order and values); `SnapInterceptor` takes Go's name.
- Refactor 3 (deferred, decided 2026-11-29): Rust's `StmtContext` is `Arc<StmtContextData>` with about 60 interior-mutable fields where Go keeps plain fields owned by the session goroutine and locks only `mu *stmtCtxMu` and `affectedRows`. Matching it means executors stop holding a shared statement handle (an owner passed down by `&`/`&mut`), or `unsafe`, which is ruled out; register T28 keeps it. The one scalar still behind a lock (`last_insert_id`) is uncontended, so converting it alone buys nothing.
- [x] (2026-11-29) Real TiKV (fresh playgrounds): realtikv txntest + pipelineddmltest 72/72, pessimistictest 70/70.
- [ ] Each step: client-rust suite in the upstream clone, TiDB scoped gate + replay, push to both remotes, upstream to ngaut/client-rust with the round-trip check.

## Surprises & Discoveries

- client-go's `resolveAsyncCommitLock` sets `commitTS` and keeps the status's nonzero `ttl`: on a write the resolved lock then lands in the wait branch with `UntilExpired <= 0`. client-rust's `live_locks` (no client-go counterpart; its request plans back off while it is non-empty) therefore holds only locks asking for a positive wait, which is client-go's callers' `msBeforeExpired > 0`.
- Two behaviour gaps found while reshaping (R4.2): with one secondary missing, client-rust resolved only the primary, leaving the other regions' present async-commit locks for the next reader (client-go resolves `resolveData.keys` plus the primary); and a `region_not_found` / `key_not_in_region` answer to a resolver request failed the resolve instead of relocating (client-go's callers back off BoRegionMiss and regroup).
- The port of `TestBatchLiteResolveLocksByRegion` had dropped Go's duplicated locks; restored, it catches a resolver that sends a key twice.
- Under plain `cargo test` (one process) two client-rust tests not on the resolver path (`source_schema_filter_callback_and_memory_contracts`, `source_server_assertion_failure_rechecks_schema_before_returning`) failed once each with "tikv server timeout" in runs that took 176 s instead of 65 s; 64 stressed copies under 8 burners and the nextest suite pass. `TestPipelinedCommit` and both `source_direct_mem_buffer_flush_rotates_the_authoritative_generation` cases fail on pristine upstream under `cargo test`; under nextest only the latter two fail. Not attributed yet.

## Decision Log

- Decision: rewrite the body over the existing request helpers first (R4.1), then reshape the helpers (R4.2): each step keeps the 39 ported client-go integration tests as the oracle, and a regression points at one layer. Date: 2026-11-29.

## Outcomes & Retrospective

(2026-11-29) Every resolver function client-go's `lock_resolver.go` and `lock.go` define that Go TiDB reaches has one client-rust function under its name at its Go path. Two behaviour gaps closed on the way (present async-commit secondaries left behind when one was missing; region-not-found failing a resolve), and a live lock no longer costs PD TSO requests. Left: the `cargo test`-only timeouts in Surprises, unattributed.

## Context and Orientation

client-go: `txnkv/txnlock/lock_resolver.go` (1784 lines, 53 functions), `txnkv/txnsnapshot/client_helper.go` (`ResolveLocksWithOpts` sets `ForRead = true` and `Lite = resolveLite` for snapshots and the coprocessor). client-rust: `src/transaction/lock.rs` (`LockResolver::resolve_locks_with_opts`, `resolve_locks_with_context_inner/body`, `ResolveLocksContext` = client-go's `LockResolver` state: resolved cache, async resolve pool, oracle), `src/txnkv/txnlock.rs` (`LockHintsInRequest`, `ResolveLocksOptions`, `ResolveLockResult`), `src/oracle.rs` (`StoreOracle`, `Oracle::get_low_resolution_timestamp`, `is_expired`, `until_expired`).

## Plan of Work

R4.1 first: port `resolveLocks` line by line (the `resolve` closure becomes an inner async fn over a small state struct holding `cleanTxns`, `pessimisticCleanTxns`, `batchLiteResolveTxnList`, `canIgnore`, `canAccess`, `msBeforeTxnExpired`).

## Concrete Steps

In the upstream clone (`rust/third_party/.scratch/tikv-client-rs-src`, procedure in memory `update-client-rust-to-match-client-go`): `cargo test --lib` and the integration tests for the lock suite; in `rust/`: `cargo check -p tidb-store-driver-txn -p tidb-session --tests`, then the scoped gate and the corpus replay.

## Validation and Acceptance

The 39 ported client-go resolver tests and client-rust's own lock tests pass; a mutation of each ported decision (per-lock lite, low-resolution TS, the read classification) fails a test; TiDB's scoped gate and replay show no new divergence.
