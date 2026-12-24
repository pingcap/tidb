# Proposal: SELECT ... FOR UPDATE SKIP LOCKED

- Author(s): [takaidohigasi](https://github.com/takaidohigasi)
- Discussion PR: https://github.com/pingcap/tidb/pull/69783
- Tracking Issue: https://github.com/pingcap/tidb/issues/18207

## Table of Contents

* [Introduction](#introduction)
* [Motivation or Background](#motivation-or-background)
* [Detailed Design](#detailed-design)
    * [Semantics](#semantics)
    * [Protocol](#protocol)
    * [TiKV](#tikv)
    * [Transaction Client (client-go)](#transaction-client-client-go)
    * [TiDB](#tidb)
    * [Observability](#observability)
    * [Compatibility and Rollout](#compatibility-and-rollout)
* [Test Design](#test-design)
* [Impacts & Risks](#impacts--risks)
* [Investigation & Alternatives](#investigation--alternatives)
* [Unresolved Questions](#unresolved-questions)

## Introduction

This document proposes an implementation of MySQL 8.0's `SELECT ... FOR UPDATE SKIP
LOCKED` for TiDB: a locking read that never waits to acquire a row lock and silently
removes rows locked by other transactions from the result set.

The read that finds the candidate rows is unchanged. It ignores pessimistic locks,
but like any read it can wait for a transaction that is committing (prewrite locks)
to finish before it sees the row.

It supersedes the unmerged 2022 proposal (#32625), which predates the modern
pessimistic lock protocol (`wake_up_mode`, per-key `PessimisticLockKeyResult`,
resumable lock requests).

## Motivation or Background

Since MySQL 8.0.1, `SELECT ... FOR UPDATE [NOWAIT | SKIP LOCKED]` is supported
([WL#8919](https://dev.mysql.com/worklog/task/?id=8919)). `NOWAIT` fails the statement
with `ER_LOCK_NOWAIT` (3572) on the first conflicting row; `SKIP LOCKED` skips
conflicting rows without error. The canonical use case is queue-like tables and hot-row
sharding: multiple workers `SELECT ... FOR UPDATE SKIP LOCKED LIMIT n` and each obtains
disjoint unlocked rows.

TiDB supports `NOWAIT` and `WAIT n`, but `SKIP LOCKED` is parsed and then **silently
degrades to a plain non-locking read** (#69720), and on nonclustered-PK tables it can
even fail planning with a `_tidb_rowid` column resolution error (#61621, #67715). MySQL
documents SKIP LOCKED as returning "an inconsistent view of the data", making it
"not suitable for general transactional work", but appropriate for queue-like access —
which is exactly the workload TiDB users request it for (#18207 is `feature/accepted`).

## Detailed Design

### Semantics

1. A key is **skipped** if, at lock-acquisition time in TiKV, it holds a lock owned by
   another transaction (exclusive or, for an exclusive request, shared) — the
   `KeyIsLocked` condition. No lock is written for a skipped key, the key never enters
   the lock waiting queue, and no deadlock-detection entry is created.
2. A **write conflict on an unlocked key** (`latest commit_ts > for_update_ts`) is NOT
   a lock and is NOT skipped: it still fails the request with `WriteConflict`, and
   TiDB's existing pessimistic statement retry re-executes the statement at a newer
   `for_update_ts`, recomputing the skip set. The result of SKIP LOCKED is documented
   by MySQL as nondeterministic, so recomputation on retry is acceptable.
3. Keys already locked by the same transaction are never skipped.
4. Rows whose keys were skipped are removed from the statement's result set. Snapshot
   reads in the same transaction still see those rows (same as MySQL InnoDB).
5. `SELECT ... FOR SHARE SKIP LOCKED` is out of scope for v1 and follows the existing
   `FOR SHARE` handling. Without `tidb_enable_shared_lock_promotion`, `FOR SHARE`
   takes no locks: it returns an error by default (`tidb_enable_noop_functions=OFF`)
   and is a noop with `WARN` (plus a warning) or `ON`; `SKIP LOCKED` does not change
   that. With `tidb_enable_shared_lock_promotion`, `FOR SHARE` runs as `FOR UPDATE`
   and would need the skip-locked path, so `FOR SHARE SKIP LOCKED` returns
   `ErrNotSupportedYet`. `SELECT ... FOR SHARE` takes no shared locks in either case.
6. Fair (aggressive) locking is disabled for skip-locked statements: its
   `WakeUpModeForceLock` path forces locking through write conflicts, which is
   incompatible with (2), and it is a hot-single-row optimization while SKIP LOCKED
   targets the opposite access pattern.
7. Skip-locked needs a pessimistic transaction. In an optimistic transaction
   `LockKeys` sends no pessimistic lock request, so nothing could be skipped and
   concurrent workers would read the same rows; the statement returns
   `ErrNotSupportedYet` instead.
8. An autocommit statement outside a transaction takes no locks, as with plain
   `FOR UPDATE` in TiDB: it returns all matching rows and skips nothing.

Known v1 divergences from MySQL (documented, to be narrowed later):

- Multi-table `FOR UPDATE SKIP LOCKED` (joins) returns `ErrNotSupportedYet` in v1.
- `LIMIT n` composes with skip-locked the way MySQL's scan-until-limit does: the
  planner keeps the Limit above the lock operator for skip-locked plans (for other
  lock types `LogicalLock.PushDownTopN` keeps pushing it below, which is correct
  because those never drop rows at the lock), and the executor locks candidate rows
  incrementally, replacing skipped rows with later candidates until the limit is
  filled. If the required ordering cannot be provided by the child (no usable index),
  the fallback is a TopN above the lock, which locks all matching rows before sorting
  — analogous to MySQL locking all rows examined by a filesort.
- An autocommit `FOR UPDATE SKIP LOCKED` outside a transaction skips nothing
  (Semantics 8); MySQL takes the locks for the duration of the statement and skips
  rows locked by others.
- MySQL skips on gap/next-key lock conflicts; TiDB's pessimistic model has no gap
  locks, so only record locks are considered.

### Protocol

kvproto changes (`proto/kvrpcpb.proto`):

```protobuf
message PessimisticLockRequest {
  // ...
  PessimisticLockWakeUpMode wake_up_mode = 14;
  // If set to true, keys locked by other transactions are skipped instead of waited
  // for or reported as errors. Only allowed with WakeUpModeNormal; incompatible with
  // allow_lock_with_conflict. The response carries per-key results in `results`.
  bool skip_locked = 15;
}

enum PessimisticLockKeyResultType {
  LockResultNormal = 0;
  LockResultLockedWithConflict = 1;
  LockResultFailed = 2;
  // The key was locked by another transaction and was skipped. Only used when
  // skip_locked is set.
  LockResultSkipped = 3;
}

message PessimisticLockKeyResult {
  // ...
  // The lock that made the key skipped. Only set for LockResultSkipped.
  LockInfo skipped_lock = 12;
}
```

Contract: when `skip_locked = true`, `wake_up_mode` must be `WakeUpModeNormal`, and the
response carries exactly one `PessimisticLockKeyResult` per mutation (in request order)
in `results`; the legacy `values`/`not_founds` fields stay empty. `skip_locked`
together with `allow_lock_with_conflict`/`WakeUpModeForceLock` is rejected. Unlike
`WakeUpModeForceLock`, multi-key batches are allowed: since skipped keys neither wait
nor abandon the request, each key's disposition is independent (the same key-by-key
model as `AcquirePessimisticLockResumed`).

A `LockResultSkipped` result carries the conflicting lock in `skipped_lock` (the
`LockInfo` that the `KeyIsLocked` error would have carried). The client needs it to
tell a live lock from an abandoned one: a lock whose TTL has expired is not removed
by TiKV, it only becomes resolvable, and today the transactions that resolve it are
the ones blocked on it. Without the lock info, a table read only by skip-locked
statements would keep skipping a row whose owner is gone until GC resolves the lock
(at least `tidb_gc_life_time`, 10 minutes by default).

Two contract details implementations must uphold:

- **Request-order mapping**: `results[i]` corresponds to `mutations[i]` of the request,
  so implementations must not reorder mutations while processing skip-locked requests
  (TiKV processes keys in request order; the unistore mockstore disables its
  `sortMutations` optimization in skip-locked mode). Multi-key requests with unsorted
  keys and mixed skipped/acquired dispositions are covered by tests.
- **Errors dominate partial results**: if a non-skip error (e.g. `WriteConflict`,
  `AlreadyExist`) is hit for any key, the whole request fails: the response carries
  `errors`, no lock of this request is written, and the `results` field must be left
  empty and ignored by the client. client-go processes `errors` before looking at
  `results`, and validates `len(results) == len(mutations)` otherwise.

### TiKV

In `AcquirePessimisticLock::process_write`:

- On `Err(KeyIsLocked)` for a key: push `PessimisticLockKeyResult::Skipped` with the
  lock info of the error and **continue** the loop — do not clear previously succeeded keys, do not push the lock
  into `encountered_locks`, do not break. Locks already acquired in the same request
  stay acquired.
- On `Err(NotInShrinkMode)` (exclusive request meets shared locks): push `Skipped` and
  continue **without** converting the shared locks to shrink-only — a skip-locked
  reader must not mutate other transactions' lock state.
- All other errors (e.g. `WriteConflict`) fail the request unchanged.
- Because nothing enters `encountered_locks`, the scheduler's lock-waiting paths
  (`on_wait_for_lock`, waiter manager, deadlock detector) are never involved, and the
  resumable command needs no changes.

`PessimisticLockKeyResult` gains a `Skipped` variant, mapped to `LockResultSkipped` in
`into_pb`. The gRPC layer routes skip-locked responses through the per-key `results`
field (as `WakeUpModeForceLock` does today).

### Transaction Client (client-go)

- `kv.LockCtx` gains `SkipLocked bool`; `kv.ReturnedValue` gains `SkipLocked bool`.
  Skipped keys are reported through `LockCtx.Values` (the same surface
  `LockOnlyIfExists` uses to report not-locked keys), plus an `IterateSkippedKeys`
  helper. `IterateValuesNotLocked` excludes entries marked
  `ReturnedValue.SkipLocked`, so consumers of not-locked values (e.g. TiDB's
  PointGet/BatchPointGet pessimistic lock cache) never observe skipped keys as
  readable values.
- The pessimistic lock action sets the request field and consumes the per-key
  `Results` with a dedicated response handler. Key errors are terminal (the request
  is not retried after resolving or waiting); a legacy-shaped response (no
  `results`) is converted into a hard "TiKV does not support skip locked" error —
  the backstop against old TiKV versions that ignore the unknown field.
- **Abandoned locks**: for each skipped key, the client checks the TTL of
  `skipped_lock`. If it has expired, the client hands the lock to the lock resolver
  in the background — the path a blocked locker uses: check the status of the lock's
  transaction and roll it back if it is no longer alive. The statement does not wait
  for the result, so the key stays skipped in this statement and is lockable by a
  later one. Live locks are never touched. This matters when the lock owner cannot
  roll back by itself (a TiDB instance that crashed or lost its connection to TiKV);
  a client that only disconnects from TiDB has its transaction rolled back by TiDB.
- Accounting: skipped keys are not flagged as locked in the memory buffer and are not
  counted into `lockedCnt` (mirrors `LockOnlyIfExists`).
- **Primary key safety**: secondary pessimistic locks refer to the primary for
  transaction status, so a skipped primary with locked secondaries would let other
  transactions resolve those locks as rolled back. When the primary is tentatively
  selected among the keys of the current call, the client locks candidate primaries
  one by one (skip-locked, single-key requests) until one is acquired, then locks the
  remaining keys in one batch; if all keys are skipped, the primary selection is
  reverted and nothing is locked. The TTL keepalive is only started when the primary
  key was actually locked.
- New public API `KVTxn.PessimisticRollbackKeys(ctx, keys)`: statement-scope rollback
  of locks on specific keys (async, like the internal failure cleanup), reverting
  membuffer lock flags and `lockedCnt`. Needed by TiDB's unique-index executors: if
  the index key is locked but the row key is then skipped, the index lock must be
  released, otherwise concurrent skip-locked consumers of other rows would be blocked
  by a stale index-key lock. Callers must pass only keys that the current statement
  newly locked: a key the transaction locked in an earlier statement is still relied
  on (for example by a later `UPDATE` of a row read by an earlier `FOR UPDATE`), and
  releasing it would allow a lost update. `LockKeys` already reports such keys
  (`ReturnedValue.AlreadyLocked`), so the caller can exclude them.
- **The async rollback must not hit a later lock on the same key.** TiKV's
  pessimistic rollback removes a lock of the transaction whose `for_update_ts` is
  not larger than the one in the rollback request. Under RR a point get reuses the
  previous `for_update_ts`, so a later statement can lock the same key again with
  the same `for_update_ts` while the rollback RPC is still in flight; the late
  rollback would then remove a lock that the transaction believes it holds. After a
  statement that called `PessimisticRollbackKeys`, TiDB therefore fetches a new
  `for_update_ts` for the next statement — the guard that already exists after a
  `NOWAIT` lock error, which does not apply here because the skip-locked statement
  succeeds. Any later lock then carries a larger `for_update_ts` than the rollback
  request and is left alone.
- **The primary is never released while other locks refer to it.** A unique-index
  read as the first locking statement makes the index key the primary (index keys
  sort before row keys). If the row key is then skipped, releasing the index key
  would leave the other locks of the transaction pointing at a primary that holds
  no lock: the TTL keepalive only extends the primary, so once the TTL of a
  secondary lock expires, another transaction that meets it finds no primary and
  rolls the lock back while its owner is still running. `PessimisticRollbackKeys`
  therefore treats the primary key specially:
    - if the primary is the only lock of the transaction, it is rolled back, the
      primary selection is reverted and the TTL keepalive is stopped — the same end
      state as "all keys skipped";
    - otherwise the primary lock is kept until the transaction ends. This is a
      safety net only. A kept index key of a skipped row is not acceptable as the
      normal path: the transaction that holds the row lock may need that index key
      (for example to update the unique column) and would wait for the skip-locked
      transaction to end, although that transaction skipped the row.
- **The primary is settled on a row whose keys are all locked**, so the safety net
  above is not reached by TiDB's executors. The case arises when the keys of
  several rows are locked in one call before the transaction has a primary: the
  first index key becomes the primary and the other keys of the call refer to it
  before the row key of the same row is known to be skipped. While the transaction
  has no primary, the caller therefore locks one row at a
  time, the index key and the row key of that row in one call. If one of the two
  is skipped, the other is rolled back; it is the only lock of the transaction, so
  the primary selection is reverted and the next row is tried. Once a row is
  locked completely, the primary is one of its keys, and the remaining rows are
  locked in one batch; a partner key rolled back from then on is never the
  primary. The cost is the same as for the candidate search above: `k` skipped
  rows before the first locked one cost about `2k` sequential RPCs. Statements of
  a transaction that already has a primary are not affected.
- New read-only accessor on `KVTxn` that tells whether the transaction has
  selected a primary, for the rule above. The state lives in the committer and is
  only reachable through the test probes today. The caller cannot track it by
  itself: the primary is also selected by other statements and reverted inside
  client-go, and `IsReadOnly` reflects the memory buffer, which a reverted
  primary selection does not reset.

### TiDB

Planner:

- Add the SkipLocked lock types to `ast.IsReadOnly`, and
  `SelectLockForUpdateSkipLocked` to `isSelectForUpdateLockType` /
  `IsSupportedSelectLockType` and `isForUpdateReadSelectLock`, so the statement is
  planned as a locking for-update read.
- `getLockWaitTime` treats SkipLocked as `lock = true` (the skip behavior travels via
  the lock type, not the wait time).
- Plan-build gates: multi-table `FOR UPDATE SKIP LOCKED` → `ErrNotSupportedYet`;
  sysvar disabled → `ErrNotSupportedYet`; optimistic transaction →
  `ErrNotSupportedYet`; TiKV min-version check (below).
- Bug fixes shipped ahead of the feature (PR 0): SKIP LOCKED errors deterministically
  instead of silently not locking (#69720), and `LogicalLock.PruneColumns` preserves
  handle columns for unsupported lock types, fixing the `_tidb_rowid` resolution crash
  (#61621, #67715).

Executor:

- `SelectLockExec` in skip-locked mode locks candidate rows incrementally instead of
  streaming rows up before locking at end-of-stream (which cannot filter): it consumes
  the child through a cursor, locks only as many candidate rows as the output chunk
  still requires in each skip-locked `LockKeys` call (`LockCtx.SkipLocked`), emits the
  acquired rows, and repeats for the shortfall until the requirement is filled or the
  child is exhausted. Examined rows get locked whether or not a Limit above ends up
  returning them (as in MySQL); unexamined rows stay unlocked, so concurrent
  `LIMIT 1` queue workers pop disjoint rows while each locks only the row it returns.
  `SelectLockExec` itself holds no statement-wide buffer — its memory use is bounded
  by a single chunk. (This bound is scoped to the lock operator: the no-index TopN
  fallback above it retains up to `Offset + Count` rows in its heap, with spilling
  governed by `tidb_enable_tmp_storage_on_oom` as for any TopN.) The lock batch size
  follows the parent's required rows, which `SelectLockExec` preserves across its
  chunk reset, so a `LIMIT 1` locks one candidate per batch.
  `runPessimisticSelectForUpdate` drains the executor before returning results to the
  client, so no skipped row can escape before locks resolve.
- `PointGet`/`BatchPointGet`: a skipped row/index key produces no output row and does
  not enter the pessimistic lock cache. For unique-index access, the executor forms
  (index key → row key) pairs: if the index key locks but the row key skips,
  `PessimisticRollbackKeys` releases the index key and the row is dropped. The
  same holds the other way round (row key locked, index key skipped). The partner
  key is released only if this statement newly locked it. If the transaction
  already held it from an earlier statement — e.g. an earlier `FOR UPDATE` scan
  locked the row key, and another transaction now holds the unique-index key — the
  row is still dropped from the result, but the earlier lock is kept.
- A released partner key is never the primary of a transaction that holds other
  locks. `PointGet` locks one row, so a primary taken from a skipped row is the
  only lock and is released. `BatchPointGet` locks the keys of all rows in one
  call today; while the transaction has no primary, it locks row by row until one
  row is locked completely and then locks the remaining rows in one batch (see the
  client-go section). The index key of a skipped row is held only until its
  asynchronous rollback.
- A statement that rolled back a partner key marks the transaction so that the next
  statement fetches a new `for_update_ts` instead of reusing the previous one (see
  the client-go section).
- The pessimistic-retry loop is unchanged: skip-locked statements produce no
  lock-wait errors; `WriteConflict` retries recompute the skip set.

The unistore mockstore implements the same protocol contract so executor/planner unit
tests run without real TiKV.

### Observability

A skipped key produces no error and no lock wait, so nothing in the existing
lock-wait metrics shows it. Two additions make skipping visible:

- client-go counters for the number of keys skipped by skip-locked requests and for
  the number of expired locks handed to the lock resolver.
- The number of skipped keys of a statement in its lock-keys execution details, next
  to the existing lock RPC counts and durations, so it shows up in
  `EXPLAIN ANALYZE` and the slow log.

A worker that mostly skips (many skipped keys per returned row) is the signal that
the workers contend on the same candidate rows.

### Compatibility and Rollout

Three defense layers, because an old TiKV silently ignores the unknown proto field and
**waits** (the worst failure mode: wrong semantics, no error):

1. Sysvar `tidb_enable_select_skip_locked` (SESSION | GLOBAL), default `OFF` in the
   first release. When OFF, SKIP LOCKED returns `ErrNotSupportedYet` — the same
   deterministic behavior as PR 0, never a silent no-op.
2. When enabled and a skip-locked statement executes, TiDB verifies that **every** TiKV
   store in the cluster (i.e. the minimum store version, so any store the request may
   route to is covered) supports skip-locked, via the store-info path used by
   `TIKV_STORE_STATUS`, cached with a TTL; otherwise `ErrNotSupportedYet` with a
   version hint.
3. client-go backstop: a skip-locked response without per-key `results` fails hard
   with "TiKV does not support skip locked".

The error in layer 1 is a behavior change by itself. Before PR 0 the statement ran
as a non-locking read, so an application that uses the syntax today gets an error
after the upgrade. The error is kept: the old behavior silently drops the lock, and
SKIP LOCKED has been documented as unsupported. To limit the impact:

- The change is listed under compatibility changes in the release notes of the
  first release that contains PR 0.
- Proposed: PR 0 is not backported to existing LTS releases, where the feature
  itself is not available and an application would only lose a statement that
  runs today. The decision is with the maintainers of the release branches.

Upgrade order is the usual TiKV-before-TiDB. **Downgrading** a TiKV below the minimum
skip-locked version while the feature is in use is not safe to leave to the backstop
alone (an incompatible store would wait before responding), so it must be prevented:
the version check in layer 2 re-validates per statement against the store list (the
TTL cache bounds the window after a downgraded store joins), and the operational
guidance is to turn `tidb_enable_select_skip_locked` OFF before any TiKV downgrade
below the minimum version — consistent with the general rule that in-place component
downgrades below a feature's minimum version require disabling the feature first.

Statement-based replication caveats do not apply (TiDB Binlog is deprecated; TiCDC is
row-based), but the nondeterminism note is added to the docs, mirroring MySQL's
unsafe-for-SBR warning.

## Test Design

### Functional Tests

- TiKV unit tests: multi-key partial skip ([Normal, Skipped, Normal] with only
  unskipped locks written), same-txn re-lock not skipped, optimistic-lock conflicts
  skipped, shared locks skipped without shrink-only conversion, `return_values` on
  skipped keys, WriteConflict still failing the request, illegal combination rejected.
- client-go integration tests (unistore + real TiKV): two-session skip scenarios,
  partial skip, commit excludes skipped keys, `PessimisticRollbackKeys` releases only
  targeted keys, rollback of the primary (the only lock: released and the primary
  selection reverted; with other locks: kept, and those locks survive a resolve
  attempt by another transaction after their TTL), skipped-primary handling
  (primary reselection; all-skipped resets
  primary), old-TiKV backstop via mock RPC, abandoned-lock handling (a lock whose
  owner stopped without rolling back is skipped until its TTL expires, then
  resolved, and a later skip-locked statement locks the row without waiting for GC;
  a live lock is left alone).
- TiDB `tests/realtikvtest/pessimistictest`: the queue-worker pattern (N sessions
  locking disjoint rows), RR + RC, clustered and nonclustered PK, unique-index
  PointGet/BatchPointGet including index-lock rollback verification, a
  `BatchPointGet` as the first locking statement whose first row is locked by
  another transaction (the primary is a key of a returned row, the index key of
  the skipped row is not locked afterwards, and the other transaction updates the
  unique column of that row without waiting), a partner key
  locked by an earlier statement of the same transaction staying locked when the
  other key of the pair is skipped, a repeated unique-index read under RR whose
  index lock survives the delayed rollback of the previous statement (rollback RPC
  held back by a failpoint), snapshot-read
  visibility of skipped rows, write-conflict retry recomputing the skip set, sysvar
  and FOR SHARE matrices, the error in optimistic transactions, the no-lock
  behavior of autocommit statements, EXPLAIN output.
- Port the scenario catalog from MySQL's own MTR suites (`locking_clause.test`,
  `innodb/skip_locked_nowait.test`, `skip_locked_nowait_isolation.test`,
  `locking_part.test`) where applicable.

### Compatibility Tests

- Old-TiKV behavior: the version check rejects the statement before a lock request
  is sent. With the check bypassed (mock RPC), the client-go backstop turns the
  legacy-shaped response into an error; the old TiKV may have waited before
  responding, which is why the backstop alone is not enough (see the downgrade
  note above).
- Interoperation with fair locking (other statements in the same txn), RC read
  consistency, plan cache (lock type is part of the plan), prepared statements.

### Benchmark Tests

- Queue-pop workload (N workers, SKIP LOCKED LIMIT 1) throughput vs. NOWAIT-with-retry
  and plain FOR UPDATE baselines; no regression for non-skip-locked pessimistic
  workloads (the new field defaults to false everywhere).
- The queue-pop benchmark also reports, per statement, the number of statement
  retries caused by `WriteConflict` and the number of lock RPCs and skipped keys. A
  `WriteConflict` on one key retries the whole statement (Semantics 2), and workers
  that pop and commit quickly make it more likely, so throughput alone does not
  show the cost.

## Impacts & Risks

- Each incremental skip-locked lock batch is a separate `LockKeys` round trip; a scan
  over a heavily locked region issues more, smaller pessimistic lock RPCs than the
  wait-based lock types. The batch size follows the parent's required rows, so a
  `LIMIT 1` queue worker behind `k` locked rows sends about `k` sequential
  single-key RPCs, and with `N` workers the total grows with `N²`. This is the main
  use case, so the cost is measured by the queue benchmark and a protocol
  extension is kept open (see Unresolved Questions).
- RPC-retry idempotency: a re-sent skip-locked request does not skip a key that the
  lost first attempt locked. The lock belongs to the same transaction, so the retry
  reports the key as locked (Semantics 3), and the client acts on the retry's
  response only.
- The per-key `Skipped` variant adds match arms in TiKV; Rust exhaustiveness covers
  the audit.

## Investigation & Alternatives

- MySQL implements skip-locked in the InnoDB lock system (`lock_rec_lock_slow`
  returns `DB_SKIP_LOCKED` before enqueueing a waiter; `row_search_mvcc` treats it as
  "go to next record"). TiDB's equivalent decision point is TiKV's
  `acquire_pessimistic_lock` action, and the "next record" behavior maps to client-side
  result filtering, since TiKV has no scan-and-lock primitive (locking is always
  key-by-key from client-provided keys; tikv#10920).
- Alternative considered: reusing `WakeUpModeForceLock` + `LockResultFailed` instead
  of a new field. Rejected: force-lock implicitly enables `allow_lock_with_conflict`
  (wrong write-conflict semantics for skip-locked) and is restricted to single-key
  requests; "wake-up mode" is also semantically wrong for requests that never sleep.
- Alternative considered: client-side emulation with per-key NOWAIT requests.
  Rejected: N round trips, statement-level failure semantics of NOWAIT, and no way to
  distinguish "locked" from other failures reliably.

## Unresolved Questions

- Whether TiKV's in-memory pessimistic lock optimization needs a separate audit for
  skipped keys (no lock is written, so presumably not).
- Exact minimum TiKV version constant (set when the TiKV PR lands in a release).
- Whether the request should carry a "stop after N keys are locked" limit, so that
  TiKV walks a larger candidate batch in one RPC instead of the client sending one
  small batch per round trip. To be decided from the queue benchmark (lock RPCs per
  statement against the number of workers) before the kvproto change is merged,
  because adding it later needs a second TiKV version gate. A limit field alone is
  not enough:
    - The request names the primary key. A queue pop is usually the first locking
      statement of its transaction, so the primary is not known until a key is
      locked. TiKV would have to make the first locked key of the request the
      primary.
    - Keys after the limit need a result of their own ("not attempted"), distinct
      from `LockResultSkipped`.
    - client-go groups keys by region. To keep "the first N in candidate order", a
      request can only cover a run of consecutive candidates in one region.

  Locking a larger batch and rolling back the surplus without a protocol change is
  not an option: the surplus locks make other workers skip rows that are free.
