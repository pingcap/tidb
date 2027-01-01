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
  filled. If the required ordering is not provided by the child (no usable index, or
  the optimizer prefers a full scan, as it does for a small table without
  statistics), the fallback is a TopN above the lock, which locks all matching rows
  before sorting — analogous to MySQL locking all rows examined by a filesort. The
  first of several concurrent `LIMIT 1` statements then locks every row and the
  others return nothing.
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
  bool is_shared_lock_upgrade = 15;
  // If set to true, keys locked by other transactions are skipped instead of waited
  // for or reported as errors. Only allowed with WakeUpModeNormal; incompatible with
  // allow_lock_with_conflict. The response carries per-key results in `results`.
  bool skip_locked = 16;
  // Only with skip_locked. Stop after this many keys of the request are locked; the
  // keys after that are reported as LockResultNotAttempted. 0 means no limit.
  uint32 skip_locked_limit = 17;
}

enum PessimisticLockKeyResultType {
  LockResultNormal = 0;
  LockResultLockedWithConflict = 1;
  LockResultFailed = 2;
  // The key was locked by another transaction and was skipped. Only used when
  // skip_locked is set.
  LockResultSkipped = 3;
  // The key was not looked at because skip_locked_limit keys were already locked.
  LockResultNotAttempted = 4;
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

Two additions let a skip-locked statement send its candidate keys in batches. Without
them a queue pop sends one lock request per skipped row (see
[Benchmark results](#benchmark-results-prototype)).

![Lock requests of one queue pop without and with the two additions](./imgs/skip-locked-batch-requests.png)

- **Lock limit**: with `skip_locked_limit = n`, TiKV walks the keys in request order
  and stops once `n` of them are locked. The keys after that
  get `LockResultNotAttempted`: no lock is written for them and they are not checked
  for locks or write conflicts. A caller that needs `n` rows can send more than `n`
  candidates without locking more than `n`.
- **Primary selected by TiKV**: a skip-locked request may leave `primary_lock` empty.
  TiKV then uses the first key it locks in the request as the primary of every lock
  the request writes, and the client reads it from `results` (the first locked key).
  If no key is locked, nothing is written and the transaction
  still has no primary. A request without `skip_locked` and without a primary is
  rejected. This replaces the search for a primary with single-key requests.

A key is locked when its result is `LockResultNormal` and a lock exists for it
afterwards. With `lock_only_if_exists`, a key that does not exist is reported as
`LockResultNormal` without a lock: it does not count towards the limit and does not
become the primary. TiKV and the client apply the same rule, so that both arrive at
the same count and the same primary.

A request with a limit or without a primary must not be sent a second time when the
outcome of the first is unknown, because a key skipped by the first attempt can be
free at the second. The outcome is unknown after an RPC error once the request may
have reached TiKV, and after a `StaleCommand` region error, which TiKV returns for a
request that was proposed when the leader changed:

- With a limit, the second attempt can reach the limit before it comes to a key that
  the first attempt locked. That key is reported as `LockResultNotAttempted`, so the
  transaction holds a lock the client does not know about. This also applies to a
  transaction that has a primary.
- Without a primary, the second attempt can lock a different first key, and the
  transaction would then hold locks that point at two primaries.

In that case the lock call fails. client-go rolls back the keys of the call, as it
does after any other lock error, and returns an error for which TiDB retries the
statement with a new `for_update_ts`. Today `RegionRequestSender` sends a request
again by itself after a send error and after a `StaleCommand` region error, so the
lock action cannot step in. The request therefore carries a flag
(`tikvrpc.Request.NoResendAfterSendFail`) that makes the sender return to the lock
action in both cases instead of sending again. The keys of the call are never keys
the transaction held before the call (see Transaction Client), so the rollback does
not release an earlier lock. A request without a limit and with a primary can be
sent again as it is: the second attempt reports the keys locked by the first as
locked (Semantics 3). The other region errors are not affected, because the request
was not executed.

The new `for_update_ts` protects the retry from the rollback of the first attempt. A
pessimistic rollback removes a lock only if the `for_update_ts` of the lock is not
later than its own, so the retry does not wait for the rollback. If the rollback
arrives first, the retry locks the key again. If the retry arrives first, it raises
the `for_update_ts` of the lock that the first attempt left, and the rollback does
not remove it. Sending the request again with the `for_update_ts` of the first
attempt is not safe, also after waiting for a rollback: the rollback request can
itself be sent twice, and a copy that arrives after the second attempt removes the
lock that the second attempt reported, so that another transaction can lock the
row. TiDB gets a new `for_update_ts` after other lock errors for the same reason.

A first attempt that TiKV executes late, after the rollback, can still leave a lock
the client does not know about. If the request had no primary, the lock refers to
itself as the primary and is removed by other transactions when its TTL expires. If
it had one, the lock stays until the transaction ends and is then removed by the
transaction that meets it (resolve-lock). Pessimistic lock requests behave like this
today: a pessimistic rollback deletes the lock and writes no record, so TiKV cannot
reject a lock request that is executed after it, and it accepts a lock request with
an earlier `for_update_ts` on a key that has no lock. What is different for
skip-locked is the effect: other skip-locked statements skip the row during that
time instead of waiting for it. If the retried statement meets such a lock, it
takes it over like any lock of its own transaction.

The rule is not covered by the benchmark prototype. A trial implementation has
tests for it that lose the response of the first attempt, as a send error and as
`StaleCommand`, and hold back the rollback until the retry has run. They pass on
unistore and on TiKV: the locks of the retry stay, for a request with a limit and a
primary, and for a request without a primary, where the retry takes over the locks
of the first attempt and all locks refer to one primary. With the `for_update_ts`
of the first attempt, the rollback removes the lock of the retry (unistore and
TiKV). In TiDB, a statement whose first lock response is lost returns its row
after one retry, in RR and RC, with and without a primary (TiKV). When the sender
sends the request again by itself, the send-error tests show the unknown lock and
the two primaries described above (run on unistore), and the `StaleCommand` test
shows the unknown lock (run on unistore and on TiKV).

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
- With `skip_locked_limit`, the loop counts the keys it locked and pushes
  `PessimisticLockKeyResult::NotAttempted` for the rest once the limit is reached.
- With an empty primary, the loop passes the current key as the primary until one
  key is locked, and that key for the rest of the request.
- Because nothing enters `encountered_locks`, the scheduler's lock-waiting paths
  (`on_wait_for_lock`, waiter manager, deadlock detector) are never involved, and the
  resumable command needs no changes.

`PessimisticLockKeyResult` gains the variants `Skipped` and `NotAttempted`, mapped to
`LockResultSkipped` and `LockResultNotAttempted` in `into_pb`. The gRPC layer routes
skip-locked responses through the per-key `results` field (as `WakeUpModeForceLock`
does today).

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
  transactions resolve those locks as rolled back. The client therefore does not
  select a primary before it knows which key is locked. While the transaction has no
  primary, a skip-locked call sends its requests without one and TiKV makes the first
  key it locks the primary (see Protocol). The client sends the keys one region at a
  time, takes the primary from the results and uses it for the following requests.
  If all keys are skipped, the transaction still has no primary. The TTL keepalive
  starts when a primary is known.
- `kv.LockCtx` gains `SkipLockedLimit`, and `kv.ReturnedValue` gains `NotAttempted`.
  The limit counts over the whole call. With a limit the client keeps the order of
  the keys given by the caller instead of sorting them, lowers the limit by the
  number of keys locked so far and reports the keys it did not send as
  `NotAttempted`. `NotAttempted` keys are treated like skipped keys in the
  accounting above.
    - A request carries keys that follow each other in the caller's order and are
      in the same region. Keys of one region that are separated by a key of another
      region go into separate requests, because the limit must be applied in the
      caller's order. A statement whose order is not the order of the row keys (an
      index order) therefore needs more requests when the table has several
      regions, up to one per candidate. In a trial implementation, one call over
      64 candidates in 8 regions with `LIMIT 1` and 40 skipped candidates sends 6
      requests in the order of the keys and 41 when every candidate is in another
      region than the one before it.
    - A key the transaction already holds is not sent, as for any `LockKeys` call,
      but it counts towards the limit at its position. Otherwise a statement that
      reads rows it locked earlier would lock more rows than it returns.
    - Requests with a limit or without a primary are sent one after another, and
      never through the existing path that splits a batch after a region error and
      sends the parts in parallel: each part would carry the whole limit, or select
      its own primary. After a region error the client locates the remaining keys
      again and continues in order.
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
  primary. `k` skipped rows before the first locked one cost about `2k` sequential
  RPCs. Statements of a transaction that already has a primary are not affected.
  `SkipLockedLimit` is not used on this path: the limit counts keys, and a row
  here needs two.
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
  the child through a cursor, passes the candidate rows it has buffered to one
  skip-locked `LockKeys` call (`LockCtx.SkipLocked`) with `SkipLockedLimit` set to the
  number of rows the output chunk still requires, emits the acquired rows, and repeats
  for the shortfall until the requirement is filled or the child is exhausted. Rows
  reported as `NotAttempted` stay in the buffer and are the first candidates of the
  next call. No more rows are locked than the output requires, so concurrent
  `LIMIT 1` queue workers pop disjoint rows while each locks only the row it returns,
  and the rows skipped on the way cost one lock request per buffered chunk and
  region instead of one per row.
  The number of candidates depends on the child. A table scan returns a chunk of 32
  rows for a `LIMIT 1`. An index lookup returns the rows it is asked for, which is
  one row for a `LIMIT 1`, and each skipped row would again cost one lock call.
  `SelectLockExec` therefore asks the child for the rows the output needs at first
  and doubles that number each time a lock call skipped rows: 40 skipped rows cost
  6 lock calls (1, 2, 4, 8, 16 and 32 candidates) instead of 41 in a trial
  implementation. In the queue benchmark in index order with a trial
  implementation (index lookup, one region, hold time 10 ms, 32 workers,
  `LIMIT 1`), this gave 642 rows/s with 5.9 lock requests per transaction, against
  357 rows/s with 18.7 lock requests when the number does not grow. The same
  statement in primary-key order gave 1279 rows/s.
  One lock call takes at most 32 candidates, or as many as the output still
  requires if that is more. TiKV takes the latches of all keys of a request,
  including the keys after the limit, so the requests of concurrent queue pops wait
  for each other. In the queue benchmark with a trial implementation (one region,
  hold time 10 ms, 32 workers, `LIMIT 1`), requests of 32 keys gave 1289 rows/s,
  96 keys 741, 256 keys 52 and about 800 keys 25; with 4 keys per request the
  result was 960 and with one key 548, because more requests are needed. With 256
  keys the latch wait of a lock request was 28 ms on average against 1.4 ms with
  32 keys, and 82% of the lock requests failed with `WriteConflict` against 43%.
  With 8 workers, 256 keys per request made no difference.
  `SelectLockExec` itself holds no statement-wide buffer — its memory use is bounded
  by a single chunk. (This bound is scoped to the lock operator: the no-index TopN
  fallback above it retains up to `Offset + Count` rows in its heap, with spilling
  governed by `tidb_enable_tmp_storage_on_oom` as for any TopN.) The lock limit
  follows the parent's required rows, which `SelectLockExec` preserves across its
  chunk reset, so a `LIMIT 1` locks one row.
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
  skipped keys, WriteConflict still failing the request, illegal combination rejected,
  `skip_locked_limit` ([Skipped, Normal, NotAttempted] with a limit of 1, and no check
  of the keys not attempted), a request without a primary (the first locked key is the
  primary of all locks of the request; nothing is written if every key is skipped;
  rejected without `skip_locked`).
- client-go integration tests (unistore + real TiKV): two-session skip scenarios,
  partial skip, commit excludes skipped keys, `PessimisticRollbackKeys` releases only
  targeted keys, rollback of the primary (the only lock: released and the primary
  selection reverted; with other locks: kept, and those locks survive a resolve
  attempt by another transaction after their TTL), primary selected by TiKV (the
  transaction commits with the key reported as locked first; all keys skipped leaves
  no primary; keys in several regions; when the outcome of a request with a
  limit or without a primary is unknown, the call fails, its keys are rolled back,
  and a rollback that arrives late does not remove a lock of the retry), `SkipLockedLimit` over
  several regions in the order given by the caller, old-TiKV backstop via mock RPC,
  abandoned-lock handling (a lock whose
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

### Benchmark results (prototype)

The queue-pop benchmark was run on a prototype to decide the lock limit and the
primary selection in the Protocol section.

Setup: one machine with 10 cores running one TiDB, one TiKV and the load driver;
the queue table in one region; a sleep of 0.5 ms in client-go before each TiKV RPC
in place of the network round trip. Each worker repeats `BEGIN`, `SELECT id FROM q
WHERE id > ? ORDER BY id LIMIT n FOR UPDATE SKIP LOCKED`, a hold time, `DELETE` of
the popped rows, `COMMIT`, for 20 seconds. The lower bound on `id` keeps the scan
off the rows deleted earlier in the run, whose cost is not related to this feature.
The table and the lock CF are compacted after the load.

"Before" is the design without the two additions: the lock batch has the size of
the rows still required, and a transaction without a primary tries candidate keys
one by one. "After" adds the lock limit and the primary selected by TiKV.

![Rows per second and lock RPCs per transaction against the number of workers, before and after](./imgs/skip-locked-queue-benchmark.png)

`LIMIT 1`, hold time 10 ms (rows per second, lock RPCs and statement retries per
transaction):

| Workers | Before: rows/s | lock RPCs | retries | After: rows/s | lock RPCs | retries |
|---|---|---|---|---|---|---|
| 8 | 400 | 7.4 | 0.33 | 367 | 1.0 | 0.01 |
| 16 | 507 | 13.2 | 1.22 | 835 | 1.3 | 0.26 |
| 32 | 569 | 20.9 | 3.36 | 1270 | 1.7 | 0.69 |
| 64 | 527 | 35.0 | 4.53 | 1219 | 2.8 | 1.30 |

Other conditions (rows per second):

| Condition | Workers | Before | After |
|---|---|---|---|
| `LIMIT 1`, hold 100 ms (at most 320 rows/s) | 32 | 228 | 261 |
| `LIMIT 1`, hold 100 ms (at most 640 rows/s) | 64 | 348 | 522 |
| `LIMIT 10`, hold 10 ms | 8 | 1020 | 4255 |
| `LIMIT 10`, hold 10 ms | 16 | 916 | 6856 |
| `LIMIT 10`, hold 10 ms | 32 | 834 | 8114 |
| `LIMIT 10`, hold 10 ms | 64 | 741 | 5982 |

- With the same driver, `FOR UPDATE NOWAIT` with a retry by the application and plain
  `FOR UPDATE` stay between 50 and 75 rows per second for 4 to 64 workers
  (`LIMIT 1`, hold 10 ms).
- Before: the lock RPCs grow with the number of workers, because every skipped row
  is one request, and a larger `LIMIT` does not help, because a queue pop is the
  first locking statement of its transaction. The pop takes longer, more rows are
  committed by other workers in the meantime, and the statement is retried more
  often. With `LIMIT 10` and 32 workers, 4 statements failed with "pessimistic lock
  retry limit reached".
- After: a transaction sends at most 2.8 lock requests with `LIMIT 1` and at most
  6.4 with `LIMIT 10`, retries included. A retry is still a full re-execution, but
  it is one scan and a few lock requests. No statement failed.
- No row was returned to two workers in any run.

Limits of the measurement: CPU usage was recorded for the "After" runs of the
second table only. There the machine was at about 900% of 1000% with 32 workers
and more, so those rows show the limit of the machine at least as much as the
design. The prototype handles ascending scans in one region only, and it does not
implement the rule for sending a request without a primary a second time. The
numbers do not cover a statement in index order on a table with several regions,
where a request carries fewer keys (see Transaction Client).

## Impacts & Risks

- A skip-locked statement sends one lock request per buffered candidate chunk and
  run of candidates in the same region. Rows skipped before the first locked row no
  longer cost one request each
  (see [Benchmark results](#benchmark-results-prototype)). In index order on a
  table with several regions the runs are short, and the number of requests
  approaches one per candidate. The unique-index path
  for a transaction without a primary still goes row by row.
- A `WriteConflict` on one key retries the whole statement (Semantics 2). With
  short hold times it is the main cost left: in the benchmark, 64 workers with a
  hold time of 10 ms retry 1.3 times per transaction.
- RPC-retry idempotency: a re-sent skip-locked request without a limit does not skip
  a key that the lost first attempt locked. The lock belongs to the same transaction,
  so the retry reports the key as locked (Semantics 3), and the client acts on the
  retry's response only. With a limit this does not hold, because a key after the
  limit is not checked for locks; such a request is rolled back before it is sent
  again (see Protocol).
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
- Alternative considered: skipping a key with a write conflict instead of retrying
  the statement (a new per-key result for "a commit newer than `for_update_ts`").
  Rejected. Measured on the prototype together with the lock limit, it removes the
  retries and gains 6% at 16 workers and 11% at 32 workers (`LIMIT 1`, hold time
  10 ms), but it loses at high load: with 64 workers it drops from 1219 to 866 rows
  per second, and `LIMIT 10` with 32 workers drops from 8114 to 2693. The statement
  keeps its snapshot, so every row consumed by other workers since it started shows
  up as a conflict and has to be walked over; a retry reads a new snapshot instead.
  It would also change Semantics 2.
- Alternative considered: locking a larger batch and rolling back the surplus
  without a protocol change. Rejected: the surplus locks make other workers skip
  rows that are free.

## Unresolved Questions

- Whether TiKV's in-memory pessimistic lock optimization needs a separate audit for
  skipped keys (no lock is written, so presumably not).
- Exact minimum TiKV version constant (set when the TiKV PR lands in a release).
- How client-go sends a request with a limit or without a primary a second time (see
  Protocol). The alternative to the rule there is that TiKV, before
  it locks anything, looks for locks of the same transaction on the keys of the
  request, counts them towards the limit and uses their primary. The request could
  then be sent again as it is, without a rollback and without a statement retry. It
  costs one read of the lock CF for each key of the request, including the keys
  after the limit, and it does not cover a second attempt that is split into other
  requests because the region changed in between.
- Whether a lock request that is executed after its pessimistic rollback needs a
  fence (see Protocol). Neither the rule nor the alternative above prevents the
  lock it leaves when it is executed after the second attempt. A fence needs
  something the rollback leaves behind on the key, for example a record with the
  `for_update_ts` up to which lock requests of the transaction are rejected. A value
  in the lock, like the `generation` of pipelined transactions or the
  `for_update_ts`, is not enough: TiKV compares it with a lock that exists, and
  after the rollback the key has none. A fence would change every pessimistic lock
  request, not only skip-locked ones, so it is left to the TiKV and client-go PRs.
- What TiKV does when a skip-locked request meets a lock of its own transaction
  whose primary is not the primary the request uses. The client does not send keys
  it holds, so this is a lock the client does not know about (a first attempt that
  was executed late). Today the lock keeps its primary unless the request has a
  larger `for_update_ts`. A request without a primary then reports that key as the
  first locked key, while the lock points elsewhere. The proposal is that TiKV
  writes such a lock again with the primary of the request. A trial does this for
  every pessimistic lock request, not only skip-locked ones, and passes the unit
  tests of TiKV's storage module; whether it should be limited to skip-locked
  requests is open.
- The value of the limit on the candidates of one lock call. 32 comes from one
  machine with one TiKV, one region and one run per condition; requests of 45 to 60
  keys (`LIMIT 10`) were as good, and the throughput fell from 96 keys on with 32
  workers. Whether TiKV could take the latches of the keys after the limit later
  or not at all is not examined. With the limit, `LIMIT 10` in primary-key order
  with 32 workers gave 6936 rows/s against 8133 before (one run each), so the
  limit may have to grow with the rows the statement needs.
- Whether `SelectLockExec` should ask the child for 32 rows in the first call
  instead of growing the number. In index order with 32 workers and `LIMIT 1`
  this gave 773 rows/s with 2.0 lock requests per transaction against 642 with
  5.9; with `LIMIT 10` there was no difference (4078 against 4120). The cost of
  reading 32 rows when no row is locked is not measured. Index order stays below
  primary-key order (1279 rows/s) also with 2.0 lock requests; the cause of the
  rest of the difference is not examined.
- Whether candidates in index order on several regions can be locked with fewer
  requests. One option is to lock a window of candidates in parallel without a
  limit and to roll back the locks beyond the rows needed; other transactions
  would skip those rows in the meantime.
- `skip_locked` together with `is_shared_lock_upgrade` (added to the request for
  `SELECT ... FOR SHARE` after this document was written): a skip-locked statement
  on a row the transaction holds in shared mode. Not defined yet.
- Whether the unique-index path of a transaction without a primary can use batches
  as well. It needs the index key and the row key of a row to be locked together
  or not at all, and the two keys are usually in different regions.
