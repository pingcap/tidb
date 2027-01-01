# Differences from Go made for performance

Go TiDB defines behaviour. This lists where the Rust server reaches the same
result by another mechanism because it is faster. None changes a SQL result, a
default or a protocol. Remove a row when its difference goes; add one, with a
reason and a measured gain, in the commit that makes a new difference. One
without a gain is removed.

Rules for performance work:

- No new `unsafe`, second code path or difference from Go without a measured
  gain and a written reason. Otherwise the simpler code stays.
- `GoPlain` holds only fields where a lock costs something measurable; a bool
  or an integer is an atomic.
- `#[inline(never)]` carries its reason on the same line or above it.

| Difference | Where | Why | Gain | Commit |
| --- | --- | --- | --- | --- |
| A goroutine stays on the worker it started on; Go moves goroutines between threads. | `tidb-goruntime/src/proc.rs` | Rust stacks hold values and thread-local addresses that must not change thread; a prototype that moved them crashed. | Needed for correctness. | `501f1f20ed` |
| Each worker has its own socket selector and its own TiKV connections; Go has one netpoller and shared connections. | `tidb-goruntime`, `tikv-client-rs` | With pinned goroutines a shared selector costs two thread wakes per packet. | Point select, 16 threads: 28.0k to 30.0k QPS. | `6a76bd74c5`, `c03cb4c5d8` |
| While goroutines queue for workers, all workers send through one shared pool per store. | `proc::saturated`, client `connection_thread` | A TiKV message costs about 45 us of CPU; sharing puts more requests in one. | Point select, 256 threads: 89.2k to 100.2k QPS. | `3b27602c65` |
| Run queues have priority classes. | `tidb-goruntime/src/proc.rs` | Internal SQL yields to user statements; a session runs at its resource group's `PRIORITY`. | read_write as text at 256 threads, builds not alternated: without them p99.9 180-344 ms and p99.99 253-390 (3 rounds); with them 123-204 and 140-240 (8 rounds, two builds). TPS within 2%. Weak evidence: the ranges of p99.9 overlap. | `9fa3d32535`, `04dfbb1226` |
| Active start timestamps are registered in 32 shards; Go reads every session's start time. | `ACTIVE_START_TS` | One lock for every connection cost 15 us per read-only transaction. | Those 15 us. | `692f06cb7c` |
| A session's statement contexts are a free list; Go alternates between two. | `CachedStmtCtxPool` | A context the process list still reads made every later statement build its own. | Prepared point read: 119 to 106 allocations. | `c4ce25a9f4` |
| The server defines C's `bcmp`, which every `==` of strings calls, and answers length 0 itself. Go's runtime compares strings in its own assembly. | `tidb-jemalloc/src/lib.rs` | glibc's AVX-512 `memcmp` reads its arguments even at length 0; an empty Rust string points at address 1, and the suppressed fault is slow. | An empty comparison on a Xeon 8573C: 109 to 1.4 ns. | `41a79f5b89` |

## Go defects not followed

- Slow log: Go logs an autocommit prepared point get as `Prepared: false`, and
  as `Storage_from_kv: false` when its plan is reused. Rust logs what happened.
- Slow log and statement summary: Go writes the raw text of an EXECUTE whose
  prepared statement holds a password (`CREATE USER ... IDENTIFIED BY`), or is a
  `SET`. Rust writes the masked text, as both do without PREPARE.
- Log of a failed compile (`compile SQL failed`): Go writes the error before
  `RedactExecError`, so the log holds the value of a masked column that the
  client sees as `?`. Rust redacts the error first.
- `SAVEPOINT` in a `START TRANSACTION READ ONLY AS OF TIMESTAMP` transaction:
  Go activates the transaction a second time, which commits it, so later reads
  see rows newer than the timestamp. Rust keeps the transaction and its
  timestamp.
- Statement summary: Go names no table for a fast batch point get (an `IN` list
  over the primary or a unique key), and has no row for `SHOW TABLE STATUS`.
- `SELECT ... FOR UPDATE OF p` of a partitioned table `p` locks no row unless it is
  a point get: `filterLockTableKeys` looks the partition's ID of a key up among the
  IDs of the named tables. Rust locks the rows it reads.
- `SELECT COUNT(DISTINCT s)` over TiFlash, with a string column `s` and
  `tidb_hash_exchange_with_new_collation = OFF`, panics: `attach2TaskForMpp`
  attaches the aggregate to the invalid task of the refused hash exchange. Rust
  drops that candidate and plans the statement another way.
- `DROP DATABASE IF EXISTS` fails with 1008 and an empty name when another job
  drops the database first: `DropSchema` looks for `ErrDatabaseNotExists`, the
  owner answers `ErrDatabaseDropExists`. Rust accepts both.
- `ALTER TABLE t RENAME INDEX d TO j, MODIFY COLUMN a CHAR(10)` never ends when
  the index is on `a` and its name is part of `_Idx$_`, or is spelled in another
  case than the stored one: `renameIndexes` replaces the first match in the whole
  name of the index that MODIFY COLUMN builds. Rust replaces the index's part.
- The table locks of a dead server stay for ever: `cleanDeadTableLock` submits an
  UNLOCK TABLES job that names no table, which `SubmitBatch` refuses with
  "InvolvingSchemaInfo must involve only one type of object ...". Rust names the
  tables, and the locks go.
- A CREATE VIEW whose name another job takes first fails with "Table '%s' already
  exists": `onCreateView` returns `ErrTableExists` without its argument. Rust names
  the view.
- `ALTER TABLE t ADD FOREIGN KEY ((a + 1)) REFERENCES ...` fails with 1105 "runtime
  error: invalid memory address or nil pointer dereference": `CreateForeignKey` reads
  the column of a key part that has none. Rust answers 1072, as Go does in CREATE TABLE.
- `ALTER TABLE t PARTITION BY SYSTEM_TIME ...` on a table without partitions warns
  "treat as normal table" and leaves it as `PARTITION BY NONE ()` with the job's
  intermediate partition `pFullTable`, a definition no server parses. Rust refuses the
  statement with 1105.
- A prepared-statement command with less than its four-byte statement ID, and an empty
  COM_REFRESH, make the connection's goroutine panic ("slice bounds out of range",
  "index out of range"), which answers 1105 with that text and closes the connection.
  Rust answers 1105 "malform packet error" and keeps the connection.
- `ALTER USER CURRENT_USER() ...` with an option or a plugin fails with 1396 for `''@''`:
  `executeAlterUser` fills in the account's name only for a bare password change. Rust
  alters the session's account.
- `SELECT /*+ INDEX_LOOKUP_PUSHDOWN(t, primary) */ ...` on a table whose handle is its
  integer primary key fails with 1105 "runtime error: invalid memory address or nil pointer
  dereference": `checkIndexLookUpPushDownSupported` reads the index of a table path. Rust
  plans the table scan.
- `LOAD DATA` with `_tidb_rowid` in its field list (`tidb_opt_write_row_id = 1`), `SET b = DEFAULT`
  or `SET x = 1 IN (SELECT ...)` fails with 1105 "runtime error: invalid memory address or nil
  pointer dereference". Rust loads the row IDs, and answers the two SET forms with an error of
  their own.
- `WHERE _tidb_rowid = '1'` (or `= 1.0`) finds no row: `tryPointGetPlan` reads the integer
  field of a constant that is no integer, which is 0. On a table with a clustered primary
  key `_tidb_rowid` is no column, but Go plans a point read of it, and `SELECT _tidb_rowid`
  answers a value from the key's bytes. Rust finds the row, and answers 1054.
- `WHERE (a, a) IN ((1, 1))` finds no row when a unique index is on `(a, b)`:
  `newBatchPointGetPlan` takes the repeated column for both columns of the index. Rust
  leaves the statement to the ordinary planner.
- On a cluster without new collations, `PREPARE s FROM 'SELECT id FROM t WHERE a LIKE ?'`
  first executed with `'abc'` answers the row of `'abc'` for every later parameter:
  `patternLikeOrIlikeToExpression` turns a pattern without wildcards into `=` with that
  value, and the plan is cached. Rust does so only for a literal pattern.
- With `tidb_redact_log = ON` or `MARKER` a plan still shows the literal arguments of a
  window function, as in `lead(test.t.a, 1, secret)`: `FormatWindowFuncDescs` renders them
  with redaction off. Rust redacts them as it does every other literal.
- When a version 2 hash join cannot read a spilled build partition back,
  `startProbeJoinWorkers` drops the error and the join ends without that partition's rows.
  Rust fails the statement.
- `INSERT INTO t (_tidb_rowid, a) SELECT ...` fails with 1105 "runtime error: index out of
  range [2] with length 2". Rust inserts the rows with their row IDs.
- During a partition reorganization two rows may share a `_tidb_rowid`, and an UPDATE or
  DELETE of one must leave the other's copy in the new partition alone. `dataEqRec` tells them
  apart by the stored columns only, so a row that differs just in an omitted NULL column loses
  its copy. Rust compares the missing column too.
- An ORDER BY item that holds a window function and, outside of it, an aggregate, as in
  `ORDER BY MAX(c) + SUM(MIN(c)) OVER (ORDER BY a)`, fails with 1111: `resolveWindowFunction`
  keeps that aggregate in its own map, which `buildSort` is not given. Rust sorts by it.
- `SELECT ... FROM t FOR SHARE OF t` with `tidb_enable_noop_functions = OFF` fails with 1109
  "Unknown table 't' in locking clause": after `checkSelectNoopFuncs` refuses the statement,
  `checkLockClauseTables` still runs without the tables and replaces the error. Rust reports
  the refusal, 1235.
- With `tidb_opt_enable_no_decorrelate_in_select = ON`, a subquery's aggregate over outer
  columns only is no longer evaluated by the outer query (`resolveCorrelatedAggregates` skips
  a subquery marked `noDecorrelate`), so `SELECT (SELECT COUNT(t.a)) FROM t` returns one row
  per row of `t`, not one row. An optimizer switch must not change a result; Rust returns one.
- `GREATEST(d, e)` with an impossible date in `d` (stored under `ALLOW_INVALID_DATES`) and
  NULL in `e` fails with 1292: `vecEvalTime` converts the row's left-over value too. Rust
  answers NULL, as Go does with `tidb_enable_vectorized_expression = 0`.
- The binary `PREPARE` (`COM_STMT_PREPARE`) of a statement that reads a masked
  column answers the original value in its error: Go `session.PrepareStmt`
  returns the planner's error without `RedactExecError`, which `ExecuteStmt`
  applies to the text `PREPARE`. Rust redacts both.
- `CREATE GLOBAL BINDING` for a statement whose planning fails on a masked value
  answers the original value in its error. Rust redacts it.
- `EXPLAIN EXPLORE` misses plans of a statement with a decorrelatable subquery:
  `genPlanUnderState` plans one tree for every state and takes its hints out again
  only when the state has a leading or index hint, so a `NO_DECORRELATE` hint stays
  for all later states. Rust plans each state with its own hints alone.

## Not ported yet

These do change what a user sees. Remove a row when it is ported.

| Go behaviour | Where in Go | What Rust does | What it needs |
| --- | --- | --- | --- |
| ADD INDEX run by a NextGen service node reads through a session of the task's keyspace. | `backfillDistExecutor`, `TaskRuntime.SysSessionPool()` | Reads and writes the task's store, but takes the scan's start timestamp from a session of its own keyspace; timestamps are cluster-wide. | The task's session pool passed to the scan operator. |
| Under `sql_select_limit`, an `IN` point read warns that its fast plan was discarded, and `sql_select_limit = 0` warns for an equality too. | `optimizeNoCache` calls `TryFastPlan` before `TryAddExtraLimit` | The session adds the `LIMIT` first, so the fast plan is never built and nothing warns. The rows are the same. | The extra `LIMIT` added after `TryFastPlan`. |
| With `tidb_enable_local_txn` on and `txn_scope = 'local'`, a commit checks that every table written has a placement policy whose leader is in the session's data center, and a read refuses a table whose leader is in another (`table t can not be read by dc-1 txn_scope`). | `session.checkPlacementPolicyBeforeCommit`, `distsql.VerifyTxnScope` | Every transaction is global. | A decision whether to port it: the variable is hidden and off, and client-go takes global timestamps whatever the scope. |
| The status port serves a viewer of recorded statement traces at `/web/trace`. | `server/http_status.go`, the `sourcegraph.com/sourcegraph/appdash` packages | The route is not found. `TRACE` itself works. | The appdash store and its web pages. |
