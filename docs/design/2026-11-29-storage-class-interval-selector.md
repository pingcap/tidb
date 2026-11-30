# Interval Selectors for Partition Storage Classes

- Author(s): [Weiyang Huang](https://github.com/hhwyt)
- Discussion PR: https://github.com/pingcap/tidb/pull/73918
- Tracking Issue: https://github.com/pingcap/tidb/issues/73919
- Implementation PR: https://github.com/pingcap/tidb/pull/73235

## Table of Contents

* [Introduction](#introduction)
* [Motivation or Background](#motivation-or-background)
* [Detailed Design](#detailed-design)
    * [Rule Format](#rule-format)
    * [Less-than Time](#less-than-time)
    * [Partition Matching](#partition-matching)
    * [Evaluation Points](#evaluation-points)
    * [Background Recalculation](#background-recalculation)
    * [Recalculation Period](#recalculation-period)
    * [Compatibility](#compatibility)
* [Test Design](#test-design)
    * [Functional Tests](#functional-tests)
    * [Scenario Tests](#scenario-tests)
    * [Compatibility Tests](#compatibility-tests)
    * [Benchmark Tests](#benchmark-tests)
* [Impacts & Risks](#impacts--risks)
    * [Impacts](#impacts)
    * [Risks](#risks)
* [Investigation & Alternatives](#investigation--alternatives)
* [Unresolved Questions](#unresolved-questions)

## Introduction

The `less_than` selector of a partition storage class rule accepts `INTERVAL <n> YEAR|QUARTER|MONTH|WEEK|DAY`. A partition moves to Infrequent Access (IA) once its upper boundary is at or before the current UTC time minus the interval. This document calls that value the less_than time. TiDB evaluates the rule when CREATE TABLE, ALTER TABLE ... ENGINE_ATTRIBUTE, or ADD or REORGANIZE PARTITION runs, and the DDL owner re-evaluates it every 24 hours by default (`tidb_storage_class_interval_recalc_period`), so aging partitions enter IA without another user statement.

The design points for review:

- Background recalculation only moves partitions from Standard to IA, so it never undoes a user's ALTER or reacts to a clock that moved back.
- The less_than time is computed in UTC with the same arithmetic as a TTL expire time, so both features behave the same at month ends and in every time zone.
- Each round submits one ordinary DDL job for each table that has partitions to move, without throttling, and skips a table whose earlier job has not finished.
- The jobs also run in the classic kernel, where they only change metadata.
- READ ONLY databases do not block these jobs, because they change system-managed placement metadata, not user data.
- `names_in` rules take precedence over range rules, from [pingcap/tidb#73567](https://github.com/pingcap/tidb/pull/73567), which changes the result of some existing rules.
- New CREATE and ALTER statements reject a date literal in `less_than` on an integer RANGE key, because such a rule matched no partition.

## Motivation or Background

Partition storage class rules in `ENGINE_ATTRIBUTE` can move partitions to IA by name (`names_in`), by value list (`values_in`), or by a fixed boundary (`less_than`). A table partitioned by date that keeps only recent data on Standard storage needs a moving boundary. With a fixed boundary, the user has to run `ALTER TABLE ... ENGINE_ATTRIBUTE` again every time the window moves, for example every day or every month.

An interval states the window once. The rule selects whole partitions by their upper boundary.

## Detailed Design

### Rule Format

```sql
ALTER TABLE events ENGINE_ATTRIBUTE =
  '{"storage_class":{"tier":"IA","less_than":"INTERVAL 3 YEAR"}}';
```

The count is a positive decimal integer. The unit is `YEAR`, `QUARTER`, `MONTH`, `WEEK`, or `DAY`, in any letter case. Expressions, fractions, signs, variables, and other units such as `HOUR` are rejected.

A rule with an interval must target `IA` and cannot also have `transitions`. As time passes, an interval only adds partitions to the set it selects, so it only fits "move to IA when old".

Intervals are supported on these single-column RANGE partition keys:

| Partition key | Less_than time converted to |
| --- | --- |
| `RANGE COLUMNS(col)`, `col` is DATE or DATETIME | DATETIME value |
| `RANGE(TO_DAYS(col))` | day number |
| `RANGE(TO_SECONDS(col))` | second number |
| `RANGE(YEAR(col))` | year |
| `RANGE(UNIX_TIMESTAMP(col))` | Unix seconds |

These key functions only increase as time increases, so "upper boundary at or before the converted value" means "all rows are older than the less_than time". Other expressions, such as `MONTH(col)` or `YEAR(col)*100+MONTH(col)`, are not monotonic in time and are rejected with `ErrStorageClassInvalidSpec`. TIMESTAMP columns can only use `UNIX_TIMESTAMP`. A nonpartitioned table ignores partition selectors, intervals included, as it does for literal ones, so `SHOW CREATE TABLE` after `REMOVE PARTITIONING` can be replayed. TiDB does not allow TIMESTAMP in RANGE COLUMNS or in other partition functions.

New CREATE TABLE and ALTER TABLE ... ENGINE_ATTRIBUTE statements also reject a date literal in `less_than` on an integer RANGE key, such as `"less_than":"2023-02-01"` on `RANGE(TO_DAYS(dt))`. The partition comparison evaluates such a literal as arithmetic (2023 - 2 - 1 = 2020), so the rule would match no partition. Dates written with `-`, `/`, or `.` separators, quoted or not, with or without a time part, are rejected. CREATE TABLE ... LIKE copies the rule without checking it again, so a table copied from an old table with such a rule keeps it.

### Less-than Time

The less_than time is the current UTC time minus the interval, computed in the same way as a TTL expire time (`ttl/cache.EvalExpireTime`): MySQL `DATE_SUB` calendar arithmetic, truncated to the second. Subtracting one month from `2024-03-31` gives `2024-02-29`. An interval whose result is not a valid date fails with `'less_than' interval is out of range`, for example `INTERVAL 3650001 DAY`.

UTC is used on every node, so the result does not depend on the server or session time zone. For example, a DATE boundary is midnight UTC, so a user in UTC+8 sees it cross at 08:00 local time.

The less_than time is converted into the key domain from the table above and rounded down in the same way the key function maps a row. For example, with `INTERVAL 1 DAY` at `2026-11-29 10:00:00` UTC, the less_than time is `2026-11-28 10:00:00`; on `TO_DAYS(col)` it becomes `TO_DAYS('2026-11-28')`, so a partition whose upper bound is `TO_DAYS('2026-11-28')` matches and the next one does not.

### Partition Matching

After conversion, an interval behaves like a literal `less_than`: a partition matches when its upper boundary is less than or equal to the converted value, and `MAXVALUE` never matches. The less_than time is computed once per table for each evaluation, so all partitions of a table are compared against the same value.

Rules are matched in this order:

1. A `names_in` rule that names the partition, wherever it appears in the rule list.
2. The first `less_than` or `values_in` rule, in rule order, that matches the partition.
3. The table-level rule without a selector, if any.
4. Otherwise the default tier, Standard.

The `names_in` precedence lets a user keep a named partition on Standard while an interval rule moves its neighbors to IA.

### Evaluation Points

Interval rules use the existing storage class paths and add no new metadata. A partition's tier is still stored only in its partition definition.

- `ALTER TABLE ... ENGINE_ATTRIBUTE` evaluates the whole table when the DDL owner runs the job.
- CREATE TABLE and ADD or REORGANIZE PARTITION evaluate the new partition definitions on the TiDB node that runs the statement. Existing partitions keep their tiers until the next recalculation or ALTER.

A user ALTER is declarative. If the user makes the interval longer or removes the rule, partitions can move back to Standard.

### Background Recalculation

The DDL owner runs a goroutine that starts when the node becomes owner, waits until the owner has loaded the schema, and stops when the node is no longer the owner. It is separate from the existing poller that tracks TiKV storage class conversions, so a slow round does not delay conversion progress.

The goroutine wakes up every minute. It runs a round when `enable-storage-class` is on, `tidb_storage_class_interval_recalc_period` is not zero, and at least one period has passed since the last round started. The first check runs right after the owner starts, so a new owner runs a round at once and no last-run time needs to be stored.

Each round:

1. Takes the latest schema snapshot and lists its partitioned tables from memory.
2. For each table with an interval rule, evaluates the rules in memory with one current time for the round and collects partitions that would move from Standard to IA.
3. If there are any, submits an `ActionModifyEngineAttribute` job with the table's current `EngineAttribute` and an `IntervalRecalculation` flag in the job args.

The round only waits until the job is written to the DDL job table, not until it runs. **A table whose job has not finished is skipped**, so while one owner runs, a blocked DDL queue holds at most one recalculation job per table, however long it stays blocked. The owner keeps these pending jobs in memory and drops one when the job scheduler signals that it finished. A new owner starts with no pending jobs, so each owner change can add one more job per table, which the checks below turn into a no-op. Errors and panics in one table are logged and counted in `tidb_ddl_worker_operation_total{type="storage_class_interval_recalc_failed"}`, and the round goes on to the next table.

The rule or the clock can change while the job waits in the queue, so when the owner runs a job with the `IntervalRecalculation` flag, it evaluates the rule again with its own current time and checks two things before it changes metadata:

- The table's `EngineAttribute` still equals the one in the job. If a user changed the rule after the round read it, the job finishes without a change, and the next round uses the new rule.
- On a copy of the table info, at least one partition changes and every change is from Standard to IA. If nothing changes, or any partition would leave IA (for example after the system clock moved back), the whole job finishes without a change, including its Standard-to-IA moves. Later rounds submit the moves again, and they are rejected the same way until the owner's clock passes that boundary again.

A job that does not apply finishes without a schema version increase. A job that applies uses the existing schema update and transition history path, so in the next-generation kernel it starts the TiKV conversion the same way a user ALTER does.

The recalculation runs in both kernels. In the classic kernel the jobs only update partition metadata, which keeps the metadata consistent with the rules; only the next-generation kernel moves data.

READ ONLY databases do not block jobs with the `IntervalRecalculation` flag. Like `ActionUpdateTiFlashReplicaStatus`, it updates system-managed placement metadata, not user data.

### Recalculation Period

| Property | Value |
| --- | --- |
| Variable | `tidb_storage_class_interval_recalc_period` |
| Scope | GLOBAL |
| Default | `24h` |
| Disable | `0` |
| Range of nonzero values | `10m` to `8760h` (365 days) |

The variable uses Go duration syntax. Positive values below `10m` are set to `10m` and values above `8760h` are set to `8760h`, both with a warning, and negative or malformed values are rejected. A `SetGlobal` hook keeps the value in an atomic on every TiDB node, as TTL variables do, so a new owner reads the current value without a session. The default matches the default TTL job interval.

Setting the period to zero stops later rounds. It does not cancel a running round, submitted jobs, user DDL, or TiKV conversions that already started.

### Compatibility

- **Job args.** `ModifyTableEngineAttributeArgs` gets an `IntervalRecalculation` field. Version 1 args append it to the argument array, and version 2 args add it as an `omitempty` JSON field. Jobs written by older versions decode with the flag false.
- **Mixed versions.** An older DDL owner rejects a rule with an interval with `ErrStorageClassInvalidSpec` and changes nothing, and an older node fails partition DDL on a table that already has one. Nothing blocks the syntax during a rolling upgrade; **use it only after all TiDB nodes are upgraded.**
- **Downgrade.** An older version cannot evaluate interval rules when it runs partition DDL. Before downgrade, set the period to zero, let submitted jobs finish, and replace interval rules with literal rules that keep the wanted tiers. Do not remove the whole storage class setting from `ENGINE_ATTRIBUTE` instead; that moves partitions back to Standard.
- **Existing rules.** Rules without an interval behave as before, with two exceptions: the `names_in` precedence from #73567, and new CREATE and ALTER statements that put a date literal in `less_than` on an integer RANGE key are now rejected.
- **BR and PITR.** The rule is part of `EngineAttribute` and the tiers are part of partition metadata, so both are restored with the table.

## Test Design

### Functional Tests

- Parsing: valid and invalid counts and units, letter case, extra tokens, signs, fractions, expressions.
- Rule checks: IA only, no `transitions`, supported and rejected partition keys, date literals on integer RANGE keys.
- Less-than time: UTC, leap years, month ends, every unit, truncation to the second, values out of range.
- Matching: every supported key form, exact boundary equality, `MAXVALUE`, `names_in` before and after an interval rule.
- The period variable: default, GLOBAL scope, zero, values out of range, negative and malformed values, and the atomic after `SET GLOBAL`.
- A fuzz test checks that evaluation does not panic and that `RANGE COLUMNS(DATE)` and `RANGE(TO_DAYS)` give the same result for the same boundary dates.
- SQL integration tests in `tests/integrationtest/t/ddl/storage_class.test` cover CREATE, ALTER, ADD PARTITION, repartitioning, and the variable.

### Scenario Tests

Unit tests drive the DDL owner's own loop with an injected current time:

- A partition crosses the less_than time and the next round moves it to IA; in the next-generation kernel one TiKV transition is staged.
- A clock that moved back submits nothing.
- While DDL execution is blocked, later rounds do not submit another job for the same table.
- The rule changes between the round and the job; the job does not overwrite it.
- Owner change with `ResignOwner`; the new owner runs a round at once.
- `enable-storage-class` off and a zero period stop rounds.

Done manually on a local next-generation cluster: a partition crossing the boundary in real time with TiKV conversion, owner change, 50 tables crossing in one round with a `+08:00` global time zone, PITR restore into a new keyspace, and the downgrade steps.

### Compatibility Tests

- Job args round trip in version 1 and version 2, including version 1 args written without the flag.
- An owner without this change rejects interval rules with `ErrStorageClassInvalidSpec` and leaves partition tiers unchanged.
- PITR restore keeps the rule and the tiers.

### Benchmark Tests

Matching 8192 `RANGE COLUMNS(DATE)` partitions against an interval rule takes about 73 ms. A round reads metadata from the in-memory schema snapshot and does not touch user data, so DML and queries do not run this code.

## Impacts & Risks

### Impacts

- No row scan, no data deletion, no new system table, and no new persisted rule format. Existing storage class metadata, schema synchronization, transition history, and TiKV conversion controls apply.
- Each applied job increases the schema version once, like any DDL. Cached plans for UPDATE, DELETE, SELECT ... FOR UPDATE, and statements under READ COMMITTED are rebuilt once after each schema version change.

### Risks

- **Many tables crossing in one round.** Tables partitioned by day can all cross at 00:00 UTC. The round submits one job per table without a limit. The jobs share the general DDL worker pool, so user DDL submitted after them queues behind them. Each job is a short metadata change.
- **Long transactions.** With metadata lock, a job waits for transactions that use the old schema of its table. Jobs of other tables keep running on other workers.
- **Clock.** The less_than time uses the local clock of the node that evaluates the rule, as TTL does: the DDL owner for ALTER and background jobs, the statement's node for CREATE TABLE and ADD or REORGANIZE PARTITION. A user DDL evaluated with a clock that is behind (ALTER on a slow owner, or CREATE TABLE and ADD or REORGANIZE PARTITION on a slow node) can put a partition near the boundary on Standard; the next round moves it to IA.
- **Delay.** A partition can wait up to one period (default 24 hours) plus one check interval (one minute) after it crosses the less_than time before its job is submitted. A round that is still running when the period ends delays the next one, a table whose earlier job is still queued waits until that job finishes, and the job and the TiKV conversion take extra time.
- **Coarse partitions with a short interval.** A partition moves only when all of its rows are older than the less_than time. With monthly partitions and `INTERVAL 7 DAY`, the November partition moves around December 8.

## Investigation & Alternatives

**Scheduling.** The TTL timer framework stores schedules for distributed tasks. Recalculation does not need it: each round is computed from current metadata and the current time, so no schedule or watermark needs to be persisted.

**Throttling submissions.** Submitting one job at a time and waiting for each to finish, as the TiFlash replica status loop does, would keep at most one recalculation job in the DDL queue. But a single long transaction on one table would then stop every table behind it, and data movement is already limited by the TiKV conversion controls. The design submits the jobs of a round at once and keeps at most one pending job per table for each owner.


## Unresolved Questions

These product questions are open:

- Whether `HOUR`, `MINUTE`, or `SECOND` units are needed. Now: not supported.
- Whether the less_than time should use the cluster time zone. Now: UTC.
- Whether a short interval on coarse partitions (see Risks) should be warned about or rejected. Now: allowed.
- Whether interval rules should also support a Standard target. Now: IA only.
- Whether existing users have rules whose result changes with the `names_in` precedence, and how to describe it in the release notes. Now: not checked.
