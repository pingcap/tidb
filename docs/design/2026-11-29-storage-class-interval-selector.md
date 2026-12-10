# Interval Selectors for Partition Storage Classes

- Author(s): [Weiyang Huang](https://github.com/hhwyt)
- Discussion PR: https://github.com/pingcap/tidb/pull/73918
- Tracking Issue: https://github.com/pingcap/tidb/issues/73919
- Implementation PR: https://github.com/pingcap/tidb/pull/73235

## Table of Contents

* [Introduction](#introduction)
* [Motivation or Background](#motivation-or-background)
* [Detailed Design](#detailed-design)
    * [Current Implementation](#current-implementation)
    * [Rule Syntax](#rule-syntax)
    * [Computing the Less-than Time](#computing-the-less-than-time)
    * [Matching Partitions](#matching-partitions)
    * [Background Recalculation](#background-recalculation)
    * [Recalculation Period](#recalculation-period)
    * [Compatibility](#compatibility)
* [Test Design](#test-design)
    * [Functional Tests](#functional-tests)
    * [Scenario Tests](#scenario-tests)
    * [Compatibility Tests](#compatibility-tests)
    * [Benchmark Tests](#benchmark-tests)
* [Impacts & Risks](#impacts--risks)
* [Investigation & Alternatives](#investigation--alternatives)
* [Unresolved Questions](#unresolved-questions)
* [Future Possibility](#future-possibility)

## Introduction

This document proposes supporting `INTERVAL <n> YEAR|QUARTER|MONTH|WEEK|DAY` in the `less_than` selector of partition storage class rules, so that aging partitions move to Infrequent Access (IA) storage automatically. It also proposes a background job on the DDL owner that re-evaluates these rules periodically, so a partition moves to IA soon after its data becomes old enough, without another user statement.

## Motivation or Background

Partition storage class rules let users keep cold partitions on IA storage, which costs less than Standard storage. A rule can select partitions by name (`names_in`), by value list (`values_in`), or by a fixed boundary (`less_than`).

A common case is a table partitioned by date that keeps only recent data on Standard storage, for example the last three years. With a fixed boundary, the user has to run `ALTER TABLE ... ENGINE_ATTRIBUTE` again every time the window moves, for example every day or every month. If the user forgets, old partitions stay on Standard storage and the cluster pays more than it needs to.

An interval states the window once:

```sql
ALTER TABLE events ENGINE_ATTRIBUTE =
  '{"storage_class":{"tier":"IA","less_than":"INTERVAL 3 YEAR"}}';
```

**A partition moves to IA once its upper boundary is at or before the current UTC time minus the interval.** In this document we call that value the less_than time. The rule selects whole partitions by their boundaries. It does not read rows, check row timestamps, or delete data.

## Detailed Design

### Current Implementation

Before going into the new design, let's take a quick look at how partition storage class rules work today.

The rules are stored as JSON in the table's `ENGINE_ATTRIBUTE`. TiDB evaluates them when a DDL statement creates or changes partitions, and stores the result, the tier of each partition, in its partition definition. Nothing re-evaluates the rules after that. [`BuildStorageClassForPartitions`](https://github.com/pingcap/tidb/blob/727915525b98b6fabf74f4455f451cee299f4a75/pkg/ddl/storage_class.go#L390-L452) matches each partition against the rules in rule order:

```go
for i := range partitions {
	part := &partitions[i]
	for _, def := range settings.Defs {
		if len(def.NamesIn) > 0 && isPartitionMatchNamesIn(part, def.NamesIn) {
			setStorageClassTierForPartition(tbInfo, part, def.Tier, def.Transitions)
			continue PartitionLoop
		}
		if def.LessThan != nil {
			matched, err := isPartitionMatchLessThan(tbInfo, part, *def.LessThan)
			...
		}
		...
	}
	// otherwise, the rule without a selector, or the default tier
}
```

A literal `less_than` is evaluated as a SQL expression in the partition key domain, and a partition matches when its upper boundary is less than or equal to it ([`isPartitionMatchLessThan`](https://github.com/pingcap/tidb/blob/727915525b98b6fabf74f4455f451cee299f4a75/pkg/ddl/storage_class.go#L504)).

For `ALTER TABLE ... ENGINE_ATTRIBUTE`, the DDL owner runs [`onModifyTableEngineAttribute`](https://github.com/pingcap/tidb/blob/727915525b98b6fabf74f4455f451cee299f4a75/pkg/ddl/engine_attribute.go#L121), which re-evaluates the whole table. In the next-generation kernel, it also stages the TiKV conversion for partitions whose tier changed, and the [`storageClassTransitionManager`](https://github.com/pingcap/tidb/blob/727915525b98b6fabf74f4455f451cee299f4a75/pkg/ddl/storage_class_transition.go#L100) on the owner tracks the conversion progress.

This design keeps all of this. An interval is turned into the literal it stands for at evaluation time and goes through the same matching, the same job and the same conversion path.

### Rule Syntax

The count is a positive decimal integer. The unit is `YEAR`, `QUARTER`, `MONTH`, `WEEK`, or `DAY`, in any letter case. Expressions, fractions, signs, variables, and other units such as `HOUR` are rejected with `ErrStorageClassInvalidSpec`.

A rule with an interval must target `IA` and cannot also have `transitions`. As time passes, an interval only adds partitions to the set it selects, so it only fits "move to IA when old".

Intervals are supported on these single-column RANGE partition keys:

| Partition key | Less-than time converted to |
| --- | --- |
| `RANGE COLUMNS(col)`, `col` is DATE or DATETIME | DATETIME value |
| `RANGE(TO_DAYS(col))` | day number |
| `RANGE(TO_SECONDS(col))` | second number |
| `RANGE(YEAR(col))` | year |
| `RANGE(UNIX_TIMESTAMP(col))` | Unix seconds |

Parentheses around the key function, as in `RANGE((TO_DAYS(col)))`, are allowed.

These key functions only increase as time increases, so "upper boundary at or before the converted value" means "all rows are older than the less_than time". Other expressions, such as `MONTH(col)`, repeat every year and are rejected, including when a table that already has an interval rule is repartitioned with one. TIMESTAMP columns can only use `UNIX_TIMESTAMP`, because TiDB does not allow TIMESTAMP in RANGE COLUMNS or in other partition functions. A nonpartitioned table ignores partition selectors, intervals included, as it does for literal ones, so `SHOW CREATE TABLE` after `REMOVE PARTITIONING` can be replayed.

New CREATE TABLE and ALTER TABLE ... ENGINE_ATTRIBUTE statements also reject a date literal in `less_than` on a `RANGE(expr)` partition key, such as `"less_than":"2023-02-01"` on `RANGE(TO_DAYS(dt))`. The partition comparison evaluates such a literal as arithmetic (2023 - 2 - 1 = 2020), not as the date, so the rule matches partitions whose upper bound is at or below 2020. On `TO_DAYS` or `UNIX_TIMESTAMP` keys that bound is a date in year 5 or 1970, so in practice no partition matches; on a `YEAR(dt)` key it matches partitions up to 2020. This is a behavior change for new statements that wrote such a rule; write the key value instead, for example `2020` on a `YEAR(dt)` key. Dates written with `-`, `/`, or `.` separators, in single quotes or not, with or without a time part, are rejected. CREATE TABLE ... LIKE copies the rule without checking it again.

### Computing the Less-than Time

**The less_than time is the current UTC time, truncated to the second, minus the interval with [`types.AddDate`](https://github.com/pingcap/tidb/blob/727915525b98b6fabf74f4455f451cee299f4a75/pkg/types/core_time.go#L283)**, the helper `DATE_SUB` uses, so it follows MySQL month-end semantics: subtracting one month from `2024-03-31` gives `2024-02-29`. An interval whose result is not a valid date fails with `'less_than' interval is out of range`, for example `INTERVAL 3650001 DAY`, and so does an interval longer than about 292 years, which a `time.Duration` cannot measure, and a WEEK or QUARTER count that overflows when multiplied into days or months. A count that does not fit in a 64-bit integer already fails when the rule is parsed.

UTC is used on every node, so the result does not depend on the server or session time zone. For example, a DATE boundary is midnight UTC, so a user in UTC+8 sees it cross at 08:00 local time.

The less_than time is then converted into the key domain and rounded down in the same way the key function maps a row. For example, with `INTERVAL 1 DAY` at `2026-11-29 10:00:00` UTC, the less_than time is `2026-11-28 10:00:00`. On `TO_DAYS(col)` it becomes `TO_DAYS('2026-11-28')`, so a partition whose upper bound is `TO_DAYS('2026-11-28')` matches and the next one does not.

### Matching Partitions

After conversion, an interval behaves like a literal `less_than`: a partition matches when its upper boundary is less than or equal to the converted value, and `MAXVALUE` never matches. A new evaluator computes the less_than time of every interval rule once per table, then matches partitions in this order:

1. A `names_in` rule that names the partition, wherever it appears in the rule list.
2. The first `less_than` or `values_in` rule, in rule order, that matches the partition.
3. The table-level rule without a selector, if any.
4. Otherwise the default tier, Standard.

The `names_in` precedence comes from [pingcap/tidb#73567](https://github.com/pingcap/tidb/pull/73567). It lets a user keep a named partition on Standard while an interval rule moves its neighbors to IA.

The evaluator is used in the same places as today: ALTER TABLE ... ENGINE_ATTRIBUTE evaluates the whole table when the DDL owner runs the job, and CREATE TABLE and ADD or REORGANIZE PARTITION evaluate the new partition definitions on the TiDB node that runs the statement. A user ALTER stays declarative: if the user makes the interval longer or removes the rule, partitions can move back to Standard.

### Background Recalculation

Evaluating the rules only when DDL runs is not enough, because the less_than time moves every day. We add a goroutine to the DDL owner that re-evaluates the rules periodically. It starts when the node becomes the owner, waits until the owner has loaded the schema, and stops when the node is no longer the owner. It is separate from `storageClassTransitionManager`, so a slow round does not delay conversion progress.

The goroutine wakes up every minute. It runs a round when `enable-storage-class` is on, `tidb_storage_class_interval_recalc_period` is not zero, and at least one period has passed since the last round started. The first check runs right after the node becomes the owner, so a new owner runs a round at once and no last-run time needs to be stored. A node that has not yet loaded the global system variable cache does not run a round, because until then the period is its default rather than the value saved for the cluster, which can be zero.

Each round works as follows:

1. Take the latest schema snapshot and list its partitioned tables from memory.
2. For each table with an interval rule that is in normal mode, evaluate the rules in memory with one current time for the round, and collect partitions that would move from Standard to IA.
3. If there are any, submit an `ActionRecalculateStorageClassInterval` job that carries the table's current `EngineAttribute`. The job has its own type and no query; the owner runs it with the `ALTER TABLE ... ENGINE_ATTRIBUTE` handler.

The round only waits until the job is written to the DDL job table, not until it runs. **A table whose job has not finished is skipped, so while one owner runs, a blocked DDL queue holds at most one recalculation job per table.** The owner keeps these pending jobs in memory and drops one when the job scheduler signals that it finished, or, because a job can finish without that signal, when a later round finds it in the DDL history. Once the node stops being the owner, no further history lookup starts; a lookup already in progress can still delay the owner change until it returns. A new owner starts with no pending jobs, so each owner change can add one more job per table. Errors and panics in one table are logged and counted in `tidb_ddl_worker_operation_total{type="storage_class_interval_recalc_failed"}`, and the round goes on to the next table.

The rule or the clock can change while the job waits in the queue, so when the owner runs a recalculation job, it evaluates the rule again on the current metadata with its own current time:

```go
if intervalRecalculation && tblInfo.EngineAttribute != args.EngineAttribute {
	// The user changed the rule after the round read it: do nothing.
}
...
changes, err := evalStorageClassIntervalChanges(tblInfo, storageClassIntervalNow())
if len(changes.toIA) == 0 {
	// No partition moves from Standard to IA: do nothing.
}
applyStorageClassIntervalChanges(tblInfo, changes) // only these partitions change
```

- If a user changed the rule after the round read it, the job finishes without a change, and the next round uses the new rule.
- **If the table is in import or restore mode, the job finishes without a change.** SQL cannot change such a table, and the recalculation does not go through SQL, so it checks the mode itself. A log restore replays schema changes onto the table at a fixed timestamp; a newer metadata write from the recalculation would hide them. Rounds skip such tables, and the next round after the table returns to normal mode moves its partitions.
- **The job moves only the partitions that go from Standard to IA, and leaves every other partition as it is.** A partition the rules would move out of IA, for example after the system clock moved back, or one that a concurrent partition DDL left in IA, neither moves nor stops the other partitions from moving. A user ALTER still evaluates the whole table.

**A job that does not apply finishes without a schema version increase.** A job that applies uses the existing schema update and transition history path, so in the next-generation kernel it starts the TiKV conversion the same way a user ALTER does.

The recalculation runs in both kernels. In the classic kernel the jobs only update partition metadata, which keeps the metadata consistent with the rules; only the next-generation kernel moves data. **READ ONLY databases do not block recalculation jobs**, so partitions in a read-only database still move to IA on time, while users cannot change the rule there. Like `ActionUpdateTiFlashReplicaStatus`, the jobs update system-managed placement metadata, not user data or table definitions.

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

- **Job type.** Recalculation jobs use a new `ActionRecalculateStorageClassInterval` (96, reserved in [#73971](https://github.com/pingcap/tidb/pull/73971)) with no query. An older owner cancels a job of a type it does not know without changing the table, BR incremental restore skips it, and TiCDC ignores it.
- **Mixed versions.** New interval rules are rejected until every TiDB node advertises interval support in its server info, as the database read-only mode does. Both the SQL node and the DDL owner check this, so a CREATE TABLE on an upgraded node and an ALTER sent through an older node are both rejected during a rolling upgrade. ALTER TABLE ... PARTITION BY onto a new key is gated the same way, because the new key can turn a stored value into an active interval. Older nodes never see an active interval rule.
- **New and stored rules.** CREATE TABLE, ALTER TABLE ... ENGINE_ATTRIBUTE, and ALTER TABLE ... PARTITION BY onto a new key check every `less_than` value against the partition key, even one in a rule that no partition reaches, and reject an interval that is out of range. A stored rule is evaluated as in older versions: a value is parsed only when a partition reaches its rule, and on a string RANGE COLUMNS key a value starting with INTERVAL is a boundary literal. Partition DDL and recalculation therefore keep working on a rule an older version accepted.
- **Downgrade.** An older version cannot evaluate interval rules: partition DDL on a table with one fails, and its partitions stop moving to IA. Before downgrade, replace interval rules with literal rules that keep the wanted tiers; do not remove the whole storage class setting instead, which moves partitions back to Standard. A recalculation job left in the queue is cancelled by an older owner as a job of an unknown type.
- **Existing rules.** Rules without an interval behave as before, with two exceptions: the `names_in` precedence from #73567, and new CREATE and ALTER statements that put a date literal in `less_than` on a `RANGE(expr)` key are now rejected. The precedence changes the result only for a partition matched both by a `names_in` rule and by an earlier `less_than` or `values_in` rule with another tier, and only when the table's rules are evaluated again, by ALTER TABLE ... ENGINE_ATTRIBUTE, REORGANIZE PARTITION, or ALTER TABLE ... PARTITION BY. **Before upgrade, existing rules are checked for this case, and the owner of each affected table confirms the wanted tier**: to keep such a partition on IA, remove it from the `names_in` list.
- **Rules that no partition reaches.** New CREATE and ALTER statements check every `less_than` value against the partition key, even one in a rule that no partition reaches. Older versions parsed a value only when a partition reached its rule, so they could store an invalid one. Such a stored rule keeps working for partition DDL and recalculation, but replaying its CREATE TABLE on the new version, through Dumpling and Lightning or TiCDC, fails until the value is fixed. The same holds for a value starting with INTERVAL that an older version stored as a boundary on a string key. BR restores table metadata and is not affected.
- **BR and PITR.** The rule is part of `EngineAttribute` and the tiers are part of partition metadata, so both are restored with the table.

## Test Design

### Functional Tests

- Parsing: valid and invalid counts and units, letter case, extra tokens, signs, fractions, expressions.
- Rule checks: IA only, no `transitions`, supported and rejected partition keys including parenthesized key functions, nonpartitioned tables, date literals on integer RANGE keys.
- Less-than time: UTC, leap years, month ends, every unit, truncation to the second, values out of range.
- Matching: every supported key form, exact boundary equality, `MAXVALUE`, `names_in` before and after an interval rule.
- The period variable: default, GLOBAL scope, zero, values out of range, negative and malformed values, and the atomic after `SET GLOBAL`.
- A fuzz test checks that evaluation does not panic and that `RANGE COLUMNS(DATE)` and `RANGE(TO_DAYS)` give the same result for the same boundary dates.
- SQL integration tests in `tests/integrationtest/t/ddl/storage_class.test` cover CREATE, ALTER, ADD PARTITION, repartitioning, REMOVE PARTITIONING, and the variable.

### Scenario Tests

Unit tests drive the DDL owner's own loop with an injected current time:

- A partition crosses the less_than time and the next round moves it to IA; in the next-generation kernel one TiKV transition is staged.
- A clock that moved back submits nothing, and a partition the rules would move out of IA does not stop the others from moving.
- A job that finishes without closing its done channel is found in the DDL history, and the table is recalculated again.
- No round runs before the system variable cache is loaded.
- A table in restore mode is skipped by rounds, and a queued job that finds the table in restore mode leaves it unchanged; the partition moves once the table returns to normal mode.
- A partition in a READ ONLY database moves to IA, while a user ALTER of the rule there is rejected.
- History lookups for pending jobs stop once the owner context ends.
- With a BDR PRIMARY role, a rejected recalculation job and a `CREATE TABLE` taken into the same batch: the `CREATE TABLE` succeeds.
- While DDL execution is blocked, later rounds do not submit another job for the same table.
- The rule changes between the round and the job; the job does not overwrite it.
- Owner change with `ResignOwner`; the new owner runs a round at once.
- `enable-storage-class` off and a zero period stop rounds.

We also ran the feature on a local next-generation cluster: a partition crossing the boundary in real time with TiKV conversion, owner change, 50 tables crossing in one round with a `+08:00` global time zone, PITR restore into a new keyspace, and the downgrade steps.

### Compatibility Tests

- Recalculation jobs have their own type and an empty query; both job types decode the same args in version 1 and version 2.
- With a node that does not advertise interval support, CREATE TABLE and ALTER TABLE ... ENGINE_ATTRIBUTE with an interval are rejected, including when the owner runs a job that skipped the SQL node check.
- Partition DDL works on a stored rule with an unreachable invalid value and on a string key with a value starting with INTERVAL.
- An owner without this change rejects interval rules with `ErrStorageClassInvalidSpec` and leaves partition tiers unchanged.
- PITR restore keeps the rule and the tiers.

### Benchmark Tests

Matching 8192 `RANGE COLUMNS(DATE)` partitions against an interval rule took about 73 ms in a manual measurement. A round reads metadata from the in-memory schema snapshot and does not touch user data, so DML and queries do not run this code.

## Impacts & Risks

The feature adds no row scan, no new system table, and no new persisted rule format. Each applied job increases the schema version once, like any DDL, so cached plans that depend on the schema version are rebuilt once. The main risks are:

- **Many tables crossing in one round.** Tables partitioned by day can all cross at 00:00 UTC. The round submits one job per table, and the jobs share the general DDL worker pool, so user DDL submitted after them queues behind them. Each job is a short metadata change.
- **Long transactions.** With metadata lock, a job waits for transactions that use the old schema of its table. Jobs of other tables keep running on other workers.
- **Metadata lock off.** An applied recalculation job changes the schema version of its table like a user ALTER, so with `tidb_enable_metadata_lock` off, a transaction that writes the table across that version fails to commit, as it would after the same user ALTER. With metadata lock on, the default, the job waits for such transactions instead.
- **BDR.** Like a user `ALTER ... ENGINE_ATTRIBUTE`, the recalculation job is an unsafe DDL for BDR, so on a cluster with a BDR role it is rejected and each round logs and counts the rejection for every table with crossing partitions. The submitter puts jobs from the DDL queue into one batch, and a rejected job fails its whole batch, so recalculation jobs are submitted in batches of their own and their rejection does not fail user DDL submitted at the same time.
- **Clock.** The less_than time uses the local clock of the node that evaluates the rule, as TTL does: the DDL owner for ALTER and background jobs, the statement's node for CREATE TABLE and ADD or REORGANIZE PARTITION. A user DDL evaluated with a clock that is behind can put a partition near the boundary on Standard; the next round moves it to IA. A clock that is ahead can move a partition to IA before it reaches the boundary, and background recalculation does not move it back; a user ALTER TABLE ... ENGINE_ATTRIBUTE after the clock is corrected, or a `names_in` rule, does.
- **Delay.** A partition can wait up to one period (default 24 hours) plus one check interval (one minute) after it crosses the less_than time before its job is submitted. A round that is still running when the period ends delays the next one, a table whose earlier job is still queued waits until that job finishes, and the job and the TiKV conversion take extra time.
- **Coarse partitions with a short interval.** A partition moves only when all of its rows are older than the less_than time. With monthly partitions and `INTERVAL 7 DAY`, the November partition moves around December 8.

## Investigation & Alternatives

**Scheduling with the TTL timer framework.** The TTL timer framework stores schedules for distributed tasks. Recalculation does not need it: each round is computed from current metadata and the current time, so no schedule or watermark needs to be persisted.

**Submitting one job at a time.** Waiting for each job to finish before submitting the next, as the TiFlash replica status loop does, would keep at most one recalculation job in the DDL queue. But a single long transaction on one table would then stop every table behind it, and data movement is already limited by the TiKV conversion controls. So we submit the jobs of a round at once and keep at most one pending job per table for each owner.

**Recovering pending jobs after an owner change.** A new owner could read the DDL job table to find the recalculation jobs that are still queued. That needs reading and decoding every unfinished job when the owner starts, while the cost it saves is at most one no-op job per table for each owner change, so we do not do it.

## Unresolved Questions

None.

## Future Possibility

If users need finer control, we can add `HOUR` units, which only needs one more entry in the unit table, or evaluate the less_than time in the cluster time zone. Neither is needed by current users, and neither changes the rest of the design.
