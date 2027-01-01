# Multi-Schema Change Dependency Planner

- Author(s): [joechenrh](https://github.com/joechenrh)
- Tracking Issue: https://github.com/pingcap/tidb/issues/74537, https://github.com/pingcap/tidb/issues/38897
- Implementation PR: https://github.com/pingcap/tidb/pull/74549
- Supersedes / Extends: [Multi-Schema Change (2022-04-15)](./2022-04-15-multi-schema-change.md)

## Table of Contents

* [Introduction](#introduction)
* [Motivation and Background](#motivation-and-background)
* [Detailed Design](#detailed-design)
    * [Architecture Overview](#architecture-overview)
    * [Stage 1: Three-Step Binding and Target Projection (`bindSpecs`)](#stage-1-three-step-binding-and-target-projection-bindspecs)
    * [Stage 2: Dependency Graph and Conflict Detection (`buildGraph`)](#stage-2-dependency-graph-and-conflict-detection-buildgraph)
    * [Stage 3: Capability Gating (`checkCapabilities`)](#stage-3-capability-gating-checkcapabilities)
    * [Stage 4: Topological Compilation and Validation (`execute`)](#stage-4-topological-compilation-and-validation-execute)
    * [DDL Owner Execution and Atomic Publication](#ddl-owner-execution-and-atomic-publication)
* [Supported Scope and Boundaries](#supported-scope-and-boundaries)
    * [Supported Dependencies](#supported-dependencies)
    * [Unsupported Dependencies and Future Extensions](#unsupported-dependencies-and-future-extensions)
    * [Compatibility with MySQL and Previous TiDB Versions](#compatibility-with-mysql-and-previous-tidb-versions)
    * [Rolling Upgrade Compatibility](#rolling-upgrade-compatibility)
* [Test Design](#test-design)

## Introduction

This document describes `multiSchemaPlanner`, a frontend planning layer inside `pkg/ddl` that replaces the legacy `StmtCtx.MultiSchemaInfo` interception mechanism for `ALTER TABLE` multi-schema changes. By projecting the target table schema and deriving an explicit dependency DAG before building sub-jobs, TiDB supports cross-clause column dependencies (such as adding a column and indexing it in either clause order, chained `AFTER`, and referencing a renamed column) with the existing sub-job encodings.

## Motivation and Background

In the original multi-schema change implementation ([2022-04-15-multi-schema-change.md](./2022-04-15-multi-schema-change.md)), `alterTable` looped over `AlterTableSpec` clauses, invoked single-clause DDL builders against the pre-DDL `infoCache` snapshot, intercepted jobs through `StmtCtx.MultiSchemaInfo`, and checked conflicts using ten `json:"-"` build-only fields on `model.MultiSchemaInfo`.

This design had three structural limitations:

1. **Clauses were blind to each other**: Each builder only saw the original table metadata. Statements like `ALTER TABLE t ADD COLUMN c INT DEFAULT 1, ADD INDEX ic(c)` (or the reverse clause order) failed with `Key column 'c' doesn't exist`, and `RENAME COLUMN` could not be combined with indexes or `AFTER`.
2. **Build state leaked into persisted models**: `model.MultiSchemaInfo` and `StatementContext` carried ten build-only fields that were never persisted.
3. **Hard to extend and duplicated validation**: Foreign-key and materialized-view checks had to reconstruct the effective table shape by re-scanning collected `SubJobs`, and ad-hoc patches for individual dependency cases would fragment validation across builders.

## Detailed Design

### Architecture Overview

MySQL natively supports forward and reverse cross-clause references because `mysql_prepare_alter_table` constructs a single target table definition before resolving indexes and executes the change under a table-level metadata lock. TiDB uses distributed online DDL (F1 asynchronous state machines) and must compile multi-schema changes into independent `SubJobs` that can backfill safely, roll back in reverse order, and publish atomically in a single KV transaction.

`multiSchemaPlanner` splits these responsibilities cleanly:

- **Frontend (`pkg/ddl/multi_schema_change_planner.go`)**: Borrows MySQL's staged target-table projection and derives an explicit DAG over stable object identities (`mscObjKey`), keeping all build state inside `pkg/ddl` via `*multiSchemaBuildCtx` and removing `StmtCtx.MultiSchemaInfo` along with all ten build-only fields from `model.MultiSchemaInfo`.
- **Backend (DDL Owner)**: Executes standard `SubJobs`. Same-name replacements carry an optional name-to-ID map on the parent job.

```text
ALTER TABLE specs
  -> multiSchemaPlanner.prepare(specs)
       1. bindSpecs()         : 3-step binding -> projectedTable + origNames/finalNames
       2. buildGraph()        : conflict checks + directed dependency edges (DAG)
       3. checkCapabilities() : statement-level allow-list + edge-level gating
  -> multiSchemaPlanner.execute(...)
       4. topoSort()          : Kahn sort with lower priority for column renames
          multiSchemaBuildCtx : translate renamed names back to owner-visible names
          validate()          : unified column-limit, FK, and MV coverage checks
          mergeAddIndex()     : preserve ordering before dependent rename sub-jobs
  -> DDL Owner (revertible staging -> atomic commit batch -> post-commit cleanup)
```

### Stage 1: Three-Step Binding and Target Projection (`bindSpecs`)

Existing columns and indexes keep their positive IDs; objects added by the statement receive negative planning-local IDs (`-1, -2, ...`) that never escape into persisted `JobArgs`. Together they form a rename-stable identity `mscObjKey{kind, id}` tracked across two symbol tables: `origNames` (pre-DDL names) and `finalNames` (projected names).

Binding proceeds in three ordered passes aligned with MySQL semantics:

1. **`bindMutations`**: Applies existing-object `DROP`, `RENAME`, `CHANGE`, `MODIFY`, `ALTER COLUMN`, and `ALTER INDEX ... INVISIBLE/VISIBLE` mutations to `finalNames` and `projectedTable`. Exact no-op renames (`RENAME COLUMN a TO a`, exact-case `RENAME INDEX i TO i`) are ignored; case-only `RENAME INDEX i TO I` is retained because it still produces a DDL job. Hidden columns are skipped on `DROP COLUMN` to match `dropColumn`'s visible-column lookup.
2. **`bindAddColumns`**: Inserts `ADD COLUMN` clauses in statement order and recomputes column offsets. An `AFTER` clause can only reference columns already present or added by an earlier clause (so `ADD d INT AFTER c, ADD c INT` fails with `ErrBadField`, matching MySQL).
3. **`bindReferences`**: Resolves column references in `ADD INDEX`, `ADD PRIMARY KEY`, `ADD FOREIGN KEY`, generated-column expressions, partial-index `WHERE` predicates, and `MODIFY`/`CHANGE ... AFTER` against `finalNames`. Because all column additions and renames are already bound, indexes can appear before or after the columns they reference.

### Stage 2: Dependency Graph and Conflict Detection (`buildGraph`)

From each node's read/write sets and name slot claims/releases, `buildGraph` detects write-write conflicts, duplicate name claims, and stale references to dropped/renamed names, and derives four kinds of directed edges.

- **`mscEdgeCreateBeforeUse` (`producer -> consumer`)**: A newly added column must run before any `AFTER`, secondary index, or nonclustered primary key that consumes it.
- **`mscEdgeUseBeforeRename` (`consumer -> renamer`)**: Because the DDL owner backfills indexes before the atomic commit batch publishes a column rename, any index or `AFTER` referencing a renamed column must execute before `RENAME COLUMN`.
- **`mscEdgeReleaseBeforeClaim` (`releaser -> claimer`)**: Captures reuse of a released name slot. For same-name secondary indexes and nonclustered primary keys, this edge orders the drop before the add in both SQL clause orders. Other name reuse remains unsupported.
- **`mscEdgeOrder`** orders execution and collection without additional capability checks.
  - `DROP FOREIGN KEY -> DROP INDEX` places each foreign key drop before every index or primary key drop so the owner checks only the remaining constraints.
  - `DROP INDEX -> DROP COLUMN` puts an explicit index drop before a drop of its column. Both operations can transition the same index. The explicit drop must see it in public state and finish cleanup before the column drop removes its indexes.
  - Column definitions precede `CONVERT TO` so the planner checks the complete column types before skipping a conversion. Charset and collation options retain their statement order.

### Stage 3: Capability Gating (`checkCapabilities`)

Capability checks are split into two granularities so unrelated clauses are not penalized by a dependency elsewhere in the same statement:

- **Statement-level allow-list (`checkSpecCapability`)**: Rejects unsupported clauses before compilation (e.g., partition management, `TTL`, `PLACEMENT`, `USING HYPO`, masking policies, `AFFINITY_POLICY`, combined `READ WRITE` / `READ ONLY`), ensuring every allowed builder collects jobs exclusively through `e.submitOrCollect(bctx, ctx, w)` with zero standalone job escapes.
- **Edge-level gating**: Validates only the endpoints of each dependency edge. Unrelated clauses (such as `MODIFY COLUMN u BIGINT` alongside `ADD COLUMN c INT, ADD INDEX ic(c)`) remain allowed.

### Stage 4: Topological Compilation and Validation (`execute`)

- **Topological sort (`topoSort`)** returns the original order directly when there are no edges. Otherwise, Kahn's algorithm uses `sortPriority` to defer ready column renames behind other ready clauses so indexes can backfill using the original names. Statement order breaks ties.
- **Column projection (`collect`)** applies the definition from each `ActionModifyColumn` to the projected table so later clauses see updated attributes such as nullability. The projected column keeps its ID, offset, state, and final name.
- **Owner-name translation (`multiSchemaBuildCtx`)**: Translates projected column names back to pre-rename names using `resolvePreRenameColumn`, `resolvePreRenamePosition`, and `resolvePreRenameIndexParts` without mutating the original AST, and tracks newly added index names so anonymous expression indexes cannot collide.
- **Order-preserving `mergeAddIndex`**: Merges multiple `ActionAddIndex` sub-jobs into a single backfill job; when a dependent `ActionModifyColumn` (`RENAME COLUMN`) follows, the merged job is placed before it rather than appended to the end.
- **Submission-time validation (`validate`)**: Refreshes `projectedTable.Indices` against the latest `baseTable` at submission (pruning concurrently dropped indexes and syncing both `State` and `Invisible` for retained indexes), normalizes full-width char prefix lengths via `normalizeIndexColumnLength`, and validates column limits, foreign keys (including incoming parent-table FK projections), and materialized-view `MIN`/`MAX` covering indexes in one place.

### DDL Owner Execution and Atomic Publication

The owner executes the ordered sub-jobs in three stages.

- **Revertible staging** advances new columns to `StateWriteReorganization`, then dependent indexes/PKs backfill using pre-rename column names. `checkPKColumns` accepts `StateWriteReorganization` columns that are explicitly declared `NOT NULL`. `moveAndUpdateHiddenColumnsToPublic` only transitions non-public hidden expression columns to `StatePublic`, preventing an added ordinary column in a mixed expression index from becoming `StatePublic` early. `onCreateForeignKey` stages foreign keys at `StateWriteReorganization` and identifies each by name at publication. On cancellation, `cancelAddForeignKey` lets reverse-order rollback remove a staged foreign key before its supporting index. `discardRevertibleSubJobFailure` discards failed step writes while preserving rollback decisions and the snapshot reset needed to retry a missing reorganization handle.
- **The atomic commit batch** transitions all new columns, indexes, and `RENAME COLUMN` sub-jobs to `StatePublic` in a single KV transaction. For `ModifyTypeRenameOnly`, the owner checks the column ID and clones the current column before applying the new name. This preserves key flags, including `NotNullFlag` for primary keys. `adjustTableInfoAfterModifyColumn` refreshes index column names. `dropForeignKey` defers removal until this batch. When an index drop starts, `checkDropIndex` verifies that remaining foreign keys still have supporting indexes.
- **Post-commit cleanup** advances `DROP` sub-jobs to `StateNone`. `onDropIndex` records each dropped index’s `IsGlobal` flag so delete-range GC targets the correct key space.

## Supported Scope and Boundaries

### Supported Dependencies

- **New ordinary column + secondary / unique / global index** (either clause order), including composite indexes, `FIRST`/`AFTER`, and both Classic and Fast Reorg modes.
- **Mixed expression index + new or renamed ordinary key column** (either clause order). For example, `ADD COLUMN c INT DEFAULT 1, ADD INDEX imix((a + 1), c)` and `RENAME COLUMN b TO x, ADD INDEX imix((a + 1), x)` are supported. Expressions may reference only existing, unchanged columns.
- **New `NOT NULL` column + nonclustered `PRIMARY KEY` / `GLOBAL PRIMARY KEY`** (either clause order); nullable new key columns return error 1171.
- **`ADD COLUMN` + `CONVERT TO CHARACTER SET`** works in either order. If the same statement indexes the new column, the planner rejects conversions that would change its charset or collation because index backfill runs first.
- **Chained `ADD COLUMN ... AFTER`** in statement order (forward `AFTER` references return `ErrBadField`, matching MySQL).
- **`RENAME COLUMN` + secondary index, nonclustered primary key, or `AFTER`** (either clause order). On partitioned tables, both index types can be `GLOBAL` when renaming a non-partition-key column.
- **`DROP FOREIGN KEY` + `DROP INDEX`** on its supporting index in either clause order.
- **Index replacement** supports `DROP INDEX ix, ADD INDEX ix(b)` and `DROP PRIMARY KEY, ADD PRIMARY KEY(b) NONCLUSTERED` in either order. A replacement must preserve required foreign key and materialized view coverage.
- **Expression index coverage** uses the complete projected key. Each generated hidden column gets a private negative ID, a public state and an offset after the projected columns. For example, `j(a, (b + 1), c)` can cover a foreign key or MIN/MAX grouping on `a`. An expression on `a` alone cannot. Hidden columns count toward the total column limit and stay excluded from the visible column count.
- **Default changes** can accompany index or foreign key additions and removals, partial predicates and visibility changes. A default changes neither existing keys nor the type used to validate references.
- **Coexistence with unrelated clauses**, e.g. `MODIFY COLUMN` on an unrelated column in the same statement.

### Unsupported Dependencies and Future Extensions

- **New generated columns (both `VIRTUAL` and `STORED`) as dependency producers or consumers**: Rejected with `dependent generated column`. Allowing an index on a newly added `VIRTUAL` column is unsafe under concurrent online `INSERT`/`UPDATE` because `resolveGeneratedColumns` (`pkg/planner/core/planbuilder.go`) only evaluates `StatePublic` columns, causing `AddRecord` (`pkg/table/tables/tables.go`) to write `OriginDefaultValue` (`NULL`) into writable indexes. Marked with `TODO(joechenrh)` in `checkDependentColumn`.
- **Dependent `CHANGE COLUMN`, renamed generated columns, dependent partial indexes or clustered primary keys**: Rejected at edge-level capability gating.
- **Same-name expression index replacement** is unsupported when both indexes use expressions. Hidden column names identify the owning index during `RENAME INDEX` and must coexist during backfill.
- **Clustered primary key replacement** would change row handles and remains unsupported.

### Compatibility with MySQL and Previous TiDB Versions

The planner keeps `ALTER COLUMN ... SET/DROP DEFAULT` as a writer. A second default change, drop, modification, change or rename of that column still conflicts. Secondary index and foreign key reads can proceed. Adding a primary key on the same column conflicts because it can make a null default invalid. Type changes paired with index reads still raise `ErrOperateSameColumn` because concurrent DML could encode the wrong keys.

Hypothetical indexes remain unsupported because their session state cannot be rolled back on sibling failure.

Additionally, combining `READ WRITE` / `READ ONLY` with other clauses when table locks are disabled is now rejected instead of silently dropping preceding sub-jobs.

### Replacement lifecycle

The parent job persists the original index ID by lowercase name in `MultiSchemaInfo.ReplacedIndexes`. Each proxy uses the same mapping, including after merging secondary index additions. The owner builds the replacement under a staging name derived from the job and original index IDs. The original remains public. DML maintains the writable indexes using their distinct physical IDs. Cancellation resolves the staged name and rollback removes only staged data.

In the atomic batch the old index becomes write-only. Publication exchanges the names and transfers primary key flags. Cleanup follows the original ID through delete-only and delete-reorganization and schedules its keys for deletion. The new public index retains its backfilled ID.

### Rolling Upgrade Compatibility

Standard upgrades pause DDL. V2 JSON and V1 positional arguments both store `ModifyTypeRenameOnly` in the existing modify-column type field. V1 keeps the type at index 3 of the five-element array.

Older submitters send `ModifyTypeNone`, which the new owner still resolves using the existing modify-column path. Older owners cannot execute `ModifyTypeRenameOnly`, so resume renames after all DDL owners are upgraded.

Older owners support plain `ADD COLUMN + secondary index` and chained `AFTER`. They reject a nonclustered `PRIMARY KEY` on a new column. Mixed expression indexes on a new column rely on `moveAndUpdateHiddenColumnsToPublic` keeping the added column non-public until the atomic commit batch. Use these features only after all DDL owners are upgraded. The same restriction applies to `DROP FOREIGN KEY` with `DROP INDEX` on its supporting index. The new owner defers FK removal until the atomic commit batch, so a failed backfill leaves both objects intact.

Existing jobs omit the optional replacement map and retain ordinary name lookup. Same-name replacement requires all owners to understand the parent replacement map in both V1 and V2. Partial indexes require an owner that understands the predicate. V1 adds a trailing list of predicates only for jobs containing partial indexes, aligned with index order after merging. V2 already stores the predicate on each index argument.

## Test Design

- **Planner unit tests (`pkg/ddl/multi_schema_change_planner_test.go`)**: Covers binding, graph construction, conflict/stale-name errors, capability gating, topological ordering, expression projection, hidden-column drop handling, normalized key lengths, and refreshed `baseTable` MV coverage validation.
- **Execution and rollback tests (`pkg/ddl/multi_schema_change_test.go`)**: Covers forward/reverse clause orders, nonclustered PK, global indexes, mixed expression indexes, `RENAME COLUMN` dependencies, duplicate-key and cancellation rollbacks, and both Classic and Fast Reorg modes.
- **Post-backfill concurrent DML tests (`TestMultiSchemaChangeDependencyDML`)**: Deterministically injects concurrent `INSERT`, `UPDATE` (including PK, expression-referenced, renamed, and cross-partition columns), `INSERT ... ON DUPLICATE KEY UPDATE`, and `DELETE` via `beforeRunOneJobStep` at `StateWriteReorganization && !Revertible`, asserting `FORCE INDEX` == `IGNORE INDEX` and `ADMIN CHECK TABLE`.
- **SQL integration tests (`tests/integrationtest/t/ddl/multi_schema_change.test`)**: Covers end-to-end SQL behavior and error codes.
