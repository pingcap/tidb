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

This document describes `multiSchemaPlanner`, a frontend planning layer inside `pkg/ddl` that replaces the legacy `StmtCtx.MultiSchemaInfo` interception mechanism for `ALTER TABLE` multi-schema changes. By projecting the target table schema and deriving an explicit dependency DAG before building sub-jobs, TiDB supports cross-clause column dependencies (such as adding a column and indexing it in either clause order, chained `AFTER`, and referencing a renamed column) without changing the persisted DDL job format.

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
- **Backend (DDL Owner)**: Executes standard `SubJobs` with zero changes to persisted `model.Job` / `model.SubJob` formats.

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

From each node's read/write sets and name slot claims/releases, `buildGraph` detects write-write conflicts, duplicate name claims, and stale references to dropped/renamed names, and derives four kinds of directed edges:

- **`mscEdgeCreateBeforeUse` (`producer -> consumer`)**: A newly added column must run before any `AFTER`, secondary index, or nonclustered primary key that consumes it.
- **`mscEdgeUseBeforeRename` (`consumer -> renamer`)**: Because the DDL owner backfills indexes before the atomic commit batch publishes a column rename, any index or `AFTER` referencing a renamed column must execute before `RENAME COLUMN`.
- **`mscEdgeReleaseBeforeClaim` (`releaser -> claimer`)**: Captures reuse of a released name slot. Currently rejected in `checkCapabilities` and reserved for future atomic replacement primitives (such as nonclustered primary key or same-name secondary index replacement).
- **`mscEdgeDropForeignKeyBeforeIndex` (`DROP FOREIGN KEY -> DROP INDEX`)** orders each foreign key drop before every index or primary key drop so the owner checks only the remaining constraints.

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

The owner executes the ordered sub-jobs in three stages without changing the persisted job format.

- **Revertible staging** advances new columns to `StateWriteReorganization`, then dependent indexes/PKs backfill using pre-rename column names. `checkPKColumns` accepts `StateWriteReorganization` columns that are explicitly declared `NOT NULL`. `moveAndUpdateHiddenColumnsToPublic` only transitions non-public hidden expression columns to `StatePublic`, preventing an added ordinary column in a mixed expression index from becoming `StatePublic` early. `onCreateForeignKey` stages foreign keys at `StateWriteReorganization` and identifies each by name at publication. On cancellation, `cancelAddForeignKey` lets reverse-order rollback remove a staged foreign key before its supporting index. `discardRevertibleSubJobFailure` discards failed step writes while preserving rollback decisions and the snapshot reset needed to retry a missing reorganization handle.
- **The atomic commit batch** transitions all new columns, indexes, and `RENAME COLUMN` sub-jobs to `StatePublic` in a single KV transaction. For `ModifyTypeRenameOnly`, the owner checks the column ID and clones the current column before applying the new name. This preserves key flags, including `NotNullFlag` for primary keys. `adjustTableInfoAfterModifyColumn` refreshes index column names. `dropForeignKey` defers removal until this batch. When an index drop starts, `checkDropIndex` verifies that remaining foreign keys still have supporting indexes.
- **Post-commit cleanup** advances `DROP` sub-jobs to `StateNone`. `onDropIndex` records each dropped index’s `IsGlobal` flag so delete-range GC targets the correct key space.

## Supported Scope and Boundaries

### Supported Dependencies

- **New ordinary column + secondary / unique / global index** (either clause order), including composite indexes, `FIRST`/`AFTER`, and both Classic and Fast Reorg modes.
- **Mixed expression index + new ordinary column**, e.g. `ADD COLUMN c INT DEFAULT 1, ADD INDEX imix((a + 1), c)`, where the expression references only existing unchanged columns.
- **New `NOT NULL` column + nonclustered `PRIMARY KEY` / `GLOBAL PRIMARY KEY`** (either clause order); nullable new key columns return error 1171.
- **Chained `ADD COLUMN ... AFTER`** in statement order (forward `AFTER` references return `ErrBadField`, matching MySQL).
- **`RENAME COLUMN` + local secondary index, local nonclustered primary key, or `AFTER`** (either clause order).
- **`DROP FOREIGN KEY` + `DROP INDEX`** on its supporting index in either clause order.
- **Foreign key supporting-index replacement** with `DROP INDEX` + `ADD INDEX` under a different name, provided the replacement covers the foreign key.
- **Coexistence with unrelated clauses**, e.g. `MODIFY COLUMN` on an unrelated column in the same statement.

### Unsupported Dependencies and Future Extensions

- **New generated columns (both `VIRTUAL` and `STORED`) as dependency producers or consumers**: Rejected with `dependent generated column`. Allowing an index on a newly added `VIRTUAL` column is unsafe under concurrent online `INSERT`/`UPDATE` because `resolveGeneratedColumns` (`pkg/planner/core/planbuilder.go`) only evaluates `StatePublic` columns, causing `AddRecord` (`pkg/table/tables/tables.go`) to write `OriginDefaultValue` (`NULL`) into writable indexes. Marked with `TODO(joechenrh)` in `checkDependentColumn`.
- **Dependent `CHANGE COLUMN`, renamed generated columns, dependent partial indexes, clustered primary keys or global indexes on renamed columns**: Rejected at edge-level capability gating.
- **Same-name index / nonclustered primary key replacement (`mscEdgeReleaseBeforeClaim`)**: Reserved in the dependency graph for a dedicated follow-up PR that adds owner-side temporary-name backfill and atomic swap semantics.

### Compatibility with MySQL and Previous TiDB Versions

While frontend binding aligns with MySQL 8.0, backend execution remains constrained by TiDB's online DDL state machine, which conservatively retains `ErrOperateSameColumn` when two sub-jobs touch the same column (protecting against concurrent DML encoding mismatches on `MODIFY COLUMN + ADD INDEX`, and also conservatively rejecting `ALTER COLUMN ... SET/DROP DEFAULT` combined with an index or foreign key on the same column).

Excluding three intentional conservative rejections, the supported statement set is a strict superset of previous TiDB versions:

1. **`USING HYPO` in multi-schema changes**: Rejected at statement level because hypothetical indexes mutate session state immediately and cannot be rolled back if a sibling sub-job fails.
2. **Partial index `WHERE` predicate column + `ALTER COLUMN` on the same column**: Now included in column read dependencies and conservatively rejected with `ErrOperateSameColumn` (MySQL has no partial indexes).
3. **`ADD FOREIGN KEY` + `ALTER COLUMN ... SET DEFAULT` on the same column** (when a supporting index already exists): Now included in column read dependencies and conservatively rejected with `ErrOperateSameColumn` to match `ADD INDEX + SET DEFAULT`.

Additionally, combining `READ WRITE` / `READ ONLY` with other clauses when table locks are disabled is now rejected instead of silently dropping preceding sub-jobs.

### Rolling Upgrade Compatibility

Standard upgrades pause DDL. V2 JSON and V1 positional arguments both store `ModifyTypeRenameOnly` in the existing modify-column type field. V1 keeps the type at index 3 of the five-element array.

Older submitters send `ModifyTypeNone`, which the new owner still resolves using the existing modify-column path. Older owners cannot execute `ModifyTypeRenameOnly`, so resume renames after all DDL owners are upgraded.

Older owners support plain `ADD COLUMN + secondary index` and chained `AFTER`. They reject a nonclustered `PRIMARY KEY` on a new column. Mixed expression indexes on a new column rely on `moveAndUpdateHiddenColumnsToPublic` keeping the added column non-public until the atomic commit batch. Use these features only after all DDL owners are upgraded. The same restriction applies to `DROP FOREIGN KEY` with `DROP INDEX` on its supporting index. The new owner defers FK removal until the atomic commit batch, so a failed backfill leaves both objects intact.

## Test Design

- **Planner unit tests (`pkg/ddl/multi_schema_change_planner_test.go`)**: Covers binding, graph construction, conflict/stale-name errors, capability gating, topological ordering, expression projection, hidden-column drop handling, normalized key lengths, and refreshed `baseTable` MV coverage validation.
- **Execution and rollback tests (`pkg/ddl/multi_schema_change_test.go`)**: Covers forward/reverse clause orders, nonclustered PK, global indexes, mixed expression indexes, `RENAME COLUMN` dependencies, duplicate-key and cancellation rollbacks, and both Classic and Fast Reorg modes.
- **Post-backfill concurrent DML tests (`TestMultiSchemaChangeDependencyDML`)**: Deterministically injects concurrent `INSERT`, `UPDATE` (including PK, expression-referenced, renamed, and cross-partition columns), `INSERT ... ON DUPLICATE KEY UPDATE`, and `DELETE` via `beforeRunOneJobStep` at `StateWriteReorganization && !Revertible` across 19 combinations, asserting `FORCE INDEX` == `IGNORE INDEX` and `ADMIN CHECK TABLE`.
- **SQL integration tests (`tests/integrationtest/t/ddl/multi_schema_change.test`)**: Covers end-to-end SQL behavior and error codes.
