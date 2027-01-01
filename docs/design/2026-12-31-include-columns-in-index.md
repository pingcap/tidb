# Included Columns in Secondary Indexes

- Author(s): [dulao5](http://github.com/dulao5)
- Discussion PR: https://github.com/pingcap/tidb/pull/76137
- Tracking Issue: https://github.com/pingcap/tidb/issues/18616

## Table of Contents

* [Introduction](#introduction)
* [Motivation or Background](#motivation-or-background)
* [Detailed Design](#detailed-design)
    * [SQL Syntax](#sql-syntax)
    * [Metadata](#metadata)
    * [Storage Format](#storage-format)
    * [TiKV: Columns That Are Missing in an Entry](#tikv-columns-that-are-missing-in-an-entry)
    * [DDL](#ddl)
    * [DML](#dml)
    * [Planner and Executor](#planner-and-executor)
    * [Compatibility](#compatibility)
* [Test Design](#test-design)
* [Impacts & Risks](#impacts--risks)
* [Investigation & Alternatives](#investigation--alternatives)
* [Unresolved Questions](#unresolved-questions)

## Introduction

This document proposes the `INCLUDE` clause for secondary indexes. The included columns are stored in the value of an index entry, not in its key. A query that only needs the key columns and the included columns is answered from the index, without reading the table.

```sql
CREATE INDEX idx ON orders (customer_id) INCLUDE (status, amount);
CREATE INDEX idx ON orders (customer_id) INCLUDE (*);
```

## Motivation or Background

A secondary index lookup in TiDB reads the index first and then reads one table row for each index entry. The rows are usually in other Regions, so the second step dominates the latency and the cost of queries that return many rows. The usual solution is a covering index, which has all the columns of the query. Today, every column of a covering index has to be a key column. This has several problems, which are worst in tables with many columns:

- The key length limit (`max-index-length`, 3072 bytes by default) and the limit of 16 key parts make many covering indexes impossible.
- Some types, such as `JSON`, `BLOB` and `TEXT` without a prefix length, cannot be key columns.
- A string with a collation is stored twice: the collation key in the index key and the original string in the index value.
- Updating a column that is in the key deletes one entry and inserts another. Updating a column in the value overwrites one entry.
- A unique index cannot cover more columns without changing what it means to be unique.

PostgreSQL, SQL Server and Db2 have `INCLUDE`, and CockroachDB and Spanner have `STORING` for the same purpose.

`INCLUDE (*)` makes an index that covers every query on the table. It is a copy of the table in another order, which is useful for wide tables that are read much more often than they are written.

## Detailed Design

### SQL Syntax

`INCLUDE` is an index option. It can be used wherever a secondary index is defined: `CREATE TABLE`, `CREATE INDEX`, and `ALTER TABLE ... ADD INDEX`.

```sql
INCLUDE (col_name [, col_name] ...)
INCLUDE (*)
```

`INCLUDE (*)` stands for all the columns of the table that can be included, also those that are added later.

Rules:

- The included columns do not count towards the key length limit and the limit of key parts. They do not affect uniqueness, the order of the index, or which ranges can be used.
- An included column cannot be listed twice, and it cannot be a complete key column. It can be a key column that has a prefix length, since the key does not have its complete value.
- A prefix length is not allowed for an included column.
- `INCLUDE` is rejected for primary keys, columnar indexes (vector, full-text, inverted) and multi-valued indexes. A multi-valued index is always followed by a table lookup, so the columns would not be used.
- Vector and geometry columns cannot be included. `INCLUDE (*)` skips them.

`SHOW CREATE TABLE` prints the clause in a feature comment, so that a version without the feature can still create the table, with a normal index:

```sql
KEY `idx` (`customer_id`) /*T![include_index] INCLUDE (`status`,`amount`) */
```

Limitation: if the name of an included column contains `*/`, a version without the feature ends the comment too early and reports a syntax error. TiDB versions with the feature parse the statement correctly.

### Metadata

```go
type IndexInfo struct {
    ...
    Columns        []*IndexColumn // the key columns, as before
    IncludeColumns []*IndexColumn // the columns stored in the value
    IncludeAll     bool           // INCLUDE (*)
}

type IndexColumn struct {
    ...
    AddedLater bool // the column was added to the index after entries were written
    Implicit   bool // added by TiDB, not by the user
}
```

`IndexInfo.Columns` keeps its meaning: the key columns. Several hundred places in TiDB and its tools use it with this meaning (range building, statistics, uniqueness, key encoding). Code that needs to know what an entry stores uses the new method `IndexInfo.EntryColumns()`, which returns the key columns followed by the included columns.

`Implicit` columns exist because of clustered primary keys with strings. The handle in an index entry has only the collation key of such a string, from which the original string cannot be decoded. The original strings are needed to return these columns and to look up the row. TiDB therefore includes them automatically. `SHOW CREATE TABLE` does not print them.

### Storage Format

**There is no new storage format.** An entry of an index with included columns uses the index value layout that TiDB has used since v5.0 for indexes with "restored data" and that TiKV, BR and the other components already read:

```
Key:   tablePrefix | tableID | indexSep | indexID | key columns [ | handle if the index is not unique ]

Value: TailLen | [ CommonHandleFlag | len | common handle ] | [ PartitionIDFlag | partition ID ]
               | row format v2: { column ID -> value } for the key columns and the included columns
               | [ int handle, 8 bytes ]
```

The key is the same as in a normal index. The value differs from existing entries only in two ways, and both are already allowed by the layout:

1. The row part has all key columns and included columns, not only the strings that need restored data. TiKV finds the columns in this part by column ID.
2. The handle is always in the value, also when the index is not unique. The existing decoder in TiKV otherwise assumes that the handle follows the requested columns in the key.

An index with `INCLUDE (*)` always uses this layout, also when all the columns of the table are in the key and nothing is left to include. Otherwise the entries could not be read any more after a column is added.

The entries of indexes without `INCLUDE` do not change. A unit test compares their bytes with entries written before this feature.

The row part is encoded by the same encoder as the table row. An included column therefore has exactly the same bytes in the index and in the table. Several rules for DDL below rely on this.

### TiKV: Columns That Are Missing in an Entry

`ADD COLUMN` does not rewrite the table rows. A row that was written before misses the column, and a reader uses `ColumnInfo.OriginDefaultValue`, the default value at the time of `ADD COLUMN`. This proposal uses the same rule for the entries of an `INCLUDE (*)` index: **a column ID that is missing in an entry has its origin default value**. A `NULL` that was written explicitly is stored in the entry as a `NULL`, so the two cases cannot be mixed up. A later `ALTER COLUMN ... SET DEFAULT` does not change the origin default value.

For a table scan, TiDB sends this value in the field `ColumnInfo.default_val` of the coprocessor request, and TiKV uses it. An index scan has the same field, but TiKV ignores it and returns the error `Unexpected missing column` if a column is missing. TiKV needs one change in `IndexScanExecutor`: if a requested column is missing in the row part, and `default_val` is not empty, use `default_val`; otherwise return the same error as before.

- The protocol and the storage format do not change. The field already exists.
- For queries, TiDB fills the field only for included columns with `AddedLater`. For all other index scans, the request has the same bytes as before.
- Some `ADMIN` statements already fill the field for all columns of an index scan (`ADMIN CHECK INDEX` with a range, `ADMIN CLEANUP INDEX`, and the check of multi-valued indexes). Their results do not change for existing indexes, because the entries that TiKV reads by column ID have all the columns of the index.
- A TiKV without the change returns correct results for indexes in which no column is `AddedLater`. In the other case it returns an error. It never returns wrong data.

### DDL

**Adding an index.** Both backfill methods (transactional and ingest) read the included columns together with the key columns and build complete entries. The temporary index that is used by the ingest method has the same layout, so the merge step does not change. In the temporary entries of a unique index, the value is stored after its length in 2 bytes. Included columns can make the value longer than 65535 bytes, so such values use a new flag and a length of 4 bytes. All other temporary entries have the same bytes as before. For a unique index, the duplicate check compares the handles, because the values of two duplicates can differ.

**ADD COLUMN** only changes metadata. The column is appended to every `INCLUDE (*)` index with `AddedLater`, without rewriting entries. The state in which this happens matters:

| Step | Column | Index | Reason |
| --- | --- | --- | --- |
| 1 | none → delete only | no change | |
| 2 | delete only → write only | **column is appended** | From here, every write stores the column in the entry. |
| 3 | write only → write reorganization → public | no change | All nodes already write the column when the first node can read or set it. |

If the column were appended when it becomes public, a node with the previous schema version could still write an entry without the column, for a row in which another node has already set a value. The entry would then be read with the default value, which is wrong. In step 2, a node in delete only may still write an entry without the column. This is correct, because no node can set a value yet, so the value is the origin default value.

If `ADD COLUMN` is cancelled, the column is removed from the indexes again when it goes back to delete only.

During these steps an `UPDATE` also reads the column that is not public yet, and can read it from the index.

Virtual generated columns are not appended, because their value is not a constant default. They can be included when the index is created, but not by the statement that adds the column: concurrent writes do not compute the column until it is public. In that statement `INCLUDE (*)` skips the column, and naming it in `INCLUDE` is an error, as for key columns.

A statement that modifies a column cannot also create an index that includes it. This is an error for `INCLUDE (*)` too, as for key columns.

**DROP COLUMN** only changes metadata for `INCLUDE (*)` indexes. The column is removed from the index at the step write only → delete only. Its values stay in existing entries and are ignored, because column IDs are not reused. This is what already happens in table rows. A column that is listed explicitly in `INCLUDE (...)` cannot be dropped before the index, like a column of a composite index.

**MODIFY COLUMN** depends on what happens to the table rows:

| Change | Column is in the key | Column is only included |
| --- | --- | --- |
| Metadata only (such as `INT` → `BIGINT`, rename) | metadata only | metadata only |
| Index reorganization (the row stays, the index key changes, such as a new collation) | rebuild the index | metadata only: the entry has the same bytes as the row |
| Full reorganization (the row is rewritten) | rebuild the index | rebuild the index |

**Partitioned tables.** Local and global indexes are supported. `REORGANIZE PARTITION` and similar statements rebuild the indexes as before. `EXCHANGE PARTITION` requires that both tables include the same columns, and that the columns of both tables have the same default value for existing rows, which `ADD COLUMN` sets. This is checked for all columns, because an included virtual column can depend on any of them. Otherwise a row that lacks the column would change its value with the table, while an index entry that was built later has the old value. `CREATE TABLE ... LIKE` creates a table that meets this condition. `AddedLater` is set in both tables if it was set in one of them, because entries can now come from either table.

### DML

An entry has to be rewritten if a key column or an included column changes. An update that changes neither leaves the index untouched, as before. If only an included column changes, the key stays the same, and the entry is overwritten in place.

To delete an entry, TiDB only needs the key columns and the handle. `DELETE` therefore does not read more columns than before.

For a non-unique index, overwriting an entry in place does not add a pessimistic lock, because the row lock already protects it.

### Planner and Executor

- An access path has the list of included columns in addition to its key columns. They are used to decide whether the index covers the query, and which filters can be evaluated on the index before the table lookup. They are never used for ranges, for ordering, or for functional dependencies.
- The scan requests only the included columns that the query needs. When a table lookup is necessary, it requests only the columns that are used in index filters.
- The coprocessor request lists the columns in the order: key columns, included columns, handle, partition ID. This is the order that TiKV expects, because it finds the handle at the end.
- The cost model uses the size of the entry, including the columns that the query does not request, because TiKV reads the complete entry from disk. An index with few included columns is therefore preferred to `INCLUDE (*)` if both cover the query.
- The merge of uncommitted changes (`UnionScan`), index join, index merge, prepared plan cache and cached tables use the same decoding function and need no special rule.
- `ADMIN CHECK TABLE` and the check of mutations before commit compare the included columns with the row. `ADMIN RECOVER INDEX` and `ADMIN CLEANUP INDEX` support the new indexes. `ADMIN CHECK TABLE` reads the key columns from the value of the entry, as it already does for every index whose value has restored data, so it does not find an entry whose key differs from its value. The check of mutations compares the key itself.

### Compatibility

| Component | Effect |
| --- | --- |
| Existing indexes | No change in metadata, entries or requests. |
| TiKV | One small change, described above. Without it, everything works except reading a column that was added later through an `INCLUDE (*)` index, which returns an error. |
| PD | No change. |
| TiFlash | Not affected. It does not replicate normal secondary indexes. |
| TiCDC | Row changes are not affected. In DDL statements, the parser puts the clause in a comment, `/*T![include_index] INCLUDE (...) */`, so MySQL ignores it and creates an index on the key columns only. TiCDC must first update its TiDB parser dependency to a version with this feature, because an older parser cannot parse the clause. |
| BR | Backup and restore copy the entries and the metadata, and keep the column IDs. The SQL that log restore uses to rebuild ingested indexes has the `INCLUDE` clause. |
| Lightning, `IMPORT INTO` | Entries are built by the same code as for `INSERT`. The SQL that adds indexes after the import has the `INCLUDE` clause. |
| Dumpling | Uses `SHOW CREATE TABLE`. |
| Statistics | Only for the key columns, as before. |

**Upgrade.** This proposal assumes that the TiKV change and the TiDB change are in the same release. The standard order of an upgrade is PD, TiKV, TiDB, so every TiKV node has the change before a TiDB node can create such an index. As for other DDL features, the index must not be created before all TiDB nodes are upgraded: an older TiDB node ignores the new metadata and writes entries without the included columns.

**Downgrade.** Drop the indexes with included columns before a downgrade to a version without the feature.

## Test Design

### Functional Tests

- Parser: parse, restore, feature comment, and `include` as an identifier.
- `tablecodec`: encode and decode for each kind of handle, unique and non-unique, missing columns, and unchanged bytes for existing kinds of indexes.
- TiKV: unit test for a missing column with and without `default_val`.
- Planner: covering, index filters, ordering, and the choice between several indexes.
- DDL: write with the current and the previous schema in every state of `ADD COLUMN` and `DROP COLUMN`; the matrix of `MODIFY COLUMN`; rollback.
- Every test ends with `ADMIN CHECK TABLE` and compares the result of the index-only read with the result of a table scan.

### Scenario Tests

A differential test runs the same queries with the index and with a table scan on a real cluster. It uses all column types, and tables with these kinds of handle: `_tidb_rowid`, signed and unsigned integer primary key, clustered string primary key with a case-insensitive collation, clustered composite primary key with a prefix, non-clustered primary key, partitioned table with local and with global indexes.

### Compatibility Tests

- Run the differential test with a TiKV without the change. All queries must return correct results, or the documented error for a column that was added later.
- Generated columns, expression indexes, partial indexes, temporary tables, cached tables, plan cache, index join, index merge, `EXCHANGE PARTITION`, `ON DUPLICATE KEY UPDATE`, `REPLACE`, optimistic and pessimistic transactions.

### Benchmark Tests

Prototype result: one TiKV node, a table with 40 columns and 200,000 rows, 16 threads. The data was in memory and the machine was shared with other processes, so only the ratios are meaningful.

| QPS | `(a)` | `(a, c1, c2, c3)` | `(a) INCLUDE (c1, c2, c3)` | `(a) INCLUDE (*)` |
| --- | --- | --- | --- | --- |
| Read 3 columns of 10 rows | 7,974 | 19,838 | 19,962 | 18,960 |
| Read 3 columns of 1000 rows | 151 | 4,908 | 4,580 | 3,547 |
| `SELECT *` of 1000 rows | 156 | - | - | 955 |
| Insert | 7,522 | 7,616 | 7,357 | 7,354 |
| Update a covered column | 10,328 | 10,204 | 10,323 | 6,381 |
| Average size of an entry (bytes) | 46 | 151 | 105 | 941 |

## Impacts & Risks

- More storage and write traffic. `INCLUDE (*)` stores each row twice, and every update of a row also rewrites the index entry. The update throughput was about 40% lower in the prototype. This has to be documented.
- An entry with large values can reach the limit for the size of a transaction entry (`txn-entry-size-limit`), like the row itself.
- A wrong decision about when a column is missing in an entry would return wrong data. This is why `ADD COLUMN` is tested with writes in every schema state, and why TiKV returns an error if TiDB did not declare that the column can be missing.

## Investigation & Alternatives

**A new version of the index value.** It could be a little smaller. It would need changes in every component that reads index entries, and an old TiKV would misread the entries. The existing layout already has everything that is needed.

**Store the included columns at the end of the key.** This needs no change in the value, but it keeps the limits of the key and makes updates more expensive. For a unique index, it would change the meaning of the index.

**Rewrite the entries in `ADD COLUMN`.** This needs no change in TiKV, but `ADD COLUMN` would take time in proportion to the size of the table.

**Do not cover columns that were added later, and look up the row instead.** This also needs no change in TiKV. The performance of a query with `INCLUDE (*)` would then silently depend on the history of the table. This remains possible as a fallback, because the entries are the same.

**`STORING` as the keyword.** `INCLUDE` is used by more databases, and `INCLUDE` is what users asked for.

## Unresolved Questions

- Should the information schema show the included columns? `SHOW INDEX` and `INFORMATION_SCHEMA.STATISTICS` list only key columns, which is what existing tools expect.
- Should `ALTER TABLE` be able to add an included column to an existing index? Today this needs a new index.
