# Design: SPFresh Vector Index Stored Columns and Filter Pushdown

* Related modules: `pkg/parser`, `pkg/planner`, `pkg/ddl`, `pkg/executor`, `pkg/meta/model` (TiDB) and `components/spfresh`, `components/cloud_worker` (TiKV).
* Status: proposed design for the current `spfresh` branches. This document intentionally assumes there is no production compatibility burden yet: there is no old on-disk data format to preserve, and no mixed old/new index layout support is required.

## 1. Introduction

SPFresh is the in-KV-store fresh vector index used by the Ultra / cloud-engine storage path. It serves ANN queries such as:

```sql
SELECT *
FROM items
ORDER BY VEC_COSINE_DISTANCE(embedding, ?)
LIMIT 10;
```

Real workloads nearly always add scalar predicates:

```sql
SELECT id
FROM items
WHERE tenant_id = 7
  AND country = 'US'
ORDER BY VEC_COSINE_DISTANCE(embedding, ?)
LIMIT 10;
```

Today, both TiDB and TiKV have pieces of filter-request pushdown, but the
cross-repo contract is still incomplete: stored payload production,
handle-derived binding, and MinMax pruning need one consistent design.
The previous single-column `WITH FILTER (...)` design also overfit the initial
integer-only representation and pushed too much type-specific logic into a
dedicated `FilterValue` ABI.

This design replaces that model with a more general one:

* a SPFresh vector index may declare `STORING (col_1, col_2, ...)`;
* SPFresh leaf values persist the encoded values of those stored scalar columns alongside the RaBitQ vector payload;
* a query may use the SPFresh vector index only when every result-eligibility predicate references only filter-available columns and is evaluable by TiKV's expression engine;
* during search, SPFresh evaluates the full predicate in TiKV before rough ANN
  distance work;
* a versioned MinMax module may conservatively prune leaf partitions before
  row-level evaluation.

The pruning decision is only an optimization: any leaf not proved impossible
still runs the complete row predicate. The persisted MinMax metadata is,
however, part of the partition-image integrity contract. If the authoritative
stored schema has any MinMax-capable column, every leaf partition image must
atomically contain a decodable, schema-compatible MinMax value. Missing,
malformed, or unsupported-version metadata is deterministic corruption and
fences the index generation through `NeedsRebuild`; it never falls back to row
filtering. The first release deliberately has no summary-family registry,
descriptor set, or multi-family envelope.

SPFresh search remains bounded. If the predicate is more selective than the configured search budget, returning fewer than `LIMIT` rows is acceptable.

## 2. Goals and non-goals

**Goals**

* Replace `WITH FILTER (...)` with `STORING (...)` on `USING SPFresh` vector indexes.
* Allow multiple stored scalar columns per SPFresh index.
* Store those columns directly in SPFresh leaf payloads using TiDB/TiKV row-value encoding instead of a bespoke single-column scalar ABI.
* Use the stored columns to determine whether a query is eligible to use SPFresh.
* Reuse TiKV's expression engine for row-level predicate evaluation instead of maintaining a separate hand-written compare implementation.
* Use one versioned MinMax module to conservatively prune partitions for the
  supported stored-column domains.
* Keep search bounded: no widening/retry loop is required to force-fill `LIMIT`.
* Preserve the existing vector-only SPFresh model when no `STORING (...)`
  clause is declared.

**Non-goals**

* No backward-compatibility mode for old leaf payloads, old metadata, or old request shapes.
* No attempt to make `STORING` columns act as a general covering-index projection feature in this change.
* No support for using SPFresh when any result-eligibility predicate references a column that is neither stored nor losslessly derivable from the row handle already carried by the SPFresh leaf key.
* No promise that every stored-column type supports partition pruning;
  row-level prefilter is the universal correctness mechanism.
* No generic summary-family framework or second pruning algorithm in the first
  release.
* No strict elimination or version selection of stale stored-column sidecars
  across temporary split-family duplicates in this iteration. Section 10.2
  records the resulting known correctness defect.
* No `SET` stored columns or row-level `SET` predicate evaluation in the first
  release. TiDB DDL and TiKV persisted-config validation both reject `SET`;
  enabling it requires complete datum decode and expression-engine support in
  both repositories.

An SPFresh index may declare zero stored columns. The design distinguishes three
states that must not be inferred from one another:

| Stored-column state | Leaf sidecar | MinMax metadata |
| --- | --- | --- |
| no stored columns | empty and valid | absent and never read |
| stored columns, none MinMax-capable | required and complete | absent and never read |
| at least one MinMax-capable stored column | required and complete | required on every leaf image; read only for a usable predicate |

In particular, stored-payload presence is governed only by whether
`StoredColumnIDs` is empty. MinMax capability independently determines whether
the partition image must contain summary metadata; there is no optional or
unavailable persisted state for a summary-capable schema.

### 2.1 Target contract and implementation status

This document defines the release target, not a statement that every branch
implementation already satisfies it. The current `spfresh` branches already
contain `STORING`, combined leaf payloads, initial stored/integer-handle
binding, batched row filtering, and an initial MinMax representation. Before
the feature is enabled for general use, the implementation must additionally
close the following contract gaps:

* derive and send the complete origin-default and integer-handle schemas;
* carry statement evaluation context and filter diagnostics in official
  `tipb` used by both repositories;
* recursively validate all expression bindings and field types;
* require and type-check complete sidecars at every leaf-production seam;
* implement generation-fenced corruption handling and non-retryable terminal
  responses;
* keep MinMax loading request-driven, enforce its partition-image invariant,
  and validate mutable cache entries regardless of `read_only`;
* publish and consume the aligned index/base checkpoint described in Section
  10.

The rollout and tests in Sections 12 and 13 are gates for that target.

## 3. User-facing SQL model

### 3.1 Syntax

```sql
CREATE TABLE items (
    id         BIGINT PRIMARY KEY,
    embedding  VECTOR(768) NOT NULL,
    tenant_id  BIGINT NOT NULL,
    country    VARCHAR(2) NOT NULL,
    created_at DATETIME NOT NULL,
    VECTOR INDEX vidx USING SPFRESH ((VEC_COSINE_DISTANCE(embedding)))
        STORING (tenant_id, country, created_at)
);
```

`STORING (...)` is only valid on `USING SPFresh` vector indexes.

The clause is optional. Omitting it creates an SPFresh index with no stored
columns. Such an index retains the vector-only leaf layout, may still filter on
eligible handle-derived columns, and does not maintain MinMax.

The clause means:

* the listed columns are persisted in SPFresh leaf payloads;
* predicates over these columns may use the SPFresh vector path without extra row-handle decoding;
* MinMax-capable stored columns may participate in request-driven partition pruning.

SPFresh leaf rows also already carry the base-table row handle in the leaf key.
Therefore the filterable-column set is slightly wider than `STORING (...)`:

* `STORING (...)` columns are persisted in the leaf value payload;
* some primary-key / handle columns are implicitly filterable because TiKV can reconstruct them directly from the leaf key's `handle_bytes`.

### 3.2 Query eligibility

A query may use the SPFresh vector index only if:

1. the query shape is otherwise eligible for SPFresh vector search, and
2. every predicate that can change result eligibility references only filter-available columns, and
3. the full predicate can be compiled into a TiKV-evaluable expression, and
4. the full predicate contains no correlated, mutable, or side-effecting
   expression, and
5. the request contract carries every evaluation property required by the
   expression.

For this design, a column is filter-available if it is one of:

* a column listed in `STORING (...)`;
* an integer primary-key / handle column that TiKV can decode directly from
  `handle_bytes`.

No common-handle component is implicitly filter-available; common-handle
primary-key predicates require an explicit `STORING (...)` entry in this
release.

If any result-eligibility predicate references a column outside that set, SPFresh is not used.

Examples:

```sql
-- `tenant_id` and `country` are both stored -> eligible
SELECT id
FROM items
WHERE tenant_id = 7 AND country = 'US'
ORDER BY VEC_COSINE_DISTANCE(embedding, ?)
LIMIT 10;

-- `status` is not stored -> not eligible
SELECT id
FROM items
WHERE tenant_id = 7 AND status = 'active'
ORDER BY VEC_COSINE_DISTANCE(embedding, ?)
LIMIT 10;

-- clustered int PK is already carried in handle_bytes -> eligible
SELECT id
FROM items
WHERE id > 1000
ORDER BY VEC_COSINE_DISTANCE(embedding, ?)
LIMIT 10;

-- common-handle PK predicates require explicit STORING in this release.
SELECT id
FROM items
WHERE pk_col = 'customer-42'
ORDER BY VEC_COSINE_DISTANCE(embedding, ?)
LIMIT 10;
```

This rule is intentionally strict. SPFresh must never run on only a subset of the full result-eligibility predicate, because bounded ANN search plus later SQL filtering could otherwise drop valid top-k rows.

`STORING (...)` is not the entire filterable-column set. The SPFresh leaf key
already carries `handle_bytes`, and the executor reconstructs some output
columns from `row.HandleBytes` in `pkg/executor/pkdb_spfresh_vector_search.go`.
The filter admission rule uses the same semantic boundary:

* integer handle columns are implicitly available;
* common-handle primary-key columns are not implicitly available;
* all other columns still require `STORING (...)`.

## 4. End-to-end overview

```
        SQL: ... WHERE p(filter_available_cols) ORDER BY VEC_DIST(vec, ?) LIMIT k
         |
  [TiDB] parser / AST        -- USING SPFRESH ... STORING (c1, c2, ...)
         ddl                 -- persist stored-column metadata; build payload = rabitq | stored cols
         planner             -- validate full predicate uses only filter-available cols
         executor            -- send tipb.Expr + stored/handle column bindings to /spfresh/search
         |
  [TiKV] cloud_worker       -- compile tipb.Expr with tidb_query_expr
         spfresh            -- search leaf partitions
                              * request-driven MinMax partition pruning
                              * row-level prefilter using stored-column values plus handle-derived values
                              * rough ANN only for matching rows
                              * bounded result budget (< LIMIT allowed)
```

The core change is that filter execution is no longer a special single-column scalar subsystem. Instead:

* stored columns are part of the leaf payload ABI,
* the planner's admission rule is based on filter-available column coverage, and
* the worker evaluates the pushed predicate using TiKV's existing expression engine.

## 5. Metadata and protocol contract

### 5.1 Logical index metadata

`VectorIndexInfo` changes from a single optional `FilterColumn` to a stored-column list.

Conceptually:

```go
type VectorIndexInfo struct {
    Kind           VectorIndexKind
    Dimension      uint64
    DistanceMetric DistanceMetric
    SearchConfig   *SPFreshVectorSearchConfig
    StoredColumnIDs []int64
}
```

Requirements:

* Stored columns must be real table columns, not generated expressions.
* The list order is persisted and defines the on-disk payload order.
* Duplicate stored columns are rejected at DDL time.
* An empty list is valid and means that leaf rows carry no stored-column
  sidecar.
* TiDB derives each stored column's field type and immutable create-time
  origin-default contract from the current `TableInfo` at planner and
  control-plane request boundaries; the index metadata does not cache them.
* For non-common-handle tables, the trusted integer handle column is derived
  from table metadata at planner and control-plane request boundaries. It is
  the primary-key column for `PKIsHandle` tables and `ExtraHandleID`
  (`_tidb_rowid`) otherwise.

The persisted stored-column metadata is the single source of truth for:

* build/backfill payload encoding,
* search-time payload decoding,
* stored-column planner admission checks, and
* stored-column expression input schema together with the table column
  metadata in the same `TableInfo` snapshot.

The handle-column schema is not part of `StoredColumnIDs` and does not duplicate
the handle into the leaf value. TiDB derives the schema from `TableInfo` and
sends it in build/search requests so TiKV can validate handle-derived inputs
without trusting the expression binding alone.

### 5.2 Persisted TiKV index config

The stored-column list cannot live only in TiDB planner metadata.

The current TiKV open path persists a logical `IndexConfig` value, converts it
into `IndexInitConfig`, and uses the raw config bytes as part of index identity
when reusing an in-process index. Concretely, this happens in:

* `components/cloud_worker/src/spfresh/runtime/config.rs`
* `components/cloud_worker/src/spfresh/runtime/open.rs`
* `components/spfresh/src/index_manager/mod.rs`

Therefore the TiKV-persisted SPFresh index config must also carry the ordered
stored-column schema.

Conceptually:

```go
type VectorIndexInfo struct {
    StoredColumnIDs []int64
}

type WorkerStoredColumnSchema struct {
    ColumnID          int64
    FieldType         []byte
    OriginDefaultValue optionalBytes
}
```

TiDB persists only `StoredColumnIDs`; when emitting a bootstrap or build-init
manifest, it derives `WorkerStoredColumnSchema` from the current `ColumnInfo`
in the same `TableInfo` snapshot. `OriginDefaultValue` is the optional complete
encoded datum to use when the column is physically absent. A present value may
itself encode SQL `NULL`; absence means
physical absence is an invariant error. This avoids conflating an encoded SQL
`NULL` with the absence of a legal origin-default value.

Requirements:

* the persisted config keeps stored columns in the same declared order as `VectorIndexInfo.StoredColumnIDs`;
* the persisted config carries the field-type information TiKV needs to bind `tidb_query_expr`,
  derived by TiDB from table metadata when emitting worker manifests;
* the persisted config carries the optional encoded origin-default value needed
  to materialize physically absent columns with the same semantics as a TiKV
  table scan; TiDB derives it from the column's origin-default semantics rather
  than from a later mutable default;
* the config carries the trusted integer handle column ID and field type when
  handle-derived filtering is available, including `ExtraHandleID` for
  `_tidb_rowid`;
* MinMax derives its supported column set from this authoritative schema at
  index open; no summary descriptor is persisted;
* the same schema is carried through create-table bootstrap and `/spfresh/build` init so TiKV can persist a complete `IndexConfig` before search or incremental maintenance starts.

Worker-manifest `FieldType` is encoded as the protobuf bytes produced by the pinned shared
`tipb` revision. This representation is intentionally not given a separate
SPFresh version or canonicalization layer. TiKV compares raw persisted config
bytes for index identity, so a byte-shape change is an index-config change and
may produce `ConfigMismatch` until the index is reopened or recreated. This is
accepted because this design has no old-data or mixed-version compatibility
requirement. TiDB and TiKV must nevertheless use the same official `tipb`
revision so request binding and persisted schema interpretation agree.

TiKV also persists an opaque `IndexGeneration` token alongside logical index
readiness metadata. A bootstrap or rebuild creates a new non-reused token; the
token is not part of the leaf ABI or SQL metadata. This token alone identifies
the incarnation for a corruption compare-and-set. Raw `IndexConfig` is fixed
within a generation. The existing `AppliedBaseTs` field becomes
`IndexCheckpoint.base_ts`; it is not a second independently mutable watermark
or generation identity. A detector may transition `Ready -> NeedsRebuild` only
if the persisted token still equals the token it opened.

### 5.3 Search request and proto contract

The search request remains `tipb.SPFreshSearchRequest`, but its filter fields
change semantics from "one configured filter column" to "full predicate over the
filter-available column set".

The request contract is:

* `filter_expr` carries the pushed predicate;
* TiDB rewrites every `ColumnRef` in `filter_expr` into a dense zero-based local offset space;
* `filter_expr_columns[offset].column_id` maps that local offset back to one filter-available base-table column ID;
* `filter_expr_columns` order is therefore the filter-expression schema order, not necessarily the full `STORING (...)` declaration order;
* `eval_context` carries the statement time zone, explicit normalized
  truncate/overflow/date/division semantics, remaining warning-detail capacity,
  division precision increment, and the session `max_allowed_packet` used when
  TiDB admitted and encoded the expression;
* TiKV resolves each `column_id` either against the stored-column schema in the opened index config or against the request's explicitly declared handle-derived column bindings, then builds evaluation columns in that local offset order;
* column types are not redefined ad hoc inside TiKV; stored-column types come from the opened index config, while handle-derived column types must be carried in request-visible binding metadata because `tidb_query_expr` needs an input `FieldType` schema for every `ColumnRef`.
* TiKV recursively validates every expression `ColumnRef` against its resolved
  binding schema before compiling the expression; validation includes local
  offset, source, column identity, evaluation type, unsignedness, collation,
  decimal, and other flags that affect evaluation.

The statement evaluation context is part of predicate semantics, not an
optional optimization hint. TiDB sends an IANA time-zone name when available,
plus the effective offset needed for fixed-offset sessions and explicit
truncate, overflow, zero-date, invalid-date, strict-mode, and division-by-zero
semantics. It also sends `max_allowed_packet`, because string-producing
functions can change predicate truth by returning `NULL` when their result
would exceed that session limit. Raw TiDB/TiKV bitsets are not sent. TiKV
validates `max_allowed_packet` against the TiDB system-variable range and
rejects malformed context and unknown protobuf fields rather than silently
evaluating with incomplete semantics, UTC, or worker-local defaults. Packet
overflow follows TiDB error code 1301 semantics: return `NULL` plus a warning
when truncate handling permits it, otherwise return an evaluation error.

Filter evaluation warnings are part of the response contract. The response
uses the same diagnostic shape as TiKV coprocessor responses:

```text
repeated tipb.Error warnings
int64 warning_count
```

`warning_count` is the total number generated while evaluating the filter;
`warnings` contains the first `eval_context.max_warning_count` details in
evaluation order. TiDB sets that limit to the smaller of the current statement
context's remaining detail capacity and the SPFresh protocol cap, initially 64.
This keeps response size predictable even when one expression generates a
warning for every evaluated row. TiDB validates that
`warning_count >= len(warnings)`, appends the detailed warnings using the
standard TiKV error-code conversion, and adds undisclosed warnings only to the
statement's logical warning count. This follows TiDB/MySQL diagnostic semantics:
`SHOW COUNT(*) WARNINGS` reports the logical total while `SHOW WARNINGS` returns
only retained details, so the count may exceed the number of returned rows.

Warnings are generated for actual leaf-row predicate evaluations in SPFresh
search order; they are not restricted to rows that survive ANN selection or
exact rerank. This matches the executed pushdown work and does not invent a
second post-search evaluation. TiDB appends diagnostics only after accepting one
successfully decoded response, so an endpoint retry cannot append warnings from
an abandoned attempt or duplicate the accepted response's warnings.
If leaf evaluation becomes parallel, the worker restores logical traversal and
row order before emitting warning details; scheduling order is not exposed as
SQL diagnostic order.

The stable protocol is defined by one pinned private-fork `tipb` revision shared
by TiDB and TiKV. It contains `filter_expr`, `filter_expr_columns.source`,
`filter_expr_columns.field_type`, the statement `eval_context`, and the response
warning fields. Generated types on both sides come from that same revision.
Common-handle component binding is deliberately absent from this protocol and
therefore remains outside the eligibility model described in Section 5.4.

The binding rule must stay explicit because `ColumnRef` itself also carries an
index field. The contract in this design is:

* TiDB rewrites all pushed `ColumnRef.index` values to dense local offsets `0..N-1`;
* `filter_expr_columns[offset]` describes the base-table column bound to that local offset;
* TiKV must not interpret the original pre-rewrite column offsets.

The current `filter_expr_columns` shape is sufficient for stored-column and
integer-handle predicates. For each local offset, TiKV can learn:

* the base-table `column_id`,
* whether the source is `stored` or `handle`,
* the `FieldType` to expose in the `tidb_query_expr` input schema.

This is intentionally insufficient for common-handle predicates.

### 5.4 Handle-derived filter binding

Integer handles are the only handle-derived filter source in this release:

* TiDB marks the binding as `source = Handle`;
* the binding carries the base-table column ID and `FieldType`;
* TiKV verifies source, column ID, and complete request `FieldType` against the
  table-derived handle-column schema carried by the build/search request;
* TiKV decodes the entire `handle_bytes` value under the request's signed or
  unsigned field type and exposes it at the requested local offset.

Common-handle component binding is not designed in this release. Common-handle
PK predicates require explicit `STORING (...)` like ordinary scalar columns.

## 6. Leaf payload ABI

### 6.1 Layout

Interior partition values are unchanged: they still store only child-centroid vectors.

Leaf partition values become:

```
leaf value := rabitq_payload | stored_columns_payload
```

Where:

* `rabitq_payload` is the existing SPFresh RaBitQ leaf encoding;
* `stored_columns_payload` encodes the stored-column values in the persisted stored-column order.

Because compatibility is not required, there is no need for an old/new mixed decode mode. The new leaf layout becomes the only supported SPFresh payload ABI for indexes that declare `STORING (...)`.
Indexes with no stored columns keep an empty stored payload and permit the
existing vector-only insert APIs. Indexes with one or more stored columns require
a complete sidecar on every leaf insert, upsert, rebuild, and reconstructing
fixup, regardless of whether any stored type is MinMax-capable. Empty or
malformed required sidecars are index-consistency errors; they must never be
interpreted as predicate matches.
The combined leaf value is treated as the stable per-row payload, so leaf
split/merge code may continue to move it opaquely without reinterpreting each
stored column.

The first release rejects unbounded `BLOB`, `TEXT`, and `JSON` stored columns.
DDL also enforces fixed format-level limits on each encoded stored value and on
the complete sidecar. Build and incremental writes that exceed either limit
fail without truncation. These limits protect leaf size, partition-cache
budgeting, build chunks, and request-local decode scratch; they are part of the
persisted format contract and must be fixed consistently across TiDB and TiKV
before rollout.

### 6.2 Stored-column encoding

Stored columns are encoded using TiDB/TiKV row-value encoding rather than a bespoke `FilterValue`.

This preserves:

* string collation-aware values,
* decimal, enum, and time-family representations,
* future multi-column extension without redesigning a dedicated scalar ABI.

The canonical stored payload is:

```text
stored_columns_payload :=
  repeated in persisted `StoredColumnIDs` order:
    column_id_datum | value_datum
```

Where:

* `column_id_datum` is the stored column ID encoded as a TiDB/TiKV datum;
* `value_datum` is the stored column value encoded with the non-comparable /
  evaluable datum encoding accepted by `tidb_query_expr`;
* SQL `NULL` is encoded as the normal null datum;
* when an index has no stored columns, the stored payload is empty.
* when a physical row omits a configured stored column, its persisted encoded
  origin-default value is used; only a nullable column with no default materializes as SQL
  `NULL`; a missing `NOT NULL` value without a default is an invariant error.

Including `column_id_datum` makes the payload self-validating against the
stored-column schema in the opened index config. TiKV build admission and incremental apply must
reject payloads whose column IDs, order, or value datum boundaries do not match
the config schema. Every build, incremental, and reconstructing write path
also validates each decoded datum against the complete `FieldType`
before commit. Opaque leaf-to-leaf copy may preserve bytes already admitted
through this validation seam.

For an index with a persisted integer-handle column, build admission also
requires every record handle to be one complete memcomparable integer before
enqueue. Incremental apply performs the same validation before classifying or
writing any mutation; malformed persisted handle bytes move the generation to
`NeedsRebuild` with `RowDecodeFailed`.

The important design property is that decoding yields values that can be fed
directly into TiKV expression evaluation with no semantic reimplementation.

### 6.3 In-memory leaf shape

SPFresh leaf search should not repeatedly re-decode payload bytes during inner-loop search.

The in-memory leaf representation therefore grows a parallel stored-column sidecar alongside the existing RabitQ arrays. Conceptually:

* RabitQ data remains in the current tightly packed arrays used by distance computation.
* Stored scalar values are loaded into a per-leaf `StoredColumnBlock`.
* `StoredColumnBlock` is the input backing for row-level prefilter evaluation.

The partition cache retains row-aligned raw sidecar bytes. Decoding is lazy and
request-local: a filtered request decodes only its referenced stored columns
while building expression inputs, and an unfiltered request never decodes the
sidecar. The initial design does not retain a second cache of decoded SQL
columns; that would increase cache complexity and memory accounting for a
workload-dependent benefit.

The sidecar is a deep module boundary: the RabitQ search code should ask it
whether row `i` matches the predicate, not understand every scalar type itself.
That row-level query is backed by a precomputed per-leaf match mask produced by
one batched expression evaluation over `StoredColumnBlock`, not by invoking the
expression engine separately for each row.

## 7. Planner and executor design

### 7.1 DDL

DDL changes:

* parse `STORING (col_1, col_2, ...)` as a SPFresh-only vector-index option;
* persist the stored-column list into `VectorIndexInfo`;
* persist the same stored-column schema into SPFresh bootstrap / build-init control-plane requests so TiKV can write a complete `IndexConfig`;
* include the stored columns in backfill / Lightning projection so SPFresh build writes `rabitq_payload | stored_columns_payload`.

The old single-column `WITH FILTER` metadata and validation paths are removed rather than preserved.

`STORING (...)` is treated as part of the SPFresh leaf ABI, not as a lightweight
planner-only option. Therefore the stored-column set is fixed for the life of
the index definition. Changing that set would require rewriting every leaf row
from `rabitq_payload | stored_columns_payload(old)` to
`rabitq_payload | stored_columns_payload(new)`.

This design does not introduce an in-place `ALTER INDEX ... STORING ...` path.
The supported behavior is:

* create the index with its final `STORING (...)` set;
* if the stored-column set needs to change, drop and recreate the SPFresh index.

This matches the current DDL stance for SPFresh-covered columns, where modify and
drop operations are rejected until the SPFresh index is removed first.

DDL operations that change the interpretation of an indexed or stored column
must follow the same fence. In particular, `ALTER TABLE ... CONVERT TO CHARACTER
SET/COLLATE` is rejected when it would change a string column stored by an
SPFresh index, because updating live `ColumnInfo` without rebuilding the
persisted schema and leaf payload would create two schema sources of truth. An
SPFresh index with no affected stored string column is not blocked by this rule.
The same drop/recreate requirement applies to type, unsignedness, charset, or
collation changes of any persisted stored column or integer-handle column.
Changing a table-column default is allowed, but it does not change the existing
index generation's origin-default contract.

### 7.2 Planner admission

The planner must examine the full result-eligibility predicate on the vector-search data source.

SPFresh is eligible only when:

* there are no non-pushable HAVING semantics involved,
* every referenced predicate column is filter-available, and
* the whole predicate can be converted by ordinary TiKV pushdown admission to a
  `tipb.Expr` consumable by TiKV,
* the predicate contains no correlated, mutable, or side-effecting expression,
  and
* the request carries all evaluation properties required by the expression.

SPFresh does not maintain a second scalar-function allowlist. It inherits the
ordinary TiKV-pushable expression set and applies only the additional execution
contract exclusions above.

This is stricter than "some subexpression is pushable". It is intentionally all-or-nothing.
Correlated predicates are rejected across the complete expression, including
mixed forms such as `stored_col = outer.col`. `ExprToPB` evaluates correlated
columns while building protobuf expressions, but SPFresh currently has no
runtime rebinding seam per outer row; admitting such a predicate would freeze an
outer value into the physical plan.

Examples:

* `tenant_id = 7 AND country = 'US'`: eligible if both columns are stored.
* `tenant_id = 7 AND status = 'active'`: not eligible if `status` is not stored.
* `tenant_id = 7 OR country = 'US'`: eligible only if the full `OR` expression is supported by TiKV expression evaluation and both columns are stored.
* `id > 1000` on a `PKIsHandle` table: eligible even if `id` is not listed in `STORING (...)`.
* `pk_col = 'x'` on a common-handle table: eligible only when `pk_col` is
  explicitly listed in `STORING (...)`.

This boundary follows the executor behavior in
`pkg/executor/pkdb_spfresh_vector_search.go`:

* `ExtraHandleID` and `PKIsHandle` integer PK columns are already decoded directly from `row.HandleBytes`;
* output reconstruction for common handles does not imply filter eligibility;
  this release does not define a common-handle filter binding.

### 7.3 Executor request

The executor keeps sending `SPFreshSearchRequest.filter_expr` together with
`filter_expr_columns`, but the mapping is now over the request-visible
filter-available schema rather than a single synthetic column-0 layout.

The request must carry enough metadata for the worker to:

* resolve filter expression column refs to filter-available column IDs,
* validate stored-column references against the opened index's stored-column schema,
* validate handle-derived references against the declared handle-binding metadata and the table's handle-decoding rules,
* compile the predicate using field types loaded from the combined request-visible filter schema.
* construct `tidb_query_expr::EvalConfig` from the statement evaluation context.

The request does not redefine the stored-column types or order at runtime. Those
remain properties of the persisted index config.

TiKV limits `/spfresh/search` request bodies to 1 MiB. TiDB therefore admits
only filter payloads up to 768 KiB, reserving the remaining request budget for
the query vector, projected columns, and request metadata. The executor also
rejects any complete request over 1 MiB before sending it.

For handle-derived columns, the request still does not duplicate leaf payload
storage. However, it does need explicit binding metadata for expression
evaluation: the worker must know which local offsets come from `handle_bytes`
and what `FieldType` each such offset exposes to `tidb_query_expr`.

`read_only` is not part of predicate evaluation semantics. It controls only
whether SPFresh may schedule search-triggered fixups. It does not declare the
index immutable and must not disable process-cache data-version validation.

After receiving a successful response, the executor converts every returned
`tipb.Error` warning into a TiDB SQL warning and appends it to the current
statement context before returning rows. A malformed diagnostic response is a
request failure rather than a reason to discard warnings silently.

## 8. Worker-side predicate execution

### 8.1 Expression engine choice

The worker reuses TiKV's existing expression engine (`tidb_query_expr`) instead of implementing scalar compare semantics locally.

Why:

* correct SQL comparison semantics for admitted strings, collations, decimals,
  time, enum, and other bounded stored types already exist there;
* multiple stored columns become natural;
* future filter-shape support expands by extending expression admission, not by hand-writing more matcher code.

### 8.2 Compilation

Per search request:

1. validate that all referenced columns map either to stored-column offsets or to handle-derived columns;
2. recursively validate every `ColumnRef` field type against the resolved
   binding schema and reject mismatches as an invalid request;
3. construct the evaluation config from request `eval_context`;
4. build an RPN expression from the pushed `tipb.Expr`;
5. bind it to the combined filter schema visible to this request;
6. keep the compiled expression for the whole search.

This compilation happens once per request, not once per row.

Each leaf batch evaluates with its own `EvalContext`. The worker drains and
merges each batch's `EvalWarnings` into one request-level accumulator, retaining
details in evaluation order up to the request limit while always maintaining
the total warning count. MinMax-pruned leaves produce no row-evaluation
warnings because their predicate impossibility has already been proven without
evaluating leaf rows.

`tidb_query_expr` also constrains the worker-side design: evaluation is over a
`FieldType` schema plus `LazyBatchColumnVec`, not an ad hoc per-row callback.
TiKV therefore needs a columnar adapter over two data sources:

* the decoded stored-column sidecar described in Section 6.3;
* a handle-derived column block decoded from each row's `handle_bytes` only for
  the request's table-derived handle-column binding. Common handles are not a
  handle-derived source in this release.

### 8.3 Row-level prefilter

For each loaded leaf partition:

1. construct or reuse a `StoredColumnBlock` over the decoded stored-column data;
2. construct any needed `HandleColumnBlock` for referenced handle-derived columns;
3. build a `LazyBatchColumnVec` view over the referenced filter columns in `filter_expr` local-offset order;
4. evaluate the predicate once over the whole leaf partition to produce a per-row `RowMatchMask` such as a bool vector or bitmap;
5. only for rows whose `RowMatchMask[i]` is true:
   * compute rough ANN distance,
   * push the candidate into the SPFresh search set.

The important semantic point is:

* row-level prefilter is the universal filter mechanism,
* MinMax pruning may avoid a whole leaf evaluation, but row-level prefilter is
  the eligibility mechanism for every leaf not conservatively pruned,
* the persisted MinMax value remains a required partition-image integrity
  invariant when the schema contains a MinMax-capable column.

Only SQL `TRUE` sets a row's match bit. SQL `FALSE` and `NULL` do not match.

This keeps the execution model consistent with `tidb_query_expr`: predicate
evaluation is columnar and batched per leaf, while the RabitQ distance loop
consumes a simple per-row match mask.

The filtered path reuses input-column, stored-value, mask, and candidate scratch
buffers across batches and leaves where ownership permits. It avoids per-row
allocations and retains the existing pairwise RabitQ distance kernel for
contiguous matching runs when beneficial. The no-filter fast path remains
structurally separate.

This means all admitted stored-column types can participate in filter pushdown,
even when they cannot participate in MinMax pruning. Handle-derived columns also
participate in row-level filter pushdown, but not in `STORING (...)` payload
decoding or MinMax pruning.

If the predicate references a stored column and a leaf row lacks the required
sidecar, evaluation fails with an index-consistency error. There is no fail-open
path that marks the row as matched. When the index has no stored columns,
handle-only filtering remains valid and does not require a sidecar.

A missing, truncated, out-of-order, type-incompatible, or otherwise malformed
required sidecar is deterministic index corruption. The leaf-filter seam
reports a typed consistency error and the request returns no partial results;
`cloud_worker` owns an idempotent, durable `Ready -> NeedsRebuild` attempt after
search unwinds. The request has one absolute deadline covering admission,
search, and this metadata attempt. Search concurrency permits are released
before metadata persistence, and the transition uses only the request's
remaining budget. Transient storage, timeout, cancellation, and RPC failures do
not change index state.

Malformed integer handle bytes observed while materializing a handle-derived
filter column use the same typed corruption path. They are not classified as an
HTTP-only invalid request or a retryable evaluator failure.

The metadata transaction compares only the search's `IndexGeneration` token.
An existing `NeedsRebuild` for that generation is success; a token mismatch or
another lifecycle state is not overwritten. Raw config is immutable within a
generation, while `IndexCheckpoint.base_ts` legitimately advances, so neither
is a second generation identity.

Once deterministic corruption is observed, the logical response is a
non-retryable corruption terminal response regardless of whether the state
transition commits, loses the generation race, or fails operationally. It
contains no partial results and forbids endpoint failover retry. Search
admission rejects a durably marked `NeedsRebuild` generation.

The response has a stable machine-readable `SPFRESH_INDEX_CORRUPTION` code in
the coprocessor-compatible `tipb.Error` field; TiDB never infers this class from
an error string. SQL and corruption semantic errors are encoded only in the
`SPFreshSearchResponse` result oneof of an HTTP 200 response. A non-2xx response
is exclusively a transport or worker-runtime failure; TiDB does not inspect its
body as protobuf or derive SQL/corruption semantics from its `Content-Type`.
The detecting generation remains internal to TiKV lifecycle handling and is not
part of the response. TiKV returns the terminal HTTP 200 corruption response
whether the transition commits, is already applied, loses the generation race,
fails operationally, or exhausts the request's remaining budget. TiDB treats
that code as terminal; unrelated operational errors use the ordinary HTTP
retry policy.

## 9. MinMax pruning and partition-image integrity

### 9.1 Module interface and persisted form

The first release contains one deep MinMax module. Its small external interface
accepts the authoritative opened-index stored-column schema, complete stored
sidecars, and the full pushed expression; internally it owns:

* supported-column derivation and value-domain normalization;
* versioned encoding and bounded decoding;
* request-local conservative predicate extraction;
* build and mutation maintenance;
* partition-pruning proofs.

There is no family registry, descriptor ABI, multi-family composition, or
generic envelope. The MinMax payload carries one MinMax format version and a
column-ID-ordered list of supported columns. This format version protects codec
and semantic evolution; it is not a separate partition data version.

MinMax belongs to the partition image. The existing authoritative
`Hints.data_version` fences the rows, raw stored sidecars, and MinMax load state
together. If the authoritative stored schema contains a MinMax-capable column,
a leaf mutation publishes the new rows, data version, and matching MinMax value
atomically. It must neither omit MinMax nor retain a summary for an older row
image. If the schema has no MinMax-capable column, no MinMax key is persisted.

### 9.2 Supported domains and predicates

The initial module supports:

* signed and unsigned integer families;
* `YEAR`, `DATE`, `DATETIME`, `TIMESTAMP`, and `DURATION`.

Its canonical value domains are:

* signed integers, `YEAR`, and `DURATION`: signed integer;
* unsigned integers: unsigned integer;
* `DATE` / `DATETIME`: packed TiDB/TiKV time integer after stored-value
  normalization;
* `TIMESTAMP`: packed UTC-normalized TiDB/TiKV time integer, while request
  literals and row evaluation still use the statement evaluation context.

For each supported stored column, MinMax records row, null, and non-null
presence and min/max when a non-null value exists. SQL `NULL` affects presence
but not min/max.

The initial extractor may use single-column comparisons with constants (`=`,
`<`, `<=`, `>`, `>=`), bounded constant `IN`, `IS NULL`, `IS NOT NULL`, and
`BETWEEN` lowered to comparisons. It may combine conjunctions or an interval
union only when it can prove conservatively that the complete relevant
fragment cannot match. Unsupported functions, non-constant bounds, operators,
collation-sensitive comparisons, and handle-derived inputs remain row-level
only. `CannotMatch` permits pruning; every other outcome evaluates the full row
predicate.

### 9.3 Lazy loading and failure behavior

No-filter, handle-only, and predicates with no MinMax-usable fragment do not
read MinMax metadata. A cached partition image records one of:

* `not loaded`;
* `loaded raw`.

A MinMax-usable request may enrich a data-version-validated cached partition
image with raw metadata. The enrichment atomically replaces the cache entry
only if the partition data version is unchanged. Decoding into pruning values
is request-local; the cache does not retain workload-specific decoded
projections.

For a summary-capable schema, missing metadata, malformed bytes, unsupported
format version, schema/domain mismatch, or a summary value that violates its
conservative representation is deterministic persisted-leaf corruption.
Search returns terminal `SPFRESH_INDEX_CORRUPTION` and attempts the
generation-fenced `Ready -> NeedsRebuild` transition. These states never fall
back to row filtering. A transient metadata-read failure remains an ordinary
operational request failure, leaves persisted lifecycle state unchanged, and
may be retried under the normal operational-error policy.

### 9.4 Maintenance

Build and insert/upsert widen MinMax. A stored-column update replaces the full
sidecar and contributes the new value. Delete state is conservatively
non-shrinking. Split, merge, and any target-partition reconstruction recompute
MinMax from all complete target rows before publication.

If MinMax maintenance cannot produce a conservative payload, the mutation
fails before publication. Rows, sidecars, data version, and MinMax remain one
atomic partition-image update; a summary-capable image is never published
without its required summary.

## 10. Search semantics

SPFresh search remains bounded.

The system does **not**:

* widen the beam indefinitely,
* keep retrying until `LIMIT` is filled,
* fall back to another search mode after predicate selectivity is discovered.

Instead:

* ANN search runs within the configured rough-search budget;
* row-level prefilter can reduce the number of surviving rough candidates;
* exact rerank returns as many matching rows as survive within budget, up to `LIMIT`.

Returning fewer than `LIMIT` rows is acceptable when the predicate is more selective than the bounded search budget.

This is a deliberate product trade-off: bounded resource usage takes priority
over filling `LIMIT` under arbitrarily selective predicates. User-visible
semantics and validation therefore permit fewer than `LIMIT` rows.

The intended contract is that every returned row satisfies the full eligibility
predicate. TiDB does not retain a residual qualification predicate after ANN,
and an unsupported full predicate makes the planner choose another access path.
Immutable, warning-free constant `TRUE` is removed; immutable `FALSE` or
`NULL` returns an empty result. Constant expressions that can warn or fail keep
ordinary TiDB evaluation and diagnostic behavior. Section 10.2 records one
accepted case in which the current split-family maintenance contract can violate
this intended result guarantee.

### 10.1 Aligned index and base snapshots

Filter correctness also depends on an atomically published checkpoint:

```text
SearchableIndexCheckpoint {
    generation: index_generation,
    readiness:  Ready,
    index_ts: ts2,
    base_ts:  ts1,
}
```

The index image visible at `ts2` represents the ordered base-table commit
prefix through `ts1`. Rough traversal, MinMax, stored filtering, and partition
cache validation read the index at `ts2`; lookup and exact rerank read the base
table at `ts1`. The timestamps need not be equal: for example, a base write at
`ts1` may be applied to the index and published later at `ts2`.

Bootstrap or rebuild initializes a new generation and checkpoint together.
Incremental apply advances the checkpoint only after the represented batch is
complete and only when the generation still matches. Search obtains generation,
`Ready`, and both timestamps in one consistent metadata read; it never combines
fields from different generations. `base_ts` is the renamed authoritative
`AppliedBaseTs`, not a second copy. A fresh request timestamp may read this
metadata but must not replace `index_ts`. Protection for searches already using
the previous checkpoint during GC is unresolved and outside this filter design.

The checkpoint is one versioned persisted metadata record. Publication reserves
`ts2`, commits all visibility metadata for that generation at `ts2`, and stores
the same value as `index_ts`; all represented index mutations must already be
visible by `ts2`. Build publishes its first checkpoint only when the generation
becomes `Ready`. Missing, malformed, half-initialized, old-format, or
generation-mismatched checkpoint metadata makes the index unsearchable rather
than falling back to request time or a standalone watermark.

### 10.2 Split-family sidecar updates

SPFresh split processing uses copy-then-delete and temporarily permits the same
row handle to be searchable in a source partition and one or more target
partitions. Incremental maintenance therefore treats a stored-column update as
one mixed delete+insert batch rather than overwriting only the newly selected
leaf.

Routing records every split source and target family observed while locating
the old row. The write phase locks and revalidates those authoritative partition
states, removes every present observed-family copy, and writes the new vector
payload and sidecar in the same all-or-retry transaction. State drift rejects
the complete batch and reroutes both delete and insert from fresh reads; it
cannot commit only the new sidecar or only part of the observed cleanup. Tests in
`components/spfresh/src/{index/tests.rs,kvtxn/tests.rs}` cover split-source,
split-target, split-batch cleanup, state-drift retry, and atomic mixed-apply
behavior.

This contract is deliberately scoped to the split family observed by current
routing. A historical orphan missed by best-effort delete remains governed by
the existing residual-vector contract and search de-duplication; it does not
weaken atomic cleanup of an observed family or justify publishing a partial
mixed update.

## 11. Consequences for build and maintenance

### 11.1 Backfill, bootstrap, and remote build

All build paths must project and encode the stored columns together with the vector payload.

This applies to:

* TiDB DDL backfill,
* Lightning / remote SPFresh build,
* create-table bootstrap and `/spfresh/build` init requests,
* incremental apply / write maintenance.

Two design requirements are explicit here:

* bootstrap and build-init requests must carry the stored-column schema so TiKV can persist the same `IndexConfig` later used by search and incremental apply;
* the remote build chunk protocol must carry a self-delimiting stored-column payload for each row.

The SPFresh build chunk record format is:

```text
record :=
  u16 handle_len
  handle_len bytes handle
  dims * f32 query/vector payload bytes
  u32 stored_payload_len
  stored_payload_len bytes stored_columns_payload
```

`stored_payload_len` is present even when it is zero. The
`stored_columns_payload` bytes are the canonical payload from Section 6.2:
`column_id_datum | value_datum` repeated in persisted `StoredColumnIDs` order.

Each remote-build chunk is limited to 16 MiB. TiDB flushes the current batch
before appending a record that would cross its 8 MiB target and rejects a single
record larger than 16 MiB, because one record cannot be split across chunks.

These requirements come directly from the current code paths:

* TiDB sends bootstrap / build-init manifests from `pkg/lightning/backend/remote/{spfresh_bootstrap.go,remote.go}`;
* the TiDB dist-task scheduler initializes all routed build shards once before
  dispatching read-index subtasks; subtask-local backends only write chunks;
* TiKV persists the resulting config through `components/cloud_worker/src/spfresh/{bootstrap.rs,build/request.rs,runtime/config.rs}`;
* TiKV chunk parsing is in `components/cloud_worker/src/spfresh/build/chunk.rs`, where each parsed record is `handle + vector_bytes + stored_payload`;
* TiKV validates stored payload shape in `components/cloud_worker/src/spfresh/build/admission.rs` using the opened index config's stored-column schema.

The TiDB backfill producer must therefore do more than append
`codec.EncodeValue(stored datums...)` after the vector bytes. It must:

* include the `u32 stored_payload_len` field in every SPFresh build record;
* encode each stored value with its stored column ID as described in Section 6.2;
* preserve `VectorIndexInfo.StoredColumnIDs` order exactly;
* materialize physical absence according to the persisted origin-default
  contract; only a contract that explicitly encodes SQL `NULL` writes `NULL`;
* cover both DDL backfill and Lightning / remote build writers.

The relevant TiDB-side production point is
`pkg/ddl/index.go:writeVectorIndexRecord`, and the projection hook that ensures
backfill reads stored columns is
`pkg/ddl/copr/copr_ctx.go:indexColumnsForSPFreshProjection`.

### 11.2 Stored-column updates and incremental apply

Any update to a stored column is index-relevant, even if the vector does not change.

That means SPFresh maintenance must treat:

* vector-column changes, and
* stored-column changes

as leaf-payload rewrites.

This is the expected cost of enabling row-level prefilter directly from index payloads.
Accordingly, the TiKV incremental apply path decodes old/new values for all
stored columns, not only the vector column, and rewrites the leaf payload when
any stored column changes. The relevant TiKV-side path is
`components/cloud_worker/src/spfresh/incremental/apply.rs`, which prepares
`StoredVectorPayload { vector, stored_payload }` before dispatching SPFresh
insert/update intents.

Incremental extraction must materialize physically absent stored columns from
the persisted encoded default, exactly as table scan does. It must not encode
every absent column as SQL `NULL`.

### 11.3 MinMax maintenance

All leaf-producing mutations invoke the MinMax module after validating the
complete sidecar. For a summary-capable schema, they publish MinMax matching the
new partition image in the same transaction or fail without publishing the
image, as specified in Section 9.4.

## 12. Validation strategy

The new design needs focused tests in four areas.

### 12.1 Parser / DDL

* `STORING (...)` syntax accepted only on `USING SPFresh`
* duplicate stored columns rejected
* nonexistent / generated columns rejected
* `SHOW CREATE TABLE` round-trip
* metadata persistence of stored-column order and manifest derivation of
  origin-default contracts from `ColumnInfo`
* omitted `STORING (...)` produces a valid zero-stored-column index
* `BLOB`, `TEXT`, and `JSON` stored columns and encoded-size-limit violations
  are rejected without truncation
* stored-column and integer-handle worker manifests carry complete `FieldType`
  and origin-default contracts
* table charset/collation conversion is rejected only when it changes an
  SPFresh stored string column

### 12.2 Planner

* query uses SPFresh only when every result-eligibility predicate column is filter-available
* any predicate column that is neither stored nor eligible handle-derived disables SPFresh
* full-expression pushdown validation, not partial admission
* multi-column predicates
* dense `ColumnRef` offsets remain correct when the client reports DAG basic
  capability as unsupported
* `PKIsHandle` predicates admitted without redundant `STORING (...)`
* common-handle predicates require explicit `STORING (...)`
* HAVING / unsupported-expression exclusion
* correlated and mixed correlated predicates fall back from SPFresh
* executor request carries time zone and explicit normalized evaluation
  semantics without raw bitsets
* executor appends worker filter warnings to the statement context with stable
  codes, messages, ordering, and bounded detail count
* warning-producing filters return diagnostics even when no result row survives
* capped warning details preserve the representable logical total without
  materializing omitted details and keep the response within its size budget
* endpoint retries append diagnostics from only the accepted response

### 12.3 TiKV search path

* row-level prefilter for integer and non-integer stored columns
* row-level prefilter for eligible handle-derived primary-key columns
* common-handle filter bindings are rejected clearly
* MinMax is loaded only for MinMax-usable leaf predicates and prunes
  conservatively
* mixed predicate with MinMax-capable and non-MinMax-capable columns
* missing, malformed, unsupported-version, or schema-incompatible MinMax fails
  terminally as persisted corruption and generation-fences `NeedsRebuild`
* bounded result behavior returning `< LIMIT`
* expression/binding type mismatch returns an invalid-request error rather than
  panicking
* non-UTC and DST-sensitive expressions match TiDB evaluation under the carried
  statement context
* mutable `read_only` search validates a warmed process-cache entry after an
  update from another worker
* handle-only filtering works when stored columns are empty
* required missing or malformed sidecars fail closed
* deterministic required-sidecar or required-MinMax corruption attempts to
  persist `NeedsRebuild`, while transient metadata-read failures do not
* concurrent detecting searches make the state transition idempotently
* a detector from an older `IndexGeneration` cannot mark a rebuilt generation
  `NeedsRebuild`
* every observed deterministic sidecar corruption returns terminal,
  non-retryable semantics even if state persistence fails
* rough/filter reads the checkpoint `index_ts` while lookup/rerank reads its
  paired `base_ts`

### 12.4 Build / maintenance

* backfill writes stored-column payloads in declared order
* backfill records include `stored_payload_len` and column-id-prefixed stored payloads
* bootstrap / build-init persist the same stored-column schema later used by search
* remote build chunk parsing round-trips stored-column payloads
* incremental updates rewrite leaf payload when a stored column changes
* an update observed across a split family removes present old copies and
  writes the new payload atomically, and state drift retries the whole batch
* versioned MinMax encoding round-trip and bounded decode
* MinMax insert/update/delete and split/merge recomputation
* MinMax maintenance failure rejects the whole partition-image mutation
* non-MinMax stored columns still require complete sidecars
* physically absent stored columns materialize encoded defaults, including
  instant-add-column historical rows

### 12.5 Performance

* no-filter search does not fetch MinMax or construct filter input
  columns
* handle-only and row-filter-only requests do not fetch MinMax
* metadata-key-count tests cover MinMax fetch gating
* benchmarks cover no filter and low, medium, and high filter selectivity
* benchmarks report allocations, scanned/matched rows, and rough distance
  evaluations

## 13. Deliberate exclusions

This design does not attempt to solve:

* covering reads directly from stored columns in SPFresh responses,
* compatibility with earlier filter-only payloads,
* compatibility with old vector-only build chunks, old stored payloads, old
  metadata, in-flight old build tasks, or mixed-version TiDB/TiKV deployment,
* a generic summary-family framework or a second pruning algorithm,
* handle-derived common-handle primary-key predicates,
* forcing `LIMIT` to be filled under highly selective predicates,
* in-place alteration of the `STORING (...)` column set or any persisted stored
  column/handle type interpretation for an existing SPFresh index,
* GC lifetime protection for in-flight searches using the previous index
  checkpoint.

These may be addressed later if needed, but they are not part of this design.

### 13.1 Rollout contract

Deployment is a coordinated clean cut with an explicit cluster gate:

1. disable SPFresh search and creation of new SPFresh build work cluster-wide;
2. upgrade every TiDB and TiKV node to binaries using the same official `tipb`
   contract, keeping the gate closed if version checks fail;
3. remove all old SPFresh data and unfinished build state and verify that no
   old config, checkpoint, build task, or leaf generation remains;
4. rebuild every SPFresh index under the new format while query admission stays
   disabled;
5. enable SPFresh only after every required index is `Ready` with a valid new
   generation and checkpoint.

Any failed stage leaves SPFresh search disabled. Old or unknown formats are
rejected, not migrated or served through a fallback decoder.

## 14. Reference implementation areas

TiDB:

* parser / AST: `pkg/parser/parser.y`, `pkg/parser/ast/ddl.go`
* DDL / metadata: `pkg/ddl/index.go`, `pkg/meta/model/index.go`, `pkg/ddl/copr/copr_ctx.go`
* planner admission: `pkg/planner/core/pkdb_spfresh_filter.go`, `pkg/planner/core/find_best_task.go`
* executor request building: `pkg/executor/pkdb_spfresh_vector_search.go`
* bootstrap / remote build control plane: `pkg/lightning/backend/remote/{remote.go,spfresh_bootstrap.go}`

TiKV:

* persisted config and index open: `components/cloud_worker/src/spfresh/runtime/`
* build and incremental maintenance: `components/cloud_worker/src/spfresh/{build,incremental}/`
* SPFresh leaf payload and load path: `components/spfresh/src/{encoding,partition,kvtxn,kvstore}/`
* worker search endpoint: `components/cloud_worker/src/spfresh/search/`
* expression evaluation dependency: `components/tidb_query_expr`

Shared protocol:

* `tipb/proto/spfresh.proto`
