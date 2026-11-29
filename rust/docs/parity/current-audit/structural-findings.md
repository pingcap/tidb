# Structural findings register

Where the Rust rewrite's structure still differs from the Go owner it ports.
Re-audited against the tree on 2026-11-23; the [JSON register](structural-findings.json) holds the same
rows. A repaired finding is removed, not kept. The method and the live probes behind the rows
are in [structural-audit-2026-11-23.md](structural-audit-2026-11-23.md).

**1 unresolved: 1 open, 0 partial.**

A row states the remaining gap only.

## Unresolved


### Structure: Go's shape before more ports

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### System tables and startup

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Privileges, wire and administration

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### DDL

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Planner and bindings

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Executor, DML and expressions

T28 (2026-11-29): Rust takes a lock where Go hands a pointer to one goroutine at a time. Found by `rust/scripts/go-lock-audit.py` (each mutex field on the statement path against its Go field) and confirmed by reading both sides.

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
| T28 | open | Go shares a pointer that one goroutine at a time uses; the Rust ports share the same object and need interior mutability for it: `CorrelatedColumn.data` (`Arc<RwLock<Datum>>`), an aliased chunk column (`ColumnSlot::Shared`, `RwLock<Column>`), `StmtContextData`'s per-statement fields (`last_insert_id`, `current_insert_values`, `row_id_shards`, `retry_auto_ids`, `reserved_row_id_alloc`, `rand_seeded`, `result_write_chunk`, ...), the shuffle receiver the planner stub and the worker tree both hold, the MV recompute worker slots. The structure is Go's; a scalar field can take an atomic, the rest a lock, unless the single-goroutine discipline is expressed with `unsafe`. | `expression.CorrelatedColumn`, `chunk.Chunk.MakeRef`, `stmtctx.StatementContext`, `executor.shuffleReceiver`, `mvdeltamergeagg.MinMaxRecomputeSingleRowWorker` |

### Domain and process services

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Statistics

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
