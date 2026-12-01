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
| T34 | open | An owner-side reorganization error is not the job's: `run_add_index_reorg` runs outside the job step, so an error from initializing or running the reorganization (`init_reorg`'s reorg handle, a storage failure) propagates out of the step loop and the step is run again, uncounted. Go's `getReorgInfo` / `runReorgJob` errors are the step's error, `countForError` counts them, and past `tidb_ddl_error_count_limit` the job rolls back; Rust retries a persistent one forever (seen with `errorUpdateReorgHandle`, R5-38). | `ddl.getReorgInfo`, `ddl.(*worker).runReorgJob`, `ddl.(*worker).countForError` |

### Planner and bindings

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Executor, DML and expressions

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Domain and process services

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Statistics

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
