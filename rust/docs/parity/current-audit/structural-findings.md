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

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |

### Domain and process services

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
| T35 | open | A request without a request source escapes the statement it serves: under full-suite load, `a_statements_requests_carry_its_label_as_their_source` saw three `unknown`-sourced Get/BatchGet/cop requests while `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` ran (once in a 5694-test run; 0 of 48 stressed repeats, 32 under 8 CPU burners). Go labels every internal request (`kv.WithInternalSourceType`); the sender is not yet identified. | `kv.WithInternalSourceType`, `util.RequestSource` |

### Statistics

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
