# Structural findings register

Where the Rust rewrite's structure still differs from the Go owner it ports.
Re-audited against the tree on 2026-11-23; the [JSON register](structural-findings.json) holds the same
rows. A repaired finding is removed, not kept. The method and the live probes behind the rows
are in [structural-audit-2026-11-23.md](structural-audit-2026-11-23.md).

**3 unresolved: 3 open, 0 partial.**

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
| T36 | open | `tests_explain::a_parallel_projection_swaps_in_its_last_output_like_go` answered `Projection_13` 4.25 KB (Go probe: 3.92 KB) once in the R5-44 gate (9097 tests); 0 of 64 stressed repeats under 8 CPU burners. The test documents the charge as deterministic with one projection worker; the interleaving that adds ~340 bytes is not yet identified. | `executor.(*ProjectionExec).parallelExecute`, `executor.(*UnionExec)` |

### Domain and process services

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
| T35 | open | A request without a request source escapes the statement it serves: under full-suite load, `a_statements_requests_carry_its_label_as_their_source` saw three `unknown`-sourced Get/BatchGet/cop requests while `ADMIN RELOAD EXPR_PUSHDOWN_BLACKLIST` ran (once in a 5694-test run; 0 of 48 stressed repeats, 32 under 8 CPU burners). Go labels every internal request (`kv.WithInternalSourceType`); the sender is not yet identified. | `kv.WithInternalSourceType`, `util.RequestSource` |
| T37 | open | client-rust's turbo batch trigger measures a head's arrival interval from the previous head (`BatchRequestCollector.latest_arrival`), where client-go's `batchCommandsBuilder.push` updates `latestReqArriveTime` for every collected entry. The Go form (tested and mutation-checked, then reverted) cut 16-thread point_select from 48.1k to 44.7k TPS: `batch_wait` 46 -> 77 us, batches 3.9 -> 6.9 requests (Go 3.3). Cause: the send loop is a pinned goroutine on the pool's home worker, so each arriving request is a cross-thread wake (~20 us to a parked worker) where Go readies the loop on the sender's P; late-seen arrivals overshoot the wait size, which feeds the next wait size. The Go form lands once the send loop sees arrivals without a thread wake. | `client.(*batchCommandsBuilder).push`, `client.(*batchConn).fetchAllPendingRequests`, `client.(*turboBatchTrigger).needFetchMore` |

### Statistics

| ID | Status | Remaining gap | Go owner |
| --- | --- | --- | --- |
