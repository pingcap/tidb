---
name: tidb-rust-go-audit
description: Use when auditing the Rust rewrite (rust/) for behavior that differs from Go TiDB or client-go - reviewing a Rust branch against its Go originals, re-auditing after Go master moves, or a full audit.
---

# Rust / Go Divergence Audit

Go is the source of truth. An audit reads each Go function beside the Rust that ports it and runs the same SQL on both. The tools find the pairs, remember what was read, and keep Go's answers, so an audit costs what changed, not the whole tree.

`G` is a checkout of Go master. Run from the repository root.

## Pick the scope

```bash
python3 -I rust/scripts/go-audit.py $G status                          # stale or unread, per package
python3 -I rust/scripts/go-audit.py $G pack OUT --changed origin/hparser-integration   # review a branch
python3 -I rust/scripts/go-audit.py $G pack OUT                        # all the ledger leaves to read
python3 -I rust/scripts/go-audit.py $G pack OUT --files '^pkg/ddl/'    # one area of it
```

Each `OUT/*.md` packet is one sitting: Go functions with their Rust ports printed below them. `OUT/INDEX.tsv` lists every pair and its signals. `no port` means that no Rust function or file names the Go one, not that the behavior is missing: search before you report it.

## Read

Compare every branch, condition, early return, default, constant, error (code, text, error or warning), NULL / unsigned / overflow / collation / time zone / partition handling, order of side effects, retry and cancel path, lock and transaction rule, and cleanup. Ask also what Rust does that Go does not: a shortcut, a cache, a reused object that can carry state from one statement to the next.

Not findings: naming, structure, speed, and the rows of `rust/docs/parity/go-master-drift.md`. Read that register first.

## Prove

Try to refute a finding before you report it: the check may live in a caller, an earlier pass or another crate. Then run it:

```bash
python3 -I rust/scripts/go-sql-diff.py diff probe.sql     # Go and Rust, now
python3 -I rust/scripts/go-sql-diff.py check              # Rust against Go's stored answers
python3 -I rust/scripts/go-commit-sql.py $G OUT           # test SQL of Go commits nobody recorded as ported; diff OUT/*.sql
```

- Probe families in bulk: functions x types x edge values, over literals and over table columns.
- Keep the probes: add them to `rust/difftests/corpus/audit/` and run `record`. Mark a known gap with `-- expect-diff: <reason>`; the fix removes the mark.
- A test build of the server starts with `tidb_mem_oom_action=LOG` and with auto analyze and log redaction off; those are not findings.

Rate each finding: S1 wrong result, corruption, lost write, isolation break, security hole, crash or hang; S2 wrong error, warning or metadata, valid SQL refused, invalid SQL accepted, missing feature; S3 cosmetic or internal. Mark it `confirmed` (both sides run), `read` (proved from code) or `suspected`.

## Record

Write a coverage row per Go file, `go file<TAB>full|skimmed|partial|not-read<TAB>note`, and merge it:

```bash
python3 -I rust/scripts/go-audit.py $G record coverage.tsv
```

A wrong `full` hides a file from every later audit; use `partial` when in doubt. Commit the ledger with the audit's fixes.

## Several readers

Only when the user asks for sub-agents. Give each reader whole packets, its own output files, and its own Rust server (`go-sql-diff.py` starts one per run): with a shared server, one runaway statement or one `SET GLOBAL` stops everyone. One person rechecks every S1 before it is reported.
