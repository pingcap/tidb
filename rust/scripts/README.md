# `rust/scripts`

Operational tooling for the Rust workspace: real-TiKV runners, benchmarks,
generators and audits.

## Build and test commands

Run Cargo from `rust/` so workspace configuration applies. Build/test
commands use `--locked`. Gate a crate's behavior with nextest (one process
per test); raw `cargo test` shares process globals between tests:

```bash
cargo nextest run --locked -p tidb-session -E 'test(<filter>)'
cargo nextest run --locked -p tidb-executor -E 'test(window_executor_source)'
```

`cargo build --locked -p tidb-server` builds the server executable.

`python3 -I scripts/tia.py select --base COMMIT` lists the tests that a change
can affect, from a map of the functions each test executes; `tia.py record`
makes the map (`~/.cargo/tidb-tia/map.sqlite`). Its docstring says what it
cannot see: run every test from time to time.

Integration suites use their crate's `tests/all.rs` aggregate (for example
`tidb-planner` and `tidb-kv` keep their primitive translations under
`primitives::`). Register a new suite there; intentional isolated targets
belong in Cargo.toml (`tidb-printer --test printer_contract` changes the
logger, `tidb-systimemon --test systimemon_source` starts a persistent
monitor). Live transaction/DistSQL cases run under `tidb-distsql` through the
`run-realtikv-*.sh` runners, which own cluster setup and cleanup; shared
fixtures stay under `difftests/transaction-tests/fixtures`.

Go cases and fixtures are the correctness reference. Gate test-only modules
at their parent declaration so server builds do not load them. Unicode
runtime tests use the checked-in Go fixture; when maintaining its table, run
from the repository root:

```bash
python3 rust/scripts/generate-go-simple-case.py --check
```

`go-audit.py` prints each Go function beside its Rust port and remembers which
pairs were audited (`rust/docs/parity/go-audit.tsv`), so an audit reads only
what changed. `go-sql-diff.py` runs the same SQL on Go and Rust, or Rust alone
against Go's stored answers (`rust/difftests/corpus/audit/`). `go-commit-sql.py`
lists the Go commits nobody recorded as ported and writes their tests' SQL for
it. The method is the `tidb-rust-go-audit` skill in `.agents/skills`.

`pre-gate.sh GO_MASTER_TREE` runs, on the working tree, the gate's checks that
fail most and cost least: the audits below, the parser's suites, the parser
compared with Go master's (`difftests/compare-parsers.py`) and the branch's new
tests under the NextGen kernel. Run it before the gate.

Six checks compare the source with Go's; each has a baseline in
`docs/parity/` that may only shrink. `go-shape-audit.py`: a Rust function much
longer than its Go function, one that merges several, a Go function ported twice.
`go-copy-audit.py`: code, helpers, messages and types written more than once, two
functions whose names say the same, ports that Go calls and no Rust program
reaches, and dead code. `go-metric-audit.py`: metric families Go
has and Rust lacks. `go-log-audit.py`: Go's log messages, and the names of its recovered panics, Rust
lacks. `go-unported-audit.py`: Go functions and tests whose names no Rust source
mentions; `--list REGEX --texts` is the best place to look for missing behaviour.
`go-size-audit.py`: a Go package whose Rust code is far longer or shorter; `--list N`
shows the largest differences, `--files PACKAGE` the files of one.
`go-idle-ports.py` prints each port no program reaches beside Go's callers.

With a Go master server and a Rust server running, `difftests/` compares them:

| Script | Compares |
| --- | --- |
| `compare-statements.py` | rows, plans, errors, warnings and (`--ru`) request units, statement by statement; the corpus is `corpus/statements/` |
| `compare-plans.py` | random queries: plans and rows |
| `compare-metrics.py` | what each statement does to `/metrics` (`corpus/metrics/`); `--present`: the families and labels only one server has |
| `compare-sysvars.py` | every system variable set to its own and to given values |
| `compare-ddl-history.py` | the finished jobs a DDL script leaves in `/ddl/history` (`corpus/ddl/history.sql`) |
| `compare-routes.py` | the status routes: status, Content-Type and body (`corpus/routes.txt`) |

`difftests/record-go-answers.py` records what Go's test kit answers, classic and
NextGen, in the form the `go_answers!` tests of tidb-session read.

`go-name-audit.py` lists Rust items whose names do not follow their Go
counterparts.

`go-port-census.py` lists Go files and symbols ported in two or more crates,
crates whose modules claim more than one Go package, and claimed Go functions
with no caller outside tests. The gate runs `--check` against
`go-port-census.baseline`; after removing duplicates, lower it with
`--update`.

`go-blocking-audit.py` counts thread-blocking waits (std or crossbeam
channels, std condvars, `thread::sleep`, `thread::scope`, futures'
`block_on`) in production code outside `tidb-goruntime`: on a goroutine they
stall its worker. Use `tidb_goruntime::{chan, select!, sync, proc::sleep,
thread::scope}`. The gate runs `--check` against `go-blocking-audit.baseline`
(all zero).

`tidb-errno`'s code constants and message catalog are generated from Go's
`pkg/errno` (the Go master tree the drift ports read); after a Go error code
change, regenerate instead of editing:

```bash
python3 -I rust/scripts/generate-errno.py ../gomaster
```

`--check` fails when the generated files are stale against that tree.

`go-func-drift.py <go-master-tree>` lists the Go master commits since the
branch's merge-base that changed a Go function a Rust file ports (by its
``Go `Name` `` citation) and that no Rust commit message cites, with the
Rust files each one touches. Cite the Go SHA in a drift port's commit
message; that is the port record the report reads.

## Shared SQL server checks

Both storage engines use the ordinary session and shared catalog. Use:

- `run-realtikv-convergence.sh` for SQL, joins, ordering and shared catalog DDL.
- `run-live-write-proof.sh` for binary prepared reads/writes and sysbench.
- `run-realtikv-catalog-load.sh`, `run-realtikv-ddl.sh` and
  `run-realtikv-ddl-notify.sh` for metadata and cross-node schema visibility.
- `run-realtikv-multi-statement-txn.sh` for transaction visibility and locking.
- `run-realtikv-region-retry.sh`, `run-realtikv-transport-retry.sh` and
  `run-realtikv-lock-recovery.sh` for storage recovery.

A runner passing alone does not establish that persistent connections,
leader transfer and blocked shutdown pass together.

## The vendored client

`sync-tikv-client-rs.sh` replaces `third_party/tikv-client-rs` with
`ngaut/client-rust` master and regenerates its protobuf bindings; the copy
carries no local patches. A client change is made
upstream first (push to `ngaut/client-rust` master), then synced; an edit made
only in the tracked copy is lost on the next sync. Name the synced commit in
the commit message.

Parser and lexer comparisons share `difftest`: from `rust/`, run
`cargo nextest run --locked -p difftest`. Source-inventory
generation/checking is an explicit maintenance operation; see
[the inventory workflow](../difftests/INTEGRATION_PLAN_INVENTORY.md).
