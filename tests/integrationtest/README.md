# IntegrationTest

This directory contains the integration test suite for TiDB, including tools and test cases for validating TiDB's execution plan logic and end-to-end behavior. You can run these tests using either the classic `run-tests.sh` script or the next-generation `run-tests-next-gen.sh` script, which runs tests against a real TiKV cluster.

---

## Quick Start

### 1. Classic Integration Test Runner

Run all integration tests with the default configuration:

```sh
./run-tests.sh
```

### 2. Next-Generation Runner (with Real TiKV Cluster)

To run integration tests against a real TiKV cluster, use:

```sh
./run-tests-next-gen.sh [run-tests.sh options]
```

This script sets up a real cluster environment and then invokes `run-tests.sh` with your provided options.

### 3. Diagnostic Mode Test

Run the diagnostic-mode DDL integration test through the standard runner:

```sh
./run-tests.sh -t ddl/diagnostic_mode
```

The standard runner bootstraps a dedicated persistent UniStore with a normal
TiDB, stops that server, and then starts TiDB with `--diagnostic-mode` against
the same store. A full classic test run executes this case separately after the
regular cases.

The diagnostic test also verifies that the diagnostic TiDB log does not contain
`start DDL`. Missing, unreadable or empty logs fail the test. This case does not
support `-P`, because the runner must capture the diagnostic startup log.

### 4. External Servers and Reused TiKV Stores

Golden results require `tidb_redact_log = OFF` to preserve literal values in
errors and EXPLAIN output. Before using `-P <port>` with an existing test server,
connect to that server and run:

```sql
SET GLOBAL tidb_redact_log = OFF;
```

This changes the persisted global setting and disables log redaction on the
server. Use a dedicated test server; restore its previous setting afterward if
needed. The `-P` option skips server startup and does not apply `init.sql`.

For servers started by the runner, `-initialize-sql-file init.sql` applies this
setting only on first bootstrap. A reused TiKV store bootstrapped with this
`init.sql` already has the setting, unless it was subsequently changed. If the
store was bootstrapped without it, or redaction has since been enabled, run the
same statement against the test server before running golden cases.

### 5. System Variable Profiles

A profile is a TOML file of global system variables. `-p` runs the tests with
those settings instead of the defaults:

```sh
./run-tests.sh -p profiles/example.toml             # all tests
./run-tests.sh -p profiles/example.toml -t select   # one test
```

```toml
[sysvars]
tidb_opt_prefer_range_scan = "OFF"
tidb_executor_concurrency = 2
```

To build a profile from a running cluster, save its `SHOW GLOBAL VARIABLES`
output and convert it. Only values that differ from the defaults of a new
cluster of this build are kept; deployment settings and result-changing variables are written as comments:

```sh
mysql -h <host> -P <port> -u root -B -e "SHOW GLOBAL VARIABLES" > <vars-file>
go run ./profiletest from-vars -in <vars-file> -out profiles/<profile-name>.toml
```

The runner applies the profile with `SET GLOBAL` through
`-initialize-sql-file`, checks that the server took every value, and records
the results into `profile-out/<profile-name>/r/`. It does not change `r/`.
It runs one test file at a time and, before each, puts back any profile value
that the previous file changed: a test that sets a global variable resets it to
the default at its end, not to the profile's value. It then compares each statement's output with the default result in `r/`:

| Difference | Outcome |
|---|---|
| `EXPLAIN`, `TRACE` and other plan output | Expected; counted only |
| Value of a variable that the profile sets, in `SELECT @@var` or `SHOW VARIABLES` output | Expected; counted only |
| `@@last_plan_from_cache`, when the profile sets a plan cache variable | Expected; counted only |
| Same rows in a different order, no `ORDER BY` | Expected; counted only |
| Same rows in a different order, with `ORDER BY` | Listed for review |
| Different rows from `LIMIT` without `ORDER BY` | Listed for review |
| Same rows, different warnings | Listed for review |
| Any difference in a line that holds several statements, or text that does not parse as SQL | Failure |
| Different rows or errors | Failure |
| Test file stopped on an unexpected error | Failure |

The summary is printed, and `profile-out/<profile-name>/report.md` lists every
failure and review item with the statement, its line in the `.test` file, and
both outputs. The run exits non-zero if there is any failure, or if the
race detector reports a data race in tidb-server (saved to `data_race.log`).

The expected outcomes apply only to the part of the output they describe: an
error that differs is a failure for any statement, and so is any difference in
output that cannot be attributed to one statement (queries run with the query
log disabled, or a result row identical to a statement's text).

This comparison is only valid for variables that should not change query
results, such as optimizer switches, concurrency and cost factors. For
variables that change results by design (`sql_mode`, `time_zone`, ...) the
runner prints a warning and the differences are expected.

Limits:

- A test that sets a variable itself overrides the profile for that session.
- mysql-tester sets `tidb_init_chunk_size`, `tidb_max_chunk_size`,
  `tidb_multi_statement_mode`, `tidb_hash_join_concurrency`,
  `tidb_enable_pseudo_for_outdated_stats`, `tidb_enable_analyze_snapshot` and
  `tidb_enable_clustered_index` on every session, so a profile cannot change
  them.
- A profile cannot set `tidb_cloud_storage_uri`: the server hides its value,
  so the runner could not check it.
- The profile's file name must not be the last part of a test name: with a
  test named `a.dev`, a profile `dev.toml` is refused, because `r/a.dev.result`
  would be both a default result and a profile result.
- A statement that fails unexpectedly stops its test file; the rest of that
  file is not compared.
- `-p` cannot be combined with `-P`, and by default runs only with the new
  collation enabled.

#### Result files for a profile

When a profile is meant to change the output of a test, record the output it
produces and keep it next to the default result:

```sh
./run-tests.sh -p profiles/example.toml -r all             # every test
./run-tests.sh -p profiles/example.toml -r executor/union  # one test
```

A test whose rows, errors or warnings under the profile differ from its default
result gets a file named `r/<test-name>.<profile-name>.result`, where
`<profile-name>` is the profile's file name without `.toml`. A test that only
has expected differences, such as plan output, gets no file, and a stale one is
removed. The default result files are not modified.

A later `./run-tests.sh -p <profile>` compares such a test with its own file
instead of the default result, by the same rules: plan output may still differ,
rows and errors may not. The same `.test` file therefore serves the default
settings and every profile.

Nothing is written when a test does not finish under the profile, or records
no result at all.

### Tests Outside This Directory

`-T <dir>` runs tests that are kept somewhere else, for example in another
repository. `<dir>` must contain a `t/` directory of `.test` files, laid out
like the one here; results are read from and recorded to `<dir>/r/`.

```sh
./run-tests.sh -T <dir> -r all                          # record the default results
./run-tests.sh -T <dir> -t <test-name>                  # run one test
./run-tests.sh -T <dir> -p profiles/example.toml        # run under a profile
```

The server and `init.sql` still come from this directory, and with `-p` the
output still goes to `profile-out/<profile-name>/` here. `LOAD STATS 's/<file>'`
reads the file relative to `<dir>`: when `<dir>` has no `s/`, the run links the
statistics of this directory there and removes the link when it ends; a `<dir>/s/`
that exists is used as it is. The diagnostic-mode test is not run with `-T`.

---

## Script Options

### `run-tests.sh` Options

```
Usage: ./run-tests.sh [options]

    -h: Print this help message.

    -d <y|Y|n|N|b|B>: Control new collation feature:
        "y" or "Y": Only enable new collation during test.
        "n" or "N": Only disable new collation during test.
        "b" or "B": For tests prefixed with `collation`, run both enable/disable; for others, only enable [default].

    -s <tidb-server-path>: Use the specified tidb-server binary for testing.
        Example: ./run-tests.sh -s ./integrationtest_tidb-server

    -b <y|Y|n|N>: Build test binaries:
        "y" or "Y": Build binaries [default].
        "n" or "N": Do not build.
        (Building is skipped if -s is provided.)

    -r <test-name>|all: Run and record results for the specified test case(s).
        Example: ./run-tests.sh -r select
        Use "all" to record results for all tests.

    -t <test-name>: Run the specified test case(s) (ignored if -r is provided).
        Example: ./run-tests.sh -t select

    -P <port>: Use an existing tidb-server; first set its global tidb_redact_log to OFF.
        See "External Servers and Reused TiKV Stores" above for persistence details.

    -v <vendor-path>: Add <vendor-path> to $GOPATH.

    -p <profile>: Run the tests under a system variable profile and compare the results
        with the default results. See "System Variable Profiles" above.
        Example: ./run-tests.sh -p profiles/example.toml
        With -r, record r/<test-name>.<profile-name>.result for each test whose
        rows, errors or warnings differ from the default. See "Result files for a profile" above.

    -T <dir>: Use the tests in <dir>/t and the results in <dir>/r instead of the ones here.
        Works with -t, -r and -p. See "Tests Outside This Directory" above.
        Example: ./run-tests.sh -T <dir> -p profiles/example.toml
```

### `run-tests-next-gen.sh` Notes

- This script bootstraps a real TiKV cluster and then runs `run-tests.sh`.
- It requires several TCP ports to be available:
    - pd: 2379, 2380, 2381, 2383, 2384
    - tikv: 20160, 20161, 20162, 20180, 20181, 20182
    - tikv-worker: 19000
- All options supported by `run-tests.sh` can be passed to `run-tests-next-gen.sh`.

---

## How It Works

- Test cases are defined in `t/*.test`.
- Each test is executed against a TiDB server (with or without a real TiKV backend).
- Results are compared with expected outputs in `r/*.result`.
- Statistics are loaded from `s/*.json`.
- To generate new `.result` and `.json` files from execution, use the `-r` parameter.

---

## Typical Workflows

### Regression Testing After Code Changes

After modifying TiDB code, run:

```sh
make dev
```
or
```sh
make integrationtest
```

This will run the integration tests and help you identify any changes in execution plans.

### Adding or Updating Test Cases

1. Add a new `.test` file to the `t/` directory, or append queries to an existing file.
2. Generate new expected results by running:

    ```sh
    cd tests/integrationtest
    ./run-tests.sh -r [casename]
    ```

---

## Debugging Integration Tests

### Visual Studio Code

1. Add a configuration to `.vscode/launch.json` (example below). You can adjust the config file or backend as needed.
> If you want to change some configurations, such as using `TiKV` to run integration tests or others, you can modify `pkg/config/config.toml.example`.
    ```json
    {
        "version": "0.2.0",
        "configurations": [
            {
                "name": "Debug TiDB With Default Config",
                "type": "go",
                "request": "launch",
                "mode": "auto",
                "program": "${fileWorkspaceFolder}/cmd/tidb-server",
                "args": ["--config=${fileWorkspaceFolder}/pkg/config/config.toml.example"]
            }
        ]
    }
    ```

2. Start TiDB-Server using the **Run and Debug** view or press **F5**.
3. Connect with any MySQL client (default: port 4000, user `root`, no password):

    ```sh
    mysql --comments --host 127.0.0.1 --port 4000 -u root
    ```

### Goland

See the [TiDB Dev Guide](https://pingcap.github.io/tidb-dev-guide/get-started/setup-an-ide.html#run-or-debug) for instructions on running or debugging TiDB-Server with or without TiKV. Use any MySQL client to run SQLs.

---

## Notes

- Use `run-tests-next-gen.sh` for testing with a real TiKV cluster.
- Use `run-tests.sh` for classic or local integration testing.
- For more details on test case structure and contributing new tests, see the comments and examples in the `t/` directory.

---
