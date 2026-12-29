🥟 Dumpling
============

[![API Docs](https://img.shields.io/badge/go.dev-reference-007d9c?logo=go&logoColor=white)](https://pkg.go.dev/github.com/pingcap/tidb/dumpling)

**Dumpling** is a tool and a Go library for creating an SQL dump from a MySQL-compatible database.
It is intended to replace `mysqldump` and `mydumper` when targeting TiDB.

You may read the original [design document](https://github.com/pingcap/community/blob/master/archive/misc/rfc/2019-12-06-dumpling.md). The end-user documentation is available here: [en](https://docs.pingcap.com/tidb/stable/dumpling-overview), [zh](https://docs.pingcap.com/zh/tidb/stable/dumpling-overview), [ja](https://docs.pingcap.com/ja/tidb/stable/dumpling-overview).

Features
--------

> Dumpling is in active development. Contributions are welcomed!

- [x] SQL dump is split into multiple files (like `mydumper`) for easy management.
- [x] Export multiple tables in parallel to speed up execution.
- [x] Multiple output formats: SQL, CSV, ...
- [x] Write to cloud storage (S3, GCS) natively
- [x] Advanced table filtering

Any questions? Discord, Slack and other contact options can be found [here](https://docs.pingcap.com/tidb/stable/support)

<<<<<<< HEAD
=======
Password input
--------------

Use `--ask-password` (or `-a`) to enter the database password at a terminal without
echoing it or putting it in shell history and process arguments:

```bash
dumpling -h 127.0.0.1 -P 4000 -u backup --ask-password -o ./export
```

The prompt requires a controlling terminal and fails if none is available, rather
than reading a password from a pipe. Input uses the terminal's standard line
editing and platform-dependent line length limit. Press Enter to submit
(including an empty password), or Ctrl-C to cancel. Terminal settings are
restored on completion and on INT/TERM/HUP/QUIT. The option cannot be combined
with `--password`/`-p` (including `--password=`) or
`--dump-service`. Existing `-p <password>` behavior is unchanged; omitting both
password options continues to use an empty password without prompting.

TLS server verification
-----------------------

When connecting over TCP with `--ca` or a client certificate and key, Dumpling
verifies that the server certificate is trusted and covers the host passed to
`-h`. If you connect by IP address, the certificate must include that IP in
its subject alternative names.

Use `--ca` to trust a private CA. With only `--cert` and `--key`, Dumpling uses
the system trust store to verify the server. The client certificate and key
authenticate Dumpling to the server when requested.

>>>>>>> bbd48bcef63 (util, dumpling, lightning: verify TLS server certificates and hostnames (#75568))
Building
--------

1. Under directory `tidb`
2. Run `make build_dumpling` to compile. The output is in `bin/dumpling`.
3. Run `make dumpling_unit_test` to run the unit tests.
4. Run `make dumpling_integration_test` to run integration tests. For integration test:
  - The following executables must be copied or generated or linked into these locations:
    * `bin/sync_diff_inspector` (download from [tidb-enterprise-tools-latest-linux-amd64](http://download.pingcap.org/tidb-enterprise-tools-latest-linux-amd64.tar.gz))
    * `bin/tidb-server` (download from [tidb-master-linux-amd64](https://download.pingcap.org/tidb-master-linux-amd64.tar.gz))
    * `bin/tidb-lightning` (download from [tidb-toolkit-latest-linux-amd64](https://download.pingcap.org/tidb-toolkit-latest-linux-amd64.tar.gz))
    * `bin/minio` (download from <https://min.io/download>)
    * Now, you can run `sh ./dumpling/install.sh` to get the above binary files.
  - The following programs must be installed:
    * `mysql` (the CLI client)
  - There must be a local mysql server listening on `127.0.0.1:3306`, and an active user with no password that can be connected through this TCP address.

License
-------

Dumpling is under the Apache 2.0 license. See the [LICENSE](../LICENSE) file for details.
