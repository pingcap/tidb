// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Statements about DML and point reads whose answers differed from Go's
//! (`testdata/fix_a06_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a06_go.txt":
    auto_id_overflow_of_a_selected_row_is_an_error,
    ignore_on_duplicate_returns_the_partition_error,
    omitted_auto_increment_column_without_a_default,
    update_a_generated_column_to_its_default,
    prepared_point_get_warns_of_its_keys_once,
    a_stale_read_refuses_temporary_and_cached_tables,
    do_leaves_found_rows,
    tablesample_has_no_commit_ts,
}

/// A path no other test writes to.
fn outfile(name: &str) -> String {
    std::env::temp_dir()
        .join(format!("fix-a06-{name}-{}.data", std::process::id()))
        .to_string_lossy()
        .into_owned()
}

/// Go `SelectIntoExec` evaluates the query on the statement's context, so its
/// warnings are the statement's.
#[test]
fn select_into_outfile_keeps_its_warnings() {
    let outfile = outfile("warnings");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table t(c varchar(5))", "insert into t values('abc')"]);
    exec_all(&mut tk, &[&format!("select 1/0, cast('1x' as signed), c+1 from t into outfile '{outfile}'")]);
    let warnings = warning_codes(&mut tk);
    std::fs::remove_file(&outfile).unwrap();
    assert_eq!(warnings, ["1365", "1292", "1292"]);
}

/// Go `buildSelectInto` has an empty schema, so INSERT and REPLACE find no
/// column to take from a SELECT ... INTO OUTFILE.
#[test]
fn insert_from_select_into_outfile_has_no_columns() {
    let outfile = outfile("insert");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table t(a int)", "create table u(a int)", "insert into t values(1)"]);
    for sql in [
        format!("insert into u select a from t into outfile '{outfile}'"),
        format!("replace into u select a from t into outfile '{outfile}'"),
        format!("insert into u (select a from t into outfile '{outfile}')"),
    ] {
        assert_eq!(error(&mut tk, &sql).code, 1136, "{sql}");
    }
    assert!(q(&mut tk, "select * from u").is_empty());
    assert!(!std::path::Path::new(&outfile).exists());
}

/// Go `LoadDataWorker.setResult`: what building a SET expression warns counts
/// once for each record.
#[test]
fn load_data_repeats_the_set_expressions_warnings() {
    run_load_data_cases(
        &[
            ("ex", "create table t(a int, c int)", b"", "", ""),
            (
                "ld",
                "load data local infile '/x' into table t(a) set c='3a'+0",
                b"1\n2\n",
                "ok affected=2 msg=\"Records: 2  Deleted: 0  Skipped: 0  Warnings: 2\"",
                "[[Warning 1292 Truncated incorrect DOUBLE value: '3a'] [Warning 1292 Truncated incorrect DOUBLE value: '3a']]",
            ),
            ("q", "select * from t", b"", "[[1 3] [2 3]]", ""),
        ],
        1960,
    );
}

/// The info of an OK packet is the statement's own: Go's `ResetContextOfStmt`
/// empties it for BEGIN and ROLLBACK too.
#[test]
fn begin_and_rollback_have_no_info() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table t(a int)"]);
    for begin in ["begin", "begin pessimistic", "start transaction"] {
        exec_all(&mut tk, &["insert into t values(1),(2)"]);
        assert_eq!(tk.statement_message(), "Records: 2  Duplicates: 0  Warnings: 0");
        exec_all(&mut tk, &[begin]);
        assert_eq!(tk.statement_message(), "", "{begin}");
        exec_all(&mut tk, &["insert into t values(1),(2)", "rollback"]);
        assert_eq!(tk.statement_message(), "", "rollback");
    }
}

/// A server of the S3 calls LOAD DATA makes, over one bucket's `objects`: it
/// lists them and serves their bytes, ranges included. Answers its address.
fn s3_server(objects: &'static [(&'static str, &'static [u8])]) -> std::net::SocketAddr {
    use std::io::{BufRead, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let serve = move |mut stream: std::net::TcpStream| -> std::io::Result<()> {
        let mut reader = std::io::BufReader::new(stream.try_clone()?);
        loop {
            let mut line = String::new();
            if reader.read_line(&mut line)? == 0 {
                return Ok(());
            }
            let mut from = None;
            loop {
                let mut header = String::new();
                reader.read_line(&mut header)?;
                if header.trim().is_empty() {
                    break;
                }
                if let Some(range) = header.to_ascii_lowercase().strip_prefix("range: bytes=") {
                    from = range.split('-').next().and_then(|start| start.parse::<usize>().ok());
                }
            }
            let target = line.split(' ').nth(1).unwrap_or_default();
            let path = target.split('?').next().unwrap_or_default();
            let (status, extra, body) = match objects.iter().find(|(name, _)| path == format!("/bkt/{name}")) {
                Some((_, data)) => {
                    let start = from.unwrap_or(0).min(data.len());
                    let range = format!("Content-Range: bytes {start}-{}/{}\r\n", data.len() - 1, data.len());
                    (if from.is_some() { "206 Partial Content" } else { "200 OK" }, range, data[start..].to_vec())
                }
                None => {
                    let listed: String = objects
                        .iter()
                        .map(|(name, data)| {
                            format!(
                                "<Contents><Key>{name}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                                 <ETag>\"e\"</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                                data.len()
                            )
                        })
                        .collect();
                    let body = format!(
                        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>bkt</Name><Prefix></Prefix>\
                         <KeyCount>{}</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{listed}</ListBucketResult>",
                        objects.len()
                    );
                    ("200 OK", String::new(), body.into_bytes())
                }
            };
            let head = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nETag: \"e\"\r\nx-amz-bucket-region: us-east-1\r\n{extra}\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes())?;
            if !line.starts_with("HEAD ") {
                stream.write_all(&body)?;
            }
        }
    };
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            std::thread::spawn(move || serve(stream));
        }
    });
    addr
}

/// Go `LoadDataWorker.loadRemote`: a URL without LOCAL is read from the object
/// store, every file a pattern matches with its own ignored lines; a path on
/// the server is refused (Go's `loadremotetest` over a fake GCS server).
#[test]
fn load_data_reads_an_object_stores_files() {
    let addr = s3_server(&[("d/a1.csv", b"h\th\n1\t2\n3\t4\n"), ("d/a2.csv", b"h\th\n5\t6\n"), ("d/b.csv", b"7\t8\n")]);
    let query = format!("access-key=ak&secret-access-key=sk&region=us-east-1&force-path-style=true&endpoint=http://{addr}");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table t(a int, b int)"]);
    let load = format!("load data infile 's3://bkt/d/b.csv?{query}' into table t");
    assert_eq!(error(&mut tk, &load).code, 8158);
    exec_all(&mut tk, &["set global tidb_cloud_storage_allowed_endpoints = '127.0.0.1'", &load]);
    assert_eq!(tk.statement_message(), "Records: 1  Deleted: 0  Skipped: 0  Warnings: 0");
    exec_all(&mut tk, &[&format!("load data infile 's3://bkt/d/a*.csv?{query}' into table t ignore 1 lines")]);
    assert_eq!(tk.statement_message(), "Records: 3  Deleted: 0  Skipped: 0  Warnings: 0");
    assert_eq!(q(&mut tk, "select a, b from t order by a"), [["1", "2"], ["3", "4"], ["5", "6"], ["7", "8"]]);
    let refused = error(&mut tk, "load data infile '/tmp/a.csv' into table t");
    assert_eq!(refused.code, 8154, "{}", refused.message);
}

/// Go `TestLoadDataEndpointDomains`: which storage URLs LOAD DATA may read, with
/// and without SEM. Compile only: an accepted source opens no connection.
#[test]
fn load_data_reads_only_from_allowed_endpoints() {
    use tidb_executor::load_data::LoadDataExec as _;
    struct SemOff;
    impl Drop for SemOff {
        fn drop(&mut self) {
            tidb_sem::disable();
        }
    }
    const SOURCE: &str = "s3://bucket/data.csv?secret-access-key=secret-value&endpoint=";
    const CUSTOM: &str = "https://storage.example.com";
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table e(a int)"]);
    let check = |tk: &mut Session, path: &str, local: bool, allowed: bool| {
        let sql = format!("load data {}infile '{path}' into table e", if local { "local " } else { "" });
        let tidb_ast::Stmt::Dml(statement) = tidb_parser::parse(&sql).unwrap() else { panic!("{sql}") };
        let tidb_ast::DmlStmt::LoadData(load) = &*statement else { panic!("{sql}") };
        match tk.prepare_load_data(load) {
            Ok(_) => assert!(allowed, "{sql}"),
            Err(refused) => {
                let refused = refused.to_mysql_error();
                assert!(!allowed && refused.code == 8158, "{sql}: {}", refused.message);
                assert!(!refused.message.contains("secret-value"), "{}", refused.message);
            }
        }
    };
    // SEM refuses SET of this variable to a user without the restricted
    // privilege, so it is off while the setting changes.
    let allow = |tk: &mut Session, sem: bool, value: &str| {
        tidb_sem::disable();
        exec_all(tk, &[&format!("set global tidb_cloud_storage_allowed_endpoints = {value}")]);
        if sem {
            tidb_sem::enable();
        }
    };
    for sem in [false, true] {
        let _off = sem.then(|| {
            tidb_sem::enable();
            SemOff
        });
        check(&mut tk, "gs://bucket/data.csv", false, true);
        check(&mut tk, SOURCE, false, true);
        for scheme in ["azure", "azblob"] {
            let account = |name: &str| format!("{scheme}://bucket/data.csv?account-name={name}&sas-token=secret-value");
            check(&mut tk, &account("account123"), false, true);
            check(&mut tk, &account("invalid_name"), false, false);
            check(&mut tk, &account("invalid_name"), true, true);
        }
        for (endpoint, allowed) in [
            ("https://storage.googleapis.com", true),
            ("https://oss-cn-hangzhou.aliyuncs.com", true),
            ("https://s3.us-east-1.amazonaws.com", false),
            (CUSTOM, false),
        ] {
            check(&mut tk, &format!("{SOURCE}{endpoint}"), false, allowed);
        }
        check(&mut tk, "gs://bucket/data.csv?endpoint=https://storage.googleapis.com", false, false);
        check(&mut tk, "oss://bucket/data.csv?endpoint=https://oss-cn-hangzhou.aliyuncs.com", false, false);
        check(&mut tk, &format!("{SOURCE}{CUSTOM}"), true, true);
        check(&mut tk, &format!("/tmp/data%zz.csv?endpoint={CUSTOM}"), true, true);
        check(&mut tk, "s3://bucket/%zz?secret-access-key=secret-value", false, false);
        allow(&mut tk, sem, "'Storage.Example.COM'");
        check(&mut tk, &format!("{SOURCE}{CUSTOM}"), false, true);
        for path in [
            format!("{SOURCE}https://sub.storage.example.com"),
            format!("{SOURCE}https://storage.example.org"),
            "gs://bucket/data.csv?EndPoint=https://storage.example.org".to_owned(),
            "azblob://bucket/data.csv?%65ndpoint=https://storage.example.org".to_owned(),
            format!("{SOURCE}https://storage.googleapis.com&endpoint=https://storage.example.org"),
            "s3://bucket/data.csv?region=%zz&secret-access-key=secret-value".to_owned(),
        ] {
            check(&mut tk, &path, false, false);
        }
        allow(&mut tk, sem, "'storage.example.com, *'");
        check(&mut tk, &format!("{SOURCE}https://storage.example.org"), false, true);
        check(&mut tk, &format!("{SOURCE}https://storage.example.org&endpoint=file://storage.example.com"), false, false);
        allow(&mut tk, sem, "default");
    }
    // Go `buildImportInto` checks its source the same way.
    let refused = error(&mut tk, &format!("import into e from '{SOURCE}{CUSTOM}'"));
    assert_eq!(refused.code, 8158, "{}", refused.message);
    assert!(refused.message.contains("tidb_cloud_storage_allowed_endpoints"), "{}", refused.message);
    assert!(!refused.message.contains("secret-value"), "{}", refused.message);
    let invalid = error(&mut tk, "set global tidb_cloud_storage_allowed_endpoints = 'https://user:secret-value@example.com'");
    assert_eq!(invalid.code, 1231, "{}", invalid.message);
    assert!(!invalid.message.contains("secret-value"), "{}", invalid.message);
    assert_eq!(error(&mut tk, "set tidb_cloud_storage_allowed_endpoints = '*'").code, 1229);
}

/// Go `RunImportQuery`: an executor that only stops on the kill signal of its
/// session stops when the worker's context ends.
#[test]
fn a_cancelled_import_query_stops_its_executors() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table dst(a int)", "create table src(a int)", "insert into src values(1)"]);
    let sql = "import into dst from select sleep(60) from src";
    let captured = tk
        .with_committed_snapshot(|tk| {
            let ctx = tk.plan_import_query_for_test(sql).unwrap();
            tk.capture_query_source(sql, &ctx).unwrap()
        })
        .unwrap();
    let mut worker = stack.factory.open_session(session_context(2)).expect("session opens");
    let (ctx, cancel) = tidb_gocontext::Context::with_cancel(&tidb_gocontext::Context::background());
    let (tx, _rx) = tidb_goruntime::chan::unbounded();
    let started = std::time::Instant::now();
    let canceller = std::thread::spawn(move || {
        std::thread::sleep(std::time::Duration::from_millis(300));
        cancel.cancel();
    });
    let query = tidb_dxf_importinto::ImportQuery {
        source: &captured,
        import_sql: sql,
        column_cnt: 1,
        mem_quota: 1 << 30,
        exec_details: &std::sync::Arc::default(),
    };
    let result = worker.run_import_query(&ctx, &query, &tx);
    canceller.join().unwrap();
    assert!(result.is_err());
    assert!(started.elapsed() < std::time::Duration::from_secs(30), "{:?}", started.elapsed());
}
