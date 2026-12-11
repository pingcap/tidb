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

//! Go `pkg/session/test/nontransactionaltest/nontransactional_test.go` (`TestNonTransactionalDMLErrorMessage`, `TestNonTransactionalDmlIgnoreMaxExecutionTime`), on the mock store through the session, as Go's testkit
//! runs them.

use crate::support::testkit::*;

const BATCH_DML_ERROR: &str = "github.com/pingcap/tidb/pkg/session/batchDMLError";

fn fill(tk: &mut TestKit) {
    for i in 0..100 {
        tk.must_exec(&format!("insert into t values ('{i}', {})", i * 2));
    }
}

/// Go `require.EqualError` on a `terror`: `[session:8143]` and the message.
fn assert_job_failed(err: Option<tidb_terror::MysqlError>, message: &str) {
    let err = err.expect("the batch fails");
    assert_eq!(err.code, 8143, "{}", err.message);
    assert_eq!(err.message, message);
}

/// Go `TestNonTransactionalDMLErrorMessage`.
#[test]
fn test_non_transactional_dml_error_message() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_max_chunk_size=35");
    tk.must_exec("use test");
    tk.must_exec("create table t(a int, b int, primary key(a, b) clustered)");
    tk.must_exec("create table t1(a int, b int, primary key(a, b) clustered)");
    fill(&mut tk);
    tk.must_exec("set @@tidb_nontransactional_ignore_error=1");
    // Go's testkit sees `errors.Annotate(err, "Early return: error occurred in
    // the first job. All jobs are canceled")`; the server sends the cause,
    // which is what this session answers.
    let first_job = "injected batch(non-transactional) DML error";
    {
        let _fp = tidb_failpoint::enable_for_test(BATCH_DML_ERROR, "return(true)");
        for sql in [
            "batch on a limit 3 insert into t1 select * from t",
            "batch on a limit 3 insert into t1 select * from t on duplicate key update t1.b=t.b",
            "batch on a limit 3 delete from t",
            "batch on a limit 3 update t set b = 42",
        ] {
            let err = tk.exec_to_err(sql).expect("the batch fails");
            assert_eq!(err.message, first_job, "{sql}");
        }
    }

    tk.must_exec("truncate t");
    tk.must_exec("truncate t1");
    fill(&mut tk);
    tk.must_exec("set @@tidb_nontransactional_ignore_error=1");

    let contains = |tk: &mut TestKit, sql: &str, expected: &str| {
        let _fp = tidb_failpoint::enable_for_test(BATCH_DML_ERROR, "1*return(false)->return(true)");
        let err = tk.exec_to_err(sql).expect("the batch fails");
        assert!(err.message.contains(expected), "{sql}: {}", err.message);
    };
    contains(
        &mut tk,
        "batch on a limit 3 insert into t1 select * from t",
        "33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5, injected batch(non-transactional) DML error;\n",
    );
    contains(
        &mut tk,
        "batch on a limit 3 insert into t1 select * from t on duplicate key update t1.b=t.b",
        "33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5 ON DUPLICATE KEY UPDATE `t1`.`b`=`t`.`b`, injected batch(non-transactional) DML error;\n",
    );
    contains(
        &mut tk,
        "batch on a limit 3 update t set b = 42",
        "33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: UPDATE `test`.`t` SET `b`=42 WHERE `a` BETWEEN 3 AND 5, injected batch(non-transactional) DML error;\n",
    );

    tk.must_exec("set @@global.tidb_redact_log=marker");
    contains(
        &mut tk,
        "batch on a limit 3 update t set b = 32",
        "33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: \u{2039}UPDATE `test`.`t` SET `b`=32 WHERE `a` BETWEEN 3 AND 5\u{203a}, injected batch(non-transactional) DML error;\n",
    );
    tk.must_exec("set @@global.tidb_redact_log=0");

    contains(
        &mut tk,
        "batch on a limit 3 delete from t",
        "33/34 jobs failed in the non-transactional DML: job id: 2, estimated size: 3, sql: DELETE FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5, injected batch(non-transactional) DML error;\n",
    );

    tk.must_exec("truncate t");
    tk.must_exec("truncate t1");
    fill(&mut tk);
    tk.must_exec("set @@tidb_nontransactional_ignore_error=0");

    for (sql, job_sql) in [
        ("batch on a limit 3 insert into t1 select * from t", "INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5"),
        (
            "batch on a limit 3 insert into t1 select * from t on duplicate key update t1.b=t.b",
            "INSERT INTO `test`.`t1` SELECT * FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5 ON DUPLICATE KEY UPDATE `t1`.`b`=`t`.`b`",
        ),
        ("batch on a limit 3 update t set b = b + 42", "UPDATE `test`.`t` SET `b`=(`b` + 42) WHERE `a` BETWEEN 3 AND 5"),
        ("batch on a limit 3 delete from t", "DELETE FROM `test`.`t` WHERE `a` BETWEEN 3 AND 5"),
    ] {
        let _fp = tidb_failpoint::enable_for_test(BATCH_DML_ERROR, "1*return(false)->return(true)");
        assert_job_failed(
            tk.exec_to_err(sql),
            &format!("non-transactional job failed, job id: 2, total jobs: 34. job range: [KindInt64 3, KindInt64 5], job sql: job id: 2, estimated size: 3, sql: {job_sql}, err: injected batch(non-transactional) DML error"),
        );
    }
}

/// Go `TestNonTransactionalDmlIgnoreMaxExecutionTime`: building the shard
/// jobs runs with `MaxExecutionTime` 0, restored once the jobs are built.
/// Go also reads `ShowProcess().MaxExecutionTime`, which this session does
/// not expose; the variables it restores are checked instead.
#[test]
fn test_non_transactional_dml_ignore_max_execution_time() {
    let mut tk = TestKit::new();
    tk.must_exec("set @@tidb_max_chunk_size=10");
    tk.must_exec("set @@max_execution_time=1000");
    tk.must_exec("set @@tidb_dml_max_execution_time=1000");
    tk.must_exec("use test");
    tk.must_exec("create table t(a int, b int, key(a))");
    for i in 0..100 {
        tk.must_exec(&format!("insert into t values ({i}, {})", i * 2));
    }
    let _fp = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/session/CheckMaxExecutionTime",
        "return(true)",
    );
    tk.must_exec("batch on a limit 10 update t set b = b + 1 where b > 0");
    tk.must_query("select @@max_execution_time, @@tidb_dml_max_execution_time")
        .check(["1000 1000"]);

    tk.must_exec("update t set b = b + 1 where a = 0");
}
