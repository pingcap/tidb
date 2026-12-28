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

//! Go master `pkg/ddl/masking_policy_test.go` (ff28966df44), the parts a
//! query does not need masked results to observe: query-time masking is not
//! ported, so `select` assertions of masked values are left out.

use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tidb_goruntime::sync::Mutex;

const DDL: &str = "github.com/pingcap/tidb/pkg/ddl/";

fn new_tk(stack: &UnistoreClusterStack, id: u64) -> crate::testkit::TestKit {
    let mut tk = testkit(stack, id);
    tk.must_exec("create database if not exists test");
    tk.must_exec("use test");
    tk
}

/// Go `lastDDLJobQuery`.
fn last_ddl_job_query(tk: &mut crate::testkit::TestKit) -> String {
    tk.must_query("admin show ddl job queries limit 1").rows()[0][1].clone()
}

/// Pauses the submitter at a failpoint until released (Go's
/// `close(prepared); <-release`), once.
struct Pause {
    prepared: tidb_goruntime::chan::Receiver<()>,
    release: tidb_goruntime::chan::Sender<()>,
}

fn pause_at(failpoints: &[&str], filter: fn(&mut dyn std::any::Any) -> bool) -> (Pause, Vec<tidb_failpoint::Guard>) {
    let (prepared_tx, prepared) = tidb_goruntime::chan::unbounded::<()>();
    let (release, release_rx) = tidb_goruntime::chan::unbounded::<()>();
    let state = std::sync::Arc::new((Mutex::new(Some(prepared_tx)), Mutex::new(release_rx)));
    let guards = failpoints
        .iter()
        .map(|name| {
            let state = std::sync::Arc::clone(&state);
            tidb_failpoint::enable_call_for_test(&format!("{DDL}{name}"), move |arg| {
                if !filter(arg) {
                    return;
                }
                let Some(prepared) = state.0.lock().unwrap().take() else {
                    return;
                };
                prepared.send(()).unwrap();
                let _ = state.1.lock().unwrap().recv();
            })
        })
        .collect();
    (Pause { prepared, release }, guards)
}

fn any_arg(_: &mut dyn std::any::Any) -> bool {
    true
}

impl Pause {
    fn wait(&self) {
        self.prepared
            .recv_timeout(std::time::Duration::from_secs(60))
            .expect("the statement reached the failpoint");
    }
    fn release(self) {
        let _ = self.release.send(());
    }
}

/// Go `TestMaskingPolicyInvalidNameCharacters`.
#[test]
fn test_masking_policy_invalid_name_characters() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2200);
    tk.must_exec("drop table if exists t");
    tk.must_exec("create table t (c char(120))");
    for name in ["`p*`", "`p/x`", "`p*/x`", "`p*x/`"] {
        for sql in [
            format!("create masking policy {name} on t(c) as c"),
            format!("alter table t add masking policy {name} on (c) as c"),
        ] {
            let error = tk.must_exec_to_err(&sql).error_string();
            assert!(error.contains("Cannot use character * or / in masking policy name"), "{sql}: {error}");
        }
    }
    tk.must_exec("create masking policy valid_name on t(c) as c");
    tk.must_exec("alter table t drop masking policy valid_name");
    tk.must_exec("alter table t add masking policy another_valid_name on (c) as c");
    tk.must_exec("alter table t drop masking policy another_valid_name");
}

/// Go `TestMaskingPolicyRejectFoldedDependencies`.
#[test]
fn test_masking_policy_reject_folded_dependencies() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2202);
    tk.must_exec("create table t_dependencies(a varchar(20), b varchar(20))");
    for expr in ["if(1,a,b)", "case when 1 then a else b end", "ifnull(a,b)"] {
        tk.must_get_err_code(
            &format!("create masking policy p on t_dependencies(a) as {expr}"),
            tidb_errno::errcode::ErrMaskingPolicyExprInvalidColumn,
        );
    }
    tk.must_exec("create masking policy p on t_dependencies(a) as mask_full(a)");
    tk.must_get_err_code(
        "alter table t_dependencies modify masking policy p set expression=if(1,a,b)",
        tidb_errno::errcode::ErrMaskingPolicyExprInvalidColumn,
    );

    // Go master f4afcbefd2: the stored syntax is checked before function
    // construction can drop a reference (NOT NULL `ifnull`, unsigned `>= 0`),
    // and nothing is saved, so dropping `b` exposes no dependency.
    struct Case {
        name: &'static str,
        columns: &'static str,
        values: &'static str,
        valid_expr: &'static str,
        original: &'static str,
        masked: &'static str,
        invalid: &'static [(&'static str, u16)],
    }
    use tidb_errno::errcode::{ErrMaskingPolicyExprInvalidColumn as INVALID, ErrUnsupportedDDLOperation as UNSUPPORTED};
    let cases = [
        Case {
            name: "not_null",
            columns: "a varchar(20) not null default '', b varchar(20) not null default ''",
            values: "'secret', 'backup'",
            valid_expr: "mask_full(a)",
            original: "secret",
            masked: "XXXXXX",
            invalid: &[
                ("mask_full(ifnull(a,b))", INVALID),
                ("mask_full(ifnull(t_dependencies.a,t_dependencies.b))", INVALID),
                ("mask_full(ifnull(test.t_dependencies.a,test.t_dependencies.b))", INVALID),
                ("if(1,a,b)", INVALID),
                ("case when 1 then a else b end", INVALID),
                // Go fc2f94543c: DEFAULT() is refused as syntax first.
                ("default(b)", UNSUPPORTED),
                ("concat(a, default(t_dependencies.b))", UNSUPPORTED),
                ("if(1,a,default(b))", UNSUPPORTED),
            ],
        },
        Case {
            name: "unsigned",
            columns: "a bigint unsigned not null default 0, b bigint unsigned not null default 0",
            values: "7, 9",
            valid_expr: "a",
            original: "7",
            masked: "7",
            invalid: &[("b >= 0", INVALID), ("b >= default(a)", UNSUPPORTED), ("test.t_dependencies.b >= 0", INVALID)],
        },
    ];
    let query = "select column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p'";
    for case in &cases {
        for &(expr, code) in case.invalid {
            for operation in ["create", "replace", "modify"] {
                let name = format!("{}/{expr}/{operation}", case.name);
                tk.must_exec("drop table if exists t_dependencies");
                tk.must_exec(&format!("create table t_dependencies({})", case.columns));
                tk.must_exec(&format!("insert into t_dependencies values ({})", case.values));
                let mut result = case.original;
                if operation != "create" {
                    tk.must_exec(&format!("create masking policy p on t_dependencies(a) as {}", case.valid_expr));
                    result = case.masked;
                }
                let before = tk.must_query(query).rows().to_vec();
                let stmt = match operation {
                    "replace" => format!("create or replace masking policy p on t_dependencies(a) as {expr}"),
                    "modify" => format!("alter table t_dependencies modify masking policy p set expression={expr}"),
                    _ => format!("create masking policy p on t_dependencies(a) as {expr}"),
                };
                tk.must_get_err_code(&stmt, code);
                assert_eq!(tk.must_query(query).rows(), before, "{name}");
                // A schema change must not expose a saved dependency on b.
                tk.must_exec("alter table t_dependencies drop column b");
                tk.must_query("select a from t_dependencies").check([result]);
                tk.must_exec("drop table t_dependencies");
            }
        }
    }

    // Go's target references.
    tk.must_exec("create table t_valid(a varchar(20) not null default 'redacted', b varchar(20) not null default 'redacted')");
    tk.must_exec("insert into t_valid values ('secret', 'hidden')");
    for (expr, result) in [
        ("mask_full(a)", "XXXXXX"),
        ("mask_full(ifnull(a,a))", "XXXXXX"),
        ("mask_full(test.t_valid.a)", "XXXXXX"),
        ("if(1,a,a)", "secret"),
    ] {
        tk.must_exec(&format!("create or replace masking policy p_valid on t_valid(a) as {expr}"));
        tk.must_query("select a from t_valid").check([result]);
        tk.must_exec(&format!("alter table t_valid modify masking policy p_valid set expression={expr}"));
        tk.must_query("select a from t_valid").check([result]);
    }
    for expr in ["default(a)", "concat(default(t_valid.A), '-', a)", "default(t_valid.missing)"] {
        tk.must_get_err_code(&format!("create or replace masking policy p_valid on t_valid(a) as {expr}"), UNSUPPORTED);
        tk.must_get_err_code(&format!("alter table t_valid modify masking policy p_valid set expression={expr}"), UNSUPPORTED);
    }
    tk.must_get_err_code("create masking policy p_unknown on t_valid(a) as missing", tidb_errno::errcode::ErrBadField);
}

/// Go `TestMaskingPolicyDropMixedCaseDatabase`.
#[test]
fn test_masking_policy_drop_mixed_case_database() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2204);
    tk.must_exec("create database MixedCaseMask");
    tk.must_exec("create table MixedCaseMask.t(c varchar(20))");
    tk.must_exec("create masking policy p on MixedCaseMask.t(c) as mask_full(c)");
    tk.must_exec("drop database MixedCaseMask");
    tk.must_query("select count(*) from mysql.tidb_masking_policy").check(["0"]);
}

/// Go `TestMaskingPolicyChainedCaseOnlyRename`.
#[test]
fn test_masking_policy_chained_case_only_rename() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2206);
    tk.must_exec("create table a(c varchar(20))");
    tk.must_exec("insert into a values ('secret')");
    tk.must_exec("create masking policy p on a(c) as mask_full(c)");
    tk.must_exec("rename table a to tmp, tmp to A");
    tk.must_query("select table_name from mysql.tidb_masking_policy where policy_name='p'").check(["A"]);
}

/// Go `TestMaskingPolicyQualifiedRename`: renames drop the qualifiers of
/// the bound column.
#[test]
fn test_masking_policy_qualified_rename() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2208);
    tk.must_exec("create table t_qualified(a varchar(20), b varchar(20))");
    tk.must_exec("create masking policy p1 on t_qualified(a) as mask_full(t_qualified.a)");
    tk.must_exec("create masking policy p2 on t_qualified(b) as mask_full(test.t_qualified.b)");
    tk.must_exec("rename table t_qualified to u_qualified");
    tk.must_exec("create database rename_qualified");
    tk.must_exec("rename table u_qualified to rename_qualified.v_qualified");
    tk.must_query("select db_name, table_name, expression from mysql.tidb_masking_policy order by policy_name")
        .check([
            "rename_qualified v_qualified MASK_FULL(`a`)",
            "rename_qualified v_qualified MASK_FULL(`b`)",
        ]);
}

/// Go `updateMaskingPolicyNamesAfterRename`'s normalization for a row
/// whose expression still carries qualifiers (one written before create
/// normalized it).
#[test]
fn test_masking_policy_rename_normalizes_legacy_expression() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2209);
    tk.must_exec("create table t_legacy(a varchar(20))");
    tk.must_exec("create masking policy p on t_legacy(a) as mask_full(a)");
    tk.must_exec("update mysql.tidb_masking_policy set expression = 'MASK_FULL(`test`.`t_legacy`.`a`)' where policy_name='p'");
    tk.must_exec("rename table t_legacy to u_legacy");
    tk.must_query("select table_name, expression from mysql.tidb_masking_policy where policy_name='p'")
        .check(["u_legacy MASK_FULL(`a`)"]);
}

/// Go `TestMaskingPolicyExchangePartition`: the policies follow the
/// standalone table's id.
#[test]
fn test_masking_policy_exchange_partition() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2210);
    tk.must_exec("create table pt_mask(id int, c varchar(20)) partition by range(id) (partition p0 values less than (10))");
    tk.must_exec("create table nt_mask(id int, c varchar(20))");
    tk.must_exec("insert into pt_mask values (1, 'partition')");
    tk.must_exec("insert into nt_mask values (2, 'standalone')");
    tk.must_exec("create masking policy p on nt_mask(c) as 'X'");
    tk.must_exec("create masking policy p on pt_mask(c) as 'Y'");
    for _ in 0..2 {
        tk.must_exec("alter table pt_mask exchange partition p0 with table nt_mask");
        tk.must_query("select count(*) from mysql.tidb_masking_policy p join information_schema.tables t on p.table_id=t.tidb_table_id where p.db_name='test' and p.table_name='nt_mask' and t.table_name='nt_mask'").check(["1"]);
        tk.must_query("select count(*) from mysql.tidb_masking_policy p join information_schema.tables t on p.table_id=t.tidb_table_id where p.db_name='test' and p.table_name='pt_mask' and t.table_name='pt_mask'").check(["1"]);
    }
}

/// Go `TestMaskingPolicyRepartitionBinding`: the policy follows the table
/// to the id PARTITION BY / REMOVE PARTITIONING give it.
#[test]
fn test_masking_policy_repartition_binding() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2212);
    tk.must_exec("create table t_repartition(id int primary key, c varchar(20))");
    tk.must_exec("insert into t_repartition values (1, 'secret')");
    tk.must_exec("create masking policy p on t_repartition(c) as mask_full(c) restrict on (delete_select)");
    for sql in [
        "alter table t_repartition partition by hash(id) partitions 2",
        "alter table t_repartition remove partitioning",
    ] {
        tk.must_exec(sql);
        tk.must_query("select p.table_id = t.tidb_table_id from mysql.tidb_masking_policy p join information_schema.tables t on p.db_name=t.table_schema and p.table_name=t.table_name where p.policy_name='p' and p.table_name='t_repartition'").check(["1"]);
    }
}

/// Go `TestMaskingPolicyConcurrentAlterAttributes`: an alter of one
/// attribute keeps a concurrent enable.
#[test]
fn test_masking_policy_concurrent_alter_attributes() {
    for (n, sql) in [
        "alter table t_concurrent modify masking policy p set restrict on (delete_select)",
        "alter table t_concurrent modify masking policy p set expression=mask_null(c)",
    ]
    .into_iter()
    .enumerate()
    {
        let (stack, _users) = cop_backed_stack();
        let mut tk = new_tk(&stack, 2220 + n as u64 * 2);
        tk.must_exec("create table t_concurrent(c varchar(20))");
        tk.must_exec("create masking policy p on t_concurrent(c) as mask_full(c) disable");
        let mut other = new_tk(&stack, 2221 + n as u64 * 2);
        let (pause, _guards) = pause_at(&["beforeSubmitMaskingPolicyAlter"], |arg| {
            matches!(
                *arg.downcast_mut::<&'static str>().unwrap(),
                "AlterTableModifyMaskingPolicyRestrictOn" | "AlterTableModifyMaskingPolicyExpression"
            )
        });
        let done = std::thread::spawn(move || other.exec_to_err(sql).map(|error| error.error_string()));
        pause.wait();
        tk.must_exec("alter table t_concurrent enable masking policy p");
        pause.release();
        assert_eq!(done.join().unwrap(), None, "{sql}");
        tk.must_query("select status from mysql.tidb_masking_policy where table_name='t_concurrent'").check(["ENABLED"]);
        if sql.contains("restrict") {
            tk.must_query("select restrict_on from mysql.tidb_masking_policy where table_name='t_concurrent'").check(["DELETE_SELECT"]);
        } else {
            tk.must_query("select expression from mysql.tidb_masking_policy where table_name='t_concurrent'").check(["MASK_NULL(`c`)"]);
        }
    }
}

/// Go `onAlterMaskingPolicy`'s alter actions, the other way round from
/// `TestMaskingPolicyConcurrentAlterAttributes`: an ENABLE built from a
/// stale snapshot sets only the status.
#[test]
fn test_masking_policy_stale_enable_keeps_concurrent_expression() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2226);
    tk.must_exec("create table t_concurrent(c varchar(20))");
    tk.must_exec("create masking policy p on t_concurrent(c) as mask_full(c) disable");
    let mut other = new_tk(&stack, 2227);
    let (pause, _guards) = pause_at(&["beforeSubmitMaskingPolicyAlter"], |arg| {
        *arg.downcast_mut::<&'static str>().unwrap() == "AlterTableEnableMaskingPolicy"
    });
    let done = std::thread::spawn(move || {
        other
            .exec_to_err("alter table t_concurrent enable masking policy p")
            .map(|error| error.error_string())
    });
    pause.wait();
    tk.must_exec("alter table t_concurrent modify masking policy p set expression=mask_null(c)");
    tk.must_exec("alter table t_concurrent modify masking policy p set restrict on (ctas)");
    pause.release();
    assert_eq!(done.join().unwrap(), None);
    tk.must_query("select status, expression, restrict_on from mysql.tidb_masking_policy where table_name='t_concurrent'")
        .check(["ENABLED MASK_NULL(`c`) CTAS"]);
}

/// Go `TestMaskingPolicyAlterExpressionAfterConcurrentRename`.
#[test]
fn test_masking_policy_alter_expression_after_concurrent_rename() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2230);
    tk.must_exec("create table t_rename_expr(c varchar(20))");
    tk.must_exec("create masking policy p on t_rename_expr(c) as mask_full(c)");
    let mut other = new_tk(&stack, 2231);
    let (pause, guards) = pause_at(&["beforeSubmitMaskingPolicyAlter"], |arg| {
        *arg.downcast_mut::<&'static str>().unwrap() == "AlterTableModifyMaskingPolicyExpression"
    });
    let done = std::thread::spawn(move || {
        other
            .exec_to_err("alter table t_rename_expr modify masking policy p set expression=mask_null(c)")
            .map(|error| error.error_string())
    });
    pause.wait();
    tk.must_exec("alter table t_rename_expr rename column c to d");
    pause.release();
    assert_eq!(done.join().unwrap(), None);
    let policy = "select column_name,expression from mysql.tidb_masking_policy where table_name='t_rename_expr'";
    tk.must_query(policy).check(["d MASK_NULL(`d`)"]);
    drop(guards);
    // The query recorded in DDL history names the column as it is now.
    let query = last_ddl_job_query(&mut tk);
    tk.must_exec("drop table t_rename_expr");
    tk.must_exec("create table t_rename_expr(d varchar(20))");
    tk.must_exec("create masking policy p on t_rename_expr(d) as mask_full(d)");
    tk.must_exec(&query);
    tk.must_query(policy).check(["d MASK_NULL(`d`)"]);
}

/// Go `TestMaskingPolicyConcurrentCreateRename`.
#[test]
fn test_masking_policy_concurrent_create_rename() {
    for replace in [false, true] {
        let (stack, _users) = cop_backed_stack();
        let base = if replace { 2242 } else { 2240 };
        let mut tk = new_tk(&stack, base);
        tk.must_exec("create table t_create_rename(c varchar(20))");
        if replace {
            tk.must_exec("create masking policy p on t_create_rename(c) as mask_null(c)");
        }
        let mut other = new_tk(&stack, base + 1);
        let (pause, guards) = pause_at(&["beforeSubmitMaskingPolicyCreate"], any_arg);
        let sql = if replace {
            "create or replace masking policy p on t_create_rename(c) as mask_full(c) restrict on (insert_into_select, ctas) enable"
        } else {
            "create masking policy if not exists p on t_create_rename(c) as mask_full(c) restrict on (insert_into_select, ctas) enable"
        };
        let done = std::thread::spawn(move || other.exec_to_err(sql).map(|error| error.error_string()));
        pause.wait();
        tk.must_exec("alter table t_create_rename rename column c to d");
        pause.release();
        assert_eq!(done.join().unwrap(), None, "{sql}");
        let policy_sql = "select column_name,expression,status,restrict_on from mysql.tidb_masking_policy where table_name='t_create_rename'";
        let policy = ["d MASK_FULL(`d`) ENABLED INSERT_INTO_SELECT,CTAS"];
        tk.must_query(policy_sql).check(policy);
        drop(guards);
        let query = last_ddl_job_query(&mut tk);
        tk.must_exec("drop table t_create_rename");
        tk.must_exec("create table t_create_rename(d varchar(20))");
        if replace {
            tk.must_exec("create masking policy p on t_create_rename(d) as mask_null(d)");
        }
        tk.must_exec(&query);
        tk.must_query(policy_sql).check(policy);
    }
}

/// Go `TestMaskingPolicyConcurrentRenameTableHistoryQuery`: a statement
/// whose table was renamed (to another database too) while it was queued
/// is rescheduled on the new name, and its history query is valid there.
#[test]
fn test_masking_policy_concurrent_rename_table_history_query() {
    const FULL: &str = "create masking policy p on %s(c) as mask_full(c)";
    let cases: [(&str, &str, &str, &str); 8] = [
        ("create", "", "create masking policy if not exists p on t(c) as mask_full(c) restrict on (ctas) disable", "c MASK_FULL(`c`) DISABLED CTAS"),
        ("replace", "create masking policy p on %s(c) as mask_null(c)", "create or replace masking policy p on t(c) as mask_full(c)", "c MASK_FULL(`c`) ENABLED NONE"),
        ("add", "", "alter table t add masking policy p on (c) as mask_full(c) restrict on (ctas)", "c MASK_FULL(`c`) ENABLED CTAS"),
        ("expression", FULL, "alter table t modify masking policy p set expression = mask_null(c)", "c MASK_NULL(`c`) ENABLED NONE"),
        ("restrict", FULL, "alter table t modify masking policy p set restrict on (ctas)", "c MASK_FULL(`c`) ENABLED CTAS"),
        ("disable", FULL, "alter table t disable masking policy p", "c MASK_FULL(`c`) DISABLED NONE"),
        ("enable", "create masking policy p on %s(c) as mask_full(c) disable", "alter table t enable masking policy p", "c MASK_FULL(`c`) ENABLED NONE"),
        ("drop", FULL, "alter table t drop masking policy p", ""),
    ];
    let mut id = 2300;
    for (name, base, sql, want) in cases {
        for dst_db in ["mp_src", "mp_dst"] {
            id += 2;
            let (stack, _users) = cop_backed_stack();
            let mut tk = testkit(&stack, id);
            tk.must_exec("create database mp_src");
            tk.must_exec("create database mp_dst");
            tk.must_exec("create table mp_src.t(c varchar(20))");
            if !base.is_empty() {
                tk.must_exec(&base.replace("%s", "mp_src.t"));
            }
            let mut other = testkit(&stack, id + 1);
            other.must_exec("use mp_src");
            let (pause, guards) = pause_at(
                &[
                    "beforeSubmitMaskingPolicyCreate",
                    "beforeSubmitMaskingPolicyAlter",
                    "beforeSubmitMaskingPolicyDrop",
                ],
                any_arg,
            );
            let done = std::thread::spawn(move || other.exec_to_err(sql).map(|error| error.error_string()));
            pause.wait();
            tk.must_exec(&format!("rename table mp_src.t to {dst_db}.t2"));
            pause.release();
            assert_eq!(done.join().unwrap(), None, "{name}/{dst_db}");
            let policy_sql = "select db_name,table_name,column_name,expression,status,restrict_on from mysql.tidb_masking_policy where policy_name='p'";
            let policy: Vec<String> = if want.is_empty() {
                Vec::new()
            } else {
                vec![format!("{dst_db} t2 {want}")]
            };
            tk.must_query(policy_sql).check(&policy);
            drop(guards);
            let job = tk.must_query("admin show ddl jobs 1").rows()[0].clone();
            assert_eq!((job[1].as_str(), job[2].as_str()), (dst_db, "t2"), "{name}/{dst_db}");
            let query = last_ddl_job_query(&mut tk);
            tk.must_exec("drop database mp_src");
            tk.must_exec("drop database mp_dst");
            tk.must_exec(&format!("create database {dst_db}"));
            tk.must_exec(&format!("create table {dst_db}.t2(c varchar(20))"));
            if !base.is_empty() {
                tk.must_exec(&base.replace("%s", &format!("{dst_db}.t2")));
            }
            tk.must_exec(&format!("use {}", job[1]));
            tk.must_exec(&query);
            tk.must_query(policy_sql).check(&policy);
        }
    }
}

/// Go `TestMaskingPolicyRecoverTable` (without the masked reads): a failed
/// step publishes neither the table nor its policies; the retry restores
/// the policy bound to the recovered table.
#[test]
fn test_masking_policy_recover_table() {
    // As Go's: the emulated GC would delete what the recovery brings back.
    tidb_ddl_util::emulator_gc_disable();
    for (n, recover_sql) in ["recover table t_recover_mask", "flashback table t_recover_mask to recovered_mask"]
        .into_iter()
        .enumerate()
    {
        let (stack, _users) = cop_backed_stack();
        let mut tk = new_tk(&stack, 2400 + n as u64 * 2);
        tk.must_exec("create table t_recover_mask(c varchar(20))");
        tk.must_exec("insert into t_recover_mask values ('secret')");
        tk.must_exec("create masking policy p on t_recover_mask(c) as mask_full(t_recover_mask.c) restrict on (INSERT_INTO_SELECT)");
        tk.must_exec("insert into mysql.tidb(variable_name,variable_value) values ('tikv_gc_safe_point','20000101-00:00:00.000 +0000') on duplicate key update variable_value=values(variable_value)");
        tk.must_exec("drop table t_recover_mask");
        let _restore_error = tidb_failpoint::enable_for_test(&format!("{DDL}mockRestoreMaskingPolicyError"), "1*return(true)");
        let rolled_back = std::sync::Arc::new(AtomicBool::new(false));
        let observed = std::sync::Arc::new(Mutex::new(None::<(String, u16)>));
        let check = std::sync::Arc::new(Mutex::new(new_tk(&stack, 2401 + n as u64 * 2)));
        let _step = {
            let (rolled_back, observed, check) = (rolled_back.clone(), observed.clone(), check.clone());
            tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeTransitOneJobStep"), move |arg| {
                let job = arg.downcast_mut::<tidb_model::JobW>().unwrap();
                let job = job.job.as_ref().unwrap().read();
                if job.type_ == tidb_model::ActionType::ACTION_RECOVER_TABLE
                    && job.error_count > 0
                    && !rolled_back.swap(true, Ordering::SeqCst)
                {
                    let mut check = check.lock().unwrap();
                    let count = check.must_query("select count(*) from mysql.tidb_masking_policy").rows()[0][0].clone();
                    let code = check.exec_to_err("select c from test.t_recover_mask").map_or(0, |error| error.code);
                    *observed.lock().unwrap() = Some((count, code));
                }
            })
        };
        tk.must_exec(recover_sql);
        assert!(rolled_back.load(Ordering::SeqCst), "{recover_sql}");
        assert_eq!(
            observed.lock().unwrap().clone(),
            Some(("0".to_owned(), tidb_errno::errcode::ErrNoSuchTable)),
            "{recover_sql}"
        );
        let table = if recover_sql.contains(" to ") { "recovered_mask" } else { "t_recover_mask" };
        tk.must_query(&format!(
            "select table_name, column_name, expression, status, restrict_on from mysql.tidb_masking_policy where table_name='{table}'"
        ))
        .check([format!("{table} c MASK_FULL(`c`) ENABLED INSERT_INTO_SELECT")]);
        tk.must_query(&format!(
            "select p.table_id = t.tidb_table_id from mysql.tidb_masking_policy p join information_schema.tables t on p.table_name=t.table_name where t.table_name='{table}'"
        ))
        .check(["1"]);
    }
}

/// Go `TestMaskingPolicyTruncateRollbackIsAtomic`'s error case (without
/// placement bundles and masked reads): a failed rebind leaves the old
/// table and its policies, and the retry moves both.
#[test]
fn test_masking_policy_truncate_rollback_is_atomic() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2420);
    tk.must_exec("create table t_atomic(a varchar(20), b varchar(20))");
    tk.must_exec("create masking policy p1 on t_atomic(a) as mask_full(a)");
    tk.must_exec("create masking policy p2 on t_atomic(b) as mask_full(b)");
    let old_id = tk
        .must_query("select tidb_table_id from information_schema.tables where table_schema='test' and table_name='t_atomic'")
        .rows()[0][0]
        .clone();
    let _update = tidb_failpoint::enable_for_test(&format!("{DDL}mockMaskingPolicyUpdateError"), "1*off->1*return(true)->off");
    let observed = std::sync::Arc::new(Mutex::new(None::<String>));
    let check = std::sync::Arc::new(Mutex::new(new_tk(&stack, 2421)));
    let _step = {
        let (observed, check, old_id) = (observed.clone(), check.clone(), old_id.clone());
        tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeTransitOneJobStep"), move |arg| {
            let job = arg.downcast_mut::<tidb_model::JobW>().unwrap();
            let job = job.job.as_ref().unwrap().read();
            let mut observed = observed.lock().unwrap();
            if job.type_ == tidb_model::ActionType::ACTION_TRUNCATE_TABLE && job.error_count > 0 && observed.is_none() {
                *observed = Some(
                    check.lock().unwrap()
                        .must_query(&format!("select count(*) from mysql.tidb_masking_policy where table_id={old_id}"))
                        .rows()[0][0]
                        .clone(),
                );
            }
        })
    };
    tk.must_exec("truncate table t_atomic");
    assert_eq!(observed.lock().unwrap().as_deref(), Some("2"));
    tk.must_query(&format!("select count(*) from mysql.tidb_masking_policy where table_id={old_id}")).check(["0"]);
    tk.must_query("select count(*) from mysql.tidb_masking_policy p join information_schema.tables t on p.table_id=t.tidb_table_id where t.table_name='t_atomic'").check(["2"]);
}

/// Go `TestMaskingPolicyRenameRollbackIsAtomic` and
/// `TestMaskingPolicyMultiRenameRollbackIsAtomic` (without masked reads).
#[test]
fn test_masking_policy_rename_rollback_is_atomic() {
    for (n, sql) in [
        "rename table test.t_rename to rename_target.t_renamed",
        "rename table test.t_rename to rename_target.tmp, rename_target.tmp to rename_target.t_renamed",
    ]
    .into_iter()
    .enumerate()
    {
        let (stack, _users) = cop_backed_stack();
        let mut tk = new_tk(&stack, 2430 + n as u64 * 2);
        tk.must_exec("create database rename_target");
        tk.must_exec("create table t_rename(a varchar(20), b varchar(20))");
        tk.must_exec("create masking policy p1 on t_rename(a) as mask_full(a)");
        tk.must_exec("create masking policy p2 on t_rename(b) as mask_full(b)");
        let _update = tidb_failpoint::enable_for_test(&format!("{DDL}mockMaskingPolicyUpdateError"), "1*off->1*return(true)->off");
        let observed = std::sync::Arc::new(Mutex::new(None::<Vec<String>>));
        let check = std::sync::Arc::new(Mutex::new(new_tk(&stack, 2431 + n as u64 * 2)));
        let _step = {
            let (observed, check) = (observed.clone(), check.clone());
            tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeTransitOneJobStep"), move |arg| {
                let job = arg.downcast_mut::<tidb_model::JobW>().unwrap();
                let job = job.job.as_ref().unwrap().read();
                let mut observed = observed.lock().unwrap();
                if job.query == sql && job.error_count > 0 && observed.is_none() {
                    *observed = Some(
                        check.lock().unwrap()
                            .must_query("select db_name,table_name from mysql.tidb_masking_policy where table_name='t_rename' order by policy_id")
                            .rows()
                            .iter()
                            .map(|row| row.join(" "))
                            .collect(),
                    );
                }
            })
        };
        tk.must_exec(sql);
        assert_eq!(
            observed.lock().unwrap().clone(),
            Some(vec!["test t_rename".to_owned(), "test t_rename".to_owned()]),
            "{sql}"
        );
        tk.must_query("select db_name,table_name from mysql.tidb_masking_policy where table_name='t_renamed' order by policy_id")
            .check(["rename_target t_renamed", "rename_target t_renamed"]);
    }
    // Go `TestMaskingPolicyMultiRenameRollbackIsAtomic`.
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2440);
    tk.must_exec("create table t_multi_atomic(a varchar(20), b varchar(20))");
    tk.must_exec("create masking policy p1 on t_multi_atomic(a) as mask_full(a)");
    tk.must_exec("create masking policy p2 on t_multi_atomic(b) as mask_full(b)");
    let _update = tidb_failpoint::enable_for_test(&format!("{DDL}mockMaskingPolicyUpdateError"), "1*off->1*return(true)->off");
    assert!(tk.exec_to_err("alter table t_multi_atomic change a aa varchar(20), change b bb varchar(20)").is_some());
    tk.must_query("select column_name,expression from mysql.tidb_masking_policy where table_name='t_multi_atomic' order by policy_name")
        .check(["a MASK_FULL(`a`)", "b MASK_FULL(`b`)"]);
}

/// Go `TestMaskingPolicySingleTableModifyColumnFailureIsAtomic`
/// (741a24acaf2): a MODIFY COLUMN step that fails after renaming the policy
/// column discards that statement-committed rename with its metadata, so the
/// policy and the table column stay consistent. Go's masked read is left out.
#[test]
fn test_masking_policy_single_table_modify_column_failure_is_atomic() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2290);
    tk.must_exec("create table t_mod_atomic(a varchar(20))");
    tk.must_exec("insert into t_mod_atomic values ('secret')");
    tk.must_exec("create masking policy p_mod on t_mod_atomic(a) as mask_full(a)");
    let injected = Arc::new(AtomicBool::new(false));
    let rolled_back = Arc::new(AtomicBool::new(false));
    let _version = {
        let injected = Arc::clone(&injected);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeUpdateSchemaVersion", move |arg| {
            let (job, error) = arg.downcast_mut::<(tidb_model::Job, Option<String>)>().expect("Go's (job, &err)");
            if job.type_ == tidb_model::ActionType::ACTION_MODIFY_COLUMN
                && job.is_running()
                && injected.compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst).is_ok()
            {
                *error = Some("mock modify column update version failure".to_owned());
            }
        })
    };
    let _restored = {
        let rolled_back = Arc::clone(&rolled_back);
        tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/afterRollbackStepForStepSavepoint", move |arg| {
            let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ == tidb_model::ActionType::ACTION_MODIFY_COLUMN && job.is_rollingback() {
                rolled_back.store(true, Ordering::SeqCst);
            }
        })
    };
    let error = tk.exec_to_err("alter table t_mod_atomic change column a aa varchar(20)").expect("the step fails");
    assert!(error.to_string().contains("mock modify column update version failure"), "{error}");
    assert!(injected.load(Ordering::SeqCst));
    assert!(rolled_back.load(Ordering::SeqCst));
    // The statement-committed masking policy rename must be discarded along
    // with the failed MODIFY COLUMN step.
    assert_eq!(
        tk.must_query("select column_name,expression from mysql.tidb_masking_policy where table_name='t_mod_atomic'").rows(),
        [["a", "MASK_FULL(`a`)"]]
    );
}

/// Go `TestMaskingPolicyUnsupportedExpressions` (fc2f94543c): DEFAULT() and
/// sequence functions are refused as syntax by every statement that sets a
/// policy expression, before anything resolves or evaluates them. One stack
/// serves every case; each case rebuilds its table and sequence.
#[test]
fn test_masking_policy_unsupported_expressions() {
    use tidb_errno::errcode::ErrUnsupportedDDLOperation as UNSUPPORTED;
    // (name, existing policy, statement)
    let operations: [(&str, bool, &str); 4] = [
        ("create", false, "create masking policy p_masking on t_masking(c) as %s"),
        ("create_disabled", false, "create masking policy p_masking on t_masking(c) as %s disable"),
        ("replace", true, "create or replace masking policy p_masking on t_masking(c) as %s"),
        ("modify", true, "alter table t_masking modify masking policy p_masking set expression=%s"),
    ];
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 2400);
    let mut observer = new_tk(&stack, 2401);

    for (_, existing, sql) in operations {
        tk.must_exec("drop table if exists t_masking");
        tk.must_exec("create table t_masking(c bigint, b bigint default 10)");
        if existing {
            tk.must_exec("create masking policy p_masking on t_masking(c) as c");
        }
        tk.must_exec("begin");
        tk.must_exec("insert into t_masking(c) values (7)");
        tk.must_get_err_code(&sql.replace("%s", "default(b)"), UNSUPPORTED);
        tk.must_exec("rollback");
        // Go: the DDL's implicit commit happened before the refusal.
        observer.must_query("select count(*) from test.t_masking").check(["1"]);
    }

    for (name, sql, alter) in [
        ("create", "create masking policy p on t(c) as c", false),
        ("modify", "alter table t modify masking policy p set expression=c+1", true),
    ] {
        tk.must_exec("drop table if exists t");
        tk.must_exec("create table t(c bigint default 10)");
        if alter {
            tk.must_exec("create masking policy p on t(c) as c");
        }
        const POLICY: &str = "select policy_id, column_id, expression, status, updated_at from mysql.tidb_masking_policy where policy_name='p'";
        let before = tk.must_query(POLICY).rows().to_vec();
        let action = if alter {
            tidb_model::ActionType::ACTION_ALTER_MASKING_POLICY
        } else {
            tidb_model::ActionType::ACTION_CREATE_MASKING_POLICY
        };
        let injected = Arc::new(AtomicBool::new(false));
        // Go: "Simulate a persisted job from an older submitter that
        // accepted DEFAULT()."
        let hook = tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeRunOneJobStep"), {
            let injected = Arc::clone(&injected);
            move |arg| {
                let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
                if job.type_ != action {
                    return;
                }
                let Ok(Some(args)) = tidb_model::get_masking_policy_args(job) else { return };
                let Some(policy) = args.read().policy.clone() else { return };
                policy.write().expression = "DEFAULT(c)".to_owned();
                job.fill_args(Some(args.clone()));
                injected.store(job.encode(true).is_ok(), Ordering::Release);
            }
        });
        tk.must_get_err_code(sql, UNSUPPORTED);
        drop(hook);
        assert!(injected.load(Ordering::Acquire), "owner_validation/{name}");
        assert_eq!(tk.must_query(POLICY).rows(), before, "owner_validation/{name}");
        tk.must_exec("drop table t");
    }

    for expr in [
        "default(c)",
        "DEFAULT(test.t_masking.c)",
        "concat(default(t_masking.c), c)",
        "case when 1 then c else default(c) end",
        "nextval(s_unsupported)",
        "NeXtVaL(test.s_unsupported)",
        "next value for s_unsupported",
        "ifnull(c, nextval(s_unsupported))",
        "if(1, c, nextval(s_unsupported))",
        "setval(s_unsupported, 50)",
        "LaStVaL(s_unsupported)",
        "nextval(s_missing)",
        "`lastval`('s_unsupported')",
    ] {
        for (name, existing, sql) in operations {
            tk.must_exec("drop table if exists t_masking");
            tk.must_exec("drop sequence if exists s_unsupported");
            tk.must_exec("create sequence s_unsupported start with 11 nocache");
            tk.must_exec("create table t_masking(c bigint not null default 10)");
            tk.must_exec("insert into t_masking values (7)");
            let mut result = "7";
            if existing {
                tk.must_exec("create masking policy p_masking on t_masking(c) as c * 0");
                result = "0";
            }
            let query = "select column_id, column_name, expression, status from mysql.tidb_masking_policy where policy_name='p_masking'";
            let before = tk.must_query(query).rows().to_vec();
            tk.must_get_err_code(&sql.replace("%s", expr), UNSUPPORTED);
            assert_eq!(tk.must_query(query).rows(), before, "{expr}/{name}");
            tk.must_query("select c from t_masking").check([result]);
            tk.must_query("select nextval(s_unsupported)").check(["11"]);
        }
    }

    for (n, exhausted) in [false, true].into_iter().enumerate() {
        for (m, (name, existing, sql)) in operations.into_iter().enumerate() {
            // Go's subtest has its own store: a session that fetched no
            // sequence value.
            let mut tk = new_tk(&stack, 2410 + (n * 4 + m) as u64);
            tk.must_exec("drop table if exists t_masking");
            tk.must_exec("drop sequence if exists s_default");
            tk.must_exec("create sequence s_default start with 11 maxvalue 20 nocache");
            tk.must_exec("create table t_masking(c bigint default next value for s_default)");
            tk.must_exec("insert into t_masking values (7)");
            let mut result = "7";
            if existing {
                tk.must_exec("create masking policy p_masking on t_masking(c) as c * 0 restrict on (ctas)");
                result = "0";
            }
            if exhausted {
                tk.must_query("select setval(s_default, 20)").check(["20"]);
            }
            let query = "select policy_id, db_name, table_name, table_id, column_name, column_id, expression, status, masking_type, restrict_on, created_at, updated_at, created_by from mysql.tidb_masking_policy where policy_name='p_masking'";
            let before = tk.must_query(query).rows().to_vec();
            for expr in ["default(c)", "nextval(s_default)"] {
                tk.must_get_err_code(&sql.replace("%s", expr), UNSUPPORTED);
                assert_eq!(tk.must_query(query).rows(), before, "sequence_default/{exhausted}/{name}/{expr}");
                tk.must_query("select c from t_masking").check([result]);
            }
            tk.must_query("select lastval(s_default)").check(["<nil>"]);
            if exhausted {
                let error = tk.exec_to_err("select nextval(s_default)").expect("the sequence has run out");
                assert_eq!(error.message, "Sequence 'test.s_default' has run out", "{name}");
            } else {
                tk.must_query("select nextval(s_default)").check(["11"]);
            }
        }
    }

    // Go subtest `supported_defaults_and_literals`.
    tk.must_exec("drop sequence if exists s_default");
    tk.must_exec("create sequence s_default start with 11 nocache");
    tk.must_exec("create table t_default(c bigint default next value for s_default)");
    tk.must_exec("create masking policy p_default on t_default(c) as c * 0");
    tk.must_exec("insert into t_default values (default)");
    tk.must_query("select c from t_default").check(["0"]);
    tk.must_exec("alter table t_default disable masking policy p_default");
    tk.must_query("select c from t_default").check(["11"]);
    tk.must_query("select nextval(s_default)").check(["12"]);
    tk.must_query("select `lastval`('s_default')").check(["12"]);
    tk.must_get_err_code("select nextval(s_missing)", tidb_errno::errcode::ErrNoSuchTable);
    tk.must_exec("create table t_literal(c bigint default 10)");
    tk.must_exec("insert into t_literal values (default)");
    tk.must_query("select c, default(c) from t_literal").check(["10 10"]);
    tk.must_exec("create masking policy p_literal on t_literal(c) as concat('DEFAULT(c) NEXTVAL(s_default)', c)");
    tk.must_query("select c from t_literal").check(["DEFAULT(c) NEXTVAL(s_default)10"]);

    // Go subtest `expression_default`.
    tk.must_exec("create table t_expr(c varchar(36) default (uuid()))");
    tk.must_exec("insert into t_expr values (default)");
    tk.must_query("select length(c), length(default(c)) from t_expr").check(["36 36"]);
    tk.must_get_err_code("create masking policy p_expr on t_expr(c) as default(c)", UNSUPPORTED);
    tk.must_exec("create masking policy p_expr on t_expr(c) as mask_full(c)");
    tk.must_query("select c from t_expr").check(["X".repeat(36)]);

    // Go subtest `enable_legacy/NEXTVAL(test.s_enable)`: enabling a disabled
    // policy an older binary stored does not validate its expression again.
    const LEGACY: &str = "NEXTVAL(test.s_enable)";
    tk.must_exec("create sequence s_enable start with 11 nocache");
    tk.must_exec("create table t_enable(c bigint)");
    tk.must_exec("create masking policy p_enable on t_enable(c) as c disable");
    // Go: "Simulate a disabled policy persisted by an older binary and
    // refresh the policy snapshot."
    tk.must_exec(&format!("update mysql.tidb_masking_policy set expression='{LEGACY}' where policy_name='p_enable'"));
    tk.must_exec("alter table t_enable disable masking policy p_enable");
    tk.must_exec("alter table t_enable enable masking policy p_enable");
    tk.must_query("select expression, status from mysql.tidb_masking_policy where policy_name='p_enable'")
        .check([format!("{LEGACY} ENABLED")]);
    tk.must_query("select nextval(s_enable)").check(["11"]);
}
