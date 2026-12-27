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

//! Account statements that race, and what the statement summary and the slow
//! log say about statements that are no plain query
//! (`testdata/fix_a15_go.txt`, each section run on Go master).

use std::sync::Arc;

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a15_go.txt":
    account_statements_read_the_stored_accounts,
    a_statement_without_a_plan_resets_what_the_next_one_reads,
    a_password_hash_that_cannot_be_checked_fails_the_statement,
}

/// Runs `first` in one session and, when it is about to lock or write its
/// first account row, `second` to its end in another; answers their errors.
fn run_inside(stack: &UnistoreClusterStack, first: &str, second: &str) -> (Option<u16>, Option<u16>) {
    use tikv_client::proto::kvrpcpb;
    let code = |tk: &mut Session, sql: &str| tk.run(sql).err().map(|error| error.to_mysql_error().code);
    let mut other = Some(session(stack, 902));
    let second = second.to_owned();
    let inner = Arc::new(tidb_goruntime::sync::Mutex::new(None));
    let seen = Arc::clone(&inner);
    let pending = tidb_goruntime::sync::Mutex::new(other.take());
    let me = std::thread::current().id();
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        let any = request.as_any();
        let context = any
            .downcast_ref::<kvrpcpb::PrewriteRequest>()
            .map(|request| &request.context)
            .or_else(|| any.downcast_ref::<kvrpcpb::PessimisticLockRequest>().map(|request| &request.context));
        let of_an_account = context
            .and_then(Option::as_ref)
            .is_some_and(|context| context.request_source.contains(tidb_kv::INTERNAL_TXN_PRIVILEGE));
        if !of_an_account || std::thread::current().id() != me {
            return;
        }
        let Some(mut other) = pending.lock().unwrap().take() else { return };
        *seen.lock().unwrap() = Some(code(&mut other, &second));
    })));
    let mut tk = session(stack, 901);
    let outer = code(&mut tk, first);
    stack.rpc.set_send_hook(None);
    let inner = inner.lock().unwrap().take().expect("the second statement ran inside the first");
    (outer, inner)
}

/// Go `GrantExec.Next` edits the privilege set it read in an optimistic
/// transaction (`begin`): of two GRANTs that read the same row the later
/// COMMIT fails with a write conflict, and no reported GRANT is lost.
#[test]
fn a_grant_never_overwrites_a_concurrent_one() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table g15 (a int)", "create user g15", "grant references on test.g15 to g15"]);
    let codes = run_inside(&stack, "grant select on test.g15 to g15", "grant insert on test.g15 to g15");
    assert_eq!(codes, (Some(9007), None));
    let privileges = "select table_priv from mysql.tables_priv where user = 'g15'";
    assert_eq!(answer(&mut tk, privileges), "Insert,References");
    let codes = run_inside(&stack, "revoke insert on test.g15 from g15", "grant delete on test.g15 to g15");
    assert_eq!(codes, (Some(9007), None));
    assert_eq!(answer(&mut tk, privileges), "Insert,Delete,References");
}

/// Go `executeAlterUser` and `executeSetPwd` lock the account's row and read
/// committed data (`set tx_isolation = 'READ-COMMITTED'`): of two statements
/// that set the same password the second finds it in the history (3638).
#[test]
fn a_password_change_sees_a_concurrent_ones_history() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    for (round, second) in ["alter user p15 identified by 'same'", "set password for p15 = 'same'"].into_iter().enumerate() {
        exec_all(
            &mut tk,
            &["drop user if exists p15", "create user p15 identified by 'first' password history 5"],
        );
        let codes = run_inside(&stack, "alter user p15 identified by 'same'", second);
        assert_eq!(codes, (Some(3638), None), "round {round}");
    }
}

/// The statement summary's rows for every kind of statement: whether it has
/// a plan and a plan digest, the tables it names, the rows it sent and
/// changed (a failed statement's count up to its error). The rows are a Go
/// master server's.
#[test]
fn the_statement_summary_describes_every_statement_as_go_does() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(
        &mut tk,
        &[
            "create table sp (a int primary key, b int, key ib(b))",
            "create table sq (a int, b int)",
            "insert into sp values (1,1),(2,2),(3,3)",
            "insert into sq values (1,1),(2,2)",
        ],
    );
    for sql in [
        "explain select * from sp where b=1",
        "explain analyze select * from sp where b=2",
        "desc sp",
        "do sleep(0), 1",
        "analyze table sq",
        "trace select * from sp where b=3",
        "select * from sp where b=3",
        "update sq set b=b+1",
        "delete from sq where a=5",
    ] {
        rows(&mut tk, sql);
    }
    assert_eq!(error(&mut tk, "insert into sp values (7,7),(1,1)").code, 1062);
    for sql in [
        "insert into sq select * from sp",
        "admin show ddl jobs 3",
        "alter table sp comment 'c'",
        "create view sv as select a from sp",
        "create session binding for select * from sp where b=1 using select * from sp use index(ib) where b=1",
        "truncate table sq",
    ] {
        rows(&mut tk, sql);
    }
    let recorded = q(
        &mut tk,
        "select stmt_type, digest_text, table_names, index_names, exec_count, sum_errors, plan_digest <> '', \
         plan <> '', avg_affected_rows, avg_result_rows from information_schema.statements_summary \
         where digest_text like '%`sp`%' or digest_text like '%`sq`%' or digest_text like 'admin show ddl%' \
         or digest_text like 'do %' order by digest_text",
    );
    let recorded: Vec<_> = recorded.iter().map(|row| row.join("|")).collect();
    assert_eq!(
        recorded,
        [
            "other|admin show ddl jobs ?|NULL|NULL|1|0|1|1|0|3",
            "AlterTable|alter table `sp` comment ?|test.sp|NULL|1|0|0|0|0|0",
            "AnalyzeTable|analyze table `sq`|test.sq|NULL|1|0|0|1|0|0",
            "CreateBinding|create session binding for select * from `sp` where `b` = ? using select * from `sp` where `b` = ?|NULL|NULL|1|0|0|0|0|0",
            "CreateTable|create table `sp` ( `a` int primary key , `b` int , key `ib` ( `b` ) )|test.sp|NULL|1|0|0|0|0|0",
            "CreateTable|create table `sq` ( `a` int , `b` int )|test.sq|NULL|1|0|0|0|0|0",
            "CreateView|create view `sv` as select `a` from `sp`|test.sp,test.sv|NULL|1|0|0|0|0|0",
            "Delete|delete from `sq` where `a` = ?|test.sq|NULL|1|0|1|1|0|0",
            "DescTable|desc `sp`|NULL|NULL|1|0|1|1|0|2",
            "other|do `sleep` ( ? ) , ?|NULL|NULL|1|0|1|1|0|1",
            "ExplainAnalyzeSQL|explain analyze select * from `sp` where `b` = ?|NULL|sp:ib|1|0|1|1|0|0",
            "ExplainSQL|explain select * from `sp` where `b` = ?|NULL|sp:ib|1|0|1|1|0|0",
            "Insert|insert into `sp` values ( ... )|test.sp|NULL|2|1|0|1|2.5|0",
            "Insert|insert into `sq` select * from `sp`|test.sq,test.sp|sp:ib|1|0|1|1|3|0",
            "Insert|insert into `sq` values ( ... )|test.sq|NULL|1|0|0|1|2|0",
            "Select|select * from `sp` where `b` = ?|test.sp|sp:ib|1|0|1|1|0|1",
            "Trace|trace select * from `sp` where `b` = ?|NULL|NULL|1|0|0|0|0|0",
            "TruncateTable|truncate table `sq`|test.sq|NULL|1|0|0|0|0|0",
            "Update|update `sq` set `b` = `b` + ?|test.sq|NULL|1|0|1|1|2|0",
        ]
    );
}

/// Go normalizes a statement's binding text from its restored AST, which
/// names the current database at every table: `RestoreDBForBinding`.
#[test]
fn a_binding_digest_text_names_every_tables_database() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(&mut tk, &["create table bt (a int, key k(a))", "create table bu (a int)"]);
    for sql in [
        "alter table bt add index k2(a)",
        "explain select * from bt join bu using (a)",
        "truncate table bu",
        "admin check table bt",
    ] {
        rows(&mut tk, sql);
    }
    let texts = q(
        &mut tk,
        "select binding_digest_text from information_schema.statements_summary where digest_text like '%`bt`%' \
         and digest_text not like 'create%' or digest_text like 'truncate%' order by digest_text",
    );
    let texts: Vec<_> = texts.iter().map(|row| row.join("|")).collect();
    for text in &texts {
        assert!(text.contains("`test` . `b"), "{texts:?}");
        assert!(!text.contains(" `bt`") || text.contains("`test` . `bt`"), "{texts:?}");
    }
    assert_eq!(texts.len(), 4, "{texts:?}");
}

/// Only the account executors that run their internal SQL under the
/// statement's ctx (`executeAlterUser`, `executeSetPwd`) charge its requests
/// to the statement; the others use `context.Background()`.
#[test]
fn an_account_statement_is_charged_as_in_go() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(
        &mut tk,
        &[
            "create user c15 identified by 'a'",
            "alter user c15 identified by 'b'",
            "set password for c15 = 'c'",
            "grant select on *.* to c15",
            "drop user c15",
        ],
    );
    let charged = q(
        &mut tk,
        "select digest_text, sum_unpacked_bytes_sent_tikv_total > 0 from information_schema.statements_summary \
         where digest_text like '%c15%' and digest_text not like 'select%' order by digest_text",
    );
    let charged: Vec<_> = charged.iter().map(|row| row.join("|")).collect();
    assert_eq!(
        charged,
        [
            "alter user `c15` identified by ?|1",
            "create user `c15` identified by ?|0",
            "drop user `c15`|0",
            "grant select on * . * to `c15`|0",
            "set password for `c15` = ?|1",
        ]
    );
}

/// Go `TestStarterUsernamePolicyInSimpleExec`: a Starter deployment requires
/// the keyspace's prefix in a new name and finds an account written without it.
#[test]
fn test_starter_username_policy_in_simple_exec() {
    if !tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    tidb_config_deploymode::set(tidb_config_deploymode::Mode::Starter).unwrap();
    let need_prefix = "User name must start with `SYSTEM.`";
    let refused = |tk: &mut _, sql: &str, text: &str| {
        let error = error(tk, sql).message;
        assert!(error.contains(text), "{sql}: {error}");
    };
    exec_all(&mut tk, &["create user if not exists `SYSTEM.r1`@`%`", "create user if not exists `SYSTEM.u1`@`%`"]);
    refused(&mut tk, "create user u2@'%' identified by 'pwd'", need_prefix);
    refused(&mut tk, "create role r2", need_prefix);
    exec_all(&mut tk, &["create role `SYSTEM.r2`"]);
    assert_eq!(answer(&mut tk, "select User from mysql.user where User='SYSTEM.r2' and Host='%'"), "SYSTEM.r2");
    refused(&mut tk, "rename user `SYSTEM.u1`@`%` to u2@'%'", need_prefix);

    let edges = "select TO_USER from mysql.role_edges where FROM_USER='SYSTEM.r1' and TO_USER='SYSTEM.u1' and TO_HOST='%'";
    let defaults = "select USER, DEFAULT_ROLE_USER from mysql.default_roles where USER='SYSTEM.u1'";
    for (sql, query, go) in [
        ("grant r1 to u1", edges, "SYSTEM.u1"),
        ("set default role r1 to u1", defaults, "SYSTEM.u1|SYSTEM.r1"),
        ("set default role none to u1", defaults, ""),
        ("set default role all to u1", defaults, "SYSTEM.u1|SYSTEM.r1"),
        ("revoke r1 from u1", edges, ""),
        ("revoke r1 from u1", defaults, ""),
    ] {
        exec_all(&mut tk, &[sql]);
        assert_eq!(answer(&mut tk, query), go, "{sql}");
    }

    let password = |tk: &mut _, user: &str| {
        answer(tk, &format!("select authentication_string from mysql.user where user='{user}' and host='%'"))
    };
    exec_all(&mut tk, &["alter user u1 identified by 'pwd2'", "create user if not exists `SYSTEM.keao.yang`@`%`"]);
    assert_eq!(password(&mut tk, "SYSTEM.u1"), tidb_parser::auth::encode_password("pwd2"));
    exec_all(&mut tk, &["alter user `keao.yang`@`%` identified by 'pwd3'"]);
    assert_eq!(password(&mut tk, "SYSTEM.keao.yang"), tidb_parser::auth::encode_password("pwd3"));

    exec_all(
        &mut tk,
        &[
            "create user if not exists `SYSTEM.admin`@`%`",
            "grant create user on *.* to `SYSTEM.admin`@`%`",
            "create user if not exists `SYSTEM.u_sys`@`%`",
            "grant system_user on *.* to `SYSTEM.u_sys`@`%`",
        ],
    );
    let mut admin = session(&stack, 2);
    admin.set_user(tidb_parser::auth::UserIdentity::authenticated("SYSTEM.admin", "localhost", "SYSTEM.admin", "%"));
    refused(&mut admin, "alter user u_sys identified by 'pwd4'", "SYSTEM_USER or SUPER");
    assert_eq!(password(&mut tk, "SYSTEM.u_sys"), "");

    exec_all(&mut tk, &["set sql_mode=''"]);
    refused(&mut tk, "grant select on *.* to u_auto@'%'", need_prefix);
    assert_eq!(answer(&mut tk, "select User from mysql.user where User='u_auto' and Host='%'"), "");
}

/// Go `RevokeExec.Next` looks for the account before it checks the level of a
/// dynamic privilege, and names a missing grant as the statement wrote it.
#[test]
fn a_revoke_checks_the_account_before_the_privilege_level() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 1);
    exec_all(
        &mut tk,
        &[
            "create database Db15",
            "create table Db15.Tb15 (a int)",
            "create user c15",
            "grant select on db15.* to c15",
            "grant select on db15.tb15 to c15",
            "revoke select on DB15.* from c15",
            "revoke select on DB15.TB15 from c15",
        ],
    );
    assert_eq!(answer(&mut tk, "select count(*) from mysql.db where user = 'c15'"), "0");
    assert_eq!(answer(&mut tk, "select count(*) from mysql.tables_priv where user = 'c15'"), "0");
    for (sql, go) in [
        ("revoke select on DB15.TB15 from c15", "There is no such grant defined for user 'c15' on host '%' on table DB15.TB15"),
        ("revoke select on DB15.* from c15", "There is no such grant defined for user 'c15' on host '%' on database DB15"),
        ("revoke system_user on DB15.* from nobody15", "Unknown user: nobody15@%"),
        ("revoke system_user, backup_admin on DB15.tb15 from c15", "Illegal privilege level specified for SYSTEM_USER,BACKUP_ADMIN"),
    ] {
        let refused = error(&mut tk, sql).message;
        assert!(refused.contains(go), "{sql}: {refused}");
    }
}
