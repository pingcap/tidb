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

//! Go `tryLockMDLAndUpdateSchemaIfNecessary` for the tables a statement uses
//! without naming them: a view's base tables (`buildDataSource`) and a
//! foreign key's child and parent (`pinAndCheckFKTable`). Another session's
//! DDL that finished since the transaction began is what it writes under.

use super::sql_kit::*;
use super::*;

/// Runs `ddl` in another session while `during` runs in a transaction, and
/// checks `table`'s indexes against its rows afterwards.
fn ddl_inside_a_transaction(stack: &UnistoreClusterStack, connection: u64, ddl: &str, during: &[&str], table: &str) {
    let mut tk = session(stack, connection);
    let mut other = session(stack, connection + 1);
    rows(&mut tk, "begin");
    rows(&mut other, ddl);
    exec_all(&mut tk, during);
    rows(&mut tk, "commit");
    rows(&mut other, &format!("admin check table {table}"));
}

#[test]
fn a_view_s_base_table_is_the_latest_one() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 850);
    for (i, (read, insert)) in [
        ("select * from {v}", "insert into {t} values(2,2)"),
        ("select * from (select a from {v}) x", "insert into {t} values(2,2)"),
        ("select (select max(a) from {vv})", "insert into {t} values(2,2)"),
        ("select 1", "insert into {t} select a+1,b+1 from {v}"),
    ]
    .into_iter()
    .enumerate()
    {
        let (t, v, vv) = (format!("bt{i}"), format!("bv{i}"), format!("bvv{i}"));
        exec_all(&mut tk, &[
            &format!("create table {t}(a int primary key,b int)"),
            &format!("create view {v} as select a,b from {t}"),
            &format!("create view {vv} as with c as (select * from {v}) select * from c"),
            &format!("insert into {t} values(1,1)"),
        ]);
        let named = |sql: &str| sql.replace("{vv}", &vv).replace("{v}", &v).replace("{t}", &t);
        ddl_inside_a_transaction(
            &stack,
            851 + 2 * i as u64,
            &format!("alter table {t} add index k(b)"),
            &[&named(read), &named(insert)],
            &t,
        );
        assert_eq!(q(&mut tk, &format!("select a from {t} use index(k) where b=2")), [["2"]], "{read}");
    }
}

/// A unique index added meanwhile, a replaced column and a truncated table.
#[test]
fn a_view_s_base_table_follows_every_change() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 860);
    let mut other = session(&stack, 861);
    exec_all(&mut other, &[
        "create table ut(a int primary key,b int)",
        "create view uv as select * from ut",
        "insert into ut values(1,1)",
        "create table ct(a int primary key,b varchar(20))",
        "create view cv as select * from ct",
        "insert into ct values(1,'1')",
        "create table tt(a int primary key,b int)",
        "create view tv as select * from tt",
        "insert into tt values(1,1)",
        "create table dt(a int primary key)",
        "create view dv as select * from dt",
    ]);
    rows(&mut tk, "begin");
    rows(&mut other, "alter table ut add unique index k(b)");
    rows(&mut tk, "select * from uv");
    let duplicate = error(&mut tk, "insert into ut values(2,1)");
    assert_eq!(duplicate.code, 1062, "{}", duplicate.message);
    rows(&mut tk, "rollback");
    rows(&mut other, "admin check table ut");

    // Go wraps the base table's "public column b has changed".
    rows(&mut tk, "begin");
    rows(&mut other, "alter table ct modify column b int");
    let changed = error(&mut tk, "select * from cv");
    assert_eq!(
        (changed.code, changed.message.as_str()),
        (1356, "View 'test.cv' references invalid table(s) or column(s) or function(s) or definer/invoker of view lack rights to use them")
    );
    rows(&mut tk, "rollback");

    rows(&mut tk, "begin");
    rows(&mut other, "truncate table tt");
    exec_all(&mut tk, &["select * from tv", "insert into tt values(2,2)", "commit"]);
    assert_eq!(q(&mut other, "select * from tt"), [["2", "2"]]);

    rows(&mut tk, "begin");
    rows(&mut other, "drop table dt");
    assert_eq!(error(&mut tk, "select * from dv").code, 1356);
    rows(&mut tk, "rollback");
}

/// A prepared statement over a view, whose plan another transaction cached.
#[test]
fn a_cached_plan_over_a_view_reads_the_latest_base_table() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 864);
    let mut other = session(&stack, 865);
    exec_all(&mut tk, &[
        "create table pt(a int primary key,b int)",
        "create view pv as select a,b from pt",
        "insert into pt values(1,1)",
        "prepare r from 'select * from pv where a=?'",
        "prepare w from 'insert into pt values(?,?)'",
        "set @one=1,@two=2",
        "execute r using @one",
        "execute r using @one",
        "begin",
    ]);
    rows(&mut other, "alter table pt add index k(b)");
    exec_all(&mut tk, &["execute r using @one", "execute w using @two,@two", "commit"]);
    rows(&mut other, "admin check table pt");
    assert_eq!(q(&mut other, "select a from pt use index(k) where b=2"), [["2"]]);
}

#[test]
fn a_cascade_writes_the_latest_child_table() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 870);
    exec_all(&mut tk, &["set @one=1,@two=2"]);
    for (i, (action, write)) in [
        ("on delete cascade", "delete from {p} where id=1"),
        ("on delete set null", "delete from {p} where id=1"),
        ("on update cascade", "update {p} set id=9 where id=1"),
        ("on update set null", "update {p} set id=9 where id=1"),
        ("on delete cascade", "replace into {p} values(1)"),
        ("on update cascade", "insert into {p} values(1) on duplicate key update id=9"),
        ("on delete cascade", "delete x from {p} x join {p} y on x.id=y.id where x.id=1"),
        ("on update cascade", "update {p} x join {p} y on x.id=y.id set x.id=9 where x.id=1"),
    ]
    .into_iter()
    .enumerate()
    {
        let (p, c) = (format!("cp{i}"), format!("cc{i}"));
        exec_all(&mut tk, &[
            &format!("create table {p}(id int primary key)"),
            &format!("create table {c}(id int primary key,pid int,x int,foreign key(pid) references {p}(id) {action})"),
            &format!("insert into {p} values(1),(2)"),
            &format!("insert into {c} values(1,1,10),(2,2,20)"),
        ]);
        ddl_inside_a_transaction(
            &stack,
            871 + 2 * i as u64,
            &format!("alter table {c} add column z int first, add index kx(x,pid)"),
            &[&write.replace("{p}", &p)],
            &c,
        );
        let forced = q(&mut tk, &format!("select id,x,pid from {c} use index(kx) where x>0 order by id"));
        assert_eq!(forced, q(&mut tk, &format!("select id,x,pid from {c} ignore index(kx) order by id")), "{action}: {write}");
    }
}

/// The child of a cascade's child, and a cached DELETE.
#[test]
fn a_nested_and_a_cached_cascade_write_the_latest_child_table() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 890);
    let mut other = session(&stack, 891);
    exec_all(&mut tk, &[
        "create table np(id int primary key)",
        "create table nc(id int primary key,pid int,x int,foreign key(pid) references np(id) on delete cascade)",
        "create table ng(id int primary key,cid int,x int,foreign key(cid) references nc(id) on delete cascade)",
        "insert into np values(1),(2),(3)",
        "insert into nc values(1,1,10),(2,2,20),(3,3,30)",
        "insert into ng values(1,1,10),(2,2,20),(3,3,30)",
        "prepare d from 'delete from np where id=?'",
        "set @one=1,@two=2,@three=3",
        "execute d using @three",
        "begin",
    ]);
    rows(&mut other, "alter table ng add index kx(x)");
    exec_all(&mut tk, &["delete from np where id=1", "commit"]);
    rows(&mut other, "admin check table ng");
    // The plan is cached in this transaction before the child changes.
    exec_all(&mut tk, &["execute d using @three", "begin"]);
    rows(&mut other, "alter table nc add column z int first, add index kx(x)");
    exec_all(&mut tk, &["execute d using @two", "commit"]);
    exec_all(&mut other, &["admin check table nc", "admin check table ng"]);
    assert_eq!(q(&mut other, "select count(*) from nc use index(kx) where x>0"), [["0"]]);
    assert_eq!(q(&mut other, "select count(*) from ng use index(kx) where x>0"), [["0"]]);
}

/// Go: "public schema %s read only state has changed", at the first access
/// of each table.
#[test]
fn a_database_made_read_only_refuses_an_older_transaction() {
    let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", "return(true)");
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 895);
    let mut other = session(&stack, 896);
    exec_all(&mut other, &["create database ror", "create table ror.t(a int primary key)", "create view test.rov as select * from ror.t"]);
    rows(&mut tk, "begin");
    rows(&mut other, "alter database ror read only=1");
    for sql in ["insert into ror.t values(5)", "select * from ror.t"] {
        let refused = error(&mut tk, sql);
        assert_eq!((refused.code, refused.message.as_str()), (8028, "public schema ror read only state has changed"), "{sql}");
    }
    assert_eq!(error(&mut tk, "select * from rov").code, 1356);
    rows(&mut tk, "commit");
    assert_eq!(q(&mut other, "select count(*) from ror.t"), [["0"]]);
    rows(&mut other, "alter database ror read only=0");
}

/// Go `buildOnDeleteOrUpdateFKTrigger`: a foreign key that is not public yet
/// restricts its parent, whatever its action.
#[test]
fn a_foreign_key_being_added_protects_its_parent() {
    let (stack, _users) = cop_backed_stack();
    let factory = stack.factory.clone();
    let mut tk = session(&stack, 900);
    exec_all(&mut tk, &[
        "create table ap(id int primary key)",
        "create table ac(id int primary key,pid int,key(pid))",
        "insert into ap values(1),(2),(3)",
        "insert into ac values(1,1),(2,2)",
    ]);
    let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
    let hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", {
        let seen = Arc::clone(&seen);
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ != tidb_model::ActionType::ACTION_ADD_FOREIGN_KEY
                || !matches!(job.schema_state, tidb_model::SchemaState::WRITE_ONLY | tidb_model::SchemaState::WRITE_REORGANIZATION)
            {
                return;
            }
            let mut writer = factory.open_session(session_context(901)).expect("session opens");
            rows(&mut writer, "use test");
            for sql in ["delete from ap where id=1", "update ap set id=9 where id=2"] {
                let code = match writer.node_conn().execute(sql) {
                    Ok(_) => 0,
                    Err(error) => error.code,
                };
                seen.lock().unwrap().push(code);
            }
        }
    });
    rows(&mut tk, "alter table ac add constraint fk1 foreign key(pid) references ap(id) on delete cascade on update cascade");
    drop(hook);
    let seen = seen.lock().unwrap().clone();
    assert!(!seen.is_empty() && seen.iter().all(|code| *code == 1451), "{seen:?}");
    assert_eq!(q(&mut tk, "select count(*) from ac left join ap on ac.pid=ap.id where ap.id is null"), [["0"]]);
}
