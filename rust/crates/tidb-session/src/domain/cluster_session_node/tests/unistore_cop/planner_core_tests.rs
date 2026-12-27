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

//! Go planner tests that run over a store: `runtime_filter_generator_test.go`
//! and `casetest/stats_test.go`'s composite keys.

use super::sql_kit::{exec_all, explain_brief, q, session};
use super::*;

/// Go `TestRuntimeFilterGenerator`, against its recorded plans.
#[test]
fn test_runtime_filter_generator() {
    let (stack, mut tk) = super::mpp_execution::tiflash_session(1, 2301);
    exec_all(
        &mut tk,
        &[
            "create table t1 (k1 int)",
            "create table t2 (k1 int, k2 int, k3 json)",
            "insert into t1 values (1)",
            "insert into t2 values (1,2, \"{}\")",
            "create table t1_tikv (k1 int)",
            "insert into t1_tikv values (1)",
            "analyze table t1, t2 all columns",
            "insert into mysql.opt_rule_blacklist values(\"join_reorder\")",
            "admin reload opt_rule_blacklist",
            "alter table t1 set tiflash replica 1",
            "alter table t2 set tiflash replica 1",
        ],
    );
    super::mpp_execution::replica_available(&stack, &mut tk, "t1");
    super::mpp_execution::replica_available(&stack, &mut tk, "t2");
    exec_all(
        &mut tk,
        &["set @@tidb_allow_mpp=1", "set @@tidb_enforce_mpp=1", "set tidb_runtime_filter_mode=LOCAL"],
    );
    let _build = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/planner/core/mockPreferredBuildIndex", "return(0)");
    let suite: serde_json::Value =
        serde_json::from_str(include_str!("../../../../../testdata/runtime_filter_generator_suite_out.json")).unwrap();
    let cases = suite[0]["Cases"].as_array().unwrap();
    assert_eq!(cases.len(), 12);
    let mut wrong = Vec::new();
    for case in cases {
        // The recorded statements carry a `; -- note`.
        let sql = case["SQL"].as_str().unwrap().split(';').next().unwrap();
        let want: Vec<&str> = case["Plan"].as_array().unwrap().iter().map(|line| line.as_str().unwrap()).collect();
        let got: Vec<String> = q(&mut tk, &format!("explain format='plan_tree' {sql}")).iter().map(|row| row.join(" ")).collect();
        if got != want {
            wrong.push(format!("{sql}\ngot:\n{}\nwant:\n{}", got.join("\n"), want.join("\n")));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n\n"));
}

/// Go `TestFilteredCompositeKeyGroupNDV` (e35b09ee675): a filter that fixes
/// the other columns of a unique key leaves the grouped column distinct.
#[test]
fn test_filtered_composite_key_group_ndv() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2302);
    let cells = "with recursive r(n) as (select 1 union all select n+1 from r where n < 1000), \
         c(n) as (select 1 union all select n+1 from c where n < 32) select r.n, c.n from r cross join c";
    exec_all(
        &mut tk,
        &[
            "create table cells(row_id int not null, col_id int not null, primary key(row_id,col_id) clustered, key by_col(col_id,row_id))",
            &format!("insert into cells {cells}"),
            "analyze table cells all columns",
            "create table headers(id int primary key)",
            "insert into headers select row_id from cells where col_id=1",
            "analyze table headers all columns",
            "set tidb_opt_insubq_to_join_and_agg=on",
            "create table triples(a int not null, b int not null, c int not null, n int, primary key(a,b,c), unique key(n,b), key(b,c))",
            "insert into triples values (1,1,1,null),(1,1,2,null),(2,1,1,1),(2,1,2,2),(1,2,1,null),(1,2,2,null),(2,2,1,1),(2,2,2,2)",
            "analyze table triples all columns",
            "create table codes(id int, code varchar(8) collate utf8mb4_bin, primary key(id,code))",
            "insert into codes values (1,'1'),(1,'01'),(2,'1'),(1,'a'),(1,'A'),(2,'a')",
            "analyze table codes all columns",
        ],
    );
    for query in [
        "id from codes where code=1",
        "id from codes where code='a' collate utf8mb4_general_ci",
        "a from triples where b=1", // c is still free.
        "n from triples where b=1", // NULL can occur twice.
        "a from triples where b=1 and c in (1,2)",
        "a from triples where (b=1 and c=1) or b=2",
        "row_id % 2 from cells where col_id=1",
    ] {
        let input = explain_brief(&mut tk, &format!("select {query}"));
        let grouped = explain_brief(&mut tk, &format!("select distinct {query}"));
        assert_ne!(input[0][1], grouped[0][1], "{query}");
    }
    let analyze = |tk: &mut Session, sql: &str| q(tk, &format!("explain analyze format='brief' {sql}"));

    // 'ß' and 'ss' compare equal under this collation, but their one-character
    // prefixes differ. The prefix index permits both values for the same id.
    exec_all(
        &mut tk,
        &[
            "create table prefixes(id int not null, s varchar(10) collate utf8mb4_unicode_ci not null, unique key u(id,s(1)))",
            "insert into prefixes select col_id,s from cells cross join (select 'ß' s union all select 'ss') v where row_id=1",
            "analyze table prefixes all columns",
        ],
    );
    let group_prefix = analyze(&mut tk, "select distinct s from prefixes ignore index(u) where id=1");
    assert_eq!(group_prefix[0][1..3], ["1.00", "1"]);
    exec_all(
        &mut tk,
        &[
            "truncate table prefixes",
            "insert into prefixes values (1,'ß'),(1,'ss'),(2,'X'),(2,'Y'),(3,'U'),(3,'V')",
            "analyze table prefixes all columns",
        ],
    );
    let fixed_prefix = analyze(&mut tk, "select distinct id from prefixes ignore index(u) where s='ss'");
    assert_eq!(fixed_prefix[0][1..3], ["1.00", "1"]);

    // Numeric equality can match distinct byte strings for the same ID.
    exec_all(
        &mut tk,
        &[
            "create table binary_codes(id int, code binary(2), primary key(id,code))",
            "insert into binary_codes values (1,'01'),(1,'1 '),(2,'02'),(2,'2 '),(3,'03'),(3,'3 ')",
            "analyze table binary_codes all columns",
        ],
    );
    let numeric_input = analyze(&mut tk, "select id from binary_codes where code=1");
    let numeric_group = analyze(&mut tk, "select distinct id from binary_codes where code=1");
    assert_eq!(numeric_input[0][2], "2");
    assert_eq!(numeric_group[0][2], "1");
    assert_ne!(numeric_input[0][1], numeric_group[0][1]);

    exec_all(
        &mut tk,
        &[
            "create table measurements (account_no bigint not null, batch_key binary(16) not null, item_key binary(16) not null, \
             attr_key binary(16) not null, payload json, primary key(account_no,batch_key,item_key,attr_key) clustered, \
             index by_present_attr(account_no,batch_key,attr_key,item_key) where payload is not null)",
            "insert into measurements select 1, X'00000000000000000000000000000001', \
             unhex(lpad(hex(row_id),32,'0')), unhex(lpad(hex(col_id),32,'0')), json_object('v',1) from cells",
            "analyze table measurements all columns",
        ],
    );
    let filtered = " from measurements where account_no=1 and batch_key=X'00000000000000000000000000000001' \
        and attr_key=X'00000000000000000000000000000001' and payload is not null";
    exec_all(
        &mut tk,
        &[
            "create table items(id binary(16) primary key)",
            &format!("insert into items select item_key{filtered}"),
            "analyze table items all columns",
        ],
    );
    // Partial-index scan and filter estimates can differ from the actual
    // count. Deduplicating item_key must preserve the filtered input
    // estimate.
    let binary_estimate = explain_brief(&mut tk, &format!("select item_key{filtered}"))[0][1].clone();
    for (sql, estimate, operators) in [
        (format!("select distinct item_key{filtered}"), binary_estimate.as_str(), &["Agg"][..]),
        (
            format!("select id from items where id in (select item_key{filtered})"),
            binary_estimate.as_str(),
            &["Agg", "Join"],
        ),
        ("select distinct row_id from cells where col_id=1".to_owned(), "1000.00", &["Agg", "IndexRangeScan"]),
        (
            "select id from headers where id in (select row_id from cells where col_id=1)".to_owned(),
            "1000.00",
            &["Agg", "Join"],
        ),
    ] {
        let rows = analyze(&mut tk, &sql);
        for operator in operators {
            let mut found = false;
            for row in rows.iter().filter(|row| row[0].contains(operator)) {
                found = true;
                assert_eq!(row[1..3], [estimate, "1000"], "{sql}: {}", row[0]);
            }
            assert!(found, "missing {operator} in {rows:?}");
        }
    }
    // With fewer distinct IDs on the probe side, the join estimate depends on
    // the NDV of FIRST_ROW(row_id) from the subquery aggregation.
    exec_all(&mut tk, &["delete from headers where id > 10", "analyze table headers all columns"]);
    let probe = analyze(&mut tk, "select id from headers where id in (select row_id from cells where col_id=1)");
    assert_eq!(probe[0][1..3], ["10.00", "10"]);

    // A two-column DISTINCT feeding a two-column join needs a joint NDV.
    // Applying the single-column correction here would inflate the join
    // estimate.
    exec_all(
        &mut tk,
        &[
            "create table grid(a int, b int, c int, primary key(a,b,c))",
            "insert into grid select row_id,col_id,1 from cells where row_id<=32",
            "create table pairs(x int, y int, primary key(x,y))",
            "insert into pairs values (1,1),(2,2),(3,3),(4,4)",
            "analyze table grid all columns",
            "analyze table pairs all columns",
        ],
    );
    let pairs = analyze(
        &mut tk,
        "select g.a,g.b from (select distinct a,b from grid where c=1) g join pairs p on g.a=p.x and g.b=p.y",
    );
    assert_eq!(pairs[0][1..3], ["4.00", "4"]);
}

/// Go `TestCoprocessorPriority` (`pkg/executor/test/seqtest`): a point read
/// is high priority, a plan above `log.expensive-threshold` rows is low, and
/// the statement's own or the process's priority wins over both.
#[test]
fn test_coprocessor_priority() {
    use tikv_client::proto::{coprocessor, kvrpcpb::CommandPri};
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2303);
    exec_all(
        &mut tk,
        &["create table t (id int primary key)", "create table t1 (id int, v int, unique index i_id (id))", "insert into t values (1)"],
    );
    for i in 0..10 {
        exec_all(&mut tk, &[&format!("insert into t1 values ({i}, {i})")]);
    }
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sent = Arc::clone(&seen);
    stack.rpc.set_send_hook(Some(Arc::new(move |request| {
        // The test's statements only, not those of the node's own loops.
        let request = request.as_any().downcast_ref::<coprocessor::Request>();
        if let Some(context) = request.and_then(|request| request.context.as_ref()).filter(|context| !context.request_source.contains("internal")) {
            sent.lock().unwrap().push(context.priority);
        }
    })));
    let mut wrong = Vec::new();
    let mut check = |tk: &mut Session, want: CommandPri, statements: &[&str]| {
        for sql in statements {
            seen.lock().unwrap().clear();
            exec_all(tk, &[sql]);
            let got = std::mem::take(&mut *seen.lock().unwrap());
            if got.iter().any(|priority| *priority != want as i32) {
                wrong.push(format!("{sql}: got {got:?}, want {want:?}"));
            }
        }
    };
    check(&mut tk, CommandPri::High, &["select id from t where id = 1", "select * from t1 where id = 1"]);
    check(
        &mut tk,
        CommandPri::Normal,
        &["select count(*) from t", "update t set id = 3", "delete from t", "insert into t select * from t limit 2", "delete from t", "insert into t values (1), (2)"],
    );
    tidb_config::config_tree::config::update_global(|config| config.log.expensive_threshold = 0);
    check(
        &mut tk,
        CommandPri::High,
        &["select id from t where id = 1", "select * from t1 where id = 1", "delete from t where id = 2", "update t set id = 2 where id = 1"],
    );
    check(&mut tk, CommandPri::Low, &["select count(*) from t", "delete from t", "insert into t values (3)"]);
    check(&mut tk, CommandPri::High, &["select HIGH_PRIORITY * from t"]);
    check(&mut tk, CommandPri::Low, &["select LOW_PRIORITY id from t where id = 1"]);
    for (force, want) in [
        ("HIGH_PRIORITY", CommandPri::High),
        ("LOW_PRIORITY", CommandPri::Low),
        ("DELAYED", CommandPri::Normal),
        ("NO_PRIORITY", CommandPri::Low),
    ] {
        exec_all(&mut tk, &[&format!("set tidb_force_priority = '{force}'")]);
        check(&mut tk, want, &["select * from t", "update t set id = id + 1", "select v from t1 where id = 0 or id = 1"]);
    }
    // The hook saw the statements at all.
    seen.lock().unwrap().clear();
    exec_all(&mut tk, &["select * from t"]);
    assert!(!seen.lock().unwrap().is_empty());
    stack.rpc.set_send_hook(None);
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Go `AllowCartesianProduct` (`performance.cross-join = false`): a join
/// without an equal condition is refused, and an IN subquery whose
/// comparison is not a cross-table equality stays a semi join.
#[test]
fn cross_join_off_refuses_a_cartesian_product() {
    use std::sync::atomic::Ordering::Relaxed;
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 2304);
    exec_all(&mut tk, &["create table a (id int primary key, x int)", "create table b (id int, y int)"]);
    tidb_planner::optimizer::ALLOW_CARTESIAN_PRODUCT.store(false, Relaxed);
    for sql in ["select * from a, b", "select * from a left join b on a.id > b.id", "with c as (select * from a) select * from c join b"] {
        assert_eq!(super::sql_kit::error(&mut tk, sql).code, 8110, "{sql}");
    }
    exec_all(&mut tk, &["select * from a join b on a.id = b.id", "select * from a where x in (select y from b)", "select * from a where 1 in (select y from b)"]);
    tidb_planner::optimizer::ALLOW_CARTESIAN_PRODUCT.store(true, Relaxed);
    exec_all(&mut tk, &["select * from a, b"]);
}
