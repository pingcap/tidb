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

//! `START TRANSACTION READ ONLY AS OF TIMESTAMP`, whose timestamp Go's
//! `PlanBuilder.buildSimple` resolves before the open transaction ends, and
//! the one error row a failed statement leaves. Go's answers are in
//! `testdata/fix_a53_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a53_go.txt":
    begin_as_of_reads_tables,
}

/// A BEGIN refused for its timestamp keeps the open transaction: Go refuses
/// it while compiling, before `CommitBeforeEnterNewTxn`.
#[test]
fn a_begin_refused_for_a_future_timestamp_keeps_the_transaction() {
    let (stack, _users) = super::cop_backed_stack();
    let mut writer = session(&stack, 2141);
    exec_all(&mut writer, &["create table t(a int)", "begin", "insert into t values (1)"]);
    let refused = error(&mut writer, "start transaction read only as of timestamp now() + interval 1 day");
    assert!(refused.message.contains("cannot set read timestamp to a future time"), "{}", refused.message);
    exec_all(&mut writer, &["rollback"]);
    assert_eq!(q(&mut writer, "select count(*) from t"), [["0"]]);
}

/// The binary PREPARE of a BEGIN builds it too, with the tables' rows.
#[test]
fn a_binary_prepare_of_begin_as_of_reads_tables() {
    let (stack, _users) = super::cop_backed_stack();
    let mut tk = session(&stack, 2142);
    exec_all(&mut tk, &["create table t(a int)", "insert into t values (1)"]);
    let mut prepare = |timestamp: &str| {
        let sql = format!("start transaction read only as of timestamp {timestamp}");
        tk.node_conn().prepare_general(&sql).map(drop).map_err(|error| error.message)
    };
    assert_eq!(prepare("concat('2000-01-0', (select count(*) from t))"), Ok(()));
    assert_eq!(
        prepare("if((select count(*) from t) = 1, 'x', '2000-01-01')"),
        Err("invalid as of timestamp: cannot parse AS OF TIMESTAMP expression as datetime or TSO".to_owned())
    );
}
