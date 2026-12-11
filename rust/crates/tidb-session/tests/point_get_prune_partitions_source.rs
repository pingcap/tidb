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

//! Go `PointGetPlan.PrunePartitions`' `_tidb_rowid` + one PARTITION arm: the
//! point reads the named partition, and becomes a TableDual with
//! `PartitionIdx` unset (no `partition:` in EXPLAIN) while the running DDL
//! hides it (`IDsInDDLToIgnore`). Expected values were read from a Go master
//! testkit probe driving the same `beforeRunOneJobStep` hook.

use crate::support::testkit::TestKit;
use tidb_model::{ActionType, SchemaState};

const EXPLAIN: &str = "explain format='brief' select a from t partition(p1) where _tidb_rowid = 2";
const POINT: &str = "select a from t partition(p1) where _tidb_rowid = 2";

fn observe(tk: &mut TestKit, sql: &str) -> String {
    match tk.exec_rs(sql) {
        (_, Some(error)) => format!("ERR {}", error.error_string()),
        (rs, None) => format!("{:?}", rs.rows()),
    }
}

/// `(state, explain access object, point rows)` per job step of `ddl`.
fn run(ddl: &str, action: ActionType) -> Vec<(SchemaState, String, String)> {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec(
        "create table t (a int, b int) partition by range(a) \
         (partition p0 values less than (10), partition p1 values less than (20), partition p2 values less than (30))",
    );
    tk.must_exec("insert into t values (5,5),(15,15),(25,25)");
    let observed = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let record = observed.clone();
    let tk1 = std::sync::Mutex::new(tk.new_tk());
    let _hook = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        move |arg| {
            let job = arg.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ != action
                || record
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(state, _, _)| *state == job.schema_state)
            {
                return;
            }
            let mut tk1 = tk1.lock().unwrap();
            tk1.must_exec("use test");
            let access = match tk1.exec_rs(EXPLAIN) {
                (_, Some(error)) => format!("ERR {}", error.error_string()),
                (rs, None) => rs.rows()[1][3].clone(),
            };
            let rows = observe(&mut tk1, POINT);
            record
                .lock()
                .unwrap()
                .push((job.schema_state, access, rows));
        },
    );
    tk.must_exec(ddl);
    drop(_hook);
    let observed = observed.lock().unwrap().clone();
    observed
}

#[test]
fn drop_partition_hides_named_rowid_point() {
    let unknown = "ERR [table:1735]Unknown partition 'p1' in table 't'";
    assert_eq!(
        run(
            "alter table t drop partition p1",
            ActionType::ACTION_DROP_TABLE_PARTITION
        ),
        vec![
            (
                SchemaState::PUBLIC,
                "table:t, partition:p1".to_owned(),
                r#"[["15"]]"#.to_owned()
            ),
            (
                SchemaState::WRITE_ONLY,
                "table:t".to_owned(),
                "[]".to_owned()
            ),
            (
                SchemaState::DELETE_ONLY,
                unknown.to_owned(),
                unknown.to_owned()
            ),
            (
                SchemaState::DELETE_REORGANIZATION,
                unknown.to_owned(),
                unknown.to_owned()
            ),
        ]
    );
}

#[test]
fn truncate_partition_reads_named_rowid_point() {
    let p1 = "table:t, partition:p1".to_owned();
    assert_eq!(
        run(
            "alter table t truncate partition p1",
            ActionType::ACTION_TRUNCATE_TABLE_PARTITION
        ),
        vec![
            (SchemaState::PUBLIC, p1.clone(), r#"[["15"]]"#.to_owned()),
            (
                SchemaState::WRITE_ONLY,
                p1.clone(),
                r#"[["15"]]"#.to_owned()
            ),
            (SchemaState::DELETE_ONLY, p1.clone(), "[]".to_owned()),
            (SchemaState::DELETE_REORGANIZATION, p1, "[]".to_owned()),
        ]
    );
}
