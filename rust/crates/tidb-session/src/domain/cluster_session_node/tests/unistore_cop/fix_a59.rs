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

//! Base column changes under materialized views, DEFAULT(column) in view
//! definitions, and the position of a column that becomes AUTO_RANDOM, against
//! the answers a Go TiDB recorded in `testdata/fix_a59_go.txt`
//! (`pkg/ddl/tests/materializedview`, `pkg/ddl/db_integration_test.go`).

use super::sql_kit::*;

go_answers! {
    "fix_a59_go.txt":
    mview_base_compatible_type_change,
    mview_modify_column_text_aggregate,
    mview_modify_column_filter_only,
    mview_schema_inference_isolation_read_engines,
    mview_composite_index_widening_rollback,
    mview_modify_column_expressions,
    mview_base_type_change_rejected,
    mview_base_blob_column,
    mview_default_column_refused,
    nested_mview_modify_column_aggregates,
    mview_base_column_refusals,
    auto_random_position_is_checked,
    auto_random_rejected_position_keeps_the_allocator,
}

/// Go `TestMaterializedViewModifyColumnConcurrentGeneratedDependency`: a
/// generated column added after MODIFY COLUMN checked the table refuses the
/// job; widening `v` would change `g` from 19 to 26 without updating the view.
#[test]
fn a_generated_dependency_added_after_submission_refuses_the_change() {
    for (alter, code) in [
        ("alter table t modify column v datetime(6)", 3106),
        ("alter table t change column v w datetime(6)", 3108),
    ] {
        let (stack, _users) = super::cop_backed_stack();
        let mut tk = session(&stack, 2181);
        exec_all(&mut tk, &["set tidb_mview_enable = on", "create table t (v datetime(0))", "insert into t values ('2026-01-01 00:00:00')"]);
        let other = tidb_goruntime::sync::Mutex::new(Some(session(&stack, 2182)));
        let hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeSubmitModifyColumnJob", move |_| {
            let Some(mut other) = other.lock().unwrap().take() else { return };
            exec_all(&mut other, &[
                "set tidb_mview_enable = on",
                "alter table t add column g int as (length(v)) virtual",
                "create materialized view log on t (g)",
                "create materialized view mv (g, cnt) as select g, count(1) from t group by g",
            ]);
        });
        let error = exec_to_err(&mut tk, alter).expect("the job is refused");
        assert_eq!(error.code, code, "{alter}: {}", error.message);
        drop(hook);
        assert_eq!(q(&mut tk, "select g, count(1) from t group by g"), [["19", "1"]], "{alter}");
        assert_eq!(q(&mut tk, "select * from mv"), [["19", "1"]], "{alter}");
    }
}
