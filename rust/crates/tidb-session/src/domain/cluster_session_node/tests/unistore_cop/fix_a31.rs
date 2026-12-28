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

//! The binary plan names each operator's task and store, and the plan of a
//! running statement keeps its costs and its CTEs' numbers.

use super::sql_kit::*;

/// Go `binaryOpFromFlatOp` writes `ReqType` and `StoreType` as they are.
#[test]
fn a_binary_plan_names_the_tasks_tiflash_runs() {
    let stack = super::tiflash_partition::tiflash_stack(1);
    let mut tk = session(&stack, 912);
    exec_all(
        &mut tk,
        &["create table t (a int, b int)", "alter table t set tiflash replica 1"],
    );
    super::mpp_execution::replica_available(&stack, &mut tk, "t");
    for (settings, task) in [
        (&["set tidb_allow_mpp = 1", "set tidb_enforce_mpp = 1"][..], "mpp[tiflash]"),
        (&["set tidb_allow_mpp = 0", "set tidb_allow_batch_cop = 2", "set tidb_allow_tiflash_cop = 1"], "batchCop[tiflash]"),
    ] {
        exec_all(&mut tk, &["set tidb_isolation_read_engines = 'tiflash'", "set tidb_enforce_mpp = 0"]);
        exec_all(&mut tk, settings);
        let query = "select sum(a) from t group by b";
        let plan = q(&mut tk, &format!("explain format = 'binary' {query}"));
        let decoded = tidb_plancodec::decode_binary_plan(&plan[0][0]).unwrap();
        let rows = answer(&mut tk, &format!("explain {query}"));
        assert!(rows.contains(task), "{rows}");
        assert_eq!(decoded.matches(task).count(), rows.matches(task).count(), "{decoded}");
        assert!(!decoded.contains("cop[tikv]"), "{decoded}");
    }
}
