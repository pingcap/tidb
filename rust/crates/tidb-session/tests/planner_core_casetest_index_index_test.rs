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

//! Go `pkg/planner/core/casetest/index/index_test.go`'s index-prune cases,
//! read through `InjectCheckForIndexPrune` as Go reads them.

use crate::support::testkit::*;
use std::sync::{Arc, Mutex};

/// Go `TestIndexPruneWithSharedClusteredPrefix` (its queries up to the
/// hinted index; the classic planner).
#[test]
fn test_index_prune_with_shared_clustered_prefix() {
    let mut tk = TestKit::new();
    tk.must_exec("use test");
    tk.must_exec("set @@tidb_enable_collect_execution_info=0");
    tk.must_exec("drop table if exists tenant_obj");
    // Multi-tenant shape: every secondary index leads with the clustered-key
    // prefix column tenant_ws, so absolute coverage cannot differentiate them.
    tk.must_exec(
        "create table tenant_obj (
            id binary(16) not null,
            tenant_ws varchar(64) not null,
            label varchar(255),
            obj_type_id binary(16),
            payload text,
            num1 decimal(10,2), num2 decimal(10,2), num3 decimal(10,2),
            txt1 varchar(255), txt2 varchar(255), txt3 varchar(255), txt4 varchar(255),
            txt5 varchar(255), txt6 varchar(255), txt7 varchar(255), txt8 varchar(255),
            created_on timestamp,
            primary key (tenant_ws, id) clustered,
            key ix_tenant_label (tenant_ws, label),
            key ix_tenant_obj_type (tenant_ws, obj_type_id),
            unique key uk_tenant_type_num1 (tenant_ws, obj_type_id, num1),
            key ix_tenant_num1 (tenant_ws, num1),
            key ix_tenant_num2 (tenant_ws, num2),
            key ix_tenant_num3 (tenant_ws, num3),
            key ix_tenant_txt1 (tenant_ws, txt1),
            key ix_tenant_txt2 (tenant_ws, txt2),
            key ix_tenant_txt3 (tenant_ws, txt3),
            key ix_tenant_txt4 (tenant_ws, txt4),
            key ix_tenant_txt5 (tenant_ws, txt5),
            key ix_tenant_txt6 (tenant_ws, txt6),
            key ix_tenant_txt7 (tenant_ws, txt7),
            key ix_tenant_txt8 (tenant_ws, txt8),
            key ix_tenant_created (tenant_ws, created_on),
            key ix_tenant_label_type (tenant_ws, label, obj_type_id))",
    );
    // Force ranking mode: the default threshold (20) exceeds this table's path
    // count and would fall into the prune-zero-score-only mode.
    tk.must_exec("set @@tidb_opt_index_prune_threshold=10");

    // keptIndexes captures the secondary-index names kept for tenant_obj. The
    // failpoint fires for every planned query (including internal ones), so
    // callbacks identify relevance via the tenant_ws leading column.
    let kept_indexes: Arc<Mutex<Option<Vec<String>>>> = Arc::default();
    let seen = Arc::clone(&kept_indexes);
    let _prune = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/planner/core/rule/InjectCheckForIndexPrune",
        move |paths| {
            let paths = paths
                .downcast_mut::<Vec<tidb_planner_util::path::AccessPath>>()
                .expect("the kept paths");
            let mut names = Vec::new();
            let mut relevant = false;
            for path in paths.iter() {
                // Go `path.Index`: a clustered table path's is its primary key.
                let Some(index) = path.index.as_ref() else {
                    continue;
                };
                let index = index.read();
                let Some(first) = index.columns.get(0) else {
                    continue;
                };
                if first.read().name.lowercase() == "tenant_ws" {
                    relevant = true;
                }
                if !path.is_table_path() {
                    names.push(index.name.lowercase().to_owned());
                }
            }
            if relevant {
                names.sort();
                *seen.lock().unwrap() = Some(names);
            }
        },
    );
    let mut run_query = |sql: &str| -> Vec<String> {
        *kept_indexes.lock().unwrap() = None;
        tk.must_query(sql);
        kept_indexes
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("prune callback did not fire for: {sql}"))
    };

    // Predicates on obj_type_id/num1/num3 plus ORDER BY label: only indexes
    // covering those columns beyond the discounted tenant_ws prefix survive.
    let kept = run_query(
        "explain format = 'plan_tree' select label from tenant_obj
            where tenant_ws = 'w1' and obj_type_id = 0x01 and num1 = 1 and num3 = 2
            order by label limit 10",
    );
    assert_eq!(
        kept,
        [
            "ix_tenant_label",
            "ix_tenant_label_type",
            "ix_tenant_num1",
            "ix_tenant_num3",
            "ix_tenant_obj_type",
            "uk_tenant_type_num1",
        ]
    );

    // Only ORDER BY label beyond the tenant prefix: ix_tenant_label_type has the
    // identical coverage signature as ix_tenant_label and is deduplicated.
    let kept = run_query(
        "explain format = 'plan_tree' select label from tenant_obj
            where tenant_ws = 'w1' order by label limit 10",
    );
    assert_eq!(kept, ["ix_tenant_label"]);

    // Nothing interesting beyond the tenant prefix and no covering index: the
    // clustered table path serves the query alone; all indexes are pruned.
    assert!(run_query(
        "explain format = 'plan_tree' select payload from tenant_obj where tenant_ws = 'w1'"
    )
    .is_empty());

    // The null-safe equality <=> binds the tenant prefix exactly as = does (the
    // ranger builds the same access range), so the same all-pruned outcome holds.
    assert!(run_query(
        "explain format = 'plan_tree' select payload from tenant_obj where tenant_ws <=> 'w1'"
    )
    .is_empty());

    // Without an equality on tenant_ws there is no discount: indexes covering
    // the predicate column are kept as before.
    let kept =
        run_query("explain format = 'plan_tree' select label from tenant_obj where num1 = 1");
    assert!(
        kept.iter().any(|name| name == "ix_tenant_num1"),
        "kept: {kept:?}"
    );
    assert!(
        kept.iter().all(|name| !name.starts_with("ix_tenant_txt")),
        "kept: {kept:?}"
    );
}
