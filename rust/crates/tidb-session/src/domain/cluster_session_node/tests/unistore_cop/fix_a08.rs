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

//! Statements about admin and SHOW statements whose answers differed from Go's
//! (`testdata/fix_a08_go.txt`, each section run on Go master).

use super::*;
use super::sql_kit::*;

go_answers! { "fix_a08_go.txt":
    grant_on_a_missing_database_or_table,
    grant_stores_the_objects_own_names,
    ddl_job_times_are_in_the_sessions_time_zone,
    admin_check_of_partial_and_multi_valued_indexes,
    hypo_index_hint_paths,
    statement_summary_ia_exec_count,
    analyze_incremental_resolves_the_table,
    show_create_sequence_under_ansi_quotes,
    set_password_of_an_auth_socket_user,
    both_mpp_join_hints_warn_once,
    create_user_as_hash_validates_the_password_text,
    plan_replayer_dump_resolves_its_tables,
    show_create_placement_policy_prints_the_written_name,
    version_with_update,
    binding_of_a_missing_table_is_not_loaded,
    recover_and_flashback_of_missing_tables,
    unregistered_dynamic_privilege_in_show_grants,
    drop_user_if_exists_deletes_leftover_grants,
    create_binding_drops_the_validations_warnings,
}

/// Go `dumpExplain`: an explain that fails goes to the archive's error file,
/// the dump answers its token, and the nested statement's error is in SHOW
/// WARNINGS (Go master's answers).
#[test]
fn plan_replayer_dump_reports_the_explain_error() {
    let base = std::env::temp_dir().join(format!("plan-replayer-error-{}", std::process::id()));
    tidb_planner_extstore::set_global_ext_storage_for_test(Some(Arc::new(
        tidb_objstore::LocalStorage::new(&base.to_string_lossy()).unwrap(),
    )));
    let (stack, _users) =
        cop_backed_stack_with_stats_lease(Some(tidb_domain_core::node_config::StatsLease::Zero));
    let mut tk = session(&stack, 77);
    rows(&mut tk, "create table t (a int)");
    for sql in ["plan replayer dump explain select zz from t", "plan replayer dump explain (\"select zz from t\")"] {
        assert_eq!(q(&mut tk, sql)[0][0], "File token", "{sql}");
        assert_eq!(
            q(&mut tk, "show warnings"),
            [["Error", "1054", "Unknown column 'zz' in 'field list'"]],
            "{sql}"
        );
    }
    let _ = std::fs::remove_dir_all(base);
}

/// Go `getTiProxyAddrs` over `infoschema.GetClusterServerInfo`: a TRAFFIC
/// statement reaches the TiProxy the cluster lists.
#[test]
fn traffic_statements_reach_the_clusters_tiproxy() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 78);
    assert_eq!(error(&mut tk, "cancel traffic jobs").message, "no tiproxy server found");
    let _servers = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/infoschema/mockClusterInfo",
        "return(\"tidb,127.0.0.1:4000,127.0.0.1:2,v,g,1;tiproxy,127.0.0.1:6000,127.0.0.1:1,v,g,0\")",
    );
    let refused = error(&mut tk, "cancel traffic jobs").message;
    assert!(refused.contains("request to tiproxy '127.0.0.1:1' failed"), "{refused}");
}
