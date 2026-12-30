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

//! Go `UpdateSCtxVarsForStats` over the cluster's stored variables.

use super::*;

/// Go assigns `vars.AnalyzeVersion` without `SetSystemVar`'s check, which
/// refuses version 1: a node before the upgrade can still store it.
#[test]
fn a_statistics_session_takes_a_stored_analyze_version_1() {
    let (stack, _users) = cop_backed_stack();
    let mut session = stack.factory.open_session(session_context(2291)).unwrap();
    rows(&mut session, "REPLACE INTO mysql.global_variables VALUES ('tidb_analyze_version', '1')");
    stack.factory.global_vars.rebuild_sys_var_cache().unwrap();
    let pool = stack.factory.advanced_sys_session_pool();
    let read = |sctx: &dyn tidb_domain_core::sys_session::DomainSysSession| {
        super::super::super::cluster_stats_session(sctx)
            .with_session(|session| Ok(session.session.vars().get_system("tidb_analyze_version").unwrap()))
    };
    let mut version = String::new();
    let result = tidb_stats_handle_util::call_with_sctx(
        pool.as_ref(),
        |sctx| {
            version = read(sctx)?;
            Ok(())
        },
        &[],
    );
    assert_eq!(result.map_err(|error| error.to_string()), Ok(()));
    assert_eq!(version, "1");
}
