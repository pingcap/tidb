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

//! Go `pkg/config/diagnosticmode/diagnostic_bootstrap_test.go` and
//! `pkg/domain/diagnostic_test.go`'s `TestStartDiagnostic`: a diagnostic
//! instance opens a bootstrapped store as it is.

use super::*;
use crate::domain::cluster_session_node::test_session::DomainTestSessions as _;
use crate::domain::unistore_node::{unistore_cluster_session_stack_from, BootstrapImage};
use crate::upgrade_def::CURRENT_BOOTSTRAP_VERSION;
use crate::upgrade_run::must_get_store_bootstrap_version;
use tidb_ddl::embedded_store::{in_process_stack_from_image, MockOptions};

/// The diagnostic half of Go `TestDiagnosticModeDoesNotUpgradeBootstrapVersion`
/// (the whole of it runs over TiKV: `realtikv_diagnostictest.rs`), and what a
/// diagnostic domain starts.
#[test]
fn a_diagnostic_node_serves_an_older_store_without_upgrading_it() {
    update_config_for_nextgen();
    let old_version = CURRENT_BOOTSTRAP_VERSION - 1;
    let mut config = tidb_domain_core::node_config::NodeConfig::with_defaults(
        |config| {
            config.store = tidb_config::store::StoreType("unistore".to_owned());
            config.port = 0;
        },
        tidb_domain_core::node_config::NodeOptions::default(),
    )
    .expect("node config");
    // Go `session.DisableStats4Test()`.
    config.stats_lease = tidb_domain_core::node_config::StatsLease::Disabled;
    let image = {
        let image = BootstrapImage::make(&config.cluster_security).unwrap();
        let store =
            in_process_stack_from_image(&config.cluster_security, Some(&image.data), &MockOptions::default()).unwrap();
        crate::bootstrap::mutate_meta_in_new_txn(&store.opener, tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |m| {
            m.finish_bootstrap(old_version)
        })
        .unwrap();
        BootstrapImage { data: store.handler.store.data_image(), splits: image.splits }
    };

    let _mode = tidb_config_diagnosticmode::set_for_test(true);
    let users = Arc::new(ConfiguredUserStore::parse("root\t%\tmysql_native_password\t\n").unwrap());
    let stack =
        unistore_cluster_session_stack_from(&config, &users, None, None, Some(&image), &MockOptions::default())
            .expect("a diagnostic node");
    assert_eq!(must_get_store_bootstrap_version(&stack.opener).unwrap(), old_version);
    // Go's server waits for the initial load, which a negative lease keeps.
    stack.loops.async_stats_loader.initialization().wait(|| false);
    assert!(stack.loops.stats_maintenance.is_none());
    assert!(stack.factory.binding_handle().is_some());
    assert!(stack.factory.runaway_manager().is_some());

    let mut session = stack.factory.create_session_4_test(3282).expect("a session");
    assert_eq!(displayed(rows(&mut session, "select count(*) from mysql.user where user = 'root'")), [["1"]]);
    let refused = session.node_conn().execute("create table test.t (a int)").map(|_| ()).unwrap_err();
    assert_eq!(refused.code, 1836, "{refused}");
    drop(session);
    stack.factory.close();
}
