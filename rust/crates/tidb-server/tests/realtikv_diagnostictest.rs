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

//! Go `pkg/config/diagnosticmode`'s bootstrap test and `pkg/util/diagclient`'s
//! guards, against the configured real TiKV cluster.

use crate::realtikvtest::RealTiKV;
use tidb_session::upgrade_run::must_get_store_bootstrap_version;

fn meta_version(store: &RealTiKV) -> i64 {
    must_get_store_bootstrap_version(store.transaction_opener().as_ref()).unwrap()
}

/// Go `meta.NewMutator(txn).FinishBootstrap(version)` in `kv.RunInNewTxn`.
fn finish_bootstrap(store: &RealTiKV, version: i64) -> Result<(), String> {
    let ctx = tidb_kv::with_internal_source_type(
        &tidb_gocontext::Context::background(),
        tidb_kv::INTERNAL_TXN_BOOTSTRAP,
    );
    tidb_kv::run_in_new_txn(&ctx, store.transaction_opener().as_ref(), false, |_, txn| {
        Ok(tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn))
            .finish_bootstrap(version)?)
    })
    .map_err(|error| error.to_string())
}

/// Go `assertVersions`: the two records of the bootstrap version.
fn versions(store: &RealTiKV) -> (i64, String) {
    let row = store
        .new_tk()
        .must_query("select variable_value from mysql.tidb where variable_name = 'tidb_server_version'")
        .remove(0)
        .remove(0);
    (meta_version(store), row)
}

/// Go `TestDiagnosticModeDoesNotUpgradeBootstrapVersion`; and a diagnostic
/// instance's store takes reads only.
#[test]
fn test_diagnostic_mode_does_not_upgrade_bootstrap_version() {
    let current = {
        let store = realtikv!();
        let current = meta_version(&store);
        assert_eq!(versions(&store), (current, current.to_string()));
        let old = current - 1;
        store.new_tk().must_exec(&format!(
            "update mysql.tidb set variable_value = '{old}' where variable_name = 'tidb_server_version'"
        ));
        finish_bootstrap(&store, old).unwrap();
        assert_eq!(versions(&store), (old, old.to_string()));
        current
    };
    let old = current - 1;
    {
        let _mode = tidb_config_diagnosticmode::set_for_test(true);
        let store = RealTiKV::bootstrap().unwrap();
        assert_eq!(versions(&store), (old, old.to_string()));
        let refused = store.new_tk().exec_to_err("create table test.diagnostic (a int)");
        assert!(refused.contains("diagnostic mode"), "{refused}");
        // `WrapKV`: a transaction inside the server cannot write either.
        let blocked = finish_bootstrap(&store, current).unwrap_err();
        assert!(blocked.contains("diagnostic mode: blocked KV RPC"), "{blocked}");
        assert_eq!(versions(&store), (old, old.to_string()));
    }
    let store = RealTiKV::bootstrap().unwrap();
    assert_eq!(versions(&store), (current, current.to_string()));
}
