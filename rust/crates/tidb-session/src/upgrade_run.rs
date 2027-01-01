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

//! Go `pkg/session/upgrade_run.go`, with the start-mode decision of
//! `session.go` (`getStartMode`, `mustGetStoreBootstrapVersion`,
//! `finishBootstrap`) that chooses it.

use std::time::{Duration, Instant};

use tidb_ddl::StartMode;

use crate::bootstrap::{
    get_bootstrap_version, internal_sql_timeout, update_bootstrap_ver, UpgradeResult,
    BootstrapSession,
};
use tidb_kv::kv_storage::Storage;
use crate::upgrade_def::{
    upgrade_to_ver99_after, upgrade_to_ver99_before, CURRENT_BOOTSTRAP_VERSION,
    UPGRADE_TO_VER_FUNCTIONS, VERSION174,
};

/// Go `notBootstrapped`.
pub const NOT_BOOTSTRAPPED: i64 = 0;

/// Go `SupportUpgradeHTTPOpVer`: the minimum version of the upgrade by paused
/// user DDL can be notified through the HTTP API.
const SUPPORT_UPGRADE_HTTP_OP_VER: i64 = VERSION174;

/// Go `getStartMode` gets the start mode according to the bootstrap version.
#[must_use]
pub fn get_start_mode(ver: i64) -> StartMode {
    if ver == NOT_BOOTSTRAPPED {
        StartMode::Bootstrap
    } else if ver < CURRENT_BOOTSTRAP_VERSION {
        StartMode::Upgrade
    } else {
        StartMode::Normal
    }
}

/// Go `mustGetStoreBootstrapVersion`: the version in meta, which
/// `finishBootstrap` writes.
pub fn must_get_store_bootstrap_version(store: &dyn Storage) -> Result<i64, String> {
    let mut ver = 0;
    crate::bootstrap::mutate_meta_in_new_txn(store, tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |t| {
        ver = t.get_bootstrap_version()?;
        Ok(())
    })
    .map_err(|error| format!("get store bootstrap version failed: {error}"))?;
    Ok(ver)
}

/// Go `waitSystemBootVersion`: user keyspace startup waits for the SYSTEM
/// keyspace to finish bootstrapping. On exhaustion `NOT_BOOTSTRAPPED` is
/// returned, for the caller to reject.
pub fn wait_system_boot_version(store: &dyn Storage, sleep: impl Fn(Duration)) -> Result<i64, String> {
    const MAX_RETRY_COUNT: isize = 360;
    let mut backoffer = tidb_backoff::new_exponential(1_000_000_000, 2.0, 5_000_000_000);
    let mut ver = NOT_BOOTSTRAPPED;
    // total backoff time is around sum(1, 2, 4, 5...) ~= 30 minutes
    let start = std::time::Instant::now();
    for i in 0..MAX_RETRY_COUNT {
        ver = must_get_store_bootstrap_version(store)?;
        if ver != NOT_BOOTSTRAPPED {
            break;
        }
        if (i + 1) % 5 == 0 {
            tidb_logutil::bg_logger().info(
                "waiting for the SYSTEM keyspace bootstrap to complete",
                &[tidb_log::Field::duration("total-waited", start.elapsed())],
            );
        }
        sleep(Duration::from_nanos(backoffer.backoff(i) as u64));
    }
    Ok(ver)
}

/// Go `finishBootstrap`.
pub fn finish_bootstrap(store: &dyn Storage) -> UpgradeResult {
    crate::bootstrap::mutate_meta_in_new_txn(store, tidb_kv::INTERNAL_TXN_BOOTSTRAP, true, |t| {
        t.finish_bootstrap(CURRENT_BOOTSTRAP_VERSION)
    })
    .map_err(|error| format!("finish bootstrap failed: {error}"))
}

/// Go `mdlInitPolicy` (35599163cae).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MdlInitPolicy {
    /// Go `mdlInitForceEnable`: always writes ON, then applies it. Fresh
    /// bootstrap uses this before its DDL scheduler starts.
    ForceEnable,
    /// Go `mdlInitEnableOnNull`: loads the persisted value, writing ON only
    /// if the key is absent. Normal startup uses this.
    EnableOnNull,
    /// Go `mdlInitKeepDisabledOnNull`: reads without writing; an absent key
    /// is OFF and reported. Upgrade and BR use this.
    KeepDisabledOnNull,
}

/// Go `legacyMDLMigration`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LegacyMdlMigration {
    /// Go `skipLegacyMDLMigration`.
    Skip,
    /// Go `requireLegacyMDLMigration`.
    Require,
}

/// Go `initMDLVariable`'s transaction body: from the stored key (`None` is
/// absent; ignored under [`MdlInitPolicy::ForceEnable`]), answers
/// `(enable, isNull, value to write)`.
#[must_use]
pub fn apply_mdl_init_policy(stored: Option<bool>, policy: MdlInitPolicy) -> (bool, bool, Option<bool>) {
    match (policy, stored) {
        (MdlInitPolicy::ForceEnable, _) => (true, false, Some(true)),
        (_, Some(enable)) => (enable, false, None),
        (MdlInitPolicy::EnableOnNull, None) => {
            tidb_logutil::bg_logger().info("metadata lock is null, set to enabled", &[]);
            (true, true, Some(true))
        }
        // A missing key is read as disabled and remains absent.
        (MdlInitPolicy::KeepDisabledOnNull, None) => (false, true, None),
    }
}

/// Go `initMDLVariable`: applies `policy` in one transaction and updates the
/// process-wide MDL setting only after it commits; answers whether the key
/// was absent.
pub fn init_mdl_variable(store: &dyn Storage, policy: MdlInitPolicy) -> Result<bool, String> {
    let (mut enable, mut is_null) = (false, false);
    crate::bootstrap::mutate_meta_in_new_txn(store, tidb_kv::INTERNAL_TXN_DDL, true, |t| {
        let stored = if policy == MdlInitPolicy::ForceEnable { None } else { t.get_metadata_lock()? };
        let write;
        (enable, is_null, write) = apply_mdl_init_policy(stored, policy);
        write.map_or(Ok(()), |value| t.set_metadata_lock(value))
    })?;
    tidb_vardef::set_enable_mdl(enable);
    Ok(is_null)
}

/// Go `initMDLForBootstrap`: the start mode's MDL initialization before the
/// domain (and its DDL scheduler) starts, and whether the upgrade needs the
/// legacy version-99 migration.
pub fn init_mdl_for_bootstrap(
    store: &dyn Storage,
    start_mode: tidb_ddl::StartMode,
) -> Result<LegacyMdlMigration, String> {
    let is_null = match start_mode {
        tidb_ddl::StartMode::Bootstrap => init_mdl_variable(store, MdlInitPolicy::ForceEnable)?,
        tidb_ddl::StartMode::Upgrade => init_mdl_variable(store, MdlInitPolicy::KeepDisabledOnNull)?,
        // Another TiDB can complete the upgrade before this instance acquires
        // the upgrade lock. See https://github.com/pingcap/tidb/issues/64539.
        tidb_ddl::StartMode::Normal => {
            init_mdl_variable(store, MdlInitPolicy::EnableOnNull)?;
            false
        }
        tidb_ddl::StartMode::Br => {
            return Err(format!("unknown start mode {:?} when initializing metadata lock", start_mode.as_str()))
        }
    };
    Ok(if is_null { LegacyMdlMigration::Require } else { LegacyMdlMigration::Skip })
}

/// Go `upgradeWithMDLMigration`: the upgrade work with the legacy MDL
/// migration selected before the temporary upgrade domain started.
pub fn upgrade_with_mdl_migration(s: &mut BootstrapSession<'_>, migration: LegacyMdlMigration) -> UpgradeResult {
    // Do upgrade works then update bootstrap version.
    let ver = get_bootstrap_version(s)?;
    if ver >= CURRENT_BOOTSTRAP_VERSION {
        // It is already bootstrapped/upgraded by a higher version TiDB server.
        return Ok(());
    }

    print_cluster_state(s, ver);

    // when upgrade from v6.4.0 or earlier, enables metadata lock automatically,
    // but during upgrade we disable it.
    if migration == LegacyMdlMigration::Require {
        upgrade_to_ver99_before(s)?;
    }

    for ver_fn in UPGRADE_TO_VER_FUNCTIONS {
        if ver < ver_fn.version {
            (ver_fn.func)(s, ver)?;
            tidb_logutil::bg_logger().info(
                "upgrade to bootstrap version.",
                &[
                    tidb_log::Field::int("old-start-version", ver),
                    tidb_log::Field::int("in-progress-version", ver_fn.version),
                    tidb_log::Field::int("target-version", CURRENT_BOOTSTRAP_VERSION),
                ],
            );
        }
    }
    if migration == LegacyMdlMigration::Require {
        upgrade_to_ver99_after(s)?;
    }

    update_bootstrap_ver(s)?;
    if let Err(error) = s.execute_internal("COMMIT") {
        let sleep_time = Duration::from_secs(1);
        tidb_logutil::bg_logger().info(
            "update bootstrap ver failed",
            &[
                tidb_logutil::zap_error(error.error_string()),
                tidb_log::Field::duration("sleeping time", sleep_time),
            ],
        );
        tidb_goruntime::proc::sleep(sleep_time);
        // Check if TiDB is already upgraded.
        let v = get_bootstrap_version(s).map_err(|error| format!("upgrade failed: {error}"))?;
        if v >= CURRENT_BOOTSTRAP_VERSION {
            // It is already bootstrapped/upgraded by a higher version TiDB server.
            return Ok(());
        }
        return Err(format!(
            "[upgrade] upgrade failed from {ver} to {CURRENT_BOOTSTRAP_VERSION}: {}",
            error.error_string()
        ));
    }
    Ok(())
}

/// Go `printClusterState`.
fn print_cluster_state(s: &mut BootstrapSession<'_>, ver: i64) {
    // After SupportUpgradeHTTPOpVer version, the upgrade by paused user DDL can be notified through the HTTP API.
    // We check the global state see if we are upgrading by paused the user DDL.
    if ver >= SUPPORT_UPGRADE_HTTP_OP_VER {
        is_upgrading_cluster_state_with_retry(s, ver, CURRENT_BOOTSTRAP_VERSION, internal_sql_timeout());
    }
}

/// Go `isUpgradingClusterStateWithRetry`.
fn is_upgrading_cluster_state_with_retry(
    s: &BootstrapSession<'_>,
    old_ver: i64,
    new_ver: i64,
    timeout: Duration,
) {
    let now = Instant::now();
    let interval = Duration::from_millis(200);
    let logger = tidb_logutil::bg_logger();
    let category = || tidb_log::Field::string("category", "upgrading");
    let versions = || {
        [
            tidb_log::Field::int("old version", old_ver),
            tidb_log::Field::int("latest version", new_ver),
        ]
    };
    for i in 0.. {
        let error = match crate::sync_upgrade::is_upgrading_cluster_state(s.state_syncer()) {
            Ok(is_upgrading) => {
                let [old, latest] = versions();
                logger.info(
                    "get global state",
                    &[
                        category(),
                        old,
                        latest,
                        tidb_log::Field::bool("is upgrading state", is_upgrading),
                    ],
                );
                return;
            }
            Err(error) => error,
        };

        if now.elapsed() >= timeout {
            let [old, latest] = versions();
            logger.error(
                "get global state failed",
                &[category(), old, latest, tidb_logutil::zap_error(&error)],
            );
            return;
        }
        if i % 25 == 0 {
            let [old, latest] = versions();
            logger.warn(
                "get global state failed",
                &[category(), old, latest, tidb_logutil::zap_error(&error)],
            );
        }
        tidb_goruntime::proc::sleep(interval);
    }
}

#[cfg(test)]
mod mdl_policy_tests {
    use super::*;

    /// Go `TestMDLInitializationPolicies` (35599163cae): the persisted value
    /// and the key's presence after each start mode's policy.
    #[test]
    fn mdl_initialization_policies() {
        for (name, policy) in [
            ("normal", MdlInitPolicy::EnableOnNull),
            ("bootstrap", MdlInitPolicy::ForceEnable),
            ("upgrade", MdlInitPolicy::KeepDisabledOnNull),
            ("BR", MdlInitPolicy::KeepDisabledOnNull),
        ] {
            for (state, stored) in [("missing", None), ("enabled", Some(true)), ("disabled", Some(false))] {
                let expected_enabled =
                    state == "enabled" || name == "bootstrap" || (state == "missing" && name == "normal");
                let (enable, _, write) = apply_mdl_init_policy(stored, policy);
                assert_eq!(enable, expected_enabled, "{name}/{state}");
                let persisted = write.or(stored);
                assert_eq!(persisted.unwrap_or(false), expected_enabled, "{name}/{state}");
                assert_eq!(persisted.is_none(), state == "missing" && !expected_enabled, "{name}/{state}");
            }
        }
    }
}
