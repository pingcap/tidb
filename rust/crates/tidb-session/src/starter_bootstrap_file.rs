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

//! Go `pkg/session/starter_bootstrap_file.go` (9fed09dc9d5): the starter
//! bootstrap file, a JSON manifest of versioned SQL that initializes a
//! starter cluster's state and upgrades it, independently of TiDB's core
//! bootstrap.

use std::collections::{BTreeMap, HashMap};
use std::time::Instant;

use tidb_ast::Stmt;
use tidb_sqlescape::SqlArg;

use crate::bootstrap::{execute_internal, get_tidb_var, UpgradeSession, UpgradeStore};

/// Go `starterBootstrapVersionVar`.
pub const STARTER_BOOTSTRAP_VERSION_VAR: &str = "starter_bootstrap_version";
/// Go `starterBootstrapKeyspacePlaceholder`.
const STARTER_BOOTSTRAP_KEYSPACE_PLACEHOLDER: &str = "<keyspace>";
/// Go `starterBootstrapVersionComment`.
const STARTER_BOOTSTRAP_VERSION_COMMENT: &str = "Starter bootstrap file version. Do not delete.";
/// Go `privilegeResetBatchSize`.
const PRIVILEGE_RESET_BATCH_SIZE: u64 = 128;

/// Go `branchResetDoneKey`: part of the existing PD keyspace metadata
/// contract.
pub const BRANCH_RESET_DONE_KEY: &str = "serverless_is_branch_bootstrapped";
/// Go `restoreResetDoneKey`.
pub const RESTORE_RESET_DONE_KEY: &str = "serverless_is_bootstrapped_for_restore";

/// Go `privilegeResetTables`.
const PRIVILEGE_RESET_TABLES: [&str; 8] = [
    "columns_priv",
    "db",
    "default_roles",
    "global_grants",
    "global_priv",
    "role_edges",
    "tables_priv",
    "user",
];

/// Go `starterBootstrapFileSpec`.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StarterBootstrapFileSpec {
    /// Go `Version`.
    #[serde(default)]
    pub version: i64,
    /// Go `BootstrapSQLBlocks`.
    #[serde(default, rename = "bootstrap")]
    pub bootstrap_sql_blocks: Vec<String>,
    /// Go `Upgrades`.
    #[serde(default)]
    pub upgrades: Vec<StarterBootstrapUpgradeSpec>,
}

/// Go `starterBootstrapUpgradeSpec`.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StarterBootstrapUpgradeSpec {
    /// Go `Version`.
    #[serde(default)]
    pub version: i64,
    /// Go `SQLBlocks`.
    #[serde(default, rename = "sql")]
    pub sql_blocks: Vec<String>,
}

/// Go `privilegeResetState`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PrivilegeResetState {
    /// Go `keyspaceName`.
    pub keyspace_name: String,
    /// Go `pendingMarkers`: the reset markers PD still reports incomplete,
    /// with the value observed.
    pub pending_markers: BTreeMap<String, String>,
}

/// Go `keyspacepb.KeyspaceMeta` as the reset reads it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct KeyspaceMetaView {
    /// Go `GetName()`.
    pub name: String,
    /// Go `GetConfig()`.
    pub config: HashMap<String, String>,
}

/// Go `loadPrivilegeResetFromPD`'s PD read failures.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PdKeyspaceLoadError {
    /// The store has no PD client.
    NoPdClient,
    /// `LoadKeyspace` failed.
    Load(String),
}

/// What `upgradeStarterBootstrap` reaches outside the session: the store's
/// keyspace metadata and PD, the bootstrap owner lock and a full domain.
pub trait StarterBootstrapStore {
    /// The store's meta transactions (Go `kv.RunInNewTxn`).
    fn upgrade_store(&self) -> &dyn UpgradeStore;
    /// Go `store.GetCodec().GetKeyspaceMeta()`, loaded at open; `None`
    /// without a keyspace.
    fn codec_keyspace_meta(&self) -> Option<KeyspaceMetaView>;
    /// Go `store.(kv.StorageWithPD).GetPDClient().LoadKeyspace(name)`;
    /// `Ok(None)` is a nil answer.
    fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMetaView>, PdKeyspaceLoadError>;
    /// Go `infosync.SetKeyspaceConfig`.
    fn set_keyspace_config(
        &self,
        keyspace_name: &str,
        params: &tikv_client::pd_http::UpdateKeyspaceConfigParams,
    ) -> Result<(), String>;
    /// Go `acquireLock(store)`.
    fn acquire_lock(&self) -> Result<Box<dyn FnOnce() + Send>, String>;
    /// Go `createSession(store)`, `dom.Start(ddl.Normal)` and the session's
    /// `EnableClusteredIndex = ClusteredIndexDefModeIntOnly` and
    /// `sessionctx.Initing`: runs `f` on that session, then closes the domain.
    fn with_domain_session(
        &self,
        f: &mut dyn FnMut(&mut dyn UpgradeSession) -> Result<(), String>,
    ) -> Result<(), String>;
}

/// Go `runStarterBootstrapLocked`.
pub fn run_starter_bootstrap_locked(
    s: &mut dyn UpgradeSession,
    bootstrap_file: &StarterBootstrapFileSpec,
) -> Result<(), String> {
    let stmts = prepare_bootstrap_stmts(s, &bootstrap_file.bootstrap_sql_blocks)?;
    run_bootstrap_txn(s, bootstrap_file, &stmts)
}

/// Go `resetPrivilegesLocked`.
pub fn reset_privileges_locked(
    s: &mut dyn UpgradeSession,
    bootstrap_file: &StarterBootstrapFileSpec,
) -> Result<(), String> {
    let stmts = prepare_bootstrap_stmts(s, &bootstrap_file.bootstrap_sql_blocks)?;
    reset_privilege_tables(s)?;
    run_bootstrap_txn(s, bootstrap_file, &stmts)
}

/// Go `runBootstrapTxn`: the bootstrap statements, the root check and the
/// version in one transaction, rolled back unless it commits.
fn run_bootstrap_txn(
    s: &mut dyn UpgradeSession,
    bootstrap_file: &StarterBootstrapFileSpec,
    bootstrap_stmts: &[(String, Stmt)],
) -> Result<(), String> {
    execute_internal(s, "BEGIN", &[])
        .map_err(|error| format!("begin starter bootstrap file: {}", error.error_string()))?;
    let result = (|| {
        execute_bootstrap_stmts(s, bootstrap_stmts)?;
        verify_root_user(s)?;
        update_starter_bootstrap_version(s, bootstrap_file.version)?;
        execute_internal(s, "COMMIT", &[])
            .map_err(|error| format!("commit starter bootstrap file: {}", error.error_string()))?;
        Ok(())
    })();
    if result.is_err() {
        if let Err(error) = execute_internal(s, "ROLLBACK", &[]) {
            tidb_logutil::bg_logger().warn(
                "rollback starter bootstrap file failed",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.error_string()))],
            );
        }
    }
    result
}

/// Go `resetPrivilegeTables`.
fn reset_privilege_tables(s: &mut dyn UpgradeSession) -> Result<(), String> {
    for table in PRIVILEGE_RESET_TABLES {
        loop {
            let affected_rows = delete_privilege_batch(s, table)
                .map_err(|error| format!("reset starter privilege table mysql.{table}: {error}"))?;
            if affected_rows < PRIVILEGE_RESET_BATCH_SIZE {
                break;
            }
        }
    }
    Ok(())
}

/// Go `deletePrivilegeBatch`.
fn delete_privilege_batch(s: &mut dyn UpgradeSession, table: &str) -> Result<u64, String> {
    execute_internal(s, "BEGIN", &[]).map_err(|error| error.error_string())?;
    let result = (|| {
        execute_internal(
            s,
            "DELETE FROM %n.%n LIMIT %?",
            &[
                SqlArg::String(b"mysql"),
                SqlArg::String(table.as_bytes()),
                SqlArg::Unsigned(PRIVILEGE_RESET_BATCH_SIZE),
            ],
        )
        .map_err(|error| error.error_string())?;
        let affected_rows = s.affected_rows().map_err(|error| error.error_string())?;
        execute_internal(s, "COMMIT", &[]).map_err(|error| error.error_string())?;
        Ok(affected_rows)
    })();
    if result.is_err() {
        if let Err(error) = execute_internal(s, "ROLLBACK", &[]) {
            tidb_logutil::bg_logger().warn(
                "rollback starter privilege reset batch failed",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.error_string()))],
            );
        }
    }
    result
}

/// Go `upgradeStarterBootstrap`: reconciles starter SQL independently of
/// TiDB's core bootstrap lifecycle.
pub fn upgrade_starter_bootstrap(store: &dyn StarterBootstrapStore) -> Result<(), String> {
    let Some(bootstrap_file) = load_starter_bootstrap_file()? else {
        let (_, pending) = read_privilege_reset_from_codec(store)?;
        if pending {
            return Err("starter bootstrap file is required for pending privilege reset".into());
        }
        return Ok(());
    };
    upgrade_starter_bootstrap_with_file(store, &bootstrap_file)
}

tidb_goruntime::goroutine_local! {
    /// The keyspace whose starter bootstrap this thread runs, on a
    /// multi-keyspace node (design §6.1): every keyspace runtime bootstraps
    /// its own store, so `<keyspace>` and `<keyspace>.root` are its store's
    /// keyspace, not the process's configured one.
    static STARTER_KEYSPACE: std::cell::RefCell<Option<String>> = const { std::cell::RefCell::new(None) };
}

/// Go `keyspace.GetKeyspaceNameBySettings()` as the starter bootstrap reads
/// it: the bootstrapping store's keyspace on a multi-keyspace node, else the
/// configured one.
fn starter_keyspace_name() -> String {
    STARTER_KEYSPACE
        .with(|name| name.borrow().clone())
        .unwrap_or_else(tidb_config::config_tree::config::get_global_keyspace_name)
}

/// Go `upgradeStarterBootstrapWithFile`.
pub fn upgrade_starter_bootstrap_with_file(
    store: &dyn StarterBootstrapStore,
    bootstrap_file: &StarterBootstrapFileSpec,
) -> Result<(), String> {
    struct Restore(Option<String>);
    impl Drop for Restore {
        fn drop(&mut self) {
            STARTER_KEYSPACE.with(|name| *name.borrow_mut() = self.0.take());
        }
    }
    let _restore = tidb_keyspace::is_multi_keyspace_mode()
        .then(|| store.codec_keyspace_meta())
        .flatten()
        .map(|meta| Restore(STARTER_KEYSPACE.with(|name| name.borrow_mut().replace(meta.name))));
    // Reset markers are written before TiDB starts, so the codec snapshot is
    // sufficient for the no-reset fast path.
    let (mut reset_state, mut privilege_reset_pending) = read_privilege_reset_from_codec(store)?;
    let mut completed_version = get_store_starter_bootstrap_version(store.upgrade_store())?;
    if !privilege_reset_pending && !need_starter_bootstrap_upgrade(completed_version, bootstrap_file) {
        return Ok(());
    }

    let start_time = Instant::now();
    let release = store
        .acquire_lock()
        .map_err(|error| format!("acquire starter bootstrap file upgrade lock: {error}"))?;
    let result = (|| {
        if privilege_reset_pending {
            (reset_state, privilege_reset_pending) = load_privilege_reset_from_pd(store)?;
        }
        completed_version = get_store_starter_bootstrap_version(store.upgrade_store())?;
        if !privilege_reset_pending && !need_starter_bootstrap_upgrade(completed_version, bootstrap_file) {
            return Ok(());
        }
        let mut run = |s: &mut dyn UpgradeSession| {
            upgrade_on_session(
                store,
                s,
                bootstrap_file,
                &reset_state,
                privilege_reset_pending,
                completed_version,
                start_time,
            )
        };
        // Starter bootstrap SQL may access regular schemas and needs a fully
        // initialized domain.
        store.with_domain_session(&mut run)
    })();
    release();
    result
}

/// `upgradeStarterBootstrapWithFile`'s work on the started domain's session.
fn upgrade_on_session(
    store: &dyn StarterBootstrapStore,
    s: &mut dyn UpgradeSession,
    bootstrap_file: &StarterBootstrapFileSpec,
    reset_state: &PrivilegeResetState,
    privilege_reset_pending: bool,
    completed_version: i64,
    start_time: Instant,
) -> Result<(), String> {
    let stored_version = get_starter_bootstrap_version(s)?;
    if privilege_reset_pending {
        let copied_version = completed_version.max(stored_version);
        if copied_version > bootstrap_file.version {
            return Err(format!(
                "starter bootstrap file version {} is older than copied version {copied_version}",
                bootstrap_file.version
            ));
        }
        reset_privileges_locked(s, bootstrap_file)?;
        finish_starter_bootstrap(store.upgrade_store(), bootstrap_file.version)?;
        mark_privilege_reset_complete(store, reset_state)
            .map_err(|error| format!("complete starter privilege reset: {error}"))?;
        tidb_logutil::bg_logger().info(
            "starter privilege reset finished",
            &[
                tidb_log::Field::new("keyspace", tidb_log::Value::Str(reset_state.keyspace_name.clone())),
                tidb_log::Field::new("version", tidb_log::Value::I64(bootstrap_file.version)),
                cost_field(start_time),
            ],
        );
        return Ok(());
    }
    if !need_starter_bootstrap_upgrade(stored_version, bootstrap_file) {
        // The SQL version can be ahead after a crash before the completion key is written.
        return finish_starter_bootstrap(store.upgrade_store(), stored_version);
    }
    if stored_version == 0 {
        run_starter_bootstrap_locked(s, bootstrap_file)?;
        finish_starter_bootstrap(store.upgrade_store(), bootstrap_file.version)?;
        tidb_logutil::bg_logger().info(
            "starter bootstrap file initialization finished",
            &[
                tidb_log::Field::new("version", tidb_log::Value::I64(bootstrap_file.version)),
                cost_field(start_time),
            ],
        );
        return Ok(());
    }
    upgrade_starter_bootstrap_from_version(s, bootstrap_file, stored_version)?;
    finish_starter_bootstrap(store.upgrade_store(), bootstrap_file.version)?;
    tidb_logutil::bg_logger().info(
        "starter bootstrap file upgrade finished",
        &[
            tidb_log::Field::new("version", tidb_log::Value::I64(bootstrap_file.version)),
            cost_field(start_time),
        ],
    );
    Ok(())
}

fn cost_field(start_time: Instant) -> tidb_log::Field {
    tidb_log::Field::new(
        "cost",
        tidb_log::Value::Duration(i64::try_from(start_time.elapsed().as_nanos()).unwrap_or(i64::MAX)),
    )
}

/// Go `strconv.ParseBool`.
fn parse_bool(value: &str) -> Option<bool> {
    match value {
        "1" | "t" | "T" | "TRUE" | "true" | "True" => Some(true),
        "0" | "f" | "F" | "FALSE" | "false" | "False" => Some(false),
        _ => None,
    }
}

/// Go `parsePrivilegeReset`.
pub fn parse_privilege_reset(
    keyspace_config: &HashMap<String, String>,
) -> Result<(PrivilegeResetState, bool), String> {
    let mut state = PrivilegeResetState::default();
    for key in [BRANCH_RESET_DONE_KEY, RESTORE_RESET_DONE_KEY] {
        let Some(value) = keyspace_config.get(key).filter(|value| !value.is_empty()) else {
            continue;
        };
        let Some(complete) = parse_bool(value) else {
            return Err(format!("invalid starter privilege reset marker {key}={value:?}"));
        };
        if complete {
            continue;
        }
        state.pending_markers.insert(key.to_owned(), value.clone());
    }
    let pending = !state.pending_markers.is_empty();
    Ok((state, pending))
}

/// Go `readPrivilegeResetFromCodec`.
fn read_privilege_reset_from_codec(
    store: &dyn StarterBootstrapStore,
) -> Result<(PrivilegeResetState, bool), String> {
    let Some(keyspace_meta) = store.codec_keyspace_meta() else {
        return Ok((PrivilegeResetState::default(), false));
    };
    let (mut state, pending) = parse_privilege_reset(&keyspace_meta.config)?;
    state.keyspace_name = keyspace_meta.name;
    Ok((state, pending))
}

/// Go `loadPrivilegeResetFromPD`.
pub fn load_privilege_reset_from_pd(
    store: &dyn StarterBootstrapStore,
) -> Result<(PrivilegeResetState, bool), String> {
    let Some(keyspace_meta) = store.codec_keyspace_meta() else {
        return Ok((PrivilegeResetState::default(), false));
    };
    let latest_meta = match store.load_keyspace(&keyspace_meta.name) {
        Ok(latest_meta) => latest_meta,
        Err(PdKeyspaceLoadError::NoPdClient) => {
            return Err("PD client is required to refresh starter privilege reset metadata".into())
        }
        Err(PdKeyspaceLoadError::Load(error)) => {
            return Err(format!("refresh starter privilege reset metadata: {error}"))
        }
    };
    let Some(latest_meta) = latest_meta else {
        return Err("refresh starter privilege reset metadata returned no keyspace".into());
    };
    let (mut state, pending) = parse_privilege_reset(&latest_meta.config)?;
    state.keyspace_name = latest_meta.name;
    Ok((state, pending))
}

/// Go `markPrivilegeResetComplete`: each pending marker becomes `True`,
/// conditioned on PD still holding the value observed.
fn mark_privilege_reset_complete(
    store: &dyn StarterBootstrapStore,
    state: &PrivilegeResetState,
) -> Result<(), String> {
    let mut params = tikv_client::pd_http::UpdateKeyspaceConfigParams::default();
    for (key, value) in &state.pending_markers {
        params.config.insert(key.clone(), Some("True".to_owned()));
        params.preconditions.insert(key.clone(), Some(value.clone()));
    }
    store.set_keyspace_config(&state.keyspace_name, &params)
}

/// Go `getStoreStarterBootstrapVersion`.
pub fn get_store_starter_bootstrap_version(store: &dyn UpgradeStore) -> Result<i64, String> {
    store
        .get_starter_bootstrap_version()
        .map_err(|error| format!("get starter bootstrap version from store: {error}"))
}

/// Go `finishStarterBootstrap`.
pub fn finish_starter_bootstrap(store: &dyn UpgradeStore, version: i64) -> Result<(), String> {
    store
        .finish_starter_bootstrap(version)
        .map_err(|error| format!("finish starter bootstrap in store: {error}"))
}

/// Go `loadStarterBootstrapFile`.
pub fn load_starter_bootstrap_file() -> Result<Option<StarterBootstrapFileSpec>, String> {
    if !tidb_config_deploymode::is_starter() {
        return Ok(None);
    }
    let bootstrap_file_path =
        tidb_config::config_tree::config::get_global_config().starter_params.bootstrap_file.clone();
    if bootstrap_file_path.is_empty() {
        return Ok(None);
    }
    let data = std::fs::read(&bootstrap_file_path)
        .map_err(|error| format!("read starter bootstrap file {bootstrap_file_path}: {error}"))?;
    let bootstrap_file = parse_starter_bootstrap_file(&data)
        .map_err(|error| format!("parse starter bootstrap file {bootstrap_file_path}: {error}"))?;
    tidb_logutil::bg_logger().info(
        "loaded starter bootstrap file",
        &[
            tidb_log::Field::new("file", tidb_log::Value::Str(bootstrap_file_path)),
            tidb_log::Field::new("version", tidb_log::Value::I64(bootstrap_file.version)),
            tidb_log::Field::new(
                "bootstrapBlocks",
                tidb_log::Value::I64(bootstrap_file.bootstrap_sql_blocks.len() as i64),
            ),
            tidb_log::Field::new("upgradeEntries", tidb_log::Value::I64(bootstrap_file.upgrades.len() as i64)),
        ],
    );
    Ok(Some(bootstrap_file))
}

/// Go `encoding/json`'s wording of a `DisallowUnknownFields` refusal.
fn json_error(error: &serde_json::Error) -> String {
    let message = error.to_string();
    if let Some(rest) = message.strip_prefix("unknown field `") {
        if let Some((field, _)) = rest.split_once('`') {
            return format!("json: unknown field \"{field}\"");
        }
    }
    message
}

/// Go `parseStarterBootstrapFile`: exactly one JSON object with no unknown
/// fields, validated.
pub fn parse_starter_bootstrap_file(data: &[u8]) -> Result<StarterBootstrapFileSpec, String> {
    use serde::Deserialize as _;
    let mut decoder = serde_json::Deserializer::from_slice(data);
    let mut bootstrap_file =
        StarterBootstrapFileSpec::deserialize(&mut decoder).map_err(|error| json_error(&error))?;
    match serde_json::Value::deserialize(&mut decoder) {
        Ok(_) => return Err("bootstrap file must contain a single JSON object".into()),
        Err(error) if error.is_eof() => {}
        Err(error) => return Err(json_error(&error)),
    }
    bootstrap_file.validate()?;
    Ok(bootstrap_file)
}

impl StarterBootstrapFileSpec {
    /// Go `validate`: also orders the upgrades by version.
    fn validate(&mut self) -> Result<(), String> {
        if self.version <= 0 {
            return Err("bootstrap file version must be greater than 0".into());
        }
        validate_starter_bootstrap_sql_blocks("bootstrap", &self.bootstrap_sql_blocks)?;
        let mut seen_upgrade_versions = std::collections::HashSet::with_capacity(self.upgrades.len());
        for (i, upgrade) in self.upgrades.iter().enumerate() {
            if upgrade.version <= 0 {
                return Err(format!("upgrades[{i}].version must be greater than 0"));
            }
            if upgrade.version > self.version {
                return Err(format!(
                    "upgrades[{i}].version {} is greater than bootstrap file version {}",
                    upgrade.version, self.version
                ));
            }
            if !seen_upgrade_versions.insert(upgrade.version) {
                return Err(format!("duplicated upgrade version {}", upgrade.version));
            }
            validate_starter_bootstrap_sql_blocks(&format!("upgrades[{i}].sql"), &upgrade.sql_blocks)?;
        }
        self.upgrades.sort_by_key(|upgrade| upgrade.version);
        Ok(())
    }

    /// Go `pendingUpgrades`: the upgrades after `stored_version`.
    fn pending_upgrades(&self, stored_version: i64) -> &[StarterBootstrapUpgradeSpec] {
        let idx = self.upgrades.partition_point(|upgrade| upgrade.version <= stored_version);
        &self.upgrades[idx..]
    }
}

/// Go `starterBootstrapPlaceholderRe.FindAllString(block, -1)`:
/// `<[A-Za-z0-9_-]+>`, leftmost and non-overlapping.
fn starter_bootstrap_placeholders(block: &str) -> Vec<&str> {
    let bytes = block.as_bytes();
    let mut found = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'<' {
            let mut j = i + 1;
            while j < bytes.len() && (bytes[j].is_ascii_alphanumeric() || bytes[j] == b'_' || bytes[j] == b'-') {
                j += 1;
            }
            if j > i + 1 && j < bytes.len() && bytes[j] == b'>' {
                found.push(&block[i..=j]);
                i = j + 1;
                continue;
            }
        }
        i += 1;
    }
    found
}

/// Go `validateStarterBootstrapSQLBlocks`.
fn validate_starter_bootstrap_sql_blocks(field: &str, blocks: &[String]) -> Result<(), String> {
    for (i, block) in blocks.iter().enumerate() {
        if block.trim().is_empty() {
            return Err(format!("{field}[{i}] must not be empty"));
        }
        for placeholder in starter_bootstrap_placeholders(block) {
            if placeholder != STARTER_BOOTSTRAP_KEYSPACE_PLACEHOLDER {
                return Err(format!("{field}[{i}] uses unsupported placeholder {placeholder:?}"));
            }
        }
    }
    Ok(())
}

/// Go `needStarterBootstrapUpgrade`.
fn need_starter_bootstrap_upgrade(stored_version: i64, bootstrap_file: &StarterBootstrapFileSpec) -> bool {
    if stored_version > bootstrap_file.version {
        tidb_logutil::bg_logger().warn(
            "starter bootstrap file is older than cluster state",
            &[
                tidb_log::Field::new("storedVersion", tidb_log::Value::I64(stored_version)),
                tidb_log::Field::new("bootstrapFileVersion", tidb_log::Value::I64(bootstrap_file.version)),
            ],
        );
        return false;
    }
    stored_version < bootstrap_file.version
}

/// Go `upgradeStarterBootstrapFromVersion`: upgrade SQL is committed
/// statement by statement and must be idempotent for startup retries.
pub fn upgrade_starter_bootstrap_from_version(
    s: &mut dyn UpgradeSession,
    bootstrap_file: &StarterBootstrapFileSpec,
    stored_version: i64,
) -> Result<(), String> {
    if !need_starter_bootstrap_upgrade(stored_version, bootstrap_file) {
        return Ok(());
    }
    for upgrade in bootstrap_file.pending_upgrades(stored_version) {
        tidb_logutil::bg_logger().info(
            "running starter bootstrap file upgrade",
            &[
                tidb_log::Field::new("storedVersion", tidb_log::Value::I64(stored_version)),
                tidb_log::Field::new("upgradeVersion", tidb_log::Value::I64(upgrade.version)),
                tidb_log::Field::new("targetVersion", tidb_log::Value::I64(bootstrap_file.version)),
            ],
        );
        execute_starter_bootstrap_sql_blocks(s, &upgrade.sql_blocks).map_err(|error| {
            format!("upgrade starter bootstrap file to version {}: {error}", upgrade.version)
        })?;
    }
    update_starter_bootstrap_version(s, bootstrap_file.version)
}

/// Go `getStarterBootstrapVersion`.
pub fn get_starter_bootstrap_version(s: &mut dyn UpgradeSession) -> Result<i64, String> {
    let Some(s_val) = get_tidb_var(s, STARTER_BOOTSTRAP_VERSION_VAR).map_err(|error| error.error_string())? else {
        return Ok(0);
    };
    s_val
        .parse::<i64>()
        .map_err(|error| format!("invalid starter bootstrap version {s_val:?}: {error}"))
}

/// Go `updateStarterBootstrapVersion`.
pub fn update_starter_bootstrap_version(s: &mut dyn UpgradeSession, version: i64) -> Result<(), String> {
    execute_internal(
        s,
        "INSERT HIGH_PRIORITY INTO %n.%n VALUES (%?, %?, %?) ON DUPLICATE KEY UPDATE VARIABLE_VALUE=%?",
        &[
            SqlArg::String(b"mysql"),
            SqlArg::String(b"tidb"),
            SqlArg::String(STARTER_BOOTSTRAP_VERSION_VAR.as_bytes()),
            SqlArg::Signed(version),
            SqlArg::String(STARTER_BOOTSTRAP_VERSION_COMMENT.as_bytes()),
            SqlArg::Signed(version),
        ],
    )
    .map_err(|error| error.error_string())?;
    Ok(())
}

/// Go's `sessionVars.InRestrictedSQL = true` for the duration of `f`.
fn in_restricted_sql<T>(
    s: &mut dyn UpgradeSession,
    f: impl FnOnce(&mut dyn UpgradeSession) -> Result<T, String>,
) -> Result<T, String> {
    let original = s.set_in_restricted_sql(true).map_err(|error| error.error_string())?;
    let result = f(s);
    s.set_in_restricted_sql(original).map_err(|error| error.error_string())?;
    result
}

/// Go `s.Parse` of one rendered block, which must hold exactly one statement.
fn parse_block(s: &mut dyn UpgradeSession, block_idx: usize, rendered: &str) -> Result<Stmt, String> {
    let mut stmts = s
        .parse(rendered)
        .map_err(|error| format!("parse SQL block {block_idx}: {}", error.error_string()))?;
    if stmts.len() != 1 {
        return Err(format!("SQL block {block_idx} must contain exactly one statement"));
    }
    Ok(stmts.pop().expect("one statement"))
}

/// Go `executeStarterBootstrapSQLBlocks`: each block parsed under the
/// session's current sql_mode, then executed.
pub fn execute_starter_bootstrap_sql_blocks(s: &mut dyn UpgradeSession, blocks: &[String]) -> Result<(), String> {
    in_restricted_sql(s, |s| {
        for (block_idx, block) in blocks.iter().enumerate() {
            let rendered = render_starter_bootstrap_sql(block);
            parse_block(s, block_idx, &rendered)?;
            // Go `ExecuteStmt` of the parsed node: the session runs the same
            // text under the same sql_mode.
            s.execute_internal(&rendered)
                .map_err(|error| format!("execute SQL block {block_idx}: {}", error.error_string()))?;
        }
        Ok(())
    })
}

/// Go `prepareBootstrapStmts`.
fn prepare_bootstrap_stmts(s: &mut dyn UpgradeSession, blocks: &[String]) -> Result<Vec<(String, Stmt)>, String> {
    if blocks.is_empty() {
        return Err("starter bootstrap file must contain bootstrap SQL".into());
    }
    let stmts = parse_bootstrap_blocks(s, blocks)?;
    validate_bootstrap_stmts(&stmts)?;
    Ok(stmts)
}

/// Go `parseBootstrapBlocks`: every block's one statement, beside its
/// rendered text.
fn parse_bootstrap_blocks(s: &mut dyn UpgradeSession, blocks: &[String]) -> Result<Vec<(String, Stmt)>, String> {
    in_restricted_sql(s, |s| {
        let mut stmts = Vec::with_capacity(blocks.len());
        for (block_idx, block) in blocks.iter().enumerate() {
            let rendered = render_starter_bootstrap_sql(block);
            let stmt = parse_block(s, block_idx, &rendered)?;
            stmts.push((rendered, stmt));
        }
        Ok(stmts)
    })
}

/// Go `validateBootstrapStmts`: `*ast.InsertStmt` (REPLACE included),
/// `*ast.UpdateStmt` or `*ast.DeleteStmt`.
fn validate_bootstrap_stmts(stmts: &[(String, Stmt)]) -> Result<(), String> {
    for (i, (_, stmt)) in stmts.iter().enumerate() {
        match stmt {
            Stmt::Dml(dml)
                if matches!(
                    dml.as_ref(),
                    tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
                ) => {}
            _ => return Err(format!("bootstrap SQL block {i} must be INSERT, REPLACE, UPDATE, or DELETE")),
        }
    }
    Ok(())
}

/// Go `executeBootstrapStmts`.
fn execute_bootstrap_stmts(s: &mut dyn UpgradeSession, stmts: &[(String, Stmt)]) -> Result<(), String> {
    in_restricted_sql(s, |s| {
        for (i, (rendered, _)) in stmts.iter().enumerate() {
            s.execute_internal(rendered)
                .map_err(|error| format!("execute SQL block {i}: {}", error.error_string()))?;
        }
        Ok(())
    })
}

/// Go `verifyRootUser`: the bootstrap SQL must create `<keyspace>.root@%`.
fn verify_root_user(s: &mut dyn UpgradeSession) -> Result<(), String> {
    let root_user = format!("{}.root", starter_keyspace_name());
    let rows = execute_internal(
        s,
        "SELECT 1 FROM mysql.user WHERE Host = '%' AND User = %? LIMIT 1",
        &[SqlArg::String(root_user.as_bytes())],
    )
    .map_err(|error| format!("verify starter root user: {}", error.error_string()))?;
    if rows.is_empty() {
        return Err(format!("starter bootstrap file must create '{root_user}'@'%'"));
    }
    Ok(())
}

/// Go `renderStarterBootstrapSQL`: the keyspace name, escaped for a string
/// literal, in place of every `<keyspace>`.
pub fn render_starter_bootstrap_sql(sql: &str) -> String {
    let keyspace_name = starter_keyspace_name();
    let escaped = String::from_utf8(tidb_sqlescape::escape_string(keyspace_name.as_bytes()))
        .expect("escaping keeps UTF-8");
    sql.replace(STARTER_BOOTSTRAP_KEYSPACE_PLACEHOLDER, &escaped)
}

#[cfg(test)]
#[path = "starter_bootstrap_file_test.rs"]
mod tests;
