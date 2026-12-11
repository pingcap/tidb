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

//! Go `pkg/session/starter_bootstrap_file_test.go`'s session and store cases
//! (Go runs them on the classic mock store), on a bootstrapped unistore
//! cluster.

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;

use super::*;
use crate::bootstrap::{
    execute_internal, get_tidb_var, TxnUpgradeStore, UpgradeSession, UpgradeStore,
};
use crate::starter_bootstrap_file::*;
use tidb_config::config_tree::config::{get_global_config, store_global_config, update_global};
use tidb_sqlescape::SqlArg;

/// Go's `t.Cleanup(func() { config.StoreGlobalConfig(originConfig) })` after
/// `conf.KeyspaceName = name`.
struct KeyspaceName(Arc<tidb_config::config_tree::config::Config>);
impl KeyspaceName {
    fn set(name: &str) -> Self {
        let restore = Self(get_global_config());
        let name = name.to_owned();
        update_global(|conf| conf.keyspace_name = name);
        restore
    }
}
impl Drop for KeyspaceName {
    fn drop(&mut self) {
        store_global_config(self.0.clone());
    }
}

fn store(stack: &UnistoreClusterStack) -> TxnUpgradeStore<'_, tidb_unistore::mock::StorePdClient> {
    TxnUpgradeStore::new(&stack.opener, Duration::from_secs(10))
}

/// Go `CreateSessionAndSetID(t, store)`: `f` on a new internal session.
fn with_session(stack: &UnistoreClusterStack, mut f: impl FnMut(&mut dyn UpgradeSession)) {
    let store = store(stack);
    crate::domain::cluster_session_node::with_starter_session(
        &stack.factory,
        &store,
        &tidb_ddl_serverstate::MemSyncer::new(),
        &mut |s| {
            f(s);
            Ok(())
        },
    )
    .unwrap();
}

fn must_exec(s: &mut dyn UpgradeSession, sql: &str, args: &[SqlArg<'_>]) {
    execute_internal(s, sql, args)
        .unwrap_or_else(|error| panic!("{sql}: {}", error.error_string()));
}

/// Go `mustGetTiDBVarForStarterFile`.
fn tidb_var(s: &mut dyn UpgradeSession, name: &str) -> Option<String> {
    get_tidb_var(s, name).unwrap()
}

/// Go `mustCountStarterPrivilegeRows`.
fn count(s: &mut dyn UpgradeSession, sql: &str, args: &[SqlArg<'_>]) -> i64 {
    let rows = execute_internal(s, sql, args).unwrap();
    rows[0][0].get_int64()
}

fn parse(text: &str) -> StarterBootstrapFileSpec {
    parse_starter_bootstrap_file(text.as_bytes()).unwrap()
}

/// Go `TestStarterBootstrapFileBootstrapBlocks`.
#[test]
fn test_starter_bootstrap_file_bootstrap_blocks() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("test_keyspace");
    let (stack, _users) = cop_backed_stack();
    with_session(&stack, |se| {
        execute_starter_bootstrap_sql_blocks(
            se,
            &["INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_bootstrap_test', '<keyspace>.boot', 'test')".into()],
        )
        .unwrap();
        let error =
            execute_starter_bootstrap_sql_blocks(se, &["SELECT 1; SELECT 2".into()]).unwrap_err();
        assert!(
            error.contains("SQL block 0 must contain exactly one statement"),
            "{error}"
        );
        update_starter_bootstrap_version(se, 2).unwrap();
        must_exec(se, "COMMIT", &[]);
        assert_eq!(
            tidb_var(se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
            Some("2")
        );
        assert_eq!(
            tidb_var(se, "starter_file_bootstrap_test").as_deref(),
            Some("test_keyspace.boot")
        );
    });
}

/// Go `TestStarterBootstrapFileInitialBootstrap`.
#[test]
fn test_starter_bootstrap_file_initial_bootstrap() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("test_keyspace");
    let (stack, _users) = cop_backed_stack();
    with_session(&stack, |se| {
        let missing_root_file = parse(
            r#"{"version": 3, "bootstrap": [
                "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_initial_missing_root', '<keyspace>.boot', 'test')"
            ]}"#,
        );
        let error = run_starter_bootstrap_locked(se, &missing_root_file).unwrap_err();
        assert!(
            error.contains("must create 'test_keyspace.root'@'%'"),
            "{error}"
        );
        assert_eq!(tidb_var(se, "starter_file_initial_missing_root"), None);

        let bootstrap_file = parse(
            r#"{"version": 3, "bootstrap": [
                "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_initial_bootstrap', '<keyspace>.boot', 'test')",
                "INSERT INTO mysql.user (Host, User, authentication_string, plugin) VALUES ('%', '<keyspace>.root', '', 'mysql_native_password')"
            ], "upgrades": [{"version": 3, "sql": [
                "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_initial_upgrade', '<keyspace>.upgrade', 'test')"
            ]}]}"#,
        );
        run_starter_bootstrap_locked(se, &bootstrap_file).unwrap();
        assert_eq!(
            tidb_var(se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
            Some("3")
        );
        assert_eq!(
            tidb_var(se, "starter_file_initial_bootstrap").as_deref(),
            Some("test_keyspace.boot")
        );
        assert_eq!(
            count(
                se,
                "SELECT COUNT(*) FROM mysql.user WHERE Host = '%' AND User = %?",
                &[SqlArg::String(b"test_keyspace.root")]
            ),
            1
        );
        assert_eq!(tidb_var(se, "starter_file_initial_upgrade"), None);
    });
}

/// Go `TestStarterBootstrapFileUpgrade`.
#[test]
fn test_starter_bootstrap_file_upgrade() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("test_keyspace");
    let (stack, _users) = cop_backed_stack();
    with_session(&stack, |se| {
        update_starter_bootstrap_version(se, 1).unwrap();
        must_exec(se, "COMMIT", &[]);
        let bootstrap_file = parse(
            r#"{"version": 3, "upgrades": [
                {"version": 2, "sql": [
                    "SET SESSION sql_mode = 'ANSI_QUOTES'",
                    "CREATE TABLE test.\"starter_file_ansi_quotes\" (\"id\" INT)",
                    "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_upgrade_v2', '<keyspace>.v2', 'test')"
                ]},
                {"version": 3, "sql": [
                    "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_upgrade_v3', '<keyspace>.v3', 'test')"
                ]}
            ]}"#,
        );
        let stored_version = get_starter_bootstrap_version(se).unwrap();
        upgrade_starter_bootstrap_from_version(se, &bootstrap_file, stored_version).unwrap();
        assert_eq!(
            tidb_var(se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
            Some("3")
        );
        assert_eq!(
            tidb_var(se, "starter_file_upgrade_v2").as_deref(),
            Some("test_keyspace.v2")
        );
        assert_eq!(
            tidb_var(se, "starter_file_upgrade_v3").as_deref(),
            Some("test_keyspace.v3")
        );
        assert_eq!(
            count(
                se,
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = 'test' AND table_name = 'starter_file_ansi_quotes'",
                &[]
            ),
            1
        );
    });
}

/// Go `TestStarterBootstrapFileUpgradePartialFailure`.
#[test]
fn test_starter_bootstrap_file_upgrade_partial_failure() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    with_session(&stack, |se| {
        update_starter_bootstrap_version(se, 1).unwrap();
        must_exec(se, "COMMIT", &[]);
        let bootstrap_file = parse(
            r#"{"version": 2, "upgrades": [{"version": 2, "sql": [
                "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_upgrade_partial_failure', 'first', 'test')",
                "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_upgrade_partial_failure', 'second', 'test')"
            ]}]}"#,
        );
        assert!(upgrade_starter_bootstrap_from_version(se, &bootstrap_file, 1).is_err());
    });
    with_session(&stack, |check_se| {
        assert_eq!(
            tidb_var(check_se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
            Some("1")
        );
        assert_eq!(
            tidb_var(check_se, "starter_file_upgrade_partial_failure").as_deref(),
            Some("first")
        );
    });
}

/// Go `TestStarterBootstrapFileUpgradeSkipsOlderFile`.
#[test]
fn test_starter_bootstrap_file_upgrade_skips_older_file() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let (stack, _users) = cop_backed_stack();
    with_session(&stack, |se| {
        update_starter_bootstrap_version(se, 5).unwrap();
        must_exec(se, "COMMIT", &[]);
        let bootstrap_file = parse(r#"{"version": 3}"#);
        upgrade_starter_bootstrap_from_version(se, &bootstrap_file, 5).unwrap();
        assert_eq!(
            tidb_var(se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
            Some("5")
        );
    });
}

/// Go's `starterResetStorage`: the unistore cluster with the keyspace
/// metadata its codec and PD report, and a PD HTTP client that checks
/// preconditions and fails the first `remaining_failures` updates.
struct FakeStarterStore<'a> {
    stack: &'a UnistoreClusterStack,
    upgrade_store: TxnUpgradeStore<'a, tidb_unistore::mock::StorePdClient>,
    /// Whether the store has a keyspace at all.
    has_keyspace: bool,
    /// Go `codec.keyspaceMeta` when it is not PD's own object.
    codec_meta: Mutex<Option<KeyspaceMetaView>>,
    pd_meta: Mutex<KeyspaceMetaView>,
    has_pd_client: bool,
    remaining_failures: AtomicUsize,
    load_calls: AtomicUsize,
    update_calls: AtomicUsize,
    domain_sessions: AtomicUsize,
}

impl<'a> FakeStarterStore<'a> {
    fn new(stack: &'a UnistoreClusterStack, meta: Option<KeyspaceMetaView>) -> Self {
        Self {
            stack,
            upgrade_store: store(stack),
            has_keyspace: meta.is_some(),
            codec_meta: Mutex::new(None),
            pd_meta: Mutex::new(meta.unwrap_or_default()),
            has_pd_client: true,
            remaining_failures: AtomicUsize::new(0),
            load_calls: AtomicUsize::new(0),
            update_calls: AtomicUsize::new(0),
            domain_sessions: AtomicUsize::new(0),
        }
    }
}

impl StarterBootstrapStore for FakeStarterStore<'_> {
    fn upgrade_store(&self) -> &dyn UpgradeStore {
        &self.upgrade_store
    }

    fn codec_keyspace_meta(&self) -> Option<KeyspaceMetaView> {
        if !self.has_keyspace {
            return None;
        }
        // Go's codec and PD client share one `keyspaceMeta` unless the test
        // swaps the codec's.
        let codec = self.codec_meta.lock().unwrap().clone();
        codec.or_else(|| Some(self.pd_meta.lock().unwrap().clone()))
    }

    fn load_keyspace(&self, name: &str) -> Result<Option<KeyspaceMetaView>, PdKeyspaceLoadError> {
        if !self.has_pd_client {
            return Err(PdKeyspaceLoadError::NoPdClient);
        }
        self.load_calls.fetch_add(1, Ordering::SeqCst);
        let meta = self.pd_meta.lock().unwrap();
        if name != meta.name {
            return Err(PdKeyspaceLoadError::Load(format!(
                "unexpected keyspace {name:?}"
            )));
        }
        Ok(Some(meta.clone()))
    }

    fn set_keyspace_config(
        &self,
        keyspace_name: &str,
        params: &tikv_client::pd_http::UpdateKeyspaceConfigParams,
    ) -> Result<(), String> {
        self.update_calls.fetch_add(1, Ordering::SeqCst);
        let mut meta = self.pd_meta.lock().unwrap();
        if keyspace_name != meta.name {
            return Err(format!("unexpected keyspace {keyspace_name:?}"));
        }
        for (key, expected) in &params.preconditions {
            let actual = meta.config.get(key);
            if actual != expected.as_ref() {
                return Err(format!("keyspace config precondition failed for {key}"));
            }
        }
        if self.remaining_failures.load(Ordering::SeqCst) > 0 {
            self.remaining_failures.fetch_sub(1, Ordering::SeqCst);
            return Err("transient keyspace config update".into());
        }
        for (key, value) in &params.config {
            match value {
                Some(value) => meta.config.insert(key.clone(), value.clone()),
                None => meta.config.remove(key),
            };
        }
        Ok(())
    }

    fn acquire_lock(&self) -> Result<Box<dyn FnOnce() + Send>, String> {
        Ok(Box::new(|| {}))
    }

    fn with_domain_session(
        &self,
        f: &mut dyn FnMut(&mut dyn UpgradeSession) -> Result<(), String>,
    ) -> Result<(), String> {
        self.domain_sessions.fetch_add(1, Ordering::SeqCst);
        crate::domain::cluster_session_node::with_starter_session(
            &self.stack.factory,
            &self.upgrade_store,
            &tidb_ddl_serverstate::MemSyncer::new(),
            f,
        )
    }
}

/// Go `TestStarterBootstrapStoreVersionGate`: the store's completion key
/// skips a finished file without starting a domain; a lost completion key is
/// restored from the SQL version.
#[test]
fn test_starter_bootstrap_store_version_gate() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("test_keyspace");
    let (stack, _users) = cop_backed_stack();
    let store = FakeStarterStore::new(&stack, None);
    let bootstrap_file = parse(
        r#"{"version": 3, "bootstrap": [
            "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('starter_file_store_version', 'initialized', 'test')",
            "INSERT INTO mysql.user (Host, User, authentication_string, plugin) VALUES ('%', '<keyspace>.root', '', 'mysql_native_password')"
        ]}"#,
    );
    upgrade_starter_bootstrap_with_file(&store, &bootstrap_file).unwrap();
    assert_eq!(
        get_store_starter_bootstrap_version(&store.upgrade_store).unwrap(),
        3
    );
    with_session(&stack, |se| {
        assert_eq!(
            tidb_var(se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
            Some("3")
        );
        assert_eq!(
            tidb_var(se, "starter_file_store_version").as_deref(),
            Some("initialized")
        );
    });
    assert_eq!(store.domain_sessions.load(Ordering::SeqCst), 1);

    let mut current_bootstrap_file = bootstrap_file.clone();
    current_bootstrap_file.bootstrap_sql_blocks =
        vec!["CREATE TABLE mysql.starter_file_noop (id INT)".into()];
    upgrade_starter_bootstrap_with_file(&store, &current_bootstrap_file).unwrap();
    assert_eq!(
        store.domain_sessions.load(Ordering::SeqCst),
        1,
        "a finished file starts no domain"
    );

    finish_starter_bootstrap(&store.upgrade_store, 0).unwrap();
    upgrade_starter_bootstrap_with_file(&store, &bootstrap_file).unwrap();
    assert_eq!(
        get_store_starter_bootstrap_version(&store.upgrade_store).unwrap(),
        3
    );
    assert_eq!(store.domain_sessions.load(Ordering::SeqCst), 2);
}

/// Go `seedStarterPrivilegeRows`.
fn seed_starter_privilege_rows(se: &mut dyn UpgradeSession, user: &str) {
    let user = SqlArg::String(user.as_bytes());
    for sql in [
        "INSERT INTO mysql.columns_priv (Host, DB, User, Table_name, Column_name, Column_priv) VALUES ('%', 'test', %?, 't', 'c', 'Select')",
        "INSERT INTO mysql.db (Host, DB, User) VALUES ('%', 'test', %?)",
        "INSERT INTO mysql.default_roles (Host, User, DEFAULT_ROLE_HOST, DEFAULT_ROLE_USER) VALUES ('%', %?, '%', 'source_role')",
        "INSERT INTO mysql.global_grants (User, Host, Priv) VALUES (%?, '%', 'BACKUP_ADMIN')",
        "INSERT INTO mysql.global_priv (Host, User, Priv) VALUES ('%', %?, '{}')",
        "INSERT INTO mysql.password_history (Host, User, Password) VALUES ('%', %?, 'hash')",
        "INSERT INTO mysql.role_edges (FROM_HOST, FROM_USER, TO_HOST, TO_USER) VALUES ('%', 'source_role', '%', %?)",
        "INSERT INTO mysql.user (Host, User) VALUES ('%', %?)",
        "INSERT INTO mysql.tables_priv (Host, DB, User, Table_name, Table_priv) VALUES ('%', 'test', %?, 't', 'Select')",
    ] {
        must_exec(se, sql, &[user.clone()]);
    }
}

/// Go `requireStarterPrivilegeRows`.
fn require_starter_privilege_rows(se: &mut dyn UpgradeSession, user: &str, expected: i64) {
    for table in [
        "columns_priv",
        "db",
        "default_roles",
        "global_grants",
        "global_priv",
        "role_edges",
        "tables_priv",
        "user",
    ] {
        let user_column = if table == "role_edges" {
            "TO_USER"
        } else {
            "User"
        };
        let sql = format!("SELECT COUNT(*) FROM mysql.{table} WHERE {user_column} = %?");
        assert_eq!(
            count(se, &sql, &[SqlArg::String(user.as_bytes())]),
            expected,
            "{table}"
        );
    }
}

/// Go `requireStarterRootUser`.
fn require_starter_root_user(se: &mut dyn UpgradeSession) {
    assert_eq!(
        count(
            se,
            "SELECT COUNT(*) FROM mysql.user WHERE Host = '%' AND User = %? AND authentication_string = ''",
            &[SqlArg::String(b"restored_keyspace.root")]
        ),
        1
    );
    assert_eq!(
        tidb_var(se, STARTER_BOOTSTRAP_VERSION_VAR).as_deref(),
        Some("3")
    );
}

/// Go `validStarterPrivilegeBootstrapFile`.
fn valid_starter_privilege_bootstrap_file() -> StarterBootstrapFileSpec {
    parse(
        r#"{"version": 3, "bootstrap": [
            "INSERT INTO mysql.user (Host, User, authentication_string, plugin) VALUES ('%', '<keyspace>.root', '', 'mysql_native_password')"
        ]}"#,
    )
}

/// Go `TestStarterPrivilegeResetWorkflow`.
#[test]
fn test_starter_privilege_reset_workflow() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("restored_keyspace");
    let (stack, _users) = cop_backed_stack();
    let keyspace_meta = KeyspaceMetaView {
        name: "restored_keyspace".into(),
        config: HashMap::from([
            (BRANCH_RESET_DONE_KEY.to_owned(), "False".to_owned()),
            (RESTORE_RESET_DONE_KEY.to_owned(), "False".to_owned()),
        ]),
    };
    let mut store = FakeStarterStore::new(&stack, Some(keyspace_meta.clone()));
    store.remaining_failures.store(1, Ordering::SeqCst);
    store.has_pd_client = false;
    let error = load_privilege_reset_from_pd(&store).unwrap_err();
    assert!(error.contains("PD client is required"), "{error}");
    store.has_pd_client = true;

    with_session(&stack, |se| {
        seed_starter_privilege_rows(se, "source_keyspace.user");
        update_starter_bootstrap_version(se, 2).unwrap();
        must_exec(se, "COMMIT", &[]);
    });
    finish_starter_bootstrap(&store.upgrade_store, 2).unwrap();

    let bootstrap_file = valid_starter_privilege_bootstrap_file();
    let error = upgrade_starter_bootstrap_with_file(&store, &bootstrap_file).unwrap_err();
    assert!(
        error.contains("transient keyspace config update"),
        "{error}"
    );
    assert_eq!(store.update_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        get_store_starter_bootstrap_version(&store.upgrade_store).unwrap(),
        3
    );
    assert_eq!(
        store.pd_meta.lock().unwrap().config[BRANCH_RESET_DONE_KEY],
        "False"
    );
    assert_eq!(
        store.pd_meta.lock().unwrap().config[RESTORE_RESET_DONE_KEY],
        "False"
    );
    with_session(&stack, |se| {
        require_starter_privilege_rows(se, "source_keyspace.user", 0);
        require_starter_root_user(se);
    });

    upgrade_starter_bootstrap_with_file(&store, &bootstrap_file).unwrap();
    assert_eq!(store.update_calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        store.pd_meta.lock().unwrap().config[BRANCH_RESET_DONE_KEY],
        "True"
    );
    assert_eq!(
        store.pd_meta.lock().unwrap().config[RESTORE_RESET_DONE_KEY],
        "True"
    );
    upgrade_starter_bootstrap_with_file(&store, &bootstrap_file).unwrap();
    assert_eq!(store.update_calls.load(Ordering::SeqCst), 2);

    // A stale codec snapshot still says pending; PD says done.
    *store.codec_meta.lock().unwrap() = Some(KeyspaceMetaView {
        name: keyspace_meta.name.clone(),
        config: HashMap::from([(RESTORE_RESET_DONE_KEY.to_owned(), "False".to_owned())]),
    });
    upgrade_starter_bootstrap_with_file(&store, &bootstrap_file).unwrap();
    assert_eq!(store.load_calls.load(Ordering::SeqCst), 3);
    assert_eq!(store.update_calls.load(Ordering::SeqCst), 2);
    *store.codec_meta.lock().unwrap() = None;

    with_session(&stack, |se| {
        require_starter_privilege_rows(se, "source_keyspace.user", 0);
        require_starter_root_user(se);
    });

    store
        .pd_meta
        .lock()
        .unwrap()
        .config
        .insert(RESTORE_RESET_DONE_KEY.to_owned(), "invalid".to_owned());
    with_session(&stack, |se| {
        seed_starter_privilege_rows(se, "invalid_marker.user")
    });
    let error =
        upgrade_starter_bootstrap_with_file(&store, &valid_starter_privilege_bootstrap_file())
            .unwrap_err();
    assert!(
        error.contains("invalid starter privilege reset marker"),
        "{error}"
    );
    with_session(&stack, |se| {
        require_starter_privilege_rows(se, "invalid_marker.user", 1)
    });
}

/// Go `newStarterPrivilegeResetSession`'s setup.
fn starter_privilege_reset_stack() -> (UnistoreClusterStack, Arc<ConfiguredUserStore>) {
    let (stack, users) = cop_backed_stack();
    with_session(&stack, |se| {
        seed_starter_privilege_rows(se, "source_keyspace.user");
        update_starter_bootstrap_version(se, 3).unwrap();
        must_exec(se, "COMMIT", &[]);
    });
    finish_starter_bootstrap(&store(&stack), 3).unwrap();
    (stack, users)
}

/// Go `TestStarterPrivilegeReset`. "bounded reset clears all grants" keeps
/// its batch loop (more users than one `DELETE ... LIMIT`) but not Go's
/// transaction-size-limit and login checks.
#[test]
fn test_starter_privilege_reset() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("restored_keyspace");

    // validation does not mutate privileges
    let (stack, _users) = starter_privilege_reset_stack();
    with_session(&stack, |se| {
        let error = reset_privileges_locked(
            se,
            &StarterBootstrapFileSpec {
                version: 3,
                ..Default::default()
            },
        )
        .unwrap_err();
        assert!(error.contains("must contain bootstrap SQL"), "{error}");
        let non_transactional_file = parse(
            r#"{"version": 3, "bootstrap": ["CREATE TABLE mysql.starter_reset_ddl (id INT)"]}"#,
        );
        let error = reset_privileges_locked(se, &non_transactional_file).unwrap_err();
        assert!(
            error.contains("must be INSERT, REPLACE, UPDATE, or DELETE"),
            "{error}"
        );
        require_starter_privilege_rows(se, "source_keyspace.user", 1);
    });

    // missing root converges on retry
    let (stack, _users) = starter_privilege_reset_stack();
    with_session(&stack, |se| {
        let missing_root_file = parse(
            r#"{"version": 3, "bootstrap": ["INSERT INTO mysql.user (Host, User) VALUES ('%', '<keyspace>.not_root')"]}"#,
        );
        let error = reset_privileges_locked(se, &missing_root_file).unwrap_err();
        assert!(
            error.contains("must create 'restored_keyspace.root'@'%'"),
            "{error}"
        );
        require_starter_privilege_rows(se, "source_keyspace.user", 0);
        assert_eq!(
            count(
                se,
                "SELECT COUNT(*) FROM mysql.user WHERE User = %?",
                &[SqlArg::String(b"restored_keyspace.not_root")]
            ),
            0
        );
        reset_privileges_locked(se, &valid_starter_privilege_bootstrap_file()).unwrap();
        require_starter_root_user(se);
    });

    // execution failure converges on retry
    let (stack, _users) = starter_privilege_reset_stack();
    with_session(&stack, |se| {
        let failing_bootstrap_file = parse(
            r#"{"version": 3, "bootstrap": [
                "INSERT INTO mysql.user (Host, User) VALUES ('%', '<keyspace>.failed')",
                "INSERT INTO mysql.user (Host, User) VALUES ('%', '<keyspace>.failed')"
            ]}"#,
        );
        assert!(reset_privileges_locked(se, &failing_bootstrap_file).is_err());
        require_starter_privilege_rows(se, "source_keyspace.user", 0);
        assert_eq!(
            count(
                se,
                "SELECT COUNT(*) FROM mysql.user WHERE Host = '%' AND User = %?",
                &[SqlArg::String(b"restored_keyspace.failed")]
            ),
            0
        );
        reset_privileges_locked(se, &valid_starter_privilege_bootstrap_file()).unwrap();
        require_starter_root_user(se);
    });

    // bounded reset clears all grants
    let (stack, _users) = starter_privilege_reset_stack();
    with_session(&stack, |se| {
        // Go `seedManyStarterUsers`.
        let values: Vec<String> = (0..300)
            .map(|i| format!("('%','source_keyspace.user{i:04}')"))
            .collect();
        must_exec(
            se,
            &format!(
                "INSERT INTO mysql.user (Host, User) VALUES {}",
                values.join(",")
            ),
            &[],
        );
        reset_privileges_locked(se, &valid_starter_privilege_bootstrap_file()).unwrap();
        require_starter_privilege_rows(se, "source_keyspace.user", 0);
        assert_eq!(
            count(
                se,
                "SELECT COUNT(*) FROM mysql.user WHERE User LIKE 'source_keyspace.user%'",
                &[]
            ),
            0
        );
        require_starter_root_user(se);
        assert_eq!(
            count(
                se,
                "SELECT COUNT(*) FROM mysql.password_history WHERE User = %?",
                &[SqlArg::String(b"source_keyspace.user")]
            ),
            1
        );
    });
}

/// Go `upgradeStarterBootstrapWithFile`: a privilege reset refuses a file
/// older than the version copied with the keyspace.
#[test]
fn test_starter_privilege_reset_refuses_older_file() {
    if tidb_config_kerneltype::is_next_gen() {
        return;
    }
    let _keyspace = KeyspaceName::set("restored_keyspace");
    let (stack, _users) = cop_backed_stack();
    let store = FakeStarterStore::new(
        &stack,
        Some(KeyspaceMetaView {
            name: "restored_keyspace".into(),
            config: HashMap::from([(RESTORE_RESET_DONE_KEY.to_owned(), "False".to_owned())]),
        }),
    );
    finish_starter_bootstrap(&store.upgrade_store, 5).unwrap();
    let error =
        upgrade_starter_bootstrap_with_file(&store, &valid_starter_privilege_bootstrap_file())
            .unwrap_err();
    assert!(
        error.contains("starter bootstrap file version 3 is older than copied version 5"),
        "{error}"
    );
    assert_eq!(store.update_calls.load(Ordering::SeqCst), 0);
}
