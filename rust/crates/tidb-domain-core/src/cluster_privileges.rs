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

//! Turning a cluster's `mysql.*` rows into this node's live account table.
//!
//! [`tidb_privilege::cluster_privilege_load`] reads the rows; this turns them into
//! the one [`PrivilegeRegistry`] that the login path, `SHOW GRANTS`, and every
//! privilege check share. The two halves are deliberately separate crates:
//! `tidb-exec` owns cluster reads and has no idea what a registry is, and this
//! crate owns the registry and never speaks to TiKV.
//!
//! What crosses the bridge is exactly what this node can act on. A privilege
//! name the registry does not model — a dynamic privilege it has never heard
//! of, a table-scope privilege outside its grant vocabulary — is collected as
//! a named skip rather than dropped silently or turned into a startup failure:
//! a node that refuses to start because a Go TiDB granted `RESTRICTED_TABLES_ADMIN`
//! is useless, and one that silently swallows it is dishonest.

use std::sync::atomic::Ordering;
use std::sync::Arc;
use tidb_infoschema_issyncer::reload_signal::{ReloadCounters, ReloadError, ReloadLoop, ReloadWake};
use std::time::Duration;

#[cfg(test)]
use tidb_privilege::{
    cluster_privilege_load::ClusterPrivileges,
    load::{cluster_image_from_registry, registry_from_cluster},
};
use tidb_privilege::cluster_privilege_load::{PrivilegeTableRows, PrivilegeTables};
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_syssession::mysql_system_tables::{SystemTableError, SystemTableView};

use tidb_privilege::PrivilegeRegistry;

/// Go `domain.PrivilegeEvent`, the JSON value of `/tidb/privilege`: reload
/// every user, or the users listed. `ServerID` names the TiDB that sent it.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PrivilegeEvent {
    /// Go `All`.
    pub all: bool,
    /// Go `ServerID`.
    pub server_id: u64,
    /// Go `UserList`.
    pub user_list: Vec<String>,
}

impl PrivilegeEvent {
    /// Go `json.Marshal(event)`.
    #[must_use]
    pub fn encode(&self) -> String {
        let user_list = if self.user_list.is_empty() {
            serde_json::Value::Null
        } else {
            serde_json::Value::from(self.user_list.clone())
        };
        serde_json::json!({
            "All": self.all,
            "ServerID": self.server_id,
            "UserList": user_list,
        })
        .to_string()
    }

    /// Go `batchReadMoreData`'s merge of a later event into this one.
    pub fn merge(&mut self, later: Self) {
        if later.all {
            self.all = true;
        } else if !self.all {
            self.user_list.extend(later.user_list);
        }
    }
}

/// Go `Domain.decodePrivilegeEvent` over one watch response's values: an
/// event this server sent (`server_id`, when nonzero) is skipped, `All` wins,
/// user lists are appended, and a response of empty values (an older TiDB's
/// notification) reloads every user.
#[must_use]
pub fn decode_privilege_event<'a>(
    values: impl IntoIterator<Item = &'a [u8]>,
    server_id: u64,
) -> PrivilegeEvent {
    let mut msg = PrivilegeEvent::default();
    let mut is_new_version_events = false;
    for value in values {
        if value.is_empty() {
            continue;
        }
        let Ok(tmp) = serde_json::from_slice::<serde_json::Value>(value) else {
            tidb_logutil::bg_logger().warn("decodePrivilegeEvent unmarshal fail", &[]);
            break;
        };
        is_new_version_events = true;
        if server_id != 0 && tmp["ServerID"].as_u64() == Some(server_id) {
            // Skip the events from this TiDB-Server.
            continue;
        }
        if tmp["All"].as_bool() == Some(true) {
            msg.all = true;
            break;
        }
        if let Some(users) = tmp["UserList"].as_array() {
            msg.user_list
                .extend(users.iter().filter_map(|user| user.as_str().map(str::to_owned)));
        }
    }
    if msg.user_list.is_empty() && !is_new_version_events {
        msg.all = true;
    }
    msg
}

/// Go `privReloadEvent`: every user's rows unless
/// `tidb_accelerate_user_creation_update` is on, then every loaded user's for
/// an `All` event, else the listed users'.
///
/// # Errors
///
/// The handle's load failed.
pub fn priv_reload_event(registry: &PrivilegeRegistry, event: &PrivilegeEvent) -> Result<(), tidb_terror::MysqlError> {
    if !tidb_vardef::ACCELERATE_USER_CREATION_UPDATE.load(Ordering::Acquire) {
        registry.update_all()
    } else if event.all {
        registry.update_all_active()
    } else {
        registry.update(&event.user_list)
    }
}

impl crate::domain::Domain {
    /// Go `Domain.NotifyUpdateAllUsersPrivilege`.
    ///
    /// # Errors
    ///
    /// The privilege handle's reload failed.
    pub fn notify_update_all_users_privilege(&self) -> Result<(), tidb_terror::MysqlError> {
        self.notify_privilege_event(PrivilegeEvent { all: true, ..PrivilegeEvent::default() })
    }

    /// Go `Domain.NotifyUpdatePrivilege`: updates the privilege key in etcd,
    /// whose watchers reload the users of `user_list`, and reloads them here.
    ///
    /// # Errors
    ///
    /// The privilege handle's reload failed.
    pub fn notify_update_privilege(&self, user_list: Vec<String>) -> Result<(), tidb_terror::MysqlError> {
        self.notify_privilege_event(PrivilegeEvent { user_list, ..PrivilegeEvent::default() })
    }

    /// Go `Domain.notifyUpdatePrivilege`.
    fn notify_privilege_event(&self, mut event: PrivilegeEvent) -> Result<(), tidb_terror::MysqlError> {
        // No matter skip-grant-table is configured or not, sending an etcd
        // message is required: a special TiDB instance may be changing a
        // password that must take effect on the others.
        if let Some(etcd) = self.etcd_client() {
            event.server_id = self.server_identity().map_or(0, |identity| identity.id());
            let data = event.encode();
            if data.len() > 1 << 20 {
                tidb_logutil::bg_logger().warn(
                    "notify update privilege message too large",
                    &[tidb_log::Field::string("value", data.as_str())],
                );
            }
            let put = tidb_ddl_util::put_kv_to_etcd(
                &tidb_gocontext::Context::background(),
                &etcd,
                tidb_pd_client::KEY_OP_DEFAULT_RETRY_CNT,
                tidb_pd_client::PRIVILEGE_UPDATE_KEY,
                data.as_bytes(),
                None,
            );
            if let Err(error) = put {
                tidb_logutil::bg_logger()
                    .warn("notify update privilege failed", &[tidb_logutil::zap_error(error)]);
            }
        }
        // With skip-grant-table no privilege is loaded.
        if tidb_config::config_tree::config::get_global_config().security.skip_grant_table {
            return Ok(());
        }
        priv_reload_event(&self.privileges, &event)
    }
}

/// Go `Handle.sctx`: the domain's system session pool, each load one
/// session's `SELECT HIGH_PRIORITY` reads ([`SqlPrivilegeTables`]).
pub struct SysSessionPrivilegeLoader {
    /// The domain's system sessions.
    pub session_pool: Arc<crate::sys_session::DomainSysSessionPool>,
    /// Go `Handle.globalVars`.
    pub global_vars: tidb_domain::global_sysvars::GlobalSysvars,
}

impl tidb_privilege::PrivilegeLoader for SysSessionPrivilegeLoader {
    fn default_auth_plugin(&self) -> String {
        self.global_vars
            .get("default_authentication_plugin")
            .unwrap_or_default()
    }

    fn with_tables(
        &self,
        load: &mut dyn FnMut(&mut dyn PrivilegeTables) -> Result<(), SystemTableError>,
    ) -> Result<(), tidb_terror::MysqlError> {
        crate::sys_session::StatsPool {
            session_pool: Some(&self.session_pool),
        }
        .call_with_sctx(
            &mut |sctx| {
                load(&mut SqlPrivilegeTables {
                    exec: |sql: &str| tidb_stats_handle_util::exec_rows(sctx, sql, &[]),
                })
                .map_err(|error| -> tidb_sqlexec::SqlExecError {
                    match error {
                        SystemTableError::Sql(error) => Box::new(error),
                        error => error.to_string().into(),
                    }
                })
            },
            &[],
        )
    }
}

/// One reload pass: Go `privReloadEvent` for the pass's event, or a reason
/// it failed.
///
/// Kept as an injectable closure so the thread's condvar/shutdown machinery
/// can run against a fake reload in tests, without a real PD/TiKV
/// connection.
pub type PrivilegeReloadPass =
    Box<dyn FnMut(&PrivilegeEvent) -> Result<(), tidb_terror::MysqlError> + Send + 'static>;

/// Keeps a node's live [`PrivilegeRegistry`] following the cluster's own
/// `mysql.*` on a cadence, so a `GRANT`/`CREATE USER`/`DROP USER` a Go node
/// commits reaches this node without a restart.
///
/// Go source of truth: `pkg/domain/domain.go`'s `LoadPrivilegeLoop`, which
/// re-reads `mysql.*` on a `/tidb/privilege` etcd event and on its own
/// interval. Both halves are here: the tick is what makes the reload
/// *correct* (it runs whether or not any watch is connected), and
/// [`ReloadLoop::waker`] -- driven by `crate::domain::real_tikv_node::spawn_privilege_watch`
/// -- is what makes it *prompt*. Either way the pass re-scans and applies the
/// cluster's table whole via [`PrivilegeRegistry::replace_from`], diffed
/// against nothing, exactly as Go's reload rebuilds its handle.
///
/// The startup load is the same [`update_all`] and [`registry_from_cluster`]
/// run once before the loop starts (Go `LoadPrivilegeLoop`'s first
/// `UpdateAll`), against the SAME live registry.
///
/// `reload` is one pass: [`priv_reload_event`] on the node's LIVE registry,
/// the one every session, the login path and `SHOW GRANTS` hold a clone of.
///
/// # Errors
/// A zero `interval`, or a goroutine that could not be created.
pub fn load_privilege_in_loop(
    interval: Duration,
    mut reload: PrivilegeReloadPass,
) -> Result<ReloadLoop<PrivilegeEvent>, ReloadError> {
    ReloadLoop::spawn("loadPrivilegeInLoop", interval, move |signal, counters: Arc<ReloadCounters>| {
        tidb_worker_stack::sql_worker_thread("privilege-reloader").spawn(tidb_util::misc::recovered(
            "domain",
            "loadPrivilegeInLoop",
            tidb_util::misc::logged_exit(tidb_logutil::bg_logger(), "loadPrivilegeInLoop exited.", move || loop {
                let event = match signal.wait(interval) {
                    ReloadWake::Stop => return,
                    ReloadWake::Event(event) => event,
                    // Go: `case <-time.After(duration): event.All = true`.
                    ReloadWake::Tick => PrivilegeEvent { all: true, ..PrivilegeEvent::default() },
                };
                // Go: "All events are from this TiDB-Server, skip them".
                if !event.all && event.user_list.is_empty() {
                    continue;
                }
                let reloaded = reload(&event);
                tidb_metrics::domain::LOAD_PRIVILEGE_COUNTER
                    .with_label_values(&[tidb_metrics::ret_label(&reloaded)])
                    .inc();
                counters.record(&reloaded.as_ref().map(|()| true));
                if let Err(error) = reloaded {
                    tidb_logutil::bg_logger().error("load privilege failed", &[tidb_logutil::zap_error(error)]);
                }
            }),
        ))
    })
}

/// Go `addUserFilterCondition`: `sql` narrowed to the rows of `users`, unless
/// there are none or more than 1024 of them.
fn add_user_filter_condition(
    mut sql: String,
    users: Option<&std::collections::BTreeSet<String>>,
) -> String {
    let Some(users) = users.filter(|users| !users.is_empty() && users.len() <= 1024) else {
        return sql;
    };
    sql.push_str(" WHERE ");
    for (index, user) in users.iter().enumerate() {
        if index > 0 {
            sql.push_str(" OR ");
        }
        sql.push_str("USER = '");
        sql.push_str(&String::from_utf8_lossy(&tidb_sqlescape::escape_string(user)));
        sql.push('\'');
    }
    sql
}

/// `mysql.*` read through internal SQL, Go `loadTable`: one
/// `SELECT HIGH_PRIORITY` per table run by `exec` (a system session's
/// `ExecRestrictedSQL`).
pub struct SqlPrivilegeTables<F> {
    /// Runs one statement, answering its rows and result fields.
    pub exec: F,
}

impl<F> PrivilegeTables for SqlPrivilegeTables<F>
where
    F: FnMut(
        &str,
    ) -> Result<
        (Vec<Vec<tidb_datatype::Datum>>, Vec<tidb_resolve::ResultFieldRef>),
        tidb_sqlexec::SqlExecError,
    >,
{
    fn rows(
        &mut self,
        table: &str,
        columns: &[&str],
        timezone: Option<&tidb_datatype::SessionTimeZone>,
        users: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<PrivilegeTableRows, SystemTableError> {
        let name = format!("mysql.{table}");
        let sql = add_user_filter_condition(
            format!("SELECT HIGH_PRIORITY {} FROM {name}", columns.join(",")),
            users,
        );
        let (rows, fields) = (self.exec)(&sql).map_err(|error| match error.downcast_ref::<tidb_terror::MysqlError>() {
            Some(error) => SystemTableError::Sql(error.clone()),
            None => SystemTableError::Snapshot(error.to_string()),
        })?;
        let view = SystemTableView::from_columns(
            &name,
            0,
            fields.iter().zip(0..).filter_map(|(field, position)| {
                let field = field.read();
                let field_type = field.column.as_ref()?.read().field_type.clone();
                Some((field.column_as_name.lowercase().to_owned(), position, field_type))
            }),
            columns,
        );
        let mut values = Vec::with_capacity(rows.len());
        for row in rows {
            let mut map = std::collections::BTreeMap::new();
            for (position, mut datum) in (0..).zip(row) {
                if let (Some(timezone), tidb_datatype::Datum::Time(time)) = (timezone, &mut datum) {
                    // Go `row.GetTime(i).GoTime(time.Local)`: the session
                    // printed the TIMESTAMP in local time; the instant is
                    // held in `timezone`.
                    if time.kind() == tidb_datatype::TimeType::Timestamp {
                        time.convert_time_zone(&tidb_datatype::SessionTimeZone::Local, timezone)
                            .map_err(|error| SystemTableError::Decode {
                                name: name.clone(),
                                detail: error.to_string(),
                            })?;
                    }
                }
                map.insert(position, datum);
            }
            values.push(map);
        }
        Ok((view, values))
    }
}

#[cfg(test)]
mod tests {
    use tidb_privilege::cluster_privilege_load::{
        LoadedDbGrant, LoadedDefaultRole, LoadedDynamicGrant, LoadedRoleEdge, LoadedTableGrant,
        LoadedUser,
    };
    use tidb_privilege::Account;

    use super::*;

    fn user(
        user: &str,
        host: &str,
        auth: &str,
        locked: bool,
        privs: Vec<&'static str>,
    ) -> LoadedUser {
        LoadedUser {
            host: host.to_owned(),
            user: user.to_owned(),
            authentication_string: auth.to_owned(),
            plugin: "mysql_native_password".to_owned(),
            account_locked: locked,
            password_expired: false,
            password_lifetime: None,
            max_user_connections: 0,
            password_last_changed: None,
            password_reuse_history: None,
            password_reuse_time: None,
            user_attributes: None,
            token_issuer: String::new(),
            password_locking: None,
            privileges: privs,
        }
    }

    #[test]
    fn expiry_lifetime_and_change_epoch_survive_account_publication() {
        // `CREATE USER expiry ... PASSWORD EXPIRE INTERVAL 7 DAY`.
        let mut account = user("expiry", "%", "*ABC", false, vec![]);
        account.password_lifetime = Some(7);
        let registry = registry_from_cluster(&ClusterPrivileges {
            users: vec![account],
            ..Default::default()
        })
        .registry;
        let before = registry.password_expiry("expiry", "%");
        let rebuilt = registry_from_cluster(&cluster_image_from_registry(&registry)).registry;
        assert_eq!(rebuilt.password_expiry("expiry", "%"), before);
    }

    #[test]
    fn stored_expiry_epochs_and_nulls_are_not_reset_by_reload() {
        use tidb_datatype::{Time, TimeType};
        let old = Time::from_date_checked(2001, 2, 3, 4, 5, 6, 0, TimeType::Timestamp, 0).unwrap();
        for lifetime in [None, Some(0), Some(7)] {
            let mut account = user("expiry", "%", "*ABC", true, vec!["SELECT"]);
            account.password_lifetime = lifetime;
            account.password_last_changed = Some(old);
            account.password_expired = true;
            let image = ClusterPrivileges {
                users: vec![account],
                ..Default::default()
            };
            let registry = registry_from_cluster(&image).registry;
            assert_eq!(cluster_image_from_registry(&registry), image);
            assert_eq!(
                registry
                    .password_expiry("expiry", "%")
                    .unwrap()
                    .last_changed,
                old.core_time()
                    .to_datetime(&chrono::Utc)
                    .unwrap()
                    .timestamp()
            );
        }
        let image = ClusterPrivileges {
            users: vec![user("null", "%", "", true, vec![])],
            ..Default::default()
        };
        assert_eq!(
            cluster_image_from_registry(&registry_from_cluster(&image).registry),
            image
        );
        let mut zero = image.clone();
        zero.users[0].password_last_changed = Some(
            Time::new(
                tidb_datatype::CoreTime::from_date(0, 0, 0, 0, 0, 0, 0),
                TimeType::Timestamp,
                0,
            )
            .unwrap(),
        );
        assert_ne!(zero, image);
        assert_eq!(
            cluster_image_from_registry(&registry_from_cluster(&zero).registry),
            zero
        );
    }

    #[test]
    fn loaded_expiry_obeys_live_defaults_and_only_password_change_refreshes_epoch() {
        use tidb_datatype::{Time, TimeType};
        let old = Time::from_date_checked(2001, 2, 3, 4, 5, 6, 0, TimeType::Timestamp, 0).unwrap();
        for (lifetime, global, expired) in [
            (None, 0, false),
            (None, 7, true),
            (Some(0), 7, false),
            (Some(7), 0, true),
        ] {
            let mut account = user("expiry", "%", "*ABC", false, vec![]);
            account.password_lifetime = lifetime;
            account.password_last_changed = Some(old);
            let registry = registry_from_cluster(&ClusterPrivileges {
                users: vec![account],
                ..Default::default()
            })
            .registry;
            assert_eq!(
                registry
                    .check_password_expired("expiry", "%", global)
                    .is_err(),
                expired
            );
            let before = cluster_image_from_registry(&registry).users[0].password_last_changed;
            registry.clock().advance(60);
            assert_eq!(
                cluster_image_from_registry(&registry).users[0].password_last_changed,
                before
            );
            // `ALTER USER expiry IDENTIFIED BY ...` stamps a fresh
            // `Password_last_changed`, which the reload carries.
            let mut changed = cluster_image_from_registry(&registry);
            changed.users[0] = changed.users[0].clone().with_password_last_changed(registry.clock().now_unix());
            registry.replace_from(&registry_from_cluster(&changed).registry);
            assert_ne!(
                cluster_image_from_registry(&registry).users[0].password_last_changed,
                before
            );
            assert!(registry
                .check_password_expired("expiry", "%", global)
                .is_ok());
        }
    }

    /// `mysql.user.Password_expired = 'Y'` is a LOGIN-time restriction, so a
    /// node that reads a Go cluster's accounts must carry it across: an
    /// account a Go node put under `PASSWORD EXPIRE` used to open a full
    /// unrestricted session here.
    #[test]
    fn a_cluster_accounts_expired_password_survives_the_load() {
        let mut expired = user("stale", "%", "*ABC", false, vec!["SELECT"]);
        expired.password_expired = true;
        let loaded = ClusterPrivileges {
            users: vec![expired, user("fresh", "%", "*ABC", false, vec!["SELECT"])],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert!(
            built
                .registry
                .password_expiry("stale", "%")
                .expect("the account exists")
                .expired
        );
        // POSITIVE CONTROL: an ordinary row is not marked expired on the way
        // in, so this is the column and not a blanket default.
        assert!(
            !built
                .registry
                .password_expiry("fresh", "%")
                .expect("the account exists")
                .expired
        );
    }

    #[test]
    fn a_cluster_account_arrives_with_the_credential_and_privileges_its_row_carried() {
        let loaded = ClusterPrivileges {
            users: vec![user(
                "bridge",
                "%",
                "*756304EBF9898407899144B374EECB2CC1B94597",
                false,
                vec!["SELECT", "SUPER"],
            )],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert_eq!(built.account_count, 1);
        assert!(built.skipped.is_empty());
        assert_eq!(
            built.registry.auth_string("bridge", "%").as_deref(),
            Some("*756304EBF9898407899144B374EECB2CC1B94597")
        );
        assert!(built
            .registry
            .has_global_priv("bridge", "%", tidb_mysql::SelectPriv));
        assert!(built
            .registry
            .has_global_priv("bridge", "%", tidb_mysql::SuperPriv));
        assert!(!built
            .registry
            .has_global_priv("bridge", "%", tidb_mysql::DeletePriv));
    }

    #[test]
    fn both_a_role_and_a_locked_user_arrive_locked_out_of_login() {
        // Go stores a ROLE and an `ACCOUNT LOCK`ed user under the SAME
        // `mysql.user.account_locked = 'Y'`, and the registry keeps that one
        // flag rather than inventing a second one. Loading must therefore
        // reach the locked state by either construction path, and the two
        // rows stay distinguishable only by the credential they carry.
        let loaded = ClusterPrivileges {
            users: vec![
                user("analyst", "%", "", true, Vec::new()),
                user("frozen", "%", "*ABC", true, Vec::new()),
            ],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert!(built.registry.is_role("analyst", "%"));
        assert!(built.registry.is_role("frozen", "%"));
        assert_eq!(
            built.registry.auth_string("analyst", "%").as_deref(),
            Some("")
        );
        assert_eq!(
            built.registry.auth_string("frozen", "%").as_deref(),
            Some("*ABC")
        );
    }

    #[test]
    fn empty_username_survives_load_matching_and_writeback() {
        // Go's matchUser indexes by the requested username, including "".
        // Retention does not introduce a fallback for a different username.
        let loaded = ClusterPrivileges {
            users: vec![user("", "localhost", "", false, vec!["SELECT"])],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert_eq!(built.account_count, 1);
        assert!(built.registry.user_exists("", "localhost"));
        assert_eq!(
            built.registry.matching_account("", "localhost"),
            Some((String::new(), "localhost".to_owned()))
        );
        assert_eq!(built.registry.matching_account("alice", "localhost"), None);
        assert!(built
            .registry
            .has_global_priv("", "localhost", tidb_mysql::SelectPriv));
        assert!(built.skipped.is_empty());
        assert_eq!(cluster_image_from_registry(&built.registry), loaded);
    }

    #[test]
    fn a_table_grants_set_element_named_grant_becomes_grant_option() {
        // `mysql.tables_priv`.`Table_priv` spells it `Grant`, while the
        // privilege it names is `GRANT OPTION`; uppercasing alone would drop
        // it as unrecognized.
        let loaded = ClusterPrivileges {
            users: vec![user("bridge", "%", "", false, Vec::new())],
            table_grants: vec![LoadedTableGrant {
                host: "%".to_owned(),
                user: "bridge".to_owned(),
                database: "test".to_owned(),
                table: "rows".to_owned(),
                privileges: vec!["Select".to_owned(), "Grant".to_owned()],
            }],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert!(
            built.skipped.is_empty(),
            "unexpected skips: {:?}",
            built.skipped
        );
        assert!(built.registry.has_table_priv("bridge", "%", "test", "rows", tidb_mysql::SelectPriv));
    }

    #[test]
    fn a_database_grant_arrives_at_database_scope_only() {
        let loaded = ClusterPrivileges {
            users: vec![user("bridge", "%", "", false, Vec::new())],
            db_grants: vec![LoadedDbGrant {
                host: "%".to_owned(),
                user: "bridge".to_owned(),
                database: "test".to_owned(),
                privileges: vec!["SELECT"],
            }],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert!(built.registry.has_table_priv("bridge", "%", "test", "any", tidb_mysql::SelectPriv));
        assert!(!built
            .registry
            .has_global_priv("bridge", "%", tidb_mysql::SelectPriv));
    }

    #[test]
    fn a_dynamic_privilege_no_plugin_registers_is_kept() {
        let loaded = ClusterPrivileges {
            users: vec![user("bridge", "%", "", false, Vec::new())],
            dynamic_grants: vec![
                LoadedDynamicGrant {
                    host: "%".to_owned(),
                    user: "bridge".to_owned(),
                    privilege: "SYSTEM_VARIABLES_ADMIN".to_owned(),
                    with_grant_option: false,
                },
                LoadedDynamicGrant {
                    host: "%".to_owned(),
                    user: "bridge".to_owned(),
                    privilege: "NOT_A_REAL_PRIVILEGE".to_owned(),
                    with_grant_option: false,
                },
            ],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        assert!(built
            .registry
            .request_dynamic_verification("bridge", "%", "SYSTEM_VARIABLES_ADMIN", false));
        assert!(built.skipped.is_empty());
        // Go `showGrants` prints it, although no statement can grant it.
        assert!(built
            .registry
            .has_explicitly_granted_dynamic_privilege("bridge", "%", "NOT_A_REAL_PRIVILEGE", false));
    }

    #[test]
    fn every_default_role_row_for_one_account_survives_the_replace() {
        // `set_default_roles` replaces an account's whole set, so writing one
        // stored row at a time would leave only the last.
        let loaded = ClusterPrivileges {
            users: vec![
                user("bridge", "%", "", false, Vec::new()),
                user("r1", "%", "", true, Vec::new()),
                user("r2", "%", "", true, Vec::new()),
            ],
            role_edges: vec![
                LoadedRoleEdge {
                    role_host: "%".to_owned(),
                    role_user: "r1".to_owned(),
                    grantee_host: "%".to_owned(),
                    grantee_user: "bridge".to_owned(),
                },
                LoadedRoleEdge {
                    role_host: "%".to_owned(),
                    role_user: "r2".to_owned(),
                    grantee_host: "%".to_owned(),
                    grantee_user: "bridge".to_owned(),
                },
            ],
            default_roles: vec![
                LoadedDefaultRole {
                    host: "%".to_owned(),
                    user: "bridge".to_owned(),
                    role_host: "%".to_owned(),
                    role_user: "r1".to_owned(),
                },
                LoadedDefaultRole {
                    host: "%".to_owned(),
                    user: "bridge".to_owned(),
                    role_host: "%".to_owned(),
                    role_user: "r2".to_owned(),
                },
            ],
            ..ClusterPrivileges::default()
        };
        let built = registry_from_cluster(&loaded);
        let account = ("bridge".to_owned(), "%".to_owned());
        assert_eq!(built.registry.get_default_roles(&account).len(), 2);
        assert_eq!(built.registry.granted_roles(&account).len(), 2);
    }

    use tidb_goruntime::chan as mpsc;
    use std::time::Instant;

    /// Go `json.Marshal(PrivilegeEvent)` and `decodePrivilegeEvent`: the
    /// events of one watch response merge, this server's own are skipped,
    /// `All` wins, and a response of empty values (an older TiDB's) reloads
    /// every user.
    #[test]
    fn privilege_events_encode_and_decode_as_go() {
        let users = |names: &[&str]| PrivilegeEvent {
            server_id: 7,
            user_list: names.iter().map(|name| (*name).to_owned()).collect(),
            ..PrivilegeEvent::default()
        };
        assert_eq!(users(&["a"]).encode(), r#"{"All":false,"ServerID":7,"UserList":["a"]}"#);
        let all = PrivilegeEvent { all: true, ..PrivilegeEvent::default() };
        assert_eq!(all.encode(), r#"{"All":true,"ServerID":0,"UserList":null}"#);

        let (a, b) = (users(&["a"]).encode(), users(&["b", "a"]).encode());
        assert_eq!(
            decode_privilege_event([a.as_bytes(), b.as_bytes()], 0).user_list,
            ["a", "b", "a"]
        );
        // This server's own events are skipped: nothing to reload.
        assert_eq!(decode_privilege_event([a.as_bytes()], 7), PrivilegeEvent::default());
        assert!(decode_privilege_event([a.as_bytes(), all.encode().as_bytes()], 0).all);
        assert!(decode_privilege_event([b"".as_slice()], 0).all);

        // Go `batchReadMoreData`: a later `All` absorbs the user lists.
        let mut merged = users(&["a"]);
        merged.merge(users(&["b"]));
        assert_eq!(merged.user_list, ["a", "b"]);
        merged.merge(all.clone());
        assert!(merged.all);
        merged.merge(users(&["c"]));
        assert_eq!(merged.user_list, ["a", "b"]);
    }

    /// A pass that publishes what `read` answers, as Go's `UpdateAll` does.
    fn publishing(
        registry: PrivilegeRegistry,
        mut read: impl FnMut() -> Result<ClusterPrivileges, String> + Send + 'static,
    ) -> PrivilegeReloadPass {
        Box::new(move |_event| {
            registry.replace_from(&registry_from_cluster(&read().map_err(tidb_terror::MysqlError::unknown)?).registry);
            Ok(())
        })
    }

    fn snapshot_with_users(users: Vec<LoadedUser>) -> ClusterPrivileges {
        ClusterPrivileges {
            users,
            ..ClusterPrivileges::default()
        }
    }

    #[test]
    fn a_zero_interval_is_refused_rather_than_spinning() {
        let registry = PrivilegeRegistry::bootstrapped_from(Vec::new());
        let result = load_privilege_in_loop(
            Duration::ZERO,
            publishing(registry, || Ok(snapshot_with_users(Vec::new()))),
        );
        assert!(matches!(result, Err(ReloadError::ZeroInterval(_))));
    }

    #[test]
    fn a_reload_picks_up_a_new_user_a_new_grant_a_revoke_and_a_drop() {
        let registry = registry_from_cluster(&snapshot_with_users(vec![user("stale", "%", "", false, vec!["SELECT"])])).registry;

        let (sender, receiver) = mpsc::unbounded();
        let mut tick = 0u32;
        let mut reloader = load_privilege_in_loop(
            Duration::from_millis(5),
            publishing(registry.clone(), move || {
                tick += 1;
                let snapshot = match tick {
                    // Pass 1: `new_user` arrives with SELECT, `stale` is
                    // dropped entirely -- this is what a cluster-side
                    // `CREATE USER new_user` + `GRANT SELECT` + `DROP USER
                    // stale` produces by the next tick.
                    1 => {
                        snapshot_with_users(vec![user("new_user", "%", "", false, vec!["SELECT"])])
                    }
                    // Pass 2: a `REVOKE SELECT` on `new_user` leaves it with
                    // no privileges.
                    _ => snapshot_with_users(vec![user("new_user", "%", "", false, Vec::new())]),
                };
                sender.send(tick).unwrap();
                Ok(snapshot)
            }),
        )
        .unwrap();

        assert_eq!(receiver.recv().unwrap(), 1);
        assert_eq!(receiver.recv().unwrap(), 2);
        reloader.shutdown().unwrap();

        assert!(registry.user_exists("new_user", "%"));
        assert!(!registry.has_global_priv("new_user", "%", tidb_mysql::SelectPriv));
        assert!(!registry.user_exists("stale", "%"));
        let stats = reloader.stats();
        assert_eq!(stats.reloads, 2);
        assert_eq!(stats.failures, 0);
    }

    /// A nudge from the etcd watch runs a pass without waiting out the tick,
    /// which is the whole reason the watch exists: a `GRANT` a Go TiDB commits
    /// must reach this node in a round trip, not in an interval.
    #[test]
    fn a_nudge_runs_a_reload_pass_without_waiting_for_the_tick() {
        let registry = PrivilegeRegistry::bootstrapped_from(Vec::new());
        let (sender, receiver) = mpsc::unbounded();
        // An interval far longer than this test's patience: only a nudge can
        // make the pass happen in time, so a waker that did nothing would
        // fail here rather than pass slowly.
        let mut reloader = load_privilege_in_loop(
            Duration::from_secs(600),
            publishing(registry.clone(), move || {
                let snapshot =
                    snapshot_with_users(vec![user("granted", "%", "", false, vec!["SELECT"])]);
                sender.send(()).unwrap();
                Ok(snapshot)
            }),
        )
        .unwrap();
        reloader.waker().nudge_with(|pending| pending.merge(PrivilegeEvent {
            all: true,
            ..PrivilegeEvent::default()
        }));
        receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("the nudge must run a pass");
        reloader.shutdown().unwrap();
        assert!(registry.has_global_priv("granted", "%", tidb_mysql::SelectPriv));
    }

    #[test]
    fn a_failed_load_is_counted_as_a_failure_and_keeps_the_previous_table() {
        let registry = registry_from_cluster(&snapshot_with_users(vec![user("kept", "%", "", false, vec![])])).registry;

        let mut reloader = load_privilege_in_loop(
            Duration::from_millis(5),
            publishing(registry.clone(), || Err("Load privilege table fail: mysql.user".to_owned())),
        )
        .unwrap();

        // Give the thread a few ticks to run, then confirm it never
        // published an empty table.
        tidb_goruntime::proc::sleep(Duration::from_millis(60));
        reloader.shutdown().unwrap();

        assert!(registry.user_exists("kept", "%"));
        let stats = reloader.stats();
        assert!(stats.passes > 0);
        assert_eq!(stats.reloads, 0);
        assert_eq!(stats.failures, stats.passes);
    }

    #[test]
    fn dropping_the_reloader_stops_its_thread_promptly() {
        let registry = PrivilegeRegistry::bootstrapped_from(Vec::new());
        let (sender, receiver) = mpsc::unbounded();
        let reloader = load_privilege_in_loop(
            Duration::from_millis(5),
            publishing(registry, move || {
                let _ = sender.send(());
                Ok(snapshot_with_users(Vec::new()))
            }),
        )
        .unwrap();
        receiver.recv().unwrap();

        let stopping = Instant::now();
        drop(reloader);
        assert!(stopping.elapsed() < Duration::from_secs(5));

        while receiver.recv_timeout(Duration::from_millis(200)).is_ok() {}
        assert!(receiver.recv_timeout(Duration::from_millis(200)).is_err());
    }

    #[test]
    fn a_role_dropped_by_a_reload_stops_granting_though_a_session_still_names_it_active() {
        // Same rule `PrivilegeRegistry::replace_from` documents, exercised
        // through the reload thread rather than a direct call: Go's
        // `FindAllUserEffectiveRoles` never reaches into a live session to
        // deactivate a dropped role, it just stops finding it in the
        // reloaded role graph on the next check.
        // `CREATE USER bridge`, `CREATE ROLE r1` (a locked account),
        // `GRANT SELECT ON *.* TO r1`, `GRANT r1 TO bridge`.
        let registry = registry_from_cluster(&ClusterPrivileges {
            users: vec![
                user("bridge", "%", "", false, vec![]),
                user("r1", "%", "", true, vec!["SELECT"]),
            ],
            role_edges: vec![LoadedRoleEdge {
                role_host: "%".to_owned(),
                role_user: "r1".to_owned(),
                grantee_host: "%".to_owned(),
                grantee_user: "bridge".to_owned(),
            }],
            ..ClusterPrivileges::default()
        })
        .registry;
        let role: Account = ("r1".to_owned(), "%".to_owned());
        let active_roles = vec![role];
        assert!(registry.has_global_priv_with_roles(
            "bridge",
            "%",
            &active_roles,
            tidb_mysql::SelectPriv
        ));

        let (sender, receiver) = mpsc::unbounded();
        let mut reloader = load_privilege_in_loop(
            Duration::from_millis(5),
            publishing(registry.clone(), move || {
                let _ = sender.send(());
                // `r1` is gone: no row, no edge -- a cluster-wide `DROP ROLE
                // r1`.
                Ok(snapshot_with_users(vec![user(
                    "bridge",
                    "%",
                    "",
                    false,
                    Vec::new(),
                )]))
            }),
        )
        .unwrap();
        receiver.recv().unwrap();
        reloader.shutdown().unwrap();

        assert!(!registry.has_global_priv_with_roles(
            "bridge",
            "%",
            &active_roles,
            tidb_mysql::SelectPriv
        ));
    }
}

#[cfg(test)]
mod account_tls_batch_tests {
    use super::*;
    use tidb_privilege::cluster_privilege_load::LoadedGlobalPriv;
    use tidb_privilege::SslType;

    fn policy(json: &str) -> ClusterPrivileges {
        let registry = PrivilegeRegistry::default();
        let mut image = cluster_image_from_registry(&registry);
        image.global_priv.push(LoadedGlobalPriv {
            user: "root".into(),
            host: "%".into(),
            priv_json: json.into(),
        });
        image
    }

    #[test]
    fn account_tls_batch_reload_restores_ssl_requirement() {
        let loaded = registry_from_cluster(&policy(r#"{"ssl_type":1}"#));
        assert_eq!(loaded.registry.ssl_type("root", "%"), SslType::Any);
    }

    #[test]
    fn account_tls_batch_roundtrip_retains_unknown_and_orphan_policy() {
        let mut image = policy(r#"{"ssl_type":2,"issuer":"/CN=ca","other":{"x":1}}"#);
        image.global_priv.push(LoadedGlobalPriv {
            user: "orphan".into(),
            host: "%".into(),
            priv_json: "{}".into(),
        });
        let exported = cluster_image_from_registry(&registry_from_cluster(&image).registry);
        assert_eq!(exported.global_priv, image.global_priv);
    }
}

#[cfg(test)]
mod account_tls_batch_policy_controls {
    use super::*;
    use tidb_privilege::cluster_privilege_load::LoadedGlobalPriv;

    #[test]
    fn account_tls_batch_host_policy_matches_independently_and_broken_json_denies() {
        let registry = PrivilegeRegistry::default();
        registry.load_global_priv(vec![LoadedGlobalPriv {
            user: "root".into(),
            host: "127.%".into(),
            priv_json: r#"{"ssl_type":1}"#.into(),
        }]);
        assert!(!registry.admits_account_tls_peer("root", "127.0.0.1", false, false, None));
        assert!(registry.admits_account_tls_peer("root", "localhost", false, false, None));
        for json in [
            "broken",
            r#"{"ssl_type":"1"}"#,
            r#"{"ssl_type":0,"x509_subject":1}"#,
            r#"{"ssl_type":0,"san":"EMAIL:a@b"}"#,
            r#"{"ssl_type":"1","SSL_TYPE":0}"#,
            r#"{"x509_subject":1,"X509_SUBJECT":"ok"}"#,
        ] {
            registry.load_global_priv(vec![LoadedGlobalPriv {
                user: "root".into(),
                host: "%".into(),
                priv_json: json.into(),
            }]);
            assert!(
                !registry.admits_account_tls_peer("root", "localhost", true, true, None),
                "{json}"
            );
        }
        for json in [
            r#"{"SSL_TYPE":1}"#,
            r#"{"ſsl_type":1}"#,
            r#"{"ssl_type":0,"SSL_TYPE":1}"#,
            r#"{"ssl_type":1,"SSL_TYPE":null}"#,
        ] {
            registry.load_global_priv(vec![LoadedGlobalPriv {
                user: "root".into(),
                host: "%".into(),
                priv_json: json.into(),
            }]);
            assert!(
                !registry.admits_account_tls_peer("root", "localhost", false, false, None),
                "{json}"
            );
        }
        for json in [
            "",
            "null",
            r#"{"SSL_TYPE":1,"ssl_type":0}"#,
            r#"{"ssl_type":null}"#,
            r#"{"ssl_type":0,"san":"DNS:localhost"}"#,
        ] {
            registry.load_global_priv(vec![LoadedGlobalPriv {
                user: "root".into(),
                host: "%".into(),
                priv_json: json.into(),
            }]);
            assert!(
                registry.admits_account_tls_peer("root", "localhost", false, false, None),
                "{json}"
            );
        }
    }
}
