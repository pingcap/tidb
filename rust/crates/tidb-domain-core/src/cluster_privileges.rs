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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::sync::{Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;
use tidb_privilege::load::cluster_image_from_registry;

use tidb_privilege::cluster_privilege_load::{load_all, PrivilegeTableRows, PrivilegeTables};
use tidb_privilege::cluster_privilege_load::{
    ClusterPrivileges, LoadedColumnGrant, LoadedDbGrant, LoadedDefaultRole, LoadedDynamicGrant,
    LoadedRoleEdge, LoadedTableGrant, LoadedUser,
};
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_syssession::mysql_system_tables::{SystemTableError, SystemTableView};

use tidb_privilege::PrivilegeRegistry;

use tidb_mysql::consts::AuthNativePassword as DEFAULT_AUTH_PLUGIN;

use tidb_privilege::load::registry_from_cluster;

/// The cluster rows a registry built by [`registry_from_cluster`] would not
/// carry, as sentences.
///
/// A node that writes its account table BACK into `mysql.*` writes what the
/// registry holds, so anything the load dropped would be dropped from the
/// cluster too. That is a silent privilege loss, and the only safe answer is
/// to refuse the write: this reports every reason to, and an empty answer is
/// the licence to proceed.
#[must_use]
pub fn unwritable_account_rows(loaded: &ClusterPrivileges) -> Vec<String> {
    let reasons: Vec<String> = registry_from_cluster(loaded)
        .skipped
        .into_iter()
        .map(|grant| {
            format!(
                "{} grants {} to {}, which this node does not model",
                grant.source, grant.privilege, grant.account
            )
        })
        .collect();
    reasons
}

/// Creates one account row, preserving the distinction Go encodes in
/// `Account_locked`: a locked, passwordless row IS a role.
/// Keeps a node's live [`PrivilegeRegistry`] following the cluster's own
/// `mysql.*` on a cadence, so a `GRANT`/`CREATE USER`/`DROP USER` a Go node
/// commits reaches this node without a restart.
///
/// Go source of truth: `pkg/domain/domain.go`'s `LoadPrivilegeLoop`, which
/// re-reads `mysql.*` on a `/tidb/privilege` etcd event and on its own
/// interval. Both halves are here: the tick is what makes the reload
/// *correct* (it runs whether or not any watch is connected), and
/// [`Self::waker`] -- driven by `crate::domain::real_tikv_node::spawn_privilege_watch`
/// -- is what makes it *prompt*. Either way the pass re-scans and applies the
/// cluster's table whole via [`PrivilegeRegistry::replace_from`], diffed
/// against nothing, exactly as Go's reload rebuilds its handle.
///
/// The startup load is the same [`update_all`] and [`registry_from_cluster`]
/// run once before the loop starts (Go `LoadPrivilegeLoop`'s first
/// `UpdateAll`), against the SAME live registry.
pub struct PrivilegeReloader {
    signal: Arc<(Mutex<PrivilegeReloadSignal>, Condvar)>,
    stats: Arc<PrivilegeReloadCounters>,
    worker: Option<JoinHandle<()>>,
}

#[derive(Debug, Default)]
struct PrivilegeReloadSignal {
    shutdown: bool,
    /// Set by a [`PrivilegeReloadWaker`] so the next wait returns at once and
    /// runs a pass, instead of sitting out the rest of the interval.
    nudged: bool,
    /// The watch's events since the last pass, merged as Go's
    /// `batchReadMoreData` merges them.
    pending: PrivilegeEvent,
}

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
            msg.user_list.extend(
                users
                    .iter()
                    .filter_map(|user| user.as_str().map(str::to_owned)),
            );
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
pub fn priv_reload_event(
    registry: &PrivilegeRegistry,
    event: &PrivilegeEvent,
) -> Result<(), String> {
    if !tidb_vardef::ACCELERATE_USER_CREATION_UPDATE.load(Ordering::Acquire) {
        registry.update_all()
    } else if event.all {
        registry.update_all_active()
    } else {
        registry.update(&event.user_list)
    }
}

/// Go `Handle.sctx`: the domain's system session pool, each load one
/// session's `SELECT HIGH_PRIORITY` reads ([`SqlPrivilegeTables`]).
pub struct SysSessionPrivilegeLoader {
    /// The domain's system sessions.
    pub session_pool: Arc<crate::sys_session::DomainSysSessionPool>,
}

impl tidb_privilege::PrivilegeLoader for SysSessionPrivilegeLoader {
    fn with_tables(
        &self,
        load: &mut dyn FnMut(&mut dyn PrivilegeTables) -> Result<(), SystemTableError>,
    ) -> Result<(), String> {
        crate::sys_session::StatsPool {
            session_pool: Some(&self.session_pool),
        }
        .call_with_sctx(
            &mut |sctx| {
                load(&mut SqlPrivilegeTables {
                    exec: |sql: &str| tidb_stats_handle_util::exec_rows(sctx, sql, &[]),
                })
                .map_err(|error| tidb_sqlexec::SqlExecError::from(error.to_string()))
            },
            &[],
        )
        .map_err(|error| error.message)
    }
}

/// A handle the etcd privilege watch uses to wake the reload thread before its
/// tick.
///
/// Go's `LoadPrivilegeLoop` selects between its `/tidb/privilege` watch channel
/// and its own timer, and reloads on whichever fires; this is the same
/// division, with the watch thread doing the nudging and the tick guaranteeing
/// progress while the watch is disconnected.
#[derive(Clone, Debug)]
pub struct PrivilegeReloadWaker {
    signal: Arc<(Mutex<PrivilegeReloadSignal>, Condvar)>,
}

impl PrivilegeReloadWaker {
    /// Asks for one reload pass for `event` as soon as the thread can run
    /// it, merged with the events not yet reloaded.
    pub fn nudge(&self, event: PrivilegeEvent) {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.nudged = true;
            state.pending.merge(event);
        }
        condvar.notify_all();
    }
}

#[derive(Debug, Default)]
struct PrivilegeReloadCounters {
    passes: AtomicU64,
    reloads: AtomicU64,
    failures: AtomicU64,
}

/// What the reload thread has done so far, for tests and for operators.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct PrivilegeReloadStats {
    /// Passes that ran to a decision, successful or not.
    pub passes: u64,
    /// Passes that read a bootstrapped cluster and published its accounts.
    pub reloads: u64,
    /// Passes whose read failed, or found an unbootstrapped cluster; the
    /// previously published table stays in force.
    pub failures: u64,
}

/// Why a privilege reload thread could not be started or stopped.
#[derive(Debug)]
pub enum PrivilegeReloadError {
    /// A zero tick would spin the reload thread against PD without pause.
    ZeroInterval,
    /// The reload thread could not be created.
    Spawn(std::io::Error),
    /// The reload thread panicked.
    WorkerPanicked,
}

impl std::fmt::Display for PrivilegeReloadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ZeroInterval => formatter.write_str("privilege reload interval must be nonzero"),
            Self::Spawn(error) => {
                write!(formatter, "failed to spawn privilege reloader: {error}")
            }
            Self::WorkerPanicked => formatter.write_str("privilege reloader panicked"),
        }
    }
}

impl std::error::Error for PrivilegeReloadError {}

/// One reload pass: Go `privReloadEvent` for the pass's event, or a reason
/// it failed.
///
/// Kept as an injectable closure so the thread's condvar/shutdown machinery
/// can run against a fake reload in tests, without a real PD/TiKV
/// connection.
pub type PrivilegeReloadPass =
    Box<dyn FnMut(&PrivilegeEvent) -> Result<(), String> + Send + 'static>;

impl PrivilegeReloader {
    /// Starts the reload thread ticking every `interval` against `registry`,
    /// whose handle loads through the domain's system sessions (Go
    /// `LoadPrivilegeLoop`'s `privReloadEvent(do.privHandle, &event)`).
    ///
    /// `registry` is the node's LIVE table -- the same one every session, the
    /// login path, and `SHOW GRANTS` already hold a clone of; a reload
    /// publishes into it, which every existing clone observes immediately.
    pub fn spawn(
        registry: PrivilegeRegistry,
        interval: Duration,
    ) -> Result<Self, PrivilegeReloadError> {
        Self::spawn_with_reload(
            interval,
            Box::new(move |event| priv_reload_event(&registry, event)),
        )
    }

    /// Starts the reload thread with an injectable pass; production code
    /// should use [`Self::spawn`], which supplies Go's `privReloadEvent`.
    pub fn spawn_with_reload(
        interval: Duration,
        mut reload: PrivilegeReloadPass,
    ) -> Result<Self, PrivilegeReloadError> {
        if interval.is_zero() {
            return Err(PrivilegeReloadError::ZeroInterval);
        }
        let signal = Arc::new((Mutex::new(PrivilegeReloadSignal::default()), Condvar::new()));
        let stats = Arc::new(PrivilegeReloadCounters::default());
        let worker_signal = Arc::clone(&signal);
        let worker_stats = Arc::clone(&stats);
        let worker = tidb_worker_stack::sql_worker_thread("privilege-reloader")
            .spawn(move || {
                let (lock, condvar) = &*worker_signal;
                loop {
                    // Waiting on the condvar rather than sleeping is what
                    // makes shutdown prompt: a stop does not wait out the
                    // interval.
                    let mut state = match lock.lock() {
                        Ok(state) => state,
                        Err(poisoned) => poisoned.into_inner(),
                    };
                    let mut timed_out = false;
                    if !state.shutdown && !state.nudged {
                        state = match condvar.wait_timeout(state, interval) {
                            Ok((state, result)) => {
                                timed_out = result.timed_out();
                                state
                            }
                            Err(poisoned) => poisoned.into_inner().0,
                        };
                    }
                    let stopping = state.shutdown;
                    let mut event = std::mem::take(&mut state.pending);
                    // Go: `case <-time.After(duration): event.All = true`.
                    event.all |= timed_out;
                    // Taking the flag here is what makes one nudge one pass:
                    // a burst of events collapses into the single reload the
                    // thread is about to run, exactly as Go's own loop batches
                    // the watch responses it drains before reloading.
                    state.nudged = false;
                    drop(state);
                    if stopping {
                        return;
                    }
                    // Go: "All events are from this TiDB-Server, skip them".
                    if !event.all && event.user_list.is_empty() {
                        continue;
                    }
                    run_one_privilege_reload_pass(&event, reload.as_mut(), &worker_stats);
                }
            })
            .map_err(PrivilegeReloadError::Spawn)?;
        Ok(Self {
            signal,
            stats,
            worker: Some(worker),
        })
    }

    /// A handle the etcd privilege watch uses to wake this thread.
    #[must_use]
    pub fn waker(&self) -> PrivilegeReloadWaker {
        PrivilegeReloadWaker {
            signal: Arc::clone(&self.signal),
        }
    }

    /// What the thread has done so far.
    #[must_use]
    pub fn stats(&self) -> PrivilegeReloadStats {
        PrivilegeReloadStats {
            passes: self.stats.passes.load(Ordering::Acquire),
            reloads: self.stats.reloads.load(Ordering::Acquire),
            failures: self.stats.failures.load(Ordering::Acquire),
        }
    }

    /// Stops the thread and waits for it, reporting a panicking worker.
    ///
    /// Idempotent: [`Drop`] calls it, so an explicit call is only needed when
    /// the caller wants to observe the failure.
    pub fn shutdown(&mut self) -> Result<(), PrivilegeReloadError> {
        let (lock, condvar) = &*self.signal;
        {
            let mut state = match lock.lock() {
                Ok(state) => state,
                Err(poisoned) => poisoned.into_inner(),
            };
            state.shutdown = true;
        }
        condvar.notify_all();
        match self.worker.take() {
            Some(worker) => worker
                .join()
                .map_err(|_| PrivilegeReloadError::WorkerPanicked),
            None => Ok(()),
        }
    }
}

impl Drop for PrivilegeReloader {
    fn drop(&mut self) {
        let _ = self.shutdown();
    }
}

/// Runs one pass: Go `privReloadEvent` -- or, on its failure, the currently
/// published table stays, exactly as Go's reload loop logs and retries.
fn run_one_privilege_reload_pass(
    event: &PrivilegeEvent,
    reload: &mut dyn FnMut(&PrivilegeEvent) -> Result<(), String>,
    stats: &PrivilegeReloadCounters,
) {
    stats.passes.fetch_add(1, Ordering::AcqRel);
    match reload(event) {
        Ok(()) => {
            stats.reloads.fetch_add(1, Ordering::AcqRel);
        }
        Err(error) => {
            stats.failures.fetch_add(1, Ordering::AcqRel);
            // Go `LoadPrivilegeLoop`'s failed reload.
            tidb_logutil::bg_logger()
                .error("load privilege failed", &[tidb_logutil::zap_error(error)]);
        }
    }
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
        sql.push_str(&String::from_utf8_lossy(&tidb_sqlescape::escape_string(
            user,
        )));
        sql.push('\'');
    }
    sql
}

/// `mysql.*` read through internal SQL, Go `loadTable`: one
/// `SELECT HIGH_PRIORITY` per table run by `exec` (a system session's
/// `ExecRestrictedSQL`), a missing table skipped (Go `noSuchTable`).
pub struct SqlPrivilegeTables<F> {
    /// Runs one statement, answering its rows and result fields.
    pub exec: F,
}

impl<F> PrivilegeTables for SqlPrivilegeTables<F>
where
    F: FnMut(
        &str,
    ) -> Result<
        (
            Vec<Vec<tidb_datatype::Datum>>,
            Vec<tidb_resolve::ResultFieldRef>,
        ),
        tidb_sqlexec::SqlExecError,
    >,
{
    fn rows(
        &mut self,
        table: &str,
        columns: &[&str],
        timezone: Option<&tidb_datatype::SessionTimeZone>,
        users: Option<&std::collections::BTreeSet<String>>,
    ) -> Result<Option<PrivilegeTableRows>, SystemTableError> {
        let name = format!("mysql.{table}");
        let sql = add_user_filter_condition(
            format!("SELECT HIGH_PRIORITY {} FROM {name}", columns.join(",")),
            users,
        );
        let (rows, fields) = match (self.exec)(&sql) {
            Ok(result) => result,
            Err(error)
                if error
                    .downcast_ref::<tidb_store_driver_error::sql_query_error::SqlQueryError>()
                    .is_some_and(|error| {
                        error.code == tidb_mysql::errors::errcode::ErrNoSuchTable
                    }) =>
            {
                return Ok(None)
            }
            Err(error) => return Err(SystemTableError::Snapshot(error.to_string())),
        };
        let view = SystemTableView::from_columns(
            &name,
            0,
            fields.iter().zip(0..).filter_map(|(field, position)| {
                let field = field.read();
                let field_type = field.column.as_ref()?.read().field_type.clone();
                Some((
                    field.column_as_name.lowercase().to_owned(),
                    position,
                    field_type,
                ))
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
        Ok(Some((view, values)))
    }
}

#[cfg(test)]
mod tests {
    use tidb_privilege::cluster_privilege_load::{
        LoadedDbGrant, LoadedDefaultRole, LoadedDynamicGrant, LoadedRoleEdge, LoadedTableGrant,
    };
    use tidb_privilege::{Account, PrivilegeTypeExt};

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
            changed.users[0] = changed.users[0]
                .clone()
                .with_password_last_changed(registry.clock().now_unix());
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
        assert!(unwritable_account_rows(&loaded).is_empty());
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
        assert!(built
            .registry
            .table_user_exists("bridge", "%", "test", "rows"));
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
        assert!(built.registry.db_user_exists("bridge", "%", "test"));
        assert!(!built
            .registry
            .has_global_priv("bridge", "%", tidb_mysql::SelectPriv));
    }

    #[test]
    fn a_dynamic_privilege_this_node_does_not_model_is_named_rather_than_dropped() {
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
        assert!(built.registry.request_dynamic_verification(
            "bridge",
            "%",
            "SYSTEM_VARIABLES_ADMIN",
            false
        ));
        assert_eq!(built.skipped.len(), 1);
        assert_eq!(built.skipped[0].privilege, "NOT_A_REAL_PRIVILEGE");
        assert_eq!(built.skipped[0].account, "'bridge'@'%'");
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
        assert_eq!(built.registry.default_roles(&account).len(), 2);
        assert_eq!(built.registry.granted_roles(&account).len(), 2);
    }

    use std::sync::mpsc;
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
        assert_eq!(
            users(&["a"]).encode(),
            r#"{"All":false,"ServerID":7,"UserList":["a"]}"#
        );
        let all = PrivilegeEvent {
            all: true,
            ..PrivilegeEvent::default()
        };
        assert_eq!(all.encode(), r#"{"All":true,"ServerID":0,"UserList":null}"#);

        let (a, b) = (users(&["a"]).encode(), users(&["b", "a"]).encode());
        assert_eq!(
            decode_privilege_event([a.as_bytes(), b.as_bytes()], 0).user_list,
            ["a", "b", "a"]
        );
        // This server's own events are skipped: nothing to reload.
        assert_eq!(
            decode_privilege_event([a.as_bytes()], 7),
            PrivilegeEvent::default()
        );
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
            registry.replace_from(&registry_from_cluster(&read()?).registry);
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
        let result = PrivilegeReloader::spawn_with_reload(
            Duration::ZERO,
            publishing(registry, || Ok(snapshot_with_users(Vec::new()))),
        );
        assert!(matches!(result, Err(PrivilegeReloadError::ZeroInterval)));
    }

    #[test]
    fn a_reload_picks_up_a_new_user_a_new_grant_a_revoke_and_a_drop() {
        let registry = registry_from_cluster(&snapshot_with_users(vec![user(
            "stale",
            "%",
            "",
            false,
            vec!["SELECT"],
        )]))
        .registry;

        let (sender, receiver) = mpsc::channel();
        let mut tick = 0u32;
        let mut reloader = PrivilegeReloader::spawn_with_reload(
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
        let (sender, receiver) = mpsc::channel();
        // An interval far longer than this test's patience: only a nudge can
        // make the pass happen in time, so a waker that did nothing would
        // fail here rather than pass slowly.
        let mut reloader = PrivilegeReloader::spawn_with_reload(
            Duration::from_secs(600),
            publishing(registry.clone(), move || {
                let snapshot =
                    snapshot_with_users(vec![user("granted", "%", "", false, vec!["SELECT"])]);
                sender.send(()).unwrap();
                Ok(snapshot)
            }),
        )
        .unwrap();
        reloader.waker().nudge(PrivilegeEvent {
            all: true,
            ..PrivilegeEvent::default()
        });
        receiver
            .recv_timeout(Duration::from_secs(10))
            .expect("the nudge must run a pass");
        reloader.shutdown().unwrap();
        assert!(registry.has_global_priv("granted", "%", tidb_mysql::SelectPriv));
    }

    #[test]
    fn a_failed_load_is_counted_as_a_failure_and_keeps_the_previous_table() {
        let registry = registry_from_cluster(&snapshot_with_users(vec![user(
            "kept",
            "%",
            "",
            false,
            vec![],
        )]))
        .registry;

        let mut reloader = PrivilegeReloader::spawn_with_reload(
            Duration::from_millis(5),
            publishing(registry.clone(), || {
                Err("Load privilege table fail: mysql.user".to_owned())
            }),
        )
        .unwrap();

        // Give the thread a few ticks to run, then confirm it never
        // published an empty table.
        std::thread::sleep(Duration::from_millis(60));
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
        let (sender, receiver) = mpsc::channel();
        let reloader = PrivilegeReloader::spawn_with_reload(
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

        let (sender, receiver) = mpsc::channel();
        let mut reloader = PrivilegeReloader::spawn_with_reload(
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
    use tidb_privilege::SslType;

    #[test]
    fn account_tls_batch_host_policy_matches_independently_and_broken_json_denies() {
        let registry = PrivilegeRegistry::default();
        registry.load_global_priv(vec![LoadedGlobalPriv {
            user: "root".into(),
            host: "127.%".into(),
            priv_json: r#"{"ssl_type":1}"#.into(),
        }]);
        assert!(!registry.admits_account_tls("root", "127.0.0.1", false, false));
        assert!(registry.admits_account_tls("root", "localhost", false, false));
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
                !registry.admits_account_tls("root", "localhost", true, true),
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
                !registry.admits_account_tls("root", "localhost", false, false),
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
                registry.admits_account_tls("root", "localhost", false, false),
                "{json}"
            );
        }
    }
}
