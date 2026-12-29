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

//! Every operation on [`PrivilegeRegistry`]: account creation and removal,
//! grant and revoke at each scope, role activation, login verification and
//! `SHOW GRANTS` rendering.
//!
//! Mirrors Go `pkg/privilege/privileges/cache.go` (`MySQLPrivilege`'s
//! request-verification and `showGrants`) and
//! `pkg/privilege/privileges/privileges.go` (`UserPrivileges`).

use crate::PrivilegeTypeExt;
use std::cmp::Ordering as Comparison;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::atomic::Ordering;

use super::*;
use tidb_hack::{GoCaseCompare, GoToUpper};
use tidb_hack::go_to_upper;
use tidb_log::{Field, Value};

/// Go `compareHost` (`pkg/privilege/privileges/cache.go`): `%` and the empty
/// string are catch-alls and come last, patterns that end in `%` come after the
/// others, and of two of them the longer first.
#[must_use]
pub fn compare_host(left: &str, right: &str) -> Comparison {
    if left == "%" || right == "%" {
        return match (left == "%", right == "%") {
            (true, true) => Comparison::Equal,
            (false, true) => Comparison::Less,
            (true, false) => Comparison::Greater,
            (false, false) => unreachable!("percent branch requires a catch-all"),
        };
    }
    if left.is_empty() || right.is_empty() {
        return match (left.is_empty(), right.is_empty()) {
            (true, true) => Comparison::Equal,
            (false, true) => Comparison::Less,
            (true, false) => Comparison::Greater,
            (false, false) => unreachable!("empty branch requires a catch-all"),
        };
    }
    let left_suffix = left.ends_with('%');
    let right_suffix = right.ends_with('%');
    match (left_suffix, right_suffix) {
        (false, true) => Comparison::Less,
        (true, false) => Comparison::Greater,
        (true, true) => right.len().cmp(&left.len()),
        (false, false) => left.cmp(right),
    }
}

/// Go `baseRecord.exactMatch`: the row is the account `user`@`host` itself,
/// whose host is ASCII case-insensitive.
///
/// MySQL matches the authenticated account strictly in the per-account tables
/// (`mysql.user`, `global_grants`, `default_roles`, `role_edges`,
/// `USER_PRIVILEGES`, `USER_ATTRIBUTES`): a host pattern there would let a
/// specific account such as `u`@`127.0.0.1` use the rows of its wildcard
/// sibling `u`@`%`. `mysql.db`, `tables_priv` and `columns_priv` keep MySQL's
/// host patterns.
#[must_use]
pub fn exact_match(row_user: &str, row_host: &str, user: &str, host: &str) -> bool {
    row_user == user && tidb_stringutil::equal_fold_ascii(row_host, host)
}

/// Go `MySQLPrivilege.matchExactUser`'s row; of rows whose hosts differ only
/// in letter case, the one spelled as asked comes first.
fn exact_user<'a>(users: &'a AccountMap<UserRecord>, user: &str, host: &str) -> Option<(&'a Account, &'a UserRecord)> {
    users.get_key_value(&(user, host) as &dyn AccountRef).or_else(|| {
        users
            .iter()
            .filter(|((row_user, row_host), _)| exact_match(row_user, row_host, user, host))
            .min_by(|((_, left), _), ((_, right), _)| compare_host(left, right))
    })
}

/// Go `UserRecord`'s host match: an IPv4 network with its mask, `localhost` for a
/// loopback address, else a pattern.
#[must_use]
pub fn host_matches(pattern: &str, host: &str) -> bool {
    if let Some((network, mask)) = parse_ipv4_network(pattern) {
        if let Ok(IpAddr::V4(address)) = host.parse::<IpAddr>() {
            return network
                .octets()
                .iter()
                .zip(mask.octets())
                .zip(address.octets())
                .all(|((network, mask), address)| network & mask == address & mask);
        }
    }
    if pattern == "localhost"
        && host
            .parse::<IpAddr>()
            .map(|address| address.is_loopback())
            .unwrap_or(false)
    {
        return true;
    }
    wildcard_match(host.as_bytes(), pattern.as_bytes())
}

fn database_matches(pattern: &str, database: &str) -> bool {
    // Go's cache compiles `strings.ToUpper(db)` (not ASCII-only folding)
    // before applying its binary wildcard matcher.  MySQL identifiers may
    // contain non-ASCII letters, so preserve the same Unicode case mapping
    // here instead of silently making those grants case-sensitive.
    let database = go_to_upper(database);
    let pattern = go_to_upper(pattern);
    wildcard_match(database.as_bytes(), pattern.as_bytes())
}

fn parse_ipv4_network(pattern: &str) -> Option<(Ipv4Addr, Ipv4Addr)> {
    let (network, mask) = pattern.split_once('/')?;
    let network = network.parse().ok()?;
    let mask = mask.parse().ok()?;
    (u32::from(network) & u32::from(mask) == u32::from(network)).then_some((network, mask))
}

fn wildcard_match(value: &[u8], pattern: &[u8]) -> bool {
    let mut value_index = 0;
    let mut pattern_index = 0;
    let mut wildcard_pattern = None;
    let mut wildcard_value = 0;
    while value_index < value.len() {
        if pattern_index < pattern.len() {
            match pattern[pattern_index] {
                b'\\' if pattern_index + 1 < pattern.len() => {
                    if value[value_index] == pattern[pattern_index + 1] {
                        value_index += 1;
                        pattern_index += 2;
                        continue;
                    }
                }
                b'\\' if value[value_index] == b'\\' => {
                    value_index += 1;
                    pattern_index += 1;
                    continue;
                }
                b'%' => {
                    wildcard_pattern = Some(pattern_index);
                    wildcard_value = value_index;
                    pattern_index += 1;
                    continue;
                }
                b'_' => {
                    value_index += 1;
                    pattern_index += 1;
                    continue;
                }
                literal if literal == value[value_index] => {
                    value_index += 1;
                    pattern_index += 1;
                    continue;
                }
                _ => {}
            }
        }
        if let Some(wildcard_pattern) = wildcard_pattern {
            pattern_index = wildcard_pattern + 1;
            wildcard_value += 1;
            value_index = wildcard_value;
            continue;
        }
        return false;
    }
    while pattern_index < pattern.len() && pattern[pattern_index] == b'%' {
        pattern_index += 1;
    }
    pattern_index == pattern.len()
}

impl PrivilegeRegistry {
    /// One consistent image for a reader that combines tables: a reload
    /// cannot swap any table while the view lives. Re-entrant per thread
    /// (a nested reader reuses the outer view), so std's `RwLock`, which may
    /// deadlock on a recursive read behind a queued writer, is entered once.
    pub(crate) fn read_view(&self) -> PrivilegeReadView<'_> {
        let outermost = READ_VIEW_DEPTH.with(|depth| {
            let current = depth.get();
            depth.set(current + 1);
            current == 0
        });
        PrivilegeReadView {
            _guard: outermost.then(|| {
                self.reload_gate
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
            }),
        }
    }

    pub(super) fn lock(&self) -> tidb_goruntime::sync::ShardedRwLockWriteGuard<'_, AccountMap<UserRecord>> {
        self.users
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn read_users(&self) -> tidb_goruntime::sync::ShardedRwLockReadGuard<'_, AccountMap<UserRecord>> {
        self.users
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn lock_db(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<DbPrivKey, u64>> {
        self.db_privs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn lock_table(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<TablePrivKey, u64>> {
        self.table_privs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn lock_column(&self) -> tidb_goruntime::sync::MutexGuard<'_, Vec<ColumnPrivRecord>> {
        self.column_privs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The key of the account's `mysql.db` row for `database`. Go's `DB`
    /// column is `utf8mb4_general_ci`, so a statement spelling the schema
    /// differently reaches the row an earlier GRANT created and keeps its
    /// spelling; a new row takes the statement's.
    fn db_row_key(
        rows: &HashMap<DbPrivKey, u64>,
        user: &str,
        host: &str,
        database: &str,
    ) -> DbPrivKey {
        rows.keys()
            .find(|(row_user, row_host, row_database)| {
                // Go `dbRecord.match`: `strings.ToUpper` of both names.
                row_user == user
                    && row_host == host
                    && row_database.go_to_upper() == database.go_to_upper()
            })
            .cloned()
            .unwrap_or_else(|| (user.to_owned(), host.to_owned(), database.to_owned()))
    }

    /// [`Self::db_row_key`] for `mysql.tables_priv`, whose `DB` and
    /// `Table_name` are both `utf8mb4_general_ci`.
    fn table_row_key(
        rows: &HashMap<TablePrivKey, u64>,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
    ) -> TablePrivKey {
        rows.keys()
            .find(|(row_user, row_host, row_database, row_table)| {
                row_user == user
                    && row_host == host
                    && row_database.go_equal_fold(database)
                    && row_table.go_equal_fold(table)
            })
            .cloned()
            .unwrap_or_else(|| {
                (
                    user.to_owned(),
                    host.to_owned(),
                    database.to_owned(),
                    table.to_owned(),
                )
            })
    }

    pub(super) fn lock_dynamic(&self) -> tidb_goruntime::sync::MutexGuard<'_, AccountMap<DynamicPrivs>> {
        self.dynamic_privs
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn lock_role_edges(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<Account, BTreeSet<Account>>> {
        self.role_edges
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(super) fn lock_default_roles(&self) -> tidb_goruntime::sync::MutexGuard<'_, HashMap<Account, BTreeSet<Account>>> {
        self.default_roles
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Whether an account with this exact user/host pair has been created
    /// (`CREATE USER`) and not since dropped.
    #[must_use]
    pub fn user_exists(&self, user: &str, host: &str) -> bool {
        self.lock()
            .contains_key(&(user, host) as &dyn AccountRef)
    }

    /// Returns the most-specific stored account whose host pattern matches
    /// the presented host, following Go `MySQLPrivilege.matchUser`.
    ///
    /// Authentication normally hands sessions the canonical stored host.
    /// Skip-grant-table intentionally keeps the requested peer host instead,
    /// so raw privilege-cache readers such as `USER_PRIVILEGES` must perform
    /// this match themselves just as Go does.
    #[must_use]
    pub fn matching_account(&self, user: &str, host: &str) -> Option<Account> {
        self.lock()
            .keys()
            .filter(|(candidate, pattern)| candidate == user && host_matches(pattern, host))
            .min_by(|(_, left), (_, right)| compare_host(left, right))
            .cloned()
    }

    /// Go `MySQLPrivilege.matchIdentity`: the account `user` logs in as from
    /// `host`. A host that matches no row of a user with some is tried by
    /// its names too, from `lookup_addr` (Go `net.LookupAddr`), unless
    /// `skip_name_resolve` is set.
    #[must_use]
    pub fn match_identity(
        &self,
        user: &str,
        host: &str,
        skip_name_resolve: bool,
        lookup_addr: impl FnOnce(&str) -> Vec<String>,
    ) -> Option<Account> {
        if let Some(account) = self.matching_account(user, host) {
            return Some(account);
        }
        if skip_name_resolve || host == "localhost" || !self.lock().keys().any(|(row_user, _)| row_user == user) {
            return None;
        }
        lookup_addr(host).iter().find_map(|name| self.matching_account(user, name))
    }

    /// Go `MySQLPrivilege.matchExactUser`: the account `user`@`host` itself.
    #[must_use]
    pub fn match_exact_user(&self, user: &str, host: &str) -> Option<Account> {
        exact_user(&self.read_users(), user, host).map(|(account, _)| account.clone())
    }

    /// The global privileges of [`Self::match_exact_user`]'s account.
    fn exact_user_privs(&self, user: &str, host: &str) -> u64 {
        exact_user(&self.read_users(), user, host).map_or(0, |(_, record)| record.privs)
    }

    /// Go `UserPrivileges.resolveUserForVerification`: the account a check
    /// about `user` is made for, and its default roles. An authenticated
    /// identity names its account. Any other is an account named in SQL (a
    /// DEFINER, the target of ALTER or DROP USER) or a client's address
    /// (KILL): the account itself when it exists, else the one that a login
    /// from there would match.
    #[must_use]
    pub fn resolve_user_for_verification(&self, user: &tidb_parser::auth::UserIdentity) -> (Account, Vec<Account>) {
        let authenticated = !user.auth_username.is_empty() || !user.auth_hostname.is_empty();
        let (name, host) =
            if authenticated { user.auth_account() } else { (user.username.as_str(), user.hostname.as_str()) };
        self.log_ensure_active_user(name);
        let _view = self.read_view();
        let account = (!authenticated)
            .then(|| self.match_exact_user(name, host).or_else(|| self.matching_account(name, host)))
            .flatten()
            .unwrap_or_else(|| (name.to_owned(), host.to_owned()));
        let roles = self.default_roles(&account);
        (account, roles)
    }

    /// Go `MySQLPrivilege.matchUser`: the global privileges of the account
    /// row that serves `user` at `host`, a client's.
    fn match_user(&self, user: &str, host: &str) -> u64 {
        self.read_users()
            .iter()
            .filter(|((row_user, row_host), _)| row_user == user && host_matches(row_host, host))
            .min_by(|((_, left), _), ((_, right), _)| compare_host(left, right))
            .map_or(0, |(_, record)| record.privs)
    }

    /// Go `MySQLPrivilege.matchDB`: the privileges of the first `mysql.db`
    /// row, in Go's record order, whose host pattern matches `host` and
    /// whose database pattern matches `database`. Rows after it do not add
    /// to it.
    fn match_db(&self, user: &str, host: &str, database: &str) -> u64 {
        self.lock_db()
            .iter()
            .filter(|((row_user, row_host, row_database), _)| {
                row_user == user
                    && host_matches(row_host, host)
                    && database_matches(row_database, database)
            })
            .min_by(|((_, left_host, left_db), _), ((_, right_host, right_db), _)| {
                compare_host(left_host, right_host).then_with(|| left_db.cmp(right_db))
            })
            .map_or(0, |(_, privileges)| *privileges)
    }

    /// Go `MySQLPrivilege.matchTables`: as [`Self::match_db`] over
    /// `mysql.tables_priv`, whose names are not patterns.
    fn match_tables(&self, user: &str, host: &str, database: &str, table: &str) -> u64 {
        self.lock_table()
            .iter()
            .filter(|((row_user, row_host, row_database, row_table), _)| {
                row_user == user
                    && host_matches(row_host, host)
                    && row_database.go_equal_fold(database)
                    && row_table.go_equal_fold(table)
            })
            .min_by(|((_, left_host, left_db, left), _), ((_, right_host, right_db, right), _)| {
                compare_host(left_host, right_host)
                    .then_with(|| left_db.cmp(right_db))
                    .then_with(|| left.cmp(right))
            })
            .map_or(0, |(_, privileges)| *privileges)
    }

    /// Go's `userExists` + `ErrCannotUser("CREATE USER", ...)`: creating an
    /// account that already exists fails unless the caller handles
    /// `IF NOT EXISTS` itself. Returns `false` if the account already
    /// existed (no state changed), `true` if it was created.
    ///
    /// Defaults the account's plugin to `mysql_native_password`, Go's
    /// default when `CREATE USER` writes no `IDENTIFIED WITH` clause. Use
    /// [`Self::create_user_with_plugin`] for an explicit one.
    #[cfg(test)]
    pub(crate) fn create_user(&self, user: &str, host: &str, auth_string: &str) -> bool {
        self.create_account(
            user,
            host,
            auth_string,
            tidb_mysql::consts::AuthNativePassword,
            false,
            None,
        )
    }

    /// [`Self::create_user`], recording an explicit authentication plugin --
    /// the `CREATE USER ... IDENTIFIED WITH <plugin>` path.
    pub(crate) fn create_user_with_plugin(
        &self,
        user: &str,
        host: &str,
        auth_string: &str,
        plugin: &str,
    ) -> bool {
        self.create_account(user, host, auth_string, plugin, false, None)
    }

    /// `CREATE ROLE`, which is `CREATE USER` writing the same `mysql.user`
    /// row with `account_locked = 'Y'` and no password. Roles and users share
    /// one namespace, so this collides with an existing account of either
    /// kind (captured: `CREATE USER r1` after `CREATE ROLE r1` reports
    /// `Operation CREATE USER failed for 'r1'@'%'`, and vice versa).
    #[cfg(test)]
    pub(crate) fn create_role(&self, role: &str, host: &str) -> bool {
        self.create_account(
            role,
            host,
            "",
            tidb_mysql::consts::AuthNativePassword,
            true,
            Some("{}".to_owned()),
        )
    }

    fn create_account(
        &self,
        user: &str,
        host: &str,
        auth_string: &str,
        plugin: &str,
        is_role: bool,
        tls_json: Option<String>,
    ) -> bool {
        let key = (user.to_owned(), host.to_owned());
        let mut guard = self.lock();
        if guard.contains_key(&key) {
            return false;
        }
        if let Some(json) = tls_json {
            self.store_tls_policy(user, host, json);
        }
        let created_at = self.clock.now_unix();
        guard.insert(
            key,
            UserRecord {
                privs: 0,
                auth_string: auth_string.to_owned(),
                is_role,
                plugin: plugin.to_owned(),
                password_locking: None,
                user_attributes: None,
                password_reuse_history: None,
                password_reuse_time: None,
                // Go's `CREATE ROLE` writes `Password_expired='Y'` while
                // `CREATE USER` leaves it `'N'` (captured: `SHOW CREATE USER`
                // for a role prints a bare `PASSWORD EXPIRE`, for a user
                // `PASSWORD EXPIRE DEFAULT`). Roles never log in, so this is
                // a display difference, but it is the row Go writes.
                password_expired: is_role,
                password_lifetime: None,
                max_user_connections: 0,
                password_last_changed: Some(password_change_timestamp(created_at)),
                auth_token_issuer: String::new(),
            },
        );
        true
    }

    /// Whether this account is a ROLE (`account_locked = 'Y'`). A role cannot
    /// log in, which is what keeps a passwordless role from being an open
    /// door.
    #[must_use]
    pub fn is_role(&self, user: &str, host: &str) -> bool {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .is_some_and(|record| record.is_role)
    }

    /// The account's `authentication_string`, or `None` when no such account
    /// exists. An existing passwordless account answers `Some("")`, which is
    /// the distinction a login path needs: "no such user" and "user with no
    /// password" are different answers.
    #[must_use]
    pub fn auth_string(&self, user: &str, host: &str) -> Option<String> {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .map(|record| record.auth_string.clone())
    }

    /// Go `connectionVerification`'s record as `GetUserResources` reads it:
    /// the stored account's authentication string, plugin and
    /// `max_user_connections`.
    #[must_use]
    pub fn user_resources(&self, user: &str, host: &str) -> Option<(String, String, i64)> {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .map(|record| (record.auth_string.clone(), record.plugin.clone(), record.max_user_connections))
    }

    /// One coherent credential image, including Go's retained secondary password.
    /// Reads the existing user row; no independent authentication cache is introduced.
    pub fn login_credentials(
        &self,
        user: &str,
        host: &str,
    ) -> Option<(String, String, Option<String>)> {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .map(|record| {
                let secondary = record
                    .user_attributes
                    .as_deref()
                    .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                    .and_then(|value| {
                        value
                            .get("additional_password")
                            .and_then(serde_json::Value::as_str)
                            .map(str::to_owned)
                    });
                (record.auth_string.clone(), record.plugin.clone(), secondary)
            })
    }

    /// Go `UserRecord.AuthTokenIssuer`, restored from `mysql.user.Token_issuer`.
    pub(crate) fn restore_auth_token_issuer(&self, user: &str, host: &str, issuer: &str) {
        if let Some(record) = self.lock().get_mut(&(user, host) as &dyn AccountRef) {
            record.auth_token_issuer = issuer.to_owned();
        }
    }

    /// What Go's `checkAuthTokenClaims` reads of the account: its
    /// `AuthTokenIssuer` and its `Email` (`User_attributes->>"$.metadata.email"`).
    #[must_use]
    pub fn auth_token_record(&self, user: &str, host: &str) -> Option<(String, String)> {
        self.lock().get(&(user, host) as &dyn AccountRef).map(|record| {
            let email = record
                .user_attributes
                .as_deref()
                .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
                .and_then(|value| value.pointer("/metadata/email").and_then(serde_json::Value::as_str).map(str::to_owned))
                .unwrap_or_default();
            (record.auth_token_issuer.clone(), email)
        })
    }

    /// The account's configured authentication plugin, or `None` when no
    /// such account exists.
    #[must_use]
    pub fn plugin(&self, user: &str, host: &str) -> Option<String> {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .map(|record| record.plugin.clone())
    }

    /// Every account identity currently in the table, for the front end's
    /// host-pattern matching at login time (Go resolves a login against the
    /// live `mysql.user` rows, not a startup snapshot).
    #[must_use]
    pub fn accounts(&self) -> Vec<(String, String)> {
        self.lock().keys().cloned().collect()
    }

    /// Publishes `fresh`'s account and grant tables into `self`, in place.
    ///
    /// This is the live-refresh publish step: every clone of `self` shares
    /// these same `Mutex`es (every session, the login path, `SHOW GRANTS`),
    /// so replacing each table's contents under its own lock is visible to
    /// all of them immediately, with no second registry to swap in from
    /// outside. `fresh` is normally a throwaway registry built fresh by
    /// [`crate::privilege`]'s caller
    /// (`tidb_server::cluster_privileges::registry_from_cluster`) from one
    /// cluster snapshot, so each table is replaced whole rather than
    /// reconciled row by row -- the same "publish whole" philosophy
    /// [`crate::catalog_watch::Syncer`] uses for the schema
    /// catalog, applied per table because this registry has no single outer
    /// handle to swap.
    ///
    /// `clock` is left alone: it is this server's own runtime setting, not
    /// `mysql.*` state a cluster snapshot carries.
    ///
    /// A session's own `active_roles` list is untouched by this call and may
    /// still name a role this replaces away. That is intentional and matches
    /// Go: `MySQLPrivilege.FindAllUserEffectiveRoles` filters the session's
    /// `activeRoles` down to whichever are still found in the reloaded role
    /// graph on every check, silently dropping the rest, rather than the
    /// reload reaching into live sessions to deactivate them. Because this
    /// registry's own [`Self::find_all_user_effective_roles`] performs exactly that same
    /// filter against `role_edges`, a role dropped elsewhere stops granting
    /// anything the moment this call removes its edges -- the active-role
    /// list is no longer changed, but it stops mattering.
    pub fn replace_from(&self, fresh: &Self) {
        // Go's reload is one atomic pointer swap; no reader may see some
        // tables reloaded and others not.
        let _swap = self
            .reload_gate
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Publish connection policy before newly admitted user rows.
        *self.global_priv.lock().unwrap() = std::mem::take(&mut *fresh.global_priv.lock().unwrap());
        *self.lock() = std::mem::take(&mut *fresh.lock());
        *self.lock_db() = std::mem::take(&mut *fresh.lock_db());
        *self.lock_table() = std::mem::take(&mut *fresh.lock_table());
        *self.lock_column() = std::mem::take(&mut *fresh.lock_column());
        *self.lock_dynamic() = std::mem::take(&mut *fresh.lock_dynamic());
        *self.lock_role_edges() = std::mem::take(&mut *fresh.lock_role_edges());
        *self.lock_default_roles() = std::mem::take(&mut *fresh.lock_default_roles());
    }

    /// Go `RENAME USER`: moves the account row and every DB/TABLE grant row
    /// keyed by it to a new identity, keeping the `authentication_string`
    /// (captured). Returns `false` without changing anything when the old
    /// account is missing or the new identity already exists.
    #[cfg(test)]
    pub(crate) fn rename_user(
        &self,
        old_user: &str,
        old_host: &str,
        new_user: &str,
        new_host: &str,
    ) -> bool {
        let old_key = (old_user.to_owned(), old_host.to_owned());
        let new_key = (new_user.to_owned(), new_host.to_owned());
        {
            let mut guard = self.lock();
            if guard.contains_key(&new_key) {
                return false;
            }
            let Some(record) = guard.remove(&old_key) else {
                return false;
            };
            for row in self.global_priv.lock().unwrap().iter_mut() {
                if row.user == old_user && row.host == old_host {
                    row.user = new_user.into();
                    row.host = new_host.into();
                }
            }
            guard.insert(new_key, record);
        }
        let mut db_guard = self.lock_db();
        *db_guard = db_guard
            .drain()
            .map(|((row_user, row_host, database), privs)| {
                if row_user == old_user && row_host == old_host {
                    ((new_user.to_owned(), new_host.to_owned(), database), privs)
                } else {
                    ((row_user, row_host, database), privs)
                }
            })
            .collect();
        drop(db_guard);
        let mut table_guard = self.lock_table();
        *table_guard = table_guard
            .drain()
            .map(|((row_user, row_host, database, table), privs)| {
                if row_user == old_user && row_host == old_host {
                    (
                        (new_user.to_owned(), new_host.to_owned(), database, table),
                        privs,
                    )
                } else {
                    ((row_user, row_host, database, table), privs)
                }
            })
            .collect();
        drop(table_guard);
        // Go's `executeRenameUser` leaves `mysql.columns_priv` alone, so the
        // column grants stay under the OLD name and the renamed account has
        // none (captured: `SHOW GRANTS` after the rename omits them).
        let mut dynamic_guard = self.lock_dynamic();
        if let Some(privs) = dynamic_guard.remove(&(old_user.to_owned(), old_host.to_owned())) {
            dynamic_guard.insert((new_user.to_owned(), new_host.to_owned()), privs);
        }
        drop(dynamic_guard);
        // Go's `executeRenameUser` also rewrites `mysql.role_edges` (both the
        // FROM_USER and TO_USER sides) and `mysql.default_roles` (both the
        // USER and DEFAULT_ROLE_USER sides): a renamed grantee keeps every
        // role it was granted, a renamed role keeps every grantee it was
        // granted to, and default-role membership follows the rename in both
        // directions (captured).
        let old_account = (old_user.to_owned(), old_host.to_owned());
        let new_account = (new_user.to_owned(), new_host.to_owned());
        let mut edges = self.lock_role_edges();
        if let Some(roles) = edges.remove(&old_account) {
            edges.insert(new_account.clone(), roles);
        }
        for roles in edges.values_mut() {
            if roles.remove(&old_account) {
                roles.insert(new_account.clone());
            }
        }
        drop(edges);
        let mut defaults = self.lock_default_roles();
        if let Some(roles) = defaults.remove(&old_account) {
            defaults.insert(new_account.clone(), roles);
        }
        for roles in defaults.values_mut() {
            if roles.remove(&old_account) {
                roles.insert(new_account.clone());
            }
        }
        true
    }

    /// `WITH MAX_USER_CONNECTIONS n` (`mysql.user.max_user_connections`).
    pub(crate) fn set_max_user_connections(&self, user: &str, host: &str, count: i64) {
        if let Some(record) = self.lock().get_mut(&(user, host) as &dyn AccountRef) {
            record.max_user_connections = count;
        }
    }

    /// `ALTER USER ... ACCOUNT LOCK` / `ACCOUNT UNLOCK`: flips
    /// `mysql.user.account_locked`. Reuses the same flag [`Self::is_role`]
    /// reads (Go stores both under one `account_locked` column; a role IS
    /// simply an account row with `account_locked = 'Y'` and no password), so
    /// a locked plain user refuses login exactly like a role does. Returns
    /// whether the account existed.
    pub(crate) fn set_locked(&self, user: &str, host: &str, locked: bool) -> bool {
        let now = self.clock.now_unix();
        match self.lock().get_mut(&(user, host) as &dyn AccountRef) {
            Some(record) => {
                record.is_role = locked;
                // `ACCOUNT UNLOCK` also clears the failed-login counter and
                // the AUTO lock: Go's `alterUserFailedLoginJSON` writes
                // `auto_account_locked: "N"`, a fresh
                // `auto_locked_last_changed`, and `failed_login_count: 0`
                // whenever the statement's `lockAccount` is `"N"`. Captured:
                // after `ALTER USER L1 ACCOUNT UNLOCK` the account reports
                // count 0 / locked N and the next correct password works.
                if !locked {
                    if let Some(locking) = record.password_locking.as_mut() {
                        locking.failed_login_count = 0;
                        locking.auto_account_locked = false;
                        locking.auto_locked_last_changed = now;
                    }
                }
                true
            }
            None => false,
        }
    }

    /// This registry's shared wall clock. Handing it out (rather than hiding
    /// it) is what lets a test move `PASSWORD_LOCK_TIME`'s and
    /// `PASSWORD EXPIRE INTERVAL`'s notion of "now" without waiting days.
    #[must_use]
    pub fn clock(&self) -> Clock {
        self.clock.clone()
    }

    /// The account's `Password_locking` object, or `None` when it has none.
    #[must_use]
    pub fn password_locking(&self, user: &str, host: &str) -> Option<PasswordLocking> {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .and_then(|record| record.password_locking)
    }

    /// The account's `Password_expired` / `Password_lifetime` /
    /// `Password_last_changed` columns, or `None` when no such account.
    #[must_use]
    pub fn password_expiry(&self, user: &str, host: &str) -> Option<PasswordExpiry> {
        self.lock()
            .get(&(user, host) as &dyn AccountRef)
            .map(|record| PasswordExpiry {
                expired: record.password_expired,
                lifetime: record.password_lifetime,
                last_changed: record
                    .password_last_changed
                    .and_then(|value| value.core_time().to_datetime(&chrono::Utc).ok())
                    .map_or(-62_135_596_800, |value| value.timestamp()),
            })
    }

    /// Publishes the stored expiry policy without treating a reload as a
    /// password change. NULL and zero TIMESTAMP remain distinct on export.
    pub(crate) fn restore_password_expiry(
        &self,
        user: &str,
        host: &str,
        expired: bool,
        lifetime: Option<i64>,
        changed: Option<tidb_datatype::Time>,
    ) {
        if let Some(record) = self.lock().get_mut(&(user, host) as &dyn AccountRef) {
            record.password_expired = expired;
            record.password_lifetime = lifetime;
            record.password_last_changed = changed;
        }
    }

    fn apply_login_policy(&self, action: LoginPolicyAction, user: &str, host: &str) -> Result<(), AccountLockout> {
        let mut guard = self.lock();
        let Some(locking) = guard
            .get_mut(&(user, host) as &dyn AccountRef)
            .and_then(|record| record.password_locking.as_mut())
        else {
            return Ok(());
        };
        action.apply(locking, user, host, self.clock.now_unix())
    }

    /// Go's `pkg/session.verifyAccountAutoLock`, run BEFORE the password is
    /// compared: an account still inside its `PASSWORD_LOCK_TIME` window
    /// reports 3955 no matter which password arrived, and an account whose
    /// window has run out is auto-unlocked here so the very next correct
    /// password works.
    ///
    /// # Errors
    /// [`AccountLockout`] when the account is auto-locked and its lock window
    /// has not elapsed.
    pub fn verify_account_auto_lock(&self, user: &str, host: &str) -> Result<(), AccountLockout> {
        let _view = self.read_view();
        self.apply_login_policy(LoginPolicyAction::Verify, user, host)
    }

    /// Go's `pkg/session.authFailedTracking` -> `userAutoAccountLocked` ->
    /// `autolockAction`: one more consecutive wrong password. The attempt
    /// that REACHES `FAILED_LOGIN_ATTEMPTS` both locks the account and
    /// reports 3955; every attempt before it only bumps the counter and lets
    /// the caller report the ordinary 1045 (captured on a
    /// `FAILED_LOGIN_ATTEMPTS 2` account: first attempt 1045, second 3955).
    ///
    /// # Errors
    /// [`AccountLockout`] when this attempt locked the account (or found it
    /// already locked behind a stale cache).
    pub fn record_failed_login(&self, user: &str, host: &str) -> Result<(), AccountLockout> {
        self.apply_login_policy(LoginPolicyAction::Failure, user, host)
    }

    /// Go's `pkg/session.authSuccessClearCount`: the password was right, so
    /// the consecutive-failure counter goes back to zero -- unless the row
    /// says the account is locked after all, in which case the correct
    /// password is refused too (captured: the right password against a locked
    /// account reports 3955, not success).
    ///
    /// # Errors
    /// [`AccountLockout`] when the account is auto-locked.
    pub fn clear_failed_login_count(&self, user: &str, host: &str) -> Result<(), AccountLockout> {
        self.apply_login_policy(LoginPolicyAction::Success, user, host)
    }

    /// Go's `UserPrivileges.CheckPasswordExpired`, run after the password
    /// verifies. Answers whether the session must start in SANDBOX mode.
    ///
    /// `default_password_lifetime` is the global variable a `NULL`
    /// `Password_lifetime` defers to. This tier does not model GLOBAL-scope
    /// sysvar persistence (see `crate::vars`), so its callers pass the
    /// unset default `0` -- meaning a `PASSWORD EXPIRE DEFAULT` account never
    /// ages out, which is exactly what Go does on a cluster nobody has set
    /// the variable on.
    ///
    /// # Errors
    /// [`PasswordExpiredLogin`] (error 1862) when the password has expired
    /// and sandbox mode is off.
    pub fn check_password_expired(
        &self,
        user: &str,
        host: &str,
        default_password_lifetime: i64,
    ) -> Result<bool, PasswordExpiredLogin> {
        let _view = self.read_view();
        let Some(expiry) = self.password_expiry(user, host) else {
            return Ok(false);
        };
        let sandbox = tidb_vardef::IS_SAND_BOX_MODE_ENABLED.load(Ordering::Relaxed);
        let aged_out = || {
            let lifetime = expiry.lifetime.unwrap_or(default_password_lifetime);
            lifetime > 0 && self.clock.now_unix() > expiry.last_changed + lifetime * SECONDS_PER_DAY
        };
        if expiry.expired || aged_out() {
            if sandbox {
                return Ok(true);
            }
            return Err(PasswordExpiredLogin);
        }
        Ok(false)
    }

    /// Go's `ErrCannotUser("DROP USER", ...)`: dropping a missing account
    /// fails unless the caller handles `IF EXISTS` itself. Returns whether
    /// the account existed (and was removed).
    #[cfg(test)]
    pub(crate) fn drop_user(&self, user: &str, host: &str) -> bool {
        let removed = {
            let mut accounts = self.lock();
            let removed = accounts
                .remove(&(user, host) as &dyn AccountRef)
                .is_some();
            self.global_priv
                .lock()
                .unwrap()
                .retain(|row| row.user != user || row.host != host);
            removed
        };
        // Go deletes the account's `mysql.db`/`mysql.tables_priv` rows in the
        // same transaction (captured: after `DROP USER`, `mysql.db` has no
        // row left for the account), so a later account recreated under the
        // same name does not inherit the old scoped grants.
        self.lock_db()
            .retain(|(row_user, row_host, _), _| row_user != user || row_host != host);
        self.lock_table()
            .retain(|(row_user, row_host, _, _), _| row_user != user || row_host != host);
        self.lock_column()
            .retain(|row| row.user != user || row.host != host);
        self.lock_dynamic()
            .remove(&(user, host) as &dyn AccountRef);
        // Go's `DROP USER`/`DROP ROLE` deletes the account's `role_edges`
        // rows in BOTH directions and every `default_roles` row naming it
        // (captured: after `DROP ROLE r1`, no edge mentions r1 and u1's
        // default-role row for r1 is gone), so no dangling grant survives to
        // be inherited by a later account of the same name.
        let account = (user.to_owned(), host.to_owned());
        let mut edges = self.lock_role_edges();
        edges.remove(&account);
        for roles in edges.values_mut() {
            roles.remove(&account);
        }
        edges.retain(|_, roles| !roles.is_empty());
        drop(edges);
        let mut defaults = self.lock_default_roles();
        defaults.remove(&account);
        for roles in defaults.values_mut() {
            roles.remove(&account);
        }
        defaults.retain(|_, roles| !roles.is_empty());
        removed
    }

    /// `GRANT <role> TO <account>`: one `mysql.role_edges` row. Go's
    /// `INSERT IGNORE` makes a repeat grant a silent no-op, and nothing
    /// rejects a self-grant or a cycle (captured: `GRANT r1 TO r1` reports
    /// OK), so neither is special-cased here -- the breadth-first walk in
    /// [`Self::find_all_user_effective_roles`] terminates on visited nodes regardless.
    pub(crate) fn grant_role(&self, role: &Account, grantee: &Account) {
        self.lock_role_edges()
            .entry(grantee.clone())
            .or_default()
            .insert(role.clone());
    }

    /// The roles granted DIRECTLY to this account, sorted. This is the set
    /// `SET ROLE ALL` activates and the one `SHOW GRANTS`'s role line prints
    /// -- Go never expands the graph for either (captured: `SET ROLE ALL` for
    /// an account holding `ra`, which itself holds `rb`, activates `ra`
    /// alone).
    #[must_use]
    pub fn granted_roles(&self, account: &Account) -> Vec<Account> {
        self.lock_role_edges()
            .get(account)
            .map(|roles| roles.iter().cloned().collect())
            .unwrap_or_default()
    }

    /// Go `MySQLPrivilege.FindRole`: whether `role` is granted directly to
    /// `account`. `SET ROLE` and `SET DEFAULT ROLE` both gate on this, which
    /// is why naming an indirectly-held role reports `ErrRoleNotGranted`
    /// (3530) rather than activating it.
    #[must_use]
    pub fn find_role(&self, account: &Account, role: &Account) -> bool {
        // Go `findRole`.
        self.log_ensure_active_user(&account.0);
        self.log_ensure_active_user(&role.0);
        let _view = self.read_view();
        !self.granted_among(account, std::slice::from_ref(role)).is_empty()
    }

    /// The ones of `roles` that Go `MySQLPrivilege.FindRole` finds granted to
    /// `account`: both the account and the role still exist.
    fn granted_among(&self, account: &Account, roles: &[Account]) -> Vec<Account> {
        let users = self.read_users();
        let Some(grantee) = exact_user(&users, &account.0, &account.1).map(|(row, _)| row.clone()) else {
            return Vec::new();
        };
        let found: Vec<(&Account, Account)> = roles
            .iter()
            .filter_map(|role| {
                let row = exact_user(&users, &role.0, &role.1)
                    .or_else(|| if role.1.is_empty() { exact_user(&users, &role.0, "%") } else { None });
                row.map(|(row, _)| (role, row.clone()))
            })
            .collect();
        drop(users);
        let edges = self.lock_role_edges();
        let Some(granted) = edges.get(&grantee) else { return Vec::new() };
        found.into_iter().filter(|(_, row)| granted.contains(row)).map(|(role, _)| role.clone()).collect()
    }

    /// Go `MySQLPrivilege.FindAllUserEffectiveRoles`: the identities whose
    /// privileges `account` actually reaches through `active` -- each active
    /// role that is really granted to `account`, plus everything reachable
    /// from those by following further role grants (breadth-first, visiting
    /// each identity once so a cycle terminates).
    ///
    /// This is deliberately NOT [`Self::granted_roles`]: activation is
    /// direct-only, but INHERITANCE through an activated role is transitive.
    #[must_use]
    pub fn find_all_user_effective_roles(&self, account: &Account, active: &[Account]) -> Vec<Account> {
        if active.is_empty() {
            return Vec::new();
        }
        let _view = self.read_view();
        let mut queue = self.granted_among(account, active);
        let edges = self.lock_role_edges();
        let mut visited: BTreeSet<Account> = BTreeSet::new();
        let mut effective = Vec::new();
        let mut head = 0;
        while head < queue.len() {
            let role = queue[head].clone();
            head += 1;
            if !visited.insert(role.clone()) {
                continue;
            }
            if let Some(inherited) = edges.get(&role) {
                queue.extend(inherited.iter().cloned());
            }
            effective.push(role);
        }
        effective
    }

    /// Go `MySQLPrivilege.getDefaultRoles`: the account's
    /// `mysql.default_roles` rows, sorted -- the roles a fresh session
    /// activates and the ones `SET ROLE DEFAULT` restores.
    #[must_use]
    pub fn default_roles(&self, account: &Account) -> Vec<Account> {
        let rows = self.lock_default_roles();
        let roles: BTreeSet<&Account> = rows
            .iter()
            .filter(|((row_user, row_host), _)| exact_match(row_user, row_host, &account.0, &account.1))
            .flat_map(|(_, roles)| roles)
            .collect();
        roles.into_iter().cloned().collect()
    }

    /// `SET DEFAULT ROLE`: replaces the account's whole `default_roles` set
    /// (Go deletes every row for the account and re-inserts, so this is a
    /// replace and never a merge). An empty set leaves no row at all, which
    /// is the `SET DEFAULT ROLE NONE` state.
    pub(crate) fn set_default_roles(&self, account: &Account, roles: &[Account]) {
        self.replace_default_roles(std::iter::once((account, roles)));
    }

    /// Atomically replaces several accounts' default-role sets.
    ///
    /// Go applies a multi-target `SET DEFAULT ROLE` in one SQL transaction,
    /// so a concurrent login or `SET ROLE DEFAULT` observes either the old
    /// batch or the new batch, never a prefix. Holding the one registry lock
    /// across every replacement gives the in-memory authority that boundary.
    pub fn replace_default_roles<'a>(
        &self,
        replacements: impl IntoIterator<Item = (&'a Account, &'a [Account])>,
    ) {
        let mut defaults = self.lock_default_roles();
        for (account, roles) in replacements {
            if roles.is_empty() {
                defaults.remove(account);
            } else {
                defaults.insert(account.clone(), roles.iter().cloned().collect());
            }
        }
    }

    /// Sets every bit in `mask`, on an account the caller has already
    /// confirmed exists (see [`Self::user_exists`]).
    pub(crate) fn grant(&self, user: &str, host: &str, mask: u64) {
        if let Some(record) = self.lock().get_mut(&(user, host) as &dyn AccountRef) {
            record.privs |= mask;
        }
    }

    /// Clears every bit in `mask`. Go's `REVOKE` on a privilege the account
    /// never had is a silent no-op, not an error.
    #[cfg(test)]
    pub(crate) fn revoke(&self, user: &str, host: &str, mask: u64) {
        if let Some(record) = self.lock().get_mut(&(user, host) as &dyn AccountRef) {
            record.privs &= !mask;
        }
    }

    /// Whether the account holds `global_priv` IN ITS OWN RIGHT, ignoring
    /// roles -- the check for a caller that has no session and therefore no
    /// active-role set.
    #[must_use]
    pub fn has_global_priv(&self, user: &str, host: &str, global_priv: PrivilegeType) -> bool {
        self.has_global_priv_mask(user, host, global_priv.bit())
    }

    fn has_global_priv_mask(&self, user: &str, host: &str, mask: u64) -> bool {
        self.exact_user_privs(user, host) & mask != 0
    }

    /// Go `MySQLPrivilege.requestVerification`'s global-scope arm: the
    /// account's own privileges OR those of every role it reaches through
    /// `active_roles`. Go checks the user's own record first and each
    /// effective role's afterwards; ORing the masks is the same answer in
    /// the same order, since a privilege held anywhere satisfies the check.
    #[must_use]
    pub fn has_global_priv_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        global_priv: PrivilegeType,
    ) -> bool {
        let _view = self.read_view();
        self.identities_for_check(user, host, active_roles)
            .into_iter()
            .any(|(role_user, role_host)| self.has_global_priv(&role_user, &role_host, global_priv))
    }

    /// The account itself followed by every role it effectively holds -- the
    /// identity list Go's `RequestVerification` walks, in Go's order (self
    /// first, then roles).
    fn identities_for_check(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
    ) -> Vec<Account> {
        let account = (user.to_owned(), host.to_owned());
        let mut identities = vec![account.clone()];
        identities.extend(self.find_all_user_effective_roles(&account, active_roles));
        identities
    }

    /// Go's `GRANT <dynamic> ON *.* TO`, which is a
    /// `REPLACE INTO mysql.global_grants` -- so re-granting a privilege the
    /// account already holds OVERWRITES its `with_grant_option` rather than
    /// ORing into it, and a plain re-grant therefore DOWNGRADES a previously
    /// grantable privilege.
    pub(crate) fn grant_dynamic(&self, user: &str, host: &str, name: &str, with_grant: bool) {
        self.lock_dynamic()
            .entry((user.to_owned(), host.to_owned()))
            .or_default()
            .insert(go_to_upper(name), with_grant);
    }

    /// Go `MySQLPrivilege.HasExplicitlyGrantedDynamicPrivilege`: whether the
    /// account holds this DYNAMIC privilege as its own `global_grants` row,
    /// with no SUPER fallback. `with_grant` additionally requires the row's
    /// `with_grant_option`.
    #[must_use]
    pub fn has_explicitly_granted_dynamic_privilege(
        &self,
        user: &str,
        host: &str,
        name: &str,
        with_grant: bool,
    ) -> bool {
        let name = go_to_upper(name);
        self.lock_dynamic()
            .iter()
            .filter(|((row_user, row_host), _)| exact_match(row_user, row_host, user, host))
            .filter_map(|(_, privs)| privs.get(&name))
            .any(|grantable| !with_grant || *grantable)
    }

    /// Go `MySQLPrivilege.RequestDynamicVerification` -- the check every
    /// consumer of a DYNAMIC privilege actually runs.
    ///
    /// The rule is: an explicit `global_grants` row satisfies it, and
    /// FAILING THAT, SUPER does. Go keeps that fallback deliberately ("the
    /// SUPER privilege also has all DYNAMIC privileges granted to it ...
    /// otherwise tasks such as BACKUP and ROLE_ADMIN will start to fail").
    /// SEM is the one exception: a `RESTRICTED_*` privilege must then be an
    /// explicit row and cannot fall through to SUPER.
    ///
    /// `with_grant` mirrors Go: the explicit row must itself be grantable,
    /// and the SUPER fallback additionally requires `GRANT OPTION`.
    #[must_use]
    pub fn request_dynamic_verification(&self, user: &str, host: &str, name: &str, with_grant: bool) -> bool {
        let name = go_to_upper(name);
        if self.has_explicitly_granted_dynamic_privilege(user, host, &name, with_grant) {
            return true;
        }
        if tidb_sem_compat::is_enabled()
            && tidb_sem_compat::is_restricted_privilege(&name)
        {
            return false;
        }
        if with_grant && !self.has_global_priv(user, host, tidb_mysql::GrantPriv) {
            return false;
        }
        self.has_global_priv(user, host, tidb_mysql::SuperPriv)
    }

    /// Go `MySQLPrivilege.RequestDynamicVerification(activeRoles, ...)`: each
    /// step asks the account and its effective roles together, so the
    /// explicit row, `GRANT OPTION` and SUPER may come from different roles.
    #[must_use]
    pub fn has_dynamic_priv_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        name: &str,
        with_grant: bool,
    ) -> bool {
        let _view = self.read_view();
        let name = go_to_upper(name);
        if self.has_explicitly_granted_dynamic_privilege_with_roles(user, host, active_roles, &name, with_grant) {
            return true;
        }
        if tidb_sem_compat::is_enabled()
            && tidb_sem_compat::is_restricted_privilege(&name)
        {
            return false;
        }
        if with_grant && !self.has_global_priv_with_roles(user, host, active_roles, tidb_mysql::GrantPriv) {
            return false;
        }
        self.has_global_priv_with_roles(user, host, active_roles, tidb_mysql::SuperPriv)
    }

    /// Go `MySQLPrivilege.HasExplicitlyGrantedDynamicPrivilege(activeRoles,
    /// user, host, ...)`: the account's own `global_grants` row or one of
    /// its effective roles', with no SUPER fallback.
    #[must_use]
    pub fn has_explicitly_granted_dynamic_privilege_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        name: &str,
        with_grant: bool,
    ) -> bool {
        let _view = self.read_view();
        self.identities_for_check(user, host, active_roles)
            .into_iter()
            .any(|(role_user, role_host)| {
                self.has_explicitly_granted_dynamic_privilege(&role_user, &role_host, name, with_grant)
            })
    }

    /// Go `UserPrivileges.RequestVerificationWithUser`: whether `user`, a
    /// view's definer, holds any of the privileges of `privilege`, with its
    /// default roles active. It asks the grants alone: neither the security
    /// enhanced mode nor an extension's access check.
    #[must_use]
    pub fn request_verification_with_user(
        &self,
        db: &str,
        table: &str,
        column: &str,
        privilege: tidb_mysql::PrivilegeType,
        user: &tidb_parser::auth::UserIdentity,
    ) -> bool {
        if user.username.is_empty() && user.hostname.is_empty()
            || db.go_equal_fold("information_schema")
            || privilege == tidb_mysql::UsagePriv
        {
            return true;
        }
        let ((name, host), roles) = self.resolve_user_for_verification(user);
        self.has_priv_mask_with_roles(&name, &host, &roles, db, table, privilege.0)
            || self.has_column_priv_mask_with_roles(&name, &host, &roles, db, table, column, privilege.0)
    }

    /// Go `UserPrivileges.RequestDynamicVerificationWithUser`: whether another
    /// user holds a dynamic privilege, with its default roles active.
    #[must_use]
    pub fn request_dynamic_verification_with_user(
        &self,
        priv_name: &str,
        grantable: bool,
        user: &tidb_parser::auth::UserIdentity,
    ) -> bool {
        let ((name, host), roles) = self.resolve_user_for_verification(user);
        self.has_dynamic_priv_with_roles(&name, &host, &roles, priv_name, grantable)
    }

    /// Sets every bit in `mask` on the account's `(database)` row, creating
    /// the row if this is its first DB-scope grant (Go's `checkAndInitDBPriv`
    /// inserting a fresh `mysql.DB` row before `grantDBLevel` sets bits on
    /// it).
    pub(crate) fn grant_db(&self, user: &str, host: &str, database: &str, mask: u64) {
        let mut rows = self.lock_db();
        let key = Self::db_row_key(&rows, user, host, database);
        *rows.entry(key).or_insert(0) |= mask;
    }

    /// Go's `dbUserExists`: whether this account has a `mysql.DB` row for
    /// `database` at all (any privilege, even zero after later revokes).
    #[must_use]
    pub fn db_user_exists(&self, user: &str, host: &str, database: &str) -> bool {
        let rows = self.lock_db();
        rows.contains_key(&Self::db_row_key(&rows, user, host, database))
    }

    /// Clears every bit in `mask` on the account's `(database)` row. Go's
    /// `revokeOneUser` requires the row to already exist (checked by the
    /// caller via [`Self::db_grant_row_exists`]); clearing a bit the row
    /// never had is a silent no-op, matching global-scope `revoke`. Go's
    /// `revokeDBPriv` then deletes the row once every privilege and the
    /// grant option are `'N'`, so a later REVOKE finds no grant. `USAGE`
    /// (an empty mask) changes nothing: Go's `revokePriv` returns before
    /// `revokeDBPriv` for it, leaving even an empty row in place.
    #[cfg(test)]
    pub(crate) fn revoke_db(&self, user: &str, host: &str, database: &str, mask: u64) {
        if mask == 0 {
            return;
        }
        let mut rows = self.lock_db();
        let key = Self::db_row_key(&rows, user, host, database);
        if let Some(privs) = rows.get_mut(&key) {
            *privs &= !mask;
            if *privs == 0 {
                rows.remove(&key);
            }
        }
    }

    /// Sets every bit in `mask` on the account's `(database, table)` row,
    /// creating the row if this is its first TABLE-scope grant (Go's
    /// `checkAndInitTablePriv`).
    pub(crate) fn grant_table(&self, user: &str, host: &str, database: &str, table: &str, mask: u64) {
        let mut rows = self.lock_table();
        let key = Self::table_row_key(&rows, user, host, database, table);
        *rows.entry(key).or_insert(0) |= mask;
    }

    /// Go's `tableUserExists`: whether this account has a
    /// `mysql.Tables_priv` row for `(database, table)` at all.
    #[must_use]
    pub fn table_user_exists(
        &self,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
    ) -> bool {
        let rows = self.lock_table();
        rows.contains_key(&Self::table_row_key(&rows, user, host, database, table))
    }

    /// Go `MySQLPrivilege.RequestVerification` for a statement that names one
    /// table: the privilege is held when the account's *global*, *database*
    /// or *table* scope carries it.
    ///
    /// Go walks the same three scopes in that order and returns on the first
    /// that grants the privilege, so ORing the masks is the same answer. A
    /// wider scope subsuming a narrower one is the whole point: `GRANT SELECT
    /// ON *.*` satisfies a check on `db.t` without any `mysql.tables_priv`
    /// row.
    ///
    /// Column scope is deliberately not consulted: Go passes an empty column
    /// for a whole-table request, and a column-scope grant never satisfies
    /// one.
    #[must_use]
    pub fn has_table_priv(
        &self,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
        global_priv: PrivilegeType,
    ) -> bool {
        self.has_priv_mask(user, host, database, table, global_priv.bit())
    }

    /// [`Self::has_table_priv`] for a MASK rather than a single privilege --
    /// Go passes `mysql.PrivilegeType` everywhere, and a multi-bit value
    /// means "ANY of these", because every scope arm tests `priv & mask > 0`.
    ///
    /// `SHOW TABLES` (`mysql.AllPrivMask &^ mysql.CreateTMPTablePriv`) and
    /// every `information_schema` retriever (`mysql.AllPrivMask`, or
    /// `mysql.AllColumnPrivs` for `COLUMNS`) ask exactly this question, which
    /// is why the single-privilege form is now the one-bit case of it rather
    /// than a second implementation.
    #[must_use]
    pub fn has_priv_mask(
        &self,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
        mask: u64,
    ) -> bool {
        self.exact_user_privs(user, host) & mask != 0
            || self.match_db(user, host, database) & mask != 0
            || self.match_tables(user, host, database, table) & mask != 0
    }

    /// Go `MySQLPrivilege.RequestVerification`'s last step, `MatchColumns`
    /// over the account and every role it reaches: a `mysql.columns_priv`
    /// grant on `column` of `database`.`table`. "`SELECT COUNT(*) ...`
    /// requires a column-level SELECT privilege of any column", which the
    /// column `*` asks for.
    #[must_use]
    pub fn has_column_priv_mask_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        database: &str,
        table: &str,
        column: &str,
        mask: u64,
    ) -> bool {
        let _view = self.read_view();
        // Go `MatchColumns` returns the first matching row in record order.
        let matches = |user: &str, host: &str| {
            self.lock_column()
                .iter()
                .filter(|row| {
                    row.user == user
                        && host_matches(&row.host, host)
                        && row.database.go_equal_fold(database)
                        && row.table.go_equal_fold(table)
                        && (row.column.go_equal_fold(column)
                            || column == "*" && row.privs & tidb_mysql::SelectPriv.0 != 0)
                })
                .min_by(|left, right| {
                    compare_host(&left.host, &right.host)
                        .then_with(|| left.database.cmp(&right.database))
                        .then_with(|| left.table.cmp(&right.table))
                        .then_with(|| left.column.cmp(&right.column))
                })
                .is_some_and(|row| row.privs & mask != 0)
        };
        matches(user, host)
            || self
                .identities_for_check(user, host, active_roles)
                .into_iter()
                .skip(1)
                .any(|(role_user, role_host)| matches(&role_user, &role_host))
    }

    /// [`Self::has_priv_mask`] over the account and every role it reaches.
    #[must_use]
    pub fn has_priv_mask_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        database: &str,
        table: &str,
        mask: u64,
    ) -> bool {
        let _view = self.read_view();
        // The account itself is the first identity Go checks; only a miss
        // needs the roles it holds.
        self.has_priv_mask(user, host, database, table, mask)
            || self.identities_for_check(user, host, active_roles)
                .into_iter()
                .skip(1)
                .any(|(role_user, role_host)| {
                    self.has_priv_mask(&role_user, &role_host, database, table, mask)
                })
    }

    /// The account's `mysql.global_priv` `ssl_type` -- what its `REQUIRE`
    /// clause demands of a connection. An unknown account answers
    /// [`SslType::None`], which is what Go's `matchGlobalPriv` returning
    /// `nil` means: `checkSSL` is not even called.
    #[must_use]
    pub fn ssl_type(&self, user: &str, host: &str) -> SslType {
        let rows = self.global_priv.lock().unwrap();
        let Some(row) = rows.iter().find(|row| row.user == user && row.host == host) else {
            return SslType::None;
        };
        global_ssl_type(&row.priv_json).unwrap_or(SslType::Specified)
    }

    /// Retains the complete durable table, including unrecognized policy fields.
    pub fn load_global_priv(&self, rows: Vec<crate::loaded::LoadedGlobalPriv>) {
        *self.global_priv.lock().unwrap() = rows;
    }

    /// Exports the same table used by reload and admission.
    pub fn global_priv_rows(&self) -> Vec<crate::loaded::LoadedGlobalPriv> {
        self.global_priv.lock().unwrap().clone()
    }

    /// Checks the independently matched global_priv host pattern, as Go does.
    pub fn admits_account_tls(
        &self,
        user: &str,
        host: &str,
        is_tls: bool,
        verified_client: bool,
    ) -> bool {
        let _view = self.read_view();
        self.admits_account_tls_peer(user, host, is_tls, verified_client, None)
    }

    /// Compares specified properties only with evidence from a verified socket.
    pub fn admits_account_tls_peer(
        &self,
        user: &str,
        host: &str,
        is_tls: bool,
        verified_client: bool,
        peer: Option<&TlsPeerIdentity>,
    ) -> bool {
        let _view = self.read_view();
        // Go `matchGlobalPriv`.
        let row = self
            .global_priv
            .lock()
            .unwrap()
            .iter()
            .filter(|row| row.user == user && host_matches(&row.host, host))
            .min_by(|left, right| compare_host(&left.host, &right.host))
            .cloned();
        row.is_none_or(|row| check_ssl(&row, is_tls, verified_client, peer))
    }

    // The caller holds the user lock through publication/retirement.
    /// REQUIRE replaces the entire raw policy while holding the account owner.
    #[cfg(test)]
    pub(crate) fn set_tls_policy(&self, user: &str, host: &str, json: &str) {
        let accounts = self.lock();
        if accounts.contains_key(&(user, host) as &dyn AccountRef) {
            self.store_tls_policy(user, host, json.to_owned());
        }
    }

    fn store_tls_policy(&self, user: &str, host: &str, json: String) {
        let mut rows = self.global_priv.lock().unwrap();
        if let Some(row) = rows
            .iter_mut()
            .find(|row| row.user == user && row.host == host)
        {
            row.priv_json = json;
        } else {
            rows.push(crate::loaded::LoadedGlobalPriv {
                user: user.into(),
                host: host.into(),
                priv_json: json,
            });
        }
    }

    /// Go `MySQLPrivilege.DBIsVisible` (`cache.go` around line 1693): whether
    /// a schema appears in this account's `SHOW DATABASES`, and whether
    /// `USE`/`SHOW TABLES`/`SHOW CREATE DATABASE`/`SHOW TABLE STATUS` may
    /// name it at all.
    ///
    /// This is deliberately NOT [`Self::has_priv_mask`]: Go walks a DIFFERENT
    /// and WIDER set of evidence, in this order, and the difference is
    /// observable --
    ///
    /// 1. a GLOBAL privilege inside `globalDBVisible` (which excludes
    ///    `LOCK TABLES` and every server-admin privilege, so `GRANT PROCESS
    ///    ON *.*` alone shows no schema);
    /// 2. global `PROCESS` for `metrics_schema` only;
    /// 3. `information_schema`, visible to everyone;
    /// 4. any nonzero `mysql.db` row;
    /// 5. any `mysql.tables_priv` row in the schema, whatever the table; and
    /// 6. any `mysql.columns_priv` row in the schema.
    ///
    /// Steps 5 and 6 are why a single-column grant makes its schema appear in
    /// `SHOW DATABASES` while `information_schema.schemata` -- which asks
    /// `has_priv_mask` at schema scope instead -- still hides it. Both are
    /// measured against Go.
    #[must_use]
    pub fn db_is_visible(&self, user: &str, host: &str, database: &str) -> bool {
        self.db_is_visible_with(self.match_user(user, host), user, host, database)
    }

    /// Go `MySQLPrivilege.dbIsVisible`, of an account whose global
    /// privileges are `global`.
    fn db_is_visible_with(&self, global: u64, user: &str, host: &str, database: &str) -> bool {
        if global & global_db_visible() != 0 {
            return true;
        }
        if global & tidb_mysql::ProcessPriv.bit() != 0
            && database.go_equal_fold("metrics_schema")
        {
            return true;
        }
        if database.go_equal_fold("information_schema") {
            return true;
        }
        if self.match_db(user, host, database) != 0 {
            return true;
        }
        // Go compares the names of these rows with `strings.EqualFold`; they
        // are not patterns.
        let scoped = |row_user: &str, row_host: &str, row_database: &str| {
            row_user == user
                && host_matches(row_host, host)
                && row_database.go_equal_fold(database)
        };
        if self
            .lock_table()
            .iter()
            .any(|((row_user, row_host, row_database, _), privs)| {
                scoped(row_user, row_host, row_database) && *privs != 0
            })
        {
            return true;
        }
        self.lock_column()
            .iter()
            .any(|row| scoped(&row.user, &row.host, &row.database) && row.privs != 0)
    }

    /// [`Self::db_is_visible`] over the account and every role it reaches:
    /// the grants' half of [`crate::UserPrivileges::db_is_visible`].
    pub(crate) fn db_is_visible_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        database: &str,
    ) -> bool {
        let _view = self.read_view();
        self.identities_for_check(user, host, active_roles)
            .into_iter()
            .any(|(role_user, role_host)| {
                let global = self.exact_user_privs(&role_user, &role_host);
                self.db_is_visible_with(global, &role_user, &role_host, database)
            })
    }

    /// [`Self::has_table_priv`] over the account and every role it reaches,
    /// which is the identity list Go's `RequestVerification` walks.
    #[must_use]
    pub fn has_table_priv_with_roles(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        database: &str,
        table: &str,
        global_priv: PrivilegeType,
    ) -> bool {
        let _view = self.read_view();
        self.identities_for_check(user, host, active_roles)
            .into_iter()
            .any(|(role_user, role_host)| {
                self.has_table_priv(&role_user, &role_host, database, table, global_priv)
            })
    }

    /// Sets every bit in `mask` on the account's `(database, table, column)`
    /// row, appending the row if this is that column's first grant (Go's
    /// `checkAndInitColumnPriv` followed by `grantColumnLevel`).
    ///
    /// A `mask` of zero appends nothing: Go does insert an empty
    /// `mysql.Columns_priv` row for `GRANT USAGE (a)`, but `showGrants` skips
    /// a row with no privilege bit, so the row is unobservable (captured:
    /// `GRANT USAGE (a) ON cg.t` leaves `SHOW GRANTS` unchanged while
    /// `mysql.columns_priv` gains a row with an empty `Column_priv`).
    /// Not storing it removes the empty-row case instead of special-casing it
    /// everywhere it would otherwise have to be filtered out.
    pub fn grant_column(
        &self,
        user: &str,
        host: &str,
        database: &str,
        table: &str,
        column: &str,
        mask: u64,
    ) {
        if mask == 0 {
            return;
        }
        let mut rows = self.lock_column();
        if let Some(row) = rows.iter_mut().find(|row| {
            row.user == user
                && row.host == host
                && row.database.go_equal_fold(database)
                && row.table.go_equal_fold(table)
                && row.column.go_equal_fold(column)
        }) {
            row.privs |= mask;
            return;
        }
        rows.push(ColumnPrivRecord {
            user: user.to_owned(),
            host: host.to_owned(),
            database: database.to_owned(),
            table: table.to_owned(),
            column: column.to_owned(),
            privs: mask,
        });
    }

    /// Go `MySQLPrivilege.showGrants`: `None` when the account has no grant
    /// row at all (Go's `ErrNonexistingGrant`), `Some` with the newline-joined
    /// lines otherwise.
    ///
    /// `active_roles` is the session's active-role set for a `SHOW GRANTS`
    /// about the session's own account (and the `USING` list otherwise); the
    /// privileges of every role reachable through it are MERGED into the
    /// account's own lines, printed under the ACCOUNT's name (captured: with
    /// a role holding `SELECT ON roledb.*` active, `SHOW GRANTS` prints
    /// ``GRANT SELECT ON `roledb`.* TO 'u1'@'%'``). Pass an empty slice for
    /// `SHOW GRANTS FOR <other account>`, which merges nothing.
    #[must_use]
    pub fn show_grants(
        &self,
        user: &str,
        host: &str,
        active_roles: &[Account],
        sql_mode: tidb_mysql::SqlMode,
    ) -> Option<String> {
        let _view = self.read_view();
        if !self.user_exists(user, host) {
            return None;
        }
        // Every identity whose rows fold into this output. Go reads the
        // account's own row and each effective role's, ORing the masks.
        let quote = |value: &str| {
            String::from_utf8(tidb_stringutil::escape(value.as_bytes(), sql_mode))
                .expect("quoting UTF-8 preserves UTF-8")
        };
        // Go `formatAccountName`: user and host each escaped as an
        // identifier under the session's SQL mode, as roles are.
        let account = format!("{}@{}", quote(user), quote(host));
        let identities = self.identities_for_check(user, host, active_roles);
        let owns = |row_user: &str, row_host: &str| {
            identities
                .iter()
                .any(|(id_user, id_host)| id_user == row_user && id_host == row_host)
        };

        let global_line = {
            let guard = self.lock();
            let privs = identities
                .iter()
                .filter_map(|key| guard.get(key))
                .fold(0u64, |mask, record| mask | record.privs);
            let priv_text = if privs & !tidb_mysql::GrantPriv.bit() == all_privs_mask() {
                "ALL PRIVILEGES".to_owned()
            } else {
                priv_list(privs, tidb_mysql::ALL_GLOBAL_PRIVS)
            };
            format!(
                "GRANT {priv_text} ON *.* TO {account}{}",
                grant_option_suffix(privs)
            )
        };

        // DB-scope lines: Go's showGrants sorts these lexically by the
        // formatted `GRANT ... ON db.* ...` string (captured: a grant on
        // `aaadb` prints before one on `db1`, even though `db1` was granted
        // first) -- not insertion order, not plain DB-name order.
        //
        // Rows of the account and of every effective role are merged PER
        // DATABASE before formatting (Go's `dbPrivTable` map), so a database
        // granted to both prints one line carrying the union.
        let mut db_masks: BTreeMap<String, u64> = BTreeMap::new();
        for ((row_user, row_host, database), privs) in self.lock_db().iter() {
            if owns(row_user, row_host) {
                *db_masks.entry(database.clone()).or_insert(0) |= *privs;
            }
        }
        let mut db_lines: Vec<String> = db_masks
            .into_iter()
            .filter(|(_, privs)| *privs != 0)
            .map(|(database, privs)| {
                let database = quote(&database);
                let priv_text = if privs & !tidb_mysql::GrantPriv.bit() == all_db_privs_mask() {
                    "ALL PRIVILEGES".to_owned()
                } else {
                    priv_list(privs, tidb_mysql::ALL_DB_PRIVS)
                };
                format!(
                    "GRANT {priv_text} ON {database}.* TO {account}{}",
                    grant_option_suffix(privs)
                )
            })
            .collect();
        db_lines.sort_unstable();

        // An all-zero row prints NOTHING at DB and TABLE scope -- Go emits a
        // line only when the privilege list is non-empty, or (the USAGE
        // special case) when the only bit left is `GRANT OPTION`. Such rows
        // are ordinary: `REVOKE`ing the last privilege keeps the row, and a
        // column-only grant creates an empty TABLE row on the way past
        // (captured: after `REVOKE SELECT ON cg.*` plus `REVOKE SELECT ON
        // cg.t`, `SHOW GRANTS` reports the global USAGE line alone).
        //
        // TABLE-scope lines: same lexical-sort rule as DB-scope.
        let mut table_masks: BTreeMap<(String, String), u64> = BTreeMap::new();
        for ((row_user, row_host, database, table), privs) in self.lock_table().iter() {
            if owns(row_user, row_host) {
                *table_masks
                    .entry((database.clone(), table.clone()))
                    .or_insert(0) |= *privs;
            }
        }
        let mut table_lines: Vec<String> = table_masks
            .into_iter()
            .filter(|(_, privs)| *privs != 0)
            .map(|((database, table), privs)| {
                let database = quote(&database);
                let table = quote(&table);
                let priv_text = if privs & !tidb_mysql::GrantPriv.bit() == all_table_privs_mask()
                {
                    "ALL PRIVILEGES".to_owned()
                } else {
                    priv_list(privs, tidb_mysql::ALL_TABLE_PRIVS)
                };
                format!(
                    "GRANT {priv_text} ON {database}.{table} TO {account}{}",
                    grant_option_suffix(privs)
                )
            })
            .collect();
        table_lines.sort_unstable();

        // COLUMN-scope lines: one line per `db`.`table`, listing every
        // column privilege the account holds there. They form their own
        // block AFTER the table lines and are sorted lexically within it,
        // so a table carrying both table-level and column-level privileges
        // prints two separate lines (captured: `GRANT SELECT,UPDATE ON
        // `cg`.`t`` followed by ``GRANT INSERT(a) ON `cg`.`t``).
        //
        // Within a line the privileges follow `ALL_COLUMN_PRIVS` order and
        // each carries its own parenthesised column list in ROW order (Go
        // appends `record.ColumnName` while walking the account's
        // `columnsPriv` slice), joined with `", "`. There is no space
        // between the privilege name and its `(`.
        let mut column_groups: BTreeMap<(String, String), Vec<(String, u64)>> = BTreeMap::new();
        for row in self.lock_column().iter() {
            // Go `collectColumnGrant` matches the record's host pattern.
            let matched = identities
                .iter()
                .any(|(user, host)| row.user == *user && host_matches(&row.host, host));
            if matched {
                column_groups
                    .entry((row.database.clone(), row.table.clone()))
                    .or_default()
                    .push((row.column.clone(), row.privs));
            }
        }
        let mut column_lines: Vec<String> = column_groups
            .into_iter()
            .filter_map(|((database, table), columns)| {
                let database = quote(&database);
                let table = quote(&table);
                let groups: Vec<String> = tidb_mysql::ALL_COLUMN_PRIVS
                    .iter()
                    .filter_map(|priv_| {
                        let named: Vec<&str> = columns
                            .iter()
                            .filter(|(_, privs)| privs & priv_.bit() != 0)
                            .map(|(column, _)| column.as_str())
                            .collect();
                        (!named.is_empty())
                            .then(|| format!("{}({})", priv_.print_name(), named.join(", ")))
                    })
                    .collect();
                (!groups.is_empty()).then(|| {
                    format!(
                        "GRANT {} ON {database}.{table} TO {account}",
                        groups.join(", ")
                    )
                })
            })
            .collect();
        column_lines.sort_unstable();

        // DYNAMIC lines close the output, AFTER every static scope (captured:
        // global, then `db`.*, then `db`.`t`, then dynamic). Go emits at most
        // two of them -- one for the non-grantable privileges and one for the
        // grantable ones -- each an alphabetically sorted, comma-joined list
        // on `*.*`, with the grantable line carrying the usual
        // ` WITH GRANT OPTION` suffix. An account with no dynamic row emits
        // neither, and the `GRANT USAGE ON *.*` global line is printed
        // regardless (captured: a dynamic-only account shows both).
        //
        // The ROLE line sits between the static scopes and the dynamic ones
        // (captured, and Go's `showGrants` appends it right after the
        // column-scope block). It lists the roles granted DIRECTLY to the
        // account -- all of them, active or not -- sorted by their printed
        // `formatAccountName` text and joined with `", "`.
        let mut role_names: Vec<String> = self
            .granted_roles(&(user.to_owned(), host.to_owned()))
            .into_iter()
            .map(|(role, role_host)| format!("{}@{}", quote(&role), quote(&role_host)))
            .collect();
        role_names.sort_unstable();
        let role_line = (!role_names.is_empty())
            .then(|| format!("GRANT {} TO {account}", role_names.join(", ")));

        // A role's DYNAMIC privileges merge into the account's own dynamic
        // lines. Go keeps an already-grantable entry rather than letting a
        // non-grantable inherited one clobber it, so the account's own row
        // is written first and a role only fills in what is missing or
        // upgrades a non-grantable entry.
        let mut merged: BTreeMap<String, bool> = BTreeMap::new();
        {
            let dynamic = self.lock_dynamic();
            for key in &identities {
                let Some(privs) = dynamic.get(key) else {
                    continue;
                };
                for (name, with_grant) in privs {
                    match merged.get(name) {
                        Some(true) => {}
                        _ => {
                            merged.insert(name.clone(), *with_grant);
                        }
                    }
                }
            }
        }
        let mut plain: Vec<String> = Vec::new();
        let mut grantable: Vec<String> = Vec::new();
        for (name, with_grant) in merged {
            if with_grant {
                grantable.push(name);
            } else {
                plain.push(name);
            }
        }
        let mut dynamic_lines = Vec::new();
        if !plain.is_empty() {
            dynamic_lines.push(format!(
                "GRANT {} ON *.* TO {account}",
                plain.join(",")
            ));
        }
        if !grantable.is_empty() {
            dynamic_lines.push(format!(
                "GRANT {} ON *.* TO {account} WITH GRANT OPTION",
                grantable.join(",")
            ));
        }

        let mut lines = Vec::with_capacity(
            2 + db_lines.len() + table_lines.len() + column_lines.len() + dynamic_lines.len(),
        );
        lines.push(global_line);
        lines.extend(db_lines);
        lines.extend(table_lines);
        lines.extend(column_lines);
        lines.extend(role_line);
        lines.extend(dynamic_lines);
        Some(lines.join("\n"))
    }

    /// Go `MySQLPrivilege.UserPrivilegesTable`'s dynamic half: one
    /// `(grantee, privilege_name, is_grantable)` triple per
    /// `mysql.global_grants` row of `(user, host)`.
    #[must_use]
    pub fn dynamic_priv_rows(&self, user: &str, host: &str) -> Vec<(String, bool)> {
        self.lock_dynamic()
            .get(&(user, host) as &dyn AccountRef)
            .into_iter()
            .flatten()
            .map(|(name, grantable)| (name.clone(), *grantable))
            .collect()
    }

    /// Every account's global privilege mask, for
    /// `information_schema.USER_PRIVILEGES`'s static half.
    #[must_use]
    pub fn global_priv_masks(&self) -> Vec<((String, String), u64)> {
        self.lock()
            .iter()
            .map(|(key, record)| (key.clone(), record.privs))
            .collect()
    }

    /// The `(user, host)` of every account holding at least one DYNAMIC
    /// privilege, for `information_schema.USER_PRIVILEGES`'s dynamic half.
    #[must_use]
    pub fn accounts_with_dynamic_privs(&self) -> Vec<(String, String)> {
        self.lock_dynamic().keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::database_matches;
    use crate::{PrivilegeRegistry, PrivilegeTypeExt};

    /// Go `dbRecord.match` and `baseRecord.match`: a stored database name is
    /// a LIKE pattern, a stored host is a pattern in every grant table, and
    /// only the first matching row in record order counts.
    #[test]
    fn grants_match_by_database_and_host_pattern() {
        let registry = PrivilegeRegistry::default();
        let select = tidb_mysql::SelectPriv.bit();
        let insert = tidb_mysql::InsertPriv.bit();
        assert!(registry.create_user("u", "127.0.0.1", ""));
        assert!(registry.create_user("u", "%", ""));
        registry.grant_db("u", "127.0.0.1", r"a08\_x1", select);
        registry.grant_db("u", "%", "wild%", select);
        registry.grant_table("u", "%", "td", "t", select);
        registry.grant_column("u", "%", "cd", "t", "a", select);
        registry.grant_dynamic("u", "%", "BACKUP_ADMIN", false);
        let may = |db: &str, mask| registry.has_priv_mask("u", "127.0.0.1", db, "t", mask);
        assert!(may("a08_x1", select) && may("A08_X1", select));
        assert!(!may("a08yx1", select));
        assert!(may("wildcat", select) && may("td", select) && !may("tdx", select));
        assert!(registry.has_column_priv_mask_with_roles("u", "127.0.0.1", &[], "cd", "t", "a", select));
        // Go `HasExplicitlyGrantedDynamicPrivilege` reads the account's own rows.
        assert!(!registry.request_dynamic_verification("u", "127.0.0.1", "backup_admin", false));
        assert!(registry.request_dynamic_verification("u", "%", "backup_admin", false));
        for db in ["a08_x1", "wildcat", "td", "cd"] {
            assert!(registry.db_is_visible("u", "127.0.0.1", db), "{db}");
        }
        assert!(!registry.db_is_visible("u", "127.0.0.1", "other"));
        // The more specific host's row hides the one granted to every host.
        registry.grant_db("u", "127.0.0.1", "wildcat", insert);
        assert!(may("wildcat", insert) && !may("wildcat", select));
    }

    /// Go `matchIdentity`: the most specific host pattern of the user wins;
    /// the names of an address are asked for only when it matches no row.
    #[test]
    fn a_login_matches_the_most_specific_host() {
        let accounts = |hosts: &[&str]| {
            let registry = PrivilegeRegistry::default();
            for host in hosts {
                registry.create_user("alice", host, "");
            }
            registry
        };
        let no_lookup = |_: &str| -> Vec<String> { panic!("no name is looked up") };
        let host_of = |registry: &PrivilegeRegistry, host: &str| {
            registry.match_identity("alice", host, false, no_lookup).map(|(_, host)| host)
        };
        let all = accounts(&["%", "192.168.1.%", "192.168.1.1", "localhost", "10.0.0.0/255.255.255.0"]);
        for (host, row) in [
            ("192.168.1.1", "192.168.1.1"),
            ("192.168.1.2", "192.168.1.%"),
            ("127.0.0.1", "localhost"),
            ("10.0.0.7", "10.0.0.0/255.255.255.0"),
            ("8.8.8.8", "%"),
        ] {
            assert_eq!(host_of(&all, host).as_deref(), Some(row), "{host}");
        }
        for (pattern, host, matches) in
            [("db_", "db1", true), ("db_", "db12", false), (r"db\_%", "db_name", true), (r"db\_%", "dbXname", false)]
        {
            let one = accounts(&[pattern]);
            assert_eq!(one.match_identity("alice", host, true, no_lookup).is_some(), matches, "{pattern} {host}");
        }

        let named = accounts(&["db.example"]);
        let names = |_: &str| vec!["other.example".to_owned(), "db.example".to_owned()];
        assert_eq!(
            named.match_identity("alice", "203.0.113.7", false, names),
            Some(("alice".to_owned(), "db.example".to_owned()))
        );
        assert_eq!(named.match_identity("alice", "203.0.113.7", false, |_| Vec::new()), None);
        assert_eq!(named.match_identity("alice", "203.0.113.7", true, no_lookup), None);
        assert_eq!(named.match_identity("alice", "localhost", false, no_lookup), None);
        assert_eq!(named.match_identity("bob", "203.0.113.7", false, no_lookup), None);
    }

    #[test]
    fn database_matching_folds_non_ascii_like_go_strings_to_upper() {
        assert!(database_matches("ТЕ%", "тест"));
    }

    /// Go swaps one immutable privilege image per reload, so a check never
    /// sees half of one: here access moves between a direct db grant and a
    /// role's grant on every reload, and a concurrent check must keep
    /// answering "allowed".
    #[test]
    fn a_reload_is_never_seen_half_applied() {
        let image = |through_role: bool| {
            let registry = PrivilegeRegistry::default();
            registry.create_user("u", "%", "");
            registry.create_user("r", "%", "");
            if through_role {
                registry.grant_db("r", "%", "app", tidb_mysql::SelectPriv.mask());
                registry.grant_role(
                    &("r".to_owned(), "%".to_owned()),
                    &("u".to_owned(), "%".to_owned()),
                );
            } else {
                registry.grant_db("u", "%", "app", tidb_mysql::SelectPriv.mask());
            }
            registry
        };
        let live = image(false);
        let roles = [("r".to_owned(), "%".to_owned())];
        let stop = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reloader = {
            let live = live.clone();
            let stop = std::sync::Arc::clone(&stop);
            std::thread::spawn(move || {
                let mut through_role = true;
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    live.replace_from(&image(through_role));
                    through_role = !through_role;
                }
            })
        };
        for _ in 0..20_000 {
            assert!(live.has_table_priv_with_roles(
                "u",
                "%",
                &roles,
                "app",
                "t",
                tidb_mysql::SelectPriv
            ));
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        reloader.join().unwrap();
    }
}

// Broken JSON denies login as in checkSSL. Unknown numeric policies fail closed
// rather than propagating Go's panic into Rust authentication.
fn global_ssl_type(json: &str) -> Option<SslType> {
    if json.is_empty() {
        return Some(SslType::None);
    }
    let fields: GlobalPrivJsonFields = serde_json::from_str(json).ok()?;
    let object = fields.0;
    for key in ["ssl_cipher", "x509_issuer", "x509_subject", "san"] {
        if object
            .get(key)
            .is_some_and(|value| !value.is_null() && !value.is_string())
        {
            return None;
        }
    }
    if let Some(san) = object
        .get("san")
        .and_then(serde_json::Value::as_str)
        .filter(|san| !san.is_empty())
    {
        parse_and_check_san(san).ok()?;
    }
    match object.get("ssl_type").map_or(Some(0), |value| {
        if value.is_null() {
            Some(0)
        } else {
            value.as_i64()
        }
    })? {
        -1 | 0 => Some(SslType::None),
        1 => Some(SslType::Any),
        2 => Some(SslType::X509),
        3 => Some(SslType::Specified),
        _ => None,
    }
}

// encoding/json matches tagged struct fields case-insensitively and applies
// duplicate fields in input order. Preserve that order while keeping raw text
// unchanged for writeback; a sorted JSON object cannot implement this rule.
struct GlobalPrivJsonFields(std::collections::HashMap<String, serde_json::Value>);

impl<'de> serde::Deserialize<'de> for GlobalPrivJsonFields {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Fields;
        impl<'de> serde::de::Visitor<'de> for Fields {
            type Value = GlobalPrivJsonFields;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("global_priv JSON object or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> Result<Self::Value, E> {
                Ok(GlobalPrivJsonFields(Default::default()))
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                mut map: M,
            ) -> Result<Self::Value, M::Error> {
                let mut fields = std::collections::HashMap::new();
                while let Some((key, value)) = map.next_entry::<String, serde_json::Value>()? {
                    let folded: String = key
                        .chars()
                        .map(|c| match c {
                            'ſ' => 's',
                            'K' => 'k',
                            _ => c.to_ascii_lowercase(),
                        })
                        .collect();
                    // Go ignores null for scalar struct fields, including
                    // duplicates, and retains any earlier type error.
                    if value.is_null() {
                        continue;
                    }
                    let valid = match folded.as_str() {
                        "ssl_type" => value.as_i64().is_some(),
                        "ssl_cipher" | "x509_issuer" | "x509_subject" | "san" => value.is_string(),
                        _ => true,
                    };
                    if !valid {
                        return Err(serde::de::Error::custom("invalid global_priv field type"));
                    }
                    fields.insert(folded, value);
                }
                Ok(GlobalPrivJsonFields(fields))
            }
        }
        deserializer.deserialize_any(Fields)
    }
}

tidb_goruntime::goroutine_local! {
    /// How many [`PrivilegeReadView`]s this thread holds.
    static READ_VIEW_DEPTH: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// A reader's hold on one consistent privilege image (see
/// [`PrivilegeRegistry::read_view`]).
pub(crate) struct PrivilegeReadView<'a> {
    _guard: Option<tidb_goruntime::sync::ShardedRwLockReadGuard<'a, ()>>,
}

impl Drop for PrivilegeReadView<'_> {
    fn drop(&mut self) {
        READ_VIEW_DEPTH.with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

/// Go `GlobalPrivValue.RequireStr` over a `mysql.global_priv.Priv` JSON
/// document.
#[must_use]
pub fn global_priv_require_str(priv_json: &str) -> String {
    match global_ssl_type(priv_json).unwrap_or(SslType::None) {
        SslType::Specified => {
            let Ok(fields) = serde_json::from_str::<GlobalPrivJsonFields>(priv_json) else {
                return "NONE".into();
            };
            let mut s = Vec::new();
            for (key, clause) in [
                ("ssl_cipher", "CIPHER"),
                ("x509_issuer", "ISSUER"),
                ("x509_subject", "SUBJECT"),
                ("san", "SAN"),
            ] {
                if let Some(value) = fields
                    .0
                    .get(key)
                    .and_then(serde_json::Value::as_str)
                    .filter(|value| !value.is_empty())
                {
                    s.push(clause.to_owned());
                    s.push(format!("'{value}'"));
                }
            }
            if s.is_empty() {
                "NONE".into()
            } else {
                s.join(" ")
            }
        }
        policy => policy.show_create_user_clause().into(),
    }
}

/// Go `UserPrivileges.checkSSL`.
fn check_ssl(
    row: &crate::loaded::LoadedGlobalPriv,
    is_tls: bool,
    verified_client: bool,
    peer: Option<&TlsPeerIdentity>,
) -> bool {
    let account = [Field::string("user", &*row.user), Field::string("host", &*row.host)];
    let logger = tidb_logutil::bg_logger();
    let refuse = |message: &str| {
        logger.info(message, &account);
        false
    };
    let Some(policy) = global_ssl_type(&row.priv_json) else {
        return refuse("ssl check failure, due to broken global_priv record");
    };
    match policy {
        SslType::None => return true,
        SslType::Any => return is_tls || refuse("ssl check failure, require ssl but not use ssl"),
        SslType::X509 if !is_tls => return refuse("ssl check failure, require x509 but not use ssl"),
        SslType::X509 => return verified_client || refuse("ssl check failure, require x509 but no verified cert"),
        SslType::Specified if !is_tls => {
            return refuse("ssl check failure, require subject/issuer/cipher but not use ssl")
        }
        SslType::Specified => {}
    }
    let Ok(GlobalPrivJsonFields(fields)) = serde_json::from_str(&row.priv_json) else {
        return refuse("ssl check failure, due to broken global_priv record");
    };
    let value = |key| fields.get(key).and_then(serde_json::Value::as_str).unwrap_or("");
    let differs = |message: &str, required: &str, given: &str| {
        let differs = !required.is_empty() && required != given;
        if differs {
            logger
                .with_fields(&account)
                .info(message, &[Field::string("require", required), Field::string("given", given)]);
        }
        differs
    };
    let Some(peer) = peer.filter(|_| verified_client) else {
        return refuse("ssl check failure, require issuer/subject/SAN but no verified cert");
    };
    if differs("ssl check failure for cipher", value("ssl_cipher"), &peer.cipher) {
        return false;
    }
    let issuer = !differs("ssl check failure for issuer", value("x509_issuer"), &peer.issuer);
    let subject = !differs("ssl check failure for subject", value("x509_subject"), &peer.subject);
    issuer && subject && check_cert_san(&account, value("san"), peer)
}

/// Go `checkCertSAN`.
fn check_cert_san(account: &[Field], san: &str, peer: &TlsPeerIdentity) -> bool {
    if san.is_empty() {
        return true;
    }
    let Ok(required) = parse_and_check_san(san) else {
        return false;
    };
    required.iter().all(|(kind, alternatives)| {
        let given = peer.sans.get(kind).map(Vec::as_slice).unwrap_or_default();
        let matched = alternatives.iter().any(|required| {
            given.iter().any(|given| {
                if kind == "URI" {
                    match_uri_with_wildcard(required, given)
                } else {
                    required == given
                }
            })
        });
        if !matched {
            tidb_logutil::bg_logger().with_fields(account).info(
                "ssl check failure for subject",
                &[
                    Field::string("require", san),
                    Field::new("given", Value::Array(given.iter().cloned().map(Value::Str).collect())),
                    Field::string("type", &**kind),
                ],
            );
        }
        matched
    })
}
