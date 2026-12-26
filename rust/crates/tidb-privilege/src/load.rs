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

//! Go `MySQLPrivilege.LoadAll`'s other half: building the live privilege
//! table from the rows `crate::loaded::load_privileges`
//! read out of `mysql.*`.

use crate::export::printed_privileges;
use crate::PrivilegeTypeExt;
use crate::loaded::{
    ClusterPrivileges, LoadedColumnGrant, LoadedDbGrant, LoadedDefaultRole, LoadedDynamicGrant,
    LoadedRoleEdge, LoadedTableGrant, LoadedUser,
};

use super::{Account, PrivilegeType, PrivilegeRegistry};

/// The plugin a `mysql.user` row with an empty `plugin` authenticates with.
const DEFAULT_AUTH_PLUGIN: &str = tidb_mysql::consts::AuthNativePassword;

/// One privilege a cluster row granted that this node does not model.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SkippedGrant {
    /// `mysql.<table>` the row came from.
    pub source: &'static str,
    /// The account the row named, as `'user'@'host'`.
    pub account: String,
    /// The privilege name, exactly as stored.
    pub privilege: String,
}

impl SkippedGrant {
    fn new(source: &'static str, user: &str, host: &str, privilege: &str) -> Self {
        Self {
            source,
            account: format!("'{user}'@'{host}'"),
            privilege: privilege.to_owned(),
        }
    }
}

/// What one cluster privilege load produced.
#[derive(Clone, Debug)]
pub struct LoadedRegistry {
    /// The live account table, ready to be shared with the session factory.
    pub registry: PrivilegeRegistry,
    /// Accounts loaded, including roles.
    pub account_count: usize,
    /// Grants named by the cluster that this node does not model.
    pub skipped: Vec<SkippedGrant>,
}

/// Go `MySQLPrivilege.LoadAll` over a `mysql.user` holding exactly `rows`
/// (and no grants).
#[must_use]
pub fn registry_from_user_rows(rows: impl IntoIterator<Item = LoadedUser>) -> PrivilegeRegistry {
    registry_from_cluster(&ClusterPrivileges { users: rows.into_iter().collect(), ..ClusterPrivileges::default() })
        .registry
}

/// Builds one live account table from a cluster's `mysql.*` rows.
///
/// Go's loader keeps a `mysql.user` row's privileges on the row itself; this
/// registry stores an account's global mask, so the two are the same state
/// reached differently. Empty usernames are retained like any other account:
/// Go indexes them under the empty username and matches their host patterns.
#[must_use]
pub fn registry_from_cluster(loaded: &ClusterPrivileges) -> LoadedRegistry {
    let registry = PrivilegeRegistry::bootstrapped_from(Vec::new());
    let mut skipped = Vec::new();
    let mut account_count = 0;

    for user in &loaded.users {
        create_account(&registry, user);
        account_count += 1;
        let mut mask = 0u64;
        for privilege in &user.privileges {
            match crate::privilege_from_grant_name(privilege) {
                Some(global) => mask |= priv_mask(global),
                None => skipped.push(SkippedGrant::new(
                    "mysql.user",
                    &user.user,
                    &user.host,
                    privilege,
                )),
            }
        }
        registry.grant(&user.user, &user.host, mask);
    }

    registry.load_global_priv(loaded.global_priv.clone());

    for grant in &loaded.db_grants {
        let mut mask = 0u64;
        for privilege in &grant.privileges {
            match crate::privilege_from_grant_name(privilege) {
                Some(global) => mask |= priv_mask(global),
                None => skipped.push(SkippedGrant::new(
                    "mysql.db",
                    &grant.user,
                    &grant.host,
                    privilege,
                )),
            }
        }
        registry.grant_db(&grant.user, &grant.host, &grant.database, mask);
    }

    for grant in &loaded.table_grants {
        let mask = set_mask(
            "mysql.tables_priv",
            &grant.user,
            &grant.host,
            &grant.privileges,
            &mut skipped,
        );
        registry.grant_table(
            &grant.user,
            &grant.host,
            &grant.database,
            &grant.table,
            mask,
        );
    }

    for grant in &loaded.column_grants {
        let mask = set_mask(
            "mysql.columns_priv",
            &grant.user,
            &grant.host,
            &grant.privileges,
            &mut skipped,
        );
        registry.grant_column(
            &grant.user,
            &grant.host,
            &grant.database,
            &grant.table,
            &grant.column,
            mask,
        );
    }

    for grant in &loaded.dynamic_grants {
        // Go `decodeGlobalGrantsTableRow` keeps a privilege no plugin of this
        // server registers: SHOW GRANTS prints it.
        registry.grant_dynamic(
            &grant.user,
            &grant.host,
            &grant.privilege,
            grant.with_grant_option,
        );
    }

    for edge in &loaded.role_edges {
        registry.grant_role(
            &account(&edge.role_user, &edge.role_host),
            &account(&edge.grantee_user, &edge.grantee_host),
        );
    }

    // Go stores one `mysql.default_roles` row per default role, and
    // `SET DEFAULT ROLE` replaces every row for the account. Grouping the
    // rows back into one set per account before writing is what keeps
    // `set_default_roles`'s replace semantics from making each row erase the
    // one before it.
    let mut grouped: Vec<(Account, Vec<Account>)> = Vec::new();
    for default in &loaded.default_roles {
        let owner = account(&default.user, &default.host);
        let role = account(&default.role_user, &default.role_host);
        match grouped.iter_mut().find(|(existing, _)| *existing == owner) {
            Some((_, roles)) => roles.push(role),
            None => grouped.push((owner, vec![role])),
        }
    }
    for (owner, roles) in grouped {
        registry.set_default_roles(&owner, &roles);
    }


    LoadedRegistry {
        registry,
        account_count,
        skipped,
    }
}

fn create_account(registry: &PrivilegeRegistry, user: &LoadedUser) {
    let plugin = if user.plugin.is_empty() {
        DEFAULT_AUTH_PLUGIN
    } else {
        user.plugin.as_str()
    };
    registry.create_user_with_plugin(&user.user, &user.host, &user.authentication_string, plugin);
    registry.set_locked(&user.user, &user.host, user.account_locked);
    registry.restore_account_policy(
        &user.user,
        &user.host,
        user.password_reuse_history,
        user.password_reuse_time,
        user.user_attributes.clone(),
        user.password_locking,
    );
    registry.set_max_user_connections(&user.user, &user.host, user.max_user_connections);
    registry.restore_auth_token_issuer(&user.user, &user.host, &user.token_issuer);
    registry.restore_password_expiry(
        &user.user,
        &user.host,
        user.password_expired,
        user.password_lifetime,
        user.password_last_changed,
    );
}

/// Resolves a `SET`-valued privilege list, naming anything unmodelled.
fn set_mask(
    source: &'static str,
    user: &str,
    host: &str,
    privileges: &[String],
    skipped: &mut Vec<SkippedGrant>,
) -> u64 {
    let mut mask = 0u64;
    for privilege in privileges {
        match crate::privilege_from_grant_name(&set_element_grant_name(privilege)) {
            Some(global) => mask |= priv_mask(global),
            None => skipped.push(SkippedGrant::new(source, user, host, privilege)),
        }
    }
    mask
}

/// Spells one `SET` element the way `from_grant_name` resolves it.
///
/// `mysql.tables_priv`.`Table_priv` and `mysql.columns_priv`.`Column_priv`
/// declare their elements in title case (`Create View`, verified against a
/// live cluster's stored `FieldType.Elems`), so uppercasing is enough for all
/// but one: the element is spelled `Grant`, while the privilege it names is
/// `GRANT OPTION`.
fn set_element_grant_name(element: &str) -> String {
    let upper = tidb_mysql::to_uppercase(element);
    if upper == "GRANT" {
        return "GRANT OPTION".to_owned();
    }
    upper
}

fn priv_mask(global: PrivilegeType) -> u64 {
    global.mask()
}

fn account(user: &str, host: &str) -> Account {
    (user.to_owned(), host.to_owned())
}

/// Turns a live account table back into the `mysql.*` rows that hold it --
/// the exact inverse of [`registry_from_cluster`].
///
/// Two normalisations are deliberate, because they are what the registry
/// itself stores rather than what any statement asked for:
///
/// * a row whose `plugin` was empty comes back as
///   [`DEFAULT_AUTH_PLUGIN`], which is the plugin TiDB already treats such a
///   row as using;
/// * a `SET`-valued privilege comes back in the element spelling
///   `mysql.tables_priv` declares, so it round-trips through the loader.
///
/// Everything else is the registry's own state, spelled as the loader reads
/// it. The mock store seeds its `mysql.*` rows from it, and tests compare
/// registries by it.
#[must_use]
pub fn cluster_image_from_registry(registry: &PrivilegeRegistry) -> ClusterPrivileges {
    fn sorted<T, K: Ord>(rows: impl Iterator<Item = T>, key: impl Fn(&T) -> K) -> Vec<T> {
        let mut rows: Vec<T> = rows.collect();
        rows.sort_by_cached_key(key);
        rows
    }
    let set_elements = |mask| printed_privileges(mask).into_iter().map(set_element).collect();
    ClusterPrivileges {
        global_priv: registry.global_priv_rows(),
        users: sorted(
            registry.lock().iter().map(|((user, host), record)| {
                let user_attributes = record.export_attributes();
                LoadedUser {
                    host: host.clone(),
                    user: user.clone(),
                    authentication_string: record.auth_string.clone(),
                    plugin: if record.plugin.is_empty() {
                        DEFAULT_AUTH_PLUGIN.to_owned()
                    } else {
                        record.plugin.clone()
                    },
                    account_locked: record.is_role,
                    password_expired: record.password_expired,
                    password_lifetime: record.password_lifetime,
                    max_user_connections: record.max_user_connections,
                    password_last_changed: record.password_last_changed,
                    password_reuse_history: record.password_reuse_history,
                    password_reuse_time: record.password_reuse_time,
                    token_issuer: record.auth_token_issuer.clone(),
                    password_locking: crate::account_policy::PasswordLocking::from_attributes(
                        user_attributes.as_deref(),
                    )
                    .expect("registry produces valid policy"),
                    user_attributes,
                    privileges: printed_privileges(record.privs),
                }
            }),
            |row| (row.host.clone(), row.user.clone()),
        ),
        db_grants: sorted(
            registry.lock_db().iter().map(|((user, host, database), mask)| LoadedDbGrant {
                host: host.clone(),
                user: user.clone(),
                database: database.clone(),
                privileges: printed_privileges(*mask),
            }),
            |row| (row.user.clone(), row.host.clone(), row.database.clone()),
        ),
        table_grants: sorted(
            registry.lock_table().iter().map(|((user, host, database, table), mask)| LoadedTableGrant {
                host: host.clone(),
                user: user.clone(),
                database: database.clone(),
                table: table.clone(),
                privileges: set_elements(*mask),
            }),
            |row| (row.user.clone(), row.host.clone(), row.database.clone(), row.table.clone()),
        ),
        column_grants: sorted(
            registry.lock_column().iter().map(|record| LoadedColumnGrant {
                host: record.host.clone(),
                user: record.user.clone(),
                database: record.database.clone(),
                table: record.table.clone(),
                column: record.column.clone(),
                privileges: set_elements(record.privs),
            }),
            |row| {
                (row.user.clone(), row.host.clone(), row.database.clone(), row.table.clone(), row.column.clone())
            },
        ),
        dynamic_grants: sorted(
            registry.lock_dynamic().iter().flat_map(|((user, host), privs)| {
                privs.iter().map(|(name, grantable)| LoadedDynamicGrant {
                    host: host.clone(),
                    user: user.clone(),
                    privilege: name.clone(),
                    with_grant_option: *grantable,
                })
            }),
            |row| (row.user.clone(), row.host.clone(), row.privilege.clone()),
        ),
        role_edges: sorted(
            registry.lock_role_edges().iter().flat_map(|(grantee, roles)| {
                roles.iter().map(|role| LoadedRoleEdge {
                    role_user: role.0.clone(),
                    role_host: role.1.clone(),
                    grantee_user: grantee.0.clone(),
                    grantee_host: grantee.1.clone(),
                })
            }),
            |row| {
                (row.role_user.clone(), row.role_host.clone(), row.grantee_user.clone(), row.grantee_host.clone())
            },
        ),
        default_roles: sorted(
            registry.lock_default_roles().iter().flat_map(|(owner, roles)| {
                roles.iter().map(|role| LoadedDefaultRole {
                    user: owner.0.clone(),
                    host: owner.1.clone(),
                    role_user: role.0.clone(),
                    role_host: role.1.clone(),
                })
            }),
            |row| (row.user.clone(), row.host.clone(), row.role_user.clone(), row.role_host.clone()),
        ),
    }
}

/// The `SET` element spelling one printed privilege takes in
/// `mysql.tables_priv`/`mysql.columns_priv` -- the inverse of
/// [`set_element_grant_name`], and the only spelling the loader reads back.
fn set_element(printed: &str) -> String {
    if printed == "GRANT OPTION" {
        return "Grant".to_owned();
    }
    let mut element = String::with_capacity(printed.len());
    for (position, word) in printed.split(' ').enumerate() {
        if position > 0 {
            element.push(' ');
        }
        let mut characters = word.chars();
        if let Some(first) = characters.next() {
            element.push(first);
            element.extend(characters.map(|character| character.to_ascii_lowercase()));
        }
    }
    element
}

