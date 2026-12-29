// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Loading a cluster's accounts and grants out of `mysql.*`.
//!
//! This is the read half of the bridge between a Go TiDB that owns the
//! `mysql.*` tables and this node's in-memory privilege table: whatever
//! `CREATE USER`/`GRANT` wrote through the Go node is what this node reads,
//! at one snapshot, at startup.
//!
//! Go source of truth is `pkg/privilege/privileges/cache.go`
//! `MySQLPrivilege.LoadAll`, which issues one `SELECT` per table:
//! `mysql.user`, `mysql.global_priv`, `mysql.db`, `mysql.tables_priv`,
//! `mysql.columns_priv`, `mysql.default_roles`, `mysql.role_edges`, and
//! `mysql.global_grants`. [`load_all`] reads the same tables through any
//! [`PrivilegeTables`]: the domain's system sessions running Go's `SELECT`s
//! (the node's startup load and `LoadPrivilegeLoop`).
//!
//! `password_last_changed` is returned in UTC so publication preserves the
//! stored instant rather than interpreting it in a session timezone.
//!
//! Connection-policy text is loaded independently, including orphan rows.

use std::collections::BTreeSet;

use tidb_syssession::mysql_system_tables::{SystemRow, SystemTableError, SystemTableView};

/// Maps one `mysql.user` privilege column to the privilege name
/// `GlobalPriv::from_grant_name` resolves.
///
/// The column list is Go `mysql.Priv2UserCol` read in reverse: that map takes
/// a privilege to its `mysql.user` column, and this table takes the column
/// back to the privilege's printed name. `Account_locked` is deliberately
/// absent — it is a column of the same `ENUM('N','Y')` shape but is account
/// state, not a privilege.
pub const USER_PRIVILEGE_COLUMNS: &[(&str, &str)] = &[
    ("select_priv", "SELECT"),
    ("insert_priv", "INSERT"),
    ("update_priv", "UPDATE"),
    ("delete_priv", "DELETE"),
    ("create_priv", "CREATE"),
    ("drop_priv", "DROP"),
    ("process_priv", "PROCESS"),
    ("grant_priv", "GRANT OPTION"),
    ("references_priv", "REFERENCES"),
    ("alter_priv", "ALTER"),
    ("show_db_priv", "SHOW DATABASES"),
    ("super_priv", "SUPER"),
    ("create_tmp_table_priv", "CREATE TEMPORARY TABLES"),
    ("lock_tables_priv", "LOCK TABLES"),
    ("execute_priv", "EXECUTE"),
    ("create_view_priv", "CREATE VIEW"),
    ("show_view_priv", "SHOW VIEW"),
    ("operate_view_priv", "OPERATE VIEW"),
    ("create_role_priv", "CREATE ROLE"),
    ("drop_role_priv", "DROP ROLE"),
    ("create_routine_priv", "CREATE ROUTINE"),
    ("alter_routine_priv", "ALTER ROUTINE"),
    ("index_priv", "INDEX"),
    ("create_user_priv", "CREATE USER"),
    ("event_priv", "EVENT"),
    ("repl_slave_priv", "REPLICATION SLAVE"),
    ("repl_client_priv", "REPLICATION CLIENT"),
    ("trigger_priv", "TRIGGER"),
    ("shutdown_priv", "SHUTDOWN"),
    ("reload_priv", "RELOAD"),
    ("file_priv", "FILE"),
    ("config_priv", "CONFIG"),
    ("create_tablespace_priv", "CREATE TABLESPACE"),
];

/// Maps one `mysql.db` privilege column to the same printed privilege name.
///
/// `mysql.db` carries a strict subset of `mysql.user`'s columns (Go
/// `mysql.AllDBPrivs`), so this reuses the spellings above rather than
/// inventing new ones.
pub const DB_PRIVILEGE_COLUMNS: &[(&str, &str)] = &[
    ("select_priv", "SELECT"),
    ("insert_priv", "INSERT"),
    ("update_priv", "UPDATE"),
    ("delete_priv", "DELETE"),
    ("create_priv", "CREATE"),
    ("drop_priv", "DROP"),
    ("grant_priv", "GRANT OPTION"),
    ("references_priv", "REFERENCES"),
    ("index_priv", "INDEX"),
    ("alter_priv", "ALTER"),
    ("create_tmp_table_priv", "CREATE TEMPORARY TABLES"),
    ("lock_tables_priv", "LOCK TABLES"),
    ("create_view_priv", "CREATE VIEW"),
    ("show_view_priv", "SHOW VIEW"),
    ("operate_view_priv", "OPERATE VIEW"),
    ("create_routine_priv", "CREATE ROUTINE"),
    ("alter_routine_priv", "ALTER ROUTINE"),
    ("execute_priv", "EXECUTE"),
    ("event_priv", "EVENT"),
    ("trigger_priv", "TRIGGER"),
];

/// The `mysql.user` columns this loader reads.
const USER_COLUMNS: &[&str] = &[
    "host",
    "user",
    "authentication_string",
    "plugin",
    "account_locked",
    "password_expired",
    "password_lifetime",
    "max_user_connections",
    "password_last_changed",
    "password_reuse_history",
    "password_reuse_time",
    "user_attributes",
    "token_issuer",
    "select_priv",
    "insert_priv",
    "update_priv",
    "delete_priv",
    "create_priv",
    "drop_priv",
    "process_priv",
    "grant_priv",
    "references_priv",
    "alter_priv",
    "show_db_priv",
    "super_priv",
    "create_tmp_table_priv",
    "lock_tables_priv",
    "execute_priv",
    "create_view_priv",
    "show_view_priv",
    "operate_view_priv",
    "create_role_priv",
    "drop_role_priv",
    "create_routine_priv",
    "alter_routine_priv",
    "index_priv",
    "create_user_priv",
    "event_priv",
    "repl_slave_priv",
    "repl_client_priv",
    "trigger_priv",
    "shutdown_priv",
    "reload_priv",
    "file_priv",
    "config_priv",
    "create_tablespace_priv",
];

/// The `mysql.db` columns this loader reads.
const DB_COLUMNS: &[&str] = &[
    "host",
    "user",
    "db",
    "select_priv",
    "insert_priv",
    "update_priv",
    "delete_priv",
    "create_priv",
    "drop_priv",
    "grant_priv",
    "references_priv",
    "index_priv",
    "alter_priv",
    "create_tmp_table_priv",
    "lock_tables_priv",
    "create_view_priv",
    "show_view_priv",
    "operate_view_priv",
    "create_routine_priv",
    "alter_routine_priv",
    "execute_priv",
    "event_priv",
    "trigger_priv",
];

pub use crate::loaded::{LoadedUser, LoadedDbGrant, LoadedTableGrant, LoadedColumnGrant, LoadedDynamicGrant, LoadedRoleEdge, LoadedDefaultRole, LoadedGlobalPriv, ClusterPrivileges};

/// Where [`load_all`] reads `mysql.<table>` from: Go's `loadTable`'s
/// statement on a system session.
pub trait PrivilegeTables {
    /// `mysql.<table>` projected to `columns`, with each row's decoded column
    /// values keyed by column ID. `timezone` decodes TIMESTAMP columns. `users` is Go's
    /// `addUserFilterCondition`: a source that can narrow the read to those
    /// users' rows does; the loader keeps only their rows either way.
    ///
    /// # Errors
    ///
    /// The statement's own, a missing table's included, or a row the source
    /// cannot decode.
    fn rows(
        &mut self,
        table: &str,
        columns: &[&str],
        timezone: Option<&tidb_datatype::SessionTimeZone>,
        users: Option<&BTreeSet<String>>,
    ) -> Result<PrivilegeTableRows, SystemTableError>;
}

/// One `mysql.<table>`'s projected view and its rows' column values.
pub type PrivilegeTableRows = (
    SystemTableView,
    Vec<std::collections::BTreeMap<i64, tidb_datatype::Datum>>,
);

/// Go `noSuchTable`.
fn no_such_table(error: &SystemTableError) -> bool {
    matches!(error, SystemTableError::Sql(error) if error.code == tidb_errno::errcode::ErrNoSuchTable)
}

/// Go `errLoadPrivilege.FastGen(table)`.
fn load_privilege_error(table: &'static str) -> SystemTableError {
    SystemTableError::Sql(tidb_terror::MysqlError::from_terror(
        &crate::privileges_errors::ERR_LOAD_PRIVILEGE.fast_gen(table, &[]),
    ))
}

/// The rows of a table `LoadAll` can do without: a missing one is logged as
/// `missing`, another failure as `failed` before it is refused by `table`.
fn or_missing<T>(
    rows: Result<Vec<T>, SystemTableError>,
    table: &'static str,
    failed: &str,
    missing: &str,
) -> Result<Vec<T>, SystemTableError> {
    match rows {
        Ok(rows) => Ok(rows),
        Err(error) if no_such_table(&error) => {
            tidb_logutil::bg_logger().warn(missing, &[]);
            Ok(Vec::new())
        }
        Err(error) => {
            tidb_logutil::bg_logger().warn(failed, &[tidb_logutil::zap_error(error)]);
            Err(load_privilege_error(table))
        }
    }
}

/// Go `MySQLPrivilege.LoadAll`.
///
/// # Errors
///
/// `mysql.user`, `mysql.global_priv` or `mysql.global_grants` is missing, or
/// a table cannot be read.
pub fn load_all(
    tables: &mut (impl PrivilegeTables + ?Sized),
) -> Result<ClusterPrivileges, SystemTableError> {
    let users = load_user_table(tables, None).map_err(|error| {
        tidb_logutil::bg_logger().warn("load mysql.user fail", &[tidb_logutil::zap_error(error)]);
        load_privilege_error("mysql.user")
    })?;
    if users.len() > 1024 {
        let names = users.iter().map(|user| user.user.as_str()).collect::<BTreeSet<_>>().len();
        if names > 1024 {
            tidb_logutil::bg_logger().warn(
                "load all called and user list is long, suggest enabling @@global.tidb_accelerate_user_creation_update",
                &[tidb_log::Field::new("len", tidb_log::Value::I64(names as i64))],
            );
        }
    }
    Ok(ClusterPrivileges {
        users,
        global_priv: load_global_priv_table(tables, None)?,
        dynamic_grants: load_global_grants_table(tables, None)?,
        db_grants: or_missing(
            load_db_table(tables, None),
            "mysql.db",
            "load mysql.db fail",
            "mysql.db maybe missing",
        )?,
        table_grants: or_missing(
            load_tables_priv_table(tables, None),
            "mysql.tables_priv",
            "load mysql.tables_priv fail",
            "mysql.tables_priv missing",
        )?,
        default_roles: or_missing(
            load_default_roles(tables, None),
            "mysql.roles",
            "load mysql.roles",
            "mysql.default_roles missing",
        )?,
        column_grants: or_missing(
            load_columns_priv_table(tables, None),
            "mysql.columns_priv",
            "load mysql.columns_priv",
            "mysql.columns_priv missing",
        )?,
        role_edges: or_missing(
            load_role_graph(tables),
            "mysql.role_edges",
            "load mysql.role_edges",
            "mysql.role_edges missing",
        )?,
    })
}

/// Go `MySQLPrivilege.loadSomeUsers`: the rows of `users` in every table but
/// `mysql.role_edges`, which Go's `updateUsers` reads whole beforehand
/// ([`load_role_graph`]).
///
/// # Errors
///
/// A missing table, or a row whose stored value is not what its column
/// declares.
pub fn load_some_users(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: &BTreeSet<String>,
) -> Result<ClusterPrivileges, SystemTableError> {
    let users = Some(users);
    Ok(ClusterPrivileges {
        users: load_user_table(tables, users)?,
        global_priv: load_global_priv_table(tables, users)?,
        dynamic_grants: load_global_grants_table(tables, users)?,
        db_grants: load_db_table(tables, users)?,
        table_grants: load_tables_priv_table(tables, users)?,
        default_roles: load_default_roles(tables, users)?,
        column_grants: load_columns_priv_table(tables, users)?,
        role_edges: Vec::new(),
    })
}

/// Go `loadTable`: each row of `mysql.<table>` decoded, those of `users` alone
/// when it is given.
fn load_table<T>(
    tables: &mut (impl PrivilegeTables + ?Sized),
    table: &str,
    columns: &[&str],
    timezone: Option<&tidb_datatype::SessionTimeZone>,
    users: Option<&BTreeSet<String>>,
    decode_table_row: fn(&SystemRow<'_>) -> Result<T, SystemTableError>,
) -> Result<Vec<T>, SystemTableError> {
    let (view, rows) = tables.rows(table, columns, timezone, users)?;
    let mut decoded = Vec::with_capacity(rows.len());
    for values in rows {
        let row = SystemRow::from_values(&view, values);
        if let Some(users) = users {
            if !users.contains(&text(&row, "user")?) {
                continue;
            }
        }
        decoded.push(decode_table_row(&row)?);
    }
    Ok(decoded)
}

/// Go `row.GetString`.
fn text(row: &SystemRow<'_>, column: &str) -> Result<String, SystemTableError> {
    Ok(row.text(column)?.unwrap_or_default())
}

/// Go `LoadRoleGraph`: the whole `mysql.role_edges`, which `updateUsers` reads
/// before it picks the users to load.
///
/// # Errors
///
/// A missing table, or a row that does not decode.
pub fn load_role_graph(
    tables: &mut (impl PrivilegeTables + ?Sized),
) -> Result<Vec<LoadedRoleEdge>, SystemTableError> {
    let columns = &["from_host", "from_user", "to_host", "to_user"];
    load_table(tables, "role_edges", columns, None, None, decode_role_edges_table)
}

/// Go `LoadUserTable`.
fn load_user_table(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedUser>, SystemTableError> {
    let timezone = tidb_datatype::SessionTimeZone::utc();
    load_table(tables, "user", USER_COLUMNS, Some(&timezone), users, decode_user_table_row)
}

/// Go `LoadGlobalPrivTable`.
fn load_global_priv_table(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedGlobalPriv>, SystemTableError> {
    load_table(tables, "global_priv", &["host", "user", "priv"], None, users, decode_global_priv_table_row)
}

/// Go `LoadGlobalGrantsTable`.
fn load_global_grants_table(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedDynamicGrant>, SystemTableError> {
    let columns = &["host", "user", "priv", "with_grant_option"];
    load_table(tables, "global_grants", columns, None, users, decode_global_grants_table_row)
}

/// Go `LoadDBTable`.
fn load_db_table(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedDbGrant>, SystemTableError> {
    load_table(tables, "db", DB_COLUMNS, None, users, decode_db_table_row)
}

/// Go `LoadTablesPrivTable`.
fn load_tables_priv_table(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedTableGrant>, SystemTableError> {
    let columns = &["host", "user", "db", "table_name", "table_priv"];
    load_table(tables, "tables_priv", columns, None, users, decode_tables_priv_table_row)
}

/// Go `LoadColumnsPrivTable`.
fn load_columns_priv_table(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedColumnGrant>, SystemTableError> {
    let columns = &["host", "user", "db", "table_name", "column_name", "column_priv"];
    load_table(tables, "columns_priv", columns, None, users, decode_columns_priv_table_row)
}

/// Go `LoadDefaultRoles`.
fn load_default_roles(
    tables: &mut (impl PrivilegeTables + ?Sized),
    users: Option<&BTreeSet<String>>,
) -> Result<Vec<LoadedDefaultRole>, SystemTableError> {
    let columns = &["host", "user", "default_role_host", "default_role_user"];
    load_table(tables, "default_roles", columns, None, users, decode_default_role_table_row)
}

/// Go `findUserAndAllRoles`: `user_list` and, transitively, every role
/// granted to one of them.
#[must_use]
pub fn find_user_and_all_roles(user_list: &[String], role_edges: &[LoadedRoleEdge]) -> BTreeSet<String> {
    let mut all: BTreeSet<String> = user_list.iter().cloned().collect();
    let mut queue: std::collections::VecDeque<String> = user_list.iter().cloned().collect();
    while let Some(user) = queue.pop_front() {
        for edge in role_edges.iter().filter(|edge| edge.grantee_user == user) {
            if all.insert(edge.role_user.clone()) {
                queue.push_back(edge.role_user.clone());
            }
        }
    }
    all
}

/// Go `decodeUserTableRow`.
fn decode_user_table_row(row: &SystemRow<'_>) -> Result<LoadedUser, SystemTableError> {
    let wrong = |detail: String| SystemTableError::Decode { name: "mysql.user".to_owned(), detail };
    let user_attributes = match row.datum("user_attributes")? {
        Some(tidb_datatype::Datum::Json(json)) => Some(json.to_string()),
        None => None,
        Some(value) => return Err(wrong(format!("user_attributes is not JSON: {value:?}"))),
    };
    let password_locking =
        crate::account_policy::PasswordLocking::parse_json(user_attributes.as_deref())
            .map_err(|error| wrong(error.to_string()))?;
    let password_last_changed = match row.datum("password_last_changed")? {
        Some(tidb_datatype::Datum::Time(value)) => Some(*value),
        None => None,
        Some(value) => return Err(wrong(format!("password_last_changed is not a TIMESTAMP: {value:?}"))),
    };
    Ok(LoadedUser {
        token_issuer: text(row, "token_issuer")?,
        host: text(row, "host")?,
        user: text(row, "user")?,
        authentication_string: text(row, "authentication_string")?,
        plugin: text(row, "plugin")?,
        account_locked: row.is_yes("account_locked")?,
        password_expired: row.is_yes("password_expired")?,
        password_lifetime: row.i64("password_lifetime")?,
        max_user_connections: row.i64("max_user_connections")?.unwrap_or(0),
        password_last_changed,
        password_reuse_history: row.i64("password_reuse_history")?,
        password_reuse_time: row.i64("password_reuse_time")?,
        user_attributes,
        password_locking,
        privileges: granted_names(row, USER_PRIVILEGE_COLUMNS)?,
    })
}

/// Go `decodeGlobalPrivTableRow`; the registry reads the JSON.
fn decode_global_priv_table_row(row: &SystemRow<'_>) -> Result<LoadedGlobalPriv, SystemTableError> {
    Ok(LoadedGlobalPriv { host: text(row, "host")?, user: text(row, "user")?, priv_json: text(row, "priv")? })
}

/// Go `decodeGlobalGrantsTableRow`.
fn decode_global_grants_table_row(row: &SystemRow<'_>) -> Result<LoadedDynamicGrant, SystemTableError> {
    Ok(LoadedDynamicGrant {
        host: text(row, "host")?,
        user: text(row, "user")?,
        privilege: text(row, "priv")?,
        with_grant_option: row.is_yes("with_grant_option")?,
    })
}

/// Go `decodeDBTableRow`.
fn decode_db_table_row(row: &SystemRow<'_>) -> Result<LoadedDbGrant, SystemTableError> {
    Ok(LoadedDbGrant {
        host: text(row, "host")?,
        user: text(row, "user")?,
        database: text(row, "db")?,
        privileges: granted_names(row, DB_PRIVILEGE_COLUMNS)?,
    })
}

/// Go `decodeTablesPrivTableRow`.
fn decode_tables_priv_table_row(row: &SystemRow<'_>) -> Result<LoadedTableGrant, SystemTableError> {
    Ok(LoadedTableGrant {
        host: text(row, "host")?,
        user: text(row, "user")?,
        database: text(row, "db")?,
        table: text(row, "table_name")?,
        privileges: row.set_labels("table_priv")?,
    })
}

/// Go `decodeRoleEdgesTable`.
fn decode_role_edges_table(row: &SystemRow<'_>) -> Result<LoadedRoleEdge, SystemTableError> {
    Ok(LoadedRoleEdge {
        role_host: text(row, "from_host")?,
        role_user: text(row, "from_user")?,
        grantee_host: text(row, "to_host")?,
        grantee_user: text(row, "to_user")?,
    })
}

/// Go `decodeDefaultRoleTableRow`.
fn decode_default_role_table_row(row: &SystemRow<'_>) -> Result<LoadedDefaultRole, SystemTableError> {
    Ok(LoadedDefaultRole {
        host: text(row, "host")?,
        user: text(row, "user")?,
        role_host: text(row, "default_role_host")?,
        role_user: text(row, "default_role_user")?,
    })
}

/// Go `decodeColumnsPrivTableRow`.
fn decode_columns_priv_table_row(row: &SystemRow<'_>) -> Result<LoadedColumnGrant, SystemTableError> {
    Ok(LoadedColumnGrant {
        host: text(row, "host")?,
        user: text(row, "user")?,
        database: text(row, "db")?,
        table: text(row, "table_name")?,
        column: text(row, "column_name")?,
        privileges: row.set_labels("column_priv")?,
    })
}

/// The printed names of the privileges whose `ENUM('N','Y')` column reads `Y`.
fn granted_names(
    row: &SystemRow<'_>,
    columns: &'static [(&'static str, &'static str)],
) -> Result<Vec<&'static str>, SystemTableError> {
    let mut granted = Vec::new();
    for (column, printed) in columns {
        if row.is_yes(column)? {
            granted.push(*printed);
        }
    }
    Ok(granted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_user_and_db_privilege_columns_all_name_a_privilege_this_node_models() {
        // The two column tables are the whole vocabulary of the load; a name
        // that no longer resolves would silently drop a granted privilege.
        for (column, printed) in USER_PRIVILEGE_COLUMNS
            .iter()
            .chain(DB_PRIVILEGE_COLUMNS.iter())
        {
            assert!(
                column.ends_with("_priv"),
                "{column} is not a mysql.user privilege column"
            );
            assert_eq!(*printed, printed.to_uppercase(), "{printed} is not printed");
        }
        // `mysql.db` grants a strict subset of what `mysql.user` grants.
        for (column, _) in DB_PRIVILEGE_COLUMNS {
            assert!(
                USER_PRIVILEGE_COLUMNS
                    .iter()
                    .any(|(user_column, _)| user_column == column),
                "mysql.db column {column} has no mysql.user counterpart"
            );
        }
    }
}
