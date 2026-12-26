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

//! The privilege-list formatting of Go `MySQLPrivilege.showGrants`.

use crate::PrivilegeTypeExt;
use super::PrivilegeType;

/// The printed names of every static privilege a mask carries, in the order
/// `SHOW GRANTS` prints them -- the same spelling
/// [`PrivilegeType::from_grant_name`] resolves, so the export round-trips
/// through a `mysql.*` row.
pub(super) fn printed_privileges(mask: u64) -> Vec<&'static str> {
    tidb_mysql::ALL_GLOBAL_PRIVS
        .iter()
        .chain(std::iter::once(&tidb_mysql::GrantPriv))
        .filter(|privilege| mask & privilege.bit() != 0)
        .map(|privilege| privilege.print_name())
        .collect()
}

/// The ` WITH GRANT OPTION` suffix `SHOW GRANTS` appends to a line whose
/// privilege mask carries `mysql.GrantPriv`. Captured at all three scopes:
/// the suffix trails the whole `GRANT ... TO '<user>'@'<host>'` line, and
/// `GRANT OPTION` never appears inside the privilege list.
pub(super) fn grant_option_suffix(privs: u64) -> &'static str {
    if privs & tidb_mysql::GrantPriv.bit() == 0 {
        ""
    } else {
        " WITH GRANT OPTION"
    }
}

/// The comma-joined privilege names of `privs` in `order`'s print order, or
/// the `USAGE` literal Go prints for a row with no printable privilege
/// ("this is a mysql convention"). `GRANT OPTION` is in no `order` list, so
/// it never lands here.
pub(super) fn priv_list(privs: u64, order: &[PrivilegeType]) -> String {
    let names: Vec<&str> = order
        .iter()
        .filter(|priv_| privs & priv_.bit() != 0)
        .map(|priv_| priv_.print_name())
        .collect();
    if names.is_empty() {
        "USAGE".to_owned()
    } else {
        names.join(",")
    }
}
