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

//! `CLUSTER_LOG` on a server that serves several keyspaces
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md`, §6.8): its one
//! log holds every tenant's records, and a record a tenant's thread wrote
//! ends with that tenant's `keyspaceName` field (`tidb_logutil::enter_tenant`).

use tidb_datatype::Datum;

/// The records one tenant may read.
pub struct TenantRecords {
    /// The field its records end with, as the log encoder writes it.
    field: String,
}

impl TenantRecords {
    /// The records of `keyspace`.
    #[must_use]
    pub fn of(keyspace: &str) -> Self {
        Self { field: format!("[keyspaceName={keyspace}]") }
    }

    /// Whether a server of this type names the keyspace in its records: PD,
    /// TiKV and the others do not.
    #[must_use]
    pub fn on_server(server_type: &str) -> bool {
        server_type == "tidb"
    }

    /// The search pattern (a regular expression) that finds the records.
    #[must_use]
    pub fn pattern(&self) -> String {
        // A keyspace name has only letters, digits, `-` and `_`.
        format!(r"\{}\]$", self.field.trim_end_matches(']'))
    }

    /// Drops every other row of `CLUSTER_LOG`. The tenant's field is a
    /// record's last, so the same text inside a statement does not count.
    pub fn keep(&self, rows: &mut Vec<Vec<Datum>>) {
        const MESSAGE: usize = 4;
        rows.retain(|row| {
            row.get(MESSAGE)
                .and_then(|message| message.to_bytes().ok())
                .is_some_and(|message| message.trim_ascii_end().ends_with(self.field.as_bytes()))
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tenant_reads_only_its_own_records() {
        let rows = |messages: &[&str]| -> Vec<Vec<Datum>> {
            messages.iter().map(|message| ["", "", "", "", message].map(Datum::new_string_datum).to_vec()).collect()
        };
        let own = r#"["run"] [sql="select 1"] [keyspaceName=ks_a]"#;
        let mut found = rows(&[
            own,
            // Another tenant's statement names this one.
            r#"["run"] [sql="select '[keyspaceName=ks_a]'"] [keyspaceName=ks_b]"#,
            r#"["run"] [sql="select '[keyspaceName=ks_a]'"]"#,
            r#"["run"] [keyspaceName=x_ks_a]"#,
            r#"["the server's own record"]"#,
        ]);
        let tenant = TenantRecords::of("ks_a");
        assert_eq!(tenant.pattern(), r"\[keyspaceName=ks_a\]$");
        tenant.keep(&mut found);
        assert_eq!(found, rows(&[own]));
        assert!(TenantRecords::on_server("tidb") && !TenantRecords::on_server("tikv"));
    }
}
