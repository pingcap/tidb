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

use std::collections::BTreeMap;

use super::SessionExtendedInfoSchema;

impl SessionExtendedInfoSchema {
    /// Snapshot stored read-only schemas for the statement's sequence checks.
    /// Each folded name has one database, so unlike stored_schemas this needs
    /// neither a copy of every handle nor a sort by ID.
    #[must_use]
    pub fn read_only_schema_names(&self) -> BTreeMap<String, String> {
        self.schema
            .databases
            .values()
            .filter_map(|database| {
                let info = database.info.read();
                (info.read_only && info.id & (1 << 62) == 0).then(|| {
                    (
                        info.name.lowercase().to_owned(),
                        info.name.original().to_owned(),
                    )
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_read_only_stored_databases_are_in_the_statement_snapshot() {
        let mut catalog = SessionExtendedInfoSchema::mock();
        for (id, name) in [(71, "Zed"), (42, "aBc"), ((1 << 62) | 17, "Virtual")] {
            assert!(catalog.register_database_with_id_and_charset(name, id, Default::default()));
            assert!(catalog.edit_schema_by_id(id, |db| db.read_only = true));
        }
        let earlier = catalog.clone();
        let snapshot = catalog.read_only_schema_names();
        assert_eq!(
            snapshot,
            BTreeMap::from([
                ("abc".to_owned(), "aBc".to_owned()),
                ("zed".to_owned(), "Zed".to_owned()),
            ])
        );
        assert!(catalog.edit_schema_by_id(42, |db| db.read_only = false));
        assert!(catalog.drop_schema_by_id(71).is_some());
        assert!(catalog.read_only_schema_names().is_empty());
        assert_eq!(earlier.read_only_schema_names(), snapshot);
    }
}
