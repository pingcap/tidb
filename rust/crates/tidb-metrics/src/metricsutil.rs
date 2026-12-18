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

//! Go `pkg/util/metricsutil/db_labels.go`.

/// Go `GetDBNames`: the database labels for SQL metrics, honoring
/// `Status.RecordDBLabel` (`record_db_label`, read by the caller): the
/// distinct databases of the statement's tables (Go `StmtCtx.Tables`), else
/// the lowercased current database; one empty label when the record is off.
/// The labels are borrowed from the statement: one label, the common case,
/// allocates nothing.
#[must_use]
pub fn get_db_names<'a>(
    record_db_label: bool,
    table_dbs: impl IntoIterator<Item = &'a str>,
    current_db: &'a str,
) -> DbNames<'a> {
    if !record_db_label {
        return DbNames::One(Some(Cow::Borrowed("")));
    }
    let mut first: Option<&'a str> = None;
    let mut more: Vec<&'a str> = Vec::new();
    for db in table_dbs {
        match first {
            None => first = Some(db),
            Some(first) if first == db || more.contains(&db) => {}
            Some(_) => more.push(db),
        }
    }
    match first {
        None if current_db.chars().any(char::is_uppercase) => DbNames::One(Some(Cow::Owned(current_db.to_lowercase()))),
        None => DbNames::One(Some(Cow::Borrowed(current_db))),
        Some(first) if more.is_empty() => DbNames::One(Some(Cow::Borrowed(first))),
        Some(first) => {
            more.insert(0, first);
            DbNames::Many(more.into_iter())
        }
    }
}

/// The labels [`get_db_names`] answers.
#[derive(Debug)]
pub enum DbNames<'a> {
    /// One label.
    One(Option<Cow<'a, str>>),
    /// Several distinct databases, in the order the statement names them.
    Many(std::vec::IntoIter<&'a str>),
}

impl<'a> Iterator for DbNames<'a> {
    type Item = Cow<'a, str>;

    fn next(&mut self) -> Option<Cow<'a, str>> {
        match self {
            Self::One(label) => label.take(),
            Self::Many(names) => names.next().map(Cow::Borrowed),
        }
    }
}

use std::borrow::Cow;

#[cfg(test)]
mod tests {
    use super::get_db_names;

    /// Go `TestGetDBNamesLabels`.
    #[test]
    fn test_get_db_names_labels() {
        let sorted = |names: super::DbNames<'_>| {
            let mut names: Vec<String> = names.map(std::borrow::Cow::into_owned).collect();
            names.sort();
            names
        };
        for (name, record_db_label, tables, current_db, want) in [
            ("record DB label disabled", false, vec!["databaseb"], "DatabaseA", vec![""]),
            ("empty tables", true, vec![], "DatabaseA", vec!["databasea"]),
            ("empty current DB", true, vec![], "", vec![""]),
            (
                "cross DB deduplication",
                true,
                vec!["databasea", "databaseb", "databasea"],
                "UnusedDB",
                vec!["databasea", "databaseb"],
            ),
        ] {
            assert_eq!(sorted(get_db_names(record_db_label, tables, current_db)), want, "{name}");
        }
    }
}
