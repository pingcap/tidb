// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! The keyspace of a read of `TIFLASH_TABLES`, `TIFLASH_SEGMENTS` and
//! `TIFLASH_INDEXES`. A TiFlash store keeps every keyspace's tables in one
//! system table, which it filters by the SQL text TiDB sends
//! (`rust/docs/design/2026-11-24-multi-keyspace-server.md` §6.8).

use tidb_planner::memtable_predicate_extractor::TiFlashSystemTableExtractor;

use crate::DriverError;

/// The keyspace ID a read is limited to: the statement's store's, `None` for
/// an API-V1 store. `viewer` is the viewer's keyspace on a node serving
/// several, which must have one.
///
/// # Errors
///
/// The node serves several keyspaces and the statement names none.
pub(crate) fn viewer_keyspace_id(viewer: Option<&str>) -> Result<Option<u32>, DriverError> {
    let id = tidb_domain_infosync::info_syncer::get().keyspace_id();
    match viewer {
        Some(keyspace) if id.is_none() => {
            Err(DriverError::unsupported(format!("keyspace {keyspace} has no ID to read TiFlash's tables by")))
        }
        _ => Ok(id),
    }
}

/// The conditions of the read, joined by AND. The database and table names
/// come from the statement, so they are quoted as TiFlash reads a string: a
/// quote in a name must not end the list and widen the read to another
/// keyspace (Go replaces the names' quotes only).
pub(crate) fn filters(keyspace_id: Option<u32>, extractor: &TiFlashSystemTableExtractor) -> Vec<String> {
    let names = |column: &str, names: Vec<&String>| {
        let mut names: Vec<_> = names.into_iter().map(|name| quote(name)).collect();
        names.sort();
        (!names.is_empty()).then(|| format!("{column} IN ({})", names.join(",")))
    };
    [
        keyspace_id.map(|id| format!("keyspace_id={id}")),
        names("tidb_database", extractor.database_set.iter().collect()),
        names("tidb_table", extractor.table_set.iter().collect()),
    ]
    .into_iter()
    .flatten()
    .collect()
}

fn quote(name: &str) -> String {
    format!("'{}'", name.replace('\\', "\\\\").replace('\'', "\\'"))
}

/// Checks that every row of TiFlash's answer is of `keyspace_id`, so an
/// answer the filter did not hold for is an error, not another keyspace's
/// rows.
///
/// # Errors
///
/// A row of another keyspace, or rows without a `keyspace_id`.
pub(crate) fn check_rows(keyspace_id: Option<u32>, result: &serde_json::Value) -> Result<(), DriverError> {
    let Some(keyspace_id) = keyspace_id else {
        return Ok(());
    };
    let list = |name: &str| result.get(name).and_then(serde_json::Value::as_array).map_or(&[][..], Vec::as_slice);
    let column = list("meta").iter().position(|column| {
        column.get("name").and_then(serde_json::Value::as_str).is_some_and(|name| name.eq_ignore_ascii_case("keyspace_id"))
    });
    let id_of = |row: &serde_json::Value| {
        let value = row.as_array()?.get(column?)?;
        value.as_u64().or_else(|| value.as_str()?.parse().ok())
    };
    let is_row = |row: &&serde_json::Value| row.as_array().is_some_and(|fields| !fields.is_empty());
    if list("data").iter().filter(is_row).all(|row| id_of(row) == Some(u64::from(keyspace_id))) {
        return Ok(());
    }
    Err(DriverError::unsupported(format!("TiFlash answered rows outside keyspace {keyspace_id}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_names_its_keyspace_and_quotes_its_names() {
        let mut extractor = TiFlashSystemTableExtractor::default();
        assert!(filters(None, &extractor).is_empty());
        assert_eq!(filters(Some(7), &extractor), ["keyspace_id=7"]);
        extractor.database_set.insert("test".to_owned());
        extractor.table_set.extend(["t2".to_owned(), "t1".to_owned()]);
        assert_eq!(
            filters(Some(7), &extractor),
            ["keyspace_id=7", "tidb_database IN ('test')", "tidb_table IN ('t1','t2')"]
        );
        extractor.table_set = ["x') or 1=1 --".to_owned(), r"y\".to_owned()].into_iter().collect();
        assert_eq!(filters(None, &extractor)[1], r"tidb_table IN ('x\') or 1=1 --','y\\')");
    }

    #[test]
    fn an_answer_with_another_keyspaces_rows_is_an_error() {
        let answer = |rows: serde_json::Value| serde_json::json!({"meta": [{"name": "table_id"}, {"name": "keyspace_id"}], "data": rows});
        let mixed = answer(serde_json::json!([["1", 7], ["1", 8]]));
        assert!(check_rows(Some(7), &answer(serde_json::json!([["1", 7], ["2", "7"], []]))).is_ok());
        assert!(check_rows(Some(7), &answer(serde_json::json!([]))).is_ok());
        assert!(check_rows(Some(7), &mixed).is_err());
        assert!(check_rows(None, &mixed).is_ok());
        assert!(check_rows(Some(7), &serde_json::json!({"meta": [{"name": "table_id"}], "data": [["1"]]})).is_err());
    }
}
