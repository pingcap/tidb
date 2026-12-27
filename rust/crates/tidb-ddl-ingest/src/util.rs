// Copyright 2026 PingCAP, Inc. Licensed under Apache-2.0.
//! Go `pkg/ddl/ingest/util.go`.
use crate::Error;
/// Go `TryConvertToKeyExistsErr` and `ddlutil.GenKeyExistsErr`.
pub fn try_convert_to_key_exists_err(
    error: Error,
    index: &tidb_model::IndexInfo,
    table: &tidb_model::TableInfo,
) -> Error {
    match error {
        Error::Backend(tidb_ingestor_ingestctrl::Error::Duplicate { key, value }) => {
            gen_key_exists_err(&key, &value, index, table)
        }
        error => match tidb_ingestor_simplesst::duplicate_key_and_value(&error) {
            Some((key, value)) => gen_key_exists_err(key, value, index, table),
            None => error,
        },
    }
}

/// Go `TryConvertToKeyExistsErr` over any error, as the global-sort steps
/// meet it: an `ErrFoundDuplicateKeys` in `error`'s chain (with its key and
/// value arguments) becomes the index's `ErrKeyExists`; `None` otherwise.
#[must_use]
pub fn key_exists_err_of(
    error: &(dyn std::error::Error + 'static),
    index: &tidb_model::IndexInfo,
    table: &tidb_model::TableInfo,
) -> Option<Error> {
    let (key, value) = tidb_ingestor_simplesst::duplicate_key_and_value(error)?;
    Some(gen_key_exists_err(key, value, index, table))
}

fn gen_key_exists_err(
    key: &[u8],
    value: &[u8],
    index: &tidb_model::IndexInfo,
    table: &tidb_model::TableInfo,
) -> Error {
    Error::Database(tidb_ddl_build::reorg_errors::gen_key_exists_err(key, value, index, table))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn duplicate_error_falls_back_to_key_when_it_cannot_be_decoded() {
        let table = tidb_model::TableInfo {
            columns: vec![tidb_model::column::ColumnInfo::new(
                1,
                "a",
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            )]
            .into(),
            ..Default::default()
        };
        let index = tidb_model::IndexInfo {
            columns: vec![tidb_model::IndexColumn::default()].into(),
            ..Default::default()
        };
        // Table ID and index ID, then a value whose flag no codec has.
        let error = gen_key_exists_err(b"taaaaaaaa_ibbbbbbbbzz", &[], &index, &table);
        assert_eq!(
            error.to_string(),
            "[kv:1062]Duplicate entry 'taaaaaaaa_ibbbbbbbbzz' for key '.'",
        );
    }
}
