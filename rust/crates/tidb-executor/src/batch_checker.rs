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

//! Go `pkg/executor/batch_checker.go`: the keys of the rows an INSERT IGNORE,
//! INSERT ... ON DUPLICATE KEY UPDATE, REPLACE or LOAD DATA checks for
//! duplicates, built once per row.

use tidb_datatype::Datum;
use tidb_kv::storage::TableStorage;
use tidb_kv::Key;
use tidb_table::tables::{Index, KvTableError, TableCommon, TableHandle};

use crate::driver::{handle_partition_write_error, kv_write_error, DriverError};

/// Go `keyValueWithDupInfo`. Its `dupErr` is rendered when it is reported
/// ([`Self::dup_err`]): few keys are duplicates.
pub(crate) struct KeyValueWithDupInfo<'t> {
    pub(crate) new_key: Key,
    temp_key_ver: u8,
    /// The unique index the key belongs to, `None` for the record key.
    index: Option<&'t Index>,
}

impl KeyValueWithDupInfo<'_> {
    /// Go `keyValueWithDupInfo.dupErr`, of a key of `row` (the probe row).
    pub(crate) fn dup_err(&self, table: &TableCommon, row: &[Datum]) -> tidb_terror::MysqlError {
        let (text, key_name) = match self.index {
            // The values as `GenIndexKVIter`'s `Next` cut them in place.
            Some(index) => (
                data_to_strings(table.projected_index_values(index, row)),
                table.qualified_key(index.read().name.original()),
            ),
            None => {
                let text = match table.pk_handle_offset() {
                    Some(offset) => row[offset].text().unwrap_or_default(),
                    // The row's values: only the handle's copies are cut.
                    None => data_to_strings(table.common_handle_offsets().iter().map(|offset| &row[*offset])),
                };
                (text, table.qualified_key("PRIMARY"))
            }
        };
        tidb_terror::MysqlError::from_terror(
            &tidb_kv::kv_errors::ERR_KEY_EXISTS.fast_gen_by_args(&[text.into(), key_name.into()]),
        )
    }

    /// Go `tables.FetchDuplicatedHandle(ctx, uk.newKey, txn, uk.tempKeyVer)`:
    /// the row the key names, and the table or partition that holds it.
    pub(crate) fn fetch_duplicated_handle(
        &self,
        table: &TableCommon,
        store: &dyn TableStorage,
        physical_id: i64,
    ) -> Result<Option<(i64, TableHandle)>, DriverError> {
        let handle =
            table.fetch_duplicated_handle(store, &self.new_key, self.temp_key_ver).map_err(kv_write_error)?;
        // A global index's entry names its row's partition.
        Ok(handle.map(|handle| {
            (
                handle.partition_id().unwrap_or(physical_id),
                tidb_table::tables::index_entries::convert_handle(&handle),
            )
        }))
    }

    pub(crate) fn is_temp_index_key(&self) -> bool {
        tidb_tablecodec::table_key::is_temp_index_key(self.new_key.as_ref())
    }

    /// Go `tablecodec.TempIndexKey2IndexKey` of a copy of the key.
    pub(crate) fn origin_key(&self) -> Result<Key, DriverError> {
        let mut origin = self.new_key.as_ref().to_vec();
        tidb_tablecodec::temp_index_key_to_index_key(&mut origin)
            .map_err(|error| kv_write_error(KvTableError::Encode(format!("{error:?}"))))?;
        Ok(Key::from_bytes(origin))
    }
}

/// Go `toBeCheckedRow`.
pub(crate) struct ToBeCheckedRow<'t> {
    pub(crate) row: &'t [Datum],
    /// Go's `probeRow`, when it is not `row`: the public values and those of
    /// each writable column a DDL still hides, at the metadata offsets.
    pub(crate) probe_row: Option<Box<[Datum]>>,
    /// The clustered handle and its record key.
    pub(crate) handle_key: Option<(TableHandle, KeyValueWithDupInfo<'t>)>,
    pub(crate) unique_keys: Vec<KeyValueWithDupInfo<'t>>,
    /// Go's `t`: the table or partition this row belongs to.
    pub(crate) physical_id: i64,
    pub(crate) ignored: bool,
}

impl<'t> ToBeCheckedRow<'t> {
    /// A row without keys: what a foreign key check reads.
    pub(crate) fn of_row(row: &'t [Datum]) -> Self {
        Self { row, probe_row: None, handle_key: None, unique_keys: Vec::new(), physical_id: 0, ignored: false }
    }
}

/// Go `getKeysNeedCheck`: the record key and the unique index keys of each
/// row, which need to be checked whether they are duplicate keys. `selected`
/// is the partitions the statement names, `ignore_err` whether a row without a
/// partition is a warning.
pub(crate) fn get_keys_need_check<'t>(
    ctx: &crate::StmtContext,
    table: &'t TableCommon,
    selected: Option<&[i64]>,
    ignore_err: bool,
    rows: impl ExactSizeIterator<Item = &'t [Datum]>,
) -> Result<Vec<ToBeCheckedRow<'t>>, DriverError> {
    let mut to_be_checked_rows = Vec::with_capacity(rows.len());
    for row in rows {
        to_be_checked_rows.push(get_keys_need_check_one_row(ctx, table, selected, ignore_err, row)?);
    }
    Ok(to_be_checked_rows)
}

/// Go `getKeysNeedCheckOneRow`.
fn get_keys_need_check_one_row<'t>(
    ctx: &crate::StmtContext,
    table: &'t TableCommon,
    selected: Option<&[i64]>,
    ignore_err: bool,
    row: &'t [Datum],
) -> Result<ToBeCheckedRow<'t>, DriverError> {
    // Go `PartitionedTable.GetPartitionByRow`.
    let routed = match selected {
        Some(selected) => table.validate_insert_partitions(row, selected, ctx),
        None => table.locate_partition(row, ctx),
    };
    let physical_id = match routed {
        Ok(id) => id,
        Err(error) => {
            handle_partition_write_error(kv_write_error(error), ignore_err, ctx)?;
            return Ok(ToBeCheckedRow { ignored: true, ..ToBeCheckedRow::of_row(row) });
        }
    };
    let zone = tidb_exprctx::Columns::time_zone(ctx);
    let clustered = table.pk_handle_offset().is_some() || !table.common_handle_offsets().is_empty();
    let handle_key = if clustered {
        let handle = table.handle_of_row(row, &zone, 0, None).map_err(kv_write_error)?;
        let new_key = Key::from_bytes(tidb_tablecodec::table_key::encode_row_key_with_handle(
            physical_id,
            &handle.record_handle(),
        ));
        Some((handle, KeyValueWithDupInfo { new_key, temp_key_ver: 0, index: None }))
    } else {
        None
    };
    // An explicit _tidb_rowid follows the public columns in `row`: the probe
    // row keeps it apart from the non-public values the insert writes at those
    // offsets.
    let probe_row = table
        .insert_write_row(row, ctx, Some(ctx), tidb_exprctx::Columns::type_flags(ctx), &zone)
        .map_err(kv_write_error)?;
    let index_row = probe_row.as_deref().unwrap_or(row);
    let mut unique_keys = Vec::new();
    // The writable unique indexes: one a DDL is still adding counts too.
    for (index, state) in table.writable_unique_check_indexes() {
        if index.clustered_primary || !table.index_condition_holds(index, index_row, &zone).map_err(kv_write_error)? {
            continue;
        }
        // Only a distinct key is checked, and that one has no handle in it:
        // the handle 0 is a placeholder.
        let keys = table
            .index_keys_for_row(index, index_row, &TableHandle::Int(0), physical_id, &zone)
            .map_err(kv_write_error)?;
        for (key, distinct) in keys {
            if !distinct {
                continue;
            }
            // An index being backfilled is checked in its temporary index.
            let (key, temp_key_ver) = state.check_key(key).map_err(kv_write_error)?;
            unique_keys.push(KeyValueWithDupInfo { new_key: Key::from_bytes(key), temp_key_ver, index: Some(index) });
        }
    }
    let probe_row = probe_row.map(Vec::into_boxed_slice);
    Ok(ToBeCheckedRow { row, probe_row, handle_key, unique_keys, physical_id, ignored: false })
}

/// Go `dataToStrings`, joined as `GenKeyExistsErr` joins it: a binary string,
/// a BIT or a binary literal drops its trailing `0x00` bytes (keeping one,
/// binary strings only) and shows each non-printable byte as `\xNN`
/// (`util.FmtNonASCIIPrintableCharToHex`).
fn data_to_strings(values: impl Iterator<Item = impl std::borrow::Borrow<Datum>>) -> String {
    values
        .map(|value| {
            let value = value.borrow();
            let bytes: Option<(&[u8], bool)> = match value {
                Datum::Bytes(bytes) => Some((bytes, true)),
                Datum::String(text) if text.collation() == tidb_charset::Collation::Binary => {
                    Some((text.bytes(), true))
                }
                Datum::Bit(literal) | Datum::BinaryLiteral(literal) => {
                    Some((literal.as_bytes(), false))
                }
                _ => None,
            };
            let Some((mut bytes, trim_zeros)) = bytes else {
                return value.text().unwrap_or_default();
            };
            if trim_zeros {
                let kept = bytes.iter().rposition(|byte| *byte != 0).map_or(0, |last| last + 1);
                bytes = if kept == 0 { &[0] } else { &bytes[..kept] };
            }
            tidb_stringutil::fmt_non_ascii_printable_char_to_hex(bytes, bytes.len(), true)
        })
        .collect::<Vec<_>>()
        .join("-")
}

#[cfg(test)]
mod tests;
