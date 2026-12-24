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

//! Go `store/driver/txn/error.go`: `extractKeyErr` turns client-go's write
//! conflicts and retryable errors into TiDB's, decoding the table keys in
//! them (`newWriteConflictError`, `prettyWriteKey`,
//! `prettyLockNotFoundKey`), and hands every other storage error to
//! `ToTiDBErr` (`tidb_store_driver_error::driver_error::to_tidb_driver_error`).

use std::collections::BTreeMap;
use std::fmt;

use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags, SessionTimeZone};
use tidb_kv::cluster_storage::DuplicateKeyHint;
use tidb_model::{GoShared, TableInfo};
use tidb_tablecodec::table_key::{decode_key_head, KeyHead, RecordHandle};
use tidb_tablecodec::{decode_handle_to_datum_map, decode_table_row_to_map, render_index_values_from_columns, INDEX_ID_MASK};
use tidb_kv::{CommonHandle, Handle, IntHandle};

use tidb_tablecodec::table_key::{decode_index_key, decode_meta_key, decode_record_key, hex};
use tidb_kv::driver::transaction_error::{RedactArg, Redaction, WriteConflict, WriteConflictArgs};
use tidb_kv::TXN_RETRYABLE_MARK;
use tidb_store_driver_error::driver_error::ConvertedDriverError;

/// Retryable transaction failure exposed by the TiDB KV driver boundary.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TransactionError {
    /// Go `newWriteConflictError(conflict)`: `ErrWriteConflict` (`error`,
    /// which is also its cause, as Go's `errors.Cause`), with TiKV's conflict
    /// kept for the session's `tryReplaceWriteConflictError`, which reads
    /// Go's terror arguments.
    WriteConflict {
        /// TiKV's conflict fields.
        conflict: WriteConflict,
        /// Redaction policy used when rendering key diagnostics.
        redaction: Redaction,
        /// The `ErrWriteConflict` it is.
        error: tidb_terror::TerrorError,
    },
}

impl TransactionError {
    /// Go `newWriteConflictError(conflict)` under `redaction`.
    #[must_use]
    pub fn write_conflict(conflict: WriteConflict, redaction: Redaction) -> Self {
        let error = tidb_kv::ERR_WRITE_CONFLICT.gen_with_stack(format!(
            "Write conflict, {} {TXN_RETRYABLE_MARK}",
            write_conflict_detail(&conflict, redaction)
        ));
        Self::WriteConflict { conflict, redaction, error }
    }
}

impl fmt::Display for TransactionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::WriteConflict { error, .. } => error.fmt(formatter),
        }
    }
}

impl std::error::Error for TransactionError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::WriteConflict { error, .. } => Some(error),
        }
    }
}

/// Go `prettyWriteKey`: an encoded write key as table/index/record/meta data.
///
/// The first string is the table prefix and the second string completes the
/// diagnostic, matching the pieces consumed by write-conflict formatting.
#[must_use]
pub fn pretty_write_key(key: &[u8]) -> (String, String) {
    if let Ok((table_id, index_id, values)) = decode_index_key(key) {
        let mut rest = format!(", indexID={index_id}, indexValues={{");
        for value in values {
            rest.push_str(&value);
            rest.push_str(", ");
        }
        rest.push_str("}}");
        return (format!("{{tableID={table_id}"), rest);
    }
    if let Ok((table_id, handle)) = decode_record_key(key) {
        return (
            format!("{{tableID={table_id}"),
            format!(", handle={handle}}}"),
        );
    }
    if let Ok((meta_key, field)) = decode_meta_key(key) {
        return (
            String::new(),
            format!(
                "{{metaKey=true, key={}, field={}}}",
                diagnostic_bytes(&meta_key),
                diagnostic_bytes(&field)
            ),
        );
    }
    let values = key
        .iter()
        .map(|byte| format!("0x{byte:x}"))
        .collect::<Vec<_>>()
        .join(", ");
    (String::new(), format!("[]byte{{{values}}}"))
}

/// `pretty_write_key` over a `kvrpcpb.WriteConflict` key field. An empty
/// field is Go's nil slice -- proto3 never encodes an empty `bytes` field, and
/// client-go's early prewrite conflict (`NewErrWriteConflictWithArgs`) leaves
/// `Primary` unset -- so its `%#v` fallback prints `[]byte(nil)`, not the
/// `[]byte{}` of a decoded empty slice.
fn pretty_write_conflict_key(key: &[u8]) -> (String, String) {
    if key.is_empty() {
        return (String::new(), "[]byte(nil)".to_owned());
    }
    pretty_write_key(key)
}

/// Extracts and formats the byte-array key embedded in `TxnLockNotFound` text.
///
/// Nonmatching or malformed retry messages return an empty diagnostic.
#[must_use]
pub fn pretty_lock_not_found_key(raw_retry: &str) -> String {
    if !raw_retry.contains("TxnLockNotFound") {
        return String::new();
    }
    let Some(start) = raw_retry.find('[') else {
        return String::new();
    };
    let Some(end) = raw_retry[start..].find(']') else {
        return String::new();
    };
    let mut key = Vec::new();
    let encoded = raw_retry[start + 1..start + end].trim();
    if !encoded.is_empty() {
        for value in encoded.split(',') {
            let Ok(value) = value.trim().parse::<u8>() else {
                return String::new();
            };
            key.push(value);
        }
    }
    let (table, rest) = pretty_write_key(&key);
    table + &rest
}

fn diagnostic_bytes(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(value) => value.to_owned(),
        Err(_) => format!("0x{}", hex(bytes)),
    }
}

/// Go `newWriteConflictError`'s `ErrWriteConflict` arguments rendered into
/// its message, between `Write conflict, ` and the retryable mark: the
/// timestamps, `prettyWriteKey` of the conflicting and primary keys with
/// their hex forms (the redacted argument positions), and the reason.
#[must_use]
pub fn write_conflict_detail(conflict: &WriteConflict, redaction: Redaction) -> String {
    new_write_conflict_args(conflict, redaction).detail()
}

/// Go `newWriteConflictError(conflict)`'s arguments under `redaction`.
#[must_use]
pub fn new_write_conflict_args(conflict: &WriteConflict, redaction: Redaction) -> WriteConflictArgs {
    let (key_table_id, key_rest) = pretty_write_conflict_key(&conflict.key);
    let (primary_table_id, primary_rest) = pretty_write_conflict_key(&conflict.primary);
    let key_rest = format!("{key_rest}, originalKey={}, primary=", hex(&conflict.key));
    let primary_rest = format!(
        "{primary_rest}, originalPrimaryKey={}",
        hex(&conflict.primary)
    );
    WriteConflictArgs {
        start_ts: conflict.start_ts,
        conflict_ts: conflict.conflict_ts,
        conflict_commit_ts: conflict.conflict_commit_ts,
        key_table_id: RedactArg::Str(key_table_id).redact(redaction),
        key_rest: RedactArg::Str(key_rest).redact(redaction),
        primary_table_id: RedactArg::Str(primary_table_id).redact(redaction),
        primary_rest: RedactArg::Str(primary_rest).redact(redaction),
        reason: conflict.reason.clone(),
    }
}

/// Go `newWriteConflictError`'s fields of TiKV's `WriteConflict`, its
/// reason by name.
#[must_use]
pub fn write_conflict_from_proto(conflict: &tikv_client::proto::kvrpcpb::WriteConflict) -> WriteConflict {
    let reason = tikv_client::proto::kvrpcpb::write_conflict::Reason::try_from(conflict.reason)
        .map_or_else(|_| conflict.reason.to_string(), |reason| reason.as_str_name().to_owned());
    WriteConflict {
        start_ts: conflict.start_ts,
        conflict_ts: conflict.conflict_ts,
        conflict_commit_ts: conflict.conflict_commit_ts,
        key: conflict.key.clone(),
        primary: conflict.primary.clone(),
        reason,
    }
}

/// Go `extractKeyErr`, keys redacted as the process's redaction mode says.
#[must_use]
pub fn extract_key_err(error: Box<dyn std::error::Error + Send + Sync>) -> Box<dyn std::error::Error + Send + Sync> {
    extract_key_err_with_redaction(error, Redaction::current())
}

/// The duplicated key `error` reports. An undetermined commit reports none:
/// its duplicate only left the result unknown.
pub(crate) fn key_exists_error<'a>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a tikv_client::error::KeyExistsError> {
    if tikv_client::error::is_error_undetermined(error) {
        return None;
    }
    tikv_client::error::chain(error).find_map(|e| e.downcast_ref())
}

/// [`extract_key_err`] under `redaction`.
#[must_use]
pub fn extract_key_err_with_redaction(
    error: Box<dyn std::error::Error + Send + Sync>,
    redaction: Redaction,
) -> Box<dyn std::error::Error + Send + Sync> {
    let source: &(dyn std::error::Error + 'static) = error.as_ref();
    // client-go answers the bare `ErrResultUndetermined`; the client's error
    // carries the failure that left the result unknown, which is not the
    // outcome.
    if tikv_client::error::is_error_undetermined(source) {
        return Box::new(tidb_terror::ERR_RESULT_UNDETERMINED.clone());
    }
    // client-go's `ExtractKeyErr` decodes a key error's `SharedLockLost`; a
    // client-rust path that returns the raw key error is decoded here.
    let lost = tikv_client::error::chain(source).find_map(|e| {
        e.downcast_ref::<tikv_client::error::SharedLockLostError>()
            .map(|lost| &lost.shared_lock_lost)
            .or_else(|| match e.downcast_ref::<tikv_client::Error>() {
                Some(tikv_client::Error::KeyError(key_error)) => key_error.shared_lock_lost.as_ref(),
                _ => None,
            })
    });
    if let Some(lost) = lost {
        return Box::new(tidb_kv::ERR_SHARED_LOCK_LOST.gen_with_stack_by_args(&[
            lost.start_ts.into(),
            tikv_client::redact::key(&lost.key).as_str().into(),
        ]));
    }
    if let Some(conflict) = tikv_client::error::chain(source)
        .find_map(|e| e.downcast_ref::<tikv_client::error::WriteConflictError>())
    {
        return Box::new(TransactionError::write_conflict(
            write_conflict_from_proto(&conflict.conflict),
            redaction,
        ));
    }
    // Concurrent shared-lock upgraders keep their shared locks while waiting,
    // so none can acquire the exclusive lock until one transaction is aborted.
    // Return a non-retryable deadlock so TiDB aborts this transaction and
    // releases its shared lock, allowing the already-waiting upgrader to proceed.
    if let Some(upgrade) = tikv_client::error::chain(source)
        .find_map(|e| e.downcast_ref::<tikv_client::error::LockUpgradeConflictError>())
    {
        return Box::new(tikv_client::Error::Deadlock(tikv_client::error::DeadlockError {
            deadlock: tikv_client::proto::kvrpcpb::Deadlock {
                lock_ts: upgrade.conflict.owner_start_ts,
                lock_key: upgrade.conflict.key.clone(),
                ..Default::default()
            },
            is_retryable: false,
        }));
    }
    if let Some(retryable) = tikv_client::error::chain(source)
        .find_map(|e| e.downcast_ref::<tikv_client::error::RetryableError>())
    {
        let not_found_detail = pretty_lock_not_found_key(&retryable.message);
        return Box::new(tidb_kv::ERR_TXN_RETRYABLE.gen_with_stack_by_args(&[
            format!("{} {not_found_detail}", retryable.message).as_str().into(),
        ]));
    }
    match tidb_store_driver_error::driver_error::to_tidb_err(source) {
        ConvertedDriverError::Terror(converted) => Box::new(converted),
        ConvertedDriverError::Passthrough => error,
    }
}

/// Go `genKeyExistsError`: the fallback when the key's columns cannot be
/// extracted for `kv.GenKeyExistsErr`. Returns `ErrKeyExists`'s arguments.
fn gen_key_exists_error(name: &str, value: String, error: Option<&dyn fmt::Display>) -> DuplicateKeyHint {
    if let Some(error) = error {
        tidb_logutil::bg_logger().info(
            "extractKeyExistsErr meets error",
            &[tidb_logutil::zap_error(error)],
        );
    }
    DuplicateKeyHint { value, key: name.to_owned() }
}

/// Go `kv.GenKeyExistsErr`'s arguments: the key columns joined by `-`.
fn gen_key_exists_err(key_cols: &[Vec<u8>], name: &str) -> DuplicateKeyHint {
    DuplicateKeyHint {
        value: String::from_utf8_lossy(&key_cols.join(&b'-')).into_owned(),
        key: name.to_owned(),
    }
}

/// Go `tikvTxn.extractKeyExistsErr` once the duplicated key's staged
/// `value` is read: the `ErrKeyExists` arguments for `key`, decoded from
/// the schema of the table `table_info` finds by ID (Go `GetTableInfo`).
#[must_use]
pub fn extract_key_exists_err(
    key: &[u8],
    value: &[u8],
    table_info: impl Fn(i64) -> Option<GoShared<TableInfo>>,
) -> DuplicateKeyHint {
    let (table_id, index_id) = match decode_key_head(key) {
        Ok(KeyHead::Record { table_id }) => (table_id, None),
        Ok(KeyHead::Index { table_id, index_id }) => (table_id, Some(index_id & INDEX_ID_MASK)),
        Err(error) => return gen_key_exists_error("UNKNOWN", hex(key), Some(&format!("{error:?}"))),
    };
    let Some(tbl_info) = table_info(table_id) else {
        return gen_key_exists_error("UNKNOWN", hex(key), Some(&"cannot find table info"));
    };
    let tbl_info = tbl_info.read();
    match index_id {
        None => extract_key_exists_err_from_handle(key, value, &tbl_info),
        Some(index_id) => extract_key_exists_err_from_index(key, value, &tbl_info, index_id),
    }
}

/// Go `ExtractKeyExistsErrFromHandle`: `ErrKeyExists`'s arguments for a
/// record key.
#[must_use]
pub fn extract_key_exists_err_from_handle(key: &[u8], value: &[u8], tbl_info: &TableInfo) -> DuplicateKeyHint {
    let name = format!("{}.PRIMARY", tbl_info.name.original());
    let handle = match decode_record_key(key) {
        Ok((_, RecordHandle::Int(handle))) => Handle::Int(IntHandle::new(handle)),
        Ok((_, RecordHandle::Common(encoded))) => match CommonHandle::new(encoded) {
            Ok(handle) => Handle::Common(handle),
            Err(error) => return gen_key_exists_error(&name, hex(key), Some(&error)),
        },
        Ok((_, other)) => return gen_key_exists_error(&name, hex(key), Some(&format!("{other:?}"))),
        Err(error) => return gen_key_exists_error(&name, hex(key), Some(&format!("{error:?}"))),
    };

    if let Ok((_, RecordHandle::Int(int_value))) = decode_record_key(key) {
        if let Some(pk_info) = tbl_info.get_pk_col_info() {
            if pk_info.read().field_type.has_flag(FieldTypeFlags::UNSIGNED) {
                let handle_str = (int_value as u64).to_string();
                return gen_key_exists_err(&[handle_str.into_bytes()], &name);
            }
        }
        return gen_key_exists_err(&[handle.to_string().into_bytes()], &name);
    }

    if value.is_empty() {
        return gen_key_exists_error(&name, handle.to_string(), Some(&"missing value"));
    }

    let Some(idx_info) = tidb_table::tables::scan_from_infos::find_primary_index(tbl_info) else {
        return gen_key_exists_error(&name, handle.to_string(), Some(&"cannot find index info"));
    };
    let idx_info = idx_info.read();

    let cols: BTreeMap<i64, FieldType> = tbl_info
        .columns
        .iter_deref()
        .map(|col| {
            let col = col.read();
            (col.id, col.field_type.clone())
        })
        .collect();
    let handle_col_ids: Vec<i64> = idx_info
        .columns
        .iter_deref()
        .map(|col| tbl_info.columns.get(col.read().offset as usize).expect("index column offset").read().id)
        .collect();

    let local = SessionTimeZone::Local;
    let mut row = match decode_table_row_to_map(value, &cols, Some(&local)) {
        Ok(row) => row,
        Err(error) => return gen_key_exists_error(&name, handle.to_string(), Some(&format!("{error:?}"))),
    };
    if let Err(error) = decode_handle_to_datum_map(Some(&handle), &handle_col_ids, &cols, Some(&local), &mut row) {
        return gen_key_exists_error(&name, handle.to_string(), Some(&format!("{error:?}")));
    }

    let mut value_str = Vec::with_capacity(row.len());
    for col in idx_info.columns.iter_deref() {
        let col = col.read();
        let column = tbl_info.columns.get(col.offset as usize).expect("index column offset");
        let column = column.read();
        let Some(d) = row.get(&column.id) else {
            return gen_key_exists_error(&name, hex(key), Some(&"missing handle column"));
        };
        let mut str = match d.sql_bytes() {
            Ok(str) => str,
            Err(error) => return gen_key_exists_error(&name, hex(key), Some(&format!("{error:?}"))),
        };
        if col.length > 0 && str.len() > col.length as usize {
            str.truncate(col.length as usize);
        }
        if column.field_type.is_binary_string() || column.field_type.code() == FieldTypeCode::Bit {
            str = fmt_non_ascii_printable_char_to_hex(&str);
        }
        value_str.push(str);
    }
    gen_key_exists_err(&value_str, &name)
}

/// Go `ExtractKeyExistsErrFromIndex`: `ErrKeyExists`'s arguments for an
/// index key.
#[must_use]
pub fn extract_key_exists_err_from_index(
    key: &[u8],
    value: &[u8],
    tbl_info: &TableInfo,
    index_id: i64,
) -> DuplicateKeyHint {
    let mut idx_info = None;
    for index in tbl_info.indices.iter_deref() {
        if index.read().id == index_id {
            idx_info = Some(index);
        }
    }
    let Some(idx_info) = idx_info else {
        return gen_key_exists_error("UNKNOWN", hex(key), Some(&"cannot find index info"));
    };
    let idx_info = idx_info.read();
    let name = format!("{}.{}", tbl_info.name.original(), idx_info.name.original());

    if value.is_empty() {
        return gen_key_exists_error(&name, hex(key), Some(&"missing value"));
    }

    let col_info = build_rowcodec_col_info_for_index_columns(&idx_info, tbl_info);
    match render_index_values_from_columns(
        tidb_datatype::new_collation_enabled(),
        Some(&SessionTimeZone::Local),
        &col_info,
        key,
        value,
    ) {
        Ok(values) => gen_key_exists_error(&name, String::from_utf8_lossy(&values.join(&b'-')).into_owned(), None),
        Err(error) => gen_key_exists_error(&name, hex(key), Some(&format!("{error:?}"))),
    }
}

/// Go `tables.BuildRowcodecColInfoForIndexColumns`.
fn build_rowcodec_col_info_for_index_columns(
    idx_info: &tidb_model::IndexInfo,
    tbl_info: &TableInfo,
) -> Vec<tidb_rowcodec::ColumnInfo> {
    idx_info
        .columns
        .iter_deref()
        .map(|idx_col| {
            let idx_col = idx_col.read();
            let col = tbl_info.columns.get(idx_col.offset as usize).expect("index column offset");
            let col = col.read();
            let ft = tidb_model::get_idx_changing_field_type(&idx_col, &col).clone();
            tidb_rowcodec::ColumnInfo {
                id: col.id,
                is_pk_handle: tbl_info.pk_is_handle && ft.has_flag(FieldTypeFlags::PRI_KEY),
                virtual_generated: false,
                field_type: ft,
            }
        })
        .collect()
}

/// Go `util.FmtNonASCIIPrintableCharToHex(str, len(str), true)`.
fn fmt_non_ascii_printable_char_to_hex(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    for &byte in bytes {
        if (0x20..=0x7e).contains(&byte) {
            out.push(byte);
        } else {
            out.extend_from_slice(format!("\\x{byte:02X}").as_bytes());
        }
    }
    out
}
