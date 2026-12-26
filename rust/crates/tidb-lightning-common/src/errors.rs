//! Go `pkg/lightning/common/errors.go`, the definitions the encoder raises.

use std::sync::LazyLock;
use tidb_terror::{TerrorCode, TerrorError};

fn normalize(message: &str, rfc_code: &str) -> TerrorError {
    TerrorError::normalize(message, rfc_code, TerrorCode::new(0))
}

/// Go `ErrEncodeKV`.
pub static ERR_ENCODE_KV: LazyLock<TerrorError> = LazyLock::new(|| {
    normalize("encode kv error in file %s at offset %d", "Lightning:Restore:ErrEncodeKV")
});

/// Go `ErrCastValue`. Go marks the received value (argument 2) for log
/// redaction only; the error text keeps it.
pub static ERR_CAST_VALUE: LazyLock<TerrorError> = LazyLock::new(|| {
    normalize(
        "Value conversion failed for column '%s'. Expected type: %s, received value: %s. Reason: %s.",
        "Import:ErrCastValue",
    )
});

/// Go `ErrChecksumMismatch`. Go's RFC code is spelled `Lighting`.
pub static ERR_CHECKSUM_MISMATCH: LazyLock<TerrorError> = LazyLock::new(|| {
    normalize(
        "checksum mismatched remote vs local => (checksum: %d vs %d) (total_kvs: %d vs %d) (total_bytes:%d vs %d)",
        "Lighting:Restore:ErrChecksumMismatch",
    )
});

/// Go `ErrFoundDuplicateKeys`. The arguments are byte strings formatted
/// with `%x`, so callers pass the hex text to `generate`.
pub static ERR_FOUND_DUPLICATE_KEYS: LazyLock<TerrorError> = LazyLock::new(|| {
    normalize("found duplicate key '%x', value '%x'", "Lightning:Restore:ErrFoundDuplicateKey")
});

/// Go `ErrFoundDuplicateKeys.Equal(err)`: whether `error`, or an error it was
/// raised from, is one.
#[must_use]
pub fn is_found_duplicate_keys(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| {
        error.downcast_ref::<TerrorError>().is_some_and(|error| error.equal(Some(&*ERR_FOUND_DUPLICATE_KEYS)))
    })
}

/// Go `ErrFoundDataConflictRecords`.
pub static ERR_FOUND_DATA_CONFLICT_RECORDS: LazyLock<TerrorError> = LazyLock::new(|| {
    normalize(
        "found data conflict records in table %s, primary key is '%s', row data is '%s'",
        "Lightning:Restore:ErrFoundDataConflictRecords",
    )
});

/// Go `ErrFoundIndexConflictRecords`.
pub static ERR_FOUND_INDEX_CONFLICT_RECORDS: LazyLock<TerrorError> = LazyLock::new(|| {
    normalize(
        "found index conflict records in table %s, index name is '%s', unique key is '%s', primary key is '%s'",
        "Lightning:Restore:ErrFoundIndexConflictRecords",
    )
});
