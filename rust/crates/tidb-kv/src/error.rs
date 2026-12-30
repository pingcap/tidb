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

//! Go `pkg/kv/error.go`: its error values are the generated terrors in
//! [`crate::kv_errors`] (Go's `dbterror.ClassKV` / `ClassTiKV` errors);
//! these are the functions the file defines over them.

use std::error::Error;

pub use crate::kv_errors::{
    ERR_ASSERTION_FAILED, ERR_CANNOT_SET_NIL_VALUE, ERR_ENTRY_TOO_LARGE, ERR_INVALID_TXN,
    ERR_KEY_EXISTS, ERR_KEY_TOO_LARGE, ERR_LOCK_EXPIRE, ERR_NOT_EXIST, ERR_NOT_IMPLEMENTED,
    ERR_SHARED_LOCK_LOST, ERR_TXN_RETRYABLE, ERR_TXN_TOO_LARGE, ERR_WRITE_CONFLICT,
};
/// Go `kv.ErrWriteConflictInTiDB` (the generator spells it `..._TI_DB`).
pub use crate::kv_errors::ERR_WRITE_CONFLICT_IN_TI_DB as ERR_WRITE_CONFLICT_IN_TIDB;

/// Go `kv.TxnRetryableMark`: changing it would change TiDB's external
/// error-message contract.
pub const TXN_RETRYABLE_MARK: &str = "[try again later]";

/// Go `kv.IsTxnRetryableError`.
#[must_use]
pub fn is_txn_retryable_error(error: Option<&(dyn Error + 'static)>) -> bool {
    let Some(cause) = error.map(tidb_terror::root_cause) else {
        return false;
    };
    is_txn_retryable_identity(match cause.downcast_ref::<tidb_terror::MysqlError>() {
        Some(error) => error.identity,
        None => cause.downcast_ref::<tidb_terror::TerrorError>().map(tidb_terror::TerrorError::identity),
    })
}

/// Go `kv.IsTxnRetryableError` of an error's identity.
#[must_use]
pub fn is_txn_retryable_identity(identity: Option<tidb_terror::TerrorIdentity>) -> bool {
    [&ERR_TXN_RETRYABLE, &ERR_WRITE_CONFLICT, &ERR_WRITE_CONFLICT_IN_TIDB]
        .into_iter()
        .any(|proto| identity == Some(proto.identity()))
}

/// Go `kv.IsErrNotFound`.
#[must_use]
pub fn is_err_not_found(error: Option<&(dyn Error + 'static)>) -> bool {
    ERR_NOT_EXIST.equal(error)
}

/// Go `kv.GenKeyExistsErr`: the key columns joined by `-`; the message
/// template's `%-.64s` / `%-.192s` bound them.
#[must_use]
pub fn gen_key_exists_err<S: AsRef<str>>(key_columns: &[S], key_name: &str) -> tidb_terror::TerrorError {
    let columns = key_columns.iter().map(AsRef::as_ref).collect::<Vec<_>>().join("-");
    ERR_KEY_EXISTS.fast_gen_by_args(&[columns.as_str().into(), key_name.into()])
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fmt;

    #[derive(Debug)]
    struct ContextError {
        source: tidb_terror::TerrorError,
    }

    impl fmt::Display for ContextError {
        fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
            formatter.write_str("context")
        }
    }

    impl Error for ContextError {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&self.source)
        }
    }

    #[test]
    fn generated_errors_keep_identity() {
        let generated = gen_key_exists_err(&["one", "two"], "primary");
        assert!(ERR_KEY_EXISTS.equal(Some(&generated)));
        assert!(!ERR_NOT_EXIST.equal(Some(&generated)));
        assert_eq!(generated.message(), "Duplicate entry 'one-two' for key 'primary'");
    }

    /// Go's `%-.64s` precision counts runes, so a long multibyte key is cut
    /// at a character, never inside one.
    #[test]
    fn key_exists_precision_counts_characters() {
        let long = "数".repeat(70);
        let generated = gen_key_exists_err(&[long.as_str()], "k");
        assert_eq!(generated.message(), format!("Duplicate entry '{}' for key 'k'", "数".repeat(64)));
    }

    #[test]
    fn classifiers_follow_wrapped_root_identity() {
        let retryable = ContextError {
            source: ERR_TXN_RETRYABLE.clone(),
        };
        let missing = ContextError {
            source: ERR_NOT_EXIST.clone(),
        };

        assert!(is_txn_retryable_error(Some(&retryable)));
        assert!(is_err_not_found(Some(&missing)));
        assert!(!is_txn_retryable_error(Some(&missing)));
    }
}
