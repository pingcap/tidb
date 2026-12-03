// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! client-go `txnkv/txnlock/lock.go`: the locks a TiKV key error carries.

use crate::proto::kvrpcpb;
use crate::Error;
use crate::Result;

/// Extract the lock carried by a TiKV key error.
///
/// This mirrors client-go's `ExtractLockFromKeyErr`: a shared-lock wrapper is
/// returned as-is so callers that require exactly one lock retain the source
/// behavior. Use [`extract_locks_from_key_error`] when the caller can resolve
/// every shared holder.
pub fn extract_lock_from_key_error(key_error: &kvrpcpb::KeyError) -> Result<kvrpcpb::LockInfo> {
    key_error
        .locked
        .clone()
        .ok_or_else(|| Error::KeyError(Box::new(key_error.clone())))
}

/// Extract every lock represented by a TiKV key error.
///
/// A shared-lock wrapper has unset transaction fields; client-go expands its
/// `shared_lock_infos` instead of passing that wrapper to the resolver. An
/// exclusive lock remains a single-element result.
pub fn extract_locks_from_key_error(
    key_error: &kvrpcpb::KeyError,
) -> Result<Vec<kvrpcpb::LockInfo>> {
    let lock = extract_lock_from_key_error(key_error)?;
    if lock.shared_lock_infos.is_empty() {
        Ok(vec![lock])
    } else {
        Ok(lock.shared_lock_infos)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_test_extract_locks_from_key_err_expands_shared_lock_holders() {
        let first = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 101,
            lock_type: kvrpcpb::Op::PessimisticLock as i32,
            ..Default::default()
        };
        let second = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 102,
            lock_type: kvrpcpb::Op::Lock as i32,
            ..Default::default()
        };
        let shared_error = kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                key: b"shared-key".to_vec(),
                lock_type: kvrpcpb::Op::SharedLock as i32,
                shared_lock_infos: vec![first.clone(), second.clone()],
                ..Default::default()
            }),
            ..Default::default()
        };

        let locks = extract_locks_from_key_error(&shared_error).unwrap();
        assert_eq!(locks.len(), 2);
        assert_eq!(locks[0].lock_version, 101);
        assert_eq!(locks[0].lock_type, kvrpcpb::Op::PessimisticLock as i32);
        assert_eq!(locks[1].lock_version, 102);
        assert_eq!(locks[1].lock_type, kvrpcpb::Op::Lock as i32);
    }

    #[test]
    fn source_test_extract_locks_from_key_err_preserves_exclusive_lock() {
        let exclusive = kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                key: b"key".to_vec(),
                lock_version: 7,
                lock_type: kvrpcpb::Op::Lock as i32,
                ..Default::default()
            }),
            ..Default::default()
        };

        let locks = extract_locks_from_key_error(&exclusive).unwrap();
        assert_eq!(locks.len(), 1);
        assert_eq!(locks[0].lock_version, 7);
    }

    #[test]
    fn source_test_extract_locks_from_key_err_returns_key_error() {
        let key_error = kvrpcpb::KeyError {
            already_exist: Some(kvrpcpb::AlreadyExist {
                key: b"key".to_vec(),
            }),
            ..Default::default()
        };

        assert!(matches!(
            extract_locks_from_key_error(&key_error),
            Err(Error::KeyError(_))
        ));
    }

    #[test]
    fn source_uncovered_extract_lock_preserves_shared_wrapper() {
        let first = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 101,
            ..Default::default()
        };
        let second = kvrpcpb::LockInfo {
            key: b"shared-key".to_vec(),
            lock_version: 102,
            ..Default::default()
        };
        let shared_error = kvrpcpb::KeyError {
            locked: Some(kvrpcpb::LockInfo {
                lock_type: kvrpcpb::Op::SharedLock as i32,
                shared_lock_infos: vec![first.clone(), second.clone()],
                ..Default::default()
            }),
            ..Default::default()
        };

        assert_eq!(
            extract_lock_from_key_error(&shared_error)
                .unwrap()
                .shared_lock_infos,
            [first, second]
        );
    }
}
