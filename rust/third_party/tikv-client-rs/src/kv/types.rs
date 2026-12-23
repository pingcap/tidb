// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::collections::HashMap;
use std::mem::size_of;
use std::sync::atomic::AtomicU32;
use std::sync::{Arc, Mutex};
use std::time::SystemTime;

use async_trait::async_trait;

use crate::proto::kvrpcpb;
use crate::Result;

pub const LOCK_ALWAYS_WAIT: i64 = i64::MAX;
pub const LOCK_NO_WAIT: i64 = -1;

/// Value returned by a pessimistic-lock operation and its lock state.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReturnedValue {
    pub value: Vec<u8>,
    pub exists: bool,
    pub locked_with_conflict_ts: u64,
    pub already_locked: bool,
}

/// client-go's `LockCtx.OnDeadlock` receives the same `tikverr.ErrDeadlock`
/// the lock request fails with.
pub use crate::error::DeadlockError;

pub type ResourceGroupTagger =
    Arc<dyn Fn(&kvrpcpb::PessimisticLockRequest) -> Vec<u8> + Send + Sync>;
pub type DeadlockHandler = Arc<dyn Fn(&DeadlockError) + Send + Sync>;

/// Options and result collection for pessimistic locking.
pub struct LockContext {
    pub killed: Option<Arc<AtomicU32>>,
    pub for_update_ts: u64,
    lock_wait_time: Option<i64>,
    pub wait_start_time: Option<SystemTime>,
    pub return_values: bool,
    pub check_existence: bool,
    pub lock_only_if_exists: bool,
    pub in_share_mode: bool,
    /// Allows pessimistic locks acquired in shared mode to be upgraded to
    /// exclusive locks when those keys are locked again.
    pub allow_shared_lock_upgrade: bool,
    values: Mutex<crate::util::fx_hash::FxHashMap<Vec<u8>, ReturnedValue>>,
    pub max_locked_with_conflict_ts: u64,
    pub lock_expired: Option<Arc<AtomicU32>>,
    /// client-go `LockCtx.Stats`: the details of the latest `LockKeys`
    /// call, set by that call.
    pub stats: Option<crate::util::LockKeysDetails>,
    pub resource_group_tag: Vec<u8>,
    pub resource_group_tagger: Option<ResourceGroupTagger>,
    pub on_deadlock: Option<DeadlockHandler>,
    pub max_execution_deadline: Option<SystemTime>,
}

impl Default for LockContext {
    fn default() -> Self {
        Self {
            killed: None,
            for_update_ts: 0,
            lock_wait_time: None,
            wait_start_time: None,
            return_values: false,
            check_existence: false,
            lock_only_if_exists: false,
            in_share_mode: false,
            allow_shared_lock_upgrade: false,
            values: Mutex::new(Default::default()),
            max_locked_with_conflict_ts: 0,
            lock_expired: None,
            stats: None,
            resource_group_tag: Vec::new(),
            resource_group_tagger: None,
            on_deadlock: None,
            max_execution_deadline: None,
        }
    }
}

impl LockContext {
    pub fn new(for_update_ts: u64, lock_wait_time: i64, wait_start_time: SystemTime) -> Self {
        Self {
            for_update_ts,
            lock_wait_time: Some(lock_wait_time),
            wait_start_time: Some(wait_start_time),
            ..Self::default()
        }
    }

    pub fn lock_wait_time(&mut self) -> i64 {
        *self.lock_wait_time.get_or_insert(LOCK_ALWAYS_WAIT)
    }

    pub fn init_return_values(&mut self, capacity: usize) {
        self.return_values = true;
        self.values.lock().unwrap().reserve(capacity);
    }

    pub fn init_check_existence(&mut self, capacity: usize) {
        self.check_existence = true;
        self.values.lock().unwrap().reserve(capacity);
    }

    pub fn insert_returned_value(&self, key: Vec<u8>, value: ReturnedValue) {
        self.values.lock().unwrap().insert(key, value);
    }

    /// Returns `(value, true)` unless the key was already locked.
    pub fn value_not_locked(&self, key: &[u8]) -> (Option<Vec<u8>>, bool) {
        match self.values.lock().unwrap().get(key) {
            Some(value) if value.already_locked => (None, false),
            Some(value) => (Some(value.value.clone()), true),
            None => (None, true),
        }
    }

    /// Returns the full result recorded for one pessimistic-lock key.
    ///
    /// This is the owned Rust counterpart of client-go's public `LockCtx.Values`
    /// map and preserves existence, conflict timestamp, and already-locked
    /// metadata in addition to the optional value convenience above.
    pub fn returned_value(&self, key: &[u8]) -> Option<ReturnedValue> {
        self.values.lock().unwrap().get(key).cloned()
    }

    /// client-go `LockCtx.IterateValuesNotLocked` for a caller that keeps
    /// what it is handed: each key this lock newly locked, at no newer
    /// commit, with its value (`None` when the key does not exist). The keys
    /// and values are moved out of the context, not copied.
    pub fn take_values_not_locked(&mut self) -> impl Iterator<Item = (Vec<u8>, Option<Vec<u8>>)> {
        std::mem::take(self.values.get_mut().unwrap())
            .into_iter()
            .filter(|(_, value)| !value.already_locked && value.locked_with_conflict_ts == 0)
            .map(|(key, value)| (key, value.exists.then_some(value.value)))
    }

    /// client-go `collectAggressiveLockingStats`' count over `lockCtx.Values`:
    /// the keys locked despite a newer committed version.
    pub fn locked_with_conflict_count(&self) -> usize {
        self.values
            .lock()
            .unwrap()
            .values()
            .filter(|value| value.locked_with_conflict_ts != 0)
            .count()
    }

    /// Returns the number of per-key pessimistic-lock results collected.
    pub fn returned_values_len(&self) -> usize {
        self.values.lock().unwrap().len()
    }

    pub fn for_each_value_not_locked(&self, mut function: impl FnMut(&[u8], &[u8])) {
        let values = self.values.lock().unwrap();
        for (key, value) in values.iter() {
            if !value.already_locked {
                function(key, &value.value);
            }
        }
    }
}

/// A value and its optional commit timestamp.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ValueEntry {
    pub value: Vec<u8>,
    pub commit_ts: u64,
}

impl ValueEntry {
    pub fn new(value: Vec<u8>, commit_ts: u64) -> Self {
        Self { value, commit_ts }
    }

    pub fn is_value_empty(&self) -> bool {
        self.value.is_empty()
    }

    pub fn size(&self) -> usize {
        size_of::<Self>() + self.value.len()
    }
}

/// Options common to point and batch gets.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GetOption {
    ReturnCommitTs,
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct GetOptions {
    return_commit_ts: bool,
}

impl GetOptions {
    pub fn apply(&mut self, options: &[GetOption]) {
        self.return_commit_ts |= options.contains(&GetOption::ReturnCommitTs);
    }

    pub const fn return_commit_ts(&self) -> bool {
        self.return_commit_ts
    }
}

#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchGetOptions {
    return_commit_ts: bool,
}

impl BatchGetOptions {
    pub fn apply(&mut self, options: &[GetOption]) {
        self.return_commit_ts |= options.contains(&GetOption::ReturnCommitTs);
    }

    pub const fn return_commit_ts(&self) -> bool {
        self.return_commit_ts
    }
}

pub fn batch_get_to_get_options(options: &[GetOption]) -> Vec<GetOption> {
    options.to_vec()
}

#[async_trait]
pub trait Getter: Send + Sync {
    async fn get(&self, key: &[u8], options: &[GetOption]) -> Result<ValueEntry>;
}

#[async_trait]
pub trait BatchGetter: Send + Sync {
    async fn batch_get(
        &self,
        keys: &[Vec<u8>],
        options: &[GetOption],
    ) -> Result<HashMap<Vec<u8>, ValueEntry>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_test_get_options() {
        let cases = [
            (Vec::new(), false),
            (vec![GetOption::ReturnCommitTs], true),
            (batch_get_to_get_options(&[]), false),
            (batch_get_to_get_options(&[GetOption::ReturnCommitTs]), true),
        ];
        for (options, expected_return_commit_ts) in cases {
            let mut actual = GetOptions::default();
            actual.apply(&options);
            assert_eq!(actual.return_commit_ts(), expected_return_commit_ts);
        }
    }

    #[test]
    fn source_test_batch_get_options() {
        let cases = [(Vec::new(), false), (vec![GetOption::ReturnCommitTs], true)];
        for (options, expected_return_commit_ts) in cases {
            let mut actual = BatchGetOptions::default();
            actual.apply(&options);
            assert_eq!(actual.return_commit_ts(), expected_return_commit_ts);
        }
    }

    #[test]
    fn source_test_value_entry() {
        assert!(ValueEntry::default().is_value_empty());
        // Go distinguishes empty and nil slices; both source rows map to an
        // empty Vec while retaining their independent executable cases.
        for source_case in ["empty slice", "nil slice"] {
            assert!(
                ValueEntry::new(Vec::new(), 123).is_value_empty(),
                "source case {source_case}"
            );
        }
        assert!(!ValueEntry::new(vec![b'x'], 123).is_value_empty());
        assert!(!ValueEntry::new(vec![b'x'], 0).is_value_empty());

        // Size is a production branch with no assertion in the source test.
        assert_eq!(
            ValueEntry::new(vec![1, 2], 3).size(),
            size_of::<ValueEntry>() + 2
        );
    }

    #[test]
    fn lock_context_defaults_and_returned_values_match_source_behavior() {
        let mut context = LockContext::default();
        assert_eq!(context.lock_wait_time(), LOCK_ALWAYS_WAIT);
        context.init_return_values(2);
        assert!(context.return_values);
        context.init_check_existence(2);
        assert!(context.check_existence);
        context.insert_returned_value(
            b"open".to_vec(),
            ReturnedValue {
                value: b"value".to_vec(),
                ..ReturnedValue::default()
            },
        );
        context.insert_returned_value(
            b"locked".to_vec(),
            ReturnedValue {
                already_locked: true,
                ..ReturnedValue::default()
            },
        );
        assert_eq!(
            context.value_not_locked(b"open"),
            (Some(b"value".to_vec()), true)
        );
        assert_eq!(context.value_not_locked(b"locked"), (None, false));
        assert_eq!(context.value_not_locked(b"missing"), (None, true));

        let mut seen = Vec::new();
        context.for_each_value_not_locked(|key, value| seen.push((key.to_vec(), value.to_vec())));
        assert_eq!(seen, vec![(b"open".to_vec(), b"value".to_vec())]);
    }
}
