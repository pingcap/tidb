// Copyright 2025 PingCAP, Inc.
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

//! Go `pkg/domain/schema_checker.go`: whether the schema a transaction started
//! with still holds when it commits.

use std::sync::atomic::{AtomicI32, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tidb_infoschema_isvalidator::{Result as CheckResult, SchemaValidator, Validator};
use tidb_kv::transaction::{SchemaLeaseChecker, SchemaLeaseError};
use tidb_metrics::session::SCHEMA_LEASE_ERROR_COUNTER;

use crate::domain_errors::{ERR_INFO_SCHEMA_CHANGED, ERR_INFO_SCHEMA_EXPIRED};

/// Go `SchemaOutOfDateRetryInterval`, in nanoseconds: the wait before a retry.
pub static SCHEMA_OUT_OF_DATE_RETRY_INTERVAL: AtomicU64 = AtomicU64::new(500_000_000);
/// Go `SchemaOutOfDateRetryTimes`: how often a schema that is out of date is
/// checked.
pub static SCHEMA_OUT_OF_DATE_RETRY_TIMES: AtomicI32 = AtomicI32::new(10);

/// Go `SchemaChecker`: checks the schema's validity for one transaction.
pub struct SchemaChecker {
    validator: Arc<SchemaValidator>,
    /// Go `schemaVer`.
    pub schema_ver: i64,
    /// Go `relatedTableIDs`: the physical IDs of the tables the transaction
    /// wrote or skipped the MDL of, checked when MDL is off or was turned off
    /// before the commit's check. `None` is Go's nil.
    related_table_ids: Option<Vec<i64>>,
    /// Go `skippedMDLTableIDs`: those whose MDL was skipped, the only ones
    /// checked while MDL is on.
    skipped_mdl_table_ids: Vec<i64>,
    need_check_schema_by_delta: bool,
}

impl SchemaChecker {
    /// Go `NewSchemaChecker`.
    #[must_use]
    pub fn new(
        validator: Arc<SchemaValidator>,
        schema_ver: i64,
        related_table_ids: Option<Vec<i64>>,
        need_check_schema_by_delta: bool,
    ) -> Self {
        Self { validator, schema_ver, related_table_ids, skipped_mdl_table_ids: Vec::new(), need_check_schema_by_delta }
    }

    /// Go `NewSchemaCheckerWithSkippedMDL`: checks `skipped_mdl_table_ids`
    /// alone while MDL is on, and `related_table_ids` once it was turned off.
    #[must_use]
    pub fn new_with_skipped_mdl(
        validator: Arc<SchemaValidator>,
        schema_ver: i64,
        related_table_ids: Vec<i64>,
        skipped_mdl_table_ids: Vec<i64>,
    ) -> Self {
        Self {
            validator,
            schema_ver,
            related_table_ids: Some(related_table_ids),
            need_check_schema_by_delta: !skipped_mdl_table_ids.is_empty(),
            skipped_mdl_table_ids,
        }
    }

    /// Go `Check`: whether the checker's schema version is valid at `txn_ts`.
    ///
    /// # Errors
    ///
    /// As [`SchemaLeaseChecker::check_by_schema_ver`].
    pub fn check(&self, txn_ts: u64) -> Result<(), SchemaLeaseError> {
        self.check_by_schema_ver(txn_ts, self.schema_ver)
    }
}

impl SchemaLeaseChecker for SchemaChecker {
    fn check_by_schema_ver(&self, txn_ts: u64, start_schema_ver: i64) -> Result<(), SchemaLeaseError> {
        let retry_interval = Duration::from_nanos(SCHEMA_OUT_OF_DATE_RETRY_INTERVAL.load(Ordering::SeqCst));
        for _ in 0..SCHEMA_OUT_OF_DATE_RETRY_TIMES.load(Ordering::SeqCst) {
            let check_ids = if !self.skipped_mdl_table_ids.is_empty() && tidb_vardef::is_mdl_enabled() {
                Some(&self.skipped_mdl_table_ids)
            } else {
                self.related_table_ids.as_ref()
            };
            let (_, result) = self.validator.check(
                txn_ts,
                start_schema_ver,
                check_ids.map(Vec::as_slice),
                self.need_check_schema_by_delta,
            );
            match result {
                CheckResult::Succ => {
                    tidb_failpoint::inject_call_ref::<dyn Fn(&[i64]) + Send + Sync>(
                        "github.com/pingcap/tidb/pkg/domain/afterSchemaCheckSucc",
                        |call| call(self.related_table_ids.as_deref().unwrap_or_default()),
                    );
                    return Ok(());
                }
                CheckResult::Fail => {
                    SCHEMA_LEASE_ERROR_COUNTER.with_label_values(&["changed"]).inc();
                    return Err(SchemaLeaseError { error: ERR_INFO_SCHEMA_CHANGED.gen_with_stack_by_args(&[]) });
                }
                CheckResult::Unknown => tidb_goruntime::proc::sleep(retry_interval),
            }
        }
        SCHEMA_LEASE_ERROR_COUNTER.with_label_values(&["outdated"]).inc();
        Err(SchemaLeaseError { error: ERR_INFO_SCHEMA_EXPIRED.gen_with_stack_by_args(&[]) })
    }
}

#[cfg(test)]
mod tests {
    use tidb_goruntime::sync::{Mutex, MutexGuard};
    use tidb_infoschema_isvalidator::RelatedSchemaChange;

    use super::*;

    /// The retry settings and the MDL switch are the process's, so the tests
    /// that set them run one at a time and put them back.
    struct Settings {
        mdl: bool,
        _serial: MutexGuard<'static, ()>,
    }

    impl Settings {
        fn lock() -> Self {
            static SERIAL: Mutex<()> = Mutex::new(());
            let serial = SERIAL.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
            SCHEMA_OUT_OF_DATE_RETRY_INTERVAL.store(1_000_000, Ordering::SeqCst);
            Self { mdl: tidb_vardef::is_mdl_enabled(), _serial: serial }
        }
    }

    impl Drop for Settings {
        fn drop(&mut self) {
            SCHEMA_OUT_OF_DATE_RETRY_INTERVAL.store(500_000_000, Ordering::SeqCst);
            SCHEMA_OUT_OF_DATE_RETRY_TIMES.store(10, Ordering::SeqCst);
            tidb_vardef::set_enable_mdl(self.mdl);
        }
    }

    /// Go `oracle.GoTimeToTS(time.Now())`.
    fn now_ts() -> u64 {
        let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap();
        u64::try_from(now.as_millis()).unwrap() << 18
    }

    fn change(table: i64) -> RelatedSchemaChange {
        RelatedSchemaChange { phy_tbl_ids: vec![table], action_types: vec![1], amendable: false }
    }

    fn code(checker: &SchemaChecker, ts: u64) -> Option<isize> {
        checker.check(ts).err().map(|error| error.error.code().value())
    }

    /// Go `TestSchemaCheckerSimple`.
    #[test]
    fn test_schema_checker_simple() {
        let _settings = Settings::lock();
        let lease = Duration::from_millis(5);
        let validator = Arc::new(SchemaValidator::new(lease));
        let ts = now_ts();
        validator.update(ts, 0, 2, Some(&change(1)));
        validator.update(ts, 2, 4, Some(&change(2)));
        let checker = |schema_ver, related: Option<i64>| {
            SchemaChecker::new(Arc::clone(&validator), schema_ver, related.map(|id| vec![id]), true)
        };

        // checker's schema version is the same as the current schema version.
        assert_eq!(code(&checker(4, None), ts), None);
        // checker's schema version is less than the current schema version, and it doesn't exist in validator's items.
        // checker's related table ID isn't in validator's changed table IDs.
        assert_eq!(code(&checker(2, Some(3)), ts), None);
        // The checker's schema version isn't in validator's items.
        assert_eq!(code(&checker(1, Some(3)), ts), Some(8028));
        // checker's related table ID is in validator's changed table IDs.
        assert_eq!(code(&checker(1, Some(2)), ts), Some(8028));

        // validator's latest schema version is expired.
        std::thread::sleep(lease + Duration::from_micros(1));
        assert_eq!(code(&checker(4, Some(3)), ts), None);
        assert_eq!(validator.check(now_ts() + (1 << 20), 4, Some(&[3]), true).1, CheckResult::Unknown);
    }

    /// Go `TestSchemaCheckerSimple`'s "delta check IDs and MDL disable
    /// fallback".
    #[test]
    fn delta_check_ids_and_mdl_disable_fallback() {
        let _settings = Settings::lock();
        let validator = Arc::new(SchemaValidator::new(Duration::from_secs(1)));
        let ts = now_ts();
        // The older delta keeps version 10 within the retained window.
        validator.update(ts, 0, 10, Some(&change(99)));
        validator.update(ts, 10, 12, Some(&change(20)));

        tidb_vardef::set_enable_mdl(true);
        let checker = SchemaChecker::new_with_skipped_mdl(Arc::clone(&validator), 10, vec![10, 20], vec![10]);
        assert_eq!(code(&checker, ts), None);
        // A transaction that skipped no lock is the DDL's to wait for.
        assert_eq!(code(&SchemaChecker::new_with_skipped_mdl(validator, 10, vec![20], vec![]), ts), None);
        // MDL is always on in NextGen.
        if !tidb_config_kerneltype::is_next_gen() {
            tidb_vardef::set_enable_mdl(false);
            assert_eq!(code(&checker, ts), Some(8028));
        }
    }

    /// A stopped validator (the node lost its etcd session) knows nothing
    /// until it restarts, and then refuses a version older than the restart.
    #[test]
    fn a_stopped_validator_is_retried_and_then_out_of_date() {
        let _settings = Settings::lock();
        SCHEMA_OUT_OF_DATE_RETRY_TIMES.store(3, Ordering::SeqCst);
        let validator = Arc::new(SchemaValidator::new(Duration::from_secs(45)));
        validator.update(now_ts(), 0, 10, None);
        validator.stop();
        let checker = SchemaChecker::new(Arc::clone(&validator), 11, Some(vec![77]), true);
        let started = std::time::Instant::now();
        let error = checker.check(now_ts()).unwrap_err().error;
        assert!(started.elapsed() >= Duration::from_millis(3));
        assert_eq!(error.code().value(), 8027);
        assert!(error.message().starts_with("Information schema is out of date"), "{}", error.message());

        validator.restart(12);
        validator.update(now_ts(), 10, 12, None);
        let error = checker.check(now_ts()).unwrap_err().error;
        assert_eq!(error.code().value(), 8028);
        assert!(error.message().starts_with("Information schema is changed"), "{}", error.message());
        assert!(error.message().ends_with(". [try again later]"), "{}", error.message());
    }
}
