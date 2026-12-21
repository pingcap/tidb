//! Timestamp-oracle contracts and timestamp conversion helpers.
//!
//! This module is the Rust counterpart of client-go's `oracle` package. Concrete
//! PD and local oracle implementations belong to the separate `oracle/oracles`
//! package boundary.

pub mod oracles;

use std::error::Error;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use thiserror::Error;

const PHYSICAL_SHIFT_BITS: u32 = 18;
const LOGICAL_BITS: u64 = (1 << PHYSICAL_SHIFT_BITS) - 1;

/// The default transaction scope for an oracle service.
pub const GLOBAL_TXN_SCOPE: &str = "global";

/// Options applied to a timestamp-oracle operation.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct OracleOption {
    /// Transaction scope used to select the timestamp stream; the global
    /// scope (nearly every request's) is static text, as Go's string is free
    /// to copy.
    pub txn_scope: std::borrow::Cow<'static, str>,
}

impl OracleOption {
    /// The option of transaction scope `scope`.
    pub fn of_scope(scope: &str) -> Self {
        Self { txn_scope: txn_scope_of(scope) }
    }
}

/// A transaction scope as a setting keeps it: the global and empty scopes
/// (nearly every request's) are static text, not a copy.
pub fn txn_scope_of(scope: &str) -> std::borrow::Cow<'static, str> {
    match scope {
        GLOBAL_TXN_SCOPE => std::borrow::Cow::Borrowed(GLOBAL_TXN_SCOPE),
        "" => std::borrow::Cow::Borrowed(""),
        scope => std::borrow::Cow::Owned(scope.to_owned()),
    }
}

/// A dynamically typed error returned by an oracle implementation.
pub type OracleError = Box<dyn Error + Send + Sync + 'static>;

/// A result returned by an oracle implementation.
pub type OracleResult<T> = std::result::Result<T, OracleError>;

/// A future that promises to return a timestamp.
#[async_trait]
pub trait TimestampFuture: Send + Sync {
    /// Wait for the promised timestamp.
    async fn wait(&self) -> OracleResult<u64>;
}

/// Validates whether a timestamp is safe to use for a read.
#[async_trait]
pub trait ReadTimestampValidator: Send + Sync {
    /// Check only timestamp-oracle safety; this does not check GC safepoints.
    async fn validate_read_timestamp(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> OracleResult<()>;

    /// client-go `ValidateReadTS`'s answers that need no wait -- a
    /// `MaxUint64` read, a timestamp at or under the cached last one --
    /// without the boxed future of [`Self::validate_read_timestamp`];
    /// `None` when only that can tell.
    fn validate_read_timestamp_cached(
        &self,
        read_timestamp: u64,
        is_stale_read: bool,
        option: &OracleOption,
    ) -> Option<OracleResult<()>> {
        let _ = (read_timestamp, is_stale_read, option);
        None
    }
}

/// Provides strictly ascending timestamps.
///
/// Rust future cancellation replaces Go's `context.Context` cancellation: a
/// caller cancels an in-flight operation by dropping its returned future.
#[async_trait]
pub trait Oracle: ReadTimestampValidator + Send + Sync {
    /// Get a timestamp from the selected transaction scope.
    async fn get_timestamp(&self, option: &OracleOption) -> OracleResult<u64>;

    /// Start fetching a timestamp without waiting for it immediately.
    fn get_timestamp_async(&self, option: &OracleOption) -> Box<dyn TimestampFuture>;

    /// Get the most recently cached, low-resolution timestamp.
    async fn get_low_resolution_timestamp(&self, option: &OracleOption) -> OracleResult<u64>;

    /// Start fetching the cached, low-resolution timestamp.
    fn get_low_resolution_timestamp_async(&self, option: &OracleOption)
        -> Box<dyn TimestampFuture>;

    /// Set the interval used to refresh low-resolution timestamps.
    fn set_low_resolution_timestamp_update_interval(
        &self,
        update_interval: Duration,
    ) -> OracleResult<()>;

    /// Estimate a timestamp `previous_seconds` before the current time.
    ///
    /// The returned timestamp must be validated before it is used to read data.
    async fn get_stale_timestamp(
        &self,
        transaction_scope: &str,
        previous_seconds: u64,
    ) -> OracleResult<u64>;

    /// Return whether the lock's TTL has elapsed.
    fn is_expired(&self, lock_timestamp: u64, ttl: u64, option: &OracleOption) -> bool;

    /// Return the number of milliseconds until the lock expires.
    fn until_expired(&self, lock_timestamp: u64, ttl: u64, option: &OracleOption) -> i64;

    /// Close the oracle and release its resources.
    fn close(&self);

    /// Get the external timestamp.
    async fn get_external_timestamp(&self) -> OracleResult<u64>;

    /// Set the external timestamp.
    async fn set_external_timestamp(&self, timestamp: u64) -> OracleResult<()>;

    /// Get the minimum timestamp across all TSO keyspace groups.
    async fn get_all_tso_keyspace_group_min_timestamp(&self) -> OracleResult<u64>;
}

/// A read-timestamp validator that always succeeds.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopReadTimestampValidator;

#[async_trait]
impl ReadTimestampValidator for NoopReadTimestampValidator {
    async fn validate_read_timestamp(
        &self,
        _read_timestamp: u64,
        _is_stale_read: bool,
        _option: &OracleOption,
    ) -> OracleResult<()> {
        Ok(())
    }

    fn validate_read_timestamp_cached(&self, _: u64, _: bool, _: &OracleOption) -> Option<OracleResult<()>> {
        Some(Ok(()))
    }
}

/// A read timestamp that is later than the oracle's current timestamp.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error(
    "cannot set read timestamp to a future time, readTS: {read_timestamp}, currentTS: {current_timestamp}"
)]
pub struct FutureTimestampReadError {
    /// Timestamp requested by the reader.
    pub read_timestamp: u64,
    /// Latest timestamp confirmed by the oracle.
    pub current_timestamp: u64,
}

/// An attempt to use the latest-timestamp sentinel for a stale read.
#[derive(Clone, Copy, Debug, Eq, Error, PartialEq)]
#[error("cannot set read ts to max uint64 for stale read")]
pub struct LatestStaleReadError;

/// client-go `oracle.ComposeTS`.
///
/// Compose a timestamp from signed physical and logical parts.
///
/// The arithmetic wraps exactly like client-go's `int64` expression before the
/// result is converted to `uint64`.
pub fn compose_ts(physical: i64, logical: i64) -> u64 {
    physical
        .wrapping_shl(PHYSICAL_SHIFT_BITS)
        .wrapping_add(logical) as u64
}

/// client-go `oracle.ExtractPhysical`: a timestamp's physical, millisecond
/// component.
pub fn extract_physical(timestamp: u64) -> i64 {
    (timestamp >> PHYSICAL_SHIFT_BITS) as i64
}

/// client-go `oracle.ExtractLogical`.
pub fn extract_logical(timestamp: u64) -> i64 {
    (timestamp & LOGICAL_BITS) as i64
}

/// client-go `oracle.GetPhysical`: Unix time in milliseconds, truncating
/// sub-millisecond precision.
pub fn get_physical(time: SystemTime) -> i64 {
    let nanoseconds = match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration_as_nanoseconds(duration),
        Err(error) => -duration_as_nanoseconds(error.duration()),
    };
    (nanoseconds / 1_000_000) as i64
}

/// client-go `oracle.GetTimeFromTS`: a timestamp's physical component as a
/// system time.
pub fn get_time_from_ts(timestamp: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_millis(extract_physical(timestamp) as u64)
}

/// client-go `oracle.GoTimeToTS`: a system time as a timestamp with a zero
/// logical component.
pub fn go_time_to_ts(time: SystemTime) -> u64 {
    get_physical(time).wrapping_shl(PHYSICAL_SHIFT_BITS) as u64
}

/// client-go `oracle.GoTimeToLowerLimitStartTS`: the minimum start timestamp
/// for an uncommitted transaction.
///
/// `max_transaction_time_ms` is the maximum number of milliseconds from begin
/// to commit. A negative value follows Go duration behavior and moves the lower
/// limit forward.
pub fn go_time_to_lower_limit_start_ts(
    now: SystemTime,
    max_transaction_time_ms: i64,
) -> u64 {
    let nanoseconds = max_transaction_time_ms
        .wrapping_neg()
        .wrapping_mul(1_000_000);
    let lower_limit = add_wrapping_nanoseconds(now, nanoseconds);
    go_time_to_ts(lower_limit)
}

pub(crate) fn add_wrapping_nanoseconds(time: SystemTime, nanoseconds: i64) -> SystemTime {
    let offset = Duration::from_nanos(nanoseconds.unsigned_abs());
    if nanoseconds >= 0 {
        time.checked_add(offset)
    } else {
        time.checked_sub(offset)
    }
    .expect("timestamp is outside the range supported by SystemTime")
}

fn duration_as_nanoseconds(duration: Duration) -> i128 {
    i128::from(duration.as_secs()) * 1_000_000_000 + i128::from(duration.subsec_nanos())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oracle_interfaces_are_object_safe() {
        fn accepts_oracle(_: &dyn Oracle) {}
        fn accepts_future(_: &dyn TimestampFuture) {}

        let _ = accepts_oracle;
        let _ = accepts_future;
    }

    #[test]
    fn timestamp_parts_match_client_go() {
        let timestamp = compose_ts(1_701_234_567_890, 123_456);
        assert_eq!(extract_physical(timestamp), 1_701_234_567_890);
        assert_eq!(extract_logical(timestamp), 123_456);

        assert_eq!(compose_ts(0, -1), u64::MAX);
        assert_eq!(
            compose_ts(i64::MAX, 0),
            u64::MAX << PHYSICAL_SHIFT_BITS
        );
        assert_eq!(extract_physical(u64::MAX), (1_i64 << 46) - 1);
        assert_eq!(extract_logical(u64::MAX), (1_i64 << 18) - 1);
    }

    #[test]
    fn system_time_conversions_use_millisecond_precision() {
        let time = UNIX_EPOCH + Duration::new(1_701_234_567, 890_999_999);
        let timestamp = go_time_to_ts(time);
        assert_eq!(get_physical(time), 1_701_234_567_890);
        assert_eq!(extract_logical(timestamp), 0);
        assert_eq!(
            get_time_from_ts(timestamp),
            time - Duration::from_nanos(999_999)
        );

        assert_eq!(get_physical(UNIX_EPOCH - Duration::from_nanos(1)), 0);
        assert_eq!(
            get_physical(UNIX_EPOCH - Duration::from_nanos(1_000_001)),
            -1
        );
    }

    #[test]
    fn lower_limit_shifts_before_truncating_to_milliseconds() {
        let now = UNIX_EPOCH + Duration::from_micros(500);
        assert_eq!(
            go_time_to_lower_limit_start_ts(now, 1),
            go_time_to_ts(UNIX_EPOCH - Duration::from_micros(500))
        );
        assert_eq!(
            go_time_to_lower_limit_start_ts(now, -1),
            go_time_to_ts(UNIX_EPOCH + Duration::from_micros(1_500))
        );

        // Go first converts the signed millisecond count to `time.Duration`.
        // Its nanosecond multiplication wraps before `time.Time.Add` runs.
        assert_eq!(
            go_time_to_lower_limit_start_ts(now, i64::MAX),
            go_time_to_ts(now + Duration::from_millis(1))
        );
        assert_eq!(
            go_time_to_lower_limit_start_ts(now, i64::MIN),
            go_time_to_ts(now)
        );
    }

    #[tokio::test]
    async fn noop_validator_always_succeeds() {
        let validator = NoopReadTimestampValidator;
        let option = OracleOption {
            txn_scope: GLOBAL_TXN_SCOPE.into(),
        };
        validator
            .validate_read_timestamp(u64::MAX, true, &option)
            .await
            .unwrap();
    }

    #[test]
    fn oracle_errors_preserve_source_text_and_fields() {
        let future = FutureTimestampReadError {
            read_timestamp: 42,
            current_timestamp: 41,
        };
        assert_eq!(future.read_timestamp, 42);
        assert_eq!(future.current_timestamp, 41);
        assert_eq!(
            future.to_string(),
            "cannot set read timestamp to a future time, readTS: 42, currentTS: 41"
        );
        assert_eq!(
            LatestStaleReadError.to_string(),
            "cannot set read ts to max uint64 for stale read"
        );
    }
}

/// client-go `KVStore.oracle`: the timestamp oracle a store's transactions,
/// lock resolution and read validation use, replaced by `SetOracle` (tests
/// install [`oracles::MockOracle`]). Until one is installed it is the store's
/// PD oracle (client-go `NewKVStore`'s `oracles.NewPdOracle`), so every
/// timestamp the store hands out updates the last timestamp read validation
/// and low-resolution reads use; a client with no PD oracle reads the PD
/// client's TSO directly.
#[derive(Clone, Default)]
pub struct StoreOracle {
    installed: std::sync::Arc<InstalledOracle>,
    pd_oracle: Option<std::sync::Arc<dyn Oracle>>,
    /// With no oracle: the last timestamp read from the PD client, which
    /// stands for client-go `pdOracle`'s `lastTS`.
    last_ts: std::sync::Arc<std::sync::Mutex<Option<u64>>>,
}

/// [`StoreOracle`]'s `SetOracle` slot, shared by its clones, and whether it
/// was ever filled (it is never emptied).
#[derive(Default)]
struct InstalledOracle {
    slot: std::sync::RwLock<Option<std::sync::Arc<dyn Oracle>>>,
    set: std::sync::atomic::AtomicBool,
}

impl std::fmt::Debug for StoreOracle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StoreOracle")
            .field("installed", &self.installed().is_some())
            .finish()
    }
}

impl StoreOracle {
    /// The store oracle over the store's PD oracle.
    pub fn over_pd_oracle(pd_oracle: std::sync::Arc<dyn Oracle>) -> Self {
        Self {
            installed: Default::default(),
            pd_oracle: Some(pd_oracle),
            last_ts: Default::default(),
        }
    }

    /// client-go `KVStore.SetOracle`.
    pub fn set(&self, oracle: std::sync::Arc<dyn Oracle>) {
        let mut slot = self
            .installed
            .slot
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *slot = Some(oracle);
        self.installed.set.store(true, std::sync::atomic::Ordering::Release);
    }

    /// The installed oracle, if any. Every read asks; with none installed
    /// (the store's PD oracle serves) it answers without the shared lock.
    pub fn installed(&self) -> Option<std::sync::Arc<dyn Oracle>> {
        if !self.installed.set.load(std::sync::atomic::Ordering::Acquire) {
            return None;
        }
        self.installed
            .slot
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    /// client-go `lr.store.GetOracle().GetLowResolutionTimestamp(ctx,
    /// &oracle.Option{TxnScope: oracle.GlobalTxnScope})`: the oracle's cached
    /// timestamp. A store with no oracle (a mock PD client) answers the PD
    /// client's timestamp.
    pub async fn get_low_resolution_timestamp<PdC: crate::PdClient + ?Sized>(
        &self,
        pd: &std::sync::Arc<PdC>,
    ) -> crate::Result<u64> {
        use crate::TimestampExt;
        match self.installed().or_else(|| self.pd_oracle.clone()) {
            Some(oracle) => oracle
                .get_low_resolution_timestamp(&OracleOption {
                    txn_scope: GLOBAL_TXN_SCOPE.into(),
                })
                .await
                .map_err(|error| match error.downcast::<crate::Error>() {
                    Ok(error) => *error,
                    Err(error) => crate::Error::StringError(error.to_string()),
                }),
            None => {
                let timestamp = pd.clone().get_timestamp().await?.version();
                self.observe_last_ts(timestamp);
                Ok(timestamp)
            }
        }
    }

    fn last_ts(&self) -> Option<u64> {
        *self
            .last_ts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// client-go `pdOracle.setLastTS`: keeps the newest.
    fn observe_last_ts(&self, timestamp: u64) {
        let mut last = self
            .last_ts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        *last = Some(last.map_or(timestamp, |last| last.max(timestamp)));
    }

    /// client-go `oracle.IsExpired(lockTS, TTL, global)`: against the
    /// oracle's last timestamp, or with no oracle the last PD timestamp read
    /// here; with none yet, expired (client-go `pdOracle.IsExpired`).
    pub fn is_expired(&self, lock_timestamp: u64, ttl: u64) -> bool {
        match self.installed().or_else(|| self.pd_oracle.clone()) {
            Some(oracle) => oracle.is_expired(
                lock_timestamp,
                ttl,
                &OracleOption {
                    txn_scope: GLOBAL_TXN_SCOPE.into(),
                },
            ),
            None => self.last_ts().is_none_or(|last| {
                extract_physical(last) >= extract_physical(lock_timestamp).wrapping_add(ttl as i64)
            }),
        }
    }

    /// client-go `oracle.UntilExpired(lockTS, TTL, global)`: milliseconds
    /// until the lock expires against the same last timestamp; with none
    /// yet, 0 (client-go `pdOracle.UntilExpired`).
    pub fn until_expired(&self, lock_timestamp: u64, ttl: u64) -> i64 {
        match self.installed().or_else(|| self.pd_oracle.clone()) {
            Some(oracle) => oracle.until_expired(
                lock_timestamp,
                ttl,
                &OracleOption {
                    txn_scope: GLOBAL_TXN_SCOPE.into(),
                },
            ),
            None => self.last_ts().map_or(0, |last| {
                extract_physical(lock_timestamp)
                    .wrapping_add(ttl as i64)
                    .wrapping_sub(extract_physical(last))
            }),
        }
    }

    /// client-go `KVStore.getTimestampWithRetry` (global scope): the
    /// oracle's timestamp, retried with `BoPDRPC` until `bo`'s budget is
    /// spent. The call reports under a `TiKVStore.getTimestampWithRetry`
    /// span that becomes `bo`'s ctx.
    pub async fn get_timestamp_with_retry<PdC: crate::PdClient + ?Sized>(
        &self,
        pd: &std::sync::Arc<PdC>,
        bo: &mut crate::retry::RetryBackoffer,
    ) -> crate::Result<crate::Timestamp> {
        let slot = bo.client_span_slot();
        let span = slot.start_span("TiKVStore.getTimestampWithRetry");
        let result = async {
            loop {
                let mut result =
                    crate::trace::with_bo_span_slot(slot.clone(), self.get_timestamp(pd)).await;
                // "mockGetTSErrorInRetry should wait MockCommitErrorOnce
                // first, then will run into retry() logic. Then
                // mockGetTSErrorInRetry will return retryable error when
                // first retry."
                if crate::util::eval_failpoint_async("mockGetTSErrorInRetry", |value| value)
                    .await
                    .ok()
                    .flatten()
                    .flatten()
                    .is_some_and(|value| value == "true")
                    && crate::util::eval_failpoint("mockCommitErrorOpt", |_| ())
                        .ok()
                        .flatten()
                        .is_none()
                {
                    result = Err(crate::Error::PdServerTimeout(crate::error::new_pd_server_timeout(
                        "mock PD timeout",
                    )));
                }
                match result {
                    Ok(timestamp) => return Ok(timestamp),
                    Err(error) => bo
                        .backoff(
                            crate::retry::BO_PD_RPC,
                            format!("get timestamp failed: {error}"),
                        )
                        .await
                        .map_err(crate::Error::from)?,
                }
            }
        }
        .await;
        drop(span);
        result
    }

    /// client-go `getTimestampWithRetry`'s oracle call, global scope.
    pub async fn get_timestamp<PdC: crate::PdClient + ?Sized>(
        &self,
        pd: &std::sync::Arc<PdC>,
    ) -> crate::Result<crate::Timestamp> {
        use crate::TimestampExt;
        match self.installed().or_else(|| self.pd_oracle.clone()) {
            Some(oracle) => oracle
                .get_timestamp(&OracleOption {
                    txn_scope: GLOBAL_TXN_SCOPE.into(),
                })
                .await
                .map(crate::Timestamp::from_version)
                // The PD oracle boxes the PD client's own error: keep its type.
                .map_err(|error| match error.downcast::<crate::Error>() {
                    Ok(error) => *error,
                    Err(error) => crate::Error::StringError(error.to_string()),
                }),
            None => {
                let timestamp = pd.clone().get_timestamp().await?;
                self.observe_last_ts(timestamp.version());
                Ok(timestamp)
            }
        }
    }
}

#[cfg(test)]
mod store_oracle_retry_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use super::oracles::MockOracle;
    use super::StoreOracle;
    use crate::async_util::Cancellation;
    use crate::retry::RetryBackoffer;
    use crate::TimestampExt;

    /// client-go `getTimestampWithRetry`: an oracle error is backed off as
    /// `BoPDRPC` and the call retried within the Backoffer's budget.
    #[tokio::test]
    async fn get_timestamp_with_retry_backs_off_pd_rpc_until_the_oracle_answers() {
        let oracle = Arc::new(MockOracle::new());
        oracle.disable();
        let store = StoreOracle::default();
        store.set(oracle.clone());
        let pd = Arc::new(crate::mock::MockPdClient::default());

        let recovered = Arc::clone(&oracle);
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            recovered.enable();
        });
        let mut bo = RetryBackoffer::new(Cancellation::default(), 15_000);
        let timestamp = store.get_timestamp_with_retry(&pd, &mut bo).await.unwrap();
        assert!(timestamp.version() > 0);
        assert!(bo.times_by_type().get("pdRPC").copied().unwrap_or(0) >= 1, "{:?}", bo.times_by_type());

        // An oracle that never answers fails once the budget is spent.
        oracle.disable();
        let mut bo = RetryBackoffer::new(Cancellation::default(), 600);
        let error = store.get_timestamp_with_retry(&pd, &mut bo).await.unwrap_err();
        // client-go `BoPDRPC` gives up with its `ErrPDServerTimeout`.
        assert!(matches!(error, crate::Error::PdServerTimeout(_)), "{error:?}");
    }
}
