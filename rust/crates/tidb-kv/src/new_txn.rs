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

//! Complete `RunInNewTxn` control flow from `pkg/kv/txn.go`.

use std::error::Error;

use crate::{
    is_txn_retryable_error, InnerTxnStartTsBox, OptionKey,
    RequestSource, GLOBAL_INNER_TXN_START_TS,
};

/// Source maximum number of attempts.
pub const MAX_RETRY_COUNT: u32 = 100;

/// Dynamically typed transaction option values used by `RunInNewTxn`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TxnOptionValue {
    /// Boolean option.
    Bool(bool),
    /// String option.
    String(String),
}

/// A transaction whose write RPCs can be assigned to a resource group.
pub trait TxnResourceGroup {
    /// Sets the resource group inherited by this transaction's write RPCs.
    fn set_resource_group_name(&mut self, name: &str);

    /// Go `txn.SetOption(kv.RPCInterceptor, ...)`: `interceptor` wraps every
    /// request the transaction sends. A transaction sending no KV request
    /// of its own keeps none.
    fn add_rpc_interceptor(&mut self, interceptor: tikv_client::RpcInterceptorHandle) {
        let _ = interceptor;
    }
}

/// Transaction operations needed by `RunInNewTxn`.
pub trait NewTxnTransaction: TxnResourceGroup {
    /// Error identity shared with its storage.
    type Error: NewTxnError;

    /// Returns this attempt's start timestamp.
    fn start_ts(&self) -> u64;
    /// Sets one package option.
    fn set_option(&mut self, option: OptionKey, value: TxnOptionValue);
    /// Rolls back an unsuccessful callback.
    fn rollback(&mut self) -> Result<(), Self::Error>;
    /// Commits a successful callback.
    fn commit(&mut self) -> Result<(), Self::Error>;
}

/// Storage operation needed to begin each attempt.
pub trait NewTxnStorage {
    /// Transaction type.
    type Transaction: NewTxnTransaction<Error = Self::Error>;
    /// Shared error identity.
    type Error: NewTxnError;

    /// Begins a fresh transaction.
    fn begin(&mut self) -> Result<Self::Transaction, Self::Error>;
    /// The keyspace ID of the store the transactions read (`u32::MAX` for
    /// an API-V1 store): the keyspace whose min-start-ts report holds GC
    /// back for them.
    fn keyspace_id(&self) -> u32;
}

/// Retry classification required by the package loop.
pub trait NewTxnError: Error {
    /// Whether this error has a source retryable transaction identity.
    fn is_retryable(&self) -> bool;
    /// Go `kv.ErrTxnRetryable` as this error.
    fn txn_retryable() -> Self;
    /// Go `errors.New(message)` as this error.
    fn new_error(message: &str) -> Self;
}

impl NewTxnError for tidb_terror::TerrorError {
    fn is_retryable(&self) -> bool {
        is_txn_retryable_error(Some(self))
    }

    fn txn_retryable() -> Self {
        crate::kv_errors::ERR_TXN_RETRYABLE.clone()
    }

    fn new_error(message: &str) -> Self {
        tidb_terror::TerrorError::compatible(tidb_terror::TerrorCode::new(isize::from(tidb_errno::errcode::ErrUnknown as i16)), message)
    }
}

impl NewTxnError for tidb_terror::MysqlError {
    fn is_retryable(&self) -> bool {
        use crate::kv_errors::{ERR_TXN_RETRYABLE, ERR_WRITE_CONFLICT, ERR_WRITE_CONFLICT_IN_TI_DB};
        self.equal(&ERR_TXN_RETRYABLE) || self.equal(&ERR_WRITE_CONFLICT) || self.equal(&ERR_WRITE_CONFLICT_IN_TI_DB)
    }

    fn txn_retryable() -> Self {
        Self::from_terror(&crate::kv_errors::ERR_TXN_RETRYABLE)
    }

    fn new_error(message: &str) -> Self {
        Self::unknown(message)
    }
}

/// Typed context fields consumed by `setRequestSourceForInnerTxn`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RunInNewTxnContext {
    /// Optional request origin.
    pub request_source: Option<RequestSource>,
}

/// The attempts of one `RunInNewTxn` call: the first one's start timestamp is
/// registered until the call returns, so that the log of long internal
/// transactions can name it.
pub struct InnerTxnAttempts<'a> {
    registry: &'a InnerTxnStartTsBox,
    original_start_ts: Option<u64>,
}

impl<'a> InnerTxnAttempts<'a> {
    /// Keep this call's first timestamp in its store's registry.
    pub fn new(registry: &'a InnerTxnStartTsBox) -> Self {
        Self { registry, original_start_ts: None }
    }

    /// An attempt began at `start_ts`.
    pub fn began(&mut self, start_ts: u64) {
        if self.original_start_ts.is_none() {
            self.original_start_ts = Some(start_ts);
            self.registry.store_inner_txn_ts(start_ts);
        }
    }

    /// The attempt at `start_ts` failed with `error` and another one follows.
    pub fn retried(&self, start_ts: u64, error: &dyn std::fmt::Display) {
        use tidb_log::{Field, Value};
        tidb_logutil::bg_logger().warn(
            "RunInNewTxn",
            &[
                Field::new("retry txn", Value::U64(start_ts)),
                Field::new("original txn", Value::U64(self.original_start_ts.unwrap_or_default())),
                Field::new("error", Value::Str(error.to_string())),
            ],
        );
    }
}

impl Drop for InnerTxnAttempts<'_> {
    fn drop(&mut self) {
        if let Some(start_ts) = self.original_start_ts {
            self.registry.delete_inner_txn_ts(start_ts);
        }
    }
}

/// Runs a callback in a fresh internal transaction with source retry behavior.
pub fn run_in_new_txn<S, F>(
    context: &RunInNewTxnContext,
    storage: &mut S,
    retryable: bool,
    callback: F,
) -> Result<(), S::Error>
where
    S: NewTxnStorage,
    F: FnMut(&mut S::Transaction) -> Result<(), S::Error>,
{
    run_in_new_txn_with(
        context,
        storage,
        retryable,
        MAX_RETRY_COUNT,
        &GLOBAL_INNER_TXN_START_TS.of(storage.keyspace_id()),
        callback,
        |attempt| {
            crate::back_off(attempt);
        },
    )
}

/// Injectable form used by source tests and deterministic owners.
pub fn run_in_new_txn_with<S, F, B>(
    context: &RunInNewTxnContext,
    storage: &mut S,
    retryable: bool,
    max_retry_count: u32,
    registry: &InnerTxnStartTsBox,
    mut callback: F,
    mut backoff: B,
) -> Result<(), S::Error>
where
    S: NewTxnStorage,
    F: FnMut(&mut S::Transaction) -> Result<(), S::Error>,
    B: FnMut(u32),
{
    let mut attempts = InnerTxnAttempts::new(registry);
    let mut last_error = None;

    for attempt in 0..max_retry_count {
        let mut transaction = storage.begin().inspect_err(|error| {
            tidb_logutil::bg_logger().error(
                "RunInNewTxn",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            );
        })?;
        set_request_source(context, &mut transaction);
        let start_ts = transaction.start_ts();
        attempts.began(start_ts);

        if let Err(error) = callback(&mut transaction) {
            let _ = transaction.rollback();
            if retryable && error.is_retryable() {
                attempts.retried(start_ts, &error);
                last_error = Some(error);
                continue;
            }
            return Err(error);
        }

        let mut injected = None;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn", |val| {
            match val.string().as_str() {
                "retry_once" if attempt == 0 => injected = Some(Err(S::Error::txn_retryable())),
                "no_retry" => injected = Some(Ok(S::Error::new_error("mock commit error"))),
                _ => {}
            }
        });
        let committed = match injected {
            Some(Ok(error)) => return Err(error),
            Some(Err(error)) => Err(error),
            None => transaction.commit(),
        };
        match committed {
            Ok(()) => return Ok(()),
            Err(error) if retryable && error.is_retryable() => {
                attempts.retried(start_ts, &error);
                last_error = Some(error);
                backoff(attempt);
            }
            Err(error) => return Err(error),
        }
    }

    match last_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

const NO_SOURCE_TYPE_WARNING: &str = "unexpected no source type context, if you see this warning, \
     the `RequestSourceTypeKey` is missing in the context";

fn set_request_source<T: NewTxnTransaction>(context: &RunInNewTxnContext, transaction: &mut T) {
    let Some(source) = context.request_source.as_ref() else {
        tidb_logutil::bg_logger().warn(NO_SOURCE_TYPE_WARNING, &[]);
        return;
    };
    if source.source_type.is_empty() {
        tidb_logutil::bg_logger().warn(NO_SOURCE_TYPE_WARNING, &[]);
        return;
    }
    if !source.internal {
        tidb_logutil::bg_logger().warn("`RunInNewTxn` should be used by inner txn only", &[]);
    }
    transaction.set_option(
        OptionKey::RequestSourceInternal,
        TxnOptionValue::Bool(source.internal),
    );
    transaction.set_option(
        OptionKey::RequestSourceType,
        TxnOptionValue::String(source.source_type.to_string()),
    );
    if !source.explicit_source_type.is_empty() {
        transaction.set_option(
            OptionKey::ExplicitRequestSourceType,
            TxnOptionValue::String(source.explicit_source_type.clone()),
        );
    }
}

/// Go `kv.SetTxnResourceGroup`.
pub fn set_txn_resource_group<T: TxnResourceGroup>(transaction: &mut T, name: &str) {
    transaction.set_resource_group_name(name);
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/kv/TxnResourceGroupChecker", |value| {
        transaction.add_rpc_interceptor(std::sync::Arc::new(ResourceGroupChecker(value.string())));
    });
}

/// Go `TxnResourceGroupChecker`'s `test-validate-rg-name` interceptor: a
/// prewrite, commit or pessimistic lock request carrying another resource
/// group panics.
struct ResourceGroupChecker(String);

impl tikv_client::RpcInterceptor for ResourceGroupChecker {
    fn name(&self) -> &str {
        "test-validate-rg-name"
    }

    fn wrap<'a>(
        &'a self,
        target: &'a str,
        request: &'a dyn tikv_client::tikv::Request,
        next: tikv_client::RpcNext<'a>,
    ) -> futures::future::BoxFuture<'a, tikv_client::RpcDispatchResult> {
        use tikv_client::proto::kvrpcpb;
        let _ = target;
        let any = request.as_any();
        let context = any
            .downcast_ref::<kvrpcpb::PrewriteRequest>()
            .map(|r| r.context.as_ref())
            .or_else(|| any.downcast_ref::<kvrpcpb::CommitRequest>().map(|r| r.context.as_ref()))
            .or_else(|| any.downcast_ref::<kvrpcpb::PessimisticLockRequest>().map(|r| r.context.as_ref()));
        if let Some(context) = context {
            let actual = context
                .and_then(|context| context.resource_control_context.as_ref())
                .map_or("", |control| control.resource_group_name.as_str());
            assert!(
                actual == self.0,
                "resource group name not match, expected: {}, actual: {}",
                self.0,
                actual
            );
        }
        next()
    }
}


#[cfg(test)]
mod tests {
    use super::*;
    use crate::retry_backoff_upper_bound_ms;
    use std::time::Duration;

    /// Go `mustBackOff` (`txn_test.go:35`): the sampled delay never exceeds
    /// the attempt's exponential bound, capped at 100ms.
    #[test]
    fn go_test_back_off() {
        assert!(crate::back_off_duration(1) <= Duration::from_millis(2));
        assert!(crate::back_off_duration(2) <= Duration::from_millis(4));
        assert!(crate::back_off_duration(3) <= Duration::from_millis(8));
        assert!(crate::back_off_duration(100_000) <= Duration::from_millis(100));
        // The bounds themselves follow the source sequence.
        assert_eq!(retry_backoff_upper_bound_ms(1), 2);
        assert_eq!(retry_backoff_upper_bound_ms(2), 4);
        assert_eq!(retry_backoff_upper_bound_ms(3), 8);
        assert_eq!(retry_backoff_upper_bound_ms(100_000), 100);
    }

    /// The mock error of Go's `interface_mock_test.go`: one flavor that the
    /// retry loop classifies as retryable, one that it must not.
    #[derive(Debug, Eq, PartialEq)]
    enum MockTxnError {
        Retryable,
        Fatal(&'static str),
    }

    impl std::fmt::Display for MockTxnError {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            match self {
                Self::Retryable => write!(f, "retryable"),
                Self::Fatal(text) => write!(f, "{text}"),
            }
        }
    }

    impl Error for MockTxnError {}

    impl NewTxnError for MockTxnError {
        fn is_retryable(&self) -> bool {
            matches!(self, Self::Retryable)
        }

        fn txn_retryable() -> Self {
            Self::Retryable
        }

        fn new_error(_message: &str) -> Self {
            Self::Fatal("mock commit error")
        }
    }

    /// Go `mockStorage`/`mockTxn`: a storage whose every COMMIT fails
    /// retryably, so a successful callback still exhausts the retry budget.
    #[derive(Default)]
    struct MustFailCommitStorage {
        attempts: std::cell::Cell<u32>,
    }

    struct MustFailTxn;

    impl TxnResourceGroup for MustFailTxn {
        fn set_resource_group_name(&mut self, _name: &str) {}
    }

    impl NewTxnTransaction for MustFailTxn {
        type Error = MockTxnError;
        fn start_ts(&self) -> u64 {
            1
        }
        fn set_option(&mut self, _option: OptionKey, _value: TxnOptionValue) {}
        fn rollback(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn commit(&mut self) -> Result<(), Self::Error> {
            Err(MockTxnError::Retryable)
        }
    }

    impl NewTxnStorage for MustFailCommitStorage {
        type Transaction = MustFailTxn;
        type Error = MockTxnError;
        fn begin(&mut self) -> Result<Self::Transaction, Self::Error> {
            self.attempts.set(self.attempts.get() + 1);
            Ok(MustFailTxn)
        }
        fn keyspace_id(&self) -> u32 {
            u32::MAX
        }
    }

    /// A storage whose callback errors are surfaced verbatim.
    #[derive(Default)]
    struct CallbackErrorStorage;

    impl NewTxnStorage for CallbackErrorStorage {
        type Transaction = MustFailTxn;
        type Error = MockTxnError;
        fn begin(&mut self) -> Result<Self::Transaction, Self::Error> {
            Ok(MustFailTxn)
        }
        fn keyspace_id(&self) -> u32 {
            u32::MAX
        }
    }

    /// Go `TestRetryExceedCountError` (`txn_test.go:39`): exhausting the
    /// retry budget surfaces an error whatever the callback returned.
    #[test]
    fn go_test_retry_exceed_count_error() {
        let context = RunInNewTxnContext::default();
        let mut no_sleep = |_: u32| {};

        // Every commit fails retryably: the loop runs out and reports.
        let mut storage = MustFailCommitStorage::default();
        let error = run_in_new_txn_with(
            &context,
            &mut storage,
            true,
            5,
            &GLOBAL_INNER_TXN_START_TS.of(u32::MAX),
            |_txn: &mut MustFailTxn| Ok(()),
            &mut no_sleep,
        );
        assert!(error.is_err(), "exhausted retries must report");
        assert_eq!(storage.attempts.get(), 5);

        // A retryable callback error is retried until the budget runs out.
        let mut storage = CallbackErrorStorage;
        let error = run_in_new_txn_with(
            &context,
            &mut storage,
            true,
            5,
            &GLOBAL_INNER_TXN_START_TS.of(u32::MAX),
            |_txn: &mut MustFailTxn| Err::<(), MockTxnError>(MockTxnError::Retryable),
            &mut no_sleep,
        );
        assert!(error.is_err());

        // "do not retry": a non-retryable callback error returns AT ONCE.
        let attempts = std::cell::Cell::new(0u32);
        let mut storage = CallbackErrorStorage;
        let error = run_in_new_txn_with(
            &context,
            &mut storage,
            true,
            5,
            &GLOBAL_INNER_TXN_START_TS.of(u32::MAX),
            |txn: &mut MustFailTxn| {
                attempts.set(attempts.get() + 1);
                txn.rollback().ok();
                Err::<(), MockTxnError>(MockTxnError::Fatal("do not retry"))
            },
            &mut no_sleep,
        );
        assert!(error.is_err());
        assert_eq!(attempts.get(), 1);
    }

    /// A storage of keyspace 7 whose transactions start at `start_ts`.
    struct KeyspaceStorage {
        start_ts: u64,
    }

    struct KeyspaceTxn(u64);

    impl TxnResourceGroup for KeyspaceTxn {
        fn set_resource_group_name(&mut self, _name: &str) {}
    }

    impl NewTxnTransaction for KeyspaceTxn {
        type Error = MockTxnError;
        fn start_ts(&self) -> u64 {
            self.0
        }
        fn set_option(&mut self, _option: OptionKey, _value: TxnOptionValue) {}
        fn rollback(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
        fn commit(&mut self) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    impl NewTxnStorage for KeyspaceStorage {
        type Transaction = KeyspaceTxn;
        type Error = MockTxnError;
        fn begin(&mut self) -> Result<Self::Transaction, Self::Error> {
            Ok(KeyspaceTxn(self.start_ts))
        }
        fn keyspace_id(&self) -> u32 {
            7
        }
    }

    /// Design §6.5: an inner transaction is tracked under the keyspace of
    /// the store it reads, whose min-start-ts report alone reads it.
    #[test]
    fn an_inner_transaction_is_tracked_in_its_store_keyspace() {
        let start_ts = 0x7e57_0000_0001;
        let mut storage = KeyspaceStorage { start_ts };
        run_in_new_txn(&RunInNewTxnContext::default(), &mut storage, false, |_txn: &mut KeyspaceTxn| {
            assert!(GLOBAL_INNER_TXN_START_TS.of(7).contains(start_ts));
            assert!(!GLOBAL_INNER_TXN_START_TS.of(8).contains(start_ts));
            assert!(!GLOBAL_INNER_TXN_START_TS.shared().contains(start_ts));
            Ok(())
        })
        .unwrap();
        assert!(!GLOBAL_INNER_TXN_START_TS.of(7).contains(start_ts));
    }
}
