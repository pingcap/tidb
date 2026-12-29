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

//! Go `pkg/kv/txn.go`: `RunInNewTxn` and `SetTxnResourceGroup`.

use std::sync::atomic::{AtomicU32, Ordering::Relaxed};

use tidb_gocontext::Context;

use crate::kv_storage::{Storage, Transaction};
use crate::{is_txn_retryable_error, InnerTxnStartTsBox, GLOBAL_INNER_TXN_START_TS};

/// Go `MaxRetryCnt`: maximum retry times.
pub static MAX_RETRY_CNT: AtomicU32 = AtomicU32::new(100);

/// The attempts of one `RunInNewTxn` call: the first one's start timestamp is
/// registered until the call returns, so that the log of long internal
/// transactions can name it.
struct InnerTxnAttempts<'a> {
    registry: &'a InnerTxnStartTsBox,
    original_start_ts: Option<u64>,
}

impl<'a> InnerTxnAttempts<'a> {
    fn new(registry: &'a InnerTxnStartTsBox) -> Self {
        Self { registry, original_start_ts: None }
    }

    /// An attempt began at `start_ts`.
    fn began(&mut self, start_ts: u64) {
        if self.original_start_ts.is_none() {
            self.original_start_ts = Some(start_ts);
            self.registry.store_inner_txn_ts(start_ts);
        }
    }

    /// The attempt at `start_ts` failed with `error` and another one follows.
    fn retried(&self, start_ts: u64, error: &dyn std::fmt::Display) {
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

/// Go `RunInNewTxn`: runs `f` in a new transaction of `store`, should be used
/// by inner transactions only. The request source comes from `ctx`
/// ([`crate::with_internal_source_type`]).
///
/// # Errors
///
/// `f`'s or the store's.
pub fn run_in_new_txn(
    ctx: &Context,
    store: &dyn Storage,
    retryable: bool,
    mut f: impl FnMut(&Context, &mut dyn Transaction) -> Result<(), crate::Error>,
) -> Result<(), crate::Error> {
    let mut attempts = InnerTxnAttempts::new(&GLOBAL_INNER_TXN_START_TS);
    let mut result = Ok(());
    for i in 0..MAX_RETRY_CNT.load(Relaxed) {
        // Go `store.Begin()` knows no context, so no caller's span.
        let begun = {
            let _untraced = tidb_tracing::with_thread_span(None);
            store.begin()
        };
        let mut txn = begun.inspect_err(|error| {
            tidb_logutil::bg_logger().error(
                "RunInNewTxn",
                &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
            );
        })?;
        set_request_source_for_inner_txn(ctx, &mut *txn);
        let start_ts = txn.start_ts();
        attempts.began(start_ts);

        if let Err(error) = f(ctx, &mut *txn) {
            if let Err(rollback) = txn.rollback() {
                tidb_terror::log(Some(&*rollback));
            }
            if retryable && is_txn_retryable_error(Some(&*error)) {
                attempts.retried(start_ts, &*error);
                result = Err(error);
                continue;
            }
            return Err(error);
        }

        let mut injected = None;
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/kv/mockCommitErrorInNewTxn", |val| {
            match val.string().as_str() {
                "retry_once" if i == 0 => injected = Some(true),
                "no_retry" => injected = Some(false),
                _ => {}
            }
        });
        let committed = match injected {
            Some(false) => return Err("mock commit error".into()),
            Some(true) => Err(crate::kv_errors::ERR_TXN_RETRYABLE.clone().into()),
            None => txn.commit(ctx).map(drop),
        };
        match committed {
            Ok(()) => return Ok(()),
            Err(error) if retryable && is_txn_retryable_error(Some(&*error)) => {
                attempts.retried(start_ts, &*error);
                result = Err(error);
                crate::back_off(i);
            }
            Err(error) => return Err(error),
        }
    }
    result
}

/// Go `setRequestSourceForInnerTxn`.
fn set_request_source_for_inner_txn(ctx: &Context, txn: &mut dyn Transaction) {
    match crate::trace_context(ctx).and_then(tikv_client::util::request_source_value) {
        Some(source) if !source.source_type.is_empty() => {
            if !source.internal {
                tidb_logutil::bg_logger().warn("`RunInNewTxn` should be used by inner txn only", &[]);
            }
            txn.set_request_source(source);
        }
        _ => tidb_logutil::bg_logger().warn(
            "unexpected no source type context, if you see this warning, \
             the `RequestSourceTypeKey` is missing in the context",
            &[],
        ),
    }
}

/// Go `kv.SetTxnResourceGroup`.
pub fn set_txn_resource_group(transaction: &mut dyn Transaction, name: &str) {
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
}
