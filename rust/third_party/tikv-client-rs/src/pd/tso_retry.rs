// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! pd-client `tso_retry.go` (d5c1ba0823cb): the retry policies of `GetTS`
//! and of the `GetTSAsync` future, whose `Wait` reissues a request that
//! failed on a leader change or a closed TSO stream.

use std::error::Error as StdError;
use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use crate::async_util::Cancellation;
use crate::proto::pdpb::Timestamp;
use crate::{Error, Result};

use super::errs;

/// Go `maxTSORetryTimes`: the attempts of `GetTS`, the first included.
pub(crate) const MAX_TSO_RETRY_TIMES: usize = 20;
/// Go `retryInterval`.
const RETRY_INTERVAL: Duration = Duration::from_millis(100);
/// Go `maxAsyncTSORetries`.
pub(crate) const MAX_ASYNC_TSO_RETRIES: usize = 15;
/// Go `sd.UpdateMemberBackOffBaseTime`.
const UPDATE_MEMBER_BACK_OFF_BASE_TIME: Duration = Duration::from_millis(20);
/// Go `sd.UpdateMemberMaxBackoffTime`.
const UPDATE_MEMBER_MAX_BACKOFF_TIME: Duration = Duration::from_millis(100);

/// Go `isTSOLeaderOrStreamError`: a leader change, or a closed TSO stream
/// (`ErrClientTSOStreamClosed.Equal`, through any stack).
pub(crate) fn is_tso_leader_or_stream_error(error: &Error) -> bool {
    let error: &(dyn StdError + 'static) = error;
    errs::is_leader_change(Some(error))
        || match error.downcast_ref::<Error>() {
            Some(Error::Pd(pd)) => pd.definition() == errs::ERR_CLIENT_TSO_STREAM_CLOSED,
            _ => false,
        }
}

/// Go `isRetryableGetTSError`.
pub(crate) fn is_retryable_get_ts_error(error: &Error) -> bool {
    let source: &(dyn StdError + 'static) = error;
    is_tso_leader_or_stream_error(error) || errs::is_callee_mismatch(Some(source))
}

/// What [`retry_tso`] ended with.
pub(crate) struct RetryOutcome {
    pub(crate) result: Result<Timestamp>,
    pub(crate) retry_count: usize,
    pub(crate) canceled: bool,
}

/// Go `retryTSO`: continues after the first failure. `next_delay` can stop
/// the loop before waiting; one that permits a final wait at the retry limit
/// sends no request after it.
pub(crate) async fn retry_tso<A, Fut>(
    ctx: &Cancellation,
    first_err: Error,
    max_retries: usize,
    mut next_delay: impl FnMut(usize, &Error) -> Option<Duration>,
    mut attempt: A,
) -> RetryOutcome
where
    A: FnMut(Error) -> Fut,
    Fut: Future<Output = Result<Timestamp>>,
{
    let mut retry_count = 0;
    let mut err = first_err;
    loop {
        let Some(interval) = next_delay(retry_count, &err) else {
            break;
        };
        tokio::select! {
            biased;
            _ = ctx.cancelled() => {
                return RetryOutcome { result: Err(Error::ContextCanceled), retry_count, canceled: true };
            }
            _ = tokio::time::sleep(interval) => {}
        }
        if retry_count == max_retries {
            break;
        }
        retry_count += 1;
        match attempt(err).await {
            Ok(timestamp) => {
                return RetryOutcome {
                    result: Ok(timestamp),
                    retry_count,
                    canceled: false,
                }
            }
            Err(next) => err = next,
        }
    }
    RetryOutcome {
        result: Err(err),
        retry_count,
        canceled: false,
    }
}

/// Go `getTSWithRetry`: `GetTS` makes up to `max_attempts` attempts, the
/// second at once and each later one `retryInterval` after the previous,
/// and also waits after the final failed one.
pub(crate) async fn get_ts_with_retry<A, Fut>(
    ctx: &Cancellation,
    max_attempts: usize,
    mut attempt: A,
) -> Result<Timestamp>
where
    A: FnMut() -> Fut,
    Fut: Future<Output = Result<Timestamp>>,
{
    let mut retry_count = 0;
    let mut result = Ok(Timestamp::default());
    if max_attempts > 0 {
        let first_err = match attempt().await {
            Ok(timestamp) => return Ok(timestamp),
            Err(error) => error,
        };
        let outcome = retry_tso(
            ctx,
            first_err,
            max_attempts - 1,
            |round, error| {
                if !is_retryable_get_ts_error(error) {
                    return None;
                }
                log::debug!("retry-count" = round, error:% = error; "[pd] get tso failed, retrying");
                Some(if round == 0 { Duration::ZERO } else { RETRY_INTERVAL })
            },
            |_| attempt(),
        )
        .await;
        if outcome.canceled || outcome.result.is_ok() {
            return outcome.result;
        }
        retry_count = outcome.retry_count;
        result = outcome.result;
    }
    super::metrics::global_metrics()
        .tso_retry_count
        .observe(retry_count as f64);
    result
}

/// One [`retry_async_tso`] round's dispatch: Go `redispatchTSORequest`'s
/// `(physical, logical, tryAgain, err)`.
pub(crate) struct Redispatched {
    pub(crate) result: Option<Result<Timestamp>>,
    pub(crate) try_again: bool,
}

/// Go `retryAsyncTSO`: retries after the first failed completion of a
/// `GetTSAsync` request. A TSO client that is unavailable or replaced uses a
/// round and keeps the previous completion error.
pub(crate) async fn retry_async_tso<R, Fut>(
    ctx: &Cancellation,
    first_err: Error,
    mut redispatch: R,
) -> Result<Timestamp>
where
    R: FnMut(&(dyn Fn() + Send + Sync)) -> Fut,
    Fut: Future<Output = Redispatched>,
{
    if ctx.is_cancelled() {
        return Err(Error::ContextCanceled);
    }
    let redispatches = AtomicUsize::new(0);
    let last_dispatch_err = Mutex::new(first_err.to_string());
    let on_dispatch = || {
        let count = redispatches.fetch_add(1, Ordering::AcqRel) + 1;
        let last = last_dispatch_err.lock().unwrap_or_else(|e| e.into_inner());
        log::debug!("retry-count" = count, error:% = last.as_str(); "[pd] retry async tso request");
    };
    let mut delay = UPDATE_MEMBER_BACK_OFF_BASE_TIME;
    let outcome = retry_tso(
        ctx,
        first_err,
        MAX_ASYNC_TSO_RETRIES,
        |round, error| {
            if round == MAX_ASYNC_TSO_RETRIES || !is_tso_leader_or_stream_error(error) {
                return None;
            }
            let interval = delay;
            delay = (delay * 2).min(UPDATE_MEMBER_MAX_BACKOFF_TIME);
            Some(interval)
        },
        |previous_err| {
            let dispatched = (!ctx.is_cancelled()).then(|| redispatch(&on_dispatch));
            let last_dispatch_err = &last_dispatch_err;
            async move {
                let Some(dispatched) = dispatched else {
                    return Err(Error::ContextCanceled);
                };
                let Redispatched { result, try_again } = dispatched.await;
                if let Some(Ok(timestamp)) = &result {
                    if !try_again {
                        return Ok(timestamp.clone());
                    }
                }
                if ctx.is_cancelled() {
                    return Err(Error::ContextCanceled);
                }
                let wait_err = match result {
                    Some(Err(error)) => {
                        // Keep the last actual error for logging, even when
                        // it cannot drive a retry.
                        *last_dispatch_err.lock().unwrap_or_else(|e| e.into_inner()) =
                            error.to_string();
                        Some(error)
                    }
                    _ => None,
                };
                Err(if try_again {
                    previous_err
                } else {
                    wait_err.unwrap_or(previous_err)
                })
            }
        },
    )
    .await;
    let redispatches = redispatches.load(Ordering::Acquire);
    if redispatches > 0 {
        super::metrics::global_metrics()
            .tso_retry_count
            .observe(redispatches as f64);
    }
    outcome.result
}

#[cfg(test)]
#[path = "tso_retry_tests.rs"]
mod tests;
