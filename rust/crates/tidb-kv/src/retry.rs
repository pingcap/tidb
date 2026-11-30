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

//! TiDB transaction retry arithmetic: `pkg/kv/txn.go`'s retry counts and
//! its small jitter bound. Storage retries use client-go's `Backoffer`
//! (`tikv_client::tikv::Backoffer`) directly, as Go does.

#[cfg(test)]
use std::time::Duration;

/// Initial exponential-backoff bound, in the effective sleep unit used by
/// `pkg/kv/txn.go` (`time.Millisecond`).
pub const RETRY_BACKOFF_BASE_MS: u64 = 1;

/// Maximum exponential-backoff bound, in milliseconds.
pub const RETRY_BACKOFF_CAP_MS: u64 = 100;

/// Returns whether a retryable failure should start another attempt.
///
/// `RunInNewTxn` iterates `i` over `0..MaxRetryCnt`.  A retryable failure at
/// an earlier index continues the loop; a failure at the final index leaves
/// that error as the return value after the range is exhausted.  This helper
/// captures that deterministic count/error boundary without pretending to be
/// the storage-facing transaction loop (which still owns begin, rollback,
/// commit, logging, and jittered sleep).
#[must_use]
pub const fn should_retry_after_failure(
    attempt: u32,
    max_retry_count: u32,
    retryable_error: bool,
) -> bool {
    retryable_error && attempt.saturating_add(1) < max_retry_count
}

/// Returns the exclusive upper bound passed to Go's `rand.Intn` by `BackOff`.
///
/// The source computes `min(cap, base * 2^attempts)`, then samples a jitter
/// in `[0, upper)`. Saturating the shift preserves the same capped result for
/// arbitrarily large `uint` attempts without reproducing floating-point
/// overflow or introducing a sleep/randomness dependency.
#[must_use]
pub fn retry_backoff_upper_bound_ms(attempts: u32) -> u64 {
    RETRY_BACKOFF_BASE_MS
        .checked_shl(attempts)
        .unwrap_or(u64::MAX)
        .min(RETRY_BACKOFF_CAP_MS)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `collectKVClientRuntimeStats` / the batch coprocessor's
    /// `handleCollectExecutionInfo`: a response's `CopRuntimeStats` carries
    /// its backoffer's `GetTotalSleep`, `GetBackoffTimes` and
    /// `GetBackoffSleepMS`.
    #[test]
    fn a_response_carries_its_backoffers_sleep_by_kind() {
        let mut bo = tikv_client::tikv::Backoffer::new(Default::default(), 20_000);
        for config in [
            tikv_client::retry::BO_REGION_MISS,
            tikv_client::retry::BO_REGION_MISS,
            tikv_client::retry::BO_TIKV_RPC,
        ] {
            let wait = bo.prepare_backoff(config, None, "test").unwrap();
            bo.finish_backoff(wait, true).unwrap();
        }
        let mut runtime = crate::ResponseRuntimeStats::default();
        runtime.collect_backoff(&bo);
        assert_eq!(runtime.backoff_times, vec![("regionMiss".to_owned(), 2), ("tikvRPC".to_owned(), 1)]);
        let rpc_sleep_ms = bo.total_sleep_ms() - 6;
        assert_eq!(
            runtime.backoff_sleep_ns,
            vec![("regionMiss".to_owned(), 6_000_000), ("tikvRPC".to_owned(), rpc_sleep_ms * 1_000_000)]
        );
        assert_eq!(runtime.backoff_time, Duration::from_millis(bo.total_sleep_ms()));
    }
}
