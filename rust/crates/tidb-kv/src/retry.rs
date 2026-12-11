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

/// Go `kv.BackOff` (`pkg/kv/txn.go`): sleeps a uniform draw from
/// `[0, min(retryBackOffCap, retryBackOffBase * 2^attempts))` milliseconds
/// and returns it.
pub fn back_off(attempts: u32) -> std::time::Duration {
    let sleep = back_off_duration(attempts);
    std::thread::sleep(sleep);
    sleep
}

/// The draw [`back_off`] sleeps, without sleeping.
#[must_use]
pub fn back_off_duration(attempts: u32) -> std::time::Duration {
    let upper = retry_backoff_upper_bound_ms(attempts);
    if upper == 0 {
        return std::time::Duration::ZERO;
    }
    std::time::Duration::from_millis(jitter_below(upper))
}

/// Go `rand.Intn(upper)` for [`back_off`]: a uniform draw from `[0, upper)`.
///
/// The clock is not a jitter source: this machine's advances in 1000 ns
/// steps, so its nanoseconds modulo 2, 4 or 8 are always zero and racing
/// sessions would sleep in lockstep. The generator is `xorshift64*`, seeded
/// per thread from the clock and the thread-local's own address (two threads
/// seeding in one tick still differ); a backoff needs decorrelation, not
/// cryptographic quality.
#[must_use]
pub fn jitter_below(upper: u64) -> u64 {
    use std::cell::Cell;
    thread_local! {
        static STATE: Cell<u64> = const { Cell::new(0) };
    }
    STATE.with(|state| {
        let mut x = state.get();
        if x == 0 {
            let nanos = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |since| since.as_nanos() as u64);
            x = nanos ^ (state as *const Cell<u64> as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15);
            if x == 0 {
                x = 0x9E37_79B9_7F4A_7C15;
            }
        }
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        state.set(x);
        (x.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 33) % upper
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `BackOff`'s `rand.Intn`: the first backoffs ([0,2), [0,4) ms) take
    /// every value. A clock-derived draw was always 0 there on this machine
    /// (its nanoseconds advance in 1000 ns steps), so racing retries slept
    /// in lockstep.
    #[test]
    fn back_off_draws_every_small_value() {
        for attempts in 1..=2 {
            let upper = retry_backoff_upper_bound_ms(attempts);
            let mut seen = vec![false; upper as usize];
            for _ in 0..4096 {
                let draw = back_off_duration(attempts).as_millis() as u64;
                assert!(draw < upper);
                seen[draw as usize] = true;
            }
            assert!(seen.iter().all(|hit| *hit), "attempts {attempts}: {seen:?}");
        }
    }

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
        assert_eq!(
            runtime.backoff_times,
            vec![("regionMiss".to_owned(), 2), ("tikvRPC".to_owned(), 1)]
        );
        let rpc_sleep_ms = bo.total_sleep_ms() - 6;
        assert_eq!(
            runtime.backoff_sleep_ns,
            vec![
                ("regionMiss".to_owned(), 6_000_000),
                ("tikvRPC".to_owned(), rpc_sleep_ms * 1_000_000)
            ]
        );
        assert_eq!(
            runtime.backoff_time,
            Duration::from_millis(bo.total_sleep_ms())
        );
    }
}
