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

//! TiDB time-zone utilities and context-aware sleep.

// Every test binary runs on jemalloc, as the server binary does.
use tidb_gocontext::GoContext as _;
#[cfg(test)]
use tidb_jemalloc as _;

pub mod timeutil_errors;
mod time_zone;

pub use tidb_datatype::SessionTimeZone;
pub use time_zone::{
    construct_time_zone, get_system_tz, infer_system_tz, load_location, parse_time_zone,
    set_system_tz, system_location, within_day_time_period, zone_name,
    TimeZoneError,
};

use std::sync::LazyLock;
use std::time::Duration;
use tidb_terror::TerrorError;
use tidb_errno::errcode;

/// Go `timeutil.Sleep`: blocks until `duration` elapses or `ctx` is done,
/// whichever comes first; `ctx.Err()` when the context ended first.
pub fn sleep(ctx: &tidb_gocontext::Context, duration: Duration) -> Result<(), tidb_gocontext::CtxError> {
    if ctx.sleep(duration) {
        return Err(ctx.err().unwrap_or(tidb_gocontext::CtxError::Canceled));
    }
    Ok(())
}

/// `ErrUnknownTimeZone` (Go `errors.go`): unknown time zone.
pub static ERR_UNKNOWN_TIME_ZONE: LazyLock<TerrorError> =
    LazyLock::new(|| tidb_dbterror::CLASS_VARIABLE.new_std(errcode::ErrUnknownTimeZone));

#[cfg(test)]
mod tests {
    use super::*;

    /// Source: `pkg/util/timeutil/time_test.go::TestSleep`.
    #[test]
    fn test_sleep() {
        let context_timeout = Duration::from_millis(10);
        let sleep_time = Duration::from_secs(10);
        let now = std::time::Instant::now();
        let (ctx, _cancel) =
            tidb_gocontext::Context::with_timeout(&tidb_gocontext::Context::background(), context_timeout);

        let err = sleep(&ctx, sleep_time);

        let since = now.elapsed();
        assert!(since > context_timeout);
        assert!(since < sleep_time);
        assert_eq!(err, Err(tidb_gocontext::CtxError::DeadlineExceeded));
    }
}
