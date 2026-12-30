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

//! Direct source-shaped checks for the deterministic part of `pkg/kv/txn.go`.
//!
//! `BackOff` itself owns randomness and sleeping in the Go process. This ring
//! therefore claims only its exact capped exponential upper bound; retry
//! orchestration remains a session/storage responsibility.

use tidb_kv::{
    retry_backoff_upper_bound_ms, 
    RETRY_BACKOFF_CAP_MS,
};

#[test]
fn test_backoff_bound_is_capped_without_shift_overflow() {
    assert_eq!(retry_backoff_upper_bound_ms(6), 64);
    assert_eq!(retry_backoff_upper_bound_ms(7), RETRY_BACKOFF_CAP_MS);
    assert_eq!(retry_backoff_upper_bound_ms(u32::MAX), RETRY_BACKOFF_CAP_MS);
}

