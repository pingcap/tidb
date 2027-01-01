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

//! Go `pkg/statistics/handle/util/lease_getter.go`.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// Go `LeaseOffset`: the time offset, in leases, for the stats cache to load
/// statistics from the store.
pub const LEASE_OFFSET: u32 = 5;

/// Go `LeaseHolder`: the stats lease, which tests can change. Zero stands for
/// Go's disabled (negative) lease too.
pub struct LeaseHolder {
    nanos: AtomicU64,
}

impl LeaseHolder {
    /// Go `NewLeaseHolder`.
    #[must_use]
    pub fn new(lease: Duration) -> Self {
        let holder = Self { nanos: AtomicU64::new(0) };
        holder.set_lease_for_test(lease);
        holder
    }

    /// Go `Lease`.
    #[must_use]
    pub fn lease(&self) -> Duration {
        Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
    }

    /// Go `SetLeaseForTest`.
    pub fn set_lease_for_test(&self, lease: Duration) {
        self.nanos.store(u64::try_from(lease.as_nanos()).unwrap_or(u64::MAX), Ordering::SeqCst);
    }
}
