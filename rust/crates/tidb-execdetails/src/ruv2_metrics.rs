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

//! Go `pkg/util/execdetails` `ruv2_metrics.go` (master 727915525b9): the
//! statement-level `RUV2Metrics`, which statement RU v2 keeps only as the
//! bypass flag and the TiKV coprocessor response bytes.
//!
//! Runtime mappings:
//! - `kvrpcpb.RUV2` and client-go `util.RUDetails` use the workspace's
//!   generated kvproto and canonical `tikv-client` implementations.
//! - Go reads the metrics from `context.Context` (`RUV2MetricsFromContext`);
//!   Rust statements carry them on the statement context.
//! - Go nil receivers and arguments become `Option`s; Go's lazily CAS-allocated
//!   `atomic.Pointer[ruv2MetricsExtra]` becomes a [`OnceLock`].

use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::OnceLock;

pub use tikv_client::proto::kvrpcpb::Ruv2;
pub use tikv_client::RuDetails;

/// Go `UpdateRUV2MetricsFromRUV2`: adds raw RUv2 counters into the
/// statement-level metrics snapshot.
pub fn update_ruv_2_metrics_from_ruv_2(m: Option<&RUV2Metrics>, ru: Option<&Ruv2>) {
    let (Some(m), Some(ru)) = (m, ru) else {
        return;
    };
    if m.bypass() {
        return;
    }
    m.apply_raw_counters(ru);
}

/// Go `SyncRUV2MetricsFromRUDetails`: drains the raw RUv2 counters
/// accumulated in `RUDetails` since the last drain and adds them into the
/// statement-level metrics. Safe to call multiple times; each call transfers
/// only the delta.
pub fn sync_ruv_2_metrics_from_ru_details(
    metrics: Option<&RUV2Metrics>,
    ru_details: Option<&RuDetails>,
) {
    let (Some(metrics), Some(ru_details)) = (metrics, ru_details) else {
        return;
    };
    if metrics.bypass() {
        return;
    }
    update_ruv_2_metrics_from_ruv_2(Some(metrics), ru_details.drain_ru_v2().as_ref());
}

/// Go `RUV2Metrics`: stores statement-level RUv2 metrics.
#[derive(Debug, Default)]
pub struct RUV2Metrics {
    bypass: AtomicBool,

    /// Go `extra atomic.Pointer[ruv2MetricsExtra]`.
    extra: OnceLock<Ruv2MetricsExtra>,
}

/// Go `ruv2MetricsExtra`.
#[derive(Debug, Default)]
struct Ruv2MetricsExtra {
    tikv_coprocessor_response_bytes: AtomicI64,
}

/// Go `int64(v)` over a `uint64` protobuf counter: two's-complement wrap.
#[expect(clippy::cast_possible_wrap, reason = "Go int64(uint64) conversion")]
fn go_i64(v: u64) -> i64 {
    v as i64
}

impl RUV2Metrics {
    /// Go `NewRUV2Metrics`: creates a new RUv2 metrics container.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `applyRawCounters`: writes `ru` into the metrics. The caller checks
    /// [`Self::bypass`].
    fn apply_raw_counters(&self, ru: &Ruv2) {
        let v = ru.coprocessor_response_bytes;
        if v != 0 {
            self.ensure_extra()
                .tikv_coprocessor_response_bytes
                .fetch_add(go_i64(v), Ordering::Relaxed);
        }
    }

    /// Go `loadExtra`.
    fn load_extra(&self) -> Option<&Ruv2MetricsExtra> {
        self.extra.get()
    }

    /// Go `ensureExtra`.
    fn ensure_extra(&self) -> &Ruv2MetricsExtra {
        self.extra.get_or_init(Ruv2MetricsExtra::default)
    }

    /// Go `SetBypass`: marks whether statement-level RU accounting should be
    /// skipped.
    pub fn set_bypass(&self, enabled: bool) {
        self.bypass.store(enabled, Ordering::Relaxed);
    }

    /// Go `Bypass`: whether statement-level RU accounting should be skipped.
    #[must_use]
    pub fn bypass(&self) -> bool {
        self.bypass.load(Ordering::Relaxed)
    }

    /// Go `AddTiKVCoprocessorResponseBytes`: records TiKV coprocessor
    /// response bytes.
    pub fn add_tikv_coprocessor_response_bytes(&self, delta: i64) {
        if self.bypass() {
            return;
        }
        self.ensure_extra()
            .tikv_coprocessor_response_bytes
            .fetch_add(delta, Ordering::Relaxed);
    }

    /// Go `TiKVCoprocessorResponseBytes`: the TiKV coprocessor response bytes.
    #[must_use]
    pub fn tikv_coprocessor_response_bytes(&self) -> i64 {
        self.load_extra().map_or(0, |extra| {
            extra
                .tikv_coprocessor_response_bytes
                .load(Ordering::Relaxed)
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coprocessor_response_bytes_follow_the_bypass_flag() {
        let metrics = RUV2Metrics::new();
        assert_eq!(metrics.tikv_coprocessor_response_bytes(), 0);
        metrics.add_tikv_coprocessor_response_bytes(7);
        update_ruv_2_metrics_from_ruv_2(
            Some(&metrics),
            Some(&Ruv2 {
                coprocessor_response_bytes: 5,
                ..Ruv2::default()
            }),
        );
        assert_eq!(metrics.tikv_coprocessor_response_bytes(), 12);
        metrics.set_bypass(true);
        metrics.add_tikv_coprocessor_response_bytes(100);
        update_ruv_2_metrics_from_ruv_2(
            Some(&metrics),
            Some(&Ruv2 {
                coprocessor_response_bytes: 100,
                ..Ruv2::default()
            }),
        );
        assert_eq!(metrics.tikv_coprocessor_response_bytes(), 12);
    }
}
