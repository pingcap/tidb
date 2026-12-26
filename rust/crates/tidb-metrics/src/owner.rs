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

//! Go `pkg/metrics/owner.go`: the etcd session and owner election families.
//!
//! Every definition mirrors its Go `pkg/metrics` declaration one for one
//! (name, help, labels). `init_dashboard_series` materializes the series
//! Go's subsystem startup writes, so the dashboards under
//! `pkg/metrics/grafana` resolve the same family set against the Rust node
//! as against Go master.
//!
//! Copyright note: metric names, help strings, and label schemas are
//! transcribed from the Apache-2.0-licensed pingcap/tidb source tree.

use prometheus::{CounterVec, HistogramOpts, HistogramVec, Opts};
use std::sync::LazyLock;

/// Go `NewSessionHistogram` (`pkg/metrics`): 0.5ms ~ 1048s buckets.
pub static NEW_SESSION_DURATION: LazyLock<HistogramVec> = LazyLock::new(|| {
    crate::register(HistogramVec::new(
        HistogramOpts::new(
            "tidb_owner_new_session_duration_seconds",
            "Bucketed histogram of processing time (s) of new session.",
        )
        .buckets(prometheus::exponential_buckets(0.0005, 2.0, 22).expect("valid buckets")),
        &["type", "result"],
    ))
});

/// Go `WatcherClosed`.
pub const WATCHER_CLOSED: &str = "watcher_closed";
/// Go `Cancelled`.
pub const CANCELLED: &str = "cancelled";
/// Go `Deleted`.
pub const DELETED: &str = "deleted";
/// Go `PutValue`.
pub const PUT_VALUE: &str = "put_value";
/// Go `SessionDone`.
pub const SESSION_DONE: &str = "session_done";
/// Go `CtxDone`.
pub const CTX_DONE: &str = "context_done";

/// Go `WatchOwnerCounter` (`pkg/metrics`).
pub static WATCH_OWNER_TOTAL: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_owner_watch_owner_total", "Counter of watch owner."),
        &["type", "result"],
    ))
});

/// Go `NoLongerOwner`.
pub const NO_LONGER_OWNER: &str = "no_longer_owner";

/// Go `CampaignOwnerCounter` (`pkg/metrics`).
pub static CAMPAIGN_OWNER_TOTAL: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_owner_campaign_owner_total", "Counter of campaign owner."),
        &["type", "result"],
    ))
});

/// Registers the families; their series materialize when a session is made
/// or a campaign runs, as Go's do.
pub fn init_dashboard_series() {
    LazyLock::force(&NEW_SESSION_DURATION);
    LazyLock::force(&WATCH_OWNER_TOTAL);
    LazyLock::force(&CAMPAIGN_OWNER_TOTAL);
}
