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

//! Go `pkg/timer/metrics/metrics.go`.

use std::sync::LazyLock;

use prometheus::{Counter, CounterVec, Opts};

/// Go `TimerEventCounter`: the counter for timer events.
pub static TIMER_EVENT_COUNTER: LazyLock<CounterVec> = LazyLock::new(|| {
    crate::register(CounterVec::new(
        Opts::new("tidb_server_timer_event_count", "Counter of timer event."),
        &["scope", "type"],
    ))
});

/// Go `TimerHookWorkerCounter`: a counter for a hook's event.
pub fn timer_hook_worker_counter(hook_class: &str, event: &str) -> Counter {
    timer_scope_counter(&format!("hook.{hook_class}"), event)
}

/// Go `TimerScopeCounter`: a counter for a scope.
pub fn timer_scope_counter(scope: &str, event: &str) -> Counter {
    TIMER_EVENT_COUNTER.with_label_values(&[scope, event])
}
