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

//! Go `pkg/ddl/util/watcher.go`. The schema version syncer and the server state
//! syncer still hold their own watch, over different etcd interfaces.

use std::time::Instant;

use tidb_metrics::ddl::{DDL_DEPLOY_SYNCER_DURATION, SYNCER_REWATCH};

/// The end of Go `watcher.Rewatch`, which began at `start_time`.
pub fn rewatch_finished(start_time: Instant) {
    tidb_ddl_logutil::ddl_logger().info("syncer rewatch global info finished", &[]);
    DDL_DEPLOY_SYNCER_DURATION
        .with_label_values(&[SYNCER_REWATCH, "ok"])
        .observe(start_time.elapsed().as_secs_f64());
}
