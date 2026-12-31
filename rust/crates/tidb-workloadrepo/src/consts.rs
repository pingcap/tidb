// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Go `const.go`; its errors are in [`crate::workloadrepo_errors`].

use std::time::Duration;

/// Go `ownerKey`.
pub(crate) const OWNER_KEY: &str = "/tidb/workloadrepo/owner";
/// Go `promptKey`.
pub(crate) const PROMPT_KEY: &str = "workloadrepo";
/// Go `snapIDKey`.
pub(crate) const SNAP_ID_KEY: &str = "/tidb/workloadrepo/snap_id";

/// Go `etcdOpTimeout`.
pub(crate) const ETCD_OP_TIMEOUT: Duration = Duration::from_secs(5);
/// Go `snapshotRetries`.
pub(crate) const SNAPSHOT_RETRIES: usize = 5;

/// Go `defSamplingInterval`.
pub(crate) const DEF_SAMPLING_INTERVAL: i32 = 5;
/// Go `defSnapshotInterval`.
pub(crate) const DEF_SNAPSHOT_INTERVAL: i32 = 3600;
/// Go `defRententionDays`.
pub(crate) const DEF_RETENTION_DAYS: i32 = 7;

/// Go `histSnapshotsTable`.
pub(crate) const HIST_SNAPSHOTS_TABLE: &str = "HIST_SNAPSHOTS";

/// Go `errKeyNotFound`.
pub(crate) const ERR_KEY_NOT_FOUND: &str = "key not found";
