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

//! Go `pkg/meta/tidbvar`: the variable definitions of the `mysql.tidb`
//! table, in one place to avoid name conflicts. Currently `mysql.tidb` is
//! mainly used by bootstrap, GC and DXF.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

/// Go `DXFSchedulePauseScaleIn`: the pause-scale-in flag that lets the
/// cluster controller pause scale-in of DXF worker resources, a workaround
/// for the scale-in/schedule conflict.
/// Go `DXFSchedulePauseScaleIn`: stores info about pause-scale-in flag to let the cluster
/// controller pause scale-in of DXF worker resources as a workaround to the scale-in/schedule
/// conflict issue.
pub const DXF_SCHEDULE_PAUSE_SCALE_IN: &str = "dxf_schedule_pause_scale_in";
