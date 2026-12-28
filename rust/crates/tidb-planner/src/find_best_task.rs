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

//! Go `pkg/planner/core/find_best_task.go`: the search for the cheapest
//! physical plan of a logical one, and the candidates it compares.

pub mod candidate;
mod convert_index_merge;
mod convert_point_get;
mod convert_scan;
pub mod coster;
pub mod dispatch;
mod exhaust_physical_plans;
pub mod index_join_path;
pub mod match_property;
mod mpp_join;
mod scan;
pub(crate) mod skip_scan;
mod skyline_pruning;
#[cfg(test)]
pub(crate) mod test_fixtures;
