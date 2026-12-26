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

//! Go `statistics.AutoAnalyzeMinCnt` (`pkg/statistics/table.go`).

/// Source's default `AutoAnalyzeMinCnt` value.
pub const DEFAULT_AUTO_ANALYZE_MIN_COUNT: i64 = 1_000;

/// Go `statistics.AutoAnalyzeMinCnt`: the live package variable its tests
/// lower, which every auto-analyze eligibility check reads.
pub static AUTO_ANALYZE_MIN_CNT: std::sync::atomic::AtomicI64 =
    std::sync::atomic::AtomicI64::new(DEFAULT_AUTO_ANALYZE_MIN_COUNT);
