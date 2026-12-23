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

use super::{format_duration_seconds_between, hist_time};

#[test]
fn history_duration_uses_stored_microseconds() {
    let at = |ns| chrono::DateTime::from_timestamp(1_700_000_000, ns).unwrap().with_timezone(&chrono::Local);
    let start = at(1_900);
    let end = at(2_100);
    assert!(hist_time(start).ends_with(".000001"));
    assert!(hist_time(end).ends_with(".000002"));
    assert_eq!(format_duration_seconds_between(start, end), "0.000001");
    assert_eq!(format_duration_seconds_between(start, at(1_999)), "0.000000");
    assert_eq!(format_duration_seconds_between(end, start), "0.000000");
    assert_eq!(
        format_duration_seconds_between(start, end + chrono::Duration::seconds(2)),
        "2.000001"
    );
}
