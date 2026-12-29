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

//! The default of a TIMESTAMP, DATETIME, DATE or TIME column: what is accepted,
//! warned of, stored and inserted, recorded from Go into
//! `testdata/fix_a67_go.txt`. Go tests the same reading of a default in
//! `pkg/expression/helper_test.go::TestGetTimeValue`.

use super::sql_kit::*;

go_answers! {
    "fix_a67_go.txt":
    a_timestamp_default,
    a_datetime_default,
    a_date_default,
    a_datetime_3_default,
    a_time_default,
}
