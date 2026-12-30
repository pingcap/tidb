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

//! The bounds of a stored split policy, which Go's `splitPolicyExprCtx`
//! evaluates: it has a clock, and no session. Recorded from Go into
//! `testdata/split_policy_go.txt`.

use super::sql_kit::go_answers;

go_answers! { "split_policy_go.txt":
    split_bounds_read_the_clock,
}
