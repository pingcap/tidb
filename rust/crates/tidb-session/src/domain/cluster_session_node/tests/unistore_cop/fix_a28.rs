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

//! Index hints that name a hypothetical index or the primary key
//! (`testdata/fix_a28_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a28_go.txt":
    /// Go `getPossibleAccessPaths` asks `checkAutoForceIndexLookUpPushDown`
    /// of the table's own indexes only.
    hypothetical_indexes_take_no_lookup_pushdown,
    a_refused_lookup_pushdown_of_the_primary_key_warns,
}
