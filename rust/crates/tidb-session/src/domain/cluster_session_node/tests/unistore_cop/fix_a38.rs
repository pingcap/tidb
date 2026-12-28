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

//! An ordered read cannot take `INDEX_LOOKUP_PUSHDOWN`: the statement hears of
//! it for each reader the search builds, whichever plan wins
//! (`testdata/fix_a38_go.txt`, run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a38_go.txt":
    index_lookup_pushdown_of_an_ordered_read,
}
