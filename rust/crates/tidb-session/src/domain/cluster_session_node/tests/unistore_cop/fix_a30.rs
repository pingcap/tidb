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

//! Strings of a cluster without new collations, which compares every string
//! by its bytes, and the statistics `EXPLAIN` reports for a table used twice
//! (`testdata/fix_a30_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a30_go.txt":
    /// Go `patternLikeOrIlikeToExpression`: an exact match becomes `=`, which
    /// an index answers.
    an_exact_match_like_is_an_equality,
    strings_compare_by_their_bytes,
    writes_key_strings_by_their_bytes,
    a_clustered_string_key_is_the_stored_string,
    partitions_take_strings_by_their_bytes,
    columns_change_between_collations,
    enum_and_set_names_are_read_by_their_bytes,
    /// Go `initStats`' `RecordUsedInfo` replaces what an earlier use recorded.
    each_use_of_a_table_starts_its_used_statistics_afresh,
}
