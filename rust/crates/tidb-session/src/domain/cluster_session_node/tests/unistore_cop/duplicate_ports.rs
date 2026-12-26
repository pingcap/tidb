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

//! Statements a second version of a Go function answered differently
//! (`testdata/duplicate_ports_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "duplicate_ports_go.txt":
    an_ambiguous_name_ends_the_search,
    an_unsigned_system_variable_is_an_unsigned_constant,
    rollup_names_the_expand_columns_with_go_expression_text,
    key_partitioning_skips_an_expression_index,
    lock_stats_names_its_partitions,
}
