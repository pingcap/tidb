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

//! What Go's `ExplainInfo`, `ExplainNormalizedInfo` and `ExplainID` give a
//! plan digest and an `EXPLAIN` (`testdata/fix_a32_go.txt`, each section run
//! on Go master).

use super::sql_kit::*;

go_answers! { "fix_a32_go.txt":
    /// A digest reads the operators' normalized texts, TiFlash's stream count
    /// and partition mark included.
    a_plan_digest_reads_gos_normalized_operators,
    /// Go `prepareTaskDot`: the table side of an index lookup keeps its ids.
    dot_names_every_operator_by_its_id,
    a_window_prints_its_arguments_unquoted,
}
