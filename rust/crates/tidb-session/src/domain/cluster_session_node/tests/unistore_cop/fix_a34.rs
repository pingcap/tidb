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

//! What an index join looks up (`testdata/fix_a34_go.txt`, each section run on
//! Go master): its join keys are in no order of the index.

use super::sql_kit::*;

go_answers! { "fix_a34_go.txt":
    a_fast_refresh_recomputes_min_and_max_by_the_index_order,
    an_index_join_looks_up_its_keys_by_the_index_order,
}
