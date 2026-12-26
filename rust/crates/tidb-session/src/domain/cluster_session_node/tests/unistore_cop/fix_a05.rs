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

//! Statements about types, codecs and chunks whose answers differed from Go's
//! (`testdata/fix_a05_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a05_go.txt":
    zero_date_malformed_text,
    division_reserved_words,
    quotient_group_keys,
    recursive_cte_quotient,
    unsupported_conversions,
    vector_join_columns,
    json_document_errors,
    round_decimal_columns,
}
