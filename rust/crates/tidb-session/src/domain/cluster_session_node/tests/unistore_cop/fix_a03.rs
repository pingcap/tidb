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

//! Statements about built-in functions whose answers differed from Go's
//! (`testdata/fix_a03_go.txt`, each section run on Go master).

use super::sql_kit::*;

go_answers! { "fix_a03_go.txt":
    decimal_scale_beyond_nine_words,
    regexp_integer_arguments,
    regexp_argument_errors,
    regexp_repetition_errors,
    json_quote_of_enum_and_set,
    date_arithmetic_on_a_wide_decimal,
    integer_out_of_time_range,
    invalid_utf8_arguments,
    datetime_text_cut_and_refused,
    negative_text_as_unsigned,
    ignored_argument_errors,
    time_as_year_is_by_the_clock,
    decimal_text_without_digits,
}
