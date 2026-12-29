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

//! Decimal arithmetic, the errors of a decimal sum and the cast of a number to
//! an integer, recorded from Go into
//! `testdata/fix_a68_go.txt`.

use super::sql_kit::*;

go_answers! {
    "fix_a68_go.txt":
    an_overflowing_decimal_sum,
    a_truncated_decimal_sum,
    decimal_products_and_quotients,
    a_decimal_cast_to_an_integer,
    a_seed_of_rand,
}
