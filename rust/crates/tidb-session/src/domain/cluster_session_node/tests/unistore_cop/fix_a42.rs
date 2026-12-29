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

//! Privilege tables that are missing (`testdata/fix_a42_go.txt`, run on Go
//! master): `LoadAll` goes on without `mysql.db`, `tables_priv`,
//! `columns_priv`, `default_roles` and `role_edges` alone.

use super::sql_kit::*;

go_answers! { "fix_a42_go.txt":
    flush_privileges_needs_the_user_and_global_tables,
}
