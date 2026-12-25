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

//! Statements about the domain, schemas and tables whose answers differed from Go's
//! (`testdata/fix_a12_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "fix_a12_go.txt":
    untouched_unique_entries,
    shard_row_id_bits_overflow,
    null_in_a_not_null_vector,
    auto_id_first_reservations,
    auto_increment_reaches_the_maximum,
    statements_summary_ia_exec_count,
    show_columns_key,
    row_id_sharding_info_of_system_tables,
    table_constraints_and_partitions,
}

/// Go `memtableRetriever` checks each schema of TABLES against the user's
/// privileges, the synthesized ones too: a user without grants sees only
/// INFORMATION_SCHEMA.
#[test]
fn tables_shows_a_user_without_grants_only_information_schema() {
    let (stack, users) = cop_backed_stack();
    let mut root = session(&stack, 2331);
    rows(&mut root, "create user nogrants identified by 'pw'");
    let schemas = "select distinct table_schema from information_schema.tables order by table_schema";
    let all = q(&mut root, schemas).concat();
    for schema in ["INFORMATION_SCHEMA", "METRICS_SCHEMA", "mysql", "sys"] {
        assert!(all.iter().any(|seen| seen == schema), "{schema} in {all:?}");
    }
    let identity = users
        .authenticate_native(
            "nogrants",
            "127.0.0.1",
            &super::super::node_fixture::SALT,
            &super::super::node_fixture::scramble(b"pw", &super::super::node_fixture::SALT),
        )
        .unwrap_or_else(|_| panic!("nogrants logs in"));
    let mut user = stack
        .factory
        .open_session(super::super::node_fixture::session_context_with_identity(2332, identity))
        .unwrap();
    assert_eq!(q(&mut user, schemas), [["INFORMATION_SCHEMA"]]);
}
