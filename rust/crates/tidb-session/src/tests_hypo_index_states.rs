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

#![cfg(test)]

use crate::Session;

/// Go `TestSessionCtx`'s hypothetical expression case (c09f6278deb): the
/// session states carry a hypothetical expression index with its hidden
/// columns (`HypoIndexInfo.hidden_columns`), so after migration it still
/// prints its expression and plans a range.
#[test]
fn hypothetical_expression_index_survives_session_state_migration() {
    let mut session = Session::new();
    session.run("create table t1 (id int)").unwrap();
    session.run("create index hypo_expr type hypo on t1 ((id + 1))").unwrap();
    let state = serde_json::to_string(&session.encode_session_states().unwrap()).unwrap();
    assert!(state.contains("\"hidden_columns\""), "{state}");
    session.run("drop hypo index hypo_expr on t1").unwrap();
    session.decode_session_states(&state).unwrap();
    let show = crate::tests_support::row_text(session.run("show create table t1"))[0][1].clone();
    assert!(show.contains("KEY `hypo_expr` ((`id` + 1)) /* HYPO INDEX */"), "{show}");
    let plan = format!(
        "{:?}",
        crate::tests_support::row_text(session.run("explain format = 'brief' select id + 1 from t1 where id + 1 = 42"))
    );
    assert!(plan.contains("IndexRangeScan") && plan.contains("range:[42,42]"), "{plan}");
    session.run("drop hypo index hypo_expr on t1").unwrap();
    let show = crate::tests_support::row_text(session.run("show create table t1"))[0][1].clone();
    assert!(!show.contains("HYPO INDEX"), "{show}");
}
