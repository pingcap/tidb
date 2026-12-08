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

//! `DO` under Go `ResetContextOfStmt`'s `default` branch.

use super::Session;
use crate::tests_support::row_text;

fn rows(session: &mut Session, sql: &str) -> Vec<Vec<String>> {
    row_text(session.run(sql))
}

/// Go `ResetContextOfStmt` gives a `DoStmt` the `default` branch's
/// `WithIgnoreTruncateErr(true)`, so a truncation neither errors nor warns
/// (gorun-master: `do cast('1a' as signed)` leaves no warning), while the
/// same expression in a SELECT warns.
#[test]
fn do_ignores_truncation_like_go() {
    let mut tk = Session::new();
    tk.run("do cast('1a' as signed)").unwrap();
    assert!(rows(&mut tk, "show warnings").is_empty());
    tk.run("do @a := cast('2b' as signed)").unwrap();
    assert!(rows(&mut tk, "show warnings").is_empty());
    assert_eq!(rows(&mut tk, "select @a"), [["2"]]);
    // The next SELECT takes the SELECT policy again.
    assert_eq!(rows(&mut tk, "select cast('1a' as signed)"), [["1"]]);
    assert_eq!(
        rows(&mut tk, "show warnings"),
        [["Warning", "1292", "Truncated incorrect INTEGER value: '1a'"]]
    );
}
