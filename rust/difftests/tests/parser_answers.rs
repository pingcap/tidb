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
// See the License for the specific language governing permissions and
// limitations under the License.

//! `corpus/answers.sql`: statements Go master and the Rust parser once
//! answered differently, with Go's answers in `corpus/answers.golden.txt`:
//! the restored statement and the warnings, or the error.
//!
//! After adding a statement, record Go's answers:
//!
//! ```text
//! python3 rust/difftests/compare-parsers.py <go-master-tree> --record
//! ```

use crate::parser_answer::answer;

/// What a session writes before a syntax error's position; Go's parser leaves
/// it out of its warnings.
const SYNTAX: &str = "[parser:1064]You have an error in your SQL syntax; check the manual that corresponds to your TiDB version for the right syntax to use ";

#[test]
fn parser_answers_match_go_master() {
    let corpus = difftest::difftest_root().join("corpus");
    let read = |name: &str| std::fs::read_to_string(corpus.join(name)).expect("read the corpus");
    let (statements, golden) = (read("answers.sql"), read("answers.golden.txt"));
    assert_eq!(statements.lines().count(), golden.lines().count(), "record Go's answers again");
    let mut wrong = Vec::new();
    for (sql, theirs) in statements.lines().zip(golden.lines()) {
        let (kind, texts) = answer(sql);
        let ours = format!("{kind} {}", texts.join(" ## ").replace(SYNTAX, "").replace('\n', "\\n"));
        if ours != theirs {
            wrong.push(format!("{sql}\n  Go   {theirs}\n  Rust {ours}"));
        }
    }
    assert!(wrong.is_empty(), "{} answers differ:\n{}", wrong.len(), wrong.join("\n"));
}
