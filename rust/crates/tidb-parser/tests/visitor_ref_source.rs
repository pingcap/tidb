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

//! `Visitable::accept_ref` (the read-only traversal) enters and leaves
//! exactly the nodes `accept` does, in the same order, over every statement
//! of the integration-test corpus that parses.

use std::any::{Any, TypeId};

use tidb_ast::{Visitable, Visitor, VisitorRef};

#[derive(Default)]
struct Trace(Vec<(bool, TypeId)>);

impl Visitor for Trace {
    fn enter(&mut self, node: &mut dyn Any) -> bool {
        self.0.push((true, (*node).type_id()));
        false
    }
    fn leave(&mut self, node: &mut dyn Any) -> bool {
        self.0.push((false, (*node).type_id()));
        true
    }
}

#[derive(Default)]
struct TraceRef(Vec<(bool, TypeId)>);

impl VisitorRef for TraceRef {
    fn enter(&mut self, node: &dyn Any) -> bool {
        self.0.push((true, node.type_id()));
        false
    }
    fn leave(&mut self, node: &dyn Any) -> bool {
        self.0.push((false, node.type_id()));
        true
    }
}

#[test]
fn accept_ref_visits_what_accept_visits() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../tests/integrationtest/t");
    let mut files = Vec::new();
    let mut stack = vec![dir];
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).expect("integration test corpus") {
            let path = entry.expect("corpus entry").path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|ext| ext == "test") {
                files.push(path);
            }
        }
    }
    let mut checked = 0;
    for file in files {
        let text = std::fs::read_to_string(&file).expect("corpus file");
        for sql in text.split(";\n") {
            let sql: String = sql.lines().filter(|line| !line.starts_with('#') && !line.starts_with("--")).collect::<Vec<_>>().join("\n");
            let Ok(mut stmt) = tidb_parser::parse(&sql) else { continue };
            let mut by_ref = TraceRef::default();
            stmt.accept_ref(&mut by_ref);
            let mut by_mut = Trace::default();
            stmt.accept(&mut by_mut);
            assert_eq!(by_ref.0, by_mut.0, "{}: {sql}", file.display());
            checked += 1;
        }
    }
    assert!(checked > 1000, "only {checked} statements parsed");
}
