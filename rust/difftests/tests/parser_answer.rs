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

//! The Rust parser's answer to one statement, as `parserdiff/main.go` gives
//! Go's.

/// `A` with the restored statements and the warnings, or `E` with the error.
pub fn answer(sql: &str) -> (char, Vec<String>) {
    match tidb_parser::parse_multi_with_connection_and_warnings(sql, "", "") {
        Ok((statements, warnings)) => {
            let restored: Vec<_> = statements.iter().map(|statement| statement.restore()).collect();
            // The bytes the client wrote, which the syntax tree keeps as text.
            let restored = tidb_hack::raw_bytes::str_to_bytes(&restored.join(";;")).into_owned();
            let mut texts = vec![String::from_utf8_lossy(&restored).into_owned()];
            texts.extend(warnings.into_iter().map(|warning| warning.message));
            ('A', texts)
        }
        Err(error) => ('E', vec![error.compatibility_message(sql)]),
    }
}
