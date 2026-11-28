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

//! `pkg/util/format`: stateful indentation and SQL display escaping.
//!
//! The formatter state machine is identical to `pkg/parser/format`, so this
//! package reuses its native Rust owner. `OutputFormat` is intentionally owned
//! here because the util package additionally doubles backslashes.

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;

use tidb_goruntime::go_chars;
use tidb_goruntime::GoStringSource;

/// Applies `pkg/util/format.OutputFormat` to a byte-preserving Go string.
pub fn output_format(input: impl GoStringSource) -> String {
    let mut output = String::with_capacity(input.as_go_bytes().len());
    for character in go_chars(&input) {
        match character {
            '\0' => output.push_str("\\0"),
            '\'' => output.push_str("''"),
            '\n' => output.push_str("\\n"),
            '\r' => output.push_str("\\r"),
            '\\' => output.push_str("\\\\"),
            _ => output.push(character),
        }
    }
    output
}

#[cfg(test)]
mod tests {
    use super::output_format;

    #[test]
    fn output_format_preserves_go_string_byte_domain() {
        assert_eq!(
            output_format("slash\\quote'\0nul\nline\rcarriage"),
            "slash\\\\quote''\\0nul\\nline\\rcarriage"
        );

        assert_eq!(
            output_format(&b"bad:\xff|truncated:\xe2\x82|quote:'|slash:\\|nul:\0"[..]),
            "bad:\u{fffd}|truncated:\u{fffd}\u{fffd}|quote:''|slash:\\\\|nul:\\0"
        );
    }
}
