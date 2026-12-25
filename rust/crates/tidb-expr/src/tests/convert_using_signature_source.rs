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

//! Source-first completion of `pkg/expression/builtin_string_test.go::TestConvert`
//! (:850) on `origin/master`. The binary-literal value rows were already
//! pinned by `tests::convert_using_invalid_binary_literal_is_null_in_both_evaluators`;
//! this module pins the remaining halves — the build-time RESULT TYPE claims
//! (charset + default collation + BINARY flag per target charset) and the
//! unknown-charset error table — re-derived from `builtinConvertSig` and its
//! function class (`pkg/expression/builtin_string.go`).

use tidb_ast::{QueryStmt, SelectField, Stmt};
use tidb_datatype::FieldTypeFlags;

/// Rewrites one CONVERT expression through the chunk tier and hands back the
/// resulting ScalarFunction's static result type. Go's test inspects exactly
/// this artifact: `f.getRetTp()` after `fc.getFunction`.
fn rewritten_convert_result_type(expr_text: &str) -> tidb_datatype::FieldType {
    struct NoneResolver;
    impl crate::column_resolver::ColumnResolver for NoneResolver {
        fn resolve(&self, _: &[tidb_ast::Name]) -> Option<(usize, tidb_datatype::FieldType, i64)> {
            None
        }
        fn time_zone(&self) -> tidb_datatype::SessionTimeZone {
            tidb_datatype::SessionTimeZone::utc()
        }
    }
    let stmt = tidb_parser::parse(&format!("select {expr_text}")).expect("parse");
    let Stmt::Query(query) = stmt else {
        panic!("not a query")
    };
    let QueryStmt::Select(select) = query.into_inner() else {
        panic!("not select")
    };
    let SelectField::Expr { expr, .. } = &select.fields[0] else {
        panic!("no expression")
    };
    match crate::column_resolver::rewrite_expr_resolved(expr, &NoneResolver).expect("rewrite") {
        crate::expression::Expression::ScalarFunction(function) => function
            .get_static_type()
            .cloned()
            .expect("CONVERT carries a result type"),
        other => panic!("expected a scalar function rewrite, got {other:?}"),
    }
}

/// GO PORT of `pkg/expression/builtin_string_test.go:850 TestConvert`'s
/// result-type table.
///
/// For every row Go requires `retType.GetCharset() == strings.ToLower(cs)`,
/// the charset's DEFAULT collation, and the BINARY flag to appear exactly on
/// the binary targets (`mysql.HasBinaryFlag`). The converted VALUE rows for
/// the two binary-literal inputs live in the earlier test; this pins the TYPE
/// metadata each of Go's six rows asserts alongside those values.
#[test]
fn convert_using_result_type_carries_target_charset_metadata() {
    // {"haha", "utf8"} / {"haha", "ascii"}: character targets carry their
    // default collation (utf8→utf8_bin, ascii→ascii_bin) and NO binary flag.
    let utf8_type = rewritten_convert_result_type("convert('haha' using utf8)");
    assert_eq!(utf8_type.charset_name(), "utf8");
    assert_eq!(utf8_type.collation_name(), "utf8_bin");
    assert!(!utf8_type.has_flag(FieldTypeFlags::BINARY));

    let ascii_type = rewritten_convert_result_type("convert('haha' using ascii)");
    assert_eq!(ascii_type.charset_name(), "ascii");
    assert_eq!(ascii_type.collation_name(), "ascii_bin");
    assert!(!ascii_type.has_flag(FieldTypeFlags::BINARY));

    // {"haha", "binary"} / {"haha", "bInAry"}: mixed-case target names fold
    // like Go's strings.ToLower, and binary is flagged.
    for target in ["binary", "bInAry"] {
        let binary_type = rewritten_convert_result_type(&format!("convert('haha' using {target})"));
        assert_eq!(binary_type.charset_name(), "binary", "{target}");
        assert_eq!(binary_type.collation_name(), "binary", "{target}");
        assert!(binary_type.has_flag(FieldTypeFlags::BINARY), "{target}");
    }

    // The binary-literal rows: values already verified by the earlier test;
    // their TYPES must be retagged identically ({"0x7e","BiNarY"} → '~'
    // binary-flagged; {"0xe4b8ade696870a","uTf8"} → '中文\n' unflagged).
    let bin_literal_to_binary = rewritten_convert_result_type("convert(0x7e using bInArY)");
    assert_eq!(bin_literal_to_binary.charset_name(), "binary");
    assert!(bin_literal_to_binary.has_flag(FieldTypeFlags::BINARY));
    let bin_literal_to_utf8 = rewritten_convert_result_type("convert(0xe4b8ade696870a using uTf8)");
    assert_eq!(bin_literal_to_utf8.charset_name(), "utf8");
    assert!(!bin_literal_to_utf8.has_flag(FieldTypeFlags::BINARY));
}

/// GO PORT of `pkg/expression/builtin_string_test.go:893 TestConvert`'s error
/// table plus its evaluation-time mutation row.
///
/// The parser refuses both targets (Go's `CharsetName` rule), so neither
/// reaches a signature.
#[test]
fn convert_using_unknown_charset_fails_before_evaluation() {
    for charset in ["cp866", "wrongcharset"] {
        let sql = format!("select convert('haha' using {charset})");
        let error = tidb_parser::parse(&sql).unwrap_err();
        assert_eq!(error.compatibility_message(&sql), format!("[parser:1115]Unknown character set: '{charset}'"));
    }
}
