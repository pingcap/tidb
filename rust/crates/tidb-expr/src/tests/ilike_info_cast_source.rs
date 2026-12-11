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

//! Cases from Go builtin_ilike_test.go, builtin_info_test.go and
//! builtin_cast_vec_test.go. Missing branches remain in the parity audit.

use super::{chunk_e, Columns, Datum};
use crate::constant::Constant;
use crate::expression::Expression;
use crate::scalar_function::ScalarFunction;
use tidb_ast::CiString;
use tidb_datatype::{FieldType, FieldTypeCode, FieldTypeFlags};

/// GO PORT of `pkg/expression/builtin_ilike_test.go:30 TestIlike` over its
/// whole 34-row table and all six collation groups (two GENERAL_CI groups,
/// then BIN / UNICODE_CI over utf8mb4 and utf8).
///
/// Go builds one function per row and overrides ITS charset/collation; here
/// the same statement-level attachment lands through a `COLLATE` clause on
/// the pattern operand, which `derive_collation` propagates to the function
/// exactly as the builder override would.
#[test]
fn test_ilike() {
    // (input, pattern, escape-char-or-NUL, general_match, unicode_match)
    let rows: [(&str, &str, char, i64, i64); 33] = [
        ("a", "", '\0', 0, 0),
        ("a", "a", '\0', 1, 1),
        ("\u{fc}", "\u{dc}", '\0', 0, 0),
        ("a", "\u{e1}", '\0', 0, 0),
        ("a", "b", '\0', 0, 0),
        ("aA", "Aa", '\0', 1, 1),
        ("\u{e1}Ab", "Aa%", '\0', 0, 0),
        ("\u{e1}Ab", "%ab%", '\0', 1, 1),
        ("", "", '\0', 1, 1),
        ("\u{df}", "s%", '\0', 0, 0),
        ("\u{df}", "%s", '\0', 0, 0),
        ("\u{df}", "ss", '\0', 0, 0),
        ("\u{df}", "s", '\0', 0, 0),
        ("ss", "%\u{df}%", '\0', 0, 0),
        ("\u{df}", "_", '\0', 1, 1),
        ("\u{df}", "__", '\0', 0, 0),
        (
            "\u{554a}aaa\u{554a}\u{554a}\u{554a}aa",
            "\u{554a}aaa\u{554a}\u{554a}\u{554a}aa",
            '\0',
            1,
            1,
        ),
        // escape rows.
        ("abc", "ABC", 'a', 1, 1),
        ("abc", "ABC", 'A', 0, 0),
        ("aaz", "Aaaz", 'a', 1, 1),
        ("AAz", "AAAAz", 'a', 0, 0),
        ("a", "Aa", 'A', 1, 1),
        ("a", "AA", 'A', 1, 1),
        ("Aa", "AAAA", 'A', 1, 1),
        ("gTp", "AGTAp", 'A', 1, 1),
        ("gTAp", "AGTAap", 'A', 1, 1),
        ("A", "aA", 'a', 1, 1),
        ("a", "aA", 'a', 1, 1),
        ("aaa", "AAaA", 'a', 1, 1),
        ("a\u{554a}\u{554a}a", "a\u{554a}\u{554a}A", 'A', 0, 0),
        (
            "\u{554a}aaa\u{554a}\u{554a}\u{554a}aa",
            "\u{554a}aaa\u{554a}\u{554a}\u{554a}aa",
            'A',
            1,
            1,
        ),
        (
            "\u{554a}aAa\u{554a}\u{554a}\u{554a}aA",
            "\u{554a}AAA\u{554a}\u{554a}\u{554a}AA",
            'a',
            1,
            1,
        ),
        (
            "\u{554a}aaa\u{554a}\u{554a}\u{554a}aa",
            "\u{554a}aaa\u{554a}\u{554a}\u{554a}aa",
            'a',
            0,
            0,
        ),
    ];

    // Go's groups: two GENERAL_CI groups then four UNICODE/binary ones.
    let groups: &[(&str, &str, usize)] = &[
        ("utf8mb4", "utf8mb4_general_ci", 3),
        ("utf8", "utf8_general_ci", 3),
        ("utf8mb4", "utf8mb4_bin", 4),
        ("utf8mb4", "utf8mb4_unicode_ci", 4),
        ("utf8", "utf8_bin", 4),
        ("utf8", "utf8_unicode_ci", 4),
    ];

    for (charset, collation, flag_slot) in groups {
        for (input, pattern, escape, general, unicode) in rows {
            let want = if *flag_slot == 3 { general } else { unicode };
            // Mirrors Go building ILIKE over datums then calling
            // `f.SetCharsetAndCollation(charset, collation)`: three typed
            // string/int constants with the function-level collation pinned
            // through the argument field types (the chunk evaluator derives
            // the function collation from them exactly as the builder does).
            let mut text_type = FieldType::new(FieldTypeCode::VarString);
            text_type.set_charset_name(*charset);
            text_type.set_collation_name(*collation);
            // The function-level charset/collation lives on the result
            // field type (`ScalarFunction::derived_collation`), which is
            // where the rewriter stores what Go's SetCharsetAndCollation
            // would override.
            let mut bool_type = FieldType::new(FieldTypeCode::Long);
            bool_type.set_charset_name(*charset);
            bool_type.set_collation_name(*collation);
            let int_type = FieldType::new(FieldTypeCode::Long);
            let args = vec![
                Expression::Constant(Constant::new(
                    Datum::new_string_datum(input.as_bytes().to_vec()),
                    text_type.clone(),
                )),
                Expression::Constant(Constant::new(
                    Datum::new_string_datum(pattern.as_bytes().to_vec()),
                    text_type.clone(),
                )),
                Expression::Constant(Constant::new(
                    Datum::Int(i64::from(escape as u32)),
                    int_type,
                )),
            ];
            let sf =
                crate::new_function::new_function_base(&crate::NoColumns, "ilike", bool_type, args)
                    .unwrap()
                    .into_scalar_function()
                    .unwrap();
            let result = sf
                .eval(&super::NoColumns, tidb_chunk::row::Row::empty())
                .unwrap_or_else(|err| panic!("{input}/{pattern}/{escape}@{collation}: {err:?}"));
            assert_eq!(
                result.label(),
                format!("INT:{want}"),
                "{input}/{pattern}/{escape} [{collation}]"
            );
        }
    }
}

/// Go `builtinLikeSig`/`builtinIlikeSig` retain compiled wildcard patterns
/// only while both pattern and escape are stable within one statement
/// context. This pins the cache's same-context reuse and context replacement
/// for both case-sensitive and ASCII-folded patterns.
#[test]
fn like_pattern_cache_reuses_only_within_context() {
    use crate::builtin_ext::BuiltinFuncCache;
    use crate::like::{CompiledIlikePattern, CompiledLikePattern};
    use std::sync::Arc;
    use tidb_charset::Collation;

    let like_cache = BuiltinFuncCache::<CompiledLikePattern>::default();
    let first = like_cache
        .get_or_init_cache(1, || {
            Ok::<_, crate::EvalError>(CompiledLikePattern::new(
                b"a%",
                b'\\',
                Collation::Utf8Mb4Bin,
            ))
        })
        .expect("LIKE pattern");
    assert!(first.is_match(b"abc"));
    let hit = like_cache.get_cache(1).expect("LIKE cache hit");
    assert!(Arc::ptr_eq(&first, &hit));
    let same_context = like_cache
        .get_or_init_cache(1, || {
            Ok::<_, crate::EvalError>(CompiledLikePattern::new(
                b"b%",
                b'\\',
                Collation::Utf8Mb4Bin,
            ))
        })
        .expect("LIKE same-context hit");
    assert!(same_context.is_match(b"abc"));
    let new_context = like_cache
        .get_or_init_cache(2, || {
            Ok::<_, crate::EvalError>(CompiledLikePattern::new(
                b"b%",
                b'\\',
                Collation::Utf8Mb4Bin,
            ))
        })
        .expect("LIKE replacement");
    assert!(new_context.is_match(b"bcd"));
    assert!(!new_context.is_match(b"abc"));

    let ilike_cache = BuiltinFuncCache::<CompiledIlikePattern>::default();
    let ilike = ilike_cache
        .get_or_init_cache(3, || {
            Ok::<_, crate::EvalError>(CompiledIlikePattern::new(
                b"A%",
                b'\\',
                Collation::Utf8Mb4Bin,
            ))
        })
        .expect("ILIKE pattern");
    assert!(ilike.is_match(b"abc"));
}

// ---------------------------------------------------------------------------
// builtin_info_test.go family
// ---------------------------------------------------------------------------

/// A minimal session resolver answering exactly the pieces these builtins
/// read, mirroring `mock.NewContext()` + direct `SessionVars` mutation in
/// Go's tests. Defaults model a context without any state set.
#[derive(Default)]
struct InfoSession {
    current_db: Option<String>,
    current_user: Option<String>,
    login_user: Option<String>,
    current_resource_group: Option<String>,
    found_rows: Option<u64>,
}

impl Columns for InfoSession {
    fn get(&self, _: &[String]) -> Option<Datum> {
        None
    }

    fn current_database(&self) -> Option<String> {
        self.current_db.clone()
    }

    fn get_optional_prop_provider(
        &self,
        key: tidb_exprctx::OptionalEvalPropKey,
    ) -> Option<std::sync::Arc<dyn tidb_exprctx::DynOptionalEvalPropProvider>> {
        crate::test_identity::TestSession {
            current_user: self.current_user.clone(),
            login_user: self.login_user.clone(),
            last_found_rows: self.found_rows.unwrap_or(0),
            resource_group_name: self.current_resource_group.clone().unwrap_or_default(),
            ..crate::test_identity::TestSession::default()
        }
        .props()
        .get(key)
    }
}

fn eval_zero_arg(name: &str, ctx: &InfoSession) -> Datum {
    // FOUND_ROWS carries an unsigned longlong result type like Go's
    // TypeLong with UnsignedFlag; the remaining names render as text.
    let mut ret = FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    if name.eq_ignore_ascii_case("found_rows") {
        ret = FieldType::new(tidb_datatype::FieldTypeCode::LongLong);
        ret.add_flags(FieldTypeFlags::UNSIGNED);
    }
    crate::new_function::new_function_base(&crate::NoColumns, name, ret, vec![])
        .unwrap()
        .into_scalar_function()
        .unwrap()
        .eval(ctx, tidb_chunk::row::Row::empty())
        .expect("zero-argument information builtin must evaluate")
}

/// GO PORT of `pkg/expression/builtin_info_test.go:33 TestDatabase`
/// (including the SCHEMA alias). The two `PbCode == Clone().PbCode()`
/// identity checks have no Rust carrier (ScalarFuncSig codes are unported;
/// see the receipt), so only the value halves are asserted.
#[test]
fn test_database() {
    // No database selected -> NULL.
    assert_eq!(
        eval_zero_arg("database", &InfoSession::default()),
        Datum::Null
    );

    let mut ctx = InfoSession::default();
    ctx.current_db = Some("test".to_owned());
    assert_eq!(
        eval_zero_arg("database", &ctx),
        Datum::new_string_datum(b"test".to_vec())
    );
    assert_eq!(
        eval_zero_arg("schema", &ctx),
        Datum::new_string_datum(b"test".to_vec())
    );
}

/// GO PORT of `pkg/expression/builtin_info_test.go:58 TestFoundRows`:
/// `LastFoundRows = 2` flows out as uint64(2).
#[test]
fn test_found_rows() {
    let mut ctx = InfoSession::default();
    ctx.found_rows = Some(2);
    assert_eq!(eval_zero_arg("found_rows", &ctx), Datum::UInt(2));
}

/// GO PORT of `pkg/expression/builtin_info_test.go:71 TestUser`: USER()
/// reports the LOGIN identity (root@localhost).
#[test]
fn test_user() {
    let mut ctx = InfoSession::default();
    ctx.login_user = Some("root@localhost".to_owned());
    assert_eq!(
        eval_zero_arg("user", &ctx),
        Datum::new_string_datum(b"root@localhost".to_vec())
    );
}

/// GO PORT of `pkg/expression/builtin_info_test.go:85 TestCurrentUser`:
/// CURRENT_USER reports the MATCHED grant identity, which for Auth ==
/// Login fields is the same spelling.
#[test]
fn test_current_user() {
    let mut ctx = InfoSession::default();
    ctx.current_user = Some("root@localhost".to_owned());
    ctx.login_user = Some("root@localhost".to_owned());
    assert_eq!(
        eval_zero_arg("current_user", &ctx),
        Datum::new_string_datum(b"root@localhost".to_vec())
    );
}

/// GO PORT of `pkg/expression/builtin_info_test.go:99 TestCurrentResourceGroup`:
/// `CURRENT_RESOURCE_GROUP()` reports the effective statement resource group.
#[test]
fn test_current_resource_group() {
    let mut ctx = InfoSession::default();
    ctx.current_resource_group = Some("rg1".to_owned());
    assert_eq!(
        eval_zero_arg("current_resource_group", &ctx),
        Datum::new_string_datum(b"rg1".to_vec())
    );
    // Go reads `getHintResourceGroupName(vars)`, a string; a context with no
    // session variables fails at `GetSessionVars`.
    let error = crate::new_function::new_function_base(
        &crate::NoColumns,
        "current_resource_group",
        FieldType::new(tidb_datatype::FieldTypeCode::VarString),
        vec![],
    )
    .unwrap()
    .into_scalar_function()
    .unwrap()
    .eval(&crate::NoColumns, tidb_chunk::row::Row::empty())
    .unwrap_err();
    assert!(
        matches!(error, crate::EvalError::Raw(ref message) if message == "optional property: 'OptPropSessionVars' not exists in EvalContext"),
        "{error:?}"
    );
}

/// `eval_in` (Go `EvalSimpleAst`) exposes the same session-bound value as the
/// rewritten ScalarFunction path above.
#[test]
fn test_current_resource_group_ast_path() {
    let expression = tidb_ast::Expr::Func {
        name: "CURRENT_RESOURCE_GROUP".to_owned(),
        args: Vec::new(),
        origin_position: 0,
    };

    let mut ctx = InfoSession::default();
    ctx.current_resource_group = Some("rg_ast".to_owned());
    assert_eq!(
        crate::eval_in(&expression, &ctx),
        Ok(Datum::new_string_datum(b"rg_ast".to_vec()))
    );
    assert!(crate::eval_in(&expression, &crate::NoColumns).is_err());
}

// ---------------------------------------------------------------------------
// embed-text / inference family
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// cast-vectorized specials (builtin_cast_vec_test.go)
// ---------------------------------------------------------------------------

/// GO PORT of `pkg/expression/builtin_cast_vec_test.go:159
/// TestVectorizedCastRealAsTime`: the twenty-row REAL→DATETIME packed-number
/// table (`genCastRealAsTime`). Valid inputs parse as YYMMDDHHMMSS-shaped
/// numbers (rendered through the four-digit year form Go's own expectations
/// spell out); every INVALID shape folds to NULL exactly like the test's nil
/// expectation slots. This surfaces Go's `builtinCastRealAsTimeSig.evalTime`
/// semantics through the CAST evaluation boundary the workspace ships.
///
/// What stays unportable is the harness shell itself (a vecEvalTime input
/// chunk versus per-row evalTime): see the sibling ignore stubs above for
/// that rationale.
#[test]
fn test_vectorized_cast_real_as_time() {
    // (real literal, expected label)
    let rows: [(&str, &str); 20] = [
        ("0e0", "STR:0000-00-00 00:00:00"),
        ("101.1", "STR:2000-01-01 00:00:00"),
        ("111.1", "STR:2000-01-11 00:00:00"),
        ("1122.1", "STR:2000-11-22 00:00:00"),
        ("31212.111", "STR:2003-12-12 00:00:00"),
        ("121212.1111", "STR:2012-12-12 00:00:00"),
        ("1121212.111111", "STR:0112-12-12 00:00:00"),
        ("11121212.111111", "STR:1112-12-12 00:00:00"),
        ("99991111.1111111", "STR:9999-11-11 00:00:00"),
        ("201212121212.1111111", "STR:2020-12-12 12:12:12"),
        ("20121212121212.1111111", "STR:2012-12-12 12:12:12"),
        // Invalid shapes -> NULL (with warning) rows.
        ("1.1", "NULL"),
        ("48.1", "NULL"),
        ("100.1", "NULL"),
        ("1301.11", "NULL"),
        ("1131.111", "NULL"),
        ("100001111.111", "NULL"),
        ("20121212121260.1111111", "NULL"),
        ("20121212126012.1111111", "NULL"),
        ("20121212241212.1111111", "NULL"),
    ];
    for (literal, want) in rows {
        assert_eq!(
            chunk_e(&format!("cast({literal} as datetime)")),
            want,
            "cast({literal} as datetime)"
        );
    }
}
