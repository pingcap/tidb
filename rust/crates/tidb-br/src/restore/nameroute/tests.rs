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

//! Go `nameroute/router_test.go`, plus exact bytes from Go master.

use tidb_ast::CiString;

use super::{parse, ObjectName};

fn ci(s: &str) -> CiString {
    CiString::from_utf8(s)
}

fn obj(schema: &str, table: &str) -> ObjectName {
    ObjectName {
        schema: ci(schema),
        table: ci(table),
    }
}

fn err_text(specs: &[&str]) -> String {
    parse(specs).expect_err("the rules are invalid").to_string()
}

#[test]
fn test_parse_and_route() {
    let router = parse(&["src:dst", "src.orders:archive.orders_copy"]).unwrap();

    let (schema, table, matched) = router.route(&ci("SRC"), &ci("orders"));
    assert!(matched);
    assert_eq!(schema.original(), "archive");
    assert_eq!(table.original(), "orders_copy");

    let (schema, table, matched) = router.route(&ci("src"), &ci("customers"));
    assert!(matched);
    assert_eq!(schema.original(), "dst");
    assert_eq!(table.original(), "customers");

    let (schema, table, matched) = router.route(&ci("other"), &ci("orders"));
    assert!(!matched);
    assert_eq!(schema.original(), "other");
    assert_eq!(table.original(), "orders");
}

#[test]
fn test_parse_quoted_identifiers() {
    let router = parse(&["  `db.1`.`t:a``b` : `db:2`.`t.2``x`  "]).unwrap();

    let rules = router.rules();
    assert_eq!(rules.len(), 1);
    assert_eq!(rules[0].source.schema.original(), "db.1");
    assert_eq!(rules[0].source.table.original(), "t:a`b");
    assert_eq!(rules[0].target.schema.original(), "db:2");
    assert_eq!(rules[0].target.table.original(), "t.2`x");
    assert_eq!(
        router.canonical_rules(),
        vec!["`db.1`.`t:a``b`:`db:2`.`t.2``x`".to_owned()]
    );
}

#[test]
fn test_rule_order_does_not_affect_routing_or_fingerprint() {
    let first = parse(&["a:x", "a.b:c.d", "c:y"]).unwrap();
    let second = parse(&["c:y", "a.b:c.d", "a:x"]).unwrap();

    assert_eq!(first.canonical_rules(), second.canonical_rules());
    assert_eq!(first.fingerprint(), second.fingerprint());

    let (schema, table, matched) = first.route(&ci("a"), &ci("b"));
    assert!(matched);
    assert_eq!(schema.original(), "c");
    assert_eq!(table.original(), "d");
}

#[test]
fn test_parse_rejects_invalid_rules() {
    let long_schema = format!("{}:b", "a".repeat(65));
    let long_table = format!("a.{}:b.c", "t".repeat(65));
    let cases: &[(&str, &str, &str)] = &[
        ("empty", "", "expected identifier"),
        ("missing separator", "a.b", "expected ':'"),
        ("extra separator", "a:b:c", "unexpected character"),
        ("too many components", "a.b.c:d.e", "expected ':'"),
        ("level mismatch", "a:b.t", "must both name"),
        ("unterminated quote", "`a:b", "unterminated"),
        ("empty quoted identifier", "``:b", "must not be empty"),
        ("unquoted punctuation", "a-b:c", "inside backticks"),
        (
            "quoted trailing space",
            "`a`.`t1 `:b.t2",
            "end with whitespace",
        ),
        ("schema too long", &long_schema, "maximum length"),
        ("table too long", &long_table, "maximum length"),
    ];
    for (name, spec, message) in cases {
        let err = err_text(&[spec]);
        assert!(err.contains(message), "{name}: {err}");
    }
}

#[test]
fn test_new_rejects_duplicates_and_conflicts() {
    let cases: &[(&str, &[&str], &str)] = &[
        ("duplicate source", &["a:b", "A:c"], "duplicate source"),
        ("duplicate target", &["a:x", "b:X"], "duplicate target"),
        ("identity", &["a:A"], "maps `a` to itself"),
    ];
    for (name, specs, message) in cases {
        let err = err_text(specs);
        assert!(err.contains(message), "{name}: {err}");
    }
}

#[test]
fn test_schema_table_override_can_avoid_conflict() {
    let router = parse(&["a:x", "b.t:x.u", "a.u:y.u"]).unwrap();
    let (schema, table, matched) = router.route(&ci("a"), &ci("u"));
    assert!(matched);
    assert_eq!(schema.original(), "y");
    assert_eq!(table.original(), "u");

    // The concrete object set decides the conflict.
    let router = parse(&["a:x", "b.t:x.u"]).unwrap();
    // a.u is not selected, so the two actual targets are distinct.
    router
        .validate_targets(&[obj("a", "v"), obj("b", "t")])
        .unwrap();
    // a.u is selected, so both objects route to x.u.
    let err = router
        .validate_targets(&[obj("a", "u"), obj("b", "t")])
        .unwrap_err()
        .to_string();
    assert!(err.contains("conflict at target `x`.`u`"), "{err}");
}

#[test]
fn test_validate_targets() {
    let router = parse(&["a:b"]).unwrap();

    let err = router
        .validate_targets(&[obj("a", "t"), obj("b", "t")])
        .unwrap_err()
        .to_string();
    assert!(err.contains("conflict at target `b`.`t`"), "{err}");

    router
        .validate_targets(&[obj("a", "t"), obj("b", "other")])
        .unwrap();

    // The same source twice, in any case, is one object, not a conflict.
    parse(&[] as &[&str])
        .unwrap()
        .validate_targets(&[obj("a", "t"), obj("A", "T")])
        .unwrap();
}

#[test]
fn test_fingerprint_changes_with_rule_content() {
    let first = parse(&["a:b"]).unwrap();
    let second = parse(&["a:c"]).unwrap();
    assert_ne!(first.fingerprint(), second.fingerprint());
}

/// Go master's canonical form, fingerprint and error text, byte for byte:
/// the registry's `route_hash` is shared with Go `br`.
#[test]
fn canonical_fingerprint_and_errors_match_go() {
    let router = parse(&["c:y", "a.b:c.d", "a:x", "`Ü`.`t``1`:`v`.`w`"]).unwrap();
    assert_eq!(
        router.canonical_rules(),
        [
            "`a`.`b`:`c`.`d`",
            "`a`:`x`",
            "`c`:`y`",
            "`Ü`.`t``1`:`v`.`w`"
        ]
    );
    assert_eq!(
        hex::encode(router.fingerprint()),
        "ba2626256976efb9b206ec6e691daecb77785d6fe08f8417bc2a3fdff9986d28"
    );

    for (spec, expected) in [
        (
            "a-b:c",
            "invalid rename rule 1 \"a-b:c\": invalid source: character '-' at byte 1 must be inside backticks",
        ),
        (
            "a:b:c",
            "invalid rename rule 1 \"a:b:c\": unexpected character ':' at byte 3",
        ),
        (
            "a:b'",
            "invalid rename rule 1 \"a:b'\": invalid target: character '\\'' at byte 3 must be inside backticks",
        ),
        (
            "a:b\"",
            "invalid rename rule 1 \"a:b\\\"\": invalid target: character '\"' at byte 3 must be inside backticks",
        ),
        (
            "é\u{a0}x:y",
            "invalid rename rule 1 \"é\\u00a0x:y\": expected ':' at byte 4",
        ),
        (
            "`a`.`b\u{3000}`:c.d",
            "invalid rename rule 1 \"`a`.`b\\u3000`:c.d\": invalid source: identifier must not end with whitespace",
        ),
    ] {
        assert_eq!(err_text(&[spec]), expected, "{spec:?}");
    }
    // NEL is a space; a soft hyphen and a non-ASCII letter are identifier
    // runes.
    for spec in ["a\u{85}:b", "a\u{ad}:b", "é:b"] {
        parse(&[spec]).unwrap();
    }
    assert_eq!(
        err_text(&["Ü:x", "ü:y"]),
        "rename rules 1 and 2 have duplicate source `ü`"
    );
}
