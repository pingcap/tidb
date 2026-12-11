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

//! Go `builtin_masking_test.go`.

/// The value of a test label (`STR:x`, `TIME:x`, ...).
fn value(label: String) -> String {
    match label.split_once(':') {
        Some((kind, value))
            if !kind.is_empty() && kind.bytes().all(|byte| byte.is_ascii_uppercase()) =>
        {
            value.to_owned()
        }
        _ => label,
    }
}

fn chunk_e(expr: &str) -> String {
    value(crate::tests::chunk_e(expr))
}

fn e(expr: &str) -> String {
    value(crate::tests::e(expr))
}

fn is_err(label: &str) -> bool {
    label.contains("Conversion") || label.contains("Err") || label.contains("Incorrect")
}

/// Go `TestMaskFull`.
#[test]
fn test_mask_full() {
    for expr in [e("mask_full('abc')"), chunk_e("mask_full('abc')")] {
        assert_eq!(expr, "XXX");
    }
    assert_eq!(chunk_e("mask_full(date '2020-01-02')"), "1970-01-01");
    assert_eq!(
        chunk_e("mask_full(timestamp '2020-01-02 03:04:05')"),
        "1970-01-01 00:00:00"
    );
    assert_eq!(chunk_e("mask_full(cast('01:01:00' as time))"), "00:00:00");
    assert_eq!(chunk_e("mask_full(cast(123.456 as double))"), "0");
    assert_eq!(chunk_e("mask_full(cast('123.456' as decimal(10,3)))"), "0");
    // One X per rune of a text value, per byte of a binary one.
    assert_eq!(chunk_e("mask_full('中文')"), "XX");
    assert_eq!(chunk_e("mask_full(cast('中文' as binary))"), "XXXXXX");
    assert_eq!(chunk_e("mask_full(null)"), "NULL");
}

/// Go `TestMaskNull`.
#[test]
fn test_mask_null() {
    for expr in [
        "mask_null('abc')",
        "mask_null(123)",
        "mask_null(cast('85000.00' as decimal(10,2)))",
    ] {
        assert_eq!(chunk_e(expr), "NULL", "{expr}");
    }
}

/// Go `TestMaskPartial` and `TestMaskPartialBinaryPadPreservesTextCharacters`.
#[test]
fn test_mask_partial() {
    assert_eq!(chunk_e("mask_partial('abcdef', 1, 2, '*')"), "a***ef");
    assert_eq!(chunk_e("mask_partial('abcdef', 6, 0, '*')"), "abcdef");
    assert_eq!(chunk_e("mask_partial('abcdef', 0, 0, '*')"), "******");
    assert!(is_err(&chunk_e("mask_partial('abcdef', 1, 2, '**')")));
    assert!(is_err(&chunk_e("mask_partial('abcdef', -1, 0, '*')")));
    assert_eq!(
        chunk_e("mask_partial('abcdef', 9223372036854775807, 9223372036854775806, '*')"),
        "abcdef"
    );
    // A non-string input is rejected when the function is built.
    assert!(is_err(&chunk_e("mask_partial(12345, 1, 2, '*')")));
    // A binary pad does not switch a text input to byte masking.
    assert_eq!(
        chunk_e("mask_partial('中文字', 1, 1, cast('*' as binary))"),
        "中*字"
    );
    assert_eq!(
        chunk_e("mask_partial('中文甲乙', 1, 1, cast('*' as binary))"),
        "中**乙"
    );
    assert_eq!(
        chunk_e("mask_partial(cast('abcdef' as binary), 1, 1, cast('*' as binary))"),
        "a****f"
    );
}

/// Go `TestMaskDate`.
#[test]
fn test_mask_date() {
    assert_eq!(
        chunk_e("mask_date(date '2019-12-30', '2020-01-02')"),
        "2020-01-02"
    );
    assert_eq!(
        chunk_e("mask_date(timestamp '2019-12-30 11:22:33', '2020-01-02')"),
        "2020-01-02 00:00:00"
    );
    assert_eq!(
        chunk_e("mask_date(date '2019-12-30', 'Y-01-01')"),
        "2019-01-01"
    );
    assert_eq!(
        chunk_e("mask_date(date '2019-12-30', 'Y-M-D')"),
        "2019-12-30"
    );
    assert_eq!(
        chunk_e("mask_date(timestamp '2019-12-30 11:22:33', 'Y-06-15')"),
        "2019-06-15 00:00:00"
    );
    assert_eq!(
        chunk_e("mask_date(timestamp '2019-12-30 11:22:33', '2020-1-2')"),
        "2020-01-02 00:00:00"
    );
    assert!(is_err(&chunk_e(
        "mask_date(timestamp '2019-12-30 11:22:33', 'Y-13-01')"
    )));
    assert!(is_err(&chunk_e(
        "mask_date(timestamp '2019-12-30 11:22:33', 'Y-1x-01')"
    )));
}
