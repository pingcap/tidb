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

//! Go `pkg/statistics/merge_global_types_test.go` (a17d9ca1220): the
//! merge's two streams -- partition TopN keyed by encoded bytes and
//! histogram buckets keyed by bound Datums -- agree on ordering and on
//! rebuilding a value for every column type a histogram carries.
//! `varchar_general_ci` (a collation sort-key bound) and Go's type-matrix
//! coverage check over `types.TypeStr` are not ported.

use std::collections::HashMap;

use chrono::Utc;
use tidb_charset::Collation;
use tidb_datatype::{
    BinaryLiteral, BinaryLiteralWidth, CoreTime, Datum, Decimal, FieldType, FieldTypeCode,
    MySqlDuration, MysqlEnum, MysqlSet, Time, TimeType,
};
use tidb_sqlkiller::SqlKiller;
use tidb_stats::histogram::{merge_part_top_n_and_hist_to_global, Histogram};
use tidb_stats::TopN;

/// Go `typeCase`: a field type and two values in histogram order.
struct TypeCase {
    name: String,
    ft: FieldType,
    lo: Datum,
    hi: Datum,
}

fn ft_of(code: FieldTypeCode, modify: impl FnOnce(&mut FieldType)) -> FieldType {
    let mut ft = FieldType::new(code);
    modify(&mut ft);
    ft
}

fn bin(ft: FieldType, charset: &str) -> FieldType {
    ft.with_charset_name(charset).with_collation_name("binary")
}

fn time_d(y: u16, m: u8, d: u8, tp: TimeType) -> Datum {
    Datum::Time(Time::new(CoreTime::from_date(y, m, d, 0, 0, 0, 0), tp, 0).unwrap())
}

fn bit_d(v: u64, byte_size: u8) -> Datum {
    Datum::Bit(BinaryLiteral::from_uint(
        v,
        Some(BinaryLiteralWidth::try_from(byte_size).unwrap()),
    ))
}

fn str_d(s: &str) -> Datum {
    Datum::new_collation_string_datum(s.as_bytes().to_vec(), Collation::Binary)
}

/// Go `typeCases` (less `varchar_general_ci`).
fn type_cases() -> Vec<TypeCase> {
    let mut cases = Vec::new();
    for (name, code) in [
        ("bool_tinyint", FieldTypeCode::Tiny),
        ("smallint", FieldTypeCode::Short),
        ("mediumint", FieldTypeCode::Int24),
        ("int", FieldTypeCode::Long),
        ("bigint", FieldTypeCode::LongLong),
    ] {
        cases.push(TypeCase {
            name: format!("{name}_signed"),
            ft: FieldType::new(code),
            lo: Datum::Int(-3),
            hi: Datum::Int(7),
        });
        cases.push(TypeCase {
            name: format!("{name}_unsigned"),
            ft: ft_of(code, |ft| {
                ft.add_flags(tidb_datatype::FieldTypeFlags::UNSIGNED)
            }),
            lo: Datum::UInt(3),
            hi: Datum::UInt(7),
        });
    }
    let decimal = |v: i64| Datum::Decimal(Decimal::from_int(v));
    let mut more = vec![
        TypeCase {
            name: "year".into(),
            ft: FieldType::new(FieldTypeCode::Year),
            lo: Datum::Int(2001),
            hi: Datum::Int(2020),
        },
        TypeCase {
            name: "float".into(),
            ft: FieldType::new(FieldTypeCode::Float),
            lo: Datum::Float32(-1.5),
            hi: Datum::Float32(2.5),
        },
        TypeCase {
            name: "double".into(),
            ft: FieldType::new(FieldTypeCode::Double),
            lo: Datum::Real(-1.5),
            hi: Datum::Real(2.5),
        },
        TypeCase {
            name: "decimal".into(),
            ft: ft_of(FieldTypeCode::NewDecimal, |ft| {
                ft.set_flen(10);
                ft.set_decimal(0);
            }),
            lo: decimal(-3),
            hi: decimal(7),
        },
    ];
    for (name, code, charset, bytes) in [
        ("varchar_bin", FieldTypeCode::Varchar, "utf8mb4", false),
        ("blob", FieldTypeCode::Blob, "binary", true),
        ("char", FieldTypeCode::String, "utf8mb4", false),
        ("var_string", FieldTypeCode::VarString, "utf8mb4", false),
        ("tinyblob", FieldTypeCode::TinyBlob, "binary", true),
        ("mediumblob", FieldTypeCode::MediumBlob, "binary", true),
        ("longblob", FieldTypeCode::LongBlob, "binary", true),
    ] {
        let (lo, hi) = if bytes {
            (Datum::Bytes(b"aaa".to_vec()), Datum::Bytes(b"zzz".to_vec()))
        } else {
            (str_d("aaa"), str_d("zzz"))
        };
        more.push(TypeCase {
            name: name.into(),
            ft: bin(FieldType::new(code), charset),
            lo,
            hi,
        });
    }
    // ENUM/SET encode by numeric value but compare by name.
    more.push(TypeCase {
        name: "enum".into(),
        ft: FieldType::new(FieldTypeCode::Enum).with_elems(["z", "a"]),
        lo: Datum::Enum(MysqlEnum::new("a", 2), Collation::Utf8Mb4Bin),
        hi: Datum::Enum(MysqlEnum::new("z", 1), Collation::Utf8Mb4Bin),
    });
    more.push(TypeCase {
        name: "set".into(),
        ft: FieldType::new(FieldTypeCode::Set).with_elems(["z", "a"]),
        lo: Datum::Set(MysqlSet::new("a", 2), Collation::Utf8Mb4Bin),
        hi: Datum::Set(MysqlSet::new("z", 1), Collation::Utf8Mb4Bin),
    });
    let bit16 = || ft_of(FieldTypeCode::Bit, |ft| ft.set_flen(16));
    more.push(TypeCase {
        name: "bit".into(),
        ft: bit16(),
        lo: bit_d(1, 2),
        hi: bit_d(2, 2),
    });
    // BIT compares on the literal with leading zeros trimmed, so 256 sorts
    // before 2 although the encoded key orders them numerically.
    more.push(TypeCase {
        name: "bit_multibyte".into(),
        ft: bit16(),
        lo: bit_d(256, 2),
        hi: bit_d(2, 2),
    });
    for (name, code, tp) in [
        ("date", FieldTypeCode::Date, TimeType::Date),
        ("datetime", FieldTypeCode::Datetime, TimeType::DateTime),
        ("timestamp", FieldTypeCode::Timestamp, TimeType::Timestamp),
    ] {
        more.push(TypeCase {
            name: name.into(),
            ft: FieldType::new(code),
            lo: time_d(2001, 1, 1, tp),
            hi: time_d(2020, 6, 6, tp),
        });
    }
    more.push(TypeCase {
        name: "duration".into(),
        ft: FieldType::new(FieldTypeCode::Duration),
        lo: Datum::Duration(MySqlDuration::from_nanoseconds(3_600_000_000_000, 0).unwrap()),
        hi: Datum::Duration(MySqlDuration::from_nanoseconds(5 * 3_600_000_000_000, 0).unwrap()),
    });
    cases.extend(more);
    cases
}

fn enc(d: &Datum) -> Vec<u8> {
    tidb_codec::encode_key(std::slice::from_ref(d)).unwrap()
}

/// Go `assertHistogramOrder`.
fn assert_histogram_order(tc: &TypeCase) {
    assert_eq!(
        tc.lo.compare(&tc.hi, Collation::Binary).unwrap(),
        std::cmp::Ordering::Less,
        "{}: fixture lo must sort before hi",
        tc.name
    );
}

fn merge(
    top_ns: &[TopN],
    hists: &[Histogram],
    ft: &FieldType,
    num_top_n: u32,
    exp: i64,
    is_index: bool,
) -> (Option<TopN>, Histogram) {
    let killer = SqlKiller::default();
    let top_n_refs: Vec<_> = top_ns.iter().map(Some).collect();
    let hist_refs: Vec<_> = hists.iter().map(Some).collect();
    merge_part_top_n_and_hist_to_global(
        Some(&Utc),
        &killer,
        &top_n_refs,
        &hist_refs,
        ft,
        num_top_n,
        exp,
        is_index,
    )
    .unwrap()
}

/// Go `TestMergeRebuildsNonPromotedTopNAcrossTypes`: a TopN value that
/// loses the global slot is rebuilt into a virtual histogram.
#[test]
fn test_merge_rebuilds_non_promoted_top_n_across_types() {
    for tc in type_cases() {
        let mut p0_top_n = TopN::new(1);
        p0_top_n.append(&enc(&tc.lo), 5);
        let p0_hist = Histogram::new(1, 1, 0, 0, &tc.ft, 32, 0);
        let mut p1_hist = Histogram::new(1, 1, 0, 0, &tc.ft, 32, 0);
        p1_hist.append_bucket(tc.hi.clone(), tc.hi.clone(), 10, 10);
        let (g_top_n, g_hist) = merge(
            &[p0_top_n, TopN::new(0)],
            &[p0_hist, p1_hist],
            &tc.ft,
            1,
            2,
            false,
        );
        let mut total = g_hist.buckets.last().map_or(0, |bucket| bucket.count);
        if let Some(top_n) = &g_top_n {
            total += top_n.total_count() as i64;
        }
        assert_eq!(total, 15, "{}: all 15 rows must survive the merge", tc.name);
    }
}

/// Go `TestMergeIndexPathAcrossTypes`: bounds and TopN keys are the same
/// encoded bytes on the index path.
#[test]
fn test_merge_index_path_across_types() {
    let blob = FieldType::new(FieldTypeCode::Blob);
    for tc in type_cases()
        .into_iter()
        .filter(|tc| tc.name == "int_signed" || tc.name == "enum")
    {
        let (mut lo, mut hi) = (enc(&tc.lo), enc(&tc.hi));
        if lo > hi {
            std::mem::swap(&mut lo, &mut hi);
        }
        let mut p0_top_n = TopN::new(1);
        p0_top_n.append(&lo, 5);
        let p0_hist = Histogram::new(1, 1, 0, 0, &blob, 32, 0);
        let mut p1_hist = Histogram::new(1, 2, 0, 0, &blob, 32, 0);
        p1_hist.append_bucket(Datum::Bytes(lo.clone()), Datum::Bytes(lo.clone()), 3, 3);
        p1_hist.append_bucket(Datum::Bytes(hi.clone()), Datum::Bytes(hi.clone()), 10, 7);
        let (g_top_n, _) = merge(
            &[p0_top_n, TopN::new(0)],
            &[p0_hist, p1_hist],
            &blob,
            3,
            2,
            true,
        );
        let g_top_n = g_top_n.expect("a global TopN");
        let mut by_key: HashMap<Vec<u8>, u64> = HashMap::new();
        for m in g_top_n.entries() {
            *by_key.entry(m.encoded.clone()).or_default() += m.count;
        }
        assert_eq!(
            g_top_n.entries().len(),
            by_key.len(),
            "{}: value must not occupy two TopN slots",
            tc.name
        );
        assert_eq!(
            by_key[&lo], 8,
            "{}: shared value must aggregate 5 + 3",
            tc.name
        );
    }
}

/// Go `TestMergeAggregatesBothValuesAcrossTypes`: both values in one
/// partition's TopN and as the other's bucket uppers; the streams must
/// agree on order.
#[test]
fn test_merge_aggregates_both_values_across_types() {
    for tc in type_cases() {
        assert_histogram_order(&tc);
        let (lo_enc, hi_enc) = (enc(&tc.lo), enc(&tc.hi));
        let mut p0_top_n = TopN::new(2);
        p0_top_n.append(&lo_enc, 5);
        p0_top_n.append(&hi_enc, 4);
        p0_top_n.sort();
        let p0_hist = Histogram::new(1, 2, 0, 0, &tc.ft, 32, 0);
        let mut p1_hist = Histogram::new(1, 2, 0, 0, &tc.ft, 32, 0);
        p1_hist.append_bucket(tc.lo.clone(), tc.lo.clone(), 3, 3);
        p1_hist.append_bucket(tc.hi.clone(), tc.hi.clone(), 10, 7);
        let (g_top_n, _) = merge(
            &[p0_top_n, TopN::new(0)],
            &[p0_hist, p1_hist],
            &tc.ft,
            4,
            2,
            false,
        );
        let g_top_n = g_top_n.unwrap_or_else(|| panic!("{}: a global TopN", tc.name));
        let mut by_key: HashMap<Vec<u8>, u64> = HashMap::new();
        for m in g_top_n.entries() {
            *by_key.entry(m.encoded.clone()).or_default() += m.count;
        }
        assert_eq!(
            g_top_n.entries().len(),
            by_key.len(),
            "{}: no value may occupy two TopN slots; got {:?}",
            tc.name,
            g_top_n.entries()
        );
        assert_eq!(
            by_key.get(&lo_enc).copied(),
            Some(8),
            "{}: lo must aggregate 5 + 3",
            tc.name
        );
        assert_eq!(
            by_key.get(&hi_enc).copied(),
            Some(11),
            "{}: hi must aggregate 4 + 7",
            tc.name
        );
    }
}

/// Go `TestTopNOrderingMatchesDatumOrder`: a type whose encoding orders
/// differently than its Datum comparison must be on `sortTopNEntries`'
/// decoded-value list (ENUM, SET, BIT), and each listed type must show such
/// a pair. Go also probes `GetMinValue`/`GetMaxValue` extremes; the
/// fixture pairs alone exhibit every listed type.
#[test]
fn test_top_n_ordering_matches_datum_order() {
    let ordered_by_datum = [FieldTypeCode::Enum, FieldTypeCode::Set, FieldTypeCode::Bit];
    let mut diverges = std::collections::HashSet::new();
    for tc in type_cases() {
        let datum_less =
            tc.lo.compare(&tc.hi, Collation::Binary).unwrap() == std::cmp::Ordering::Less;
        let encoded_less = enc(&tc.lo) < enc(&tc.hi);
        if datum_less == encoded_less {
            continue;
        }
        let code = tc.ft.code();
        diverges.insert(code);
        assert!(
            ordered_by_datum.contains(&code),
            "{} encodes in a different order than it compares",
            tc.name
        );
    }
    for code in ordered_by_datum {
        assert!(
            diverges.contains(&code),
            "{code:?} is ordered by decoded value but no case shows its encoding disagreeing"
        );
    }
}
