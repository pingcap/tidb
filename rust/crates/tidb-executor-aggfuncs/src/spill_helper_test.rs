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

//! Go `pkg/executor/aggfuncs/spill_helper_test.go`'s
//! `TestPartialResult4DistinctAgg` (ea373a0d839): each distinct, variance,
//! percentile and vector partial result survives a spill round trip.

use tidb_chunk::chunk::Chunk;
use tidb_datatype::{
    Datum, FieldType, FieldTypeCode, MyDecimal, MySqlDuration, Time, VectorFloat32,
};
use tidb_goruntime::GoString;

use crate::agg_func::{partial, AggFunc, BaseAggFunc, PartialResult};
use crate::spill_serialize_helper::SerializeHelper;

fn base() -> BaseAggFunc {
    BaseAggFunc {
        args: Vec::new(),
        ordinal: 0,
        ret_tp: FieldType::new(FieldTypeCode::Blob),
    }
}

/// Go `getChunk`: one spill column.
fn get_chunk() -> Chunk {
    Chunk::new_chunk_with_capacity(&[FieldType::new(FieldTypeCode::Blob)], 1)
}

/// Go `newAggPartialResult`.
fn new_agg_partial_result(agg_func: &dyn AggFunc) -> PartialResult {
    let (pr, mem_delta) = agg_func.alloc_partial_result();
    assert!(mem_delta > 0);
    pr
}

/// Go `roundTripAggPartialResult`.
fn round_trip_agg_partial_result(agg_func: &dyn AggFunc, pr: &mut PartialResult) -> PartialResult {
    let mut serialize_helper = SerializeHelper::new();
    let mut chunk = get_chunk();
    agg_func.serialize_partial_result(pr, &mut chunk, &mut serialize_helper);
    let (mut restored, mem_delta) = agg_func.deserialize_partial_result(&chunk);
    drop(chunk);
    assert_eq!(restored.len(), 1);
    assert!(mem_delta > 0);
    restored.pop().unwrap()
}

fn sorted<T: PartialOrd + Clone>(values: impl Iterator<Item = T>) -> Vec<T> {
    let mut values: Vec<T> = values.collect();
    values.sort_by(|a, b| a.partial_cmp(b).unwrap());
    values
}

fn long_str(fill: u8) -> GoString {
    GoString::from(vec![fill; 4096])
}

macro_rules! round_trip_set {
    ($agg:expr, $pr:ty, [$($val:expr),*], |$set:ident| $contents:expr) => {{
        let agg_func = $agg;
        let mut pr = new_agg_partial_result(&agg_func);
        $( partial::<$pr>(&mut pr).val_set.insert($val); )*
        let mut restored = round_trip_agg_partial_result(&agg_func, &mut pr);
        let before = { let $set = &partial::<$pr>(&mut pr).val_set; $contents };
        let after = { let $set = &partial::<$pr>(&mut restored).val_set; $contents };
        assert_eq!(before, after);
    }};
}

#[test]
fn test_partial_result_4_distinct_agg() {
    use crate::func_count_distinct::*;
    // count int / count duration
    round_trip_set!(
        CountPartialWithDistinct4Int(BaseCountDistinct4Int(BaseCountDistinct { base: base() })),
        PartialResult4CountDistinctInt,
        [1, -2],
        |s| sorted(s.iter().copied())
    );
    round_trip_set!(
        CountPartialWithDistinct4Duration(BaseCountDistinct4Duration(BaseCountDistinct {
            base: base()
        })),
        PartialResult4CountDistinctInt,
        [123, -456],
        |s| sorted(s.iter().copied())
    );
    // count real
    round_trip_set!(
        CountPartialWithDistinct4Real(BaseCountDistinct4Real(BaseCountDistinct { base: base() })),
        PartialResult4CountDistinctReal,
        [1.25, -2.5],
        |s| sorted(s.iter())
    );
    // count decimal / string / multi args
    round_trip_set!(
        CountPartialWithDistinct4Decimal(BaseCountDistinct4Decimal(BaseCountDistinct {
            base: base()
        })),
        PartialResult4CountDistinctString,
        [
            GoString::from("decimal-key"),
            GoString::from(vec![0, 1, 2, b'x'])
        ],
        |s| sorted(s.iter().map(|v| v.as_bytes().to_vec()))
    );
    round_trip_set!(
        CountPartialWithDistinct4String(BaseCountDistinct4String(BaseCountDistinct {
            base: base()
        })),
        PartialResult4CountDistinctString,
        [GoString::from(""), long_str(b'a')],
        |s| sorted(s.iter().map(|v| v.as_bytes().to_vec()))
    );
    round_trip_set!(
        CountPartialWithDistinct(BaseCountDistinct4MultiArgs(BaseCountDistinct {
            base: base()
        })),
        PartialResult4CountDistinctString,
        [GoString::from("arg1\x00arg2"), long_str(b'b')],
        |s| sorted(s.iter().map(|v| v.as_bytes().to_vec()))
    );

    // approx count distinct
    {
        let agg_func = ApproxCountDistinctOriginal(BaseApproxCountDistinct { base: base() });
        let mut pr = new_agg_partial_result(&agg_func);
        for val in [0, 1, 2, 1, 1024, (1u64 << 32) - 1] {
            partial::<crate::approx_count_distinct::PartialResult4ApproxCountDistinct>(&mut pr)
                .insert_hash64(val);
        }
        let mut restored = round_trip_agg_partial_result(&agg_func, &mut pr);
        let approx =
            partial::<crate::approx_count_distinct::PartialResult4ApproxCountDistinct>(&mut pr)
                .clone();
        let restored_approx = partial::<
            crate::approx_count_distinct::PartialResult4ApproxCountDistinct,
        >(&mut restored);
        assert_eq!(approx.serialize(), restored_approx.serialize());
        assert_eq!(approx.fixed_size(), restored_approx.fixed_size());
    }

    // avg / sum decimal
    let dec = |v: i64| Box::new(MyDecimal::from_int(v));
    // (the macro takes one value per insert; decimal maps insert pairs)
    for (agg_func, pairs) in [
        (
            Box::new(crate::func_avg::AvgPartial4DistinctDecimal(
                crate::func_avg::BaseAvgDistinct4Decimal { base: base() },
            )) as Box<dyn AggFunc>,
            true,
        ),
        (
            Box::new(crate::func_sum::Sum4PartialDistinct4Decimal(
                crate::func_sum::BaseSumDistinct4Decimal { base: base() },
            )),
            false,
        ),
    ] {
        let mut pr = new_agg_partial_result(agg_func.as_ref());
        let contents = |pr: &mut PartialResult| -> Vec<(Vec<u8>, Vec<u8>)> {
            if pairs {
                sorted(
                    partial::<crate::func_avg::PartialResult4AvgDistinctDecimal>(pr)
                        .val_set
                        .iter()
                        .map(|(k, v)| (k.as_bytes().to_vec(), v.to_raw_bytes().to_vec())),
                )
            } else {
                sorted(
                    partial::<crate::func_sum::PartialResult4SumDistinctDecimal>(pr)
                        .val_set
                        .iter()
                        .map(|(k, v)| (k.as_bytes().to_vec(), v.to_raw_bytes().to_vec())),
                )
            }
        };
        if pairs {
            let p = partial::<crate::func_avg::PartialResult4AvgDistinctDecimal>(&mut pr);
            p.val_set.insert(GoString::from("d1"), dec(10));
            p.val_set.insert(GoString::from("d2"), dec(-20));
        } else {
            let p = partial::<crate::func_sum::PartialResult4SumDistinctDecimal>(&mut pr);
            p.val_set.insert(GoString::from("s1"), dec(100));
            p.val_set.insert(GoString::from("s2"), dec(-200));
        }
        let mut restored = round_trip_agg_partial_result(agg_func.as_ref(), &mut pr);
        assert_eq!(contents(&mut pr), contents(&mut restored));
        assert_eq!(contents(&mut pr).len(), 2);
    }

    // avg / sum / variance float64
    round_trip_set!(
        crate::func_avg::AvgPartial4DistinctFloat64(crate::func_avg::BaseAvgDistinct4Float64 {
            base: base()
        }),
        crate::func_avg::PartialResult4AvgDistinctFloat64,
        [10.5, -20.75],
        |s| sorted(s.iter())
    );
    round_trip_set!(
        crate::func_sum::Sum4PartialDistinctFloat64(crate::func_sum::BaseSumDistinct4Float64 {
            base: base()
        }),
        crate::func_sum::PartialResult4SumDistinctFloat64,
        [100.5, -200.75],
        |s| sorted(s.iter())
    );
    round_trip_set!(
        crate::func_varpop::VarPopOriginal4DistinctFloat64(crate::func_varpop::BaseVarPopAggFunc {
            base: base()
        }),
        crate::func_varpop::PartialResult4VarPopDistinctFloat64,
        [1.5, 3.5],
        |s| sorted(s.iter())
    );

    // sum int64 / uint64 (unsigned values are stored as int64 bit-pattern keys)
    round_trip_set!(
        crate::func_sum_int::SumDistinctInt64(crate::func_sum_int::BaseSumIntAggFunc {
            base: base()
        }),
        crate::func_sum_int::PartialResult4SumDistinctInt64,
        [100, -200],
        |s| sorted(s.iter().copied())
    );
    round_trip_set!(
        crate::func_sum_int::SumDistinctUint64(crate::func_sum_int::BaseSumIntAggFunc {
            base: base()
        }),
        crate::func_sum_int::PartialResult4SumDistinctInt64,
        [100, -1],
        |s| sorted(s.iter().copied())
    );

    // group concat
    {
        use crate::func_group_concat::*;
        let agg_func = GroupPartialConcatDistinct(BaseGroupConcat4String {
            base: base(),
            by_items: Vec::new(),
            sep: b",".to_vec(),
            max_len: 1024,
            truncated: Default::default(),
        });
        let mut pr = new_agg_partial_result(&agg_func);
        let p = partial::<PartialResult4GroupConcatDistinct>(&mut pr);
        p.val_set.insert(GoString::from("k1"), GoString::from("v1"));
        p.val_set.insert(long_str(b'c'), long_str(b'd'));
        let mut restored = round_trip_agg_partial_result(&agg_func, &mut pr);
        let contents = |pr: &mut PartialResult| {
            sorted(
                partial::<PartialResult4GroupConcatDistinct>(pr)
                    .val_set
                    .iter()
                    .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec())),
            )
        };
        assert_eq!(contents(&mut pr), contents(&mut restored));
        assert!(partial::<PartialResult4GroupConcatDistinct>(&mut restored)
            .vals_buf
            .is_empty());
    }

    // non-distinct variance
    {
        use crate::func_varpop::{BaseVarPopAggFunc, PartialResult4VarPopFloat64};
        let functions: [Box<dyn AggFunc>; 4] = [
            Box::new(crate::func_varpop::VarPop4Float64(BaseVarPopAggFunc {
                base: base(),
            })),
            Box::new(crate::func_varsamp::VarSamp4Float64(BaseVarPopAggFunc {
                base: base(),
            })),
            Box::new(crate::func_stddevpop::StdDevPop4Float64(
                BaseVarPopAggFunc { base: base() },
            )),
            Box::new(crate::func_stddevsamp::StddevSamp4Float64(
                BaseVarPopAggFunc { base: base() },
            )),
        ];
        for agg_func in functions {
            let mut pr = new_agg_partial_result(agg_func.as_ref());
            *partial::<PartialResult4VarPopFloat64>(&mut pr) = PartialResult4VarPopFloat64 {
                count: 3,
                sum: 7.5,
                variance: 4.25,
            };
            let mut restored = round_trip_agg_partial_result(agg_func.as_ref(), &mut pr);
            let r = *partial::<PartialResult4VarPopFloat64>(&mut restored);
            assert_eq!((r.count, r.sum, r.variance), (3, 7.5, 4.25));
        }
    }
}

#[test]
fn test_partial_result_4_distinct_agg_percentile() {
    use crate::func_percentile::*;
    let base_percentile = || BasePercentile {
        percent: 50,
        base: base(),
    };

    // no state
    {
        let agg_func = PercentileNull(base_percentile());
        let mut chk = get_chunk();
        let mut pr: PartialResult = Box::new(());
        agg_func.serialize_partial_result(&mut pr, &mut chk, &mut SerializeHelper::new());
        let (mut restored, mem_delta) = agg_func.deserialize_partial_result(&chk);
        assert_eq!(restored.len(), 1);
        assert_eq!(mem_delta, 0);
        let ctx = tidb_exprctx::context::NoColumns;
        let mut dst: PartialResult = Box::new(());
        assert_eq!(
            agg_func
                .merge_partial_result(&ctx, &mut restored[0], &mut dst)
                .unwrap(),
            0
        );
    }

    macro_rules! percentile_round_trip {
        ($agg:ident, $val:ty, $values:expr, |$v:ident| $key:expr) => {{
            let agg_func = $agg(base_percentile());
            let mut pr = new_agg_partial_result(&agg_func);
            *partial::<Vec<$val>>(&mut pr) = $values;
            let mut restored = round_trip_agg_partial_result(&agg_func, &mut pr);
            let key = |values: &Vec<$val>| values.iter().map(|$v| $key).collect::<Vec<_>>();
            assert_eq!(
                key(partial::<Vec<$val>>(&mut pr)),
                key(partial::<Vec<$val>>(&mut restored))
            );
        }};
    }
    percentile_round_trip!(PercentileOriginal4Int, i64, vec![-3, 0, 10], |v| *v);
    percentile_round_trip!(PercentileOriginal4Real, f64, vec![-1.5, 2.25], |v| v
        .to_bits());
    percentile_round_trip!(
        PercentileOriginal4Decimal,
        MyDecimal,
        vec![MyDecimal::from_int(-2), MyDecimal::from_int(11)],
        |v| v.to_raw_bytes()
    );
    percentile_round_trip!(
        PercentileOriginal4Time,
        Time,
        vec![
            Time::from_go_raw_like_go(0x1977_7a00_0000_0000),
            Time::from_go_raw_like_go(0x1977_8c00_0000_0000)
        ],
        |v| v.go_raw()
    );
    percentile_round_trip!(
        PercentileOriginal4Duration,
        MySqlDuration,
        vec![
            MySqlDuration::from_nanoseconds(-123, 2).unwrap(),
            MySqlDuration::from_nanoseconds(456, 4).unwrap()
        ],
        |v| (v.nanoseconds(), v.fsp())
    );
}

#[test]
fn test_partial_result_4_distinct_agg_vector() {
    let vector = VectorFloat32::must_create(vec![-1.5, 0.0, 2.25]);
    let mut expected = Vec::new();
    vector.serialize_to(&mut expected);
    let encoded = |value: &Option<Datum>| match value {
        Some(Datum::VectorFloat32(v)) => {
            let mut out = Vec::new();
            v.serialize_to(&mut out);
            out
        }
        other => panic!("not a vector: {other:?}"),
    };

    // first row
    {
        use crate::func_first_row::{FirstRow, FirstRowKind, PartialResult4FirstRow};
        let agg_func = FirstRow {
            base: base(),
            kind: FirstRowKind::VectorFloat32,
        };
        let mut pr = new_agg_partial_result(&agg_func);
        *partial::<PartialResult4FirstRow>(&mut pr) = PartialResult4FirstRow {
            is_null: false,
            got_first_row: true,
            val: Some(Datum::VectorFloat32(vector.clone())),
        };
        let mut restored = round_trip_agg_partial_result(&agg_func, &mut pr);
        let r = partial::<PartialResult4FirstRow>(&mut restored);
        assert_eq!((r.is_null, r.got_first_row), (false, true));
        assert_eq!(encoded(&r.val), expected);
    }

    // max min
    {
        use crate::func_max_min::{MaxMin, MaxMinKind, PartialResult4MaxMin};
        let agg_func = MaxMin {
            base: base(),
            is_max: true,
            kind: MaxMinKind::VectorFloat32,
            collation: tidb_charset::Collation::DEFAULT,
        };
        let mut pr = new_agg_partial_result(&agg_func);
        partial::<PartialResult4MaxMin>(&mut pr).val = Some(Datum::VectorFloat32(vector.clone()));
        let mut restored = round_trip_agg_partial_result(&agg_func, &mut pr);
        assert_eq!(
            encoded(&partial::<PartialResult4MaxMin>(&mut restored).val),
            expected
        );
    }
}

/// Go `deserializePartialResult4CountDistinctString`: a restored key charges
/// the set's growth plus the key's bytes, as the update does.
#[test]
fn count_distinct_string_spill_charges_key_bytes() {
    use crate::func_count_distinct::*;
    let agg_func = CountPartialWithDistinct4String(BaseCountDistinct4String(BaseCountDistinct {
        base: base(),
    }));
    let keys = [GoString::from("abc"), long_str(b'z')];
    let mut pr = new_agg_partial_result(&agg_func);
    for key in &keys {
        partial::<PartialResult4CountDistinctString>(&mut pr)
            .val_set
            .insert(key.clone());
    }
    let mut chunk = get_chunk();
    agg_func.serialize_partial_result(&mut pr, &mut chunk, &mut SerializeHelper::new());
    let (_, mem_delta) = agg_func.deserialize_partial_result(&chunk);

    let (mut fresh, mut expected) = agg_func.alloc_partial_result();
    for key in &keys {
        expected += partial::<PartialResult4CountDistinctString>(&mut fresh)
            .val_set
            .insert(key.clone())
            + key.len() as i64;
    }
    assert_eq!(mem_delta, expected);
}
