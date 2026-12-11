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

//! Go `pkg/statistics/merge_global_test.go` and `merge_global_cases_test.go`
//! (a17d9ca1220, eca4674a6f6): `MergePartTopNAndHistToGlobal` over
//! declarative cases, structural invariants on every case, and the
//! optimizer's estimates from the merged stats. Go's statistics_test
//! package reaches the cardinality estimator, so the port lives beside the
//! planner's cardinality tests.

use chrono::Utc;
use tidb_charset::Collation;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};
use tidb_planner_cardinality::row_count_estimator::{
    get_column_row_count, get_index_row_count_for_stats_v2, ColumnRange, EstimatorOptions,
};
use tidb_planner_property::stats_info::IndexRowCounts;
use tidb_ranger::Range;
use tidb_sqlkiller::{KillSignal, SqlKiller};
use tidb_stats::histogram::{merge_part_top_n_and_hist_to_global, Histogram};
use tidb_stats::TopN;

/// Go `datum`: an int or a string value.
#[derive(Clone, Debug)]
enum D {
    I(i64),
    S(&'static str),
}

fn di(v: i64) -> D {
    D::I(v)
}

fn ds(v: &'static str) -> D {
    D::S(v)
}

impl D {
    fn to_datum(&self) -> Datum {
        match self {
            D::I(v) => Datum::Int(*v),
            D::S(v) => Datum::new_string_datum(v.as_bytes().to_vec()),
        }
    }
}

/// Go `bucketSpec`: `mass` is the per-bucket count, not cumulative.
#[derive(Clone, Debug)]
struct BucketSpec {
    lo: D,
    up: D,
    mass: i64,
    repeat: i64,
}

fn b(lo: D, up: D, mass: i64, repeat: i64) -> BucketSpec {
    BucketSpec {
        lo,
        up,
        mass,
        repeat,
    }
}

/// Go `topnSpec`.
#[derive(Clone, Debug)]
struct TopnSpec {
    val: D,
    count: u64,
}

fn t(val: D, count: u64) -> TopnSpec {
    TopnSpec { val, count }
}

/// Go `partSpec`.
#[derive(Clone, Debug, Default)]
struct PartSpec {
    top_n: Vec<TopnSpec>,
    hist: Vec<BucketSpec>,
}

fn hist_part(hist: Vec<BucketSpec>) -> PartSpec {
    PartSpec {
        top_n: Vec::new(),
        hist,
    }
}

type Extra = fn(&Histogram, Option<&TopN>);
type Estimates = fn(&Estimator<'_>);

/// Go `mergeCase`.
#[derive(Default)]
struct MergeCase {
    name: &'static str,
    parts: Vec<PartSpec>,
    num_top_n: u32,
    exp_buckets: i64,
    is_index: bool,
    col_tp: Option<FieldTypeCode>,
    pre_kill: bool,
    want_top_n: Option<Vec<TopnSpec>>,
    want_buckets: Option<Vec<BucketSpec>>,
    want_err_sub: Option<&'static str>,
    extra: Option<Extra>,
    global_ndv: i64,
    estimates: Option<Estimates>,
}

/// Go `newCaseFieldType`.
fn new_case_field_type(tp: Option<FieldTypeCode>, is_index: bool) -> FieldType {
    if is_index {
        return FieldType::new(FieldTypeCode::Blob);
    }
    FieldType::new(tp.unwrap_or(FieldTypeCode::Long))
}

/// Go `encodeDatum`.
fn encode_datum(d: &D) -> Vec<u8> {
    tidb_codec::encode_key(&[d.to_datum()]).expect("key encodes")
}

/// Go `boundDatum`.
fn bound_datum(d: &D, is_index: bool) -> Datum {
    if is_index {
        Datum::Bytes(encode_datum(d))
    } else {
        d.to_datum()
    }
}

/// Go `buildInputs`.
fn build_inputs(tc: &MergeCase) -> (Vec<TopN>, Vec<Histogram>, FieldType) {
    let tp = new_case_field_type(tc.col_tp, tc.is_index);
    let mut top_ns = Vec::with_capacity(tc.parts.len());
    let mut hists = Vec::with_capacity(tc.parts.len());
    for ps in &tc.parts {
        let mut tn = TopN::new(ps.top_n.len());
        for e in &ps.top_n {
            tn.append(&encode_datum(&e.val), e.count);
        }
        top_ns.push(tn);
        let mut h = Histogram::new(1, 0, 0, 0, &tp, 32, 0);
        let mut cum = 0;
        for bs in &ps.hist {
            cum += bs.mass;
            h.append_bucket(
                bound_datum(&bs.lo, tc.is_index),
                bound_datum(&bs.up, tc.is_index),
                cum,
                bs.repeat,
            );
        }
        hists.push(h);
    }
    (top_ns, hists, tp)
}

fn merge(tc: &MergeCase, killer: &SqlKiller) -> Result<(Option<TopN>, Histogram), String> {
    let (top_ns, hists, tp) = build_inputs(tc);
    let top_n_refs: Vec<_> = top_ns.iter().map(Some).collect();
    let hist_refs: Vec<_> = hists.iter().map(Some).collect();
    merge_part_top_n_and_hist_to_global(
        Some(&Utc),
        killer,
        &top_n_refs,
        &hist_refs,
        &tp,
        tc.num_top_n,
        tc.exp_buckets,
        tc.is_index,
    )
    .map_err(|error| error.to_string())
}

/// Go `runMergeCase`.
fn run_merge_case(tc: &MergeCase) {
    let killer = SqlKiller::default();
    if tc.pre_kill {
        killer.send_kill_signal(KillSignal::QueryInterrupted);
    }
    let result = merge(tc, &killer);
    if let Some(sub) = tc.want_err_sub {
        let error = result.expect_err(tc.name);
        assert!(error.contains(sub), "{}: {error}", tc.name);
        return;
    }
    let (g_top_n, g_hist) = result.unwrap_or_else(|error| panic!("{}: {error}", tc.name));
    assert_invariants(tc, &g_hist, g_top_n.as_ref());
    if let Some(want) = &tc.want_top_n {
        assert_top_n(tc.name, want, g_top_n.as_ref());
    }
    if let Some(want) = &tc.want_buckets {
        assert_buckets(tc.name, want, &g_hist, tc.is_index);
    }
    if let Some(extra) = tc.extra {
        extra(&g_hist, g_top_n.as_ref());
    }
    if let Some(estimates) = tc.estimates {
        estimates(&Estimator::new(tc, &g_hist, g_top_n.as_ref()));
    }
}

fn cmp(a: &Datum, b: &Datum) -> std::cmp::Ordering {
    a.compare(b, Collation::Binary).expect("bounds compare")
}

/// Go `assertInvariants`.
fn assert_invariants(tc: &MergeCase, hist: &Histogram, top_n: Option<&TopN>) {
    let name = tc.name;
    let masses = bucket_masses(hist);
    for i in 0..hist.len() {
        assert_ne!(
            cmp(hist.get_lower(i), hist.get_upper(i)),
            std::cmp::Ordering::Greater,
            "{name}: bucket {i} has inverted bounds"
        );
        assert!(
            masses[i] > 0,
            "{name}: bucket {i} has zero mass (ghost bucket); masses={masses:?}"
        );
    }
    for i in 1..hist.len() {
        assert!(
            hist.buckets[i].count >= hist.buckets[i - 1].count,
            "{name}: bucket {i} cumulative regressed"
        );
        assert_ne!(
            cmp(hist.get_lower(i), hist.get_upper(i - 1)),
            std::cmp::Ordering::Less,
            "{name}: bucket {i} lower below previous upper (overlap)"
        );
    }
    let want_total = total_input_rows(tc);
    let mut got = hist.buckets.last().map_or(0, |bucket| bucket.count);
    if let Some(top_n) = top_n {
        got += top_n.entries().iter().map(|m| m.count as i64).sum::<i64>();
    }
    assert_eq!(want_total, got, "{name}: total rows must be preserved");
    assert!(
        hist.len() as i64 <= tc.exp_buckets,
        "{name}: bucket count {} exceeds expBuckets={}",
        hist.len(),
        tc.exp_buckets
    );
    if let Some(top_n) = top_n {
        let entries = top_n.entries();
        assert!(
            entries.len() as u32 <= tc.num_top_n,
            "{name}: global TopN size exceeds numTopN"
        );
        for i in 1..entries.len() {
            assert!(
                entries[i - 1].encoded <= entries[i].encoded,
                "{name}: global TopN must be sorted by encoded"
            );
        }
        let top_n_set: std::collections::HashSet<&[u8]> =
            entries.iter().map(|m| m.encoded.as_slice()).collect();
        for i in 0..hist.len() {
            let upper = hist.get_upper(i);
            let enc = if tc.is_index {
                match upper {
                    Datum::Bytes(bytes) => bytes.clone(),
                    other => panic!("index upper is bytes: {other:?}"),
                }
            } else {
                tidb_codec::encode_key(std::slice::from_ref(upper)).unwrap()
            };
            if top_n_set.contains(enc.as_slice()) {
                assert_eq!(
                    hist.buckets[i].repeat, 0,
                    "{name}: bucket {i} upper matches a global TopN value; Repeat must be 0"
                );
            }
        }
    }
}

/// Go `totalInputRows`.
fn total_input_rows(tc: &MergeCase) -> i64 {
    tc.parts
        .iter()
        .map(|p| {
            p.top_n.iter().map(|e| e.count as i64).sum::<i64>()
                + p.hist.iter().map(|b| b.mass).sum::<i64>()
        })
        .sum()
}

/// Go `assertTopN`.
fn assert_top_n(name: &str, want: &[TopnSpec], got: Option<&TopN>) {
    let got = got.unwrap_or_else(|| panic!("{name}: expected non-nil global TopN"));
    assert_eq!(
        want.len(),
        got.entries().len(),
        "{name}: global TopN size mismatch; got={:?}",
        got.entries()
    );
    for (i, w) in want.iter().enumerate() {
        assert_eq!(
            encode_datum(&w.val),
            got.entries()[i].encoded,
            "{name}: global TopN entry {i} encoded mismatch"
        );
        assert_eq!(
            w.count,
            got.entries()[i].count,
            "{name}: global TopN entry {i} count mismatch"
        );
    }
}

/// Go `assertBuckets`: lower, upper and cumulative count (bounds only for
/// columns).
fn assert_buckets(name: &str, want: &[BucketSpec], hist: &Histogram, is_index: bool) {
    assert_eq!(
        want.len(),
        hist.len(),
        "{name}: global bucket count mismatch; got {:?}",
        hist.buckets
    );
    let mut cum = 0;
    for (i, w) in want.iter().enumerate() {
        cum += w.mass;
        if !is_index {
            assert_eq!(
                cmp(&w.lo.to_datum(), hist.get_lower(i)),
                std::cmp::Ordering::Equal,
                "{name}: bucket {i} lower mismatch; got {:?}",
                hist.buckets
            );
            assert_eq!(
                cmp(&w.up.to_datum(), hist.get_upper(i)),
                std::cmp::Ordering::Equal,
                "{name}: bucket {i} upper mismatch; got {:?}",
                hist.buckets
            );
        }
        assert_eq!(
            cum, hist.buckets[i].count,
            "{name}: bucket {i} cumulative count mismatch; got {:?}",
            hist.buckets
        );
    }
}

/// Go `bucketMasses`.
fn bucket_masses(h: &Histogram) -> Vec<i64> {
    let mut prev = 0;
    h.buckets
        .iter()
        .map(|bucket| {
            let mass = bucket.count - prev;
            prev = bucket.count;
            mass
        })
        .collect()
}

/// Go `maxOverMin`.
fn max_over_min(masses: &[i64]) -> f64 {
    let (Some(lo), Some(hi)) = (masses.iter().min(), masses.iter().max()) else {
        return 0.0;
    };
    if *lo <= 0 {
        return 0.0;
    }
    *hi as f64 / *lo as f64
}

fn upper_int(hist: &Histogram, i: usize) -> i64 {
    match hist.get_upper(i) {
        Datum::Int(v) => *v,
        other => panic!("int upper: {other:?}"),
    }
}

/// Go `estimator`: the merged stats through the cardinality entry points.
struct Estimator<'a> {
    column: Option<tidb_stats::column::Column>,
    index: Option<tidb_stats::index::Index>,
    rows: i64,
    _marker: std::marker::PhantomData<&'a ()>,
}

impl Estimator<'_> {
    /// Go `newEstimator`: the merge output as column or index stats with
    /// the caller-filled NDV and precomputed scalars.
    fn new(tc: &MergeCase, hist: &Histogram, top_n: Option<&TopN>) -> Self {
        let mut h = hist.clone();
        h.ndv = tc.global_ndv;
        h.pre_calculate_scalar();
        let mut rows = h.buckets.last().map_or(0, |bucket| bucket.count);
        if let Some(top_n) = top_n {
            rows += top_n.total_count() as i64;
        }
        if tc.is_index {
            Self {
                column: None,
                index: Some(tidb_stats::index::Index {
                    histogram: h,
                    top_n: top_n.cloned(),
                    cmsketch: None,
                    stats_version: 2,
                    info: Some(tidb_model::GoShared::new(tidb_model::IndexInfo {
                        id: 1,
                        columns: vec![tidb_model::IndexColumn::default()].into(),
                        ..tidb_model::IndexInfo::default()
                    })),
                    ..Default::default()
                }),
                rows,
                _marker: std::marker::PhantomData,
            }
        } else {
            Self {
                column: Some(tidb_stats::column::Column {
                    histogram: h,
                    top_n: top_n.cloned(),
                    cmsketch: None,
                    stats_version: 2,
                    ..Default::default()
                }),
                index: None,
                rows,
                _marker: std::marker::PhantomData,
            }
        }
    }

    /// Go `equal`: `col = v`.
    fn equal(&self, v: i64) -> f64 {
        self.range_count(v, v)
    }

    /// Go `between`: `col between lo and hi`.
    fn between(&self, lo: i64, hi: i64) -> f64 {
        self.range_count(lo, hi)
    }

    fn range_count(&self, lo: i64, hi: i64) -> f64 {
        if let Some(index) = &self.index {
            return get_index_row_count_for_stats_v2(
                index,
                &vec![None],
                &[],
                &[],
                &[Range {
                    collators: vec![Collation::Binary; 1],
                    low_val: vec![Datum::Int(lo)].into(),
                    high_val: vec![Datum::Int(hi)].into(),
                    low_exclude: false,
                    high_exclude: false,
                }],
                IndexRowCounts::unscaled(self.rows, 0),
                &EstimatorOptions::default(),
            )
            .unwrap()
            .est;
        }
        get_column_row_count(
            self.column.as_ref().expect("a column"),
            &[ColumnRange::new(
                Datum::Int(lo),
                Datum::Int(hi),
                false,
                false,
            )],
            Collation::Binary,
            self.rows,
            0,
            false,
            &EstimatorOptions::default(),
        )
        .unwrap()
        .est
    }
}

/// Go `uniformBuckets`.
fn uniform_buckets(n: i64, mass: i64, width: i64) -> Vec<BucketSpec> {
    uniform_buckets_offset(n, mass, width, 0)
}

/// Go `uniformBucketsOffset`.
fn uniform_buckets_offset(n: i64, mass: i64, width: i64, offset: i64) -> Vec<BucketSpec> {
    (0..n)
        .map(|i| {
            b(
                di(offset + i * width + 1),
                di(offset + i * width + width),
                mass,
                0,
            )
        })
        .collect()
}

/// Go `mergeCases`.
fn merge_cases() -> Vec<MergeCase> {
    let mut fat_tail = uniform_buckets(10, 100, 10);
    fat_tail.push(b(di(200), di(200), 1000, 1000));
    vec![
        // Range / gap layout.
        MergeCase {
            name: "disjoint_partition_ranges_keep_gap",
            exp_buckets: 2,
            parts: vec![
                hist_part(vec![b(di(1), di(5), 3, 1), b(di(6), di(10), 5, 1)]),
                hist_part(vec![b(di(100), di(105), 3, 1), b(di(106), di(110), 5, 1)]),
            ],
            want_buckets: Some(vec![b(di(1), di(10), 8, 0), b(di(100), di(110), 8, 0)]),
            ..Default::default()
        },
        MergeCase {
            name: "single_partition_collapses_to_equidepth",
            exp_buckets: 2,
            parts: vec![hist_part(
                (0..6)
                    .map(|i| b(di(i * 10 + 1), di(i * 10 + 10), 10, 1))
                    .collect(),
            )],
            want_buckets: Some(vec![b(di(1), di(30), 30, 0), b(di(31), di(60), 30, 0)]),
            ..Default::default()
        },
        MergeCase {
            name: "disjoint_with_gap_after_filled_bucket",
            exp_buckets: 4,
            parts: vec![
                hist_part(vec![b(di(8), di(15), 4, 1)]),
                hist_part(vec![b(di(28), di(49), 7, 1)]),
            ],
            want_buckets: Some(vec![b(di(8), di(15), 4, 0), b(di(28), di(49), 7, 0)]),
            ..Default::default()
        },
        MergeCase {
            name: "three_disjoint_growing_partitions",
            exp_buckets: 3,
            parts: vec![
                hist_part(vec![b(di(1), di(10), 5, 1)]),
                hist_part(vec![b(di(12), di(20), 11, 1)]),
                hist_part(vec![b(di(22), di(30), 14, 1)]),
            ],
            ..Default::default()
        },
        MergeCase {
            name: "overlapping_three_bucket_partitions",
            exp_buckets: 4,
            parts: vec![
                hist_part(vec![
                    b(di(1), di(10), 5, 1),
                    b(di(12), di(30), 8, 1),
                    b(di(32), di(50), 6, 1),
                ]),
                hist_part(vec![
                    b(di(15), di(20), 4, 1),
                    b(di(25), di(40), 7, 1),
                    b(di(45), di(60), 5, 1),
                ]),
            ],
            ..Default::default()
        },
        // Equi-depth quality.
        MergeCase {
            name: "uniform_input_packs_equidepth",
            exp_buckets: 10,
            parts: vec![hist_part(uniform_buckets(50, 20, 5))],
            extra: Some(|hist, _| {
                assert_eq!(
                    hist.len(),
                    10,
                    "uniform input should produce exactly expBucketNumber buckets"
                );
                let masses = bucket_masses(hist);
                assert!(
                    max_over_min(&masses) < 2.0,
                    "uniform input should produce nearly equi-depth buckets, masses={masses:?}"
                );
            }),
            ..Default::default()
        },
        // Fat / hot value handling.
        MergeCase {
            name: "one_fat_value_in_uniform_tail",
            exp_buckets: 10,
            parts: vec![hist_part(fat_tail.clone())],
            extra: Some(|hist, _| {
                let masses = bucket_masses(hist);
                let hot_mass = (0..hist.len())
                    .filter(|&i| upper_int(hist, i) == 200)
                    .map(|i| masses[i])
                    .last()
                    .unwrap_or(0);
                assert!(
                    hot_mass >= 1000,
                    "fat bucket must carry full hot-value mass; got {hot_mass}"
                );
                const NON_FAT_TARGET: i64 = 111;
                for (i, m) in masses.iter().enumerate() {
                    if upper_int(hist, i) == 200 {
                        continue;
                    }
                    assert!(
                        *m <= 2 * NON_FAT_TARGET,
                        "bucket {i} mass {m} exceeds 2x non-fat target"
                    );
                }
            }),
            ..Default::default()
        },
        MergeCase {
            name: "same_upper_group_crosses_bucket_gate",
            exp_buckets: 2,
            parts: {
                let mut parts = vec![hist_part(vec![b(di(0), di(0), 98, 98)])];
                parts.extend((0..100).map(|_| hist_part(vec![b(di(10), di(10), 1, 1)])));
                parts.push(hist_part(vec![b(di(20), di(20), 1, 1)]));
                parts
            },
            want_buckets: Some(vec![b(di(0), di(10), 198, 0), b(di(20), di(20), 1, 0)]),
            extra: Some(|hist, _| assert_eq!(hist.buckets[0].repeat, 100)),
            global_ndv: 3,
            estimates: Some(|e| assert_eq!(e.equal(10), 100.0)),
            ..Default::default()
        },
        MergeCase {
            name: "same_upper_group_with_virtual_topn_index",
            exp_buckets: 2,
            is_index: true,
            parts: {
                let mut parts = vec![hist_part(vec![b(di(0), di(0), 8, 8)])];
                parts.extend((0..9).map(|_| hist_part(vec![b(di(10), di(10), 1, 1)])));
                parts.push(PartSpec {
                    top_n: vec![t(di(10), 1)],
                    hist: vec![b(di(20), di(20), 1, 1)],
                });
                parts
            },
            want_buckets: Some(vec![b(di(0), di(10), 18, 0), b(di(20), di(20), 1, 0)]),
            extra: Some(|hist, _| assert_eq!(hist.buckets[0].repeat, 10)),
            global_ndv: 3,
            estimates: Some(|e| assert_eq!(e.equal(10), 10.0)),
            ..Default::default()
        },
        MergeCase {
            name: "boundary_repeat_stays_with_left_bucket",
            exp_buckets: 2,
            parts: vec![
                hist_part(vec![b(di(0), di(10), 100, 20)]),
                hist_part(vec![b(di(10), di(20), 100, 1)]),
            ],
            want_buckets: Some(vec![b(di(0), di(10), 100, 0), b(di(10), di(20), 100, 0)]),
            extra: Some(|hist, _| {
                assert_eq!(
                    hist.buckets[0].repeat, 20,
                    "Repeat must stay on the bucket whose upper is the boundary value"
                );
                let (cnt, matched) =
                    hist.equal_row_count(&Datum::Int(10), false, Collation::Binary);
                assert!(matched, "boundary value must match a bucket upper");
                assert_eq!(
                    cnt, 20.0,
                    "boundary value must be estimated from its Repeat"
                );
            }),
            global_ndv: 50,
            estimates: Some(|e| {
                assert_eq!(
                    e.equal(10),
                    20.0,
                    "the optimizer must see the boundary value's 20 rows"
                );
                assert!(
                    e.between(0, 20) >= 20.0,
                    "a range covering the boundary must include its rows"
                );
            }),
            ..Default::default()
        },
        MergeCase {
            name: "cut_boundary_has_no_observed_repeat",
            exp_buckets: 2,
            parts: vec![
                hist_part(vec![b(di(1), di(100), 100, 1)]),
                hist_part(vec![b(di(90), di(110), 100, 1)]),
            ],
            want_buckets: Some(vec![b(di(1), di(90), 90, 0), b(di(90), di(110), 110, 0)]),
            extra: Some(|hist, _| {
                assert_eq!(
                    hist.buckets[0].repeat, 0,
                    "the merge must not invent a frequency for an unobserved boundary"
                );
            }),
            global_ndv: 100,
            estimates: Some(|e| {
                assert_eq!(
                    e.equal(90),
                    2.0,
                    "an unobserved boundary must fall back to the uniform average, not report zero"
                );
            }),
            ..Default::default()
        },
        MergeCase {
            name: "repeat_never_exceeds_bucket_mass",
            exp_buckets: 2,
            parts: vec![
                hist_part(vec![b(di(1), di(10), 2, 1)]),
                hist_part(vec![b(di(5), di(100), 100, 50)]),
                hist_part(vec![b(di(5), di(100), 100, 50)]),
            ],
            want_buckets: Some(vec![b(di(1), di(5), 1, 0), b(di(5), di(100), 201, 0)]),
            extra: Some(|hist, _| {
                let mut prev = 0;
                for (i, bucket) in hist.buckets.iter().enumerate() {
                    let mass = bucket.count - prev;
                    prev = bucket.count;
                    assert!(
                        bucket.repeat <= mass,
                        "bucket {i} Repeat {} exceeds its mass {mass}",
                        bucket.repeat
                    );
                }
                assert!(
                    hist.less_row_count(&Datum::Int(5), Collation::Binary) >= 0.0,
                    "a Repeat above the bucket mass drives LessRowCount negative"
                );
            }),
            global_ndv: 4,
            estimates: Some(|e| {
                assert!(
                    e.between(1, 5) >= 0.0,
                    "a range over the thin tail bucket must not go negative"
                );
                assert!(
                    e.between(1, 100) <= 202.0,
                    "a full-range estimate must not exceed the merged row count"
                );
            }),
            ..Default::default()
        },
        MergeCase {
            name: "fat_value_promoted_to_global_topn",
            num_top_n: 1,
            exp_buckets: 10,
            parts: vec![hist_part(fat_tail)],
            want_top_n: Some(vec![t(di(200), 1000)]),
            extra: Some(|hist, _| {
                let masses = bucket_masses(hist);
                assert!(
                    max_over_min(&masses) < 2.0,
                    "promoted fat group should leave non-fat tail uniform, masses={masses:?}"
                );
            }),
            global_ndv: 11,
            estimates: Some(|e| {
                assert_eq!(
                    e.equal(200),
                    1000.0,
                    "a promoted value must be answered by the global TopN, not the histogram"
                );
            }),
            ..Default::default()
        },
        MergeCase {
            name: "hot_value_at_upper_across_partitions",
            exp_buckets: 10,
            parts: (0..8)
                .map(|p| {
                    hist_part(vec![
                        b(di(p * 10 + 1), di(p * 10 + 10), 50, 0),
                        b(di(500), di(500), 200, 200),
                    ])
                })
                .collect(),
            extra: Some(|hist, _| {
                let masses = bucket_masses(hist);
                let hot_idx = (0..hist.len())
                    .find(|&i| upper_int(hist, i) == 500)
                    .expect("fat bucket containing hot value 500 not found");
                assert!(
                    masses[hot_idx] >= 1600,
                    "fat bucket at value 500 must carry the aggregated cross-partition mass"
                );
            }),
            ..Default::default()
        },
        MergeCase {
            name: "tail_after_fat_packs_at_target",
            exp_buckets: 10,
            parts: vec![hist_part({
                let mut hist = vec![b(di(1), di(1), 1000, 1000)];
                hist.extend(uniform_buckets_offset(100, 5, 10, 10));
                hist
            })],
            extra: Some(|hist, _| {
                let masses = bucket_masses(hist);
                assert_eq!(
                    hist.get_lower(0),
                    &Datum::Int(1),
                    "leftmost bucket must extend down to the fat value 1"
                );
                assert!(
                    masses[0] >= 1000,
                    "leftmost bucket must carry at least the fat's mass (1000); masses={masses:?}"
                );
                const TINY_THRESHOLD: i64 = 20;
                let tiny_count = masses[1..].iter().filter(|&&m| m < TINY_THRESHOLD).count();
                assert!(
                    tiny_count <= 1,
                    "bucket-run regression: {tiny_count} tail buckets are tiny, masses={masses:?}"
                );
            }),
            ..Default::default()
        },
        // TopN promotion / suppression.
        MergeCase {
            name: "spread_value_repeat_extraction",
            num_top_n: 2,
            exp_buckets: 100,
            parts: (0..20)
                .map(|i| {
                    if i < 2 {
                        PartSpec {
                            top_n: vec![t(di(50), 500), t(di(200), 100)],
                            hist: vec![
                                b(di(1), di(20), 60, 8),
                                b(di(21), di(49), 60, 6),
                                b(di(51), di(100), 80, 10),
                                b(di(101), di(199), 80, 12),
                            ],
                        }
                    } else {
                        PartSpec {
                            top_n: vec![t(di(300), 90), t(di(200), 85)],
                            hist: vec![
                                b(di(1), di(20), 80, 10),
                                b(di(21), di(50), 120, 80),
                                b(di(51), di(80), 80, 15),
                                b(di(81), di(100), 70, 12),
                            ],
                        }
                    }
                })
                .collect(),
            want_top_n: Some(vec![t(di(50), 2440), t(di(200), 1730)]),
            ..Default::default()
        },
        MergeCase {
            name: "inside_bucket_value_not_inflated",
            num_top_n: 2,
            exp_buckets: 100,
            parts: (0..20)
                .map(|i| {
                    if i < 2 {
                        PartSpec {
                            top_n: vec![t(di(50), 60), t(di(200), 40)],
                            hist: vec![
                                b(di(1), di(25), 50, 5),
                                b(di(26), di(49), 50, 6),
                                b(di(51), di(100), 80, 10),
                                b(di(101), di(199), 70, 12),
                            ],
                        }
                    } else {
                        PartSpec {
                            top_n: vec![t(di(200), 40), t(di(300), 35)],
                            hist: vec![
                                b(di(1), di(25), 100, 10),
                                b(di(26), di(55), 150, 20),
                                b(di(56), di(80), 130, 15),
                                b(di(81), di(100), 120, 12),
                            ],
                        }
                    }
                })
                .collect(),
            want_top_n: Some(vec![t(di(200), 800), t(di(300), 630)]),
            ..Default::default()
        },
        MergeCase {
            name: "topn_sorted_by_encoded_bytes",
            num_top_n: 3,
            exp_buckets: 100,
            parts: vec![PartSpec {
                top_n: vec![t(di(5), 10), t(di(10), 20), t(di(15), 5)],
                hist: vec![b(di(100), di(200), 1, 0)],
            }],
            want_top_n: Some(vec![t(di(5), 10), t(di(10), 20), t(di(15), 5)]),
            ..Default::default()
        },
        MergeCase {
            name: "topn_subtraction_leaves_no_zero_mass_bucket",
            num_top_n: 1,
            exp_buckets: 3,
            parts: vec![
                PartSpec {
                    top_n: vec![t(di(3), 3)],
                    hist: vec![b(di(2), di(2), 1, 1)],
                },
                PartSpec {
                    top_n: vec![t(di(2), 3)],
                    hist: vec![b(di(1), di(3), 2, 1), b(di(4), di(4), 1, 1)],
                },
                PartSpec {
                    top_n: vec![t(di(1), 2)],
                    hist: Vec::new(),
                },
            ],
            ..Default::default()
        },
        // Coverage additions.
        MergeCase {
            name: "killer_propagates_error",
            pre_kill: true,
            num_top_n: 2,
            exp_buckets: 3,
            parts: vec![
                hist_part(uniform_buckets(5, 10, 5)),
                hist_part(uniform_buckets(5, 10, 5)),
            ],
            want_err_sub: Some("Query execution was interrupted"),
            ..Default::default()
        },
        MergeCase {
            name: "index_path_basic",
            is_index: true,
            num_top_n: 2,
            exp_buckets: 4,
            parts: vec![
                PartSpec {
                    top_n: vec![t(di(1), 50), t(di(2), 30)],
                    hist: uniform_buckets(4, 25, 5),
                },
                PartSpec {
                    top_n: vec![t(di(1), 40), t(di(3), 20)],
                    hist: uniform_buckets(4, 25, 5),
                },
            ],
            global_ndv: 10,
            estimates: Some(|e| {
                assert_eq!(
                    e.equal(1),
                    90.0,
                    "value 1 is the global TopN's largest entry (50 + 40)"
                );
                assert!(
                    e.between(1, 200) > 0.0,
                    "a range over the merged index must estimate some rows"
                );
            }),
            ..Default::default()
        },
        MergeCase {
            name: "varchar_with_binary_collation",
            col_tp: Some(FieldTypeCode::Varchar),
            num_top_n: 2,
            exp_buckets: 3,
            parts: vec![
                PartSpec {
                    top_n: vec![t(ds("aaa"), 5), t(ds("zzz"), 3)],
                    hist: vec![b(ds("bbb"), ds("ccc"), 4, 1), b(ds("ddd"), ds("eee"), 6, 2)],
                },
                PartSpec {
                    top_n: vec![t(ds("aaa"), 4), t(ds("yyy"), 2)],
                    hist: vec![b(ds("bbb"), ds("ccc"), 3, 1), b(ds("ddd"), ds("eee"), 5, 2)],
                },
            ],
            ..Default::default()
        },
        MergeCase {
            name: "exp_buckets_one_collapses_all",
            exp_buckets: 1,
            parts: vec![
                hist_part(uniform_buckets(5, 10, 5)),
                hist_part(uniform_buckets_offset(5, 10, 5, 100)),
            ],
            ..Default::default()
        },
        MergeCase {
            name: "exp_buckets_above_total_source",
            exp_buckets: 50,
            parts: vec![
                hist_part(uniform_buckets(3, 5, 5)),
                hist_part(uniform_buckets_offset(3, 5, 5, 100)),
            ],
            ..Default::default()
        },
        MergeCase {
            name: "numtopn_zero_with_high_repeats",
            exp_buckets: 3,
            parts: vec![
                hist_part(vec![b(di(1), di(10), 30, 20), b(di(11), di(20), 40, 25)]),
                hist_part(vec![b(di(1), di(10), 30, 20), b(di(11), di(20), 40, 25)]),
            ],
            ..Default::default()
        },
    ]
}

/// Go `TestMergePartTopNAndHistToGlobal`.
#[test]
fn test_merge_part_top_n_and_hist_to_global() {
    for tc in merge_cases() {
        run_merge_case(&tc);
    }
}

/// Go `TestMergePartTopNAndHistToGlobalErrors`.
#[test]
fn test_merge_part_top_n_and_hist_to_global_errors() {
    let killer = SqlKiller::default();
    let tp = FieldType::new(FieldTypeCode::Long);
    // nil_topns_and_hists
    assert!(
        merge_part_top_n_and_hist_to_global(Some(&Utc), &killer, &[], &[], &tp, 2, 10, false)
            .is_err()
    );
    // all_nil_histograms
    let mut top_n = TopN::new(2);
    top_n.append(&encode_datum(&di(1)), 5);
    let error = merge_part_top_n_and_hist_to_global(
        Some(&Utc),
        &killer,
        &[Some(&top_n), Some(&top_n)],
        &[None, None],
        &tp,
        2,
        10,
        false,
    )
    .unwrap_err()
    .to_string();
    assert!(error.contains("no partition histograms"), "{error}");
}

/// Go `TestMergePartTopNAndHistToGlobalVirtualHistChunking`: more virtual
/// TopN buckets than `u16::MAX` engage the chunked virtual histograms
/// without losing rows.
#[test]
fn test_merge_part_top_n_and_hist_to_global_virtual_hist_chunking() {
    const NUM_PARTS: i64 = 8192;
    const BUCKETS_PER_PART: i64 = 256;
    const TOP_N_PER_PART: i64 = 100;
    const BAND_WIDTH: i64 = 10000;
    const BAND_STRIDE: i64 = 12500;
    const BUCKET_MASS: i64 = 12;
    const BUCKET_REPEAT: i64 = 4;
    const TOP_N_COUNT: u64 = 4;
    const NUM_TOP_N: u32 = 100;
    const EXP_BUCKETS: i64 = 256;
    let bucket_width = BAND_WIDTH / BUCKETS_PER_PART;
    let parts = (0..NUM_PARTS)
        .map(|p| {
            let base = p * BAND_STRIDE;
            PartSpec {
                top_n: (0..TOP_N_PER_PART)
                    .map(|i| t(di(base + i * 3 + 1), TOP_N_COUNT))
                    .collect(),
                hist: (0..BUCKETS_PER_PART)
                    .map(|bucket| {
                        let lo = base + bucket * bucket_width + TOP_N_PER_PART * 3 + 2;
                        b(
                            di(lo),
                            di(lo + bucket_width - 1),
                            BUCKET_MASS,
                            BUCKET_REPEAT,
                        )
                    })
                    .collect(),
            }
        })
        .collect();
    let tc = MergeCase {
        name: "virtual_hist_chunking",
        parts,
        num_top_n: NUM_TOP_N,
        exp_buckets: EXP_BUCKETS,
        ..Default::default()
    };
    let (g_top_n, g_hist) = merge(&tc, &SqlKiller::default()).unwrap();

    let virtual_size = NUM_PARTS * TOP_N_PER_PART - i64::from(NUM_TOP_N);
    assert!(
        virtual_size > i64::from(u16::MAX),
        "fixture must produce a virtual hist larger than u16::MAX"
    );

    let want_total = total_input_rows(&tc);
    let mut got_total = g_hist.buckets.last().map_or(0, |bucket| bucket.count);
    if let Some(top_n) = &g_top_n {
        got_total += top_n.entries().iter().map(|m| m.count as i64).sum::<i64>();
    }
    assert_eq!(want_total, got_total, "total rows must be preserved");
    assert!(
        g_hist.len() >= 200,
        "global histogram should be close to expBuckets=256; got {}",
        g_hist.len()
    );
    let masses = bucket_masses(&g_hist);
    let (min_m, max_m) = (*masses.iter().min().unwrap(), *masses.iter().max().unwrap());
    assert!(min_m > 0, "every bucket must have positive mass");
    assert!(
        (max_m as f64 / min_m as f64) < 10.0,
        "mass distribution must not be wildly skewed (max={max_m} min={min_m})"
    );
}

/// Go `TestMergePartTopNAndHistToGlobalSingletonFilter`.
#[test]
fn test_merge_part_top_n_and_hist_to_global_singleton_filter() {
    let gen_singletons = |n: i64| -> Vec<BucketSpec> {
        (0..n)
            .map(|i| b(di(i * 10 + 1), di(i * 10 + 6), 4, 1))
            .collect()
    };
    let rows_preserved = |tc: &MergeCase, top_n: Option<&TopN>, hist: &Histogram| {
        let want = total_input_rows(tc);
        let mut got = hist.buckets.last().map_or(0, |bucket| bucket.count);
        if let Some(top_n) = top_n {
            got += top_n.entries().iter().map(|m| m.count as i64).sum::<i64>();
        }
        assert_eq!(
            want, got,
            "{}: rows preserved across hist + global TopN",
            tc.name
        );
    };
    let killer = SqlKiller::default();
    let default_top_n = tidb_stats::DEFAULT_TOP_N_VALUE as i64;

    // 1. Explicit numTopN with an over-budget pool keeps singletons.
    let explicit = MergeCase {
        name: "explicit_topn_keeps_singletons_over_budget",
        num_top_n: 3,
        exp_buckets: 5,
        parts: vec![hist_part(gen_singletons(5))],
        ..Default::default()
    };
    let (top_n, hist) = merge(&explicit, &killer).unwrap();
    let top_n = top_n.expect("explicit numTopN must retain singletons");
    assert_eq!(top_n.entries().len(), 3);
    rows_preserved(&explicit, Some(&top_n), &hist);

    // 2. Default numTopN over budget drops singletons.
    let default_tc = MergeCase {
        name: "default_topn_filters_singletons_over_budget",
        num_top_n: default_top_n as u32,
        exp_buckets: 128,
        parts: vec![hist_part(gen_singletons(default_top_n + 50))],
        ..Default::default()
    };
    let (top_n, hist) = merge(&default_tc, &killer).unwrap();
    if let Some(top_n) = &top_n {
        assert!(
            top_n.entries().iter().all(|m| m.count >= 2),
            "default-topn global TopN must not contain a value with count < 2"
        );
    }
    rows_preserved(&default_tc, top_n.as_ref(), &hist);

    // 3. Pool below capacity keeps singletons.
    let small = MergeCase {
        name: "global_topn_keeps_singletons_below_capacity",
        num_top_n: 20,
        exp_buckets: 4,
        parts: vec![hist_part(gen_singletons(4))],
        ..Default::default()
    };
    let (top_n, hist) = merge(&small, &killer).unwrap();
    let top_n = top_n.expect("singletons must be retained when heap is below capacity");
    assert_eq!(top_n.entries().len(), 4);
    rows_preserved(&small, Some(&top_n), &hist);

    // 4. Pool exactly at capacity keeps singletons.
    let exact = MergeCase {
        name: "global_topn_keeps_singletons_at_exact_capacity",
        num_top_n: default_top_n as u32,
        exp_buckets: 128,
        parts: vec![hist_part(gen_singletons(default_top_n))],
        ..Default::default()
    };
    let (top_n, hist) = merge(&exact, &killer).unwrap();
    let top_n = top_n.expect("singletons must be retained when the pool exactly fills the heap");
    assert_eq!(top_n.entries().len(), default_top_n as usize);
    rows_preserved(&exact, Some(&top_n), &hist);

    // 5. The gate follows tidb_analyze_default_num_topn.
    let old_default =
        tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.load(std::sync::atomic::Ordering::SeqCst);
    tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N.store(150, std::sync::atomic::Ordering::SeqCst);
    struct Restore(u64);
    impl Drop for Restore {
        fn drop(&mut self) {
            tidb_vardef::ANALYZE_DEFAULT_NUM_TOP_N
                .store(self.0, std::sync::atomic::Ordering::SeqCst);
        }
    }
    let _restore = Restore(old_default);

    let sysvar = MergeCase {
        name: "sysvar_default_topn_filters_singletons",
        num_top_n: 150,
        exp_buckets: 128,
        parts: vec![hist_part(gen_singletons(200))],
        ..Default::default()
    };
    let (top_n, hist) = merge(&sysvar, &killer).unwrap();
    if let Some(top_n) = &top_n {
        assert!(
            top_n.entries().iter().all(|m| m.count >= 2),
            "numTopN matching the active default must not keep a value with count < 2"
        );
    }
    rows_preserved(&sysvar, top_n.as_ref(), &hist);

    let constant = MergeCase {
        name: "constant_default_is_explicit_when_sysvar_raised",
        num_top_n: default_top_n as u32,
        exp_buckets: 128,
        parts: vec![hist_part(gen_singletons(default_top_n + 50))],
        ..Default::default()
    };
    let (top_n, hist) = merge(&constant, &killer).unwrap();
    let top_n = top_n.expect("numTopN differing from the active default must retain singletons");
    assert_eq!(top_n.entries().len(), default_top_n as usize);
    rows_preserved(&constant, Some(&top_n), &hist);
}

/// Pins Go master's layout (a Go probe of `MergePartTopNAndHistToGlobal`)
/// for two mechanisms the Go cases leave unpinned: a promoted value's
/// Repeat leaves the histogram total that sets the depth target, and the
/// leftmost slot stays reserved for the trailing bucket even when Repeats
/// above a bucket's mass leave positive mass past the total.
#[test]
fn test_merge_part_top_n_and_hist_to_global_probed_layouts() {
    let run = |buckets: &[(i64, i64, i64, i64)]| {
        let tc = MergeCase {
            name: "probe",
            num_top_n: 1,
            exp_buckets: 2,
            parts: vec![hist_part(
                buckets
                    .iter()
                    .map(|&(lo, up, mass, repeat)| b(di(lo), di(up), mass, repeat))
                    .collect(),
            )],
            ..Default::default()
        };
        let (top_n, hist) = merge(&tc, &SqlKiller::default()).unwrap();
        let top_n = top_n.expect("a global TopN");
        let layout: Vec<_> = hist
            .buckets
            .iter()
            .map(|bucket| {
                (
                    bucket.lower_bound.clone(),
                    bucket.upper_bound.clone(),
                    bucket.count,
                    bucket.repeat,
                )
            })
            .collect();
        (
            top_n
                .entries()
                .iter()
                .map(|m| (m.encoded.clone(), m.count))
                .collect::<Vec<_>>(),
            layout,
        )
    };
    // The promoted 31 (Repeat 30) leaves a 30-row total: target 15 cuts
    // after [11,20].
    let (top_n, layout) = run(&[
        (1, 10, 10, 1),
        (11, 20, 10, 1),
        (21, 30, 10, 1),
        (31, 31, 30, 30),
    ]);
    assert_eq!(top_n, [(encode_datum(&di(31)), 30)]);
    assert_eq!(
        layout,
        [
            (Datum::Int(1), Datum::Int(10), 10, 1),
            (Datum::Int(11), Datum::Int(30), 30, 1)
        ]
    );
    // The promoted 21's Repeat 20 exceeds its bucket's 5 rows, so the
    // 17-row total runs out before the leftmost refs; the reserved slot
    // keeps them in one trailing bucket.
    let (top_n, layout) = run(&[
        (1, 5, 5, 1),
        (6, 10, 5, 1),
        (11, 20, 10, 1),
        (21, 21, 5, 20),
    ]);
    assert_eq!(top_n, [(encode_datum(&di(21)), 20)]);
    assert_eq!(
        layout,
        [
            (Datum::Int(1), Datum::Int(10), 10, 1),
            (Datum::Int(11), Datum::Int(20), 20, 1)
        ]
    );
}
