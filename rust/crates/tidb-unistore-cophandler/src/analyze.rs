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

//! Go `cophandler/analyze.go`: the ANALYZE requests TiDB sends. Go also answers
//! `TypeColumn` and `TypeMixed`, which no executor asks for any more.
use super::*;
use mpp_exec::{pair_error, record_scanned_kv, MppExecError, TableRowDecoder};
use tidb_datatype::Datum;
use tidb_proto::kvrpcpb::{ExecDetailsV2, ScanDetailV2};
use tidb_stats::row_sampler::{GlobalRowSampleRng, RowSampleBuilder, SamplePolicy};
use tidb_unistore_dbreader::{DbReader};

/// Go `dbreader.DBReader` as the ANALYZE handlers use it: the store, the
/// request's ranges and start TS, and the scan detail NextGen reports.
struct AnalyzeReader<'a> {
    store: &'a dyn DbReader,
    ranges: Vec<coprocessor::KeyRange>,
    start_ts: u64,
    scan_detail: Option<ScanDetailV2>,
}

impl AnalyzeReader<'_> {
    /// Go `dbReader.Scan` over every range, with `process` as the
    /// `ScanProcessor`.
    fn scan(
        &mut self,
        mut process: impl FnMut(&[u8], Vec<u8>) -> Result<(), MppExecError>,
    ) -> Result<(), MppExecError> {
        for range in &self.ranges {
            let mut cursor = range.start.to_vec();
            while cursor.as_slice() < range.end.as_ref() {
                let pairs = self.store.scan(&tidb_proto::kvrpcpb::ScanRequest {
                    start_key: cursor,
                    end_key: range.end.to_vec(),
                    limit: 1024,
                    version: self.start_ts,
                    sample_step: 0,
                    reverse: false,
                    ..Default::default()
                });
                let Some(last) = pairs.last() else {
                    break;
                };
                cursor = last.key.clone();
                cursor.push(0);
                for pair in pairs {
                    if let Some(error) = pair_error(&pair) {
                        return Err(error);
                    }
                    if let Some(detail) = &mut self.scan_detail {
                        record_scanned_kv(detail, pair.key.len(), pair.value.len());
                    }
                    process(&pair.key, pair.value)?;
                }
            }
        }
        Ok(())
    }
}

fn other(error: impl ToString) -> MppExecError {
    MppExecError::Other(error.to_string())
}

/// Go `handleCopAnalyzeRequest`.
pub(super) fn handle_cop_analyze_request(store: &dyn DbReader, req: &coprocessor::Request) -> coprocessor::Response {
    if req.ranges.is_empty() {
        return coprocessor::Response::default();
    }
    let analyze_req = match tipb::AnalyzeReq::decode(req.data.as_ref()) {
        Ok(analyze_req) => analyze_req,
        Err(error) => return other_error(&error.to_string()),
    };
    let ranges = match mpp::extract_kv_ranges(&req.ranges, false) {
        Ok(ranges) => ranges,
        Err(error) => return other_error(&error),
    };
    let mut reader = AnalyzeReader {
        store,
        ranges,
        start_ts: req.start_ts,
        scan_detail: tidb_config_kerneltype::is_next_gen().then(ScanDetailV2::default),
    };
    let data = match analyze_req.tp() {
        tipb::AnalyzeType::TypeIndex => handle_analyze_index_req(&mut reader, &analyze_req),
        tipb::AnalyzeType::TypeCommonHandle => handle_analyze_common_handle_req(&mut reader, &analyze_req),
        tipb::AnalyzeType::TypeFullSampling => handle_analyze_full_sampling_req(&mut reader, &analyze_req),
        _ => Err(other("unsupported ANALYZE type")),
    };
    let mut resp = match data {
        Ok(data) => coprocessor::Response {
            data: data.into(),
            ..Default::default()
        },
        // Go's reader does not look at locks here; this store reports one as
        // the pair's error, and the client resolves it.
        Err(MppExecError::Locked(lock)) => coprocessor::Response {
            locked: Some(*lock),
            ..Default::default()
        },
        Err(MppExecError::Conflict(message) | MppExecError::Other(message)) => other_error(&message),
        Err(MppExecError::Exec(error)) => other_error(&error.to_string()),
    };
    if let Some(detail) = reader.scan_detail {
        resp.exec_details_v2 = Some(Box::new(ExecDetailsV2 {
            scan_detail_v2: Some(detail),
            ..Default::default()
        }));
    }
    resp
}

/// Go `handleAnalyzeFullSamplingReq` and its `analyzeColumnsExec`: the
/// decoded rows, sampled by a [`RowSampleBuilder`].
fn handle_analyze_full_sampling_req(
    reader: &mut AnalyzeReader<'_>,
    analyze_req: &tipb::AnalyzeReq,
) -> Result<Vec<u8>, MppExecError> {
    let col_req = analyze_req.col_req.as_ref().ok_or_else(|| other("missing ANALYZE columns"))?;
    let time_zone = TimeZoneSpec::FixedOffset(analyze_req.time_zone_offset()).resolve().map_err(other)?;
    let decoder = TableRowDecoder::new(&col_req.columns_info, &col_req.primary_column_ids, time_zone.clone());
    let cols_field_type = col_req.columns_info.iter().map(field_type_from_pb_column).collect::<Vec<_>>();
    let col_groups = col_req.column_groups.iter().map(|group| group.column_offsets.as_slice()).collect::<Vec<_>>();
    let builder = RowSampleBuilder {
        rng: GlobalRowSampleRng,
        cols_field_type: &cols_field_type,
        time_zone: &time_zone,
        col_groups: &col_groups,
        policy: SamplePolicy::new_row_sample_collector(col_req.sample_size() as usize, col_req.sample_rate())
            .ok_or_else(|| other("invalid sample policy"))?,
        max_fm_sketch_size: col_req.sketch_size() as usize,
    };
    let collector = builder
        .collect(|collect_row| {
            reader.scan(|key, value| Ok(collect_row(&decoder.decode_to_row(key, value, 0)?)?))
        })?
        .to_proto();
    Ok(tipb::AnalyzeColumnsResp {
        row_collector: Some(tipb::RowSampleCollector {
            count: Some(collector.count),
            null_counts: collector.null_counts,
            total_size: collector.total_sizes,
            fm_sketch: collector
                .fm_sketches
                .into_iter()
                .map(|sketch| {
                    let sketch = sketch.unwrap_or_default();
                    tipb::FmSketch {
                        mask: Some(sketch.mask),
                        hashset: sketch.hashset,
                        multi_hashset: Vec::new(),
                    }
                })
                .collect(),
            samples: collector
                .samples
                .into_iter()
                .map(|sample| tipb::RowSample {
                    row: sample.row,
                    weight: Some(sample.weight),
                })
                .collect(),
            ..Default::default()
        }),
        ..Default::default()
    }
    .encode_to_vec())
}

/// Go `statistics.NewSortedBuilder` and `NewCMSketch` for an index request.
fn index_builders(
    idx_req: &tipb::AnalyzeIndexReq,
) -> Result<(tidb_stats::SortedHistogramBuilder, Option<tidb_stats::CmsSketch>), MppExecError> {
    let stats_builder = tidb_stats::SortedHistogramBuilder::new(
        idx_req.bucket_size(),
        0,
        &tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Blob),
        idx_req.version.unwrap_or(1) as isize,
    );
    let cms = match (idx_req.cmsketch_depth, idx_req.cmsketch_width) {
        (Some(depth), Some(width)) => Some(
            tidb_stats::CmsSketch::try_new(depth as u32, width as u32)
                .map_err(|_| other("invalid CMSketch dimensions"))?,
        ),
        _ => None,
    };
    Ok((stats_builder, cms))
}

/// The key's column values joined, each prefix counted by the CMSketch.
fn join_key_values<V: AsRef<[u8]>>(values: Vec<V>, cms: &mut Option<tidb_stats::CmsSketch>) -> Vec<u8> {
    let mut row = Vec::new();
    for value in values {
        row.extend_from_slice(value.as_ref());
        if let Some(cms) = cms.as_mut() {
            cms.insert_bytes(&row);
        }
    }
    row
}

/// Go `handleAnalyzeIndexReq` with its `analyzeIndexProcessor`: every index
/// key in the ranges, its columns cut from the key, feeds a sorted histogram
/// of `bucket_size` buckets, the CMSketch (each column prefix), the FMSketch
/// and, for stats version 2, the runs of equal values from which the
/// `top_n_size` most frequent become the response's TopN (and leave the
/// CMSketch).
fn handle_analyze_index_req(
    reader: &mut AnalyzeReader<'_>,
    analyze_req: &tipb::AnalyzeReq,
) -> Result<Vec<u8>, MppExecError> {
    let idx_req = analyze_req.idx_req.as_ref().ok_or_else(|| other("missing ANALYZE index"))?;
    let stats_version = idx_req.version.unwrap_or(1);
    let (mut stats_builder, mut cms) = index_builders(idx_req)?;
    let mut fm_sketch = tidb_stats::FmSketch::new(idx_req.sketch_size() as usize);
    let mut topn_values: Vec<tidb_stats::TopNEntry> = Vec::new();
    reader.scan(|key, _| {
        let key = mpp_exec::decode_index_keyspace_prefix(key).map_err(other)?;
        let (values, _) =
            tidb_tablecodec::cut_index_key_refs(&key, idx_req.num_columns() as usize).map_err(other)?;
        let row = join_key_values(values, &mut cms);
        let datum = Datum::Bytes(row.clone());
        tidb_stats::insert_encoded_value(
            &mut fm_sketch,
            &tidb_codec::encode_value(std::slice::from_ref(&datum)).map_err(other)?,
        );
        if stats_version >= 2 {
            match topn_values.last_mut() {
                Some(run) if run.encoded == row => run.count += 1,
                _ => topn_values.push(tidb_stats::TopNEntry { encoded: row, count: 1 }),
            }
        }
        stats_builder.iterate(datum).map_err(other)
    })?;
    tidb_stats::sort_topn_meta(&mut topn_values);
    topn_values.truncate(idx_req.top_n_size() as usize);
    let cms = cms.map(|mut cms| {
        for entry in &topn_values {
            cms.sub_hashed(tidb_murmur3::sum128(&entry.encoded), entry.count);
        }
        index_cmsketch_to_proto(&cms, topn_values)
    });
    Ok(tipb::AnalyzeIndexResp {
        hist: Some(histogram_to_proto(stats_builder.histogram())),
        cms,
        collector: Some(tipb::SampleCollector {
            fm_sketch: Some(tipb::FmSketch { mask: Some(fm_sketch.mask()), hashset: fm_sketch.sorted_hashes(), multi_hashset: Vec::new() }),
            ..Default::default()
        }),
    }
    .encode_to_vec())
}

/// Go `handleAnalyzeCommonHandleReq` with its `analyzeCommonHandleProcessor`:
/// the histogram and CMSketch of the clustered keys, and no FMSketch. Go's
/// processor forgets the keyspace prefix its index processor removes.
fn handle_analyze_common_handle_req(
    reader: &mut AnalyzeReader<'_>,
    analyze_req: &tipb::AnalyzeReq,
) -> Result<Vec<u8>, MppExecError> {
    let idx_req = analyze_req.idx_req.as_ref().ok_or_else(|| other("missing ANALYZE index"))?;
    let (mut stats_builder, mut cms) = index_builders(idx_req)?;
    reader.scan(|key, _| {
        let key = mpp_exec::decode_index_keyspace_prefix(key).map_err(other)?;
        let (values, _) = tidb_tablecodec::cut_common_handle(&key, idx_req.num_columns() as usize).map_err(other)?;
        stats_builder.iterate(Datum::Bytes(join_key_values(values, &mut cms))).map_err(other)
    })?;
    Ok(tipb::AnalyzeIndexResp {
        hist: Some(histogram_to_proto(stats_builder.histogram())),
        cms: cms.map(|cms| index_cmsketch_to_proto(&cms, Vec::new())),
        collector: None,
    }
    .encode_to_vec())
}

/// Go `CMSketchToProto` for index ANALYZE, which already owns the TopN keys.
fn index_cmsketch_to_proto(
    cms: &tidb_stats::CmsSketch,
    topn_values: Vec<tidb_stats::TopNEntry>,
) -> tipb::CmSketch {
    tipb::CmSketch {
        rows: cms
            .counter_rows()
            .map(|row| tipb::CmSketchRow { counters: row.to_vec() })
            .collect(),
        top_n: topn_values
            .into_iter()
            .map(|entry| tipb::CmSketchTopN {
                data: Some(entry.encoded),
                count: Some(entry.count),
            })
            .collect(),
        default_value: Some(cms.default_value()),
    }
}

/// Go `HistogramToProto`.
fn histogram_to_proto(histogram: &tidb_stats::Histogram) -> tipb::Histogram {
    let bytes = |datum: &Datum| match datum {
        Datum::Bytes(bytes) => bytes.clone(),
        _ => Vec::new(),
    };
    tipb::Histogram {
        ndv: Some(histogram.ndv),
        buckets: histogram
            .buckets
            .iter()
            .map(|bucket| tipb::Bucket {
                count: Some(bucket.count),
                lower_bound: Some(bytes(&bucket.lower_bound)),
                upper_bound: Some(bytes(&bucket.upper_bound)),
                repeats: Some(bucket.repeat),
                ndv: Some(bucket.ndv),
            })
            .collect(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::CollationCollator;
    use tidb_tablecodec::table_key::TableHandle;
    use tidb_unistore_tikv::mvcc_store::MvccStore;

    #[test]
    fn index_ndv_reads_encoded_prefix_keys() {
        check_index_ndv(false, false);
        check_index_ndv(false, true);
        check_index_ndv(true, false);
    }

    #[test]
    fn index_cmsketch_proto_retains_key_storage_and_explicit_empty_fields() {
        let mut sketch = tidb_stats::CmsSketch::new(2, 0);
        sketch.set_default_value(u64::MAX);
        let key = vec![b'a'; 128];
        let key_ptr = key.as_ptr();
        let proto = index_cmsketch_to_proto(
            &sketch,
            vec![
                tidb_stats::TopNEntry {
                    encoded: key,
                    count: 0,
                },
                tidb_stats::TopNEntry {
                    encoded: Vec::new(),
                    count: 1,
                },
            ],
        );
        assert_eq!(proto.rows.len(), 2);
        assert!(proto.rows.iter().all(|row| row.counters.is_empty()));
        assert_eq!(proto.default_value, Some(u64::MAX));
        assert_eq!(proto.top_n[0].data.as_ref().unwrap().as_ptr(), key_ptr);
        assert_eq!(proto.top_n[0].count, Some(0));
        assert_eq!(proto.top_n[1].data, Some(Vec::new()));
        assert_eq!(proto.top_n[1].count, Some(1));
    }

    /// Go `handleAnalyzeIndexReq` for `AnalyzeIndexExec`'s full request:
    /// the histogram covers every key, the TopN holds the most frequent
    /// value and the CMSketch is sent with it.
    #[test]
    fn index_request_builds_histogram_topn_and_cmsketch() {
        use tidb_proto::{KvrpcMutation, KvrpcOp};
        let mut store = MvccStore::new();
        let prefix = tidb_tablecodec::table_key::encode_index_seek_key(42, 3, &[]);
        for (id, value) in [(1, "aa"), (2, "aa"), (3, "bb")] {
            let mut key = prefix.clone();
            key.extend(tidb_codec::encode_key(&[Datum::Bytes(value.as_bytes().to_vec()), Datum::Int(id)]).unwrap());
            store
                .prewrite(&tidb_proto::kvrpcpb::PrewriteRequest {
                    mutations: vec![KvrpcMutation { op: KvrpcOp::Put as i32, key: key.clone(), value: vec![0], ..Default::default() }],
                    primary_lock: key.clone(),
                    start_version: 10,
                    ..Default::default()
                })
                .unwrap();
            store.commit(&[key], 10, 11).unwrap();
        }
        let mut end = prefix.clone();
        *end.last_mut().unwrap() += 1;
        let request = tipb::AnalyzeReq {
            tp: Some(tipb::AnalyzeType::TypeIndex as i32),
            idx_req: Some(tipb::AnalyzeIndexReq {
                num_columns: Some(1),
                bucket_size: Some(256),
                top_n_size: Some(1),
                cmsketch_depth: Some(5),
                cmsketch_width: Some(2048),
                sketch_size: Some(10000),
                version: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = handle_cop_analyze_request(
            &mut store,
            &coprocessor::Request {
                data: request.encode_to_vec().into(),
                start_ts: 20,
                ranges: vec![coprocessor::KeyRange { start: prefix.into(), end: end.into() }],
                ..Default::default()
            },
        );
        assert!(response.other_error.is_empty(), "{}", response.other_error);
        let response = tipb::AnalyzeIndexResp::decode(response.data.as_ref()).unwrap();
        let hist = response.hist.unwrap();
        assert_eq!(hist.ndv(), 2);
        assert_eq!(hist.buckets.last().unwrap().count(), 3);
        let cms = response.cms.unwrap();
        assert_eq!(cms.rows.len(), 5);
        assert_eq!(cms.top_n.len(), 1);
        assert_eq!(cms.top_n[0].count(), 2);
        assert_eq!(cms.top_n[0].data(), tidb_codec::encode_key(&[Datum::Bytes(b"aa".to_vec())]).unwrap());
    }

    #[test]
    fn full_sampling_preserves_interleaved_group_slots() {
        check_full_sampling_group_slots(tidb_charset::Collation::Utf8Mb4GeneralCi, -45, "Value É  ");
    }

    #[test]
    fn full_sampling_hashes_trimmed_wide_keys_and_keeps_original_bytes() {
        let value = format!("{}  ", "Value É".repeat(410));
        check_full_sampling_group_slots(tidb_charset::Collation::Utf8Mb4Bin, -46, &value);
    }

    fn check_full_sampling_group_slots(text: tidb_charset::Collation, collation_id: i32, value: &str) {
        use std::cell::RefCell;
        use tidb_proto::kvrpcpb::KvPair;
        use tidb_unistore_dbreader::DbReader;

        struct Rows(RefCell<Vec<KvPair>>);
        impl DbReader for Rows {
            fn scan(&self, _request: &tidb_proto::kvrpcpb::ScanRequest) -> Vec<KvPair> {
                std::mem::take(&mut *self.0.borrow_mut())
            }
        }

        let key =
            |id| tidb_tablecodec::table_key::encode_row_key_with_handle(42, &TableHandle::Int(id));
        let row = [
            Datum::new_collation_string_datum(value, text),
            Datum::Null,
        ];
        let reader = Rows(RefCell::new(vec![KvPair {
            key: key(7),
            value: tidb_tablecodec::encode_table_row(None, &row, &[2, 3], true, None).unwrap(),
            ..KvPair::default()
        }]));
        let columns_info = [(1, 8, -63, true), (2, 252, collation_id, false), (3, 252, -63, false)]
            .into_iter()
            .map(|(id, tp, collation, pk)| tipb::ColumnInfo {
                column_id: Some(id),
                tp: Some(tp),
                collation: Some(collation),
                pk_handle: Some(pk),
                ..Default::default()
            })
            .collect();
        let column_groups = [vec![2], vec![1, 0], vec![0], vec![2], vec![1]]
            .into_iter()
            .map(|column_offsets| tipb::AnalyzeColumnGroup {
                column_offsets,
                ..Default::default()
            })
            .collect();
        let request = tipb::AnalyzeReq {
            tp: Some(tipb::AnalyzeType::TypeFullSampling as i32),
            col_req: Some(tipb::AnalyzeColumnsReq {
                columns_info,
                column_groups,
                sample_rate: Some(1.0),
                sketch_size: Some(64),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = handle_cop_analyze_request(
            &reader,
            &coprocessor::Request {
                data: request.encode_to_vec().into(),
                ranges: vec![coprocessor::KeyRange { start: key(0).into(), end: key(8).into() }],
                ..Default::default()
            },
        );
        assert!(response.other_error.is_empty(), "{}", response.other_error);
        let collector = tipb::AnalyzeColumnsResp::decode(response.data.as_ref())
            .unwrap()
            .row_collector
            .unwrap();
        assert_eq!(collector.count(), 1);
        assert_eq!(collector.samples.len(), 1);
        let original = tidb_codec::encode_value(&row[..1]).unwrap();
        assert_eq!(collector.samples[0].row[1], original);
        assert_eq!(collector.total_size[1], original.len() as i64 - 1);
        let key = tidb_codec::encode_value(&[Datum::Bytes(text.key(row[0].go_bytes()))]).unwrap();
        let slot = tidb_codec::encode_value(&[Datum::Bytes(key)]).unwrap();
        let hash = tidb_murmur3::sum64(&slot);
        assert_eq!(collector.fm_sketch[1].hashset, [hash]);
        assert_eq!(collector.null_counts, [0, 0, 1, 1, 0, 0, 1, 0]);
        assert_eq!(
            collector.total_size[4],
            collector.total_size[0] + collector.total_size[1]
        );
        for (slot, column) in [(3, 2), (5, 0), (6, 2), (7, 1)] {
            assert_eq!(collector.total_size[slot], collector.total_size[column]);
            assert_eq!(collector.fm_sketch[slot], collector.fm_sketch[column]);
        }
        let mut group = slot;
        let handle = tidb_codec::encode_value(&[Datum::Int(7)]).unwrap();
        group.extend(tidb_codec::encode_value(&[Datum::Bytes(handle)]).unwrap());
        assert_eq!(collector.fm_sketch[4].hashset, [tidb_murmur3::sum64(&group)]);
    }

    fn check_index_ndv(common: bool, nulls: bool) {
        use tidb_proto::{KvrpcMutation, KvrpcOp};
        let mut store = MvccStore::new();
        let prefix = if common {
            tidb_tablecodec::table_key::gen_table_record_prefix(42)
        } else {
            tidb_tablecodec::table_key::encode_index_seek_key(42, 3, &[])
        };
        for (id, value) in [(1, "aa"), (2, "aa"), (3, "bb")] {
            let mut key = prefix.clone();
            key.extend(
                tidb_codec::encode_key(&[
                    if nulls {
                        Datum::Null
                    } else {
                        Datum::Bytes(value.as_bytes().to_vec())
                    },
                    Datum::Int(id),
                ])
                .unwrap(),
            );
            store
                .prewrite(&tidb_proto::kvrpcpb::PrewriteRequest {
                    mutations: vec![KvrpcMutation {
                        op: KvrpcOp::Put as i32,
                        key: key.clone(),
                        value: vec![0],
                        ..Default::default()
                    }],
                    primary_lock: key.clone(),
                    start_version: 10,
                    ..Default::default()
                })
                .unwrap();
            store.commit(&[key], 10, 11).unwrap();
        }
        let mut end = prefix.clone();
        *end.last_mut().unwrap() += 1;
        let request = tipb::AnalyzeReq {
            tp: Some(if common {
                tipb::AnalyzeType::TypeCommonHandle
            } else {
                tipb::AnalyzeType::TypeIndex
            } as i32),
            idx_req: Some(tipb::AnalyzeIndexReq {
                num_columns: Some(1),
                bucket_size: Some(1),
                sketch_size: Some(1000),
                version: Some(2),
                ..Default::default()
            }),
            ..Default::default()
        };
        let response = handle_cop_analyze_request(
            &mut store,
            &coprocessor::Request {
                data: request.encode_to_vec().into(),
                start_ts: 20,
                ranges: vec![coprocessor::KeyRange { start: prefix.into(), end: end.into() }],
                ..Default::default()
            },
        );
        assert!(response.other_error.is_empty(), "{}", response.other_error);
        let scanned = response.exec_details_v2.map(|details| details.scan_detail_v2.unwrap().processed_versions);
        assert_eq!(scanned, tidb_config_kerneltype::is_next_gen().then_some(3));
        let response = tipb::AnalyzeIndexResp::decode(response.data.as_ref()).unwrap();
        // Go `handleAnalyzeCommonHandleReq` answers no collector.
        let ndv = response.collector.map(|collector| {
            let sketch = collector.fm_sketch.unwrap();
            tidb_stats::FmSketch::from_raw_parts(sketch.mask(), 1000, sketch.hashset).ndv()
        });
        assert_eq!(ndv, (!common).then_some(if nulls { 1 } else { 2 }));
        assert_eq!(response.hist.unwrap().buckets.last().unwrap().count(), 3);
    }
}
