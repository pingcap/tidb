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

//! Source-backed tests for the raw-hash FM sketch boundary.
//!
//! These tests use the original Go tests' direct `insertHashValue` and merge
//! scenarios, then pin the encoded-datum and tipb protobuf boundaries owned
//! by the adjacent codec layer.

use chrono::Utc;
use tidb_datatype::Datum;
use tidb_stats::{
    copy_fm_sketch, decode_fm_sketch, encode_fm_sketch, fm_sketch_from_proto, fm_sketch_ndv,
    fm_sketch_to_proto, hash_datum, hash_row, hash_row_with_error_policy, insert_encoded_row,
    insert_encoded_value, insert_row_value, insert_value, merge_fm_sketch, FmSketch,
    FmSketchCodecError, FmSketchProto, MAX_SKETCH_SIZE,
};

fn source_statistics_values(count: usize) -> Vec<Datum> {
    let start = 1_000;
    let mut values = vec![Datum::Int(0); count];
    for value in values.iter_mut().take(start).skip(1) {
        *value = Datum::Int(2);
    }
    for (position, value) in values.iter_mut().enumerate().skip(start) {
        let mut integer = position as i64;
        // Go's two mutation loops begin at `start` and then advance by their
        // stride, so both schedules are relative to that nonzero origin.
        if (position - start) % 3 == 0 {
            integer += 1;
        }
        if (position - start) % 5 == 0 {
            integer += 2;
        }
        *value = Datum::Int(integer);
    }
    values.sort_by_key(|value| match value {
        Datum::Int(integer) => *integer,
        other => panic!("source fixture contains only integers, not {other:?}"),
    });
    values
}

fn build_source_sketch(values: &[Datum]) -> FmSketch {
    let mut sketch = FmSketch::new(1_000);
    for value in values {
        insert_value(&mut sketch, &Utc, value).unwrap();
    }
    sketch
}

#[test]
fn source_threshold_advances_mask_and_retains_zero_suffixes() {
    let mut sketch = FmSketch::new(2);
    sketch.insert_hash(1);
    sketch.insert_hash(2);
    assert_eq!(sketch.mask(), 0);
    assert_eq!(sketch.len(), 2);
    assert_eq!(sketch.ndv(), 2);

    // The third hash crosses maxSize.  Go advances mask 0 -> 1 and keeps the
    // even values (2 and 4), so the estimate remains 2 * 2.
    sketch.insert_hash(4);
    assert_eq!(sketch.mask(), 1);
    assert_eq!(sketch.len(), 2);
    assert!(sketch.contains(2));
    assert!(sketch.contains(4));
    assert!(!sketch.contains(1));
    assert_eq!(sketch.ndv(), 4);
}

#[test]
fn source_duplicate_insert_does_not_advance_when_threshold_is_zero() {
    // Go master's `mergeHashValue` (c765e5bb969) returns on a hash already in
    // the set before the size check, so only a new hash advances the level.
    let mut sketch = FmSketch::new(0);
    sketch.insert_hash(0);
    assert_eq!(sketch.mask(), 1);
    sketch.insert_hash(0);
    assert_eq!(sketch.mask(), 1);
    assert_eq!(sketch.len(), 1);
    assert_eq!(sketch.ndv(), 2);
}

#[test]
fn source_merge_raises_mask_filters_destination_and_replays_source() {
    let mut destination = FmSketch::new(10);
    destination.insert_hash(1);
    destination.insert_hash(2);

    let mut source = FmSketch::new(1);
    source.insert_hash(1);
    source.insert_hash(2);
    assert_eq!(source.mask(), 1);
    assert!(source.contains(2));
    assert!(!source.contains(1));

    destination.merge(&source);
    assert_eq!(destination.mask(), 1);
    assert_eq!(destination.len(), 1);
    assert!(destination.contains(2));
    assert_eq!(destination.ndv(), 2);
}

#[test]
fn source_copy_and_memory_shape_are_independent() {
    let mut sketch = FmSketch::new(MAX_SKETCH_SIZE);
    sketch.insert_hashes([7, 9, 7]);
    let clone = sketch.clone();

    assert_eq!(clone.mask(), sketch.mask());
    assert_eq!(clone.len(), sketch.len());
    assert_eq!(clone.ndv(), sketch.ndv());
    assert_eq!(sketch.memory_usage(), 80 + 30 * sketch.len() as u64);

    sketch.insert_hash(11);
    assert_eq!(clone.len(), 2);
    assert!(!clone.contains(11));
}

#[test]
fn source_signed_constructor_and_nil_receiver_boundaries_match() {
    let negative = std::panic::catch_unwind(|| tidb_stats::fmsketch::FmSketch::new_fm_sketch(-1));
    assert!(negative.is_err(), "Go make(map, negative) panics");
    assert!(FmSketch::new_fm_sketch(0).is_empty());

    assert_eq!(copy_fm_sketch(None), None);
    assert_eq!(fm_sketch_ndv(None), 0);
    merge_fm_sketch(None, None);

    let mut destination = FmSketch::new_fm_sketch(2);
    destination.insert_hash(2);
    let before = destination.clone();
    merge_fm_sketch(Some(&mut destination), None);
    assert_eq!(destination, before);

    let copied = copy_fm_sketch(Some(&destination)).unwrap();
    destination.insert_hash(4);
    assert_eq!(copied.sorted_hashes(), [2]);
    assert_eq!(fm_sketch_ndv(Some(&copied)), copied.ndv());
}

#[test]
fn source_proto_nil_empty_and_raw_state_boundaries_match() {
    assert_eq!(fm_sketch_to_proto(None), FmSketchProto::default());
    assert!(fm_sketch_from_proto(None).is_none());
    let proto = FmSketchProto {
        multi_hashset: vec![],
        mask: 3,
        hashset: vec![8, 8, 12],
    };
    let restored = fm_sketch_from_proto(Some(&proto)).unwrap();
    assert_eq!(restored.mask(), 3);
    assert_eq!(restored.max_size(), 0);
    assert_eq!(restored.sorted_hashes(), [8, 12]);
}

#[test]
fn source_wire_round_trip_and_packed_repeated_values_match() {
    assert_eq!(encode_fm_sketch(None), None);
    assert_eq!(decode_fm_sketch(None).unwrap(), None);
    assert_eq!(
        encode_fm_sketch(Some(&FmSketch::new(8))),
        Some(vec![0x08, 0x00])
    );
    let decoded_empty = decode_fm_sketch(Some(&[])).unwrap().unwrap();
    assert!(decoded_empty.is_empty());
    assert_eq!(decoded_empty.max_size(), MAX_SKETCH_SIZE);
    let sketch = FmSketch::from_raw_parts(1, 5, [2, 4, 6]);
    let bytes = encode_fm_sketch(Some(&sketch)).unwrap();
    let decoded = decode_fm_sketch(Some(&bytes)).unwrap().unwrap();
    assert_eq!(decoded.mask(), 1);
    assert_eq!(decoded.max_size(), MAX_SKETCH_SIZE);
    assert_eq!(decoded.sorted_hashes(), [2, 4, 6]);

    let packed = [0x08, 0x01, 0x12, 0x03, 0x02, 0x04, 0x06, 0x18, 0x09];
    assert_eq!(
        decode_fm_sketch(Some(&packed))
            .unwrap()
            .unwrap()
            .sorted_hashes(),
        [2, 4, 6]
    );
}

#[test]
fn source_wire_rejects_malformed_inputs() {
    assert_eq!(
        tidb_stats::fmsketch_codec::decode_fm_sketch(Some(&[0x08])).unwrap_err(),
        FmSketchCodecError::Truncated
    );
    assert_eq!(
        decode_fm_sketch(Some(&[0x0b])).unwrap_err(),
        FmSketchCodecError::InvalidWireType
    );
    // The generated Go code shifts the tenth byte's high bits out; only a
    // continued tenth byte overflows.
    let tenth = |last: u8| [0x08, 0x82, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, last];
    assert_eq!(decode_fm_sketch(Some(&tenth(0x02))).unwrap().unwrap().mask(), 2);
    assert_eq!(decode_fm_sketch(Some(&tenth(0x80))).unwrap_err(), FmSketchCodecError::VarintOverflow);
    // A leading zero byte is the sampled sketch marker (6e7213df1bb); version
    // 0 is not one Go decodes.
    assert_eq!(decode_fm_sketch(Some(&[0x00, 0x00])).unwrap_err(), FmSketchCodecError::UnsupportedSampledFormat);
    for wrong_known_wire in [
        &[0x0a, 0x00][..],
        &[0x15, 0x00, 0x00, 0x00, 0x00][..],
        &[0x1c][..],
    ] {
        assert_eq!(
            decode_fm_sketch(Some(wrong_known_wire)).unwrap_err(),
            FmSketchCodecError::InvalidWireType
        );
    }
}

/// Go `DecodeFMSketch` of the same bytes: field 3 is `multi_hashset`, unknown
/// groups are balanced by depth only, and a field number is its low 32 bits.
#[test]
fn unknown_sketch_fields_are_passed_as_in_go() {
    use FmSketchCodecError::{InvalidWireType, Truncated};
    let decode = |data: &[u8]| decode_fm_sketch(Some(data)).map(|sketch| sketch.unwrap().ndv());
    assert_eq!(decode(&[0x23, 0x28, 0x01, 0x24]), Ok(0));
    assert_eq!(decode(&[0x23, 0x2c]), Ok(0));
    assert_eq!(decode(&[0x23, 0x03, 0x04, 0x24]), Ok(0));
    assert_eq!(decode(&[0x1a, 0x01, 0x05]), Ok(0));
    assert_eq!(decode(&[0xa0, 0x80, 0x80, 0x80, 0x80, 0x01, 0x05]), Ok(0));
    assert_eq!(decode(&[0x90, 0x80, 0x80, 0x80, 0x80, 0x01, 0x05]), Ok(1));
    for refused in [
        &[0x1b, 0x20, 0x01, 0x1c][..],
        &[0x1d, 0, 0, 0, 0],
        &[0x24],
        &[0x82, 0x80, 0x80, 0x80, 0x80, 0x01, 0x01, 0x05],
    ] {
        assert_eq!(decode(refused), Err(InvalidWireType), "{refused:x?}");
    }
    for short in [&[0x23][..], &[0x25, 0, 0]] {
        assert_eq!(decode(short), Err(Truncated), "{short:x?}");
    }
}

#[test]
fn source_encoded_value_and_row_hash_the_same_stream() {
    let mut value = FmSketch::new(8);
    insert_encoded_value(&mut value, b"abc");
    let mut row = FmSketch::new(8);
    insert_encoded_row(&mut row, [b"a".as_slice(), b"bc".as_slice()]);
    assert_eq!(value, row);
    assert_eq!(value.len(), 1);
}

#[test]
fn source_typed_insert_value_and_row_own_the_datum_encoding() {
    let values = [Datum::Int(1), Datum::Bytes(b"abc".to_vec())];
    let encoded_first = tidb_codec::encode_value(&values[..1]).unwrap();
    assert_eq!(
        hash_datum(&Utc, &values[0]).unwrap(),
        tidb_stats::hash_bytes(&encoded_first).h1
    );

    let encoded_row = tidb_codec::encode_value(&values).unwrap();
    assert_eq!(
        hash_row(&Utc, &values).unwrap(),
        tidb_stats::hash_bytes(&encoded_row).h1
    );

    let mut typed_value = FmSketch::new(8);
    insert_value(&mut typed_value, &Utc, &values[0]).unwrap();
    let mut encoded_value = FmSketch::new(8);
    insert_encoded_value(&mut encoded_value, &encoded_first);
    assert_eq!(typed_value, encoded_value);

    let mut typed_row = FmSketch::new(8);
    insert_row_value(&mut typed_row, &Utc, &values).unwrap();
    let mut encoded_row_sketch = FmSketch::new(8);
    insert_encoded_value(&mut encoded_row_sketch, &encoded_row);
    assert_eq!(typed_row, encoded_row_sketch);
}

#[test]
fn source_statement_error_policy_controls_partial_hashing_and_row_continuation() {
    let raw = Datum::Raw(b"unsupported".to_vec());
    assert!(hash_datum(&Utc, &raw).is_err());

    let mut warnings = 0;
    let warned_hash =
        tidb_stats::fmsketch_codec::hash_datum_with_error_policy(&Utc, &raw, |value, _| {
            assert!(matches!(value, Datum::Raw(_)));
            warnings += 1;
            Ok::<_, std::convert::Infallible>(Vec::new())
        })
        .unwrap();
    assert_eq!(warnings, 1);
    assert_eq!(warned_hash, tidb_stats::hash_bytes(&[]).h1);

    let values = [Datum::Int(1), raw, Datum::Int(2)];
    let hash_chunk_selected = hash_row_with_error_policy(&Utc, &values, |_, _| {
        Ok::<_, std::convert::Infallible>(Vec::new())
    })
    .unwrap();
    let mut expected = tidb_codec::encode_value(&values[..1]).unwrap();
    expected.extend_from_slice(&tidb_codec::encode_value(&values[2..]).unwrap());
    assert_eq!(hash_chunk_selected, tidb_stats::hash_bytes(&expected).h1);

    let strict: Result<u64, &str> = hash_row_with_error_policy(&Utc, &values, |_, _| Err("strict"));
    assert_eq!(strict, Err("strict"));
}

#[test]
fn source_original_statistics_fixture_pins_typed_ndv_merge_and_coding() {
    // `createTestStatisticsSamples` is shared support owned by main_test.go.
    // Its 10,000-row sample, 100,000-row record column, and monotone primary
    // key are the original high-volume FM-sketch oracles. Keeping the
    // generator here (rather than recording its answers as raw hashes) makes
    // any Datum codec or FM admission mutation cross the same boundary as Go.
    let sample = source_statistics_values(10_000);
    let record_column = source_statistics_values(100_000);
    let primary_key = (0..100_000)
        .map(|value| Datum::Int(value as i64))
        .collect::<Vec<_>>();

    let sample_sketch = build_source_sketch(&sample);
    let record_sketch = build_source_sketch(&record_column);
    let primary_sketch = build_source_sketch(&primary_key);
    assert_eq!(sample_sketch.ndv(), 6_232);
    assert_eq!(record_sketch.ndv(), 73_344);
    assert_eq!(primary_sketch.ndv(), 100_480);

    let mut merged = sample_sketch.clone();
    merged.merge(&primary_sketch);
    merged.merge(&record_sketch);
    assert_eq!(merged.ndv(), 100_480);

    for expected in [&sample_sketch, &record_sketch, &primary_sketch] {
        let proto = fm_sketch_to_proto(Some(expected));
        let from_proto = fm_sketch_from_proto(Some(&proto)).unwrap();
        assert_eq!(from_proto.mask(), expected.mask());
        assert_eq!(from_proto.sorted_hashes(), expected.sorted_hashes());

        let wire = tidb_stats::fmsketch_codec::encode_fm_sketch(Some(expected)).unwrap();
        let decoded = decode_fm_sketch(Some(&wire)).unwrap().unwrap();
        assert_eq!(decoded.ndv(), expected.ndv());
    }
}

fn sampled(hashset: &[u64], multi: &[u64], rows: i64, samples: i64, nulls: i64) -> FmSketch {
    FmSketch::new_sampled(0, hashset, multi, tidb_stats::NdvCounts { rows, samples, nulls })
}

/// Go `SubTestSampledNDV` (c765e5bb969, 6e7213df1bb).
#[test]
fn sampled_ndv_matches_source() {
    let left = sampled(&[1, 3], &[2], 50, 5, 10);
    let right = sampled(&[1, 4], &[], 30, 3, 10);
    for (a, b) in [(&left, &right), (&right, &left)] {
        let mut merged = a.clone();
        merged.merge(b);
        assert_eq!(merged.sorted_hashes(), [1, 2, 3, 4]);
        assert!(merged.repeated(1) && merged.repeated(2) && !merged.repeated(3) && !merged.repeated(4));
        assert_eq!(merged.ndv(), 8);
        assert_eq!(merged.ndv_counts().unwrap().nulls, 20);
        assert_eq!(merged.memory_usage(), 80 + 30 * 4 + 24);

        let data = encode_fm_sketch(Some(&merged)).unwrap();
        // The zero marker is an invalid protobuf tag.
        assert_eq!(data[0], 0);
        let restored = decode_fm_sketch(Some(&data)).unwrap().unwrap();
        assert_eq!(restored, merged);
        let mut unsupported = data.clone();
        unsupported[1] = 2;
        assert_eq!(decode_fm_sketch(Some(&unsupported)), Err(FmSketchCodecError::UnsupportedSampledFormat));
    }

    // decode invalid payload: header only, missing sketch, sample count or
    // NULL count, extra sketches or NULL counts.
    let empty_sketch = [0x22, 0x02, 0x08, 0x00];
    for payload in [
        vec![],
        vec![0x10, 0x00, 0x40, 0x00],
        [vec![0x10, 0x00], empty_sketch.to_vec()].concat(),
        [empty_sketch.to_vec(), vec![0x40, 0x00]].concat(),
        [vec![0x10, 0x00], empty_sketch.to_vec(), empty_sketch.to_vec(), vec![0x40, 0x00]].concat(),
        [vec![0x10, 0x00, 0x10, 0x00], empty_sketch.to_vec(), vec![0x40, 0x00]].concat(),
    ] {
        let data = [vec![0, 1], payload].concat();
        assert_eq!(decode_fm_sketch(Some(&data)), Err(FmSketchCodecError::InvalidSampledPayload), "{data:?}");
    }

    // ANALYZE merges the responses into sketches it allocated beforehand.
    let mut root = FmSketch::new(MAX_SKETCH_SIZE);
    for sketch in [&left, &FmSketch::new(MAX_SKETCH_SIZE), &right] {
        root.merge(sketch);
    }
    assert_eq!(root.ndv_counts().unwrap().rows, 80);
    assert_eq!(root.ndv(), 8);

    let mut empty = sampled(&[], &[], 10, 0, 0);
    assert_eq!(empty.ndv(), 0);
    empty.merge(&left);
    assert_eq!(empty.ndv_counts().unwrap().rows, 60);
    assert_eq!(empty.ndv_counts().unwrap().samples, 5);
    assert_eq!(empty.ndv(), 8);

    // Without sampled rows or non-NULL rows, NDV is zero.
    for (rows, samples, nulls) in [(0, 0, 0), (200, 0, 0), (10, 2, 10)] {
        let sketch = sampled(&[], &[], rows, samples, nulls);
        assert_eq!(sketch.ndv(), 0);
        let data = encode_fm_sketch(Some(&sketch)).unwrap();
        assert_eq!(decode_fm_sketch(Some(&data)).unwrap().unwrap(), sketch);
    }

    // The global merge keeps the scale of each partition's singletons,
    // sqrt(400/100) = 2 and sqrt(900/100) = 3. A value seen in two
    // partitions or in full input counts once.
    let mut full = FmSketch::new(MAX_SKETCH_SIZE);
    full.insert_hash(1);
    full.insert_hash(5);
    let partitions = [sampled(&[1, 2], &[3], 400, 100, 0), sampled(&[2, 4], &[], 900, 100, 0), full.clone()];
    for order in [[0, 1, 2], [0, 2, 1], [1, 0, 2], [1, 2, 0], [2, 0, 1], [2, 1, 0]] {
        let mut merged = tidb_stats::PartitionNdvMerger::default();
        for i in order {
            merged.merge(Some(partitions[i].clone()));
        }
        assert!(merged.sampled());
        assert_eq!(merged.ndv(), 4 + 3, "{order:?}");
    }
    let mut plain = tidb_stats::PartitionNdvMerger::default();
    plain.merge(Some(full.clone()));
    plain.merge(Some(full.clone()));
    assert!(!plain.sampled());
    assert_eq!(plain.ndv(), 2);
    // Leveling up drops hashes together with their scales.
    let mut small = sampled(&[1, 2], &[], 400, 100, 0);
    small.set_max_size(2);
    let mut leveled = tidb_stats::PartitionNdvMerger::default();
    leveled.merge(Some(small));
    leveled.merge(Some(sampled(&[4], &[], 900, 100, 0)));
    assert_eq!(leveled.ndv(), 2 * (2 + 3));
    assert_eq!(leveled.mask(), Some(1));
    let coarser = FmSketch::new_sampled(3, &[4, 8], &[], tidb_stats::NdvCounts { rows: 1600, samples: 100, nulls: 0 });
    leveled.merge(Some(coarser));
    assert_eq!(leveled.mask(), Some(3));
    assert_eq!(leveled.ndv(), 4 * (1 + 4));
    // Missing sketches do not change the sole partition's sampled bounds.
    let mut single = tidb_stats::PartitionNdvMerger::default();
    single.merge(None);
    assert_eq!(single.ndv(), 0);
    assert!(!single.sampled());
    single.merge(Some(sampled(&[1], &[], 10, 1, 9)));
    single.merge(None);
    assert_eq!(single.ndv(), 1);
    assert!(single.sampled());
}
