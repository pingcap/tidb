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

use super::*;
use crate::chunk::Chunk;
use crate::column::Column;
use crate::iterator::ChunkIterator;
use tidb_datatype::Decimal;

#[test]
fn medium_string_retains_appended_backing_across_refill() {
    let value = [0xff; 64];
    for batched in [false, true] {
        let mut column = Column::new_var_len_column(2);
        if batched {
            column.append_byte_rows(
                [Some((value.len(), std::iter::once(value.as_slice()))), None].into_iter(),
            );
        } else {
            column.append_bytes(&value);
            column.append_null();
        }

        let retained = column.get_string(0);
        assert_eq!(retained.as_bytes().as_ptr(), column.get_bytes(0).as_ptr());
        assert!(column.get_string(1).is_empty());
        assert!(column.retain_cell_bytes(0, None).is_none());

        column.reset();
        if batched {
            column.append_byte_rows(std::iter::once(Some((
                b"refilled".len(),
                std::iter::once(b"refilled".as_slice()),
            ))));
        } else {
            column.append_bytes(b"refilled");
        }
        assert_eq!(column.get_string(0).as_bytes(), b"refilled");
        assert_eq!(retained.as_bytes(), &value);
    }
}

#[test]
fn fallible_byte_rows_keep_completed_cells_and_discard_partial_cells() {
    let mut column = Column::new_var_len_column(2);
    column.append_bytes(b"first");
    let result = column.try_append_byte_rows(24, |row, cell| {
        cell.append(b"[");
        cell.append_pattern(b"ab", 5);
        cell.append(b"]");
        match row {
            0 => Ok(true),
            1 => Ok(false),
            _ => Err("row error"),
        }
    });
    assert_eq!(result, Err("row error"));
    assert_eq!(column.rows(), 3);
    assert_eq!(column.get_raw(0), b"first");
    assert_eq!(column.get_raw(1), b"[ababa]");
    assert!(column.is_null(2));
    assert_eq!(column.get_raw(2), b"");
    column.append_bytes(b"last");
    assert_eq!(column.get_raw(3), b"last");
    assert_eq!(column.null_count(), 1);
}

/// Stands in for Go's `rand` in the reconstruct tests: those tests draw a
/// fresh random selection and null pattern on every run, so a fixed
/// generator run over several seeds keeps the same coverage while staying
/// reproducible when it fails.
struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    /// Go `rand.Intn(10)`.
    fn intn10(&mut self) -> u64 {
        self.next_u64() % 10
    }

    /// Go `rand.Int63()`.
    fn int63(&mut self) -> i64 {
        (self.next_u64() >> 1) as i64
    }
}

/// Go `TestReconstructFixedLen` (`pkg/util/chunk/column_test.go:432`).
#[test]
fn reconstruct_fixed_len() {
    for seed in 1..=8u64 {
        let mut rng = Rng(seed);
        let mut col = Column::new_column(
            &FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            1024,
        );
        let mut results: Vec<i64> = Vec::with_capacity(1024);
        let mut nulls: Vec<bool> = Vec::with_capacity(1024);
        let mut sel: Vec<usize> = Vec::with_capacity(1024);
        for i in 0..1024 {
            if rng.intn10() < 6 {
                sel.push(i);
            }
            if rng.intn10() < 2 {
                col.append_null();
                nulls.push(true);
                results.push(0);
                continue;
            }
            let v = rng.int63();
            col.append_int64(v);
            results.push(v);
            nulls.push(false);
        }

        col.reconstruct(&sel);
        let mut null_cnt = 0;
        for (n, &i) in sel.iter().enumerate() {
            if nulls[i] {
                null_cnt += 1;
                assert!(col.is_null(n), "seed {seed}: row {n} should be null");
            } else {
                assert_eq!(results[i], col.get_int64(n), "seed {seed}: row {n}");
            }
        }
        assert_eq!(col.null_count(), null_cnt);
        assert_eq!(sel.len(), col.length);

        for i in 0..128i64 {
            if i % 2 == 0 {
                col.append_null();
            } else {
                col.append_int64(i * i * i);
            }
        }

        assert_eq!(sel.len(), col.length - 128);
        assert_eq!(null_cnt + 128 / 2, col.null_count());
        for i in 0..128usize {
            if i % 2 == 0 {
                assert!(col.is_null(sel.len() + i));
            } else {
                let v = i as i64;
                assert_eq!(v * v * v, col.get_int64(sel.len() + i));
                assert!(!col.is_null(sel.len() + i));
            }
        }
    }
}

/// Go `TestReconstructVarLen` (`pkg/util/chunk/column_test.go:488`).
#[test]
fn reconstruct_var_len() {
    for seed in 1..=8u64 {
        let mut rng = Rng(seed);
        let mut col = Column::new_column(
            &FieldType::new(tidb_datatype::FieldTypeCode::VarString),
            1024,
        );
        let mut results: Vec<String> = Vec::with_capacity(1024);
        let mut nulls: Vec<bool> = Vec::with_capacity(1024);
        let mut sel: Vec<usize> = Vec::with_capacity(1024);
        for i in 0..1024 {
            if rng.intn10() < 6 {
                sel.push(i);
            }
            if rng.intn10() < 2 {
                col.append_null();
                nulls.push(true);
                results.push(String::new());
                continue;
            }
            let v = rng.int63().to_string();
            col.append_string(&v);
            results.push(v);
            nulls.push(false);
        }

        col.reconstruct(&sel);
        let mut null_cnt = 0;
        for (n, &i) in sel.iter().enumerate() {
            if nulls[i] {
                null_cnt += 1;
                assert!(col.is_null(n), "seed {seed}: row {n} should be null");
            } else {
                assert_eq!(
                    col.get_bytes(n).as_ref(),
                    results[i].as_bytes(),
                    "seed {seed}: row {n}"
                );
            }
        }
        assert_eq!(col.null_count(), null_cnt);
        assert_eq!(sel.len(), col.length);

        for i in 0..128usize {
            if i % 2 == 0 {
                col.append_null();
            } else {
                col.append_string((i * i * i).to_string());
            }
        }

        assert_eq!(sel.len(), col.length - 128);
        assert_eq!(null_cnt + 128 / 2, col.null_count());
        for i in 0..128usize {
            if i % 2 == 0 {
                assert!(col.is_null(sel.len() + i));
            } else {
                assert_eq!(
                    col.get_bytes(sel.len() + i).as_ref(),
                    (i * i * i).to_string().as_bytes()
                );
                assert!(!col.is_null(sel.len() + i));
            }
        }
    }
}

#[test]
fn short_reconstruction_copies_match_overlapping_slice_copies() {
    let original: Vec<u8> = (0..80).collect();
    for len in 8..32 {
        for source in 0..=original.len() - len {
            for destination in 0..=original.len() - len {
                let mut expected = original.clone();
                expected.copy_within(source..source + len, destination);
                let mut actual = original.clone();
                if len < 16 {
                    copy_cell_ends_within::<8>(&mut actual, source..source + len, destination);
                } else {
                    copy_cell_ends_within::<16>(&mut actual, source..source + len, destination);
                }
                assert_eq!(actual, expected);
            }
        }
    }
}

#[test]
fn reconstruct_one_wire_cell_keeps_the_initialized_tail() {
    let values = [101, 202, 303, 404];
    for (row, present) in [(3, true), (2, false)] {
        let mut column = Column::new_fixed_len_column(8, values.len());
        for value in values {
            column.append_int64(value);
        }
        column.set_null(row, !present);
        let wire = bytes::Bytes::from(column.data.snapshot());
        column.data = SharedBytes::from_bytes(wire.clone());
        column.reconstruct(&[row]);

        let source = if present { row } else { 0 };
        assert_eq!(column.is_null(0), !present);
        assert_eq!(column.get_raw(0).as_ptr(), wire[source * 8..].as_ptr());
        assert_eq!(column.get_data_cap(), wire.len());

        column.reset();
        column.resize_int64(values.len(), true);
        let mut expected = values;
        expected[0] = values[source];
        for (index, value) in expected.into_iter().enumerate() {
            assert_eq!(column.get_int64(index), value);
            assert!(column.is_null(index));
        }
        assert_eq!(&wire[..8], &values[0].to_ne_bytes());
    }
}

#[test]
fn reconstruct_one_wire_string_preserves_capacity_on_append() {
    let mut column = Column::new_var_len_column(4);
    for value in ["first", "second", "third", "fourth"] {
        column.append_string(value);
    }
    let wire = bytes::Bytes::from(column.data.snapshot());
    let offset_bytes = column.offsets.iter().flat_map(i64::to_ne_bytes).collect::<Vec<_>>();
    column.offsets.replace_wire(bytes::Bytes::from(offset_bytes));
    column.data = SharedBytes::from_string_bytes(std::sync::Arc::new(wire.clone()), 0..wire.len());
    let offset_capacity = column.get_offset_cap();
    column.reconstruct(&[1]);
    assert_eq!(column.get_raw(0).as_ptr(), wire[5..].as_ptr());
    assert_eq!(column.get_raw(0).as_ref(), b"second");
    column.append_string("new");
    assert_eq!(column.get_raw(0).as_ref(), b"second");
    assert_eq!(column.get_raw(1).as_ref(), b"new");
    assert_eq!(column.get_data_cap(), wire.len());
    assert_eq!(column.get_offset_cap(), offset_capacity);
    assert_eq!(wire.as_ref(), b"firstsecondthirdfourth");
}

#[test]
fn reconstruct_contiguous_wire_strings_checks_null_cell_width() {
    for stale in [false, true] {
        let mut column = Column::new_var_len_column(4);
        column.append_string("first");
        if stale {
            column.append_string("stale");
            column.set_null(1, true);
        } else {
            column.append_null();
        }
        column.append_string("third");
        column.append_string("fourth");
        let wire = bytes::Bytes::from(column.data.snapshot());
        column.data = SharedBytes::from_string_bytes(std::sync::Arc::new(wire.clone()), 0..wire.len());
        column.reconstruct(&[1, 2]);

        assert!(column.is_null(0));
        assert!(column.get_raw(0).is_empty());
        assert_eq!(column.get_raw(1).as_ref(), b"third");
        if !stale {
            assert_eq!(column.get_raw(1).as_ptr(), wire[5..].as_ptr());
        }
        assert_eq!(column.get_data_cap(), wire.len());
    }
}

#[test]
fn reconstruct_frozen_preserves_null_payload_and_capacity() {
    let mut fixed = Column::new_fixed_len_column(8, 5);
    for value in [101, 202, 303, 404, 505] {
        fixed.append_int64(value);
    }
    fixed.null_bitmap[0] &= !(1 << 2);

    let mut variable = Column::new_var_len_column(5);
    for value in ["stale-null", "second", "", "fourth", "fifth"] {
        variable.append_string(value);
    }
    variable.null_bitmap[0] &= !1;

    for (column, selection) in [(fixed, [1, 2, 4]), (variable, [0, 1, 4])] {
        let mut expected = column.copy_construct();
        expected.reconstruct(&selection);
        let mut frozen = column;
        let raw = frozen.data.snapshot();
        let wire_data = bytes::Bytes::copy_from_slice(&raw);
        frozen.data = SharedBytes::from_bytes(wire_data.clone());
        if !frozen.is_fixed() {
            let wire_offsets = frozen
                .offsets
                .as_slice()
                .iter()
                .flat_map(i64::to_ne_bytes)
                .collect::<Vec<_>>();
            frozen.offsets.replace_wire(bytes::Bytes::from(wire_offsets));
            let cells = frozen.raw_cells();
            let read = cells.variable_cells();
            for row in 0..frozen.rows() {
                assert_eq!(read(row), frozen.get_raw(row).as_ref());
            }
        }
        let data_capacity = frozen.get_data_cap();
        let offset_capacity = frozen.get_offset_cap();
        frozen.reconstruct(&selection);
        assert_eq!(frozen, expected);
        assert_eq!(frozen.get_data_cap(), data_capacity);
        assert_eq!(frozen.get_offset_cap(), offset_capacity);
        assert_eq!(wire_data.as_ref(), raw.as_slice());
    }
}

#[test]
fn reconstruct_frozen_prefix_retains_bytes_and_capacity_until_mutated() {
    let mut fixed = Column::new_fixed_len_column(8, 32);
    let mut variable = Column::new_var_len_column(32);
    for row in 0..32 {
        fixed.append_int64(row);
        if row == 1 {
            variable.append_null();
        } else {
            variable.append_string(format!("row{row}"));
        }
    }
    for mut column in [fixed, variable] {
        let wire = bytes::Bytes::from(column.data.snapshot());
        let cap = wire.len();
        column.data = if column.is_fixed() {
            SharedBytes::from_bytes(wire.clone())
        } else {
            SharedBytes::from_string_bytes(std::sync::Arc::new(wire.clone()), 0..cap)
        };
        let original = column.get_raw(0).to_vec();
        column.reconstruct(&[0, 1, 2]);
        assert!(column.data.is_frozen());
        assert_eq!(column.get_raw(0).as_ptr(), wire.as_ptr());
        assert_eq!(column.get_data_cap(), cap);
        assert_eq!(column.rows(), 3);

        column.append_own_range(0, 1);
        assert!(!column.data.is_frozen());
        assert_eq!(column.get_data_cap(), cap);
        assert_eq!(column.get_raw(3).as_ref(), original.as_slice());
        assert_eq!(&wire[..original.len()], original.as_slice());
    }
}

#[test]
fn reconstruct_wire_preserves_bytes_reexposed_by_resize_and_shallow_copy() {
    let mut source = Column::new_fixed_len_column(8, 32);
    for row in 0..32 {
        source.append_int64(row * 13 + 2);
    }
    let wire = bytes::Bytes::from(source.data.snapshot());
    for selection in [[0, 1, 2], [1, 8, 19]] {
        for follow_on in ["resize", "shallow", "append"] {
            let mut expected = source.copy_construct();
            expected.reconstruct(&selection);
            let mut column = source.copy_construct();
            column.data = SharedBytes::from_bytes(wire.clone());
            column.reconstruct(&selection);
            match follow_on {
                "shallow" => {
                    let mut view = column.data.share_range(0, 8);
                    view.set(0, 0xcd);
                    expected.data.set(0, 0xcd);
                }
                "append" => {
                    column.copy_rows_from(&source, &[17]);
                    expected.copy_rows_from(&source, &[17]);
                }
                _ => {}
            }
            column.resize_int64(16, true);
            expected.resize_int64(16, true);

            assert_eq!(column, expected);
            assert_eq!(column.get_data_cap(), source.get_data_cap());
            assert_eq!(wire[0], 2);
        }
    }
}

/// A range append is the hot path used when a response or executor chunk is
/// folded into its output.  Compare the batched implementation with the
/// source cell-by-cell path across aligned, partially aligned and unrelated
/// source/destination bit offsets for both column layouts.
#[test]
fn append_range_from_matches_cell_appends_for_all_bitmap_alignments() {
    for field_type in [
        FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        FieldType::new(tidb_datatype::FieldTypeCode::VarString),
    ] {
        let mut source = Column::new_column(&field_type, 40);
        for row in 0..32 {
            if row % 5 == 0 {
                source.append_null();
            } else if source.is_fixed() {
                source.append_int64(row);
            } else {
                source.append_string(format!("v{row}"));
            }
        }

        let mut actual = Column::new_column(&field_type, 0);
        let mut expected = Column::new_column(&field_type, 0);
        // The first range exercises a byte-aligned bulk copy.  The following
        // ranges cover source/destination offsets that do and do not match.
        for &(begin, end) in &[(0, 24), (1, 17), (8, 32), (3, 11)] {
            actual.append_range_from(&source, begin, end);
            for row in begin..end {
                expected.append_cell_by_cell(&source, row);
            }
            assert_eq!(actual.length, expected.length);
            assert_eq!(actual.null_bitmap, expected.null_bitmap);
            assert_eq!(actual.offsets, expected.offsets);
            assert_eq!(actual.data.snapshot(), expected.data.snapshot());
        }
    }
}

#[test]
fn range_append_matches_scalar_metadata_when_reusing_or_growing_buffers() {
    for length in 32..40 {
        let mut source = Column::new_var_len_column(length);
        for row in 0..length {
            if (row * 7 + row / 3) % 5 < 2 {
                source.append_null();
            } else {
                source.append_string(format!("row{row}"));
            }
        }
        for begin in 0..8 {
            for count in [0, 1, 8, 9, 17, length - begin] {
                let end = begin + count;
                for reserve in [0, length * 2] {
                    let mut expected = source.copy_construct();
                    let mut distinct = source.copy_construct();
                    let mut overlap = source.copy_construct();
                    for column in [&mut expected, &mut distinct, &mut overlap] {
                        column.null_bitmap.reserve(reserve);
                        column.offsets.reserve(reserve);
                    }
                    for row in begin..end {
                        expected.append_cell_by_cell(&source, row);
                    }
                    distinct.append_range_from(&source, begin, end);
                    overlap.append_own_range(begin, end);
                    for column in [distinct, overlap] {
                        assert_eq!(column, expected, "length {length}, rows {begin}..{end}");
                        assert_eq!(column.get_null_bitmap_cap(), expected.get_null_bitmap_cap());
                        assert_eq!(column.get_offset_cap(), expected.get_offset_cap());
                    }
                }
            }
        }
    }
}

#[test]
fn append_own_range_preserves_frozen_and_retained_payloads() {
    let mut source = Column::new_var_len_column(8);
    let first = vec![0xa7; 4096];
    source.append_bytes(&first);
    source.append_null();
    source.append_bytes(b"");
    source.append_bytes(b"tail");

    let mut expected = source.copy_construct();
    expected.append_range_from(&source, 0, 3);

    let wire_data = bytes::Bytes::from(source.data.snapshot());
    let wire_offsets = source
        .offsets
        .as_slice()
        .iter()
        .flat_map(i64::to_ne_bytes)
        .collect::<Vec<_>>();
    let mut frozen = source.copy_construct();
    frozen.data = SharedBytes::from_bytes(wire_data.clone());
    frozen.offsets.replace_wire(bytes::Bytes::from(wire_offsets));
    frozen.append_own_range(0, 3);
    assert_eq!(frozen, expected);
    assert_eq!(&wire_data[..first.len()], first.as_slice());

    source.data.retain_for_slices();
    let retained = source.get_string(0);
    source.append_own_range(0, 3);
    assert_eq!(source, expected);
    assert_eq!(retained.as_bytes(), first.as_slice());
}

#[test]
fn append_own_range_matches_snapshot_across_bitmap_alignments() {
    for field_type in [
        FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
        FieldType::new(tidb_datatype::FieldTypeCode::VarString),
    ] {
        for length in [32, 33] {
            let mut source = Column::new_column(&field_type, length);
            for row in 0..length {
                if row % 5 == 0 {
                    source.append_null();
                } else if source.is_fixed() {
                    source.append_int64(row as i64);
                } else {
                    source.append_string(format!("row{row}"));
                }
            }
            for (begin, end) in [(0, 0), (0, 1), (1, 18), (8, 32), (9, 27), (15, 31), (0, length)] {
                let mut expected = source.copy_construct();
                expected.append_range_from(&source, begin, end);
                let mut actual = source.copy_construct();
                actual.append_own_range(begin, end);
                assert_eq!(actual, expected, "rows {begin}..{end} of {length}");
            }
        }
    }
}

#[test]
fn fixed_int64_append_get_null() {
    let mut c = Column::new_fixed_len_column(8, 4);
    assert!(c.is_fixed());
    assert_eq!(c.type_size(), 8);
    c.append_int64(10);
    c.append_null();
    c.append_int64(-3);
    assert_eq!(c.rows(), 3);
    assert_eq!(c.get_int64(0), 10);
    assert!(!c.is_null(0));
    assert!(c.is_null(1));
    assert!(!c.is_null(2));
    assert_eq!(c.get_int64(2), -3);
}

#[test]
fn null_bitmap_spans_multiple_bytes() {
    let mut c = Column::new_fixed_len_column(8, 16);
    for i in 0..10 {
        if i % 2 == 0 {
            c.append_int64(i);
        } else {
            c.append_null();
        }
    }
    assert_eq!(c.rows(), 10);
    for i in 0..10 {
        assert_eq!(c.is_null(i as usize), i % 2 != 0, "row {i}");
    }
}

#[test]
fn float_and_uint_roundtrip() {
    let mut f = Column::new_fixed_len_column(8, 2);
    f.append_float64(3.5);
    f.append_float64(-1.25);
    assert_eq!(f.get_float64(0), 3.5);
    assert_eq!(f.get_float64(1), -1.25);

    let mut f32c = Column::new_fixed_len_column(4, 1);
    f32c.append_float32(2.5);
    assert_eq!(f32c.get_float32(0), 2.5);

    let mut u = Column::new_fixed_len_column(8, 1);
    u.append_uint64(u64::MAX);
    assert_eq!(u.get_uint64(0), u64::MAX);
}

#[test]
fn reset_clears_rows_keeps_kind() {
    let mut c = Column::new_fixed_len_column(8, 2);
    c.append_int64(7);
    c.reset();
    assert_eq!(c.rows(), 0);
    assert!(c.is_fixed());
    c.append_int64(9);
    assert_eq!(c.get_int64(0), 9);
}

#[test]
fn var_len_column_shape() {
    let c = Column::new_var_len_column(4);
    assert!(!c.is_fixed());
    assert_eq!(c.type_size(), VAR_ELEM_LEN);
}

#[test]
fn var_len_append_get_string_bytes_null() {
    let mut c = Column::new_var_len_column(4);
    c.append_string("hello");
    c.append_null();
    c.append_bytes(&[0x00, 0xff, 0x10]); // non-UTF8 binary
    c.append_string("");
    assert_eq!(c.rows(), 4);
    assert_eq!(c.get_bytes(0), b"hello");
    assert!(!c.is_null(0));
    // Null row has zero width and is flagged null.
    assert!(c.is_null(1));
    assert_eq!(c.get_bytes(1), b"");
    assert_eq!(c.get_bytes(2), &[0x00, 0xff, 0x10]);
    assert_eq!(c.get_raw(2), &[0x00, 0xff, 0x10]);
    assert_eq!(c.get_bytes(3), b"");
    assert!(!c.is_null(3)); // empty string is NOT null
}

/// The append side must produce the exact cell bytes Go's
/// `Column.AppendEnum`/`AppendSet` produce, because the chunk-codec
/// decoder (`tidb-codec`'s `decode_column_datums`) reads that layout: an
/// 8-byte native-endian value followed by the element name.
///
/// Captured from a real TiDB via a throwaway
/// `TestZZDumpTablesPriv` (`go test -tags=intest ./pkg/executor/`), which
/// printed `chunk.NewColumn(...).GetRaw(0)` for both types.
#[test]
fn enum_and_set_cells_are_the_bytes_go_writes() {
    use tidb_datatype::FieldTypeCode;
    let mut enums = Column::new_column(&FieldType::new(FieldTypeCode::Enum), 4);
    enums.append_enum(&MysqlEnum::new("bb", 2));
    assert_eq!(
        enums.get_raw(0),
        &[0x02, 0, 0, 0, 0, 0, 0, 0, b'b', b'b'],
        "Go printed: 02 00 00 00 00 00 00 00 62 62"
    );

    // `mysql.tables_priv`.`Table_priv` spells GRANT OPTION `Grant`, and its
    // element list puts it at bit 6, so `Select,Grant` is 1|64 = 0x41.
    let mut sets = Column::new_column(&FieldType::new(FieldTypeCode::Set), 4);
    sets.append_set(&MysqlSet::new("Select,Grant", 1 | 64));
    let mut expected = vec![0x41, 0, 0, 0, 0, 0, 0, 0];
    expected.extend_from_slice(b"Select,Grant");
    assert_eq!(sets.get_raw(0), expected.as_slice());
}

#[test]
fn enum_and_set_cells_round_trip_including_the_empty_and_null_ones() {
    use tidb_datatype::FieldTypeCode;
    let mut c = Column::new_column(&FieldType::new(FieldTypeCode::Set), 4);
    // Go's `getNameValue` answers the zero pair for a zero-width cell, and
    // an empty SET (`Value == 0`) is written with no name -- but Go still
    // writes the 8-byte prefix, so the cell is 8 bytes, not empty.
    c.append_set(&MysqlSet::new("", 0));
    c.append_null();
    c.append_set(&MysqlSet::new("Select,Update", 1 | 4));
    assert_eq!(c.get_set(0), MysqlSet::new("", 0));
    assert_eq!(c.get_raw(0).len(), 8);
    assert!(c.is_null(1));
    // A null cell is zero-width, which is exactly the case Go's
    // `getNameValue` short-circuits.
    assert_eq!(c.get_name_value(1), (GoString::default(), 0));
    assert_eq!(c.get_set(2), MysqlSet::new("Select,Update", 5));

    let mut e = Column::new_column(&FieldType::new(FieldTypeCode::Enum), 2);
    e.append_enum(&MysqlEnum::new("N", 1));
    e.append_enum(&MysqlEnum::new("Y", 2));
    assert_eq!(e.get_enum(0), MysqlEnum::new("N", 1));
    assert_eq!(e.get_enum(1), MysqlEnum::new("Y", 2));

    let mut raw = Column::new_column(&FieldType::new(FieldTypeCode::Enum), 2);
    raw.append_enum(&MysqlEnum::new(vec![0xff], 1));
    raw.append_set(&MysqlSet::new(vec![0xfe], 2));
    assert_eq!(raw.get_enum(0).name_bytes(), &[0xff]);
    assert_eq!(raw.get_set(1).name_bytes(), &[0xfe]);
}

#[test]
fn get_raw_fixed_and_var() {
    let mut f = Column::new_fixed_len_column(8, 1);
    f.append_int64(0x0102_0304_0506_0708);
    assert_eq!(f.get_raw(0), &0x0102_0304_0506_0708i64.to_ne_bytes());

    let mut v = Column::new_var_len_column(1);
    v.append_bytes(b"abc");
    assert_eq!(v.get_raw(0), b"abc");
}

#[test]
fn copy_construct_is_deep() {
    let mut c = Column::new_fixed_len_column(8, 2);
    c.append_int64(42);
    let d = c.copy_construct();
    assert_eq!(d.rows(), 1);
    assert_eq!(d.get_int64(0), 42);
}

#[test]
fn time_append_get_null_roundtrip() {
    use tidb_datatype::{CoreTime, TimeType};
    let mut c = Column::new_column(&FieldType::new(FieldTypeCode::Datetime), 4);
    assert_eq!(c.type_size(), SIZE_TIME);
    let dt = Time::new(
        CoreTime::from_date(2026, 7, 25, 12, 34, 56, 654_321),
        TimeType::DateTime,
        6,
    )
    .unwrap();
    let ts = Time::new(
        CoreTime::from_date(1999, 12, 31, 23, 59, 59, 0),
        TimeType::Timestamp,
        0,
    )
    .unwrap();
    let date = Time::new(
        CoreTime::from_date(2000, 2, 29, 0, 0, 0, 0),
        TimeType::Date,
        0,
    )
    .unwrap();
    c.append_time(dt);
    c.append_null();
    c.append_time(ts);
    c.append_time(date);
    assert_eq!(c.rows(), 4);
    assert_eq!(c.get_time(0), dt);
    assert!(c.is_null(1));
    assert!(!c.is_null(2));
    assert_eq!(c.get_time(2), ts);
    assert_eq!(c.get_time(3), date);
    // The stored bytes are exactly Go's packed uint64 (native-endian).
    assert_eq!(c.get_raw(0), &dt.go_raw().to_ne_bytes());
}

#[test]
fn duration_append_get_null_roundtrip() {
    let mut c = Column::new_column(&FieldType::new(FieldTypeCode::Duration), 4);
    assert_eq!(c.type_size(), 8);
    let d = MySqlDuration::new(11, 22, 33, 456_789, 6).unwrap();
    let neg = d.negated();
    c.append_duration(d);
    c.append_null();
    c.append_duration(neg);
    assert_eq!(c.rows(), 3);
    // Append ignores fsp; the reader supplies it (Go GetDuration fillFsp).
    assert_eq!(c.get_duration(0, 6), d);
    assert_eq!(c.get_duration(0, 3).nanoseconds(), d.nanoseconds());
    assert_eq!(c.get_duration(0, 3).fsp(), 3);
    assert!(c.is_null(1));
    assert_eq!(c.get_duration(2, 6), neg);
    // Stored as Go's int64 nanoseconds.
    assert_eq!(c.get_int64(0), d.nanoseconds());
}

#[test]
fn fixed_len_type_dispatch() {
    use tidb_datatype::FieldTypeCode;
    let ft = |c| FieldType::new(c);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::Float)), 4);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::Long)), 8);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::LongLong)), 8);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::Double)), 8);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::Duration)), 8);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::Datetime)), SIZE_TIME);
    assert_eq!(
        get_fixed_len(&ft(FieldTypeCode::NewDecimal)),
        MY_DECIMAL_STRUCT_SIZE
    );
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::VarString)), VAR_ELEM_LEN);
    assert_eq!(get_fixed_len(&ft(FieldTypeCode::Blob)), VAR_ELEM_LEN);
}

#[test]
fn new_column_from_field_type() {
    use tidb_datatype::FieldTypeCode;
    let mut int_col = Column::new_column(&FieldType::new(FieldTypeCode::Long), 4);
    assert!(int_col.is_fixed());
    assert_eq!(int_col.type_size(), 8);
    int_col.append_int64(5);
    assert_eq!(int_col.get_int64(0), 5);

    let mut str_col = Column::new_column(&FieldType::new(FieldTypeCode::VarString), 4);
    assert!(!str_col.is_fixed());
    str_col.append_string("x");
    assert_eq!(str_col.get_bytes(0), b"x");

    let empty_fixed = Column::new_empty_column(&FieldType::new(FieldTypeCode::Float));
    assert!(empty_fixed.is_fixed());
    assert_eq!(empty_fixed.type_size(), 4);
    let empty_var = Column::new_empty_column(&FieldType::new(FieldTypeCode::Blob));
    assert!(!empty_var.is_fixed());
}

#[test]
fn copy_construct_owns_buffers_and_clears_zero_copy_reuse_guard() {
    let mut source = Column::new_var_len_column(2);
    source.append_string("owned value");
    source.avoid_reusing = true;

    let copied = source.copy_construct();
    assert_eq!(copied.get_bytes(0), b"owned value");
    assert!(!copied.avoid_reusing);
    assert!(source.avoid_reusing);
}

#[test]
fn resize_reserve_and_eval_type_reset_match_go_shapes() {
    let mut column = Column::new_column(&FieldType::new(FieldTypeCode::LongLong), 2);
    column.resize_int64(4, false);
    assert_eq!(column.rows(), 4);
    assert_eq!(column.null_bitmap, vec![0x0f]);
    assert_eq!(column.data.len(), 32);
    assert!(column.data.read().iter().all(|byte| *byte == 0));

    column.resize_uint64(11, false);
    assert_eq!(column.null_bitmap, vec![0xff, 0x07]);
    column.resize_uint64(7, true);
    assert_eq!(column.null_bitmap, vec![0]);

    column.reset_for_eval_type(EvalType::Duration);
    assert!(column.is_fixed());
    assert_eq!(column.type_size(), 8);
    assert_eq!(column.rows(), 0);
    column.append_duration(MySqlDuration::from_nanoseconds(7, 0).unwrap());
    assert_eq!(column.data.len(), 8);

    column.reset_for_eval_type(EvalType::String);
    assert!(!column.is_fixed());
    assert_eq!(column.offsets, vec![0]);
    column.append_string("x");
    assert_eq!(column.get_bytes(0), b"x");
}

/// Go `Column.resize` re-slices rather than recreating the append scratch
/// and leaves the unrelated offsets slice alone.  Both details are
/// observable after an evaluation-type transition.
#[test]
fn resize_preserves_scratch_and_offset_headers() {
    let mut fixed = Column::new_fixed_len_column(8, 2);
    let scratch = 0x0102_0304_0506_0708_i64;
    fixed.append_int64(scratch);
    fixed.resize_int64(0, false);
    fixed.append_null();
    assert!(fixed.is_null(0));
    assert_eq!(fixed.get_raw(0), &scratch.to_ne_bytes());

    let mut changing = Column::new_var_len_column(2);
    changing.offsets = vec![7, 9].into();
    changing.resize_int64(0, false);
    assert_eq!(changing.offsets, vec![7, 9]);
    changing.reserve_string(1);
    assert_eq!(changing.offsets, vec![7]);
}

#[test]
fn reserve_preserves_content_and_typed_reserve_clears_rows() {
    let mut column = Column::new_var_len_column(0);
    column.append_string("alpha");
    let bitmap = column.null_bitmap.clone();
    let offsets = column.offsets.clone();
    let data = column.data.clone();
    column.reserve(10, 10, 10);
    assert_eq!(column.null_bitmap, bitmap);
    assert_eq!(column.offsets, offsets);
    assert_eq!(column.data, data);
    assert!(column.null_bitmap.capacity() >= bitmap.len() + 10);
    assert!(column.offsets.capacity() >= offsets.len() + 10);
    assert!(column.data.capacity() >= data.len() + 10);

    column.reserve_string_with_size_hint(9, 36);
    assert_eq!(column.rows(), 0);
    assert_eq!(column.offsets, vec![0]);
    assert!(column.get_data_cap() >= 9 * 36);
    assert!(column.get_offset_cap() >= 10);
    assert!(column.get_null_bitmap_cap() >= 2);
}

#[test]
fn append_cell_n_times_and_copy_reconstruct_cover_fixed_var_and_null() {
    let mut fixed = Column::new_fixed_len_column(8, 4);
    fixed.append_int64(11);
    fixed.append_null();
    fixed.append_int64(33);

    let mut fixed_copy = Column::new_fixed_len_column(8, 0);
    fixed_copy.append_cell_n_times(&fixed, 0, 3);
    fixed_copy.append_cell_n_times(&fixed, 1, 2);
    assert_eq!(fixed_copy.rows(), 5);
    assert_eq!(fixed_copy.get_int64(0), 11);
    assert_eq!(fixed_copy.get_int64(2), 11);
    assert!(fixed_copy.is_null(3));
    assert!(fixed_copy.is_null(4));

    let mut variable = Column::new_var_len_column(4);
    variable.append_string("a");
    variable.append_null();
    variable.append_string("ccc");
    let selected = variable.copy_reconstruct(Some(&[2, 0, 1]), None);
    assert_eq!(selected.get_bytes(0), b"ccc");
    assert_eq!(selected.get_bytes(1), b"a");
    assert!(selected.is_null(2));
    assert_eq!(selected.offsets, vec![0, 3, 4, 4]);

    // Go's AppendCellNTimes run loop, with the native batch interface. Cover
    // physical widths, NULL/empty cells, bitmap boundaries and reset reuse.
    let runs = [(2, 1), (1, 7), (0, 3), (2, 0), (2, 17), (1, 1)];
    for width in [0, 1, 4, 8, 16, 40] {
        let mut source = if width == 0 {
            Column::new_var_len_column(3)
        } else {
            Column::new_fixed_len_column(width, 3)
        };
        for row in 0..3 {
            if row == 1 {
                source.append_null();
            } else {
                source.append_raw_cell(&vec![row as u8; if width == 0 { row * 3 } else { width }]);
            }
        }
        for frozen_source in [false, true] {
            let mut source = source.clone();
            if frozen_source {
                source.data = SharedBytes::from_bytes(bytes::Bytes::from(source.data.snapshot()));
            }
            for frozen_destination in [false, true] {
                let mut scalar = source.copy_construct();
                let mut batch = source.copy_construct();
                if frozen_destination {
                    batch.data = SharedBytes::from_bytes(bytes::Bytes::from(batch.data.snapshot()));
                }
                for reset in [false, true] {
                    if reset {
                        scalar.reset();
                        batch.reset();
                    }
                    for (row, times) in runs {
                        scalar.append_cell_n_times(&source, row, times);
                    }
                    batch.append_cell_runs(&source, runs.into_iter());
                    assert_eq!(
                        batch, scalar,
                        "width={width}, frozen_source={frozen_source}, frozen_destination={frozen_destination}, reset={reset}"
                    );
                    if frozen_destination {
                        let mut scalar_fallback = source.copy_construct();
                        scalar_fallback.data = SharedBytes::from_bytes(bytes::Bytes::from(
                            scalar_fallback.data.snapshot(),
                        ));
                        if reset {
                            scalar_fallback.reset();
                        }
                        for (row, times) in runs {
                            scalar_fallback.append_cell_n_times(&source, row, times);
                        }
                        assert_eq!(scalar_fallback, scalar);
                    }
                }
            }
        }
    }
}

#[test]
fn bulk_row_id_copies_match_go_scalar_order_for_fixed_and_var() {
    let mut fixed_source = Column::new_fixed_len_column(8, 8);
    for row in 0..8 {
        if row % 3 == 1 {
            fixed_source.append_null();
        } else {
            fixed_source.append_int64(100 + row as i64);
        }
    }
    let selected = [false, true, true, false, true, false, true, true];
    let row_ids = [6, 2, 5, 1, 7, 0, 3, 4];

    let mut fixed_expected = Column::new_fixed_len_column(8, 8);
    fixed_expected.append_int64(-1);
    for (i, &is_selected) in selected.iter().enumerate().take(7).skip(1) {
        if is_selected {
            fixed_expected.append_cell_by_cell(&fixed_source, row_ids[i]);
        }
    }
    let mut fixed_actual = Column::new_fixed_len_column(8, 8);
    fixed_actual.append_int64(-1);
    fixed_actual
        .copy_expected_rows_with_row_id_func(&fixed_source, &selected, true, 1, 7, |i| row_ids[i]);
    assert_eq!(fixed_actual, fixed_expected);

    let copied_rows = [7, 0, 4, 2];
    let mut fixed_rows_expected = Column::new_fixed_len_column(8, 4);
    for &row in &copied_rows {
        fixed_rows_expected.append_cell_by_cell(&fixed_source, row);
    }
    let mut fixed_rows_actual = Column::new_fixed_len_column(8, 4);
    fixed_rows_actual.copy_rows_from(&fixed_source, &copied_rows);
    assert_eq!(fixed_rows_actual, fixed_rows_expected);

    let mut variable_source = Column::new_var_len_column(8);
    variable_source.append_string("zero");
    variable_source.append_null();
    variable_source.append_bytes(b"");
    variable_source.append_string("three");
    variable_source.append_string("four-four");
    variable_source.append_null();
    variable_source.append_string("six");
    variable_source.append_bytes(b"last");

    let mut variable_expected = Column::new_var_len_column(8);
    variable_expected.append_string("prefix");
    for (i, &is_selected) in selected.iter().enumerate().take(8).skip(1) {
        if is_selected {
            variable_expected.append_cell_by_cell(&variable_source, row_ids[i]);
        }
    }
    let mut variable_actual = Column::new_var_len_column(8);
    variable_actual.append_string("prefix");
    variable_actual.copy_expected_rows_with_row_id_func(
        &variable_source,
        &selected,
        true,
        1,
        8,
        |i| row_ids[i],
    );
    assert_eq!(variable_actual, variable_expected);

    // A frozen destination must take the same scalar copy-on-write fallback
    // as Go's append path while producing identical offsets and null bits.
    let mut frozen_actual = Column::new_var_len_column(8);
    frozen_actual.append_string("prefix");
    frozen_actual.data = SharedBytes::from_bytes(bytes::Bytes::from(frozen_actual.data.snapshot()));
    frozen_actual.copy_rows_from(&variable_source, &copied_rows);
    let mut frozen_expected = Column::new_var_len_column(8);
    frozen_expected.append_string("prefix");
    for &row in &copied_rows {
        frozen_expected.append_cell_by_cell(&variable_source, row);
    }
    assert_eq!(frozen_actual, frozen_expected);
}

#[test]
fn copy_reconstruct_reuses_destination_and_preserves_avoid_reusing() {
    let mut fixed = Column::new_fixed_len_column(8, 3);
    fixed.append_int64(10);
    fixed.append_int64(20);
    fixed.append_int64(30);

    let mut borrowed = fixed.clone();
    borrowed.avoid_reusing = true;
    let owned = borrowed.copy_construct();
    assert!(borrowed.avoid_reusing);
    assert!(!owned.avoid_reusing);
    assert_eq!(owned.data, borrowed.data);

    let mut destination = Column::new_var_len_column(16);
    destination.append_string("old");
    destination.avoid_reusing = true;
    let original_data_capacity = destination.get_data_cap();
    let full = fixed.copy_reconstruct(None, Some(destination));
    assert!(full.avoid_reusing);
    assert_eq!(full.rows(), 3);
    assert_eq!(full.get_int64(1), 20);
    assert!(full.get_data_cap() >= original_data_capacity);
    assert!(full.offsets.is_empty());

    let mut destination = Column::new_var_len_column(8);
    destination.avoid_reusing = true;
    let selected = fixed.copy_reconstruct(Some(&[2, 0]), Some(destination));
    assert!(selected.avoid_reusing);
    assert_eq!(selected.rows(), 2);
    assert_eq!(selected.get_int64(0), 30);
    assert_eq!(selected.get_int64(1), 10);
    // Go's selected fixed reconstruction leaves the former var-len
    // destination's leading offset header in place.
    assert_eq!(selected.offsets, vec![0]);
}

#[test]
fn copy_construct_handles_overlapping_payloads_and_reuses_scratch() {
    let mut source = Column::new_fixed_len_column(8, 8);
    source.append_int64(10);
    source.append_null();
    source.append_int64(30);
    let mut destination = Column::new_fixed_len_column(8, 8);
    destination.data = source.data.share_range(8, 24);
    let scratch = destination.elem_buf.as_ref().unwrap().as_ptr();

    source.copy_construct_to(&mut destination);

    assert!(destination.data.backing_ptr_eq(&source.data));
    assert_eq!(destination.elem_buf.as_ref().unwrap().as_ptr(), scratch);
    assert_eq!(destination.rows(), 3);
    assert_eq!(destination.get_int64(0), 10);
    assert!(destination.is_null(1));
    assert_eq!(destination.get_int64(2), 30);
}

#[test]
fn direct_string_json_and_raw_join_cell_surfaces_match_go() {
    let mut strings = Column::new_var_len_column(2);
    strings.append_string("hello");
    strings.append_bytes(&[0, 255]);
    assert_eq!(strings.get_string(0).as_bytes(), b"hello");
    assert_eq!(strings.get_string(1).as_bytes(), &[0, 255]);

    let json = tidb_datatype::BinaryJSON::parse(r#"{"a": 1}"#).expect("JSON");
    let mut json_column = Column::new_var_len_column(1);
    json_column.append_json(&json);
    assert_eq!(json_column.get_json(0), json);

    let mut fixed = Column::new_fixed_len_column(8, 1);
    fixed.append_null_bitmap(true);
    let mut fixed_stream = vec![9, 8, 7];
    fixed_stream.extend_from_slice(&123_i64.to_ne_bytes());
    assert_eq!(append_cell_from_raw_data(&mut fixed, &fixed_stream, 3), 11);
    assert_eq!(fixed.get_int64(0), 123);

    let mut variable = Column::new_var_len_column(1);
    variable.append_null_bitmap(true);
    let mut variable_stream = vec![9, 8, 7];
    variable_stream.extend_from_slice(&5_u32.to_ne_bytes());
    variable_stream.extend_from_slice(b"hello");
    assert_eq!(
        append_cell_from_raw_data(&mut variable, &variable_stream, 3),
        12
    );
    assert_eq!(variable.get_bytes(0), b"hello");
}

#[test]
fn set_null_ranges_and_merge_nulls_match_rowwise_and() {
    let mut left = Column::new_fixed_len_column(8, 16);
    let mut right = Column::new_fixed_len_column(8, 16);
    let mut result = Column::new_fixed_len_column(8, 16);
    left.resize_int64(11, false);
    right.resize_int64(11, false);
    result.resize_int64(11, false);
    left.set_nulls(1, 4, true);
    right.set_nulls(3, 8, true);
    result.merge_nulls(&[&left, &right]);
    for row in 0..11 {
        assert_eq!(
            result.is_null(row),
            left.is_null(row) || right.is_null(row),
            "row {row}"
        );
    }
    assert_eq!(result.null_count(), 7);
}

/// Go `TestLargeStringColumnOffset` (`pkg/util/chunk/column_test.go`): a
/// var-length column's offsets are 64-BIT. A 6M string field at a batch
/// size of 1024 puts the offset past 6GB, which an `int32` offset would
/// silently wrap.
#[test]
fn go_test_large_string_column_offset() {
    let mut col = Column::new_var_len_column(1);
    col.offsets.set(0, 6 << 30);
    assert_eq!(col.offsets.at(0), 6_i64 << 30);
}

/// Go `TestJSONColumn` (`pkg/util/chunk/column_test.go`): 1024 distinct
/// JSON objects round-trip through the column, and reading them back
/// through the COLUMN and through a `Row` agrees, printed form included.
#[test]
fn json_reads_reuse_layout_results_for_unchanged_cells() {
    use tidb_datatype::{BinaryJSON, BinaryJSONError};

    let field = FieldType::new(FieldTypeCode::Json);
    let value = BinaryJSON::parse(&format!("\"{}\"", "界".repeat(1500))).unwrap();
    let raw = BinaryJSON::from_encoded_parts(value.type_code(), value.value());
    let mut column = Column::new_column(&field, 1);
    column.append_json(&value);
    let retained = column.get_json(0);
    assert_eq!(retained.known_encoded_layout(), Some(true));
    column.append_json(&value);
    assert_eq!(column.get_json(1), value);

    column.set_cell_bytes(0, &raw.encoded());
    assert_eq!(column.get_json(0).known_encoded_layout(), None);
    assert_eq!(column.try_datum(0, &field).unwrap(), Datum::Json(raw.clone()));
    assert_eq!(column.get_json(0).known_encoded_layout(), Some(true));

    column.with_cell_bytes_mut(0, |bytes| *bytes.last_mut().unwrap() = 0xff);
    assert_eq!(column.get_json(0).known_encoded_layout(), None);
    assert!(column.try_datum(0, &field).is_err());
    assert_eq!(column.get_json(0).known_encoded_layout(), Some(false));
    assert_eq!(
        column.get_json(0).element_depth(),
        Err(BinaryJSONError::InvalidBinary)
    );
    assert_eq!(retained, value);

    column.reset();
    column.append_json(&raw);
    assert_eq!(column.get_json(0).known_encoded_layout(), None);
}

#[test]
fn json_layout_reuse_checks_the_middle_of_same_sized_cells() {
    use tidb_datatype::{BinaryJSON, BinaryJSONError};

    let field = FieldType::new(FieldTypeCode::Json);
    let value = BinaryJSON::parse(&format!(r#"{{"text":"{}"}}"#, "界".repeat(1800))).unwrap();
    let raw = BinaryJSON::from_encoded_parts(value.type_code(), value.value());
    let mut corrupt = value.value().to_vec();
    let middle = corrupt.len() / 2;
    corrupt[middle] = 0xff;
    let corrupt = BinaryJSON::from_encoded_parts(value.type_code(), corrupt);

    let mut column = Column::new_column(&field, 3);
    column.append_json(&raw);
    column.append_json(&raw);
    column.append_json(&corrupt);

    let cells = column.raw_cells();
    assert_eq!(cells.json_depth(0), Ok(2));
    assert_eq!(cells.json_depth(1), Ok(2));
    assert_eq!(cells.json_depth(2), Err(BinaryJSONError::InvalidBinary));
}

#[test]
fn go_test_json_column() {
    let field = FieldType::new(FieldTypeCode::Json);
    let mut chk = crate::chunk::Chunk::new_chunk_with_capacity(&[field], 1024);
    for i in 0..1024 {
        let json = tidb_datatype::BinaryJSON::parse(&format!("{{\"{i}\":{i}}}"))
            .expect("valid JSON object");
        chk.append_json(0, &json);
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0;
    let mut row = crate::iterator::ChunkIterator::begin(&mut it);
    while row.is_some() {
        let j1 = chk.column(0).get_json(i);
        let j2 = row.expect("not end").get_json(0);
        assert_eq!(j2.to_string(), j1.to_string());
        assert_eq!(j1.to_string(), format!("{{\"{i}\": {i}}}"));
        i += 1;
        row = crate::iterator::ChunkIterator::next_row(&mut it);
    }
    assert_eq!(i, 1024);
}

#[test]
fn memory_usage_uses_the_public_go_payload_constant() {
    let column = Column::new_fixed_len_column(8, 17);
    let expected = 112
        + column.null_bitmap.capacity() as i64
        + (column.offsets.capacity() * 8) as i64
        + column.data.capacity() as i64
        + column.elem_buffer_capacity() as i64;
    assert_eq!(column.memory_usage(), expected);
}

#[test]
fn append_string_accepts_arbitrary_bytes_and_set_raw_copies_to_cell_width() {
    let mut column = Column::new_var_len_column(2);
    column.append_string(&[0xff, 0x00][..]);
    column.append_bytes(b"abcde");
    assert_eq!(column.get_bytes(0), &[0xff, 0x00]);

    column.set_raw(1, b"xy");
    assert_eq!(column.get_bytes(1), b"xycde");
    column.set_raw(1, b"123456789");
    assert_eq!(column.get_bytes(1), b"12345");
    column.set_raw(1, b"");
    assert_eq!(column.get_bytes(1), b"12345");
}

#[test]
fn guarded_cell_mutation_and_clone_isolation_are_immediate() {
    let mut source = Column::new_var_len_column(1);
    source.append_bytes(b"abc");
    let mut copy = source.clone();

    source.with_cell_bytes_mut(0, |cell| cell[1] = b'X');
    assert_eq!(source.get_bytes(0), b"aXc");
    assert_eq!(copy.get_bytes(0), b"abc");

    copy.with_cell_bytes_mut(0, |cell| cell[0] = b'Y');
    assert_eq!(copy.get_bytes(0), b"Ybc");
    assert_eq!(source.get_bytes(0), b"aXc");
}

#[test]
fn typed_mutation_callbacks_write_through_without_unsafe_casts() {
    let mut ints = Column::new_fixed_len_column(8, 2);
    ints.append_int64(1);
    ints.append_int64(2);
    ints.with_int64s_mut(|values| values.copy_from_slice(&[-3, 4]));
    assert_eq!((ints.get_int64(0), ints.get_int64(1)), (-3, 4));

    ints.with_uint64s_mut(|values| values[0] = 9);
    assert_eq!(ints.get_uint64(0), 9);
    ints.with_go_durations_mut(|values| values[1] = 77);
    assert_eq!(ints.get_int64(1), 77);

    let mut float32s = Column::new_fixed_len_column(4, 1);
    float32s.append_float32(1.0);
    float32s.with_float32s_mut(|values| values[0] = -2.5);
    assert_eq!(float32s.get_float32(0), -2.5);

    let mut float64s = Column::new_fixed_len_column(8, 1);
    float64s.append_float64(1.0);
    float64s.with_float64s_mut(|values| values[0] = 3.25);
    assert_eq!(float64s.get_float64(0), 3.25);

    let mut decimals = Column::new_fixed_len_column(MYDECIMAL_STRUCT_SIZE, 1);
    decimals.append_my_decimal(&MyDecimal::from_int(1));
    decimals.with_decimals_mut(|values| values[0] = MyDecimal::from_int(8));
    assert_eq!(decimals.get_my_decimal(0), MyDecimal::from_int(8));

    use tidb_datatype::{CoreTime, TimeType};
    let first = Time::new(
        CoreTime::from_date(2020, 1, 2, 3, 4, 5, 0),
        TimeType::DateTime,
        0,
    )
    .unwrap();
    let second = Time::new(
        CoreTime::from_date(2021, 6, 7, 8, 9, 10, 0),
        TimeType::DateTime,
        0,
    )
    .unwrap();
    let mut times = Column::new_fixed_len_column(SIZE_TIME as usize, 1);
    times.append_time(first);
    times.with_times_mut(|values| values[0] = second);
    assert_eq!(times.get_time(0), second);
}

#[test]
fn vector_decoder_accepts_a_valid_image_with_a_suffix() {
    let expected = VectorFloat32::must_create(vec![1.0, -2.5]);
    let mut encoded = expected.serialize();
    encoded.extend_from_slice(b"ignored suffix");
    let mut column = Column::new_var_len_column(1);
    column.append_bytes(&encoded);
    assert_eq!(column.get_vector_float32(0), expected);
}

/// Go `TestColumnCopy` (`pkg/util/chunk/column_test.go`): `CopyConstruct(nil)`
/// is an equal deep copy, and `CopyConstruct(dst)` reuses the destination.
#[test]
fn go_test_column_copy() {
    let mut col = Column::new_fixed_len_column(8, 10);
    for i in 0..10i64 {
        col.append_int64(i);
    }

    let c1 = col.copy_construct();
    assert_eq!(col, c1);

    let c2 = col.copy_reconstruct(None, Some(Column::new_fixed_len_column(8, 10)));
    assert_eq!(col, c2);
}

/// Go `TestColumnCopyReconstructFixedLen`: a random selection and null
/// pattern survive `CopyReconstruct`, and 128 appended rows land AFTER the
/// selected prefix untouched.
#[test]
fn go_test_column_copy_reconstruct_fixed_len() {
    for seed in 1..=4u64 {
        let mut rng = Rng(seed);
        let mut col = Column::new_column(
            &FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            1024,
        );
        let mut results: Vec<i64> = Vec::with_capacity(1024);
        let mut nulls: Vec<bool> = Vec::with_capacity(1024);
        let mut sel: Vec<usize> = Vec::with_capacity(1024);
        for i in 0..1024 {
            if rng.intn10() < 6 {
                sel.push(i);
            }
            if rng.intn10() < 2 {
                col.append_null();
                nulls.push(true);
                results.push(0);
                continue;
            }
            let v = rng.int63();
            col.append_int64(v);
            results.push(v);
            nulls.push(false);
        }

        let col = col.copy_reconstruct(Some(&sel), None);
        let mut null_cnt = 0usize;
        for (n, &i) in sel.iter().enumerate() {
            if nulls[i] {
                null_cnt += 1;
                assert!(col.is_null(n));
            } else {
                assert_eq!(results[i], col.get_int64(n));
            }
        }
        assert_eq!(col.null_count(), null_cnt);
        assert_eq!(col.length(), sel.len());

        let mut col = col;
        for i in 0..128usize {
            if i % 2 == 0 {
                col.append_null();
            } else {
                col.append_int64((i * i * i) as i64);
            }
        }

        assert_eq!(col.length() - 128, sel.len());
        assert_eq!(col.null_count(), null_cnt + 128 / 2);
        for i in 0..128usize {
            if i % 2 == 0 {
                assert!(col.is_null(sel.len() + i));
            } else {
                assert_eq!(col.get_int64(sel.len() + i), (i * i * i) as i64);
                assert!(!col.is_null(sel.len() + i));
            }
        }
    }
}

/// Go `TestColumnCopyReconstructVarLen`: the same contract over strings,
/// where reconstruct must also rewrite every offset.
#[test]
fn go_test_column_copy_reconstruct_var_len() {
    for seed in 1..=4u64 {
        let mut rng = Rng(seed);
        let mut col = Column::new_column(
            &FieldType::new(tidb_datatype::FieldTypeCode::VarString),
            1024,
        );
        let mut results: Vec<String> = Vec::with_capacity(1024);
        let mut nulls: Vec<bool> = Vec::with_capacity(1024);
        let mut sel: Vec<usize> = Vec::with_capacity(1024);
        for i in 0..1024 {
            if rng.intn10() < 6 {
                sel.push(i);
            }
            if rng.intn10() < 2 {
                col.append_null();
                nulls.push(true);
                results.push(String::new());
                continue;
            }
            let v = rng.int63().to_string();
            col.append_string(v.as_str());
            results.push(v);
            nulls.push(false);
        }

        let col = col.copy_reconstruct(Some(&sel), None);
        let mut null_cnt = 0usize;
        for (n, &i) in sel.iter().enumerate() {
            if nulls[i] {
                null_cnt += 1;
                assert!(col.is_null(n));
            } else {
                assert_eq!(col.get_string(n).as_bytes(), results[i].as_bytes());
            }
        }
        assert_eq!(col.null_count(), null_cnt);
        assert_eq!(col.length(), sel.len());

        let mut col = col;
        for i in 0..128usize {
            if i % 2 == 0 {
                col.append_null();
            } else {
                col.append_string((i * i * i).to_string().as_str());
            }
        }

        assert_eq!(col.length() - 128, sel.len());
        assert_eq!(col.null_count(), null_cnt + 128 / 2);
        for i in 0..128usize {
            if i % 2 == 0 {
                assert!(col.is_null(sel.len() + i));
            } else {
                assert_eq!(
                    col.get_string(sel.len() + i).as_bytes(),
                    (i * i * i).to_string().as_bytes()
                );
                assert!(!col.is_null(sel.len() + i));
            }
        }
    }
}

/// Go `TestI64Column`: mutating the `Int64s()` slice writes through to the
/// chunk, and the iterator observes it.
#[test]
fn go_test_i64_column() {
    let fields = vec![FieldType::new(FieldTypeCode::LongLong)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        chk.column_mut(0).append_int64(i);
    }

    chk.column_mut(0).with_int64s_mut(|values| {
        for value in values.iter_mut() {
            *value += 1;
        }
    });

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0i64;
    let mut row = it.begin();
    while row != it.end() {
        assert_eq!(row.expect("not end").get_int64(0), i + 1);
        assert_eq!(chk.column(0).get_int64(i as usize), i + 1);
        i += 1;
        row = it.next_row();
    }
    assert_eq!(i, 1024);
}

/// Go `TestF64Column`: mutating the `Float64s()` slice writes through to the
/// chunk, and the iterator observes it.
#[test]
fn go_test_f64_column() {
    let fields = vec![FieldType::new(FieldTypeCode::Double)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        chk.column_mut(0).append_float64(i as f64);
    }

    chk.column_mut(0).with_float64s_mut(|values| {
        for value in values.iter_mut() {
            *value /= 2.0;
        }
    });

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0i64;
    let mut row = it.begin();
    while row != it.end() {
        assert_eq!(row.expect("not end").get_float64(0), i as f64 / 2.0);
        assert_eq!(chk.column(0).get_float64(i as usize), i as f64 / 2.0);
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestF32Column`: the same write-through contract over `Float32s()`.
#[test]
fn go_test_f32_column() {
    let fields = vec![FieldType::new(FieldTypeCode::Float)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        chk.column_mut(0).append_float32(i as f32);
    }

    chk.column_mut(0).with_float32s_mut(|values| {
        for value in values.iter_mut() {
            *value /= 2.0;
        }
    });

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0i64;
    let mut row = it.begin();
    while row != it.end() {
        assert_eq!(row.expect("not end").get_float32(0), i as f32 / 2.0);
        assert_eq!(chk.column(0).get_float32(i as usize), i as f32 / 2.0);
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestDurationSliceColumn`: mutating `GoDurations()` doubles every cell
/// the iterator reads back.
#[test]
fn go_test_duration_slice_column() {
    let fields = vec![FieldType::new(FieldTypeCode::Duration)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        let d = MySqlDuration::from_nanoseconds(i, 0).expect("valid duration");
        chk.column_mut(0).append_duration(d);
    }

    chk.column_mut(0).with_go_durations_mut(|values| {
        for value in values.iter_mut() {
            *value *= 2;
        }
    });

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0i64;
    let mut row = it.begin();
    while row != it.end() {
        assert_eq!(
            row.expect("not end").get_duration(0, 0).nanoseconds(),
            i * 2
        );
        assert_eq!(
            chk.column(0).get_duration(i as usize, 0).nanoseconds(),
            i * 2
        );
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestMyDecimal`: decimals round-trip through the raw 40-byte struct,
/// doubling is observable through the column, and the iterator agrees with
/// Go's InDelta tolerance.
#[test]
fn go_test_my_decimal() {
    let fields = vec![FieldType::new(FieldTypeCode::NewDecimal)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        let (d, error) = MyDecimal::from_float64(i as f64 * 1.1);
        assert!(error.is_none());
        chk.column_mut(0).append_my_decimal(&d);
    }

    for i in 0..1024usize {
        let (d, error) = MyDecimal::from_float64(i as f64 * 1.1);
        assert!(error.is_none());
        assert_eq!(
            d.compare(&chk.column(0).get_my_decimal(i)),
            std::cmp::Ordering::Equal
        );
    }

    // Go mutates the stored cells through the `Decimals()` slice view:
    // types.DecimalAdd(&ds[i], d, &ds[i]) doubles every stored decimal.
    chk.column_mut(0).with_decimals_mut(|ds| {
        for (i, cell) in ds.iter_mut().enumerate() {
            let (d, error) = MyDecimal::from_float64(i as f64 * 1.1);
            assert!(error.is_none());
            let (sum, warning) =
                Decimal::from_my_decimal(cell).add_mysql(&Decimal::from_my_decimal(&d));
            assert!(warning.is_none());
            *cell = sum.to_chunk_my_decimal().expect("doubled decimal fits");
        }
    });

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0i64;
    let mut row = it.begin();
    while row != it.end() {
        let (d, error) = MyDecimal::from_float64(i as f64 * 1.1 * 2.0);
        assert!(error.is_none());
        // Go: delta := DecimalSub(d, row.GetMyDecimal(0), fDelta); InDelta(0, fDelta, 0.0001).
        let got = row.expect("not end").get_my_decimal(0);
        let (got_f64, error) = got.to_float64();
        assert!(error.is_none());
        assert!((got_f64 - d.to_float64().0).abs() < 0.0001, "row {i}");
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestStringColumn`: strings written into the chunk read back identically
/// through both the column and the iterator.
#[test]
fn go_test_string_column() {
    let fields = vec![FieldType::new(FieldTypeCode::VarString)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024usize {
        chk.column_mut(0)
            .append_string((i * i).to_string().as_str());
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0usize;
    let mut row = it.begin();
    while row != it.end() {
        let expect = (i * i).to_string();
        assert_eq!(
            row.expect("not end").get_string(0).as_bytes(),
            expect.as_bytes()
        );
        assert_eq!(chk.column(0).get_string(i).as_bytes(), expect.as_bytes());
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestSetColumn`: Set name/value cells agree across column and iterator.
#[test]
fn go_test_set_column() {
    let fields = vec![FieldType::new(FieldTypeCode::Set)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024u64 {
        chk.column_mut(0)
            .append_set(&MysqlSet::new(i.to_string(), i));
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0u64;
    let mut row = it.begin();
    while row != it.end() {
        let s1 = chk.column(0).get_set(i as usize);
        let s2 = row.expect("not end").get_set(0);
        assert_eq!(s2.name(), s1.name());
        assert_eq!(s2.value(), s1.value());
        assert_eq!(s1.name_bytes(), i.to_string().as_bytes());
        assert_eq!(s1.value(), i);
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestTimeColumn`: times written into the chunk agree across the column,
/// the packed `Times()` slice, and the iterator.
#[test]
fn go_test_time_column() {
    use tidb_datatype::CoreTime;
    let fields = vec![FieldType::new(FieldTypeCode::Datetime)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    let mut times = Vec::with_capacity(1024);
    for i in 0..1024i64 {
        let t = Time::new(
            CoreTime::from_date(2020, 1, (i % 28 + 1) as u8, 12, 30, 45, i as u32),
            tidb_datatype::TimeType::DateTime,
            0,
        )
        .expect("valid time");
        times.push(t);
        chk.column_mut(0).append_time(t);
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0usize;
    let mut row = it.begin();
    while row != it.end() {
        let j1 = chk.column(0).get_time(i);
        let j2 = row.expect("not end").get_time(0);
        assert_eq!(j1.compare(j2), std::cmp::Ordering::Equal);
        assert_eq!(j1.compare(times[i]), std::cmp::Ordering::Equal);
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestDurationColumn`: durations agree across the column and iterator.
#[test]
fn go_test_duration_column() {
    let fields = vec![FieldType::new(FieldTypeCode::Duration)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        chk.column_mut(0)
            .append_duration(MySqlDuration::from_raw_parts(i * 1_000_000_000, 0));
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0usize;
    let mut row = it.begin();
    while row != it.end() {
        let j1 = chk.column(0).get_duration(i, 0);
        let j2 = row.expect("not end").get_duration(0, 0);
        assert_eq!(
            j1.nanoseconds().cmp(&j2.nanoseconds()),
            std::cmp::Ordering::Equal
        );
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestEnumColumn`: Enum name/value cells agree across column and iterator.
#[test]
fn go_test_enum_column() {
    let fields = vec![FieldType::new(FieldTypeCode::Enum)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024u64 {
        chk.column_mut(0)
            .append_enum(&MysqlEnum::new(i.to_string(), i));
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0u64;
    let mut row = it.begin();
    while row != it.end() {
        let s1 = chk.column(0).get_enum(i as usize);
        let s2 = row.expect("not end").get_enum(0);
        assert_eq!(s2.name(), s1.name());
        assert_eq!(s2.value(), s1.value());
        assert_eq!(s1.name_bytes(), i.to_string().as_bytes());
        assert_eq!(s1.value(), i);
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestNullsColumn`: alternating nulls are visible to both the column and
/// the iterator.
#[test]
fn go_test_nulls_column() {
    let fields = vec![FieldType::new(FieldTypeCode::LongLong)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024usize {
        if i % 2 == 0 {
            chk.column_mut(0).append_null();
            continue;
        }
        chk.column_mut(0).append_int64(i as i64);
    }

    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0usize;
    let mut row = it.begin();
    while row != it.end() {
        let cur = row.expect("not end");
        if i % 2 == 0 {
            assert!(cur.is_null(0));
            assert!(chk.column(0).is_null(i));
        } else {
            assert_eq!(cur.get_int64(0), i as i64);
        }
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestPreAllocInt64`: `ResizeInt64(256, true)` pre-allocates 256 NULL
/// rows and the next append lands at index 256.
#[test]
fn go_test_pre_alloc_int64() {
    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::LongLong), 128);
    col.resize_int64(256, true);
    assert_eq!(col.with_int64s_mut(|values| values.len()), 256);
    for i in 0..256 {
        assert!(col.is_null(i));
    }
    col.append_int64(2333);
    assert!(!col.is_null(256));
    assert_eq!(
        col.with_int64s_mut(|values| (values.len(), values[256])),
        (257, 2333)
    );
}

/// Go `TestPreAllocUint64`.
#[test]
fn go_test_pre_alloc_uint64() {
    let tll = FieldType::new(FieldTypeCode::LongLong).with_unsigned(true);
    let mut col = Column::new_column(&tll, 128);
    col.resize_uint64(256, true);
    assert_eq!(col.with_uint64s_mut(|values| values.len()), 256);
    for i in 0..256 {
        assert!(col.is_null(i));
    }
    col.append_uint64(2333);
    assert!(!col.is_null(256));
    assert_eq!(
        col.with_uint64s_mut(|values| (values.len(), values[256])),
        (257, 2333u64)
    );
}

/// Go `TestPreAllocFloat32`.
#[test]
fn go_test_pre_alloc_float32() {
    let mut col = Column::new_fixed_len_column(4, 128);
    col.resize_float32(256, true);
    assert_eq!(col.with_float32s_mut(|values| values.len()), 256);
    for i in 0..256 {
        assert!(col.is_null(i));
    }
    col.append_float32(2333.0);
    assert!(!col.is_null(256));
    assert_eq!(
        col.with_float32s_mut(|values| (values.len(), values[256])),
        (257, 2333.0f32)
    );
}

/// Go `TestPreAllocFloat64`.
#[test]
fn go_test_pre_alloc_float64() {
    let mut col = Column::new_fixed_len_column(8, 128);
    col.resize_float64(256, true);
    assert_eq!(col.with_float64s_mut(|values| values.len()), 256);
    for i in 0..256 {
        assert!(col.is_null(i));
    }
    col.append_float64(2333.0);
    assert!(!col.is_null(256));
    assert_eq!(
        col.with_float64s_mut(|values| (values.len(), values[256])),
        (257, 2333.0f64)
    );
}

/// Go `TestPreAllocDecimal`. The final Go assertion reads the decimal column
/// through an unsafe `float64` reinterpret cast (`len(col.Float64s())`); this
/// port asserts the same row count through the type-checked decimals view.
#[test]
fn go_test_pre_alloc_decimal() {
    let mut col = Column::new_fixed_len_column(MYDECIMAL_STRUCT_SIZE as usize, 128);
    col.resize_decimal(256, true);
    assert_eq!(col.with_decimals_mut(|values| values.len()), 256);
    for i in 0..256 {
        assert!(col.is_null(i));
    }
    col.append_my_decimal(&MyDecimal::default());
    assert!(!col.is_null(256));
    assert_eq!(col.with_decimals_mut(|values| values.len()), 257);
}

/// Go `TestPreAllocTime`.
#[test]
fn go_test_pre_alloc_time() {
    let mut col = Column::new_fixed_len_column(SIZE_TIME as usize, 128);
    col.resize_time(256, true);
    assert_eq!(col.with_times_mut(|values| values.len()), 256);
    for i in 0..256 {
        assert!(col.is_null(i));
    }
    col.append_time(
        Time::new(
            tidb_datatype::CoreTime::from_date(0, 0, 0, 0, 0, 0, 0),
            tidb_datatype::TimeType::DateTime,
            0,
        )
        .expect("the zero datetime is representable"),
    );
    assert!(!col.is_null(256));
    assert_eq!(col.with_times_mut(|values| values.len()), 257);
}

/// Go `TestNull`: a fully-null resize plus scattered `SetNull(false)` flips,
/// then the exact `SetNulls`/`SetNull` counts on small resizes.
#[test]
fn go_test_null() {
    let mut col = Column::new_fixed_len_column(8, 32);
    col.resize_float64(1024, true);
    assert_eq!(col.null_count(), 1024);

    // Go draws 512 distinct-ish random indices; the same xorshift generator
    // keeps the coverage and the reproducibility.
    let mut rng = Rng(7);
    let mut not_nulls = std::collections::HashSet::new();
    for _ in 0..512 {
        let idx = (rng.next_u64() % 1024) as usize;
        not_nulls.insert(idx);
        col.set_null(idx, false);
    }

    assert_eq!(col.null_count(), 1024 - not_nulls.len());
    for &idx in &not_nulls {
        assert!(!col.is_null(idx));
    }

    col.resize_float64(8, true);
    col.set_nulls(0, 8, true);
    col.set_null(7, false);
    assert_eq!(col.null_count(), 7);

    col.resize_float64(8, true);
    col.set_nulls(0, 8, true);
    assert_eq!(col.null_count(), 8);

    col.resize_float64(9, true);
    col.set_nulls(0, 9, true);
    col.set_null(8, false);
    assert_eq!(col.null_count(), 8);
}

/// Go `TestSetNulls`: ranged null writes accumulate exactly like the tracked
/// index set.
#[test]
fn go_test_set_nulls() {
    let mut col = Column::new_fixed_len_column(8, 32);
    col.resize_float64(1024, true);
    assert_eq!(col.null_count(), 1024);

    col.set_nulls(0, 1024, false);
    assert_eq!(col.null_count(), 0);

    let mut rng = Rng(11);
    let mut null_map = std::collections::HashSet::new();
    for _ in 0..100 {
        let begin = (rng.next_u64() % 1024) as usize;
        let l = (rng.next_u64() % 37) as usize;
        let end = (begin + l).min(1024);
        for i in begin..end {
            null_map.insert(i);
        }
        col.set_nulls(begin, end, true);

        assert_eq!(null_map.len(), col.null_count());
        for &k in &null_map {
            assert!(col.is_null(k));
        }
    }

    col.resize_float64(19, true);
    col.set_nulls(3, 18, false);
    assert_eq!(col.null_bitmap, [0xf8, 0xff, 0x03]);
    col.set_nulls(5, 17, true);
    assert_eq!(col.null_bitmap, [0x18, 0, 0x02]);
    col.set_nulls(16, 16, false);
    assert_eq!(col.null_bitmap, [0x18, 0, 0x02]);
}

/// Go `TestResizeReserve`: random resizes land on the exact row count, and
/// variable-length reserves never create rows.
#[test]
fn go_test_resize_reserve() {
    let mut rng = Rng(13);
    let mut c_i64s = Column::new_fixed_len_column(8, 0);
    assert_eq!(c_i64s.length(), 0);
    for _ in 0..100 {
        let n = (rng.next_u64() % 1024) as usize;
        c_i64s.resize_int64(n, true);
        assert_eq!(c_i64s.length(), n);
        assert_eq!(c_i64s.with_int64s_mut(|values| values.len()), n);
    }
    c_i64s.resize_int64(0, true);
    assert_eq!(c_i64s.length(), 0);
    assert_eq!(c_i64s.with_int64s_mut(|values| values.len()), 0);

    let mut c_strs = Column::new_var_len_column(0);
    for _ in 0..100 {
        let n = (rng.next_u64() % 1024) as usize;
        c_strs.reserve_string(n);
        assert_eq!(c_strs.length(), 0);
    }
    c_strs.reserve_string(0);
    assert_eq!(c_strs.length(), 0);
}

/// Go `TestGetRaw`: raw fixed cells are the native-endian value bytes; raw
/// var cells are the stored string bytes.
#[test]
fn go_test_get_raw() {
    let fields = vec![FieldType::new(FieldTypeCode::Float)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024i64 {
        chk.column_mut(0).append_float32(i as f32);
    }
    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0i64;
    let mut row = it.begin();
    while row != it.end() {
        let f = i as f32;
        assert_eq!(row.expect("not end").get_raw(0), &f.to_ne_bytes()[..]);
        assert_eq!(chk.column(0).get_raw(i as usize), &f.to_ne_bytes()[..]);
        i += 1;
        row = it.next_row();
    }

    let fields = vec![FieldType::new(FieldTypeCode::VarString)];
    let mut chk = Chunk::new_chunk_with_capacity(&fields, 1024);
    for i in 0..1024usize {
        chk.column_mut(0).append_string(i.to_string().as_str());
    }
    let mut it = crate::iterator::Iterator4Chunk::new(&chk);
    let mut i = 0u64;
    let mut row = it.begin();
    while row != it.end() {
        let expected = i.to_string();
        assert_eq!(row.expect("not end").get_raw(0), expected.as_bytes());
        assert_eq!(chk.column(0).get_raw(i as usize), expected.as_bytes());
        i += 1;
        row = it.next_row();
    }
}

/// Go `TestResize`: every fixed-width family resizes to zero values.
#[test]
fn go_test_resize() {
    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::LongLong), 1024);
    for i in 0..1024i64 {
        col.append_int64(i);
    }
    col.resize_int64(1024, false);
    for i in 0..1024 {
        assert_eq!(col.with_int64s_mut(|values| values[i]), 0);
    }

    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::Float), 1024);
    for i in 0..1024i64 {
        col.append_float32(i as f32);
    }
    col.resize_float32(1024, false);
    for i in 0..1024 {
        assert_eq!(col.with_float32s_mut(|values| values[i]), 0.0);
    }

    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::Double), 1024);
    for i in 0..1024i64 {
        col.append_float64(i as f64);
    }
    col.resize_float64(1024, false);
    for i in 0..1024 {
        assert_eq!(col.with_float64s_mut(|values| values[i]), 0.0);
    }

    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::NewDecimal), 1024);
    for i in 0..1024i64 {
        col.append_my_decimal(&MyDecimal::from_int(i));
    }
    col.resize_decimal(1024, false);
    for i in 0..1024 {
        assert_eq!(col.get_my_decimal(i), MyDecimal::default());
    }

    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::Duration), 1024);
    for i in 0..1024i64 {
        col.append_duration(MySqlDuration::from_raw_parts(i, i.min(6)));
    }
    col.resize_go_duration(1024, false);
    for i in 0..1024 {
        assert_eq!(col.with_go_durations_mut(|values| values[i]), 0);
    }

    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::Datetime), 1024);
    let mut rng = Rng(17);
    for _ in 0..1024 {
        let t = Time::new(
            tidb_datatype::CoreTime::from_date(
                (rng.next_u64() % 2200) as u16,
                (rng.next_u64() % 10 + 1) as u8,
                (rng.next_u64() % 20 + 1) as u8,
                (rng.next_u64() % 12) as u8,
                (rng.next_u64() % 60) as u8,
                (rng.next_u64() % 60) as u8,
                (rng.next_u64() % 1_000_000) as u32,
            ),
            tidb_datatype::TimeType::Date,
            0,
        )
        .expect("valid time");
        col.append_time(t);
    }
    col.resize_time(1024, false);
    for i in 0..1024 {
        assert_eq!(
            col.get_time(i),
            Time::new(
                tidb_datatype::CoreTime::from_date(0, 0, 0, 0, 0, 0, 0),
                tidb_datatype::TimeType::DateTime,
                0,
            )
            .expect("zero time")
        );
    }
}

/// Go `TestReserve`: `Reserve` grows the spare capacity of all three buffers
/// without touching a single stored byte.
#[test]
fn go_test_reserve() {
    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::VarString), 0);
    assert_eq!(col.get_data_cap(), 0);
    assert!(col.get_offset_cap() >= 1);
    assert_eq!(col.get_null_bitmap_cap(), 0);
    col.reserve(10, 10, 10);
    assert!(col.get_data_cap() >= 10);
    assert!(col.get_offset_cap() - col.offsets.len() >= 10);
    assert!(col.get_null_bitmap_cap() >= (10 + 7) >> 3);

    // Go appends into the raw slices directly; this port writes through the
    // same raw buffers with the crate's cell primitives.
    col.data.extend_from_slice(&[12, 24, 35, 56, 78]);
    for offset in [10i64, 20, 50, 66, 99] {
        col.offsets.push(offset);
    }
    col.null_bitmap
        .extend_from_slice(&[0b0000_0001, 0, 0b0000_0001, 0, 0b0000_0001]);
    col.length = 5;

    col.reserve(100, 100, 100);
    // Go's assertions lean on `slices.Grow` overshoot (`>=105` spare); this
    // port pins the documented `Grow` guarantee instead: at least the
    // requested number of spare entries beyond the stored bytes.
    assert!(col.get_data_cap() - col.data.len() >= 100);
    assert!(col.get_offset_cap() - col.offsets.len() >= 100);
    assert!(
        col.null_bitmap.capacity() - col.null_bitmap.len() >= 100,
        "null bitmap spare"
    );

    let raw = col.data.snapshot();
    assert_eq!(&raw[..5], &[12, 24, 35, 56, 78]);

    assert_eq!(col.offsets, vec![0, 10, 20, 50, 66, 99]);
    assert_eq!(col.null_bitmap[0], 0b0000_0001);
    assert_eq!(col.null_bitmap[1], 0);
    assert_eq!(col.null_bitmap[2], 0b0000_0001);
    assert_eq!(col.null_bitmap[3], 0);
    assert_eq!(col.null_bitmap[4], 0b0000_0001);
}

/// Go `TestVectorizedNulls`: `MergeNulls` equals the row-wise OR.
#[test]
fn go_test_vectorized_nulls() {
    let mut rng = Rng(19);
    for _ in 0..256 {
        let mut cols: Vec<Column> = Vec::with_capacity(4);
        for _ in 0..4 {
            let mut c = Column::new_column(&FieldType::new(FieldTypeCode::LongLong), 1024);
            c.resize_int64(1024, false);
            for j in 0..1024 {
                if rng.intn10() < 5 {
                    c.set_null(j, true);
                }
            }
            cols.push(c);
        }
        let (l_col, r_col) = (cols[0].clone(), cols[1].clone());
        let mut row_result = cols[3].clone();
        cols[2].set_nulls(0, 1024, false);
        cols[2].merge_nulls(&[&l_col, &r_col]);
        for i in 0..1024 {
            row_result.set_null(i, l_col.is_null(i) || r_col.is_null(i));
        }
        for i in 0..1024 {
            assert_eq!(cols[2].is_null(i), row_result.is_null(i));
        }
    }
}

/// Go `TestResetColumn`: `Reset` retypes the column so that `MergeNulls` and
/// fixed-width appends work on freshly-reset var/fixed columns.
#[test]
fn go_test_reset_column() {
    use tidb_datatype::EvalType;
    let mut col0 = Column::new_column(&FieldType::new(FieldTypeCode::VarString), 0);
    let col1 = Column::new_column(&FieldType::new(FieldTypeCode::LongLong), 0);

    col0.reset_for_eval_type(EvalType::Int);
    col0.merge_nulls(&[&col1]);

    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::Datetime), 0);
    col.reset_for_eval_type(EvalType::Duration);
    col.append_duration(MySqlDuration::default());
    assert_eq!(
        col.get_duration(0, 0).nanoseconds().to_ne_bytes().len(),
        std::mem::size_of::<i64>()
    );
}

/// Go `TestColumnResizeInt64`: the null bitmap is truncated/extended bit
/// exactly, including the partial trailing byte.
#[test]
fn go_test_column_resize_int64() {
    let mut col = Column::new_column(&FieldType::new(FieldTypeCode::LongLong), 2);
    col.append_uint64(11);
    col.append_uint64(11);

    col.resize_int64(4, false);
    assert_eq!(col.null_bitmap, vec![0b1111]);
    col.append_uint64(11);
    assert_eq!(col.null_bitmap, vec![0b1111_1]);
    col.append_null();
    assert_eq!(col.null_bitmap, vec![0b0111_11]);

    col.resize_uint64(11, false);
    assert_eq!(col.null_bitmap, vec![0b1111_1111, 0b111]);

    col.resize_uint64(7, true);
    assert_eq!(col.null_bitmap, vec![0]);

    col.append_uint64(32);
    col.append_uint64(32);
    assert_eq!(col.null_bitmap, vec![0b1000_0000, 0b1]);
}

#[test]
fn zero_value_variable_column_reads_as_empty_bytes() {
    let column = Column::default();
    assert!(column.get_bytes(0).is_empty());
}

#[test]
fn write_int64_rows_clears_reused_null_cell_bytes() {
    let mut column = Column::new_fixed_len_column(8, 2);
    column.append_int64(99);
    column.append_int64(123);

    column.write_int64_rows([Some(-7), None, Some(41)].into_iter());
    assert_eq!(column.length(), 3);
    assert_eq!(column.get_int64(0), -7);
    assert!(column.is_null(1));
    assert_eq!(column.get_int64(1), 0);
    assert_eq!(column.get_int64(2), 41);
}
#[test]
fn borrowed_json_metadata_rechecks_replaced_cells() {
    use tidb_datatype::{BinaryJSON, BinaryJSONError};

    let text = "界".repeat(2048);
    let parsed = BinaryJSON::parse(&format!("{{\"wide\":\"{text}\"}}")).unwrap();
    let value = BinaryJSON::from_encoded_parts(parsed.type_code(), parsed.value());
    let mut column = Column::new_var_len_column(1);
    column.append_json(&value);

    assert_eq!(column.raw_cells().json_depth(0), Ok(2));
    assert_eq!(
        column.raw_cells().json_object_keys(0),
        Ok(Some(parsed.keys().unwrap()))
    );

    let mut invalid = value.encoded();
    *invalid.last_mut().unwrap() = 0xff;
    column.set_raw(0, &invalid);
    assert_eq!(
        column.raw_cells().json_depth(0),
        Err(BinaryJSONError::InvalidBinary)
    );
    assert_eq!(
        column.raw_cells().json_object_keys(0),
        Err(BinaryJSONError::InvalidBinary)
    );

    column.set_raw(0, &value.encoded());
    assert_eq!(column.raw_cells().json_depth(0), Ok(2));
}

#[test]
fn sql_json_depth_checks_the_empty_container_header() {
    use tidb_datatype::{BinaryJSON, BinaryJSONError};

    let mut column = Column::new_var_len_column(2);
    for (row, document) in ["[]", "{}"].into_iter().enumerate() {
        let empty = BinaryJSON::parse(document).unwrap();
        let mut invalid = empty.encoded();
        invalid[5] = 7;
        assert_eq!(empty.get_elem_depth(), Ok(1));
        assert_eq!(
            BinaryJSON::from_encoded_parts(invalid[0], &invalid[1..]).get_elem_depth(),
            Err(BinaryJSONError::InvalidBinary),
        );

        column.append_json(&empty);
        assert_eq!(column.raw_cells().json_depth_for_sql(row), Ok(1));
        column.set_raw(row, &invalid);
        assert_eq!(column.raw_cells().json_depth_for_sql(row), Err(BinaryJSONError::InvalidBinary));
    }
}

#[test]
fn sql_json_depth_cache_is_separate_and_clears_on_replacement() {
    use tidb_datatype::{BinaryJSON, BinaryJSONError, JSON_TYPE_CODE_LITERAL};

    let parsed = BinaryJSON::parse(&format!("[{}[0]]", "0,".repeat(1024))).unwrap();
    let raw = BinaryJSON::from_encoded_parts(parsed.type_code(), parsed.value());
    let mut column = Column::new_var_len_column(2);
    column.append_json(&raw);
    column.append_json(&raw);
    assert_eq!(column.raw_cells().json_depth_for_sql(0), Ok(3));
    assert_eq!(column.raw_cells().json_depth_for_sql(1), Ok(3));
    assert_eq!(column.get_json(0).known_encoded_layout(), None);

    let mut encoded = raw.encoded();
    let last = 1 + 8 + 1024 * 5;
    encoded[last] = JSON_TYPE_CODE_LITERAL;
    encoded[last + 1] = 0;
    column.set_raw(0, &encoded);
    assert_eq!(column.raw_cells().json_depth_for_sql(0), Ok(2));
    assert_eq!(column.raw_cells().json_depth_for_sql(1), Ok(3));
    column.reset();
    column.append_bytes(&[]);
    column.append_json(&raw);
    assert_eq!(column.raw_cells().json_depth_for_sql(0), Err(BinaryJSONError::InvalidBinary));
}

/// A string read out of a chunk shares its bytes with its copies, as Go's
/// datum shares its slice: a write that copies a row (its old and new rows)
/// copies no string bytes. Short strings stay inline; long ones of an owned
/// column are copied once, into the datum.
#[test]
fn a_copied_string_datum_shares_its_bytes_with_its_clones() {
    let field_type = FieldType::new(tidb_datatype::FieldTypeCode::VarString);
    for len in [33, 64, 120, 1000] {
        let value = vec![b'x'; len];
        // A packed column of many cells: reading one copies it rather than
        // pinning the whole column.
        let mut chunk = Chunk::new_chunk_with_capacity(std::slice::from_ref(&field_type), 16);
        for _ in 0..16 {
            chunk.append_bytes(0, &value);
        }
        let datum = chunk.get_row(0).get_datum(0, &field_type);
        assert_ne!(datum.go_bytes().as_ptr(), chunk.column(0).get_bytes(0).as_ptr(), "len {len} copies");
        let copy = datum.clone();
        let (tidb_datatype::Datum::String(original), tidb_datatype::Datum::String(copied)) = (&datum, &copy)
        else {
            panic!("expected string datums: {datum:?}");
        };
        assert_eq!(original.bytes(), value.as_slice());
        assert_eq!(original.bytes().as_ptr(), copied.bytes().as_ptr(), "len {len}");
    }
}
