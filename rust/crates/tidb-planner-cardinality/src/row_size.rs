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

//! Average row-size estimation, Go `pkg/planner/cardinality/row_size.go`.

use tidb_datatype::FieldTypeCode;
use tidb_expr::column::Column;
use tidb_kv::store_type::StoreType;
use tidb_mathutil::float_max;
use tidb_planner_property::stats_info::{HistColl, HistCollExt as _};
use tidb_stats::column::Column as ColumnStats;

const PSEUDO_COL_SIZE: f64 = 8.0;

/// Go `math.Round(value*100) / 100`.
fn round_two(value: f64) -> f64 {
    (value * 100.0).round() / 100.0
}

/// Go `cardinality.GetIndexAvgRowSize(ctx, coll, cols, isUnique)`: the
/// average row size of an index scan. A plan without statistics (`None`)
/// counts as a pseudo collection here and below.
#[must_use]
pub fn get_index_avg_row_size<'a>(
    coll: Option<&HistColl>,
    cols: impl Iterator<Item = &'a Column>,
    is_unique: bool,
    enable_chunk_rpc: bool,
) -> f64 {
    let mut size = get_avg_row_size(coll, cols, true, true, enable_chunk_rpc);
    // tablePrefix(1) + tableID(8) + indexPrefix(2) + indexID(8)
    // Because the cols for index scan always contain the handle, so we don't add the rowID here.
    size += 19.0;
    if !is_unique {
        // add the len("_")
        size += 1.0;
    }
    size
}

/// Go `cardinality.GetTableAvgRowSize(ctx, coll, cols, storeType,
/// handleInCols)`: the average row size of a table scan, without the index
/// key-value pairs.
#[must_use]
pub fn get_table_avg_row_size<'a>(
    coll: Option<&HistColl>,
    cols: impl Iterator<Item = &'a Column>,
    store: StoreType,
    handle_in_cols: bool,
    enable_chunk_rpc: bool,
) -> f64 {
    let mut size = get_avg_row_size(coll, cols, false, true, enable_chunk_rpc);
    match store {
        StoreType::TiKv => {
            size += tidb_tablecodec::table_key::RECORD_ROW_KEY_LEN as f64;
            // The `cols` for TiKV always contain the row_id, so prefix row size subtract its length.
            size -= 8.0;
        }
        StoreType::TiFlash if !handle_in_cols => size += 8.0,
        StoreType::TiFlash | StoreType::TiDb | StoreType::Unspecified => {}
    }
    float_max(0.0, size)
}

/// `coll.GetCol(col.UniqueID)`, or `None` when it cannot size the column:
/// Normally this would not happen, it is for compatibility with old version
/// stats which does not include TotColSize.
fn sized_column(coll: &HistColl, col: &Column) -> Option<tidb_stats::SharedColumn> {
    coll.histogram(col.unique_id).filter(|stats| {
        stats.is_handle || stats.histogram.tot_col_size != 0 || stats.histogram.null_count == coll.realtime_count
    })
}

/// The collection to size columns by: Go `coll.Pseudo || coll.ColNum() == 0
/// || coll.RealtimeCount == 0` has none.
fn sized_coll(coll: Option<&HistColl>) -> Option<&HistColl> {
    coll.filter(|coll| !coll.pseudo && coll.column_count() != 0 && coll.realtime_count != 0)
}

/// Go `cardinality.GetAvgRowSize(ctx, coll, cols, isEncodedKey, isForScan)`:
/// the average row size of the given columns.
#[must_use]
pub fn get_avg_row_size<'a>(
    coll: Option<&HistColl>,
    cols: impl Iterator<Item = &'a Column>,
    is_encoded_key: bool,
    is_for_scan: bool,
    enable_chunk_rpc: bool,
) -> f64 {
    let coll = sized_coll(coll);
    let chunk_format = enable_chunk_rpc && !is_for_scan;
    let mut len = 0;
    let mut size = 0.0;
    for col in cols {
        len += 1;
        size += match coll.and_then(|coll| Some((coll, sized_column(coll, col)?))) {
            None => PSEUDO_COL_SIZE,
            Some((coll, stats)) if chunk_format => avg_col_size_chunk_format(&stats, coll.realtime_count),
            // We differentiate if the column is encoded as key or value, because the resulted size
            // is different.
            Some((coll, stats)) => avg_col_size(&stats, coll.realtime_count, is_encoded_key),
        };
    }
    // Avoid errors related to size less than zero
    size = float_max(0.0, size);
    if chunk_format {
        // Add 1/8 byte for each column's nullBitMap byte.
        return size + f64::from(len) / 8.0;
    }
    // Add 1 byte for each column's flag byte. See `encode` for details.
    size + f64::from(len)
}

/// Go `chunk.EstimateTypeWidth(col.GetStaticType())`.
#[must_use]
pub fn estimate_col_width(col: &Column) -> f64 {
    col.get_static_type()
        .map_or(0.0, |field_type| tidb_chunk::codec::estimate_type_width(field_type) as f64)
}

/// Go `cardinality.GetAvgRowSizeDataInDiskByRows(coll, cols)`: the average
/// row size of the given columns on disk.
#[must_use]
pub fn get_avg_row_size_data_in_disk_by_rows<'a>(
    coll: Option<&HistColl>,
    cols: impl Iterator<Item = &'a Column>,
) -> f64 {
    let coll = sized_coll(coll);
    let mut len = 0;
    let mut size = 0.0;
    for col in cols {
        len += 1;
        size += match coll.and_then(|coll| Some((coll, sized_column(coll, col)?))) {
            None => estimate_col_width(col),
            Some((coll, stats)) => avg_col_size_data_in_disk_by_rows(&stats, coll.realtime_count),
        };
    }
    // Add 8 byte for each column's size record. See `DataInDiskByRows` for details.
    float_max(0.0, size + f64::from(8 * len))
}

/// Go `c.Histogram.Tp.GetType()`.
fn type_code(c: &ColumnStats) -> FieldTypeCode {
    c.info
        .as_ref()
        .map_or(FieldTypeCode::Unspecified, |info| info.read().field_type.code())
}

/// Go `chunk.GetFixedLen(c.Histogram.Tp)`, `None` when it is negative.
fn fixed_len(c: &ColumnStats) -> Option<f64> {
    let len = tidb_chunk::codec::get_fixed_len(&c.info.as_ref()?.read().field_type);
    (len >= 0).then_some(len as f64)
}

/// Go `cardinality.AvgColSize(c, count, isKey)`: the average column size of
/// the histogram. These sizes are derived from function `encode` and
/// `Datum::ConvertTo`, so we need to update them if those 2 functions are
/// changed.
#[must_use]
pub fn avg_col_size(c: &ColumnStats, count: i64, is_key: bool) -> f64 {
    if count == 0 {
        return 0.0;
    }
    // Note that, if the handle column is encoded as value, instead of key, i.e,
    // when the handle column is in a unique index, the real column size may be
    // smaller than 8 because it is encoded using `EncodeVarint`. Since we don't
    // know the exact value size now, use 8 as approximation.
    if c.is_handle {
        return 8.0;
    }
    let hist_count = c.total_row_count();
    let mut not_null_ratio = 1.0;
    if hist_count > 0.0 {
        not_null_ratio = float_max(0.0, 1.0 - c.histogram.null_count as f64 / hist_count);
    }
    match type_code(c) {
        FieldTypeCode::Float
        | FieldTypeCode::Double
        | FieldTypeCode::Duration
        | FieldTypeCode::Date
        | FieldTypeCode::Datetime
        | FieldTypeCode::Timestamp => return 8.0 * not_null_ratio,
        FieldTypeCode::Tiny
        | FieldTypeCode::Short
        | FieldTypeCode::Int24
        | FieldTypeCode::Long
        | FieldTypeCode::LongLong
        | FieldTypeCode::Year
        | FieldTypeCode::Enum
        | FieldTypeCode::Bit
        | FieldTypeCode::Set
            if is_key =>
        {
            return 8.0 * not_null_ratio
        }
        _ => {}
    }
    // Keep two decimal place.
    float_max(0.0, round_two(c.histogram.tot_col_size as f64 / count as f64))
}

/// Go `cardinality.AvgColSizeChunkFormat(c, count)`: the average column size
/// of the histogram. These sizes are derived from function `Encode` and
/// `DecodeToChunk`, so we need to update them if those 2 functions are
/// changed.
#[must_use]
pub fn avg_col_size_chunk_format(c: &ColumnStats, count: i64) -> f64 {
    if count == 0 {
        return 0.0;
    }
    if let Some(fixed_len) = fixed_len(c) {
        return fixed_len;
    }
    // Keep two decimal place.
    // Add 8 bytes for unfixed-len type's offsets.
    // Minus Log2(avgSize) for unfixed-len type LEN.
    let avg_size = c.histogram.tot_col_size as f64 / count as f64;
    if avg_size < 1.0 {
        return float_max(0.0, round_two(avg_size)) + 8.0;
    }
    float_max(0.0, round_two(avg_size - avg_size.log2())) + 8.0
}

/// Go `cardinality.AvgColSizeDataInDiskByRows(c, count)`: the average column
/// size of the histogram. These sizes are derived from
/// `chunk.DataInDiskByRows` so we need to update them if those 2 functions
/// are changed.
#[must_use]
pub fn avg_col_size_data_in_disk_by_rows(c: &ColumnStats, count: i64) -> f64 {
    if count == 0 {
        return 0.0;
    }
    let hist_count = c.total_row_count();
    let mut not_null_ratio = 1.0;
    if hist_count > 0.0 {
        not_null_ratio = 1.0 - c.histogram.null_count as f64 / hist_count;
    }
    if let Some(fixed_len) = fixed_len(c) {
        return fixed_len * not_null_ratio;
    }
    // Keep two decimal place.
    // Minus Log2(avgSize) for unfixed-len type LEN.
    let avg_size = c.histogram.tot_col_size as f64 / count as f64;
    if avg_size < 1.0 {
        return float_max(0.0, round_two(avg_size));
    }
    round_two(avg_size - avg_size.log2())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tidb_datatype::{Datum, FieldType};
    use tidb_model::{ColumnInfo, GoShared};
    use tidb_planner_property::stats_info::loaded_hist_coll_for_test;
    use tidb_stats::histogram::{Bucket, Histogram};

    /// The statistics ANALYZE leaves for a column of `rows` rows.
    fn stats(code: FieldTypeCode, tot_col_size: i64, null_count: i64, rows: i64) -> ColumnStats {
        ColumnStats {
            info: Some(GoShared::new(ColumnInfo { field_type: FieldType::new(code), ..Default::default() })),
            histogram: Histogram {
                tot_col_size,
                null_count,
                buckets: vec![Bucket {
                    count: rows - null_count,
                    repeat: 1,
                    ndv: 0,
                    lower_bound: Datum::Int(0),
                    upper_bound: Datum::Int(0),
                }]
                .into(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Go `TestAvgColLen`: `t(c1 int, c2 varchar(100), c3 float, c4 datetime,
    /// c5 varchar(100))` analyzed with one row, then with two.
    #[test]
    fn test_avg_col_len() {
        use FieldTypeCode::{Datetime, Float, Long, Varchar};
        let variable = ((10.5_f64 - 10.5_f64.log2()) * 100.0).round() / 100.0;
        // (type, TotColSize, NullCount), AvgColSize, AvgColSizeDataInDiskByRows, AvgColSizeChunkFormat
        for (rows, columns) in [
            (1, [
                ((Long, 1, 0), 1.0, 8.0, 8.0),
                // The size of varchar type is LEN + BYTE, here is 1 + 7 = 8
                ((Varchar, 8, 0), 8.0, 8.0 - 3.0, 8.0 - 3.0 + 8.0),
                ((Float, 4, 0), 8.0, 4.0, 4.0),
                ((Datetime, 8, 0), 8.0, 8.0, 8.0),
                ((Varchar, 0, 1), 0.0, 0.0, 8.0),
            ]),
            (2, [
                ((Long, 3, 0), 1.5, 8.0, 8.0),
                ((Varchar, 21, 0), 10.5, variable, variable + 8.0),
                ((Float, 8, 0), 8.0, 4.0, 4.0),
                ((Datetime, 16, 0), 8.0, 8.0, 8.0),
                ((Varchar, 0, 2), 0.0, 0.0, 8.0),
            ]),
        ] {
            for ((code, tot_col_size, null_count), avg, disk, chunk) in columns {
                let c = stats(code, tot_col_size, null_count, rows);
                assert_eq!(avg_col_size(&c, rows, false), avg, "{code:?} of {rows} rows");
                assert_eq!(avg_col_size_data_in_disk_by_rows(&c, rows), disk, "{code:?} of {rows} rows");
                assert_eq!(avg_col_size_chunk_format(&c, rows), chunk, "{code:?} of {rows} rows");
            }
        }
    }

    #[test]
    fn row_sizes_add_the_parts_of_their_format() {
        let cols = [
            Column::new(1, FieldType::new(FieldTypeCode::Long)),
            Column::new(2, FieldType::new(FieldTypeCode::Varchar)),
        ];
        let hist = |pseudo| {
            loaded_hist_coll_for_test(
                pseudo,
                1,
                0,
                [(1, stats(FieldTypeCode::Long, 1, 0, 1)), (2, stats(FieldTypeCode::Varchar, 8, 0, 1))],
                [],
            )
        };
        let coll = hist(false);
        // Two value flags are added for the normal row format.
        assert_eq!(get_avg_row_size(Some(&coll), cols.iter(), false, true, false), 11.0);
        // Chunk RPC adds one null-bitmap byte per eight columns and uses chunk
        // widths for values.
        assert_eq!(get_avg_row_size(Some(&coll), cols.iter(), false, false, true), 21.25);
        assert_eq!(get_avg_row_size(Some(&hist(true)), cols.iter(), false, true, false), 18.0);
        assert_eq!(get_avg_row_size(None, cols.iter(), false, true, false), 18.0);
        assert_eq!(get_avg_row_size_data_in_disk_by_rows(Some(&coll), cols.iter()), 29.0);
        assert_eq!(get_index_avg_row_size(Some(&coll), cols.iter(), true, false), 37.0);
        assert_eq!(get_index_avg_row_size(Some(&coll), cols.iter(), false, false), 38.0);
        assert_eq!(get_table_avg_row_size(Some(&coll), cols.iter(), StoreType::TiKv, true, false), 22.0);
        assert_eq!(get_table_avg_row_size(Some(&coll), cols.iter(), StoreType::TiFlash, false, false), 19.0);

        // A column the statistics do not have.
        let missing = [Column::new(3, FieldType::new(FieldTypeCode::Date))];
        assert_eq!(get_avg_row_size(Some(&coll), missing.iter(), false, true, false), 9.0);
        assert_eq!(get_avg_row_size_data_in_disk_by_rows(Some(&coll), missing.iter()), 16.0);
    }

    #[test]
    fn column_sizes_at_their_bounds() {
        let handle = ColumnStats { is_handle: true, ..stats(FieldTypeCode::LongLong, 99, 0, 1) };
        assert_eq!(avg_col_size(&handle, 0, false), 0.0);
        assert_eq!(avg_col_size(&handle, 1, false), 8.0);

        let negative = stats(FieldTypeCode::Varchar, -10, 0, 1);
        assert_eq!(avg_col_size(&negative, 1, false), 0.0);
        assert_eq!(avg_col_size_chunk_format(&negative, 1), 8.0);
        assert_eq!(avg_col_size_data_in_disk_by_rows(&negative, 1), 0.0);
    }
}
