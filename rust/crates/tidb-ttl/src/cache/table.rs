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

//! Go `pkg/ttl/cache/table.go`, complete: the physical table a TTL job runs
//! against, the arithmetic that cuts its key space into scan ranges, and the
//! evaluation of its TTL interval into an expiry instant.
//!
//! Every symbol of the Go file is present. [`PhysicalTable`] and its two
//! constructors, `getTableKeyColumns`, `ValidateKeyPrefix`, `FullName`,
//! `ScanRange`, the whole split family (`SplitScanRanges`, `splitIntRanges`,
//! `splitCommonHandleRanges`, `splitRawKeyRanges`, `unsignedEdge`), all four
//! key-decoding helpers (`GetNextIntHandle`,
//! `GetNextIntDatumFromCommonHandle`, `GetNextBytesHandleDatum`,
//! `GetASCIIPrefixDatumFromBytes`) and the expiry family ([`eval_expire_time`],
//! [`PhysicalTable::eval_expire_time`], [`set_mock_expire_time`],
//! [`MockExpireTimeKey`]) come across.
//!
//! Go's `init()` derives `commonHandleBytesByte`/`IntByte`/`UintByte` by
//! encoding a sample datum through `codec.EncodeKey` and taking the leading
//! flag byte; here those bytes are `tidb_codec`'s `BYTES_FLAG`, `INT_FLAG` and
//! `UINT_FLAG` directly — the same values from the same authority, so the
//! derivation has nothing left to do.
//!
//! Narrowings, each named at its own definition site:
//! - [`RegionCache`] `// boundary:` `tikv.Storage`/`tikv.RegionCache`.
//! - [`find_primary_index`] `// boundary:` `pkg/table/tables.FindPrimaryIndex`.
//! - [`TimeUnitType`] `// boundary:` `pkg/parser/ast.TimeUnitType`, not yet in
//!   `tidb-ast`.
//! - [`eval_expire_time`] carries two further boundaries at its own definition:
//!   the zone type its DST correctness depends on, and the fact that Go's one
//!   `exprstatic.ExprContext` serves as both build and eval context where Rust
//!   splits the two roles across traits it does not implement.
//! - Go's `kv.Handle` return of `GetNextIntHandle` becomes `Option<i64>`: the
//!   function only ever yields `nil` or a `kv.IntHandle`, and every caller
//!   reads `IntValue()`.
//! - `PhysicalTable`'s `KeyColumns`/`TimeColumn` are Go `*model.ColumnInfo`
//!   slices; they are owned values here, so Go's pointer identity with
//!   `TableInfo.Columns` becomes value equality. Only names and field types are
//!   ever read off them. The embedded `*model.TableInfo` keeps pointer identity
//!   because `InfoSchemaCache.newTable` compares it with `==`.

use std::cmp::Ordering;

use chrono::{DateTime, Duration, FixedOffset, Local, TimeZone as _, Utc};
use tidb_ast::CiString;
use tidb_charset::Collation;
use tidb_codec::{decode_cmp_uint_to_int, decode_one, BYTES_FLAG, INT_FLAG, UINT_FLAG};
use tidb_datatype::{Datum, FieldType, SessionTimeZone};
use tidb_expr::column_resolver::ZonedNoResolver;
use tidb_expr::eval_expression_once;
use tidb_expr::simple_expr::{parse_simple_expr, BuildOptions};
use tidb_exprctx::ZonedNoColumns;
use tidb_exprstatic::ExprContext;
use tidb_kv::Key;
use tidb_model::{ColumnInfo, GoShared, IndexInfo, PartitionDefinition, SchemaState, TableInfo};
use tidb_tablecodec::table_key;

use super::{error, Result};

/// Go `getTableKeyColumns`: the cluster-index key columns and their types.
pub fn get_table_key_columns(tbl: &TableInfo) -> Result<(Vec<ColumnInfo>, Vec<FieldType>)> {
    if tbl.pk_is_handle {
        // An integer clustered primary key is encoded directly in the record
        // key. It normally has no independent primary IndexInfo, so TTL's
        // existing PK scan path splits and paginates the table by this handle
        // column.
        for index in 0..tbl.columns.len() {
            let Some(col) = tbl.columns.get(index) else {
                continue;
            };
            let col = col.read();
            if tidb_mysql::has_pri_key_flag(col.field_type.flags() as usize) {
                return Ok((vec![col.clone()], vec![col.field_type.clone()]));
            }
        }
        return Err(error(format!(
            "Cannot find primary key for table: {}",
            tbl.name.original()
        )));
    }

    if tbl.is_common_handle {
        let idx_info = find_primary_index(tbl)
            .ok_or_else(|| error(format!("Cannot find primary index for table: {}", tbl.name)))?;
        let idx_info = idx_info.read();
        let mut columns = Vec::with_capacity(idx_info.columns.len());
        let mut field_types = Vec::with_capacity(idx_info.columns.len());
        for i in 0..idx_info.columns.len() {
            let idx_col = idx_info
                .columns
                .get(i)
                .ok_or_else(|| error("index column is nil"))?;
            let offset = usize::try_from(idx_col.read().offset)
                .map_err(|_| error("negative index column offset"))?;
            let col = tbl
                .columns
                .get(offset)
                .ok_or_else(|| error("index column offset is out of range"))?;
            let col = col.read();
            columns.push(col.clone());
            field_types.push(col.field_type.clone());
        }
        return Ok((columns, field_types));
    }

    let extra_handle_col_info = ColumnInfo::new_extra_handle_col_info();
    let field_type = extra_handle_col_info.field_type.clone();
    Ok((vec![extra_handle_col_info], vec![field_type]))
}

/// `// boundary:` `pkg/table/tables.FindPrimaryIndex`.
///
/// `pkg/table/tables` is not transcreated, and `table.go` calls exactly this
/// one function from it: the first index flagged primary, or none.
fn find_primary_index(tbl: &TableInfo) -> Option<GoShared<IndexInfo>> {
    (0..tbl.indices.len())
        .filter_map(|i| tbl.indices.get(i))
        .find(|idx| idx.read().primary)
}

/// Go `ScanRange`: the range to scan, `[Start, End)`.
///
/// Go's `nil` bound is the empty vector here; both mean "unbounded on that
/// side", and `newFullRange` produces a range with neither bound.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ScanRange {
    /// Go `Start`.
    pub start: Vec<Datum>,
    /// Go `End`.
    pub end: Vec<Datum>,
}

/// Go `newFullRange`.
pub fn new_full_range() -> ScanRange {
    ScanRange::default()
}

/// Go `newDatumRange`.
pub fn new_datum_range(start: Datum, end: Datum) -> ScanRange {
    let mut range = ScanRange::default();
    if !matches!(start, Datum::Null) {
        range.start = vec![start];
    }
    if !matches!(end, Datum::Null) {
        range.end = vec![end];
    }
    range
}

/// Go `nullDatum`.
pub fn null_datum() -> Datum {
    Datum::Null
}

/// Go `PhysicalTable`: information for a physical table in a TTL job.
#[derive(Debug, Clone)]
pub struct PhysicalTable {
    /// Go `ID`: the physical ID of the table.
    pub id: i64,
    /// Go `Schema`: the database name of the table.
    pub schema: CiString,
    /// Go's embedded `*model.TableInfo`.
    pub table_info: GoShared<TableInfo>,
    /// Go `Partition`: the partition name.
    pub partition: CiString,
    /// Go `PartitionDef`: the partition definition.
    pub partition_def: Option<PartitionDefinition>,
    /// Go `KeyColumns`: the cluster index key columns for the table.
    pub key_columns: Vec<ColumnInfo>,
    /// Go `KeyColumnTypes`: the types of the key columns.
    pub key_column_types: Vec<FieldType>,
    /// Go `TimeColumn`: the time column used for TTL.
    pub time_column: Option<ColumnInfo>,
}

impl Default for PhysicalTable {
    fn default() -> Self {
        Self {
            id: 0,
            schema: CiString::default(),
            table_info: GoShared::new(TableInfo::default()),
            partition: CiString::default(),
            partition_def: None,
            key_columns: Vec::new(),
            key_column_types: Vec::new(),
            time_column: None,
        }
    }
}

impl PhysicalTable {
    /// Go's promoted `TableInfo.Name`.
    pub fn name(&self) -> CiString {
        self.table_info.read().name.clone()
    }

    /// Go's promoted `TableInfo.Name.O`.
    pub fn name_original(&self) -> String {
        self.table_info.read().name.original().to_string()
    }

    /// Go's `ttlTable.TableInfo == tblInfo` pointer comparison in
    /// `InfoSchemaCache.newTable`.
    #[must_use]
    pub fn table_info_ptr_eq(&self, other: &GoShared<TableInfo>) -> bool {
        self.table_info.ptr_eq(other)
    }

    /// Go `(*PhysicalTable).ValidateKeyPrefix`.
    pub fn validate_key_prefix(&self, key: &[Datum]) -> Result<()> {
        if key.len() > self.key_columns.len() {
            return Err(error(format!(
                "invalid key length: {}, expected {}",
                key.len(),
                self.key_columns.len()
            )));
        }
        Ok(())
    }

    /// Go `(*PhysicalTable).FullName`.
    pub fn full_name(&self) -> String {
        if !self.partition.lowercase().is_empty() {
            return format!(
                "{}.{}.{}",
                self.schema.original(),
                self.name_original(),
                self.partition.original()
            );
        }
        format!("{}.{}", self.schema.original(), self.name_original())
    }

    pub(crate) fn time_column_ref(&self) -> Result<&ColumnInfo> {
        self.time_column
            .as_ref()
            .ok_or_else(|| error("the table has no TTL time column"))
    }
}

/// Go `NewBasePhysicalTable`: a new `PhysicalTable` with a specific time column.
pub fn new_base_physical_table(
    schema: CiString,
    tbl: &GoShared<TableInfo>,
    partition: CiString,
    time_column: Option<ColumnInfo>,
) -> Result<PhysicalTable> {
    let info = tbl.read();
    if info.state != SchemaState::PUBLIC {
        return Err(error(format!(
            "table '{}.{}' is not a public table",
            schema, info.name
        )));
    }

    let (key_columns, key_column_types) = get_table_key_columns(&info)?;

    let physical_id;
    let mut partition_def = None;
    match info.partition.as_ref() {
        None => {
            if !partition.lowercase().is_empty() {
                return Err(error(format!(
                    "table '{}.{}' is not a partitioned table",
                    schema, info.name
                )));
            }
            physical_id = info.id;
        }
        Some(partition_info) => {
            if partition.lowercase().is_empty() {
                return Err(error(format!(
                    "partition name is required, table '{}.{}' is a partitioned table",
                    schema, info.name
                )));
            }

            // Go retains the last matching definition when names repeat.
            partition_def = partition_info
                .read()
                .definitions
                .with_visible(|definitions| {
                    let index = tidb_model::partition::partition_name_rposition(
                        definitions,
                        partition.lowercase(),
                    )?;
                    Some(definitions[index].clone())
                });

            let Some(def) = partition_def.as_ref() else {
                return Err(error(format!(
                    "partition '{}' is not found in ttl table '{}.{}'",
                    partition.original(),
                    schema,
                    info.name
                )));
            };

            physical_id = def.id;
        }
    }

    Ok(PhysicalTable {
        id: physical_id,
        schema,
        table_info: tbl.clone(),
        partition,
        partition_def,
        key_columns,
        key_column_types,
        time_column,
    })
}

/// Go `NewPhysicalTable`.
pub fn new_physical_table(
    schema: CiString,
    tbl: &GoShared<TableInfo>,
    partition: CiString,
) -> Result<PhysicalTable> {
    let time_column = {
        let info = tbl.read();
        let Some(ttl_info) = info.ttl_info.as_ref() else {
            return Err(error(format!(
                "table '{}.{}' is not a ttl table",
                schema, info.name
            )));
        };
        let column_name = ttl_info.read().column_name.clone();
        let Some(column) = info.find_public_column_by_name(column_name.lowercase()) else {
            return Err(error(format!(
                "time column '{}' is not public in ttl table '{}.{}'",
                column_name, schema, info.name
            )));
        };
        let column = column.read().clone();
        column
    };

    new_base_physical_table(schema, tbl, partition, Some(time_column))
}

// -------------------------------------------------------------------------
// Scan-range splitting
// -------------------------------------------------------------------------

/// Go's `tikv.KeyLocation` as `splitRawKeyRanges` uses it: the two bounds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyLocation {
    /// Go `KeyLocation.StartKey`.
    pub start_key: Vec<u8>,
    /// Go `KeyLocation.EndKey`.
    pub end_key: Vec<u8>,
}

/// Go `kv.KeyRange`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyRange {
    /// Go `KeyRange.StartKey`.
    pub start_key: Vec<u8>,
    /// Go `KeyRange.EndKey`.
    pub end_key: Vec<u8>,
}

/// `// boundary:` `tikv.Storage`'s `GetRegionCache()` and
/// `(*tikv.RegionCache).LocateKeyRange`.
///
/// `client-go` is not transcreated here, and `splitRawKeyRanges` calls exactly
/// one method on the region cache. Go's `NewBackofferWithVars(ctx, maxSleep,
/// nil)` argument is a retry budget with no observable effect on the returned
/// ranges, so it does not appear.
///
/// Go's own tests drive this through a mock PD client; the fixture in
/// `tests/cache_test.rs` implements this trait directly for the same purpose.
pub trait RegionCache {
    /// Go `(*tikv.RegionCache).LocateKeyRange`.
    fn locate_key_range(&self, start_key: &[u8], end_key: &[u8]) -> Result<Vec<KeyLocation>>;
}

/// Go `unsignedEdge`.
///
/// A non-null, non-int datum reaches Go's `d.GetInt64()`, which panics on
/// that kind; this clone is the documented substitute for that panic path.
pub fn unsigned_edge(d: &Datum) -> Datum {
    match d {
        Datum::Null => Datum::new_uint(1 << 63),
        Datum::Int(0) => null_datum(),
        Datum::Int(value) => Datum::new_uint(*value as u64),
        other => other.clone(),
    }
}

impl PhysicalTable {
    /// Go `(*PhysicalTable).SplitScanRanges`.
    ///
    /// Go type-asserts the `kv.Storage` to a `tikv.Storage` and falls back to a
    /// single full range when that fails; `None` is that failed assertion.
    pub fn split_scan_ranges(
        &self,
        store: Option<&dyn RegionCache>,
        split_cnt: i64,
    ) -> Result<Vec<ScanRange>> {
        if self.key_columns.is_empty() || split_cnt <= 1 {
            return Ok(vec![new_full_range()]);
        }

        let Some(store) = store else {
            return Ok(vec![new_full_range()]);
        };

        let ft = self.key_columns[0].field_type.clone();
        let flags = ft.flags() as usize;
        match ft.code().mysql_type() {
            tidb_mysql::TypeTiny
            | tidb_mysql::TypeShort
            | tidb_mysql::TypeLong
            | tidb_mysql::TypeLonglong
            | tidb_mysql::TypeInt24 => {
                if self.key_columns.len() > 1 {
                    return self.split_common_handle_ranges(
                        store,
                        split_cnt,
                        true,
                        tidb_mysql::has_unsigned_flag(flags),
                        None,
                    );
                }
                self.split_int_ranges(store, split_cnt)
            }
            tidb_mysql::TypeBit => {
                self.split_common_handle_ranges(store, split_cnt, false, false, None)
            }
            tidb_mysql::TypeString | tidb_mysql::TypeVarString | tidb_mysql::TypeVarchar => {
                let mut decode: Option<fn(&[u8]) -> Datum> = None;
                if !tidb_mysql::has_binary_flag(flags) {
                    match ft.charset_name() {
                        // ASCII and Latin1 are 8-bit charset, we can use
                        // GetASCIIPrefixDatumFromBytes to decode it.
                        "ascii" | "latin1" => decode = Some(get_ascii_prefix_datum_from_bytes),
                        "utf8" | "utf8mb4" => {
                            // We can only use GetASCIIPrefixDatumFromBytes to
                            // decode UTF8 and UTF8MB4 when they are "utf8_bin"
                            // or "utf8mb4_bin" collation.
                            if matches!(
                                ft.collation_name(),
                                "utf8_bin" | "utf8mb4_bin" | "utf8mb4_0900_bin"
                            ) {
                                decode = Some(get_ascii_prefix_datum_from_bytes);
                            }
                        }
                        _ => {}
                    }
                    if decode.is_none() {
                        return Ok(vec![new_full_range()]);
                    }
                }
                self.split_common_handle_ranges(store, split_cnt, false, false, decode)
            }
            _ => Ok(vec![new_full_range()]),
        }
    }

    /// Go `(*PhysicalTable).splitIntRanges`.
    fn split_int_ranges(&self, store: &dyn RegionCache, split_cnt: i64) -> Result<Vec<ScanRange>> {
        let record_prefix = table_key::gen_table_record_prefix(self.id);
        let (start_key, end_key) = table_key::get_table_handle_key_range(self.id);
        let key_ranges = self.split_raw_key_ranges(store, &start_key, &end_key, split_cnt)?;

        if key_ranges.len() <= 1 {
            return Ok(vec![new_full_range()]);
        }

        let unsigned = tidb_mysql::has_unsigned_flag(self.key_column_types[0].flags() as usize);
        let mut scan_ranges = Vec::with_capacity(key_ranges.len() + 1);
        let mut cur_scan_start = null_datum();
        for (i, key_range) in key_ranges.iter().enumerate() {
            if i != 0 && matches!(cur_scan_start, Datum::Null) {
                break;
            }

            let mut cur_scan_end = null_datum();
            if i < key_ranges.len() - 1 {
                if let Some(val) = get_next_int_handle(&key_range.end_key, &record_prefix) {
                    cur_scan_end = Datum::new_int(val);
                }
            }

            if let (Datum::Int(start), Datum::Int(end)) = (&cur_scan_start, &cur_scan_end) {
                if start >= end {
                    continue;
                }
            }

            if !unsigned {
                // primary key is signed or range
                scan_ranges.push(new_datum_range(
                    cur_scan_start.clone(),
                    cur_scan_end.clone(),
                ));
            } else if matches!(&cur_scan_start, Datum::Int(v) if *v >= 0) {
                // primary key is unsigned and range is in the right half side
                scan_ranges.push(new_datum_range(
                    unsigned_edge(&cur_scan_start),
                    unsigned_edge(&cur_scan_end),
                ));
            } else if matches!(&cur_scan_end, Datum::Int(v) if *v <= 0) {
                // primary key is unsigned and range is in the left half side
                scan_ranges.push(new_datum_range(
                    unsigned_edge(&cur_scan_start),
                    unsigned_edge(&cur_scan_end),
                ));
            } else {
                // primary key is unsigned and the start > math.MaxInt64 && end <
                // math.MaxInt64, we must split it to two ranges
                scan_ranges.push(new_datum_range(
                    unsigned_edge(&cur_scan_start),
                    null_datum(),
                ));
                scan_ranges.push(new_datum_range(null_datum(), unsigned_edge(&cur_scan_end)));
            }
            cur_scan_start = cur_scan_end;
        }
        Ok(scan_ranges)
    }

    /// Go `(*PhysicalTable).splitCommonHandleRanges`.
    fn split_common_handle_ranges(
        &self,
        store: &dyn RegionCache,
        split_cnt: i64,
        is_int: bool,
        unsigned: bool,
        decode: Option<fn(&[u8]) -> Datum>,
    ) -> Result<Vec<ScanRange>> {
        let record_prefix = table_key::gen_table_record_prefix(self.id);
        let start_key = record_prefix.clone();
        let end_key = Key::from_bytes(record_prefix.clone())
            .prefix_next()
            .into_bytes();
        let key_ranges = self.split_raw_key_ranges(store, &start_key, &end_key, split_cnt)?;

        if key_ranges.len() <= 1 {
            return Ok(vec![new_full_range()]);
        }

        scan_ranges_from_raw_key_ranges(&key_ranges, |end_key| {
            if is_int {
                return Ok((
                    get_next_int_datum_from_common_handle(end_key, &record_prefix, unsigned),
                    false,
                ));
            }
            let mut d = get_next_bytes_handle_datum(end_key, &record_prefix);
            if let Some(decode) = decode {
                d = decode(d.go_bytes());
            }
            // "" is the smallest value for string/[]byte, skip to add it to
            // ranges.
            let skip = d.go_bytes().is_empty();
            Ok((d, skip))
        })
    }

    /// Go `(*PhysicalTable).splitRawKeyRanges`.
    ///
    /// Go closes with an informational log line naming the table and the region
    /// counts; the logging sink is outside this crate's dependency set, so the
    /// computation comes across and the log line does not.
    fn split_raw_key_ranges(
        &self,
        store: &dyn RegionCache,
        start_key: &[u8],
        end_key: &[u8],
        split_cnt: i64,
    ) -> Result<Vec<KeyRange>> {
        let regions = store.locate_key_range(start_key, end_key)?;

        let regions_cnt = i64::try_from(regions.len()).unwrap_or(i64::MAX);
        let regions_per_range = regions_cnt / split_cnt;
        let mut oversize_cnt = regions_cnt % split_cnt;
        let mut ranges =
            Vec::with_capacity(usize::try_from(regions_cnt.min(split_cnt)).unwrap_or(0));

        let mut remaining = regions.as_slice();
        while !remaining.is_empty() {
            let start_region = &remaining[0];

            let mut end_region_idx = regions_per_range - 1;
            if oversize_cnt > 0 {
                end_region_idx += 1;
            }
            // The counts satisfy `regionsCnt == regionsPerRange*splitCnt +
            // oversizeCnt`, so while regions remain either `regionsPerRange > 0`
            // or `oversizeCnt > 0` and the index is in range, exactly as Go's
            // unguarded indexing assumes.
            let Ok(end_region_idx) = usize::try_from(end_region_idx) else {
                break;
            };
            let Some(end_region) = remaining.get(end_region_idx) else {
                break;
            };

            let mut range_start_key = start_region.start_key.clone();
            if range_start_key.as_slice() < start_key {
                range_start_key = start_key.to_vec();
            }

            let mut range_end_key = end_region.end_key.clone();
            if range_end_key.as_slice() > end_key {
                range_end_key = end_key.to_vec();
            }

            ranges.push(KeyRange {
                start_key: range_start_key,
                end_key: range_end_key,
            });
            oversize_cnt -= 1;
            remaining = &remaining[end_region_idx + 1..];
        }
        Ok(ranges)
    }
}

/// Go `TTLIndexScanPlan` (c5c97d97a64): the SQL result and pagination order
/// of a TTL index scan.
#[derive(Debug, Clone)]
pub struct TtlIndexScanPlan {
    /// Go `Index`.
    pub index: GoShared<IndexInfo>,
    /// Go `ScanColumns`.
    pub scan_columns: Vec<ColumnInfo>,
    /// Go `ScanColumnTypes`.
    pub scan_column_types: Vec<FieldType>,
    /// Go `OrderColumns`.
    pub order_columns: Vec<ColumnInfo>,
    /// Go `KeyColumnOffsets`.
    pub key_column_offsets: Vec<usize>,
}

impl TtlIndexScanPlan {
    /// Go `OrderKey`: the pagination values of a scan result row.
    #[must_use]
    pub fn order_key<'a>(&self, row: &'a [Datum]) -> &'a [Datum] {
        &row[..self.order_columns.len()]
    }

    /// Go `TableKey`: the table key of a scan result row.
    #[must_use]
    pub fn table_key(&self, row: &[Datum]) -> Vec<Datum> {
        self.key_column_offsets
            .iter()
            .map(|&offset| row[offset].clone())
            .collect()
    }

    /// Go `containsFullTableKey`.
    fn contains_full_table_key(&self) -> bool {
        let index_columns = self.index.read().columns.len();
        self.key_column_offsets
            .iter()
            .all(|&offset| offset < index_columns)
    }
}

/// Go `ttlIndexScanPlanLess`.
fn ttl_index_scan_plan_less(lhs: &TtlIndexScanPlan, rhs: &TtlIndexScanPlan) -> bool {
    let priority = |plan: &TtlIndexScanPlan| {
        if plan.index.read().columns.len() == 1 {
            0
        } else if plan.contains_full_table_key() {
            1
        } else {
            2
        }
    };
    let (lhs_priority, rhs_priority) = (priority(lhs), priority(rhs));
    if lhs_priority != rhs_priority {
        return lhs_priority < rhs_priority;
    }
    if lhs.order_columns.len() != rhs.order_columns.len() {
        return lhs.order_columns.len() < rhs.order_columns.len();
    }
    lhs.scan_columns.len() < rhs.scan_columns.len()
}

/// `types.UnspecifiedLength`.
const UNSPECIFIED_LENGTH: i64 = -1;

impl PhysicalTable {
    /// Go `FindTTLIndex`: an index that can scan in its physical index order,
    /// or `None`.
    #[must_use]
    pub fn find_ttl_index(&self) -> Option<GoShared<IndexInfo>> {
        self.time_column.as_ref()?;
        let indices = self.table_info.read().indices.handles();
        let mut best: Option<TtlIndexScanPlan> = None;
        for idx in indices.into_iter().flatten() {
            if let Ok(plan) = self.build_ttl_index_scan_plan(&idx) {
                if best
                    .as_ref()
                    .is_none_or(|best| ttl_index_scan_plan_less(&plan, best))
                {
                    best = Some(plan);
                }
            }
        }
        best.map(|plan| plan.index)
    }

    /// Go `BuildTTLIndexScanPlan`: validates an index and derives its scan
    /// and pagination columns. The generated ORDER BY must be fully
    /// satisfied by the index order, so every page is a strict cursor in the
    /// physical index scan.
    pub fn build_ttl_index_scan_plan(&self, idx: &GoShared<IndexInfo>) -> Result<TtlIndexScanPlan> {
        let Some(time_column) = self.time_column.as_ref() else {
            return Err(error("TTL time column and index are required"));
        };
        let table = self.table_info.read();
        let index = idx.read();
        if index.primary && table.has_clustered_index() {
            // A clustered primary key is the table path itself, not a separate
            // index keyspace; it stays on the PK scan path.
            return Err(error(format!(
                "clustered primary index {} uses the table scan path",
                index.name.original()
            )));
        }
        if index.state != SchemaState::PUBLIC
            || index.invisible
            || index.global
            || index.mv_index
            || index.is_columnar_index()
            || !index.condition_expr_string.is_empty()
            || index.columns.is_empty()
        {
            return Err(error(format!(
                "index {} is not a supported TTL scan index",
                index.name.original()
            )));
        }
        let index_cols = index
            .columns
            .handles()
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        if index_cols[0].read().name.lowercase() != time_column.name.lowercase() {
            return Err(error(format!(
                "TTL column {} is not the first index column",
                time_column.name.original()
            )));
        }

        let table_columns = table.columns.handles();
        let mut index_columns = Vec::with_capacity(index_cols.len());
        for idx_col in &index_cols {
            let idx_col = idx_col.read();
            let column = usize::try_from(idx_col.offset)
                .ok()
                .and_then(|offset| table_columns.get(offset).cloned());
            let (Some(Some(column)), UNSPECIFIED_LENGTH) = (column, idx_col.length) else {
                // Prefix indexes are ordered by the stored prefix, while TTL
                // cursor predicates compare full column values.
                return Err(error(format!(
                    "index column {} cannot be used as a full TTL pagination column",
                    idx_col.name.original()
                )));
            };
            let column = column.read().clone();
            if column.hidden {
                // Hidden columns cannot be referenced by the generated SQL.
                return Err(error(format!(
                    "index column {} is not a visible table column",
                    idx_col.name.original()
                )));
            }
            index_columns.push(column);
        }
        if index.unique {
            for column in &index_columns[1..] {
                if !tidb_mysql::has_not_null_flag(column.field_type.flags() as usize) {
                    // NULLs in the non-TTL columns make the index non-unique for
                    // pagination; the expiry predicate excludes NULL TTL values.
                    return Err(error(format!(
                        "unique index {} has nullable non-TTL column {}",
                        index.name.original(),
                        column.name.original()
                    )));
                }
            }
        }

        let mut key_column_offsets: Vec<Option<usize>> = vec![None; self.key_columns.len()];
        let mut key_columns_in_index = 0;
        for (i, key_column) in self.key_columns.iter().enumerate() {
            if let Some(j) = index_columns
                .iter()
                .position(|column| column.id == key_column.id)
            {
                key_column_offsets[i] = Some(j);
                key_columns_in_index += 1;
            }
        }
        let contains_full_key = key_columns_in_index == self.key_columns.len();
        let contains_partial_key = key_columns_in_index > 0 && !contains_full_key;

        let mut order_columns = index_columns.clone();
        if !index.unique && !contains_full_key {
            if contains_partial_key || !self.can_use_handle_in_ttl_index_order() {
                // A non-unique index orders by its columns plus an implicit
                // table-key suffix, which the cursor can follow only by
                // appending the full table key.
                return Err(error(format!(
                    "index {} cannot seek by its physical table-key suffix",
                    index.name.original()
                )));
            }
            order_columns.extend(self.key_columns.iter().cloned());
        }
        for column in &order_columns {
            match column.field_type.code().mysql_type() {
                tidb_mysql::TypeSet => {
                    return Err(error(format!(
                        "index {} requires unsupported SET pagination column {}",
                        index.name.original(),
                        column.name.original()
                    )));
                }
                tidb_mysql::TypeFloat | tidb_mysql::TypeDouble => {
                    return Err(error(format!(
                        "index {} requires unsupported floating-point pagination column {}",
                        index.name.original(),
                        column.name.original()
                    )));
                }
                _ => {}
            }
        }

        // Keep both the declared index key and the pagination key as prefixes
        // of every result row; append only the missing table-key columns.
        let mut scan_columns = index_columns;
        let key_column_offsets = key_column_offsets
            .into_iter()
            .enumerate()
            .map(|(i, offset)| {
                offset.unwrap_or_else(|| {
                    scan_columns.push(self.key_columns[i].clone());
                    scan_columns.len() - 1
                })
            })
            .collect();
        let scan_column_types = scan_columns
            .iter()
            .map(|column| column.field_type.clone())
            .collect();
        Ok(TtlIndexScanPlan {
            index: idx.clone(),
            scan_columns,
            scan_column_types,
            order_columns,
            key_column_offsets,
        })
    }

    /// Go `canUseHandleInTTLIndexOrder`.
    fn can_use_handle_in_ttl_index_order(&self) -> bool {
        let table = self.table_info.read();
        if table.pk_is_handle {
            // Unsigned integer primary keys order differently in SQL than the
            // signed hidden handle suffix.
            return self.key_columns.len() == 1
                && !tidb_mysql::has_unsigned_flag(self.key_columns[0].field_type.flags() as usize);
        }
        if !table.is_common_handle {
            // The hidden _tidb_rowid suffix is an internal signed integer.
            return true;
        }
        drop(table);
        if self.common_handle_has_prefix_column() {
            return false;
        }
        if self.table_info.read().common_handle_version != 0
            || !tidb_datatype::new_collation_enabled()
        {
            return true;
        }
        // v0 common handles with new collations store non-binary string
        // handles as sort keys, whose order SQL cannot match.
        !self.key_columns.iter().any(|column| {
            column.field_type.eval_type() == tidb_datatype::EvalType::String
                && !tidb_mysql::has_binary_flag(column.field_type.flags() as usize)
        })
    }

    /// Go `commonHandleHasPrefixColumn`.
    fn common_handle_has_prefix_column(&self) -> bool {
        let table = self.table_info.read();
        if !table.is_common_handle {
            return false;
        }
        let Some(primary) = find_primary_index(&table) else {
            return true;
        };
        let columns = table.columns.handles();
        let primary = primary.read();
        for idx_col in primary.columns.handles().into_iter().flatten() {
            let idx_col = idx_col.read();
            if idx_col.length == UNSPECIFIED_LENGTH {
                continue;
            }
            let Some(Some(column)) = usize::try_from(idx_col.offset)
                .ok()
                .and_then(|offset| columns.get(offset).cloned())
            else {
                return true;
            };
            let flen = column.read().field_type.flen();
            if flen == UNSPECIFIED_LENGTH || idx_col.length < flen {
                return true;
            }
        }
        false
    }

    /// Go `SplitIndexScanRanges`: index-scan ranges split by the selected
    /// index's region distribution, each a `[start, end)` interval over the
    /// TTL column. Go type-asserts the store to a `tikv.Storage`; `None` is
    /// that failed assertion.
    pub fn split_index_scan_ranges<Tz: chrono::TimeZone + 'static>(
        &self,
        store: Option<&dyn RegionCache>,
        idx: &IndexInfo,
        expire_time: DateTime<Utc>,
        loc: &Tz,
        split_cnt: i64,
    ) -> Result<Vec<ScanRange>> {
        let Some(time_column) = self.time_column.as_ref() else {
            return Ok(vec![new_full_range()]);
        };
        if split_cnt <= 1 {
            return Ok(vec![new_full_range()]);
        }
        let Some(store) = store else {
            return Ok(vec![new_full_range()]);
        };

        let encode = |datum: Datum| -> Result<Vec<u8>> {
            tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled())
                .encode_key_in_timezone(loc, &[datum])
                .map_err(|err| error(err.to_string()))
        };
        let index_prefix = table_key::encode_index_seek_key(self.id, idx.id, &[]);
        let start_key =
            table_key::encode_index_seek_key(self.id, idx.id, &encode(Datum::MinNotNull)?);
        let ft = &time_column.field_type;
        let expire = expire_time.with_timezone(loc).naive_local();
        let expire_datum = time_datum(expire, ft.code(), ft.decimal())?;
        let end_key = table_key::encode_index_seek_key(self.id, idx.id, &encode(expire_datum)?);
        if end_key <= start_key {
            return Ok(vec![new_full_range()]);
        }
        let key_ranges = self.split_raw_key_ranges(store, &start_key, &end_key, split_cnt)?;
        if key_ranges.len() <= 1 {
            return Ok(vec![new_full_range()]);
        }
        let scan_ranges = scan_ranges_from_raw_key_ranges(&key_ranges, |end_key| {
            time_datum_at_or_before_index_boundary(end_key, &index_prefix, ft, loc)
        })?;
        if scan_ranges.is_empty() {
            return Ok(vec![new_full_range()]);
        }
        Ok(scan_ranges)
    }
}

/// `types.NewTime(types.FromGoTime(t), tp, fsp)` as a datum.
fn time_datum(
    value: chrono::NaiveDateTime,
    code: tidb_datatype::FieldTypeCode,
    fsp: i64,
) -> Result<Datum> {
    use chrono::{Datelike, Timelike};
    let kind = match code {
        tidb_datatype::FieldTypeCode::Date => tidb_datatype::TimeType::Date,
        tidb_datatype::FieldTypeCode::Timestamp => tidb_datatype::TimeType::Timestamp,
        _ => tidb_datatype::TimeType::DateTime,
    };
    let core = tidb_datatype::CoreTime::from_date(
        u16::try_from(value.year()).map_err(|err| error(err.to_string()))?,
        value.month() as u8,
        value.day() as u8,
        value.hour() as u8,
        value.minute() as u8,
        value.second() as u8,
        value.nanosecond() / 1000,
    );
    let time = tidb_datatype::Time::new(core, kind, fsp).map_err(|err| error(err.to_string()))?;
    Ok(Datum::Time(time))
}

/// Go `timeDatumAtOrBeforeIndexBoundary`: maps an arbitrary Region boundary
/// to the greatest temporal value at the column's FSP whose complete
/// encoding is no greater than the boundary. `skip` is true when no
/// non-zero valid value exists at or before it (a zero temporal value is not
/// a safe SQL bound), so the range merges into the following one.
fn time_datum_at_or_before_index_boundary<Tz: chrono::TimeZone + 'static>(
    boundary: &[u8],
    index_prefix: &[u8],
    ft: &FieldType,
    loc: &Tz,
) -> Result<(Datum, bool)> {
    use tidb_datatype::FieldTypeCode;
    let code = ft.code();
    let mut fsp = ft.decimal();
    if fsp == UNSPECIFIED_LENGTH {
        fsp = 0;
    }
    if !(0..=6).contains(&fsp) {
        return Err(error(format!("invalid temporal FSP: {fsp}")));
    }
    if !matches!(
        code,
        FieldTypeCode::Date | FieldTypeCode::Datetime | FieldTypeCode::Timestamp
    ) {
        return Err(error(format!(
            "unsupported temporal type: {}",
            code.mysql_type()
        )));
    }
    let utc = |y, mo, d, h, mi, s, micros: i64| {
        Utc.with_ymd_and_hms(y, mo, d, h, mi, s)
            .single()
            .expect("a valid calendar instant")
            .timestamp_micros()
            + micros
    };
    let mut step_micros: i64 = 1;
    for _ in fsp..6 {
        step_micros *= 10;
    }
    let mut min_micros = Utc
        .with_ymd_and_hms(0, 1, 1, 0, 0, 0)
        .single()
        .expect("year zero")
        .timestamp_micros();
    let mut max_micros = utc(9999, 12, 31, 23, 59, 59, 1_000_000 - step_micros);
    if code == FieldTypeCode::Date {
        step_micros = 24 * 3600 * 1_000_000;
        max_micros = utc(9999, 12, 31, 0, 0, 0, 0);
    } else if code == FieldTypeCode::Timestamp {
        min_micros = utc(1970, 1, 1, 0, 0, 1, 0);
        max_micros = utc(2038, 1, 19, 3, 14, 7, 1_000_000 - step_micros);
    }
    let make_datum = |micros: i64| -> Result<Datum> {
        let value = DateTime::from_timestamp_micros(micros)
            .expect("an in-range instant")
            .naive_utc();
        time_datum(value, code, fsp)
    };
    let encode_datum = |datum: Datum| -> Result<Vec<u8>> {
        // Candidates are built in UTC; TIMESTAMPs are encoded in UTC too, so
        // the search follows the physical index order independently of DST.
        let encoder = tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled());
        let encoded = if code == FieldTypeCode::Timestamp {
            encoder.encode_key_in_timezone(&Utc, &[datum])
        } else {
            encoder.encode_key_in_timezone(loc, &[datum])
        }
        .map_err(|err| error(err.to_string()))?;
        let mut key = index_prefix.to_vec();
        key.extend_from_slice(&encoded);
        Ok(key)
    };

    let kind = match code {
        FieldTypeCode::Date => tidb_datatype::TimeType::Date,
        FieldTypeCode::Timestamp => tidb_datatype::TimeType::Timestamp,
        _ => tidb_datatype::TimeType::DateTime,
    };
    let zero = tidb_datatype::Time::new(tidb_datatype::CoreTime::default(), kind, fsp)
        .map_err(|err| error(err.to_string()))?;
    if boundary <= encode_datum(Datum::Time(zero))?.as_slice() {
        return Ok((null_datum(), true));
    }

    // Binary-search every valid value at the column's FSP.
    let (mut low, mut high) = (0_i64, (max_micros - min_micros) / step_micros);
    let mut best = -1_i64;
    while low <= high {
        let mid = low + (high - low) / 2;
        let key = encode_datum(make_datum(min_micros + mid * step_micros)?)?;
        if key.as_slice() <= boundary {
            best = mid;
            low = mid + 1;
        } else {
            high = mid - 1;
        }
    }
    if best < 0 {
        return Ok((null_datum(), true));
    }
    let mut result = make_datum(min_micros + best * step_micros)?;
    if code == FieldTypeCode::Timestamp {
        if let Datum::Time(time) = &mut result {
            time.convert_time_zone(&Utc, loc)
                .map_err(|err| error(err.to_string()))?;
        }
    }
    Ok((result, false))
}

/// Go `scanRangesFromRawKeyRanges`: `[start, end)` scan ranges over the
/// decoded region boundaries; a boundary `decode_end` marks as skipped merges
/// into the next range, and non-incremental boundaries are dropped.
fn scan_ranges_from_raw_key_ranges(
    key_ranges: &[KeyRange],
    mut decode_end: impl FnMut(&[u8]) -> Result<(Datum, bool)>,
) -> Result<Vec<ScanRange>> {
    let mut scan_ranges = Vec::with_capacity(key_ranges.len());
    let mut cur_scan_start = null_datum();
    for (i, key_range) in key_ranges.iter().enumerate() {
        let mut cur_scan_end = null_datum();
        if i != key_ranges.len() - 1 {
            let (end, skip) = decode_end(&key_range.end_key)?;
            if skip {
                continue;
            }
            cur_scan_end = end;
        }

        if !matches!(cur_scan_start, Datum::Null) && !matches!(cur_scan_end, Datum::Null) {
            // Region boundaries can map to approximate datum boundaries. Skip
            // non-incremental ranges rather than producing empty scan tasks.
            let cmp = cur_scan_start
                .compare(&cur_scan_end, Collation::Binary)
                .map_err(|err| error(err.to_string()))?;
            if cmp != Ordering::Less {
                continue;
            }
        }

        scan_ranges.push(new_datum_range(
            cur_scan_start.clone(),
            cur_scan_end.clone(),
        ));
        if matches!(cur_scan_end, Datum::Null) {
            break;
        }
        cur_scan_start = cur_scan_end;
    }
    Ok(scan_ranges)
}

// -------------------------------------------------------------------------
// Key decoding
// -------------------------------------------------------------------------

/// Go `GetNextIntHandle`, used for int handle tables.
///
/// It returns the min handle whose encoded key is or after argument `key`. If
/// it cannot find a valid value, `None` is returned — Go returns a `nil`
/// `kv.Handle` there, and a `kv.IntHandle` otherwise.
pub fn get_next_int_handle(key: &[u8], record_prefix: &[u8]) -> Option<i64> {
    if key > record_prefix && !key.starts_with(record_prefix) {
        return None;
    }

    if key <= record_prefix {
        return Some(i64::MIN);
    }

    let suffix = &key[record_prefix.len()..];
    let mut encoded_val = [0u8; 8];
    let copy_len = suffix.len().min(8);
    encoded_val[..copy_len].copy_from_slice(&suffix[..copy_len]);

    let find_next = suffix.len() > 8;

    let u = decode_cmp_uint_to_int(u64::from_be_bytes(encoded_val));
    if !find_next {
        return Some(u);
    }

    if u == i64::MAX {
        return None;
    }

    Some(u + 1)
}

/// Go `GetNextIntDatumFromCommonHandle`, used for common handle tables with an
/// int value.
///
/// It returns the min handle whose encoded key is or after argument `key`. If
/// it cannot find a valid value, a null datum is returned.
pub fn get_next_int_datum_from_common_handle(
    key: &[u8],
    record_prefix: &[u8],
    unsigned: bool,
) -> Datum {
    if key > record_prefix && !key.starts_with(record_prefix) {
        return Datum::Null;
    }

    let type_byte = if unsigned { UINT_FLAG } else { INT_FLAG };

    let min_datum = if unsigned {
        Datum::new_uint(0)
    } else {
        Datum::new_int(i64::MIN)
    };

    if key <= record_prefix {
        return min_datum;
    }

    let mut encoded_val = key[record_prefix.len()..].to_vec();
    if encoded_val[0] < type_byte {
        return min_datum;
    }

    if encoded_val[0] > type_byte {
        return Datum::Null;
    }

    let original_len = encoded_val.len();
    if original_len < 9 {
        encoded_val.resize(9, 0);
    }

    let Ok((_, mut v)) = decode_one(&encoded_val) else {
        // should never happen; Go logs the annotated error and returns null.
        return null_datum();
    };

    if encoded_val.len() > 9 {
        match &v {
            Datum::UInt(value) if unsigned && *value == u64::MAX => return Datum::Null,
            Datum::Int(value) if !unsigned && *value == i64::MAX => return Datum::Null,
            _ => {}
        }

        v = match v {
            Datum::UInt(value) => Datum::new_uint(value + 1),
            Datum::Int(value) => Datum::new_int(value + 1),
            other => other,
        };
    }

    v
}

/// Go `GetNextBytesHandleDatum`, used for a table with one binary or string
/// column common handle.
///
/// It returns the min value whose encoded key is or after argument `key`. If it
/// cannot find a valid value, a null datum is returned.
pub fn get_next_bytes_handle_datum(key: &[u8], record_prefix: &[u8]) -> Datum {
    if key > record_prefix && !key.starts_with(record_prefix) {
        return Datum::Null;
    }

    if key <= record_prefix {
        return Datum::new_bytes_datum(Vec::new());
    }

    let encoded_val = &key[record_prefix.len()..];
    if encoded_val[0] < BYTES_FLAG {
        return Datum::new_bytes_datum(Vec::new());
    }

    if encoded_val[0] > BYTES_FLAG {
        return Datum::Null;
    }

    if let Ok((remain, mut v)) = decode_one(encoded_val) {
        if !remain.is_empty() {
            v = Datum::new_bytes_datum(Key::from_bytes(v.go_bytes().to_vec()).next().into_bytes());
        }
        return v;
    }

    let encoded_val = &encoded_val[1..];
    let mut broken_group_end_idx = encoded_val.len() as isize - 1;
    let mut broken_group_empty_bytes = encoded_val.len() % 9;
    let mut i = 7;
    while i + 1 < encoded_val.len() {
        let empty_bytes = 255 - usize::from(encoded_val[i + 1]);
        if empty_bytes != 0 || i + 1 == encoded_val.len() - 1 {
            broken_group_end_idx = i as isize;
            broken_group_empty_bytes = empty_bytes;
            break;
        }
        i += 9;
    }

    for _ in 0..broken_group_empty_bytes {
        if broken_group_end_idx < 0 || encoded_val[broken_group_end_idx as usize] > 0 {
            break;
        }
        broken_group_end_idx -= 1;
    }

    if broken_group_end_idx < 0 {
        // Go's `d.SetBytes(nil)`, a non-null bytes datum with no content.
        return Datum::new_bytes_datum(Vec::new());
    }

    let val: Vec<u8> = encoded_val[..=broken_group_end_idx as usize]
        .iter()
        .enumerate()
        .filter_map(|(i, byte)| (i % 9 != 8).then_some(*byte))
        .collect();
    Datum::new_bytes_datum(val)
}

/// Go `GetASCIIPrefixDatumFromBytes`: converts bytes to a string datum holding
/// only the ASCII prefix.
///
/// The ASCII prefix string only contains visible characters and `\t`, `\n`,
/// `\r`:
/// `"abc" -> "abc"`, `"\0abc" -> ""`, `"ab\x01c" -> "ab"`, `"ab\xffc" -> "ab"`,
/// `"ab\rc\xff" -> "ab\rc"`.
pub fn get_ascii_prefix_datum_from_bytes(bs: &[u8]) -> Datum {
    let mut bs = bs;
    for (i, c) in bs.iter().enumerate() {
        if (0x20..=0x7E).contains(c) {
            // visible characters from ` ` to `~`
            continue;
        }

        if *c == b'\t' || *c == b'\n' || *c == b'\r' {
            continue;
        }

        bs = &bs[..i];
        break;
    }
    Datum::new_string_datum(bs.to_vec())
}

// -------------------------------------------------------------------------
// Expiry evaluation
// -------------------------------------------------------------------------

/// Go `ast.TimeUnitType`, the closed set of `INTERVAL` units.
///
/// `// boundary:` `pkg/parser/ast.TimeUnitType` itself. `tidb-ast` does not
/// carry that enum yet, and `TTLInfo.IntervalTimeUnit` is the raw `int` Go
/// stores, so the discriminants below are pinned to Go's `iota` order and
/// [`TimeUnitType::as_str`] reproduces Go's `String()` exactly — those two
/// properties are the whole of what `EvalExpireTime` reads. When the enum
/// lands in `tidb-ast`, this becomes a re-export.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i64)]
pub enum TimeUnitType {
    /// Go `TimeUnitInvalid`.
    Invalid = 0,
    /// Go `TimeUnitMicrosecond`.
    Microsecond = 1,
    /// Go `TimeUnitSecond`.
    Second = 2,
    /// Go `TimeUnitMinute`.
    Minute = 3,
    /// Go `TimeUnitHour`.
    Hour = 4,
    /// Go `TimeUnitDay`.
    Day = 5,
    /// Go `TimeUnitWeek`.
    Week = 6,
    /// Go `TimeUnitMonth`.
    Month = 7,
    /// Go `TimeUnitQuarter`.
    Quarter = 8,
    /// Go `TimeUnitYear`.
    Year = 9,
    /// Go `TimeUnitSecondMicrosecond`.
    SecondMicrosecond = 10,
    /// Go `TimeUnitMinuteMicrosecond`.
    MinuteMicrosecond = 11,
    /// Go `TimeUnitMinuteSecond`.
    MinuteSecond = 12,
    /// Go `TimeUnitHourMicrosecond`.
    HourMicrosecond = 13,
    /// Go `TimeUnitHourSecond`.
    HourSecond = 14,
    /// Go `TimeUnitHourMinute`.
    HourMinute = 15,
    /// Go `TimeUnitDayMicrosecond`.
    DayMicrosecond = 16,
    /// Go `TimeUnitDaySecond`.
    DaySecond = 17,
    /// Go `TimeUnitDayMinute`.
    DayMinute = 18,
    /// Go `TimeUnitDayHour`.
    DayHour = 19,
    /// Go `TimeUnitYearMonth`.
    YearMonth = 20,
}

impl TimeUnitType {
    /// Go's `ast.TimeUnitType(t.TTLInfo.IntervalTimeUnit)` conversion. An
    /// out-of-range value becomes `TimeUnitInvalid`, which is what Go's
    /// numeric conversion of an unknown `int` behaves as everywhere the unit
    /// is only rendered.
    #[must_use]
    pub const fn from_i64(value: i64) -> Self {
        match value {
            1 => Self::Microsecond,
            2 => Self::Second,
            3 => Self::Minute,
            4 => Self::Hour,
            5 => Self::Day,
            6 => Self::Week,
            7 => Self::Month,
            8 => Self::Quarter,
            9 => Self::Year,
            10 => Self::SecondMicrosecond,
            11 => Self::MinuteMicrosecond,
            12 => Self::MinuteSecond,
            13 => Self::HourMicrosecond,
            14 => Self::HourSecond,
            15 => Self::HourMinute,
            16 => Self::DayMicrosecond,
            17 => Self::DaySecond,
            18 => Self::DayMinute,
            19 => Self::DayHour,
            20 => Self::YearMonth,
            _ => Self::Invalid,
        }
    }

    /// Go `(TimeUnitType).String()`.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Invalid => "",
            Self::Microsecond => "MICROSECOND",
            Self::Second => "SECOND",
            Self::Minute => "MINUTE",
            Self::Hour => "HOUR",
            Self::Day => "DAY",
            Self::Week => "WEEK",
            Self::Month => "MONTH",
            Self::Quarter => "QUARTER",
            Self::Year => "YEAR",
            Self::SecondMicrosecond => "SECOND_MICROSECOND",
            Self::MinuteMicrosecond => "MINUTE_MICROSECOND",
            Self::MinuteSecond => "MINUTE_SECOND",
            Self::HourMicrosecond => "HOUR_MICROSECOND",
            Self::HourSecond => "HOUR_SECOND",
            Self::HourMinute => "HOUR_MINUTE",
            Self::DayMicrosecond => "DAY_MICROSECOND",
            Self::DaySecond => "DAY_SECOND",
            Self::DayMinute => "DAY_MINUTE",
            Self::DayHour => "DAY_HOUR",
            Self::YearMonth => "YEAR_MONTH",
        }
    }
}

impl std::fmt::Display for TimeUnitType {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Go `mockExpireTimeKey`: the unexported `context.Context` key the test-only
/// expiry override is stored under.
///
/// Go `mockExpireTimeKey`: the context key a test's mock expire time is
/// kept under.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MockExpireTimeKey;

/// Go `SetMockExpireTime`: can only be used in test.
#[must_use]
pub fn set_mock_expire_time<Tz: chrono::TimeZone + 'static>(
    ctx: &tidb_gocontext::Context,
    tm: DateTime<Tz>,
) -> tidb_gocontext::Context
where
    DateTime<Tz>: Send + Sync,
{
    tidb_gocontext::Context::with_value::<MockExpireTimeKey, _>(ctx, tm)
}

/// Go's `time.Time.Truncate(time.Second)`.
///
/// Go truncates toward the zero time, which is a whole number of seconds
/// before every instant reachable here, so this is "drop the sub-second part,
/// rounding down" — not "round toward zero", which would differ before 1970.
fn truncate_to_second<Tz: chrono::TimeZone>(value: DateTime<Tz>) -> DateTime<Tz> {
    let nanos = i64::from(value.timestamp_subsec_nanos());
    value - Duration::nanoseconds(nanos)
}

/// Go `EvalExpireTime`: the expired time.
///
/// Go builds `FROM_UNIXTIME(0) + INTERVAL <start micros> MICROSECOND -
/// INTERVAL <interval> <unit>` with `expression.ParseSimpleExpr` on an
/// `exprstatic.NewExprContext()`, reads the result back with `EvalTime`, and
/// shifts `now` by the difference. Both halves of the evaluator are
/// transcreated: [`tidb_expr::simple_expr::parse_simple_expr`] and
/// [`tidb_exprstatic`].
///
/// # The zone parameter is Go's `*time.Location`
///
/// Go's `time.Time` carries its location, and `now.Add(d)` re-derives the
/// offset at the NEW instant — which is the entire point of the "avoid time
/// shift caused by DST" comment this function is built around. `chrono`
/// reconstructs a `DateTime`'s zone from its `Offset`, so that property holds
/// only for a `Tz` whose `Offset` carries the zone back: `chrono_tz::Tz` (Go's
/// `time.LoadLocation`), [`chrono::FixedOffset`] (Go's `time.FixedZone`),
/// `Utc` and `Local` all do.
///
/// `// boundary:` [`tidb_datatype::SessionTimeZone`] does NOT — its
/// `Offset::from_offset` rebuilds a `Fixed` zone, so a `Named` arm silently
/// freezes its offset across the arithmetic below and answers `01:31` where Go
/// answers `00:31` for `2024-03-10 03:01:00 America/Los_Angeles` less ninety
/// minutes. [`PhysicalTable::eval_expire_time`] therefore splits the session's
/// [`tidb_timeutil::TimeZone`] into a concrete `Tz` before calling here
/// rather than passing that union through.
///
/// `// boundary:` Go passes the one `exprstatic.ExprContext` as both the build
/// and the eval context. In Rust the two roles are separate traits
/// (`tidb_expr::column_resolver::ColumnResolver` and `tidb_expr::Columns`) that
/// `exprstatic::ExprContext` does not implement, so the context is still built
/// here — it is what pins the evaluation zone, and Go asserts exactly that
/// (`intest.Assert(exprCtx.GetEvalCtx().Location() == time.UTC)`) — and its
/// location is threaded into the zone-carrying resolver/eval pair.
pub fn eval_expire_time<Tz: chrono::TimeZone>(
    now: &DateTime<Tz>,
    interval: &str,
    unit: TimeUnitType,
) -> Result<DateTime<Tz>> {
    // Firstly, we should use the UTC time zone to compute the expired time to
    // avoid time shift caused by DST. The start time should be a time with the
    // same datetime string as `now` but it is in the UTC timezone.
    let start = Utc
        .from_local_datetime(&now.naive_local())
        .single()
        .ok_or_else(|| error("the current time has no UTC representation"))?;

    let expr_ctx = ExprContext::new([]);
    // we need to set the location to UTC to make sure the time is in the same
    // timezone as the start time.
    let location = to_session_time_zone(expr_ctx.get_eval_ctx().location());
    debug_assert!(location.is_utc(), "exprstatic's default location is UTC");

    let sql = format!(
        "FROM_UNIXTIME(0) + INTERVAL {} MICROSECOND - INTERVAL {interval} {unit}",
        start.timestamp_micros()
    );

    let expr = parse_simple_expr(
        &ZonedNoResolver::new(location.clone()),
        &sql,
        &BuildOptions::new(),
    )
    .map_err(|err| error(err.to_string()))?;

    // Go `expr.EvalTime(exprCtx.GetEvalCtx(), chunk.Row{})`.
    let value = eval_expression_once(&expr, &ZonedNoColumns(location))
        .map_err(|err| error(format!("{err:?}")))?;
    let Datum::Time(time) = value else {
        return Err(error(format!(
            "the TTL interval expression did not evaluate to a time: {value:?}"
        )));
    };

    // Go `tm.GoTime(time.UTC)`.
    let end = time
        .core_time()
        .to_datetime(&Utc)
        .map_err(|err| error(err.to_string()))?;

    // Then we should add the duration between the time get from the previous
    // SQL and the start time to the now time. Truncate to second to make sure
    // the precision is always the same with the one stored in a table to avoid
    // some comparing problems in testing.
    Ok(truncate_to_second(now.clone() + (end - start)))
}

/// `tidb_timeutil::TimeZone` -> `tidb_datatype::SessionTimeZone`: Go's
/// one `*time.Location` split across two Rust types, joined arm for arm.
fn to_session_time_zone(zone: &tidb_timeutil::TimeZone) -> SessionTimeZone {
    match zone {
        tidb_timeutil::TimeZone::Local => SessionTimeZone::Local,
        tidb_timeutil::TimeZone::Named(zone) => SessionTimeZone::Named(*zone),
        tidb_timeutil::TimeZone::Fixed { name, offset_secs } => SessionTimeZone::Fixed {
            name: name.clone(),
            offset_secs: *offset_secs,
        },
    }
}

impl PhysicalTable {
    /// Go `(*PhysicalTable).EvalExpireTime`: the expired time for the current
    /// time.
    ///
    /// It uses the global timezone in session to evaluate the context and the
    /// returned time is in the same timezone as the `now` argument.
    pub fn eval_expire_time<Tz, S>(
        &self,
        ctx: &tidb_gocontext::Context,
        se: &S,
        now: &DateTime<Tz>,
    ) -> Result<DateTime<Tz>>
    where
        Tz: chrono::TimeZone + 'static,
        DateTime<Tz>: Send + Sync,
        S: crate::session::Session + ?Sized,
    {
        // Go guards this on `intest.InTest`; the value only exists when a test
        // put it there, so the guard and the lookup collapse into one.
        if let Some(tm) = ctx.value::<MockExpireTimeKey, DateTime<Tz>>() {
            return Ok(tm.clone());
        }

        // Use the global time zone to compute expire time. Different timezones
        // may have different results even with the same "now" time and TTL
        // expression. Consider a TTL setting with the expiration
        // `INTERVAL 1 MONTH`. If the current timezone is `Asia/Shanghai` and
        // now is `2021-03-01 00:00:00 +0800` the expired time should be
        // `2021-02-01 00:00:00 +0800`, corresponding to UTC time
        // `2021-01-31 16:00:00 UTC`. But if we use the `UTC` time zone, the
        // current time is `2021-02-28 16:00:00 UTC`, and the expired time
        // should be `2021-01-28 16:00:00 UTC` that is not the same as the
        // previous one.
        let global_tz = se
            .global_time_zone(ctx)
            .map_err(|err| error(err.to_string()))?;

        let (interval, unit) = {
            let info = self.table_info.read();
            let ttl_info = info
                .ttl_info
                .as_ref()
                .ok_or_else(|| error("the table has no TTL info"))?;
            let ttl_info = ttl_info.read();
            (
                ttl_info.interval_expr_str.clone(),
                TimeUnitType::from_i64(ttl_info.interval_time_unit),
            )
        };

        // Go's `now.In(globalTz)` on a single `*time.Location`. The union is
        // split into a concrete zone type here so daylight saving survives the
        // arithmetic -- see [`eval_expire_time`]'s zone boundary.
        let instant = now.naive_utc().and_utc();
        let expire = match &global_tz {
            tidb_timeutil::TimeZone::Named(zone) => {
                eval_expire_time(&instant.with_timezone(zone), &interval, unit)?.naive_utc()
            }
            tidb_timeutil::TimeZone::Local => {
                eval_expire_time(&instant.with_timezone(&Local), &interval, unit)?.naive_utc()
            }
            tidb_timeutil::TimeZone::Fixed { offset_secs, .. } => {
                let offset = FixedOffset::east_opt(*offset_secs)
                    .ok_or_else(|| error("the global time zone offset is out of range"))?;
                eval_expire_time(&instant.with_timezone(&offset), &interval, unit)?.naive_utc()
            }
        };

        // Go `expire.In(now.Location())`.
        Ok(expire.and_utc().with_timezone(&now.timezone()))
    }
}
