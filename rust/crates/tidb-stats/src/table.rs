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

//! Aggregate `HistColl` and `Table` ownership from `pkg/statistics/table.go`.

use hashbrown::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tidb_goruntime::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::{
    CacheItemMemoryUsage, CmsSketch, ColAndIdxExistenceMap, Column, ColumnMemUsage, FmSketch, Histogram, Index,
    IndexMemUsage, StatsLoadedStatus, TopN,
};

pub const PSEUDO_VERSION: u64 = 0;
pub const PSEUDO_ROW_COUNT: i64 = 10_000;

/// Atomic floating-point value used for Go's process-wide statistics policy.
pub struct AtomicF64(AtomicU64);

impl AtomicF64 {
    /// Creates an atomic value.
    pub const fn new(value: f64) -> Self {
        Self(AtomicU64::new(value.to_bits()))
    }

    /// Loads the current value.
    pub fn load(&self) -> f64 {
        f64::from_bits(self.0.load(Ordering::Relaxed))
    }

    /// Stores a new value.
    pub fn store(&self, value: f64) {
        self.0.store(value.to_bits(), Ordering::Relaxed);
    }
}

/// Go `statistics.RatioOfPseudoEstimate`: modifications above this fraction
/// of the analyzed row count make statistics outdated.
pub static RATIO_OF_PSEUDO_ESTIMATE: AtomicF64 = AtomicF64::new(0.7);

/// A published column's statistics, immutable and shared like Go's
/// `*statistics.Column`: readers dereference it without a lock, and a writer
/// replaces the map entry with a changed copy ([`HistColl::update_column`]),
/// as Go copies a table's item before changing it.
pub type SharedColumn = Arc<Column>;
/// A published index's statistics; see [`SharedColumn`].
pub type SharedIndex = Arc<Index>;

/// `slot`'s value for a change: in place when no one else holds it, else a
/// Go `Copy()` of it first, so other holders keep what they read.
fn column_for_update(slot: &mut SharedColumn) -> &mut Column {
    if Arc::get_mut(slot).is_none() {
        *slot = Arc::new(slot.copy());
    }
    Arc::get_mut(slot).expect("a fresh copy has one holder")
}

/// [`column_for_update`] for an index.
fn index_for_update(slot: &mut SharedIndex) -> &mut Index {
    if Arc::get_mut(slot).is_none() {
        *slot = Arc::new(slot.copy());
    }
    Arc::get_mut(slot).expect("a fresh copy has one holder")
}

/// Per-table component memory accounting from `table.go`.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct TableMemoryUsage {
    pub columns_mem_usage: HashMap<i64, ColumnMemUsage>,
    pub indices_mem_usage: HashMap<i64, IndexMemUsage>,
    pub table_id: i64,
    pub total_mem_usage: i64,
}

impl TableMemoryUsage {
    pub fn total_index_tracking_mem_usage(&self) -> i64 {
        self.indices_mem_usage.values().fold(0_i64, |sum, usage| {
            sum.wrapping_add(usage.tracking_mem_usage())
        })
    }

    pub fn total_column_tracking_mem_usage(&self) -> i64 {
        self.columns_mem_usage.values().fold(0_i64, |sum, usage| {
            sum.wrapping_add(usage.tracking_mem_usage())
        })
    }

    pub fn total_tracking_mem_usage(&self) -> i64 {
        self.total_index_tracking_mem_usage()
            .wrapping_add(self.total_column_tracking_mem_usage())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct OwnedStatsInfo {
    histogram: Histogram,
    cmsketch: Option<CmsSketch>,
    top_n: Option<TopN>,
    fm_sketch: Option<FmSketch>,
}

/// The successful result of Go `GetStatsInfo`. Shared variants retain the
/// source cache item; `Owned` is the independent `needCopy` result.
#[derive(Clone, Debug)]
pub enum StatsInfo {
    SharedColumn(SharedColumn),
    SharedIndex(SharedIndex),
    Owned(Arc<RwLock<OwnedStatsInfo>>),
}

impl StatsInfo {
    pub fn with_components<R>(
        &self,
        visit: impl FnOnce(&Histogram, Option<&CmsSketch>, Option<&TopN>, Option<&FmSketch>) -> R,
    ) -> R {
        match self {
            Self::SharedColumn(column) => {
                let column: &Column = column;
                visit(
                    &column.histogram,
                    column.cmsketch.as_ref(),
                    column.top_n.as_ref(),
                    column.fm_sketch.as_ref(),
                )
            }
            Self::SharedIndex(index) => {
                let index: &Index = index;
                visit(
                    &index.histogram,
                    index.cmsketch.as_ref(),
                    index.top_n.as_ref(),
                    index.fm_sketch.as_ref(),
                )
            }
            Self::Owned(info) => {
                let info = read(info);
                visit(
                    &info.histogram,
                    info.cmsketch.as_ref(),
                    info.top_n.as_ref(),
                    info.fm_sketch.as_ref(),
                )
            }
        }
    }

    pub fn with_components_mut<R>(
        &self,
        visit: impl FnOnce(
            &mut Histogram,
            &mut Option<CmsSketch>,
            &mut Option<TopN>,
            &mut Option<FmSketch>,
        ) -> R,
    ) -> R {
        match self {
            // A cache alias (Go `needCopy == false`) is read-only: published
            // statistics are immutable, and Go's callers that change the
            // components ask for a copy.
            Self::SharedColumn(_) | Self::SharedIndex(_) => {
                panic!("statistics from the cache are read-only; request a copy (need_copy) to change them")
            }
            Self::Owned(info) => {
                let mut info = write(info);
                let OwnedStatsInfo {
                    histogram,
                    cmsketch,
                    top_n,
                    fm_sketch,
                } = &mut *info;
                visit(histogram, cmsketch, top_n, fm_sketch)
            }
        }
    }
}

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CopyIntent {
    MetaOnly,
    ColumnMapWritable,
    IndexMapWritable,
    BothMapsWritable,
    AllDataWritable,
}

#[derive(Clone, Debug)]
pub struct HistColl {
    columns: Arc<RwLock<HashMap<i64, SharedColumn>>>,
    indices: Arc<RwLock<HashMap<i64, SharedIndex>>>,
    pub physical_id: i64,
    pub realtime_count: i64,
    pub modify_count: i64,
    pub stats_version: i32,
    pub pseudo: bool,
    pub cannot_trigger_load: bool,
    pub idx_to_col_unique_ids: HashMap<i64, Vec<i64>>,
    pub col_unique_id_to_idx_ids: HashMap<i64, Vec<i64>>,
    pub unique_id_to_col_info_id: HashMap<i64, i64>,
    pub mv_idx_to_columns: HashMap<i64, Vec<tidb_expr::column::Column>>,
}

/// Go's zero `HistColl`.
impl Default for HistColl {
    fn default() -> Self {
        Self::new(0, 0, 0, 0, 0)
    }
}

impl HistColl {
    pub fn new(
        physical_id: i64,
        realtime_count: i64,
        modify_count: i64,
        column_capacity: usize,
        index_capacity: usize,
    ) -> Self {
        Self {
            columns: Arc::new(RwLock::new(HashMap::with_capacity(column_capacity))),
            indices: Arc::new(RwLock::new(HashMap::with_capacity(index_capacity))),
            physical_id,
            realtime_count,
            modify_count,
            stats_version: 0,
            pseudo: false,
            cannot_trigger_load: false,
            idx_to_col_unique_ids: HashMap::new(),
            col_unique_id_to_idx_ids: HashMap::new(),
            unique_id_to_col_info_id: HashMap::new(),
            mv_idx_to_columns: HashMap::new(),
        }
    }

    /// Go `NewHistCollWithColsAndIdxs`.
    #[must_use]
    pub fn new_hist_coll_with_cols_and_idxs(
        physical_id: i64,
        realtime_count: i64,
        modify_count: i64,
        columns: impl IntoIterator<Item = (i64, Column)>,
        indices: impl IntoIterator<Item = (i64, Index)>,
    ) -> Self {
        let coll = Self::new(physical_id, realtime_count, modify_count, 0, 0);
        for (id, column) in columns {
            coll.set_column(id, column);
        }
        for (id, index) in indices {
            coll.set_index(id, index);
        }
        coll
    }

    pub fn set_column(&self, id: i64, column: Column) {
        write(&self.columns).insert(id, Arc::new(column));
    }

    /// Room for `columns` and `indices` more entries, so a caller that
    /// knows the counts fills the maps without regrowing them.
    pub fn reserve(&self, columns: usize, indices: usize) {
        write(&self.columns).reserve(columns);
        write(&self.indices).reserve(indices);
    }

    pub fn set_index(&self, id: i64, index: Index) {
        write(&self.indices).insert(id, Arc::new(index));
    }

    /// Changes column `id`'s statistics: in place when this map is the only
    /// holder, else on a copy that replaces the entry (Go copies a cache
    /// item before changing it). Whether the column exists.
    pub fn update_column(&self, id: i64, change: impl FnOnce(&mut Column)) -> bool {
        let mut columns = write(&self.columns);
        let Some(slot) = columns.get_mut(&id) else {
            return false;
        };
        change(column_for_update(slot));
        true
    }

    /// [`Self::update_column`] over every column.
    pub fn update_columns(&self, mut change: impl FnMut(&mut Column)) {
        for slot in write(&self.columns).values_mut() {
            change(column_for_update(slot));
        }
    }

    /// [`Self::update_column`] over every index.
    pub fn update_indices(&self, mut change: impl FnMut(&mut Index)) {
        for slot in write(&self.indices).values_mut() {
            change(index_for_update(slot));
        }
    }

    /// [`Self::update_column`] for an index.
    pub fn update_index(&self, id: i64, change: impl FnOnce(&mut Index)) -> bool {
        let mut indices = write(&self.indices);
        let Some(slot) = indices.get_mut(&id) else {
            return false;
        };
        change(index_for_update(slot));
        true
    }

    #[must_use]
    pub fn get_column(&self, id: i64) -> Option<SharedColumn> {
        read(&self.columns).get(&id).cloned()
    }

    #[must_use]
    pub fn get_index(&self, id: i64) -> Option<SharedIndex> {
        read(&self.indices).get(&id).cloned()
    }

    #[must_use]
    pub fn column_count(&self) -> usize {
        read(&self.columns).len()
    }

    #[must_use]
    pub fn index_count(&self) -> usize {
        read(&self.indices).len()
    }

    pub fn for_each_column(&self, mut visit: impl FnMut(i64, &Column) -> bool) {
        for (id, column) in read(&self.columns).iter() {
            if visit(*id, column) {
                return;
            }
        }
    }

    pub fn for_each_index(&self, mut visit: impl FnMut(i64, &Index) -> bool) {
        for (id, index) in read(&self.indices).iter() {
            if visit(*id, index) {
                return;
            }
        }
    }

    /// Go `HistColl.StableOrderColSlice`.
    #[must_use]
    pub fn stable_order_col_slice(&self) -> Vec<SharedColumn> {
        let mut columns: Vec<_> = read(&self.columns).values().cloned().collect();
        columns.sort_by_key(|column| column.histogram.id);
        columns
    }

    /// Go `HistColl.StableOrderIdxSlice`.
    #[must_use]
    pub fn stable_order_idx_slice(&self) -> Vec<SharedIndex> {
        let mut indices: Vec<_> = read(&self.indices).values().cloned().collect();
        indices.sort_by_key(|index| index.histogram.id);
        indices
    }

    pub fn set_all_indices_full_load_for_bootstrap(&self) {
        for index in write(&self.indices).values_mut() {
            index_for_update(index).stats_loaded_status = StatsLoadedStatus::full_load();
        }
    }

    pub fn calculate_pre_scalar_counts(&self) {
        for index in write(&self.indices).values_mut() {
            let index = index_for_update(index);
            for position in 1..index.histogram.buckets.len() {
                let previous = index.histogram.buckets[position - 1].count;
                index.histogram.buckets[position].count = index.histogram.buckets[position]
                    .count
                    .wrapping_add(previous);
            }
            index.histogram.pre_calculate_scalar();
        }
        for column in write(&self.columns).values_mut() {
            let column = column_for_update(column);
            for position in 1..column.histogram.buckets.len() {
                let previous = column.histogram.buckets[position - 1].count;
                column.histogram.buckets[position].count = column.histogram.buckets[position]
                    .count
                    .wrapping_add(previous);
            }
            column.histogram.pre_calculate_scalar();
        }
    }

    pub fn drop_evicted(&self) {
        for column in write(&self.columns).values_mut() {
            if column.is_stats_initialized() && !column.is_all_evicted() {
                column_for_update(column).drop_unnecessary_data();
            }
        }
        for index in write(&self.indices).values_mut() {
            if index.stats_loaded_status.stats_initialized() && !index.is_all_evicted() {
                index_for_update(index).drop_unnecessary_data();
            }
        }
    }

    /// Stable column-first, index-second source order.
    pub fn analyze_row_count(&self) -> f64 {
        for column in self.stable_order_col_slice() {
            let column: &Column = &column;
            if column.is_full_load() {
                return column.total_row_count();
            }
        }
        for index in self.stable_order_idx_slice() {
            let index: &Index = &index;
            if index.info.as_ref().is_some_and(|info| info.read().mv_index) {
                continue;
            }
            if index.is_full_load() {
                return index.total_row_count();
            }
        }
        -1.0
    }

    pub fn scaled_realtime_and_modify_count(&self, index: Option<&Index>) -> (i64, i64) {
        let Some(index) = index else {
            return (self.realtime_count, self.modify_count);
        };
        if !index.info.as_ref().is_some_and(|info| info.read().mv_index) || !index.is_full_load() {
            return (self.realtime_count, self.modify_count);
        }
        let analyzed = self.analyze_row_count();
        let index_total = index.total_row_count();
        if analyzed <= 0.0 || index_total <= 0.0 {
            return (self.realtime_count, self.modify_count);
        }
        let scale = index_total / analyzed;
        (
            (self.realtime_count as f64 * scale) as i64,
            (self.modify_count as f64 * scale) as i64,
        )
    }

    /// Go `ID2UniqueID`. Statistics payloads remain shared; only the column
    /// map and its keys are rebuilt.
    pub fn id_2_unique_id(&self, columns: &[tidb_expr::column::Column]) -> Self {
        let mut result = Self::new(self.physical_id, self.realtime_count, self.modify_count, 0, 0);
        result.pseudo = self.pseudo;
        result.columns = Arc::new(RwLock::new(self.columns_by_unique_id(columns)));
        result
    }

    /// The statistics of `columns`, by their unique ids.
    fn columns_by_unique_id(&self, columns: &[tidb_expr::column::Column]) -> HashMap<i64, SharedColumn> {
        let source = read(&self.columns);
        let mut mapped = HashMap::with_capacity(columns.len());
        for column in columns {
            if let Some(stats) = source.get(&column.id) {
                mapped.insert(column.unique_id, Arc::clone(stats));
            }
        }
        mapped
    }

    /// Go `GenerateHistCollFromColumnInfo`. `prepare_mv_columns` is Go's
    /// `PrepareCols4MVIndex`, which the planner injects.
    pub fn generate_hist_coll_from_column_info(
        &self,
        table_info: &tidb_model::TableInfo,
        columns: &[tidb_expr::column::Column],
        mut prepare_mv_columns: impl FnMut(
            &tidb_model::TableInfo,
            &tidb_model::IndexInfo,
            &HashMap<i64, &tidb_expr::column::Column>,
        ) -> Option<Vec<tidb_expr::column::Column>>,
    ) -> Self {
        let unique_id_to_col_info_id = columns
            .iter()
            .map(|column| (column.unique_id, column.id))
            .collect();
        let mapped_columns = self.columns_by_unique_id(columns);
        // Go looks columns and indexes up through maps built here; a query
        // reads few of either, and its lists answer without them.
        let unique_id_of = |column_id: i64| {
            columns.iter().rev().find(|column| column.id == column_id).map(|column| column.unique_id)
        };

        let source_indices = read(&self.indices);
        let mut mapped_indices = HashMap::with_capacity(source_indices.len());
        let mut idx_to_columns = HashMap::with_capacity(source_indices.len());
        let mut col_id_to_idx_ids: HashMap<i64, Vec<i64>> = HashMap::with_capacity(source_indices.len());
        let mut mv_idx_to_columns = HashMap::new();
        for index_info in table_info.indices.iter_deref() {
            let id = index_info.read().id;
            let Some(stats) = source_indices.get(&id) else {
                continue;
            };
            let index_info = index_info.read();
            let mut ids = Vec::with_capacity(index_info.columns.len());
            for index_column in index_info.columns.iter_deref() {
                let offset = index_column.read().offset;
                let column_id = table_info
                    .columns
                    .get(usize::try_from(offset).expect("negative index column offset"))
                    .expect("index column offset outside table columns")
                    .read()
                    .id;
                let Some(unique_id) = unique_id_of(column_id) else {
                    break;
                };
                ids.push(unique_id);
            }
            // An index whose first column this query does not read is unused.
            if ids.is_empty() {
                continue;
            }
            let stats_id = stats.histogram.id;
            col_id_to_idx_ids.entry(ids[0]).or_default().push(stats_id);
            mapped_indices.insert(stats_id, Arc::clone(stats));
            idx_to_columns.insert(stats_id, ids);
            if index_info.mv_index {
                let col_info_id_to_col = columns.iter().map(|column| (column.id, column)).collect();
                if let Some(prepared) =
                    prepare_mv_columns(table_info, &index_info, &col_info_id_to_col)
                {
                    mv_idx_to_columns.insert(id, prepared);
                }
            }
        }
        for indices in col_id_to_idx_ids.values_mut() {
            indices.sort_unstable();
        }

        let mut result = Self::new(
            self.physical_id,
            self.realtime_count,
            self.modify_count,
            0,
            0,
        );
        result.pseudo = self.pseudo;
        result.columns = Arc::new(RwLock::new(mapped_columns));
        result.indices = Arc::new(RwLock::new(mapped_indices));
        result.col_unique_id_to_idx_ids = col_id_to_idx_ids;
        result.idx_to_col_unique_ids = idx_to_columns;
        result.unique_id_to_col_info_id = unique_id_to_col_info_id;
        result.mv_idx_to_columns = mv_idx_to_columns;
        result
    }

    fn shallow_clone_columns(&self) -> Arc<RwLock<HashMap<i64, SharedColumn>>> {
        Arc::new(RwLock::new(read(&self.columns).clone()))
    }

    fn shallow_clone_indices(&self) -> Arc<RwLock<HashMap<i64, SharedIndex>>> {
        Arc::new(RwLock::new(read(&self.indices).clone()))
    }

    fn deep_clone_columns(&self) -> Arc<RwLock<HashMap<i64, SharedColumn>>> {
        Arc::new(RwLock::new(
            read(&self.columns)
                .iter()
                .map(|(id, column)| (*id, Arc::new(column.copy())))
                .collect(),
        ))
    }

    fn deep_clone_indices(&self) -> Arc<RwLock<HashMap<i64, SharedIndex>>> {
        Arc::new(RwLock::new(
            read(&self.indices)
                .iter()
                .map(|(id, index)| (*id, Arc::new(index.copy())))
                .collect(),
        ))
    }
}

/// Go `DataSource.TblColHists`: the table's `ID2UniqueID` collection. Only
/// cost model version 1 reads it, so it is built on that first read.
#[derive(Debug)]
pub struct TableColHists {
    table: Arc<Table>,
    columns: Arc<Vec<tidb_expr::column::Column>>,
    hists: std::sync::OnceLock<HistColl>,
}

impl TableColHists {
    /// The collection of `table` over `columns`.
    #[must_use]
    pub fn new(table: Arc<Table>, columns: Arc<Vec<tidb_expr::column::Column>>) -> Self {
        Self { table, columns, hists: std::sync::OnceLock::new() }
    }

    /// The collection.
    pub fn get(&self) -> &HistColl {
        self.hists.get_or_init(|| self.table.hist_coll.id_2_unique_id(&self.columns))
    }
}

impl From<HistColl> for TableColHists {
    /// A collection that is already keyed by unique id.
    fn from(hists: HistColl) -> Self {
        Self { table: Arc::default(), columns: Arc::default(), hists: hists.into() }
    }
}

/// Go `PseudoHistColl`.
pub fn pseudo_hist_coll(physical_id: i64, allow_trigger_loading: bool) -> HistColl {
    let mut coll = HistColl::new(physical_id, PSEUDO_ROW_COUNT, 0, 0, 0);
    coll.pseudo = true;
    coll.cannot_trigger_load = !allow_trigger_loading;
    coll
}

/// Go `statistics.Table`; [`Default`] is its zero value.
#[derive(Clone, Debug, Default)]
pub struct Table {
    pub existence_map: Option<Arc<RwLock<ColAndIdxExistenceMap>>>,
    pub hist_coll: HistColl,
    pub version: u64,
    pub last_analyze_version: u64,
    pub last_stats_hist_version: u64,
    pub table_info_update_ts: u64,
    pub is_pk_handle: bool,
}

impl Table {
    /// The cache object Go reloads after an `ANALYZE` saved these items:
    /// every column and index fully loaded and analyzed, and `StatsVer` the
    /// largest item format version.
    #[must_use]
    pub fn from_analyzed_items(
        physical_id: i64,
        realtime_count: i64,
        modify_count: i64,
        columns: impl IntoIterator<Item = (i64, Column)>,
        indexes: impl IntoIterator<Item = (i64, Index)>,
    ) -> Self {
        let mut table = Self {
            hist_coll: HistColl::new(physical_id, realtime_count, modify_count, 0, 0),
            ..Self::default()
        };
        for (id, column) in columns {
            table.set_col(id, column);
        }
        for (id, index) in indexes {
            table.set_idx(id, index);
        }
        table
    }

    /// Go `HistColl.SetCol` of an analyzed, fully loaded column, recorded in
    /// `ColAndIdxExistenceMap` as analyzed; `StatsVer` follows the item's.
    pub fn set_col(&mut self, id: i64, mut column: Column) {
        column.stats_loaded_status = StatsLoadedStatus::full_load();
        self.hist_coll.stats_version = self
            .hist_coll
            .stats_version
            .max(i32::try_from(column.stats_version).unwrap_or(i32::MAX));
        write(self.col_and_idx_existence_map()).insert_column(id, true);
        self.hist_coll.set_column(id, column);
    }

    /// Go `HistColl.SetIdx` of an analyzed, fully loaded index, recorded in
    /// `ColAndIdxExistenceMap` as analyzed; `StatsVer` follows the item's.
    pub fn set_idx(&mut self, id: i64, mut index: Index) {
        index.stats_loaded_status = StatsLoadedStatus::full_load();
        self.hist_coll.stats_version = self
            .hist_coll
            .stats_version
            .max(i32::try_from(index.stats_version).unwrap_or(i32::MAX));
        write(self.col_and_idx_existence_map()).insert_index(id, true);
        self.hist_coll.set_index(id, index);
    }

    /// Go `Table.ColAndIdxExistenceMap`, created empty on first use as
    /// `NewTable` does.
    pub fn col_and_idx_existence_map(&mut self) -> &RwLock<ColAndIdxExistenceMap> {
        self.existence_map
            .get_or_insert_with(|| Arc::new(RwLock::new(ColAndIdxExistenceMap::new_without_size())))
    }

    /// Go `(*Table).MemoryUsage`; only column and index statistics payloads
    /// contribute, while table metadata is intentionally excluded.
    pub fn memory_usage(&self) -> TableMemoryUsage {
        let mut result = TableMemoryUsage {
            table_id: self.hist_coll.physical_id,
            ..TableMemoryUsage::default()
        };
        for column in read(&self.hist_coll.columns).values() {
            let usage = column.memory_usage();
            result.total_mem_usage = result
                .total_mem_usage
                .wrapping_add(usage.total_memory_usage());
            result.columns_mem_usage.insert(usage.item_id(), usage);
        }
        for index in read(&self.hist_coll.indices).values() {
            let usage = index.memory_usage();
            result.total_mem_usage = result
                .total_mem_usage
                .wrapping_add(usage.total_memory_usage());
            result.indices_mem_usage.insert(usage.item_id(), usage);
        }
        result
    }

    pub fn delete_column(&self, id: i64) {
        write(&self.hist_coll.columns).remove(&id);
        if let Some(map) = &self.existence_map {
            write(map).delete_column_not_found(id);
        }
    }

    pub fn delete_index(&self, id: i64) {
        write(&self.hist_coll.indices).remove(&id);
        if let Some(map) = &self.existence_map {
            write(map).delete_index_not_found(id);
        }
    }

    pub fn copy_as(&self, intent: CopyIntent) -> Self {
        let (columns, indices) = match intent {
            CopyIntent::MetaOnly => (
                Arc::clone(&self.hist_coll.columns),
                Arc::clone(&self.hist_coll.indices),
            ),
            CopyIntent::ColumnMapWritable => (
                self.hist_coll.shallow_clone_columns(),
                Arc::clone(&self.hist_coll.indices),
            ),
            CopyIntent::IndexMapWritable => (
                Arc::clone(&self.hist_coll.columns),
                self.hist_coll.shallow_clone_indices(),
            ),
            CopyIntent::BothMapsWritable => (
                self.hist_coll.shallow_clone_columns(),
                self.hist_coll.shallow_clone_indices(),
            ),
            CopyIntent::AllDataWritable => (
                self.hist_coll.deep_clone_columns(),
                self.hist_coll.deep_clone_indices(),
            ),
        };
        let existence_map = match intent {
            CopyIntent::MetaOnly => self.existence_map.clone(),
            _ => self
                .existence_map
                .as_ref()
                .map(|map| Arc::new(RwLock::new(read(map).deep_clone()))),
        };
        Self {
            existence_map,
            hist_coll: HistColl {
                columns,
                indices,
                physical_id: self.hist_coll.physical_id,
                realtime_count: self.hist_coll.realtime_count,
                modify_count: self.hist_coll.modify_count,
                stats_version: self.hist_coll.stats_version,
                pseudo: self.hist_coll.pseudo,
                cannot_trigger_load: false,
                idx_to_col_unique_ids: HashMap::new(),
                col_unique_id_to_idx_ids: HashMap::new(),
                unique_id_to_col_info_id: HashMap::new(),
                mv_idx_to_columns: HashMap::new(),
            },
            version: self.version,
            last_analyze_version: self.last_analyze_version,
            last_stats_hist_version: self.last_stats_hist_version,
            table_info_update_ts: self.table_info_update_ts,
            is_pk_handle: false,
        }
    }

    pub const fn is_analyzed(&self) -> bool {
        self.last_analyze_version > 0
    }

    /// Go `MeetAutoAnalyzeMinCnt`.
    pub fn meet_auto_analyze_min_cnt(&self) -> bool {
        self.hist_coll.realtime_count >= crate::AUTO_ANALYZE_MIN_CNT.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Go `IsEligibleForAnalysis`.
    pub fn is_eligible_for_analysis(&self) -> bool {
        self.meet_auto_analyze_min_cnt() && !self.hist_coll.pseudo
    }

    pub fn stats_healthy(&self) -> (i64, bool) {
        if self.hist_coll.pseudo {
            return (0, false);
        }
        if !self.is_analyzed() {
            return (0, true);
        }
        let analyzed = self.hist_coll.analyze_row_count();
        let count = if analyzed > 0.0 {
            analyzed
        } else {
            self.hist_coll.realtime_count as f64
        };
        let healthy = if (self.hist_coll.modify_count as f64) < count {
            ((1.0 - self.hist_coll.modify_count as f64 / count) * 100.0) as i64
        } else if self.hist_coll.modify_count == 0 {
            100
        } else {
            0
        };
        (healthy, true)
    }

    pub fn column_load_needed(
        &self,
        id: i64,
        full_load: bool,
    ) -> (Option<SharedColumn>, bool, bool) {
        if self.hist_coll.pseudo {
            return (None, false, false);
        }
        let map = self
            .existence_map
            .as_ref()
            .expect("table has no existence map");
        let map = read(map);
        let analyzed = map.has_analyzed(id, false);
        let column = self.hist_coll.get_column(id);
        let Some(column) = column else {
            return (None, map.has(id, false), analyzed);
        };
        if !analyzed {
            return (None, false, false);
        }
        let needed = {
            let value: &Column = &column;
            (full_load && !value.is_full_load()) || (!full_load && !value.is_stats_initialized())
        };
        (Some(column), needed, true)
    }

    pub fn index_load_needed(&self, id: i64) -> (Option<SharedIndex>, bool) {
        let index = self.hist_coll.get_index(id);
        let map = self
            .existence_map
            .as_ref()
            .expect("table has no existence map");
        if index.is_none() && read(map).has_analyzed(id, true) {
            return (None, true);
        }
        let needed = index
            .as_ref()
            .is_some_and(|index| index.is_analyzed() && !index.is_full_load());
        (index, needed)
    }

    pub fn is_initialized(&self) -> bool {
        self.hist_coll
            .stable_order_col_slice()
            .iter()
            .any(|column| column.is_stats_initialized())
            || self
                .hist_coll
                .stable_order_idx_slice()
                .iter()
                .any(|index| index.stats_loaded_status.stats_initialized())
    }

    pub fn is_outdated(&self) -> bool {
        let analyzed = self.hist_coll.analyze_row_count();
        let row_count = if analyzed < 0.0 {
            self.hist_coll.realtime_count as f64
        } else {
            analyzed
        };
        row_count > 0.0
            && self.hist_coll.modify_count as f64 / row_count > RATIO_OF_PSEUDO_ESTIMATE.load()
    }

    /// Go `GetStatsInfo`. `need_copy == false` returns an alias to the cache
    /// item; `true` deep-copies every returned component.
    #[must_use]
    pub fn get_stats_info(&self, id: i64, is_index: bool, need_copy: bool) -> Option<StatsInfo> {
        if is_index {
            let index = self.hist_coll.get_index(id)?;
            if !need_copy {
                return Some(StatsInfo::SharedIndex(index));
            }
            let index: &Index = &index;
            return Some(StatsInfo::Owned(Arc::new(RwLock::new(OwnedStatsInfo {
                histogram: index.histogram.clone(),
                cmsketch: index.cmsketch.clone(),
                top_n: index.top_n.clone(),
                fm_sketch: index.fm_sketch.clone(),
            }))));
        }
        let column = self.hist_coll.get_column(id)?;
        if !need_copy {
            return Some(StatsInfo::SharedColumn(column));
        }
        let column: &Column = &column;
        Some(StatsInfo::Owned(Arc::new(RwLock::new(OwnedStatsInfo {
            histogram: column.histogram.clone(),
            cmsketch: column.cmsketch.clone(),
            top_n: column.top_n.clone(),
            fm_sketch: column.fm_sketch.clone(),
        }))))
    }

    /// Go `Table.IndexStartWithColumn`: the first index whose first column is
    /// `name`.
    #[must_use]
    pub fn index_start_with_column(&self, name: &str) -> Option<SharedIndex> {
        read(&self.hist_coll.indices).values().find_map(|shared| {
            let index: &Index = shared;
            let info = index.info.as_ref().expect("index has no metadata").read();
            let first = info.columns.get(0).expect("index has no columns");
            let matches = first.read().name.lowercase() == name;
            matches.then(|| Arc::clone(shared))
        })
    }

    #[must_use]
    pub fn column_by_name(&self, name: &str) -> Option<SharedColumn> {
        read(&self.hist_coll.columns).values().find_map(|shared| {
            let column: &Column = shared;
            let info = column.info.as_ref().expect("column has no metadata").read();
            (info.name.lowercase() == name).then(|| Arc::clone(shared))
        })
    }
}

/// Go `PseudoTable`, including public/hidden schema filtering and the option
/// to omit histogram metadata while retaining the existence map.
pub fn pseudo_table(
    table_info: &tidb_model::TableInfo,
    allow_trigger_loading: bool,
    allow_fill_hist_meta: bool,
) -> Table {
    let coll = pseudo_hist_coll(table_info.id, allow_trigger_loading);
    if allow_fill_hist_meta {
        coll.reserve(table_info.columns.len(), table_info.indices.len());
    }
    let mut existence =
        ColAndIdxExistenceMap::new(table_info.columns.len(), table_info.indices.len());
    for column in table_info.columns.iter_deref() {
        // A hidden column serves an expression index; Go neither collects
        // nor estimates with its statistics.
        let (id, public, primary_key) = {
            let info = column.read();
            (
                info.id,
                info.state == tidb_model::SchemaState::PUBLIC && !info.hidden,
                info.field_type
                    .has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY),
            )
        };
        if !public {
            continue;
        }
        existence.insert_column(id, false);
        if allow_fill_hist_meta {
            coll.set_column(
                id,
                Column {
                    physical_id: table_info.id,
                    info: Some(column),
                    is_handle: table_info.pk_is_handle && primary_key,
                    histogram: Histogram {
                        id,
                        ..Histogram::default()
                    },
                    ..Column::default()
                },
            );
        }
    }
    for index in table_info.indices.iter_deref() {
        let (id, public) = {
            let info = index.read();
            (info.id, info.state == tidb_model::SchemaState::PUBLIC)
        };
        if !public {
            continue;
        }
        existence.insert_index(id, false);
        if allow_fill_hist_meta {
            coll.set_index(
                id,
                Index {
                    physical_id: table_info.id,
                    info: Some(index),
                    histogram: Histogram {
                        id,
                        ..Histogram::default()
                    },
                    ..Index::default()
                },
            );
        }
    }
    Table {
        existence_map: Some(Arc::new(RwLock::new(existence))),
        hist_coll: coll,
        version: PSEUDO_VERSION,
        last_analyze_version: 0,
        last_stats_hist_version: 0,
        table_info_update_ts: 0,
        is_pk_handle: false,
    }
}

/// The `TableInfo` facts Go `Handle.getStatsByPhysicalID` reads on a cache
/// miss.
#[derive(Debug)]
pub struct PseudoStatsTable {
    /// The `tblInfo` `PseudoTable(tblInfo, false, true)` is built from.
    pub info: tidb_model::GoShared<tidb_model::TableInfo>,
    /// `tblInfo.GetPartitionInfo() != nil`.
    pub partitioned: bool,
    /// Neither a temporary table nor a table of a system schema, the two
    /// kinds Go never caches a `PseudoTable` for.
    pub cacheable: bool,
}

