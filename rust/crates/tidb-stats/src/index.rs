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

//! Aggregate index-statistics behavior from `pkg/statistics/index.go`.

use crate::histogram::Histogram;
use crate::{
    query_index_bytes, CmsSketch, FmSketch, IndexMemUsage, StatsLoadedStatus, TopN, ALL_EVICTED,
    ALL_LOADED,
};

/// Go `Index.Info`: the schema's shared `*model.IndexInfo`.
pub type IndexInfo = tidb_model::GoShared<tidb_model::IndexInfo>;

/// An index histogram and its optional sketches.
#[derive(Clone, Debug, Default)]
pub struct Index {
    pub cmsketch: Option<CmsSketch>,
    pub top_n: Option<TopN>,
    pub fm_sketch: Option<FmSketch>,
    pub info: Option<IndexInfo>,
    pub histogram: Histogram,
    pub stats_loaded_status: StatsLoadedStatus,
    pub stats_version: i64,
    pub physical_id: i64,
}

impl Index {
    pub fn copy(&self) -> Self {
        let mut copied = self.clone();
        copied.histogram = self.histogram.copy();
        // Go `nc.Info = c.Info.Clone()`.
        copied.info = self
            .info
            .as_ref()
            .and_then(|info| tidb_model::IndexInfo::clone_pointer(Some(&info.read())));
        copied
    }

    /// Go `len(idx.Info.Columns)`.
    pub fn column_count(&self) -> usize {
        self.info.as_ref().map_or(0, |info| info.read().columns.len())
    }

    /// Go `idx.Info.Unique`.
    pub fn is_unique(&self) -> bool {
        self.info.as_ref().is_some_and(|info| info.read().unique)
    }

    pub fn item_id(&self) -> i64 {
        self.info.as_ref().expect("index has no metadata").read().id
    }

    pub const fn is_all_evicted(&self) -> bool {
        self.stats_loaded_status.is_all_evicted()
    }

    pub const fn evicted_status(&self) -> i32 {
        self.stats_loaded_status.evicted_status()
    }

    pub fn drop_unnecessary_data(&mut self) {
        if self.stats_version < 2 {
            self.cmsketch = None;
        }
        self.top_n = None;
        self.histogram.drop_bucket_data();
        self.stats_loaded_status =
            StatsLoadedStatus::new(self.stats_loaded_status.stats_initialized(), ALL_EVICTED);
    }

    pub const fn stats_version(&self) -> i64 {
        self.stats_version
    }

    pub const fn is_cms_exist(&self) -> bool {
        self.cmsketch.is_some()
    }

    /// Go `IsEvicted` intentionally tests only the integer status. The zero
    /// value therefore behaves as `AllLoaded` even when uninitialized.
    pub const fn is_evicted(&self) -> bool {
        self.stats_loaded_status.evicted_status() != ALL_LOADED
    }

    pub const fn is_full_load(&self) -> bool {
        self.stats_loaded_status.is_full_load()
    }

    pub fn total_row_count(&self) -> f64 {
        let histogram = self.histogram.total_row_count();
        if self.stats_version >= 2 {
            // Go's `(*TopN).TotalCount` is nil-safe.
            histogram + self.top_n.as_ref().map_or(0, TopN::total_count) as f64
        } else {
            histogram
        }
    }

    /// Go test-only `EvictAllStats`.
    pub fn evict_all_stats(&mut self) {
        self.histogram.drop_buckets();
        self.cmsketch = None;
        self.top_n = None;
        self.stats_loaded_status =
            StatsLoadedStatus::new(self.stats_loaded_status.stats_initialized(), ALL_EVICTED);
    }

    /// Go `MemoryUsage`; FM sketch memory is intentionally not included.
    pub fn memory_usage(&self) -> IndexMemUsage {
        let mut usage = IndexMemUsage {
            index_id: self.item_id(),
            histogram_mem_usage: self.histogram.memory_usage(),
            ..IndexMemUsage::default()
        };
        let mut total = usage.histogram_mem_usage;
        if let Some(cmsketch) = &self.cmsketch {
            usage.cmsketch_mem_usage = cmsketch.memory_usage() as i64;
            total = total.wrapping_add(usage.cmsketch_mem_usage);
        }
        if let Some(top_n) = &self.top_n {
            usage.topn_mem_usage = top_n.memory_usage() as i64;
            total = total.wrapping_add(usage.topn_mem_usage);
        }
        usage.total_mem_usage = total;
        usage
    }

    /// Go `QueryBytes` using the existing source-owned histogram fallback
    /// value. TopN and CMS are resolved here in the original precedence.
    pub fn query_bytes(&self, encoded: &[u8], histogram_count: u64) -> u64 {
        query_index_bytes(
            self.top_n
                .as_ref()
                .and_then(|top_n| top_n.query_bytes(encoded)),
            self.cmsketch
                .as_ref()
                .map(|cmsketch| cmsketch.query_bytes(encoded)),
            histogram_count,
        )
    }

    pub fn get_increase_factor(&self, realtime_row_count: i64) -> f64 {
        let index_count = self.total_row_count();
        if index_count == 0.0 {
            1.0
        } else {
            realtime_row_count as f64 / index_count
        }
    }

    pub const fn histogram(&self) -> &Histogram {
        &self.histogram
    }

    #[must_use]
    pub const fn top_n(&self) -> Option<&TopN> {
        self.top_n.as_ref()
    }

    pub const fn is_analyzed(&self) -> bool {
        self.stats_version > 0
    }
}

#[must_use]
pub fn copy_index(index: Option<&Index>) -> Option<Index> {
    index.map(Index::copy)
}

pub fn index_is_all_evicted(index: Option<&Index>) -> bool {
    index.is_none_or(Index::is_all_evicted)
}

/// Go `UniqueBySchema`: the schema keeps every non-NULL value of the column
/// or index with the given ID distinct: the integer handle column, an index
/// that `isUniqueKey` accepts, or the column of such an index with one column.
#[must_use]
pub fn unique_by_schema(table: &tidb_model::TableInfo, is_index: bool, id: i64) -> bool {
    unique_by_schema_scoped(table, is_index, id, false)
}

/// Go `UniqueByLocalIndex`: [`unique_by_schema`]'s checks, excluding global
/// indexes.
#[must_use]
pub fn unique_by_local_index(table: &tidb_model::TableInfo, is_index: bool, id: i64) -> bool {
    unique_by_schema_scoped(table, is_index, id, true)
}

/// Go `uniqueBySchema`.
fn unique_by_schema_scoped(
    table: &tidb_model::TableInfo,
    is_index: bool,
    id: i64,
    local_only: bool,
) -> bool {
    // A clustered integer primary key has no entry in `Indices`. Check its
    // column separately so ANALYZE uses the row count as its NDV and skips
    // TopN.
    if !is_index && table.pk_is_handle {
        if let Some(pk) = table.get_pk_col_info() {
            if pk.read().id == id {
                return true;
            }
        }
    }
    // Partition statistics can come from different ANALYZE snapshots. With a
    // global unique index, a value can move to another partition and remain
    // in the old partition's statistics, so summing their NDVs can count it
    // twice. Local unique indexes include the partition key, so each key
    // value stays in one partition. `local_only` requires this stronger
    // guarantee; a single ANALYZE snapshot can use global indexes to prove
    // uniqueness.
    table.indices.iter_deref().any(|index| {
        let index = index.read();
        if (local_only && index.global) || !is_unique_key(table, &index) {
            return false;
        }
        if is_index {
            return index.id == id;
        }
        index.columns.len() == 1
            && table
                .columns
                .get(index.columns.get(0).map_or(usize::MAX, |column| column.read().offset as usize))
                .is_some_and(|column| column.read().id == id)
    })
}

/// Go `isUniqueKey`: a public unique or primary index with no prefix column
/// and no condition, as the stats of a partial index include the rows outside
/// its condition. A composite key repeats when a column is NULL, so all
/// columns of a composite key must be NOT NULL.
fn is_unique_key(table: &tidb_model::TableInfo, index: &tidb_model::IndexInfo) -> bool {
    if index.state != tidb_model::SchemaState::PUBLIC
        || !(index.unique || index.primary)
        || index.has_prefix_index()
        || index.has_condition()
    {
        return false;
    }
    if index.columns.len() == 1 {
        return true;
    }
    // For a single-column index, NULL values are excluded from NDV.
    // Composite keys such as (1, NULL) are counted, but UNIQUE allows them
    // to repeat. All columns must be NOT NULL to guarantee NDV equals row
    // count.
    index.columns.iter_deref().all(|column| {
        table
            .columns
            .get(column.read().offset as usize)
            .is_some_and(|info| tidb_mysql::types::has_not_null_flag(info.read().get_flag() as usize))
    })
}
