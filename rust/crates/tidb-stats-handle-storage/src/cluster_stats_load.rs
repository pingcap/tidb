// Copyright 2026 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! What one `ANALYZE` produced, in the shape Go's `storage/save.go` writes
//! (`ClusterTableStats`, `ClusterStatsItem`), and the statement-local
//! `TableSizeStats` of the information-schema size readers. Reading
//! statistics back is Go's statements in [`crate::read`].

use tidb_model::table_info::TableInfo;
use tidb_stats::cmsketch::{
    CmsSketch, TopN,
};
use tidb_stats::histogram::Histogram;
use tidb_stats::{
    Column, Index, StatsLoadedStatus,
};

/// One column's or one index's statistics, as one cluster snapshot holds them.
#[derive(Clone, Debug)]
pub struct ClusterStatsItem {
    /// `hist_id`: the column ID, or the index ID when [`Self::is_index`].
    pub id: i64,
    /// Whether this is an index histogram rather than a column histogram.
    pub is_index: bool,
    /// `stats_ver`: which `ANALYZE` generation wrote this.
    pub stats_ver: i64,
    /// `flag`, Go's `statistics.AnalyzeFlag` bitset.
    pub flag: i64,
    /// Go `StatsLoadedStatus`: whether the item has its full payload or only
    /// histogram metadata resident.
    pub load_status: StatsLoadedStatus,
    /// The histogram, with its buckets in ascending bound order and its
    /// counts made cumulative the way Go's in-memory `Bucket.Count` is.
    pub histogram: Histogram,
    /// `mysql.stats_top_n`'s rows, when any.
    pub topn: Option<TopN>,
    /// `mysql.stats_histograms.cm_sketch`, when it holds one.
    pub cms: Option<CmsSketch>,
    /// `mysql.stats_fm_sketch`, loaded only for partition-global merging.
    pub fm_sketch: Option<tidb_stats::FmSketch>,
}

/// What one ANALYZE of a table saves.
#[derive(Clone, Debug)]
pub struct ClusterTableStats {
    /// The physical table ID these rows key on.
    pub table_id: i64,
    /// `mysql.stats_meta.snapshot`, the snapshot TSO whose rows ANALYZE read.
    pub snapshot: u64,
    /// `mysql.stats_meta.count`: the table's estimated row count.
    pub row_count: u64,
    /// Column histograms, in `hist_id` order.
    pub columns: Vec<ClusterStatsItem>,
    /// Index histograms, in `hist_id` order.
    pub indexes: Vec<ClusterStatsItem>,
}

impl From<&Column> for ClusterStatsItem {
    fn from(column: &Column) -> Self {
        Self {
            id: column.histogram.id,
            is_index: false,
            stats_ver: column.stats_version,
            flag: 0,
            load_status: column.stats_loaded_status,
            histogram: column.histogram.clone(),
            topn: column.top_n.clone(),
            cms: column.cmsketch.clone(),
            fm_sketch: column.fm_sketch.clone(),
        }
    }
}

impl From<&Index> for ClusterStatsItem {
    fn from(index: &Index) -> Self {
        Self {
            id: index.histogram.id,
            is_index: true,
            stats_ver: index.stats_version,
            flag: 0,
            load_status: index.stats_loaded_status,
            histogram: index.histogram.clone(),
            topn: index.top_n.clone(),
            cms: index.cmsketch.clone(),
            fm_sketch: index.fm_sketch.clone(),
        }
    }
}

impl ClusterStatsItem {
    /// The loaded item as column statistics of `table_info`, when it is a column.
    pub fn to_column(&self, table_id: i64, table_info: &TableInfo) -> Option<Column> {
        let metadata = table_info.find_column_by_id(self.id)?;
        Some(Column {
            cmsketch: self.cms.clone(),
            fm_sketch: self.fm_sketch.clone(),
            top_n: self.topn.clone(),
            histogram: self.histogram.clone(),
            stats_loaded_status: self.load_status,
            stats_version: self.stats_ver,
            ..tidb_stats::empty_column(table_id, table_info.pk_is_handle, metadata)
        })
    }

    /// The loaded item as index statistics of `table_info`, when it is an index.
    pub fn to_index(&self, table_id: i64, table_info: &TableInfo) -> Option<Index> {
        let metadata = table_info.find_index_by_id(self.id)?;
        Some(Index {
            cmsketch: self.cms.clone(),
            fm_sketch: self.fm_sketch.clone(),
            top_n: self.topn.clone(),
            info: Some(metadata),
            histogram: self.histogram.clone(),
            stats_loaded_status: self.load_status,
            stats_version: self.stats_ver,
            physical_id: table_id,
            ..Index::default()
        })
    }
}

