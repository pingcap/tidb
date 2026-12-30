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

use std::collections::BTreeMap;

use tidb_datatype::FieldType;
use tidb_model::table_info::TableInfo;
use tidb_stats::cmsketch::{
    CmsSketch, TopN,
};
use tidb_stats::histogram::Histogram;
use tidb_stats::{
    Column, ColumnInfo, Index, StatsLoadedStatus,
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

impl ClusterStatsItem {
    /// The loaded item as column statistics of `table_info`, when it is a column.
    pub fn to_column(&self, table_id: i64, table_info: &TableInfo) -> Option<Column> {
        let metadata = table_info.find_column_by_id(self.id)?;
        let is_handle = is_handle_column(table_info, &metadata);
        Some(Column {
            cmsketch: self.cms.clone(),
            fm_sketch: self.fm_sketch.clone(),
            top_n: self.topn.clone(),
            info: Some(metadata),
            histogram: self.histogram.clone(),
            stats_loaded_status: self.load_status,
            physical_id: table_id,
            stats_version: self.stats_ver,
            is_handle,
            ..Column::default()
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

/// Go `tblInfo.PKIsHandle && mysql.HasPriKeyFlag(colInfo.GetFlag())`.
fn is_handle_column(table_info: &TableInfo, column: &ColumnInfo) -> bool {
    table_info.pk_is_handle
        && column
            .read()
            .field_type
            .has_flag(tidb_datatype::FieldTypeFlags::PRI_KEY)
}

/// The declared type of each column a table's column histograms are keyed by.
///
/// A column histogram's `hist_id` is the stored column ID, keyed to the
/// analyzed table's own declared column types.
#[must_use]
pub fn column_types_of(table: &TableInfo) -> BTreeMap<i64, FieldType> {
    table
        .cols()
        .iter_deref()
        .map(|column| {
            let column = column.read();
            (column.id, column.field_type.clone())
        })
        .collect()
}
