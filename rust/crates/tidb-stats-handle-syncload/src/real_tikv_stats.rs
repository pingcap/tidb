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

//! The histogram loads of `mysql.stats_histograms`, `stats_buckets` and
//! `stats_top_n` a statement asked for: Go `storage.LoadNeededHistograms`,
//! which drains the asynchronous demand, and the storage reads it shares with
//! `statsSyncLoad`.

use tidb_datatype::FieldType;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_log::Field;
use tidb_model::TableItemID;
use tidb_sqlexec::SqlExecError;
use tidb_stats::CopyIntent;
use tidb_stats_handle_cache::Cache;
use tidb_stats_handle_logutil::{stats_logger, stats_sample_logger};
use tidb_stats_handle_storage::cluster_stats_load::ClusterStatsItem;
use tidb_stats_handle_storage::stats_read_writer::StatsSessionPool;
use tidb_stats_handle_util::StatsSessionContext;
use tidb_terror::MysqlError;

/// Go `storage.LoadNeededHistograms`: loads the columns and indexes the
/// planner asked for asynchronously into `cache`, over the tables of `is`.
/// Every item leaves the queue after its one attempt, failed or not.
///
/// # Errors
///
/// The first item whose storage reads failed.
pub fn load_needed_histograms(
    pool: &dyn StatsSessionPool,
    is: &SessionExtendedInfoSchema,
    cache: &Cache,
) -> Result<(), MysqlError> {
    // Go `statsReadWriter.LoadNeededHistograms`: one session, one wrapped
    // transaction, for the whole pass.
    pool.call_with_sctx(
        &mut |sctx| {
            for item in tidb_stats_asyncload::ASYNC_LOAD_HISTOGRAM_NEEDED_ITEMS.all_items() {
                let id = item.table_item_id;
                let loaded = if id.is_index {
                    load_needed_index_histograms(sctx, is, cache, id)
                } else {
                    load_needed_column_histograms(sctx, is, cache, id, item.full_load)
                };
                tidb_stats_asyncload::ASYNC_LOAD_HISTOGRAM_NEEDED_ITEMS.delete(id);
                loaded.inspect_err(|error| {
                    stats_sample_logger().error(
                        "load needed histogram failed",
                        &[
                            tidb_logutil::zap_error(error),
                            tidb_log::Field::int("tableID", id.table_id),
                            tidb_log::Field::int("histID", id.id),
                            Field::bool("isIndex", id.is_index),
                            Field::bool("IsSyncLoadFailed", id.is_sync_load_failed),
                            Field::bool("fullLoad", item.full_load),
                        ],
                    );
                })?;
            }
            Ok(())
        },
        &[tidb_stats_handle_util::FLAG_WRAP_TXN],
    )
}

/// The fields every line about one item carries: Go's `tableID`, and
/// `columnID` or `indexID`.
fn item_fields(item: TableItemID) -> [Field; 2] {
    [tidb_log::Field::int("tableID", item.table_id), tidb_log::Field::int(if item.is_index { "indexID" } else { "columnID" }, item.id)]
}

/// Go's line for a table dropped after its load was asked for.
fn table_statistics_missing(item: TableItemID) {
    stats_sample_logger()
        .info("Table statistics item not found, possibly due to table being dropped", &item_fields(item));
}

/// Go `loadNeededColumnHistograms`.
fn load_needed_column_histograms(
    sctx: &dyn StatsSessionContext,
    is: &SessionExtendedInfoSchema,
    cache: &Cache,
    item: TableItemID,
    full_load: bool,
) -> Result<(), SqlExecError> {
    // The internal columns have no statistics.
    if item.id <= 0 {
        return Ok(());
    }
    let Some(statistics) = cache.get(item.table_id) else {
        table_statistics_missing(item);
        return Ok(());
    };
    let Some(table) = is.physical_table_info_by_id(item.table_id) else {
        stats_sample_logger()
            .info("Table information not found, possibly due to table being dropped", &item_fields(item));
        return Ok(());
    };
    // A copy, so that no schema lock is held over the statements.
    let table = table.read().clone();
    let Some(column_info) = table.find_column_by_id(item.id) else {
        stats_sample_logger()
            .info("Column information not found, possibly due to column being dropped", &item_fields(item));
        return Ok(());
    };
    let (_, load_needed, analyzed) = statistics.column_load_needed(item.id, true);
    if !load_needed {
        return Ok(());
    }
    if !analyzed {
        // A fake column, or the load is asked for again and again though the
        // column was never analyzed.
        let empty = tidb_stats::empty_column(item.table_id, table.pk_is_handle, column_info);
        cache.update_table(item.table_id, CopyIntent::ColumnMapWritable, |statistics| {
            statistics.hist_coll.set_column(item.id, empty);
            Ok(())
        });
        return Ok(());
    }
    let (field_type, name) = {
        let column = column_info.read();
        (column.field_type.clone(), column.name.original().to_owned())
    };
    let Some(loaded) = read_item_from_storage(sctx, item.table_id, false, item.id, Some(&field_type), full_load)?
    else {
        stats_sample_logger().warn(HISTOGRAM_NOT_FOUND, &item_fields(item));
        return Ok(());
    };
    let Some(column) = loaded.to_column(item.table_id, &table) else {
        return Ok(());
    };
    // Read again: the statistics may have changed over the statements.
    let updated = cache.update_table(item.table_id, CopyIntent::ColumnMapWritable, |statistics| {
        if column.is_analyzed() {
            statistics.last_analyze_version = statistics.last_analyze_version.max(column.histogram.last_update_version);
            statistics.hist_coll.stats_version = i32::try_from(column.stats_version).unwrap_or(i32::MAX);
        }
        statistics.hist_coll.set_column(item.id, column);
        Ok(())
    });
    if !updated {
        table_statistics_missing(item);
    } else if item.is_sync_load_failed {
        let [table_id, column_id] = item_fields(item);
        stats_logger().warn(
            "Column histogram loaded asynchronously after sync load failure",
            &[table_id, column_id, Field::string("columnName", name)],
        );
    }
    Ok(())
}

/// Go's line for a column or index with no `mysql.stats_histograms` row.
const HISTOGRAM_NOT_FOUND: &str =
    "Histogram not found, possibly due to DDL event is not handled, please consider analyze the table";

/// Go `loadNeededIndexHistograms`: an index is always fully loaded.
fn load_needed_index_histograms(
    sctx: &dyn StatsSessionContext,
    is: &SessionExtendedInfoSchema,
    cache: &Cache,
    item: TableItemID,
) -> Result<(), SqlExecError> {
    let Some(statistics) = cache.get(item.table_id) else {
        table_statistics_missing(item);
        return Ok(());
    };
    if !statistics.index_load_needed(item.id).1 {
        return Ok(());
    }
    let Some(loaded) = read_item_from_storage(sctx, item.table_id, true, item.id, None, true)? else {
        stats_logger().warn(HISTOGRAM_NOT_FOUND, &item_fields(item));
        return Ok(());
    };
    let Some(table) = is.physical_table_info_by_id(item.table_id) else {
        stats_sample_logger()
            .info("Table information not found, possibly due to table being dropped", &item_fields(item));
        return Ok(());
    };
    let Some(index) = loaded.to_index(item.table_id, &table.read()) else {
        stats_sample_logger()
            .info("Index information not found, possibly due to index being dropped", &item_fields(item));
        return Ok(());
    };
    let name = index.info.as_ref().map(|info| info.read().name.original().to_owned()).unwrap_or_default();
    let updated = cache.update_table(item.table_id, CopyIntent::IndexMapWritable, |statistics| {
        if index.is_analyzed() {
            statistics.hist_coll.stats_version = i32::try_from(index.stats_version).unwrap_or(i32::MAX);
            statistics.last_analyze_version = statistics.last_analyze_version.max(index.histogram.last_update_version);
        }
        statistics.hist_coll.set_index(item.id, index);
        Ok(())
    });
    if !updated {
        table_statistics_missing(item);
    } else if item.is_sync_load_failed {
        let [table_id, index_id] = item_fields(item);
        stats_logger().warn(
            "Index histogram loaded asynchronously after sync load failure",
            &[table_id, index_id, Field::string("indexName", name)],
        );
    }
    Ok(())
}

/// Go `statsSyncLoad.readStatsForOneItem` on a statistics session: the
/// item's histogram metadata, and on a full load its buckets, CM sketch and
/// TopN, at high priority. `None` is Go's `errGetHistMeta` (no row), which
/// the caller skips. `column_type` is the column's type for a column item.
///
/// # Errors
///
/// A read that failed.
pub fn read_stats_for_one_item<C: StatsSessionContext + ?Sized>(
    sctx: &C,
    table_id: i64,
    is_index: bool,
    id: i64,
    column_type: Option<&FieldType>,
    full_load: bool,
) -> Result<Option<ClusterStatsItem>, SqlExecError> {
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/statistics/handle/syncload/mockReadStatsForOnePanic");
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/statistics/handle/syncload/mockReadStatsForOneFail")
        .is_some_and(|value| value.bool())
    {
        return Err("gofail ReadStatsForOne error".into());
    }
    read_item_from_storage(sctx, table_id, is_index, id, column_type, full_load)
}

/// The storage reads of [`read_stats_for_one_item`], which the async load
/// (Go `storage.LoadNeededHistograms`) shares without syncload's failpoints.
fn read_item_from_storage<C: StatsSessionContext + ?Sized>(
    sctx: &C,
    table_id: i64,
    is_index: bool,
    id: i64,
    column_type: Option<&FieldType>,
    full_load: bool,
) -> Result<Option<ClusterStatsItem>, SqlExecError> {
    use tidb_stats_handle_storage::read;
    let Some((mut histogram, stats_ver)) =
        read::hist_meta_from_storage_with_high_priority(sctx, table_id, is_index, id, column_type)?
    else {
        return Ok(None);
    };
    let (mut cms, mut topn) = (None, None);
    if full_load {
        let blob = FieldType::new(tidb_datatype::FieldTypeCode::Blob);
        let tp = if is_index { &blob } else { column_type.unwrap_or(&blob) };
        histogram = read::histogram_from_storage_with_priority(
            sctx,
            table_id,
            id,
            tp,
            histogram.ndv,
            is_index,
            histogram.last_update_version,
            histogram.null_count,
            histogram.tot_col_size,
            histogram.correlation,
            tidb_kv::Priority::High,
        )?;
        (cms, topn) =
            read::cm_sketch_and_top_n_from_storage_with_high_priority(sctx, table_id, is_index, id, stats_ver)?;
    }
    // Go: an index with a nonzero `stats_ver`, a column whose
    // `StatsAvailable()`, is loaded (fully or with its payload evicted).
    let available = if is_index {
        stats_ver != 0
    } else {
        stats_ver != 0 || histogram.ndv > 0 || histogram.null_count > 0
    };
    let load_status = match (available, full_load) {
        (false, _) => tidb_stats::StatsLoadedStatus::default(),
        (true, true) => tidb_stats::StatsLoadedStatus::full_load(),
        (true, false) => tidb_stats::StatsLoadedStatus::all_evicted(),
    };
    Ok(Some(ClusterStatsItem {
        id,
        is_index,
        stats_ver,
        flag: 0,
        load_status,
        histogram,
        topn,
        cms,
        fm_sketch: None,
    }))
}
