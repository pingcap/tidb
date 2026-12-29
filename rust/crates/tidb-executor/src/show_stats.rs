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

//! Go `pkg/executor/show_stats.go`: the `SHOW STATS_*` statements,
//! `SHOW HISTOGRAMS_IN_FLIGHT` and `SHOW COLUMN_STATS_USAGE`.
//!
//! Go writes the walk over schemas, tables and partitions out in every
//! fetcher. Here it is written once for each of the two sources Go reads:
//! the table names alone ([`rows_of_non_pseudo_stats`]) and the loaded table
//! infos ([`for_each_physical_table`]).

use std::collections::{BTreeMap, HashMap};

use tidb_datatype::{from_go_time, Datum, FieldTypeCode, SessionTimeZone, Time, TimeType};
use tidb_model::{GoShared, TableInfo, TableItemID};
use tidb_planner_core_base::ShowPredicateExtractor;
use tidb_stats::memory_usage::CacheItemMemoryUsage;
use tidb_stats::{Histogram, Table, TopN};
use tidb_stats_handle::catalog_statistics::CatalogStatistics;
use tidb_stats_handle_lockstats::session_stats_lock;

use crate::show::exec::ShowExec;
use crate::{DriverError, SessionExtendedInfoSchema};

type Rows = Vec<Vec<Datum>>;

/// What every row starts with: the names of the table and its partition. The
/// partition is `""` for a table without partitions and `"global"` for a
/// partitioned table as a whole.
#[derive(Clone, Copy)]
struct RowName<'a> {
    db: &'a str,
    table: &'a str,
    partition: &'a str,
}

impl RowName<'_> {
    fn row(self, rest: impl IntoIterator<Item = Datum>) -> Vec<Datum> {
        [self.db, self.table, self.partition].map(text).into_iter().chain(rest).collect()
    }
}

fn text(value: &str) -> Datum {
    Datum::new_string_datum(value.as_bytes().to_vec())
}

/// Go `(*ShowExec).versionToTime`: `oracle.GetTimeFromTS` answers in the
/// process's local time zone, not in the session's.
fn version_to_time(version: u64) -> Datum {
    chrono::DateTime::from_timestamp_millis(tikv_client::oracle::extract_physical(version))
        .and_then(|instant| {
            Time::new(from_go_time(instant.with_timezone(&chrono::Local)), TimeType::DateTime, 0).ok()
        })
        .map_or(Datum::Null, Datum::Time)
}

/// The physical tables whose statistics Go shows for `table`: itself, unless
/// it is partitioned and pruned statically (it has no global statistics
/// then), and its partitions in the order of their definitions.
fn physical_tables(table: &TableInfo, dynamic_partition_prune: bool) -> Vec<(i64, String)> {
    let Some(partition_info) = table.get_partition_info() else {
        return vec![(table.id, String::new())];
    };
    let mut tables = Vec::new();
    if dynamic_partition_prune {
        tables.push((table.id, "global".to_owned()));
    }
    tables.extend(
        partition_info
            .read()
            .definitions
            .map_visible(|definition| (definition.id, definition.name.original().to_owned())),
    );
    tables
}

/// The filters `fetchShowStatsMeta` and `fetchShowStatsHealthy` apply before
/// they look a table's statistics up: `buildShow`'s name pattern on the
/// database, or the names `PredicatePushDown` gave `STATS_META`.
#[derive(Clone, Copy)]
struct NameFilter<'a>(Option<&'a dyn ShowPredicateExtractor>);

impl NameFilter<'_> {
    fn stats_meta(&self) -> Option<&tidb_planner_core_operator_logicalop::ShowStatsMetaPredicateExtractor> {
        self.0?.as_any().downcast_ref()
    }

    fn admits_schema(&self, lower_name: &str) -> bool {
        let base = self.0.and_then(|extractor| extractor.as_any().downcast_ref());
        crate::show::extractor_admits(base, lower_name, lower_name)
            && self
                .stats_meta()
                .is_none_or(|filters| filters.db.is_empty() || filters.db.contains(lower_name))
    }

    fn admits_table(&self, lower_name: &str) -> bool {
        self.stats_meta()
            .is_none_or(|filters| filters.table.is_empty() || filters.table.contains(lower_name))
    }
}

/// The walk of `fetchShowStatsMeta` and `fetchShowStatsHealthy`: only the
/// partitioned tables' infos are read, and a table without statistics in the
/// cache (`GetNonPseudoPhysicalTableStats`) has no row.
fn rows_of_non_pseudo_stats<S: ShowExec + ?Sized>(
    session: &mut S,
    filter: NameFilter<'_>,
    append_table: impl Fn(RowName<'_>, &Table) -> Option<Vec<Datum>>,
) -> Result<Rows, DriverError> {
    let stats_handle = session.stats_handle();
    let dynamic_partition_prune = session.session_vars().is_dynamic_partition_prune_enabled();
    session.with_catalog_mut(|catalog| {
        let partitioned_tables: HashMap<i64, GoShared<TableInfo>> = catalog
            .list_tables_with_special_attribute(|table| table.get_partition_info().is_some())
            .into_iter()
            .flat_map(|(_, tables)| tables)
            .map(|table| (table.read().id, table.clone()))
            .collect();
        let mut rows = Vec::new();
        for db in catalog.all_schemas() {
            let db = db.read().name.clone();
            if !filter.admits_schema(db.lowercase()) {
                continue;
            }
            for name in catalog.schema_simple_table_infos(db.original()) {
                if !filter.admits_table(name.table_name.lowercase()) {
                    continue;
                }
                let tables = match partitioned_tables.get(&name.table_id) {
                    Some(table) => physical_tables(&table.read(), dynamic_partition_prune),
                    None => vec![(name.table_id, String::new())],
                };
                for (id, partition) in &tables {
                    let row = RowName { db: db.original(), table: name.table_name.original(), partition };
                    rows.extend(
                        stats_handle
                            .table_statistics(*id, || None)
                            .and_then(|statistics| append_table(row, &statistics)),
                    );
                }
            }
        }
        Ok(rows)
    })
}

/// Visits every physical table of the infoschema's table infos, the walk of
/// Go's other fetchers.
fn for_each_physical_table(
    catalog: &SessionExtendedInfoSchema,
    dynamic_partition_prune: bool,
    mut visit: impl FnMut(RowName<'_>, i64, &GoShared<TableInfo>) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    for db in catalog.all_schemas() {
        let db = db.read().name.clone();
        let tables = catalog
            .schema_table_infos(db.original())
            .map_err(|error| DriverError::unsupported(error.to_string()))?;
        for table in tables {
            let name = table.read().name.clone();
            let physical_tables = physical_tables(&table.read(), dynamic_partition_prune);
            for (id, partition) in &physical_tables {
                visit(RowName { db: db.original(), table: name.original(), partition }, *id, &table)?;
            }
        }
    }
    Ok(())
}

/// The rows `append_table` adds for the statistics of every physical table
/// (`GetPhysicalTableStats`); a pseudo table has none.
fn rows_of_stats<S: ShowExec + ?Sized>(
    session: &mut S,
    append_table: impl Fn(&mut Rows, RowName<'_>, &Table) -> Result<(), DriverError>,
) -> Result<Rows, DriverError> {
    let stats_handle = session.stats_handle();
    let dynamic_partition_prune = session.session_vars().is_dynamic_partition_prune_enabled();
    session.with_catalog_mut(|catalog| {
        let mut rows = Vec::new();
        for_each_physical_table(catalog, dynamic_partition_prune, |name, id, _| {
            match catalog.table_statistics_in(&stats_handle, id) {
                Some(statistics) if !statistics.hist_coll.pseudo => append_table(&mut rows, name, &statistics),
                _ => Ok(()),
            }
        })?;
        Ok(rows)
    })
}

/// Go `ShowExec.fetchShowStatsMeta`.
pub(crate) fn fetch_show_stats_meta<S: ShowExec + ?Sized>(
    session: &mut S,
    extractor: Option<&dyn ShowPredicateExtractor>,
) -> Result<Rows, DriverError> {
    rows_of_non_pseudo_stats(session, NameFilter(extractor), append_table_for_stats_meta)
}

/// Go `ShowExec.appendTableForStatsMeta`: a table that was never analyzed has
/// its counts, and NULL for the time of the last ANALYZE.
fn append_table_for_stats_meta(name: RowName<'_>, statistics: &Table) -> Option<Vec<Datum>> {
    if statistics.hist_coll.pseudo {
        return None;
    }
    Some(name.row([
        version_to_time(statistics.version),
        Datum::Int(statistics.hist_coll.modify_count),
        Datum::Int(statistics.hist_coll.realtime_count),
        if statistics.last_analyze_version > 0 {
            version_to_time(statistics.last_analyze_version)
        } else {
            Datum::Null
        },
    ]))
}

/// Go `ShowExec.fetchShowStatsLocked`: the locked physical tables by ID.
pub(crate) fn fetch_show_stats_locked<S: ShowExec + ?Sized>(session: &mut S) -> Result<Rows, DriverError> {
    let dynamic_partition_prune = session.session_vars().is_dynamic_partition_prune_enabled();
    let domain = session.domain_info_schema();
    let mut table_info = BTreeMap::new();
    {
        let catalog = domain.lock().map_err(|_| DriverError::CatalogPoisoned)?;
        for_each_physical_table(&catalog, dynamic_partition_prune, |name, id, _| {
            table_info.insert(id, append_table_for_stats_locked(name));
            Ok(())
        })?;
    }
    // Go `h.Locker().GetLockedTables`: a statistics session reads the locks,
    // outside this session's transaction.
    let context = tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY);
    let rows = session.exec_restricted_sql_with_options(&context, &[], session_stats_lock::SELECT_SQL, &[])?;
    let locked_tables = session_stats_lock::locked_table_ids(&rows);
    table_info.retain(|id, _| locked_tables.contains(id));
    Ok(table_info.into_values().collect())
}

/// Go `ShowExec.appendTableForStatsLocked`.
fn append_table_for_stats_locked(name: RowName<'_>) -> Vec<Datum> {
    name.row([text("locked")])
}

/// Go `ShowExec.fetchShowStatsHistogram`.
pub(crate) fn fetch_show_stats_histogram<S: ShowExec + ?Sized>(session: &mut S) -> Result<Rows, DriverError> {
    rows_of_stats(session, |rows, name, statistics| {
        append_table_for_stats_histograms(rows, name, statistics);
        Ok(())
    })
}

/// Go `ShowExec.appendTableForStatsHistograms`.
fn append_table_for_stats_histograms(rows: &mut Rows, name: RowName<'_>, statistics: &Table) {
    for column in statistics.hist_coll.stable_order_col_slice() {
        let (Some(info), true) = (&column.info, column.is_stats_initialized()) else {
            continue;
        };
        let avg_col_size = tidb_planner_cardinality::row_size::avg_col_size(
            &(&*column).into(),
            statistics.hist_coll.realtime_count,
            false,
        );
        rows.push(histogram_to_row(
            name,
            info.read().name.original(),
            false,
            &column.histogram,
            avg_col_size,
            column.stats_loaded_status.status_to_string(),
            &column.memory_usage(),
        ));
    }
    for index in statistics.hist_coll.stable_order_idx_slice() {
        let (Some(info), true) = (&index.info, index.stats_loaded_status.stats_initialized()) else {
            continue;
        };
        rows.push(histogram_to_row(
            name,
            info.read().name.original(),
            true,
            &index.histogram,
            0.0,
            index.stats_loaded_status.status_to_string(),
            &index.memory_usage(),
        ));
    }
}

/// Go `ShowExec.histogramToRow`.
fn histogram_to_row(
    name: RowName<'_>,
    col_name: &str,
    is_index: bool,
    hist: &Histogram,
    avg_col_size: f64,
    load_status: &str,
    mem_usage: &dyn CacheItemMemoryUsage,
) -> Vec<Datum> {
    name.row([
        text(col_name),
        Datum::Int(i64::from(is_index)),
        version_to_time(hist.last_update_version),
        Datum::Int(hist.ndv),
        Datum::Int(hist.null_count),
        Datum::Real(avg_col_size),
        Datum::Real(hist.correlation),
        text(load_status),
        Datum::Int(mem_usage.total_memory_usage()),
        Datum::Int(mem_usage.hist_mem_usage()),
        Datum::Int(mem_usage.topn_mem_usage()),
        Datum::Int(mem_usage.cms_mem_usage()),
    ])
}

/// The parts of a table's statistics that have a name, columns first, as
/// `appendTableForStatsBuckets` and `appendTableForStatsTopN` visit them:
/// `visit(name, is index, histogram, topN, types of its columns)`.
fn for_each_histogram(
    statistics: &Table,
    mut visit: impl FnMut(&str, bool, &Histogram, Option<&TopN>, &[FieldTypeCode]) -> Result<(), DriverError>,
) -> Result<(), DriverError> {
    let mut col_name_to_type = HashMap::new();
    for column in statistics.hist_coll.stable_order_col_slice() {
        let Some(info) = &column.info else { continue };
        let (name, tp) = {
            let info = info.read();
            (info.name.original().to_owned(), info.field_type.code())
        };
        visit(&name, false, &column.histogram, column.top_n.as_ref(), &[tp])?;
        col_name_to_type.insert(name, tp);
    }
    for index in statistics.hist_coll.stable_order_idx_slice() {
        let Some(info) = &index.info else { continue };
        let info = info.read();
        let idx_column_types: Vec<_> = info
            .columns
            .iter_deref()
            .map(|column| {
                col_name_to_type
                    .get(column.read().name.original())
                    .copied()
                    .unwrap_or(FieldTypeCode::Unspecified)
            })
            .collect();
        visit(info.name.original(), true, &index.histogram, index.top_n.as_ref(), &idx_column_types)?;
    }
    Ok(())
}

/// A bound or value as the statistics print it, in the session's time zone.
fn value_datum(
    zone: &SessionTimeZone,
    value: &Datum,
    idx_cols: usize,
    idx_column_types: &[FieldTypeCode],
) -> Result<Datum, DriverError> {
    tidb_stats::histogram::value_to_string(value, idx_cols, Some(idx_column_types), Some(zone))
        .map(Datum::new_string_datum)
        .map_err(|error| DriverError::Exec(crate::ExecError::internal(error.to_string())))
}

/// Go `ShowExec.fetchShowStatsBuckets`.
pub(crate) fn fetch_show_stats_buckets<S: ShowExec + ?Sized>(session: &mut S) -> Result<Rows, DriverError> {
    let zone = session.session_time_zone();
    rows_of_stats(session, |rows, name, statistics| append_table_for_stats_buckets(rows, name, statistics, &zone))
}

/// Go `ShowExec.appendTableForStatsBuckets`.
fn append_table_for_stats_buckets(
    rows: &mut Rows,
    name: RowName<'_>,
    statistics: &Table,
    zone: &SessionTimeZone,
) -> Result<(), DriverError> {
    for_each_histogram(statistics, |col_name, is_index, hist, _, types| {
        buckets_to_rows(rows, name, col_name, hist, if is_index { types } else { &[] }, zone)
    })
}

/// Go `ShowExec.bucketsToRows`: a column's bounds are its values, an index's
/// are encoded keys of `idx_column_types.len()` parts.
fn buckets_to_rows(
    rows: &mut Rows,
    name: RowName<'_>,
    col_name: &str,
    hist: &Histogram,
    idx_column_types: &[FieldTypeCode],
    zone: &SessionTimeZone,
) -> Result<(), DriverError> {
    let num_of_cols = idx_column_types.len();
    for (id, bucket) in hist.buckets.iter().enumerate() {
        rows.push(name.row([
            text(col_name),
            Datum::Int(i64::from(num_of_cols > 0)),
            Datum::Int(id as i64),
            Datum::Int(bucket.count),
            Datum::Int(bucket.repeat),
            value_datum(zone, &bucket.lower_bound, num_of_cols, idx_column_types)?,
            value_datum(zone, &bucket.upper_bound, num_of_cols, idx_column_types)?,
            Datum::Int(bucket.ndv),
        ]));
    }
    Ok(())
}

/// Go `ShowExec.fetchShowStatsTopN`.
pub(crate) fn fetch_show_stats_top_n<S: ShowExec + ?Sized>(session: &mut S) -> Result<Rows, DriverError> {
    let zone = session.session_time_zone();
    rows_of_stats(session, |rows, name, statistics| append_table_for_stats_top_n(rows, name, statistics, &zone))
}

/// Go `ShowExec.appendTableForStatsTopN`: a column's values are encoded keys
/// of one part.
fn append_table_for_stats_top_n(
    rows: &mut Rows,
    name: RowName<'_>,
    statistics: &Table,
    zone: &SessionTimeZone,
) -> Result<(), DriverError> {
    for_each_histogram(statistics, |col_name, is_index, _, top_n, types| {
        top_n_to_rows(rows, name, col_name, is_index, top_n, types, zone)
    })
}

/// Go `ShowExec.topNToRows`.
fn top_n_to_rows(
    rows: &mut Rows,
    name: RowName<'_>,
    col_name: &str,
    is_index: bool,
    top_n: Option<&TopN>,
    column_types: &[FieldTypeCode],
    zone: &SessionTimeZone,
) -> Result<(), DriverError> {
    for entry in top_n.map_or(&[][..], TopN::entries) {
        let value = Datum::new_bytes_datum(entry.encoded.clone());
        rows.push(name.row([
            text(col_name),
            Datum::Int(i64::from(is_index)),
            value_datum(zone, &value, column_types.len(), column_types)?,
            Datum::Int(entry.count as i64),
        ]));
    }
    Ok(())
}

/// Go `ShowExec.fetchShowStatsHealthy`.
pub(crate) fn fetch_show_stats_healthy<S: ShowExec + ?Sized>(
    session: &mut S,
    extractor: Option<&dyn ShowPredicateExtractor>,
) -> Result<Rows, DriverError> {
    rows_of_non_pseudo_stats(session, NameFilter(extractor), append_table_for_stats_healthy)
}

/// Go `ShowExec.appendTableForStatsHealthy`.
fn append_table_for_stats_healthy(name: RowName<'_>, statistics: &Table) -> Option<Vec<Datum>> {
    let (healthy, ok) = statistics.stats_healthy();
    ok.then(|| name.row([Datum::Int(healthy)]))
}

/// Go `ShowExec.fetchShowHistogramsInFlight`.
pub(crate) fn fetch_show_histograms_in_flight<S: ShowExec + ?Sized>(session: &mut S) -> Result<Rows, DriverError> {
    let stats_handle = session.stats_handle();
    let count = session.with_catalog_mut(|catalog| Ok(catalog.clean_needed_statistics_items(&stats_handle)))?;
    Ok(vec![vec![Datum::Int(count)]])
}

/// Go `ShowExec.fetchShowColumnStatsUsage`. Predicate columns are recorded
/// under the table's ID in static pruning too, so a partitioned table always
/// has its "global" rows.
pub(crate) fn fetch_show_column_stats_usage<S: ShowExec + ?Sized>(session: &mut S) -> Result<Rows, DriverError> {
    let Some(provider) = session.column_stats_usage_provider() else {
        return Ok(Vec::new());
    };
    let col_stats_map = provider
        .load_column_stats_usage(&session.session_time_zone())
        .map_err(DriverError::unsupported)?;
    session.with_catalog_mut(|catalog| {
        let mut rows = Vec::new();
        for_each_physical_table(catalog, true, |name, table_id, table| {
            for column in table.read().columns.iter_deref() {
                let column = column.read();
                let item = TableItemID { table_id, id: column.id, is_index: false, is_sync_load_failed: false };
                if let Some((last_used_at, last_analyzed_at)) = col_stats_map.get(&item) {
                    rows.push(name.row([
                        text(column.name.original()),
                        last_used_at.map_or(Datum::Null, Datum::Time),
                        last_analyzed_at.map_or(Datum::Null, Datum::Time),
                    ]));
                }
            }
            Ok(())
        })?;
        Ok(rows)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const NAME: RowName<'static> = RowName { db: "d", table: "t", partition: "p0" };

    #[test]
    fn a_version_is_shown_in_the_local_time_zone_in_whole_seconds() {
        let shown = version_to_time(tikv_client::oracle::compose_ts(1_700_000_000_123, 0));
        let local = chrono::DateTime::from_timestamp(1_700_000_000, 0).unwrap().with_timezone(&chrono::Local);
        let Datum::Time(shown) = shown else { panic!("{shown:?}") };
        assert_eq!(shown.to_string(), local.format("%Y-%m-%d %H:%M:%S").to_string());
    }

    #[test]
    fn a_table_never_analyzed_has_no_analyze_time_and_a_pseudo_table_no_row() {
        let version = tikv_client::oracle::compose_ts(1_700_000_000_000, 0);
        let mut statistics = Table { version, ..Table::default() };
        statistics.hist_coll.modify_count = 5;
        statistics.hist_coll.realtime_count = 100;

        let row = append_table_for_stats_meta(NAME, &statistics).unwrap();
        assert_eq!(row[..3], ["d", "t", "p0"].map(text));
        assert_eq!(row[3], version_to_time(version));
        assert_eq!(row[4..], [Datum::Int(5), Datum::Int(100), Datum::Null]);
        assert_eq!(append_table_for_stats_healthy(NAME, &statistics).unwrap()[3], Datum::Int(0));

        statistics.last_analyze_version = version;
        assert_eq!(append_table_for_stats_meta(NAME, &statistics).unwrap()[6], version_to_time(version));
        assert_eq!(append_table_for_stats_healthy(NAME, &statistics).unwrap()[3], Datum::Int(95));

        statistics.hist_coll.pseudo = true;
        assert!(append_table_for_stats_meta(NAME, &statistics).is_none());
        assert!(append_table_for_stats_healthy(NAME, &statistics).is_none());
    }
}
