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

//! Go `pkg/ddl/index_auto_presplit.go`: the split points of an index with
//! `PRE_SPLIT_REGIONS = AUTO`, from its leading column's statistics.

use std::collections::HashMap;
use std::time::Duration;

use tidb_datatype::{Datum, FieldTypeCode, SessionTimeZone};
use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_ddl_build::session_pool::AutoPreSplitStatsProvider;
use tidb_gocontext::Context;
use tidb_model::{ColumnInfo, GoShared, IndexInfo, TableInfo};
use tidb_stats::{Histogram, TopN};
use tidb_terror::MysqlError;

/// Go `autoPreSplitConfig`.
pub(crate) struct AutoPreSplitConfig {
    pub(crate) min_table_rows: i64,
    pub(crate) stats_load_timeout: Duration,
    pub(crate) min_stats_healthy: i64,
    pub(crate) boundary_ratio_step: f64,
}

/// Go `autoPreSplitPlanResult`: the sorted split keys, or why there are none.
#[derive(Debug, PartialEq)]
pub(crate) enum AutoPreSplitPlan {
    Planned(Vec<Vec<u8>>),
    Skipped(String),
}

/// Go `autoPreSplitBoundaryCacheEntry`: one leading column's boundary
/// values, why it has none, or why finding them failed. Every index that
/// starts with the column gets the first one's outcome.
#[derive(Clone, Debug)]
pub(crate) enum AutoPreSplitBoundary {
    Ready(Vec<Vec<Datum>>),
    Skipped(String),
    Failed(MysqlError),
}

/// Go `getAutoPreSplitConfig`.
pub(crate) fn get_auto_pre_split_config() -> AutoPreSplitConfig {
    let mut cfg = AutoPreSplitConfig {
        // AUTO is for large tables, where spreading the writes outweighs
        // loading statistics and splitting regions.
        min_table_rows: 1_000_000,
        // One leading column's load; also part of the shared AUTO deadline.
        stats_load_timeout: Duration::from_secs(30),
        // At most about 20% modified rows: stale distributions split badly.
        min_stats_healthy: 80,
        // At most 49 boundaries.
        boundary_ratio_step: 0.02,
    };
    if let Some(min_rows) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockAutoPresplitConfig")
        .and_then(|value| value.as_int())
        .filter(|&min_rows| min_rows > 0)
    {
        cfg.min_table_rows = min_rows;
        cfg.min_stats_healthy = 0;
    }
    if let Some(timeout_ms) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockAutoPresplitStatsLoadTimeout")
        .and_then(|value| value.as_int())
        .filter(|&timeout_ms| timeout_ms > 0)
    {
        cfg.stats_load_timeout = Duration::from_millis(timeout_ms.unsigned_abs());
    }
    cfg
}

fn failed(message: String) -> MysqlError {
    MysqlError::unknown(message)
}

/// What Go's planning functions take along: the statistics, the table and
/// the session's conversion context and time zone.
pub(crate) struct AutoPreSplitPlanner<'a> {
    pub(crate) stats_provider: Option<&'a dyn AutoPreSplitStatsProvider>,
    pub(crate) tbl_info: &'a TableInfo,
    pub(crate) expr_ctx: &'a tidb_sessionctx::StmtContext,
    pub(crate) zone: &'a SessionTimeZone,
    pub(crate) cfg: &'a AutoPreSplitConfig,
}

impl AutoPreSplitPlanner<'_> {
    /// Go `planAutoPreSplitWithCache`.
    pub(crate) fn plan(
        &self,
        ctx: &Context,
        idx_info: &IndexInfo,
        boundary_cache: &mut HashMap<i64, AutoPreSplitBoundary>,
    ) -> Result<AutoPreSplitPlan, DdlPlanError> {
        let (stats, leading_col) = match self.check_auto_pre_split_eligibility(idx_info) {
            Ok(eligible) => eligible,
            Err(reason) => return Ok(AutoPreSplitPlan::Skipped(reason)),
        };
        let boundary = boundary_cache.entry(leading_col.read().id).or_insert_with(|| {
            match self.plan_auto_pre_split_boundaries(ctx, &stats, &leading_col) {
                Ok(boundary) => boundary,
                Err(error) => AutoPreSplitBoundary::Failed(error),
            }
        });
        let rows = match boundary {
            AutoPreSplitBoundary::Ready(rows) => rows,
            AutoPreSplitBoundary::Skipped(reason) => return Ok(AutoPreSplitPlan::Skipped(reason.clone())),
            AutoPreSplitBoundary::Failed(error) => return Err(DdlPlanError::from_mysql_error(error.clone())),
        };
        // Go `buildAutoPreSplitIndexKeys`.
        let mut split_keys =
            crate::index_presplit::get_split_idx_keys_from_value_list(self.tbl_info, idx_info, rows, self.zone)
                .map_err(|error| {
                    DdlPlanError::from_mysql_error(failed(format!("failed to build auto presplit keys: {error}")))
                })?;
        // Go `sortAndDedupeAutoPreSplitKeys`.
        split_keys.retain(|key| !key.is_empty());
        split_keys.sort_unstable();
        split_keys.dedup();
        Ok(AutoPreSplitPlan::Planned(split_keys))
    }

    /// Go `checkAutoPreSplitEligibility`: the table's statistics and the
    /// index's leading column, or why the index is not split.
    fn check_auto_pre_split_eligibility(
        &self,
        idx_info: &IndexInfo,
    ) -> Result<(std::sync::Arc<tidb_stats::Table>, GoShared<ColumnInfo>), String> {
        let refused = |reason: &str| Err(reason.to_owned());
        if self.tbl_info.get_partition_info().is_some() {
            return refused("partitioned table");
        }
        // Column statistics describe the full table, not a partial index's
        // rows.
        if idx_info.has_condition() {
            return refused("partial index");
        }
        let Some(leading_idx_col) = idx_info.columns.get(0) else {
            return refused("index has no columns");
        };

        let stats = self
            .stats_provider
            .and_then(|provider| provider.get_physical_table_stats(self.tbl_info.id, self.tbl_info));
        let Some((stats, healthy)) = stats.and_then(|stats| match stats.stats_healthy() {
            (healthy, true) => Some((stats, healthy)),
            _ => None,
        }) else {
            return refused("stats health unavailable");
        };
        if healthy < self.cfg.min_stats_healthy {
            return Err(format!("stats health {healthy} below threshold {}", self.cfg.min_stats_healthy));
        }
        let row_count = stats.hist_coll.realtime_count;
        if row_count < self.cfg.min_table_rows {
            return Err(format!("row count {row_count} below threshold {}", self.cfg.min_table_rows));
        }

        // Only the leading column: per-column statistics say nothing about a
        // later column under one hot leading value.
        let (offset, length) = {
            let leading_idx_col = leading_idx_col.read();
            (leading_idx_col.offset, leading_idx_col.length)
        };
        let Some(leading_col) = usize::try_from(offset).ok().and_then(|offset| self.tbl_info.columns.get(offset))
        else {
            return refused("leading column not found");
        };
        // A column's TopN keeps the whole value's collation key, which cannot
        // be cut to a prefix index's characters.
        if leading_col.read().field_type.code().is_string() && length != tidb_datatype::UNSPECIFIED_LENGTH {
            return refused("leading string column uses prefix index");
        }
        Ok((stats, leading_col.clone()))
    }

    /// Go `planAutoPreSplitBoundaries`.
    fn plan_auto_pre_split_boundaries(
        &self,
        ctx: &Context,
        stats: &tidb_stats::Table,
        leading_col: &GoShared<ColumnInfo>,
    ) -> Result<AutoPreSplitBoundary, MysqlError> {
        let skipped = |reason: &str| Ok(AutoPreSplitBoundary::Skipped(reason.to_owned()));
        let (cached, load_needed, has_analyzed) = stats.column_load_needed(leading_col.read().id, true);
        if !has_analyzed {
            return skipped("leading column stats missing or not analyzed");
        }
        let loaded;
        let column: Option<&tidb_stats::Column> = if load_needed {
            let provider = self.stats_provider.expect("the statistics came from it");
            let (load_ctx, _cancel) = Context::with_timeout(ctx, self.cfg.stats_load_timeout);
            loaded = provider
                .read_column_distribution_stats(&load_ctx, self.tbl_info.id, leading_col)
                .map_err(|error| {
                    failed(format!("failed to read leading column statistics from storage: {}", error.message))
                })?;
            loaded.as_ref()
        } else {
            cached.as_deref()
        };
        let Some(column) = column else {
            return skipped("leading column stats metadata missing");
        };
        if column.stats_version != tidb_stats::stats_version::VERSION_2 {
            return Ok(AutoPreSplitBoundary::Skipped(format!(
                "leading column stats version {} is not Analyze V2",
                column.stats_version
            )));
        }
        let null_count = column.histogram.null_count;
        if null_count < 0 {
            return Err(failed(format!("leading column statistics have negative null count {null_count}")));
        }

        let leading_col = leading_col.read();
        let mut values = Vec::new();
        if null_count > 0 {
            values.push(self.new_value(Datum::Null, null_count.unsigned_abs(), &leading_col).map_err(|error| {
                failed(format!("failed to build NullCount auto pre-split value: {error}"))
            })?);
        }
        if let Some(top_n) = &column.top_n {
            values.extend(self.build_auto_pre_split_top_n_values(top_n, &leading_col).map_err(|error| {
                failed(format!("failed to build TopN auto pre-split values: {error}"))
            })?);
        }
        values.extend(self.build_auto_pre_split_histogram_values(&column.histogram, &leading_col).map_err(|error| {
            failed(format!("failed to build Histogram auto pre-split values: {error}"))
        })?);

        let (values, total_count) = merge_auto_pre_split_values(values);
        if total_count == 0 {
            return skipped("no usable leading column distribution");
        }
        let rows = sample_auto_pre_split_values(values, total_count, self.cfg.boundary_ratio_step);
        if rows.is_empty() {
            return skipped("no internal distribution boundary");
        }
        Ok(AutoPreSplitBoundary::Ready(rows))
    }

    /// Go `newAutoPreSplitValue`.
    fn new_value(&self, value: Datum, count: u64, col_info: &ColumnInfo) -> Result<AutoPreSplitValue, String> {
        let value = self.normalize_auto_pre_split_datum(value, col_info)?;
        let encoded = tidb_codec::Encoder::new(tidb_datatype::new_collation_enabled())
            .encode_key_in_timezone(self.zone, std::slice::from_ref(&value))
            .map_err(|error| error.to_string())?;
        Ok(AutoPreSplitValue { value, encoded, count })
    }

    /// Go `normalizeAutoPreSplitDatum`: the value in the column's type. A
    /// string's statistics are already its comparison bytes, which the index
    /// key must not collate again.
    fn normalize_auto_pre_split_datum(&self, value: Datum, col_info: &ColumnInfo) -> Result<Datum, String> {
        if matches!(value, Datum::Null)
            || (col_info.field_type.code().is_string() && matches!(value, Datum::Bytes(_)))
        {
            return Ok(value);
        }
        let zone = tidb_exprctx::Columns::time_zone(self.expr_ctx);
        let context = tidb_datatype::ConversionContext::without_warnings(tidb_exprctx::Columns::type_flags(self.expr_ctx), &zone);
        let converted =
            value.convert_to_in_context(&col_info.field_type, &context, &zone).map_err(|error| error.to_string())?;
        match converted.error {
            Some(error) => Err(error.to_sql_error().message),
            None => Ok(converted.value),
        }
    }

    /// Go `buildAutoPreSplitTopNValues`.
    fn build_auto_pre_split_top_n_values(&self, top_n: &TopN, col_info: &ColumnInfo) -> Result<Vec<AutoPreSplitValue>, String> {
        let field_type = &col_info.field_type;
        top_n
            .entries()
            .iter()
            .map(|item| {
                let datum =
                    tidb_stats::cmsketch_util::decode_column_top_n_value(&item.encoded, field_type, Some(self.zone))
                        .map_err(|error| error.to_string())?;
                if field_type.code().is_string() && !matches!(datum, Datum::Bytes(_)) {
                    return Err(format!("unexpected string TopN datum kind {}", datum.kind() as u8));
                }
                self.new_value(datum, item.count, col_info)
            })
            .collect()
    }

    /// Go `buildAutoPreSplitHistogramValues`: each bucket's upper bound with
    /// the bucket's own row count.
    fn build_auto_pre_split_histogram_values(
        &self,
        histogram: &Histogram,
        col_info: &ColumnInfo,
    ) -> Result<Vec<AutoPreSplitValue>, String> {
        let mut values = Vec::with_capacity(histogram.len());
        let mut previous = 0;
        for (i, bucket) in histogram.buckets.iter().enumerate() {
            if bucket.count < previous {
                return Err(format!(
                    "histogram bucket {i} cumulative count {} is below previous count {previous}",
                    bucket.count
                ));
            }
            let delta = bucket.count - previous;
            previous = bucket.count;
            if delta == 0 {
                continue;
            }
            let mut upper = histogram.upper_to_datum(i);
            if col_info.field_type.code().is_string() {
                // A string's bound is its comparison bytes.
                upper = Datum::Bytes(upper.as_raw_bytes().map(<[u8]>::to_vec).unwrap_or_default());
            }
            if col_info.field_type.code() == FieldTypeCode::Timestamp {
                // The bounds are in UTC; the index key takes the session's
                // time zone, as the TopN's decoding gives it.
                if let Datum::Time(time) = &mut upper {
                    time.convert_time_zone(&chrono::Utc, self.zone).map_err(|error| error.to_string())?;
                }
            }
            values.push(self.new_value(upper, delta.unsigned_abs(), col_info)?);
        }
        Ok(values)
    }
}

/// Go `autoPreSplitValue`: a value, its key encoding and how many rows it
/// stands for.
pub(crate) struct AutoPreSplitValue {
    pub(crate) value: Datum,
    pub(crate) encoded: Vec<u8>,
    pub(crate) count: u64,
}

/// Go `mergeAutoPreSplitValues`: the values in key order, equal ones as one.
fn merge_auto_pre_split_values(mut values: Vec<AutoPreSplitValue>) -> (Vec<AutoPreSplitValue>, u64) {
    values.retain(|value| value.count > 0);
    values.sort_by(|a, b| a.encoded.cmp(&b.encoded));
    let total = values.iter().map(|value| value.count).sum();
    values.dedup_by(|value, kept| {
        let same = value.encoded == kept.encoded;
        if same {
            kept.count += value.count;
        }
        same
    });
    (values, total)
}

/// Go `sampleAutoPreSplitValues`: the values at each step of the cumulative
/// distribution, without its end. A value that crosses several steps comes
/// once.
fn sample_auto_pre_split_values(
    values: Vec<AutoPreSplitValue>,
    total_count: u64,
    boundary_ratio_step: f64,
) -> Vec<Vec<Datum>> {
    let mut next_threshold_index = 1_i64;
    let mut cumulative = 0_u64;
    let mut rows = Vec::new();
    for value in values {
        cumulative += value.count;
        let next_threshold = next_threshold_index as f64 * boundary_ratio_step;
        if next_threshold >= 1.0 {
            break;
        }
        let cumulative_ratio = cumulative as f64 / total_count as f64;
        if cumulative_ratio < next_threshold {
            continue;
        }
        rows.push(vec![value.value]);
        let crossed_thresholds = (cumulative_ratio / boundary_ratio_step).floor() as i64;
        next_threshold_index = (next_threshold_index + 1).max(crossed_thresholds + 1);
    }
    rows
}

#[cfg(test)]
mod tests;
