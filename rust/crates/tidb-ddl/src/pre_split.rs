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

//! Go `preSplitAndScatter` (`pkg/ddl/executor.go`) and the region splits it
//! runs (`pkg/ddl/split_region.go`): after a CREATE TABLE commits, a node
//! with `split-table` on cuts the new table's regions -- its record range
//! (and each partition's), and with `SHARD_ROW_ID_BITS` / `AUTO_RANDOM` plus
//! `PRE_SPLIT_REGIONS` the shard ranges and index ranges too.
//!
//! Failures are logged and swallowed, as Go's are: TiKV splits the table on
//! its own later.

use tidb_tablecodec::table_key::{
    encode_row_key_with_handle, encode_table_index_prefix, gen_table_prefix, RecordHandle,
};
use tidb_logutil::zap_error;
use std::time::Duration;

use tidb_gocontext::Context;
use tidb_kv::region_map::RegionStore;
use tidb_log::{Field, Value};
use tidb_model::TableInfo;

/// Go `GlobalScatterGroupID`.
const GLOBAL_SCATTER_GROUP_ID: i64 = -1;
/// Go `getScatterConfig`: whether to scatter, and the scatter group.
fn scatter_config(scope: &str, table_id: i64) -> (bool, i64) {
    match scope {
        "table" => (true, table_id),
        "global" => (true, GLOBAL_SCATTER_GROUP_ID),
        _ => (false, table_id),
    }
}

/// Go `shardingBits`.
fn sharding_bits(table: &TableInfo) -> u64 {
    if table.shard_row_id_bits > 0 {
        table.shard_row_id_bits
    } else {
        table.auto_random_bits
    }
}

/// Go's "pre split some table (index) regions failed" lines.
fn log_pre_split_failure(msg: &str, table: &TableInfo, region_count: usize, error: &str) {
    tidb_ddl_logutil::ddl_logger().warn(
        msg,
        &[
            Field::new("table", Value::Str(table.name.original().to_owned())),
            Field::new("successful region count", Value::I64(region_count as i64)),
            zap_error(error),
        ],
    );
}

/// Go `preSplitAndScatterTable`: [`pre_split_and_scatter`] over every
/// partition of the table. `scatter_scope` is the session's
/// `tidb_scatter_region`.
pub fn pre_split_and_scatter_table(
    store: &std::sync::Arc<dyn RegionStore>,
    table: &TableInfo,
    scatter_scope: &str,
    session_zone: &tidb_datatype::SessionTimeZone,
    timeout: Duration,
) {
    let partitions: Vec<i64> = table
        .get_partition_info()
        .map(|info| {
            info.read()
                .definitions
                .snapshot()
                .iter()
                .map(|definition| definition.id)
                .collect()
        })
        .unwrap_or_default();
    pre_split_and_scatter(store, table, &partitions, scatter_scope, session_zone, timeout);
}

/// Go `preSplitAndScatter(w.sess.Context, jobCtx.store, tblInfo, ...)` of a
/// DDL worker: the scatter scope is the one the job carries (`ScatterOff`
/// when unset); `partitions` are the job's new ones, every one when `None`.
pub(crate) fn pre_split_and_scatter_by_job(
    store: Option<&std::sync::Arc<dyn RegionStore>>,
    job: &tidb_model::Job,
    table: &TableInfo,
    partitions: Option<&[i64]>,
) {
    let Some(store) = store else {
        return;
    };
    let scatter_scope = job
        .get_system_var(tidb_vardef::tidb_vars::TIDB_SCATTER_REGION)
        .map(|scope| scope.to_utf8_lossy_go())
        .unwrap_or_default();
    let zone = tidb_timeutil::system_location().into();
    match partitions {
        Some(partitions) => pre_split_and_scatter(store, table, partitions, &scatter_scope, &zone, SPLIT_REGION_TIMEOUT),
        None => pre_split_and_scatter_table(store, table, &scatter_scope, &zone, SPLIT_REGION_TIMEOUT),
    }
}

/// Go `preSplitAndScatter`: the table's regions, or only the given
/// partitions' when there are any.
/// `session_zone` is the session's zone (Go `ctx.GetSessionVars().Location()`),
/// in which a split policy stored without its own zone is applied; `timeout`
/// is its `GetSplitRegionTimeout()`.
pub fn pre_split_and_scatter(
    store: &std::sync::Arc<dyn RegionStore>,
    table: &TableInfo,
    partitions: &[i64],
    scatter_scope: &str,
    session_zone: &tidb_datatype::SessionTimeZone,
    timeout: Duration,
) {
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/preSplitAndScatter", &mut scatter_scope.to_owned());
    if table.temp_table_type != tidb_model::TempTableType::NONE {
        return;
    }
    let has_region_split_config = has_explicit_region_split_config(table);
    // split-table controls only implicit table-boundary splitting.
    // PRE_SPLIT_REGIONS takes precedence.
    if crate::ENABLE_SPLIT_TABLE_REGION.load(std::sync::atomic::Ordering::Relaxed) == 0 && !has_region_split_config {
        return;
    }
    let pre_split = {
        let (store, table) = (std::sync::Arc::clone(store), table.clone());
        let (partitions, scope, zone) = (partitions.to_vec(), scatter_scope.to_owned(), session_zone.clone());
        move || {
            if partitions.is_empty() {
                split_table_region(&*store, &table, &scope, &zone, timeout);
            } else {
                split_partition_table_region(&*store, &table, &partitions, &scope, &zone, timeout);
            }
        }
    };
    if scatter_scope != SCATTER_OFF {
        pre_split();
    } else {
        // Go `go preSplit()`.
        drop(tidb_goruntime::goroutine::go(pre_split).expect("start the region pre-split"));
    }
}

/// Go `vardef.ScatterOff`.
const SCATTER_OFF: &str = "";

/// Go `vardef.ScatterTable`.
pub(crate) const SCATTER_TABLE: &str = "table";

/// Go `hasSplitPolicies`.
fn has_split_policies(table: &TableInfo) -> bool {
    table.table_split_policy.is_some()
        || table.indices.iter_deref().any(|index| index.read().region_split_policy.is_some())
}

/// Go `hasExplicitRegionSplitConfig`.
fn has_explicit_region_split_config(table: &TableInfo) -> bool {
    has_split_policies(table) || (sharding_bits(table) > 0 && table.pre_split_regions > 0)
}

/// Go `GetSplitRegionTimeout` of a session that keeps the default
/// `tidb_wait_split_region_timeout`: a DDL worker's, the bootstrap's.
pub const SPLIT_REGION_TIMEOUT: Duration =
    Duration::from_secs(tidb_vardef::defaults::DEF_WAIT_SPLIT_REGION_TIMEOUT.unsigned_abs());

/// Go `context.WithTimeout(context.Background(), GetSplitRegionTimeout())`
/// with `kv.InternalTxnDDL` as its request source.
fn split_context(timeout: Duration) -> Context {
    let (ctx, _cancel) = Context::with_timeout(&Context::background(), timeout);
    tidb_kv::with_internal_source_type(&ctx, tidb_kv::INTERNAL_TXN_DDL)
}

/// Go `splitTableRegion`.
fn split_table_region(
    store: &dyn RegionStore,
    table: &TableInfo,
    scope: &str,
    session_zone: &tidb_datatype::SessionTimeZone,
    timeout: Duration,
) {
    let ctx = split_context(timeout);
    let region_ids = if has_split_policies(table) {
        let policies = prepare_split_policies_for_table(session_zone, table);
        apply_split_policies_for_table(&ctx, store, table, table.id, scope, &policies)
    } else if has_explicit_region_split_config(table) {
        pre_split_physical_table_by_shard_row_id(&ctx, store, table, table.id, scope)
    } else {
        vec![split_record_region(&ctx, store, table, table.id, scope)]
    };
    if !scope.is_empty() {
        wait_scatter_region_finish(&ctx, store, &region_ids);
    }
}

/// Go `splitPartitionTableRegion`.
pub(crate) fn split_partition_table_region(
    store: &dyn RegionStore,
    table: &TableInfo,
    partitions: &[i64],
    scope: &str,
    session_zone: &tidb_datatype::SessionTimeZone,
    timeout: Duration,
) {
    let ctx = split_context(timeout);
    let mut region_ids = Vec::new();
    if has_split_policies(table) {
        let policies = prepare_split_policies_for_table(session_zone, table);
        region_ids.extend(apply_split_policies_for_table(&ctx, store, table, table.id, scope, &policies));
        for &partition in partitions {
            region_ids.extend(apply_split_policies_for_table(&ctx, store, table, partition, scope, &policies));
        }
    } else if has_explicit_region_split_config(table) {
        let (scatter, scatter_group_id) = scatter_config(scope, table.id);
        // Try to split global index region here.
        region_ids.extend(split_index_region(store, table, scatter, table.id, scatter_group_id));
        for &partition in partitions {
            region_ids.extend(pre_split_physical_table_by_shard_row_id(
                &ctx, store, table, partition, scope,
            ));
        }
    } else {
        for &partition in partitions {
            region_ids.push(split_record_region(&ctx, store, table, partition, scope));
        }
    }
    if !scope.is_empty() {
        wait_scatter_region_finish(&ctx, store, &region_ids);
    }
}

/// Go `preparedSplitPolicy`: a policy's bounds converted in its zone.
struct PreparedSplitPolicy {
    zone: tidb_datatype::SessionTimeZone,
    lower: Vec<tidb_datatype::Datum>,
    upper: Vec<tidb_datatype::Datum>,
    regions: usize,
}

/// Go `preparedSplitPolicies`.
#[derive(Default)]
struct PreparedSplitPolicies {
    table: Option<PreparedSplitPolicy>,
    indexes: Vec<(tidb_model::GoShared<tidb_model::IndexInfo>, PreparedSplitPolicy)>,
}

/// Go `prepareSplitPolicy`.
fn prepare_split_policy(
    session_zone: &tidb_datatype::SessionTimeZone,
    policy: &tidb_model::RegionSplitPolicy,
    bound_cols: &[tidb_model::GoShared<tidb_model::ColumnInfo>],
) -> Result<PreparedSplitPolicy, String> {
    use tidb_ddl_build::split_region::{parse_values_to_datums, split_policy_apply_zone};
    let zone = split_policy_apply_zone(session_zone, &policy.time_zone)
        .map_err(|error| format!("resolve time zone: {}", error.message))?;
    let lower = parse_values_to_datums(&zone, &policy.lower.snapshot(), bound_cols)
        .map_err(|error| format!("parse lower bound: {}", error.message))?;
    let upper = parse_values_to_datums(&zone, &policy.upper.snapshot(), bound_cols)
        .map_err(|error| format!("parse upper bound: {}", error.message))?;
    Ok(PreparedSplitPolicy { zone, lower, upper, regions: policy.regions as usize })
}

/// Go `prepareTableSplitPolicy`: the handle columns' bounds, neither NULL.
fn prepare_table_split_policy(
    session_zone: &tidb_datatype::SessionTimeZone,
    table: &TableInfo,
    policy: &tidb_model::RegionSplitPolicy,
) -> Result<PreparedSplitPolicy, String> {
    use tidb_ddl_build::split_region::check_split_policy_bounds_not_null;
    let bound_cols = tidb_util_regionsplit::get_handle_column_infos(table);
    let prepared = prepare_split_policy(session_zone, policy, &bound_cols)?;
    check_split_policy_bounds_not_null(&prepared.lower, &bound_cols).map_err(|error| error.message)?;
    check_split_policy_bounds_not_null(&prepared.upper, &bound_cols).map_err(|error| error.message)?;
    Ok(prepared)
}

/// Go `prepareSplitPoliciesForTable`: each policy prepared; one an older
/// TiDB stored with a zone or bound no longer valid is logged and skipped.
fn prepare_split_policies_for_table(
    session_zone: &tidb_datatype::SessionTimeZone,
    table: &TableInfo,
) -> PreparedSplitPolicies {
    let mut prepared = PreparedSplitPolicies::default();
    if let Some(policy) = &table.table_split_policy {
        let policy = policy.read();
        match prepare_table_split_policy(session_zone, table, &policy) {
            Ok(values) => prepared.table = Some(values),
            Err(error) => tidb_ddl_logutil::ddl_logger().warn(
                "failed to prepare table split policy",
                &[
                    Field::new("table", Value::Str(table.name.original().to_owned())),
                    Field::new("timeZone", Value::Str(policy.time_zone.clone())),
                    zap_error(&error),
                ],
            ),
        }
    }
    for index in table.indices.iter_deref() {
        let (policy, primary) = {
            let read = index.read();
            (read.region_split_policy.as_ref().map(|policy| policy.read().clone()), read.primary)
        };
        let Some(policy) = policy else {
            continue;
        };
        if table.has_clustered_index() && primary {
            continue;
        }
        let bound_cols = tidb_ddl_build::split_region::split_policy_index_columns(table, &index.read());
        match prepare_split_policy(session_zone, &policy, &bound_cols) {
            Ok(values) => prepared.indexes.push((index.clone(), values)),
            Err(error) => tidb_ddl_logutil::ddl_logger().warn(
                "failed to prepare index split policy",
                &[
                    Field::new("table", Value::Str(table.name.original().to_owned())),
                    Field::new("index", Value::Str(index.read().name.original().to_owned())),
                    Field::new("timeZone", Value::Str(policy.time_zone.clone())),
                    zap_error(&error),
                ],
            ),
        }
    }
    prepared
}

/// Go `applySplitPoliciesForTable`: the table policy over the record range
/// of a physical table (a partition's, not a partitioned table's logical
/// one), then each index policy over its own physical table (a global
/// index's on the logical table).
fn apply_split_policies_for_table(
    ctx: &Context,
    store: &dyn RegionStore,
    table: &TableInfo,
    physical_id: i64,
    scope: &str,
    policies: &PreparedSplitPolicies,
) -> Vec<u64> {
    let mut region_ids = Vec::new();
    let (scatter, scatter_group_id) = scatter_config(scope, table.id);
    let partitioned = table.get_partition_info().is_some();
    let split_range_error = &*tidb_dbterror::ERR_INVALID_SPLIT_REGION_RANGES;
    if let Some(policy) = policies.table.as_ref().filter(|_| !partitioned || physical_id != table.id) {
        let keys = tidb_util_regionsplit::build_handle_cols_for_split(table).and_then(|handle_cols| {
            tidb_util_regionsplit::get_split_table_keys(
                &policy.zone,
                table,
                &handle_cols,
                physical_id,
                &policy.lower,
                &policy.upper,
                policy.regions,
                Vec::new(),
                split_range_error,
            )
        });
        match keys {
            Err(error) => tidb_ddl_logutil::ddl_logger().warn(
                "failed to generate split keys for table policy",
                &[
                    Field::new("table", Value::Str(table.name.original().to_owned())),
                    zap_error(&error.message),
                ],
            ),
            Ok(keys) => {
                let (ids, error) = store.split_regions(ctx, keys, scatter, Some(scatter_group_id));
                match error {
                    Some(error) => tidb_ddl_logutil::ddl_logger()
                        .warn("split regions failed", &[zap_error(&error)]),
                    None => region_ids = ids,
                }
            }
        }
    }
    for (index, policy) in &policies.indexes {
        let global = index.read().global;
        if partitioned && ((global && table.id != physical_id) || (!global && table.id == physical_id)) {
            continue;
        }
        let keys = tidb_util_regionsplit::get_split_index_keys(
            &policy.zone,
            table,
            index,
            physical_id,
            &policy.lower,
            &policy.upper,
            policy.regions,
            Vec::new(),
            split_range_error,
        );
        let keys = match keys {
            Ok(keys) => keys,
            Err(error) => {
                tidb_ddl_logutil::ddl_logger().warn(
                    "failed to generate split keys for index policy",
                    &[
                        Field::new("table", Value::Str(table.name.original().to_owned())),
                        Field::new("index", Value::Str(index.read().name.original().to_owned())),
                        zap_error(&error.message),
                    ],
                );
                continue;
            }
        };
        let (ids, error) = store.split_regions(ctx, keys, scatter, Some(scatter_group_id));
        if let Some(error) = error {
            tidb_ddl_logutil::ddl_logger().warn("split regions failed", &[zap_error(&error)]);
            continue;
        }
        region_ids.extend(ids);
    }
    region_ids
}

/// Go `preSplitPhysicalTableByShardRowID`: `2^PRE_SPLIT_REGIONS` record
/// regions over the shard bits, then the index regions.
fn pre_split_physical_table_by_shard_row_id(
    ctx: &Context,
    store: &dyn RegionStore,
    table: &TableInfo,
    physical_id: i64,
    scope: &str,
) -> Vec<u64> {
    // Go `autoid.NewShardIDFormat` over the primary key's type (or BIGINT).
    let unsigned = table.get_pk_col_info().is_some_and(|column| {
        tidb_mysql::has_unsigned_flag(column.read().get_flag() as usize)
    });
    let shard_bits = sharding_bits(table);
    let format = tidb_autoid::shard_id_format::ShardIdFormat::new(unsigned, shard_bits, table.auto_random_range_bits);
    let step = 1_i64 << (shard_bits - table.pre_split_regions);
    let max = 1_i64 << shard_bits;
    let mut keys = vec![gen_table_prefix(physical_id)];
    let mut shard = step;
    while shard < max {
        let record_id = shard << format.incremental_bits;
        keys.push(encode_row_key_with_handle(
            physical_id,
            &RecordHandle::Int(record_id),
        ));
        shard += step;
    }
    let (scatter, scatter_group_id) = scatter_config(scope, table.id);
    let (mut region_ids, error) = store.split_regions(ctx, keys, scatter, Some(scatter_group_id));
    if let Some(error) = error {
        log_pre_split_failure(
            "pre split some table regions failed",
            table,
            region_ids.len(),
            &error,
        );
    }
    region_ids.extend(split_index_region(store, table, scatter, physical_id, scatter_group_id));
    region_ids
}

/// Go `SplitRecordRegion`: one split at the physical table's prefix; the
/// region id when exactly one was created, else 0.
fn split_record_region(
    ctx: &Context,
    store: &dyn RegionStore,
    table: &TableInfo,
    physical_id: i64,
    scope: &str,
) -> u64 {
    let (scatter, table_id) = scatter_config(scope, table.id);
    let (region_ids, error) =
        store.split_regions(ctx, vec![gen_table_prefix(physical_id)], scatter, Some(table_id));
    if let Some(error) = error {
        // It will be automatically split by TiKV later.
        tidb_ddl_logutil::ddl_logger().warn("split table region failed", &[zap_error(&error)]);
    }
    match region_ids.as_slice() {
        [region_id] => *region_id,
        _ => 0,
    }
}

/// Go `splitIndexRegion`: one split past each index's range (at a global
/// index's own prefix), for the indexes stored under `physical_id`, in the
/// scope's scatter group (524b942f909).
fn split_index_region(
    store: &dyn RegionStore,
    table: &TableInfo,
    scatter: bool,
    physical_id: i64,
    scatter_group_id: i64,
) -> Vec<u64> {
    let partitioned = table.get_partition_info().is_some();
    let mut keys = Vec::new();
    for index in table.indices.iter_deref() {
        let index = index.read();
        if partitioned
            && ((index.global && table.id != physical_id)
                || (!index.global && table.id == physical_id))
        {
            continue;
        }
        let id = if index.global { index.id } else { index.id + 1 };
        keys.push(encode_table_index_prefix(physical_id, id));
    }
    let (region_ids, error) = store.split_regions(&Context::background(), keys, scatter, Some(scatter_group_id));
    if let Some(error) = error {
        log_pre_split_failure(
            "pre split some table index regions failed",
            table,
            region_ids.len(),
            &error,
        );
    }
    region_ids
}

/// Go `WaitScatterRegionFinish`: waits for each region in turn, giving up at
/// the first failure that is not PD's.
fn wait_scatter_region_finish(ctx: &Context, store: &dyn RegionStore, region_ids: &[u64]) {
    for &region_id in region_ids {
        if let Err(error) = store.wait_scatter_region_finish(ctx, region_id, 0) {
            tidb_ddl_logutil::ddl_logger().warn(
                "wait scatter region failed",
                &[
                    Field::new("regionID", Value::U64(region_id)),
                    zap_error(&error),
                ],
            );
            break;
        }
    }
}

/// Go's bootstrap splits on a store with `split-table` on: `InitDDLTables`'
/// `createAndSplitTables` cuts each DDL table version group's prefixes in
/// one split (no scatter, the global scatter group), then every `mysql.*`
/// table's `CREATE TABLE` pre-splits its record range
/// (`preSplitAndScatterTable` with no scatter). `splits` names the ids the
/// bootstrap gave its tables ([`tidb_session::mysql_bootstrap::BootstrapSplits`]).
pub fn split_bootstrap_tables(
    store: &dyn RegionStore,
    splits: &BootstrapSplits,
) {
    for group in &splits.global_batches {
        let keys = group.iter().map(|id| gen_table_prefix(*id)).collect();
        let (ctx, _cancel) = Context::with_timeout(&Context::background(), SPLIT_REGION_TIMEOUT);
        let (_, error) = store.split_regions(&ctx, keys, false, Some(GLOBAL_SCATTER_GROUP_ID));
        // Go `splitAndScatterTable`.
        if let Some(error) = error {
            tidb_logutil::bg_logger().warn("split table region failed", &[zap_error(&error)]);
        }
    }
    for id in &splits.table_ids {
        let (_, error) = store.split_regions(&split_context(SPLIT_REGION_TIMEOUT), vec![gen_table_prefix(*id)], false, Some(*id));
        // Go's `CREATE TABLE` runs `SplitRecordRegion`.
        if let Some(error) = error {
            tidb_ddl_logutil::ddl_logger().warn("split table region failed", &[zap_error(&error)]);
        }
    }
}

/// The region splits a bootstrap owes its new tables once they are committed
/// (Go's `splitAndScatterTable` in `InitDDLTables`, and the pre-split of every
/// `CREATE TABLE`). The ids are the ones this bootstrap actually gave its
/// tables, whichever layout it chose.
#[derive(Clone, Debug, Default)]
pub struct BootstrapSplits {
    /// Tables Go writes straight into meta and cuts in one split per batch
    /// (`createAndSplitTables`, no scatter): the next-gen layout's `mysql.*`
    /// tables, then one batch per DDL-table version group this bootstrap
    /// created, in version order.
    pub global_batches: Vec<Vec<i64>>,
    /// The tables a `CREATE TABLE` job created, in creation order; each cuts
    /// its own record range (`preSplitAndScatterTable`).
    pub table_ids: Vec<i64>,
}

#[cfg(test)]
mod tests {
    use tidb_goruntime::sync::Mutex;

    use tidb_tablecodec::table_key::{decode_key_head, decode_table_id, KeyHead};

    use super::*;

    #[derive(Debug, Default)]
    struct FakeSplitStore {
        calls: Mutex<Vec<(Vec<Vec<u8>>, bool, Option<i64>)>>,
    }

    impl RegionStore for FakeSplitStore {
        fn split_regions(&self, _: &tidb_gocontext::Context, keys: Vec<Vec<u8>>, scatter: bool, table_id: Option<i64>) -> (Vec<u64>, Option<String>) {
            self.calls.lock().unwrap().push((keys, scatter, table_id));
            (Vec::new(), None)
        }
        fn wait_scatter_region_finish(&self, _: &tidb_gocontext::Context, _: u64, _: i64) -> Result<(), String> {
            Ok(())
        }
        fn check_region_in_scattering(&self, _: u64) -> Result<bool, String> {
            Ok(false)
        }
        fn load_regions_in_key_range(&self, _: &[u8], _: &[u8]) -> Result<Vec<tidb_kv::region_map::RegionMeta>, String> {
            Ok(Vec::new())
        }
    }

    /// Go `preSplitAndScatter`: `go preSplit()` when nothing is scattered, so
    /// the statement does not wait for the splits; in place otherwise.
    #[test]
    fn a_pre_split_that_scatters_nothing_runs_in_the_background() {
        #[derive(Debug)]
        struct SlowStore {
            split: Mutex<std::sync::mpsc::Receiver<()>>,
            done: std::sync::mpsc::Sender<bool>,
        }
        impl RegionStore for SlowStore {
            fn split_regions(&self, _: &tidb_gocontext::Context, _: Vec<Vec<u8>>, scatter: bool, _: Option<i64>) -> (Vec<u64>, Option<String>) {
                // Waits until the test lets every split go on.
                let _ = self.split.lock().unwrap().recv();
                self.done.send(scatter).unwrap();
                (Vec::new(), None)
            }
            fn wait_scatter_region_finish(&self, _: &tidb_gocontext::Context, _: u64, _: i64) -> Result<(), String> {
                Ok(())
            }
            fn check_region_in_scattering(&self, _: u64) -> Result<bool, String> {
                Ok(false)
            }
            fn load_regions_in_key_range(&self, _: &[u8], _: &[u8]) -> Result<Vec<tidb_kv::region_map::RegionMeta>, String> {
                Ok(Vec::new())
            }
        }
        let (table, _) =
            build_split_policy_test_table_info("create table t (a int) shard_row_id_bits = 2 pre_split_regions = 2");
        let (allow, split) = std::sync::mpsc::channel::<()>();
        let (done, finished) = std::sync::mpsc::channel();
        let store: std::sync::Arc<dyn RegionStore> = std::sync::Arc::new(SlowStore { split: Mutex::new(split), done });
        let zone = SessionTimeZone::utc_ref();

        pre_split_and_scatter_table(&store, &table, "", zone, SPLIT_REGION_TIMEOUT);
        assert!(finished.try_recv().is_err(), "the split is still waiting");
        drop(allow);
        assert_eq!(finished.recv_timeout(Duration::from_secs(60)), Ok(false));

        pre_split_and_scatter_table(&store, &table, "table", zone, SPLIT_REGION_TIMEOUT);
        assert!(finished.try_iter().any(|scatter| scatter), "a scattering split ends before the statement");
    }

    /// Go `TestSplitRegionScatterConfig`'s "partitioned table keeps physical
    /// IDs and scatter group IDs separate" (524b942f909).
    #[test]
    fn split_region_scatter_config() {
        let (table_id, p0, p1, local_index, global_index) = (100, 101, 102, 11, 22);
        let table: TableInfo = serde_json::from_str(&serde_json::json!({
            "id": table_id,
            "name": {"O": "t", "L": "t"},
            "ShardRowIDBits": 2,
            "pre_split_regions": 1,
            "partition": {"enable": true, "definitions": [
                {"id": p0, "name": {"O": "p0", "L": "p0"}},
                {"id": p1, "name": {"O": "p1", "L": "p1"}},
            ]},
            "index_info": [
                {"id": local_index, "idx_name": {"O": "idx_local", "L": "idx_local"}},
                {"id": global_index, "idx_name": {"O": "idx_global", "L": "idx_global"}, "is_global": true},
            ],
        })
        .to_string())
        .unwrap();
        for (scope, expected_group_id) in [("table", table_id), ("global", GLOBAL_SCATTER_GROUP_ID)] {
            let store = FakeSplitStore::default();
            split_partition_table_region(&store, &table, &[p0, p1], scope, SessionTimeZone::utc_ref(), SPLIT_REGION_TIMEOUT);
            let mut key_table_ids = Vec::new();
            let mut index_keys = Vec::new();
            for (i, (keys, scatter, group_id)) in store.calls.lock().unwrap().iter().enumerate() {
                assert!(scatter, "{scope}: split call {i} did not enable scatter");
                assert_eq!(*group_id, Some(expected_group_id), "{scope}: split call {i} used the wrong scatter group ID");
                for key in keys {
                    key_table_ids.push(decode_table_id(key));
                    if let Ok(KeyHead::Index { table_id, index_id }) = decode_key_head(key) {
                        index_keys.push((table_id, index_id));
                    }
                }
            }
            key_table_ids.sort_unstable();
            assert_eq!(key_table_ids, [table_id, p0, p0, p0, p1, p1, p1], "{scope}");
            index_keys.sort_unstable();
            assert_eq!(index_keys, [(table_id, global_index), (p0, local_index + 1), (p1, local_index + 1)], "{scope}");
        }
    }

    use tidb_datatype::SessionTimeZone;

    /// Go `buildSplitPolicyTestTableInfo`: the table `create_sql` builds, at
    /// id 100, and its statement.
    fn build_split_policy_test_table_info(create_sql: &str) -> (TableInfo, tidb_ast::CreateTableStmt) {
        let statement = tidb_parser::parse(create_sql).expect("CREATE TABLE parses");
        let tidb_ast::Stmt::Ddl(ddl) = statement else { panic!("not DDL: {create_sql}") };
        let tidb_ast::DdlStmt::CreateTable(ref create) = *ddl else { panic!("not CREATE TABLE: {create_sql}") };
        let mut info = tidb_ddl_build::table_info_build::build_table_info_with_stmt(
            &create,
            "test",
            "utf8mb4",
            "utf8mb4_bin",
            None,
            &tidb_metabuild::Context::default(),
            false,
        )
        .expect("CREATE TABLE builds");
        info.id = 100;
        (info, (**create).clone())
    }

    /// Go `splitKeysForPersistedPolicy`: the keys the single policy
    /// `create_sql` declares produces when a later operation reapplies it --
    /// defined in `define`'s zone, applied in `apply`'s.
    fn split_keys_for_persisted_policy(
        create_sql: &str,
        define: &SessionTimeZone,
        apply: &SessionTimeZone,
    ) -> Vec<Vec<u8>> {
        let (mut info, create) = build_split_policy_test_table_info(create_sql);
        assert_eq!(create.splits.len(), 1, "expected exactly one split policy in {create_sql}");
        tidb_ddl_build::table_info_build::set_create_table_split_policies(&create, &mut info, define)
            .expect("the policy normalizes");
        let store = FakeSplitStore::default();
        split_table_region(&store, &info, "", apply, SPLIT_REGION_TIMEOUT);
        let calls = store.calls.lock().unwrap();
        assert_eq!(calls.len(), 1, "{create_sql}");
        calls[0].0.clone()
    }

    fn policy(lower: &str, upper: &str, regions: i64) -> tidb_model::GoShared<tidb_model::RegionSplitPolicy> {
        tidb_model::GoShared::new(tidb_model::RegionSplitPolicy {
            lower: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(vec![lower.to_owned()]),
            upper: tidb_goruntime::go_runtime::GoSharedSlice::from_vec(vec![upper.to_owned()]),
            regions,
            time_zone: String::new(),
        })
    }

    fn calls_of(info: &TableInfo) -> Vec<Vec<Vec<u8>>> {
        let store = FakeSplitStore::default();
        split_table_region(&store, info, "", SessionTimeZone::utc_ref(), SPLIT_REGION_TIMEOUT);
        let calls = store.calls.lock().unwrap().iter().map(|(keys, _, _)| keys.clone()).collect();
        calls
    }

    fn normalize_error(create_sql: &str) -> u16 {
        let (mut info, create) = build_split_policy_test_table_info(create_sql);
        tidb_ddl_build::table_info_build::set_create_table_split_policies(&create, &mut info, SessionTimeZone::utc_ref())
            .expect_err("the policy is refused")
            .to_mysql_error()
            .code
    }

    /// Go `TestSplitPolicyConvertsBoundsToColumnType` (fa3d56e6c65): a
    /// persisted policy's bounds convert to the bounded columns' types in the
    /// zone that defined it, and one an older TiDB stored that no longer
    /// converts is skipped whole.
    #[test]
    fn split_policy_converts_bounds_to_column_type() {
        let utc = SessionTimeZone::utc();
        // string literal bound on integer handle
        let keys = split_keys_for_persisted_policy(
            "create table t (id bigint primary key) split between ('0') and ('10000') regions 4",
            &utc,
            &utc,
        );
        let record_prefix = tidb_tablecodec::table_key::gen_table_record_prefix(100);
        let record = |id| encode_row_key_with_handle(100, &RecordHandle::Int(id));
        assert_eq!(keys, [record(2500), record(5000), record(7500)]);
        assert!(keys.iter().all(|key| key.starts_with(&record_prefix)));

        // integer literal bound on string index column
        let table_sql = |lower: &str, upper: &str| {
            format!("create table t (id bigint primary key, name varchar(100), index idx_name(name)) split index idx_name between ({lower}) and ({upper}) regions 3")
        };
        let from_int = split_keys_for_persisted_policy(&table_sql("0", "100"), &utc, &utc);
        let from_string = split_keys_for_persisted_policy(&table_sql("'0'", "'100'"), &utc, &utc);
        assert!(!from_int.is_empty());
        assert_eq!(from_string, from_int);

        // negative bigint unsigned index bound matches unsigned conversion
        let table_sql = |upper: &str| {
            format!("create table t (id bigint primary key, v bigint unsigned, index idx_v(v)) split index idx_v between (0) and ({upper}) regions 4")
        };
        let from_negative = split_keys_for_persisted_policy(&table_sql("-1"), &utc, &utc);
        let from_max = split_keys_for_persisted_policy(&table_sql("18446744073709551615"), &utc, &utc);
        assert!(!from_negative.is_empty());
        assert_eq!(from_max, from_negative);

        // pre-fix negative bigint unsigned table policy is replayed
        let split_keys = |upper: &str| {
            let (mut info, _) = build_split_policy_test_table_info("create table t (id bigint unsigned primary key)");
            info.table_split_policy = Some(policy("0", upper, 4));
            let calls = calls_of(&info);
            assert_eq!(calls.len(), 1);
            calls[0].clone()
        };
        assert_eq!(split_keys("18446744073709551615"), split_keys("-1"));

        // string bound on common handle columns
        let table_sql = |lower: &str, upper: &str| {
            format!("create table t (a int, b varchar(20), primary key (a, b) clustered) split between ({lower}) and ({upper}) regions 4")
        };
        let converted = split_keys_for_persisted_policy(&table_sql("'0', 'x'", "'100', 'z'"), &utc, &utc);
        let typed = split_keys_for_persisted_policy(&table_sql("0, 'x'", "100, 'z'"), &utc, &utc);
        assert!(!converted.is_empty());
        assert_eq!(typed, converted);

        // unconvertible bound is rejected; a null table bound is rejected
        assert_eq!(
            normalize_error("create table t (id bigint primary key) split between ('abc') and ('10000') regions 4"),
            tidb_errno::errcode::WarnDataTruncated
        );
        assert_eq!(
            normalize_error("create table t (id bigint primary key) split between (null) and (10000) regions 4"),
            tidb_errno::errcode::ErrBadNull
        );

        // pre-fix unconvertible persisted policy is skipped
        let (mut info, _) = build_split_policy_test_table_info("create table t (id bigint primary key)");
        info.table_split_policy = Some(policy("'not-an-integer'", "10000", 4));
        assert!(calls_of(&info).is_empty());
        let (info, _) = build_split_policy_test_table_info("create table t (id bigint primary key, v bigint, index idx_v(v))");
        info.find_index_by_name("idx_v").unwrap().write().region_split_policy =
            Some(policy("'not-an-integer'", "10000", 4));
        assert!(calls_of(&info).is_empty());

        // pre-fix null table bound is skipped; a null index bound remains valid
        let (mut info, _) = build_split_policy_test_table_info("create table t (id bigint primary key)");
        info.table_split_policy = Some(policy("NULL", "10000", 4));
        assert!(calls_of(&info).is_empty());
        let (info, _) = build_split_policy_test_table_info("create table t (id bigint primary key, v bigint, index idx_v(v))");
        info.find_index_by_name("idx_v").unwrap().write().region_split_policy = Some(policy("NULL", "10000", 4));
        assert_eq!(calls_of(&info).len(), 1);

        // timestamp policy keeps defining time zone, literal and expression
        let plus8 = SessionTimeZone::Fixed { name: ("+08:00".to_owned()).into(), offset_secs: 8 * 3600 };
        for create_sql in [
            "create table t (id bigint primary key, ts timestamp, index idx_ts(ts)) split index idx_ts between ('2020-01-01 00:00:00') and ('2020-01-02 00:00:00') regions 4",
            "create table t (id bigint primary key, ts timestamp, index idx_ts(ts)) split index idx_ts between (from_unixtime(1577836800)) and (from_unixtime(1577923200)) regions 4",
        ] {
            let keys = split_keys_for_persisted_policy(create_sql, &plus8, &utc);
            let defined = split_keys_for_persisted_policy(create_sql, &plus8, &plus8);
            assert!(!keys.is_empty());
            assert_eq!(defined, keys, "{create_sql}");
        }
        let literal = "create table t (id bigint primary key, ts timestamp, index idx_ts(ts)) split index idx_ts between ('2020-01-01 00:00:00') and ('2020-01-02 00:00:00') regions 4";
        assert_ne!(
            split_keys_for_persisted_policy(literal, &utc, &utc),
            split_keys_for_persisted_policy(literal, &plus8, &utc)
        );
    }

    /// Go `TestSplitRegionScatterConfig`'s "partitioned split policies keep
    /// record keys on physical IDs": the table policy splits each
    /// partition's records, a local index's policy each partition's index, a
    /// global index's the logical table's.
    #[test]
    fn partitioned_split_policies_keep_record_keys_on_physical_ids() {
        let (table_id, p0, p1) = (100, 101, 102);
        let (info, _) = build_split_policy_test_table_info(
            "create table t (id bigint primary key, val bigint, index idx_local(val), unique index idx_global(val) global) \
             partition by range (id) (partition p0 values less than (100), partition p1 values less than (200))",
        );
        let local = info.find_index_by_name("idx_local").unwrap();
        let global = info.find_index_by_name("idx_global").unwrap();
        // Go's IDs: one index's end key (`id + 1`) is not the other's.
        let (local_id, global_id) = (11, 22);
        local.write().id = local_id;
        global.write().id = global_id;
        let mut info = info;
        info.table_split_policy = Some(policy("0", "10000", 2));
        local.write().region_split_policy = Some(policy("0", "10000", 2));
        global.write().region_split_policy = Some(policy("0", "10000", 2));
        let store = FakeSplitStore::default();
        split_partition_table_region(&store, &info, &[p0, p1], "", SessionTimeZone::utc_ref(), SPLIT_REGION_TIMEOUT);
        let (mut records, mut globals, mut locals) = (Vec::new(), Vec::new(), Vec::new());
        for (keys, _, _) in store.calls.lock().unwrap().iter() {
            assert!(!keys.is_empty());
            for key in keys {
                match decode_key_head(key).unwrap() {
                    KeyHead::Record { table_id } => records.push(table_id),
                    KeyHead::Index { table_id, index_id } if index_id == global_id || index_id == global_id + 1 => {
                        globals.push(table_id);
                    }
                    KeyHead::Index { table_id, index_id } if index_id == local_id || index_id == local_id + 1 => {
                        locals.push(table_id);
                    }
                    other => panic!("unexpected key head {other:?}"),
                }
            }
        }
        assert!(records.contains(&p0) && records.contains(&p1) && !records.contains(&table_id), "{records:?}");
        globals.dedup();
        assert_eq!(globals, [table_id]);
        locals.sort_unstable();
        locals.dedup();
        assert_eq!(locals, [p0, p1]);
    }
}
