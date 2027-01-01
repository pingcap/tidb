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

//! Go `pkg/ddl/reorg_util.go`: the reorganization settings of a job, and the
//! table size a NextGen reorganization sizes its concurrency and node count by.

use tidb_ddl_build::plan_error::DdlPlanError;
use tidb_ddl_build::session_context::DdlSessionContext;
use tidb_log::{Field, Value};
use tidb_model::action_type::ActionType;
use tidb_model::Job;

const MIB: i64 = tidb_size::MB as i64;

/// Go `LastReorgMetaFastReorgDisabled`: whether a job on a system DB had
/// fast reorg disabled (`reorgMetaRecordFastReorgDisabled`), for tests.
pub static LAST_REORG_META_FAST_REORG_DISABLED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// Go `NewDDLReorgMeta`.
pub(crate) fn new_ddl_reorg_meta(context: &dyn DdlSessionContext) -> tidb_model::DDLReorgMeta {
    let vars = context.ddl_reorg_vars();
    tidb_model::DDLReorgMeta::new(
        context.sql_mode().0 as u64,
        tidb_model::TimeZoneLocation::new(vars.time_zone_name.clone(), vars.time_zone_offset),
        vars.resource_group_name.clone(),
    )
}

/// Go `initJobReorgMetaFromVariables`: the session's reorganization settings
/// for a job that may reorganize (`setReorgParam`), and its distributed-task
/// settings for one that may run as such a task (`setDistTaskParam`). ADD
/// INDEX and ADD PRIMARY KEY refuse a distributed reorganization without fast
/// reorg here; MODIFY COLUMN does when its index reorg starts
/// (`initForReorgIndexes`).
pub(crate) fn init_job_reorg_meta_from_variables(
    context: &dyn DdlSessionContext,
    job: &mut Job,
    table: &tidb_model::TableInfo,
    reorg_store: ReorgStore<'_>,
) -> Result<(), DdlPlanError> {
    let mut set_reorg_param = false;
    let mut set_dist_task_param = false;
    let mut validate_dist_task_at_submit = false;
    let mut set = |action: ActionType, need_reorg: bool| match action {
        ActionType::ACTION_ADD_INDEX | ActionType::ACTION_ADD_PRIMARY_KEY => {
            set_reorg_param = true;
            set_dist_task_param = true;
            validate_dist_task_at_submit = true;
        }
        ActionType::ACTION_MODIFY_COLUMN => {
            set_reorg_param = true;
            set_dist_task_param |= need_reorg;
        }
        ActionType::ACTION_REORGANIZE_PARTITION
        | ActionType::ACTION_REMOVE_PARTITIONING
        | ActionType::ACTION_ALTER_TABLE_PARTITIONING => set_reorg_param = true,
        _ => {}
    };
    match &job.multi_schema_info {
        Some(info) if job.type_ == ActionType::ACTION_MULTI_SCHEMA_CHANGE => {
            for sub in info.read().sub_jobs.iter_deref() {
                let sub = sub.read();
                set(sub.type_, sub.need_reorg);
            }
        }
        _ => set(job.type_, job.need_reorg),
    }
    let vars = context.ddl_reorg_vars();
    let mut meta = new_ddl_reorg_meta(context);
    // Go: "we don't use DXF service for bootstrap/upgrade related DDL, so no
    // need to calculate resources".
    let should_cal_resource = tidb_config_kerneltype::is_next_gen() && !vars.initing;
    let ctx = tidb_gocontext::Context::background();
    let (mut table_size_in_bytes, mut cpu_num) = (0, 0);
    if (set_reorg_param || set_dist_task_param) && should_cal_resource {
        table_size_in_bytes = (reorg_store.table_size)(table);
        cpu_num = tidb_dxf_scheduler::get_exec_cpu_node(&ctx)
            .map_err(|error| DdlPlanError::plain_refusal(error.to_string()))?;
    }
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/MockTableSize", |value| {
        if let Some(size) = value.as_int().filter(|size| *size > 0) {
            table_size_in_bytes = size;
        }
    });
    let (mut auto_conc, mut auto_max_node, mut factor_field) = (0, 0, None);
    if should_cal_resource {
        let factors = tidb_dxf_handle::get_schedule_tune_factors(&ctx, reorg_store.keyspace)
            .map_err(|error| DdlPlanError::plain_refusal(error.to_string()))?;
        let calc = tidb_dxf_scheduler::ResourceCalc::new_for_add_index(table_size_in_bytes, cpu_num, &factors);
        auto_conc = calc.calc_required_slots();
        auto_max_node = calc.calc_max_node_count_for_add_index();
        factor_field = Some(Field::new("amplifyFactor", Value::F64(factors.amplify_factor)));
    }
    if set_reorg_param {
        if should_cal_resource && set_dist_task_param {
            meta.set_concurrency(auto_conc as i64);
        } else {
            meta.set_concurrency(vars.worker_count);
        }
        meta.set_batch_size(vars.batch_size);
        meta.set_max_write_speed(vars.max_write_speed);
    }
    if set_dist_task_param {
        meta.is_dist_reorg = vars.enable_dist_task;
        meta.is_fast_reorg = vars.enable_fast_reorg;
        meta.target_scope = vars.target_scope.clone().into();
        meta.max_node_count = if should_cal_resource {
            auto_max_node as i64
        } else if vars.max_dist_task_nodes == -1 {
            // Go `scheduler.CalcMaxNodeCountByStoresNum`.
            (reorg_store.store_count / 3).max(3) as i64
        } else {
            vars.max_dist_task_nodes
        };
        if tidb_ddl_util::has_sys_db(job) {
            if meta.is_dist_reorg {
                tidb_ddl_logutil::ddl_logger().info(
                    "cannot use distributed task execution on system DB",
                    &[Field::string("job", job.to_string())],
                );
            }
            meta.is_dist_reorg = false;
            meta.is_fast_reorg = false;
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/reorgMetaRecordFastReorgDisabled", |_| {
                LAST_REORG_META_FAST_REORG_DISABLED.store(true, std::sync::atomic::Ordering::SeqCst);
            });
        }
        // MODIFY/CHANGE COLUMN reserves NeedReorg=true before execution
        // classifies the conversion; defer its dist-reorg check until index
        // reorg starts.
        if validate_dist_task_at_submit && meta.is_dist_reorg && !meta.is_fast_reorg {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_DIST_TASK.gen_with_stack_by_args(&[]).into());
        }
    }
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeInitReorgMeta", &mut meta);
    let int = |name, value| Field::new(name, Value::I64(value));
    let mut fields = vec![
        int("jobID", job.id),
        Field::string("jobSchema", job.schema_name.to_utf8_lossy_go()),
        Field::string("jobTable", job.table_name.to_utf8_lossy_go()),
        Field::string("jobType", job.type_.to_string()),
        Field::new("enableDistTask", Value::Bool(meta.is_dist_reorg)),
        Field::new("enableFastReorg", Value::Bool(meta.is_fast_reorg)),
        Field::string("targetScope", meta.target_scope.to_utf8_lossy_go()),
        int("maxNodeCount", meta.max_node_count),
        Field::string("tableSizeInBytes", tidb_config_configtypes::bytes_size(table_size_in_bytes as f64)),
        int("concurrency", meta.get_concurrency(crate::index::reorg_defaults(&tidb_vardef::snapshot::current()))),
        int("batchSize", meta.get_batch_size(crate::index::reorg_defaults(&tidb_vardef::snapshot::current()))),
    ];
    fields.extend(factor_field);
    tidb_ddl_logutil::ddl_logger().info("initialize reorg meta", &fields);
    job.reorg_meta = Some(tidb_model::GoShared::new(meta));
    Ok(())
}


/// What Go `initJobReorgMetaFromVariables` reads off the session's store
/// (`sctx.GetStore()`): the TiKV store count `CalcMaxNodeCountByStoresNum`
/// divides, and for a NextGen job its keyspace and the table's size
/// ([`get_table_size_by_id`]).
#[derive(Clone, Copy)]
pub struct ReorgStore<'a> {
    /// The TiKV store count.
    pub store_count: usize,
    /// The NextGen keyspace.
    pub keyspace: &'a str,
    /// A table's size (Go `getTableSizeByID`).
    pub table_size: &'a dyn Fn(&tidb_model::TableInfo) -> i64,
}

/// Go `getTableSizeByID`: the table's size in bytes from PD's region
/// statistics, partition by partition; 0 (logged) when PD cannot tell.
pub fn get_table_size_by_id<S: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<S>,
    table: &tidb_model::TableInfo,
) -> i64 {
    let pd_cli = match tidb_store_helper::try_get_pdhttp_client(store.pd_http_client()) {
        Ok(pd_cli) => pd_cli,
        Err(error) => {
            tidb_ddl_logutil::ddl_logger().warn(
                "failed to get PD HTTP client for calculating table size",
                &[Field::new("tableID", Value::I64(table.id)), Field::new("error", Value::Str(error))],
            );
            return 0;
        }
    };
    let pids: Vec<i64> = match table.get_partition_info() {
        Some(partition) => partition.read().definitions.snapshot().iter().map(|def| def.id).collect(),
        None => vec![table.id],
    };
    let mut total_size = 0;
    for pid in pids {
        let size = estimate_table_size_by_id(store, &pd_cli, pid).unwrap_or_else(|error| {
            tidb_ddl_logutil::ddl_logger().warn(
                "failed to estimate table size for calculating concurrency",
                &[Field::new("physicalID", Value::I64(pid)), Field::new("error", Value::Str(error))],
            );
            0
        });
        if size == 0 {
            let keyspace = store.store().keyspace();
            let stats = tidb_store_helper::get_pd_region_stats(&pd_cli, keyspace, pid, false);
            match tidb_kv::driver::tikv_store::block_on_pd(stats) {
                Ok(stats) => total_size += stats.storage_size * MIB,
                Err(error) => {
                    tidb_ddl_logutil::ddl_logger().warn(
                        "failed to get region stats for calculating concurrency",
                        &[Field::new("physicalID", Value::I64(pid)), Field::new("error", Value::Str(error))],
                    );
                    return 0;
                }
            }
        }
        total_size += size;
    }
    total_size
}

/// Go `estimateTableSizeByID`: the sum of the approximate sizes of the
/// physical table's record regions, 128 regions a page.
fn estimate_table_size_by_id<S: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<S>,
    pd_cli: &tikv_client::pd_http::Client,
    pid: i64,
) -> Result<i64, String> {
    let (sk, ek) = tidb_tablecodec::table_key::get_table_handle_key_range(pid);
    let (mut start, end) = store.store().keyspace().encode_region_range(&sk, &ek);
    let mut total_size = 0;
    loop {
        let region_infos = tidb_kv::driver::tikv_store::block_on_pd(
            pd_cli.get_regions_by_key_range(&tikv_client::pd_http::KeyRange::new(start.clone(), end.clone()), 128),
        )?;
        let Some(last) = region_infos.regions.last() else {
            break;
        };
        for region in &region_infos.regions {
            // ApproximateSize is SST/blob file size (can reflect compression),
            // while ApproximateKvSize is KV data size and usually better tracks
            // logical table size; it can be zero when TiKV does not report it.
            total_size += region.approximate_size.max(region.approximate_kv_size) * MIB;
        }
        start = hex::decode(&last.end_key).map_err(|error| error.to_string())?;
        if start >= end {
            break;
        }
    }
    Ok(total_size)
}
