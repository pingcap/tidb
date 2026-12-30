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

//! Go `pkg/store/copr/batch_coprocessor.go`'s task building for MPP over
//! classic TiFlash (`buildBatchCopTasksCore` and `balanceBatchCopTask`):
//! each region goes to one of its own TiFlash replicas -- the store
//! `GetTiFlashRPCContext` picks, among the stores `GetAllValidTiFlashStores`
//! lists -- the replicas are filtered by liveness and by
//! `tiflash_replica_read`, and the regions are balanced across the stores
//! that hold them.
//!
//! # Narrowings, by name
//!
//! * Partitioned tables (`buildBatchCopTasksForPartitionedTable`): the MPP
//!   lowering reads one physical table, so every region has partition index
//!   zero.
//! * Disaggregated TiFlash (`buildBatchCopTasksConsistentHash` and
//!   `buildBatchCopTasksConsistentHashForPD`): each region goes to the
//!   tiflash_compute node the dispatch policy picks.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use tidb_tiflashcompute::{DispatchPolicy, TopologyError};

use tidb_kv::driver::tikv_store::TikvStore;
use tikv_client::tikv::Backoffer;
use tidb_tiflash::ReplicaRead;
use tidb_tiflash::MAX_REMOTE_READ_COUNT_PER_NODE_FOR_CLOSEST_REPLICAS;
use tikv_client::TiFlashLabelFilter;

/// Go `copBuildTaskMaxBackoff`, in milliseconds.
pub(crate) const COP_BUILD_TASK_MAX_BACKOFF: u64 = 5_000;

/// Go `fetchTopoMaxBackoff`, in milliseconds.
const FETCH_TOPO_MAX_BACKOFF: u64 = 20_000;

/// One physical table's ranges as the task builder takes them.
pub(crate) enum Ranges {
    Logical(Vec<tidb_kv::KeyRange>),
    Native(Vec<tidb_proto::CoprocessorKeyRange>),
    /// Final materialization after routing preserves window order.
    Ordered {
        remaining: std::vec::IntoIter<tidb_kv::KeyRange>,
        index: usize,
    },
}

impl Ranges {
    pub(crate) fn is_empty(&self) -> bool {
        match self {
            Self::Logical(ranges) => ranges.is_empty(),
            Self::Native(ranges) => ranges.is_empty(),
            Self::Ordered { remaining, .. } => remaining.as_slice().is_empty(),
        }
    }

    pub(crate) fn logical(&self) -> &[tidb_kv::KeyRange] {
        match self {
            Self::Logical(ranges) => ranges,
            _ => unreachable!("region range window needs logical input"),
        }
    }

    pub(crate) fn logical_mut(&mut self) -> &mut Vec<tidb_kv::KeyRange> {
        match self {
            Self::Logical(ranges) => ranges,
            _ => unreachable!("region range window needs logical input"),
        }
    }

    pub(crate) fn use_ordered_materialization<'a>(
        &mut self,
        plans: impl Iterator<Item = &'a crate::mpp_client::RegionRangePlan>,
    ) {
        if let Self::Logical(ranges) = self {
            if crate::mpp_client::mpp_windows_are_ordered(plans) {
                *self = Self::Ordered { remaining: std::mem::take(ranges).into_iter(), index: 0 };
            }
        }
    }
}

/// Go `balanceContinuousRegionCount` as `ConstructMPPTasks` passes it.
pub(crate) const BALANCE_CONTINUOUS_REGION_COUNT: usize = 20;

/// Go `maxBalanceScore`.
const MAX_BALANCE_SCORE: i64 = 100;
/// Go `balanceScoreThreshold`.
const BALANCE_SCORE_THRESHOLD: i64 = 85;

/// Go `RegionInfo`: one region of a batch task and the TiFlash stores that
/// may serve it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct RegionInfo {
    /// Go `Region` and `Meta`: the region as located.
    pub(crate) region: tikv_client::RegionWithLeader,
    /// Go `Ranges`: the request ranges inside the region.
    pub(crate) info: crate::mpp_client::RegionRangePlan,
    /// Go `AllStores`: the stores that may serve it, the chosen one first.
    pub(crate) all_stores: Vec<u64>,
    /// Go `PartitionIndex`: the physical table, of the request's, it reads.
    pub(crate) partition_index: i64,
}

/// Go `batchCopTask`: the regions one TiFlash store serves.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct BatchCopTask {
    /// Go `ctx.Store`'s id.
    pub(crate) store_id: u64,
    /// Go `storeAddr`.
    pub(crate) store_addr: String,
    /// Go `regionInfos`.
    pub(crate) region_infos: Vec<RegionInfo>,
}

/// Go `aliveStoresBundle`.
#[derive(Default)]
struct AliveStores {
    stores_in_all_zones: Vec<tidb_proto::metapb::Store>,
    store_ids_in_all_zones: BTreeSet<u64>,
    store_ids_in_tidb_zone: BTreeSet<u64>,
}

/// One located region and the requested ranges inside it.
pub(crate) struct LocatedRegion {
    pub(crate) region: tikv_client::RegionWithLeader,
    pub(crate) info: crate::mpp_client::RegionRangePlan,
    /// Go `copTask.partitionIndex`.
    pub(crate) partition_index: i64,
}

/// Go `buildBatchCopTasksForNonPartitionedTable` (`partition_ids` empty) and
/// `buildBatchCopTasksForPartitionedTable`: the tasks over each physical
/// table's ranges, and the warnings Go's `appendWarning` receives.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn build_batch_cop_tasks<S: tikv_client::PdClient>(
    bo: &mut Backoffer,
    store: &TikvStore<S>,
    mut ranges_for_each_physical_table: Vec<Ranges>,
    partition_ids: &[i64],
    ctx: &tidb_gocontext::Context,
    requires_fts: bool,
    is_mpp: bool,
    balance_with_continuity: bool,
    balance_continuous_region_count: usize,
    dispatch_policy: DispatchPolicy,
    tiflash_replica_read_policy: ReplicaRead,
    kv_context: &tidb_kv::StatementKvContext,
) -> Result<(Vec<tidb_kv::MppStoreTask>, Vec<String>), TopologyError> {
    let config = tidb_config::config_tree::config::get_global_config();
    let build = async {
        if !config.disaggregated_tiflash {
            return Ok(build_batch_cop_tasks_core(
                bo,
                store,
                &ranges_for_each_physical_table,
                ctx,
                is_mpp,
                balance_with_continuity,
                balance_continuous_region_count,
                tiflash_replica_read_policy,
                kv_context,
            )
            .await?);
        }
        let tasks = if should_dispatch_to_auto_scaler_for_disaggregated_tiflash(&config, requires_fts) {
            build_batch_cop_tasks_consistent_hash(
                store,
                &ranges_for_each_physical_table,
                ctx,
                kv_context,
                dispatch_policy,
            )
            .await?
        } else {
            // todo: remove this after AutoScaler is stable.
            build_batch_cop_tasks_consistent_hash_for_pd(
                bo,
                store,
                &ranges_for_each_physical_table,
                ctx,
                kv_context,
                dispatch_policy,
            )
            .await?
        };
        Ok::<_, TopologyError>((tasks, Vec::new()))
    };
    let (tasks, warnings) = crate::cop_store::with_statement_kv_context(kv_context, build).await?;
    Ok((store_tasks(tasks, partition_ids, &mut ranges_for_each_physical_table), warnings))
}

/// Go `shouldDispatchToAutoScalerForDisaggregatedTiFlash`: whether a query's
/// nodes come from the AutoScaler rather than from PD.
fn should_dispatch_to_auto_scaler_for_disaggregated_tiflash(
    config: &tidb_config::config_tree::config::Config,
    requires_fts: bool,
) -> bool {
    config.use_auto_scaler && (!config.use_columnar || (requires_fts && !config.use_columnar_fts))
}

/// Go `bo.Backoff(tikv.BoTiFlashRPC(), err)`: `err` once the budget is spent
/// or the statement stops.
async fn backoff_tiflash_rpc(
    bo: &mut Backoffer,
    ctx: &tidb_gocontext::Context,
    err: String,
) -> Result<(), String> {
    if crate::mpp_client::mpp_backoff(bo, ctx, tikv_client::retry::BO_TIFLASH_RPC, err.clone()).await {
        Ok(())
    } else {
        Err(err)
    }
}

/// Go's `SplitKeyRangesByLocations` loop of the consistent-hash builders:
/// each physical table's regions, tagged with the table's index.
fn split_ranges_for_each_physical_table<S: tikv_client::PdClient>(
    store: &TikvStore<S>,
    ranges_for_each_physical_table: &[Ranges],
    ctx: &tidb_gocontext::Context,
    kv_context: &tidb_kv::StatementKvContext,
) -> Result<Vec<LocatedRegion>, TopologyError> {
    let mut tasks = Vec::new();
    for (i, ranges) in ranges_for_each_physical_table.iter().enumerate() {
        let locations =
            crate::mpp_client::split_key_ranges_by_locations(store, ranges, ctx, kv_context)?;
        for mut lo in locations {
            lo.partition_index = i as i64;
            tasks.push(lo);
        }
    }
    Ok(tasks)
}

/// Go `getTiFlashComputeRPCContextByConsistentHash`: each region's
/// rendezvous-hash node.
fn get_tiflash_compute_rpc_context_by_consistent_hash(ids: &[u64], stores_str: &[String]) -> Vec<String> {
    ids.iter()
        .map(|id| {
            let mut max_hash = 0;
            let mut max_hash_store = String::new();
            for store in stores_str {
                let h = tidb_murmur3::sum32(format!("{store}-{id}").as_bytes());
                if h > max_hash {
                    max_hash = h;
                    max_hash_store.clone_from(store);
                }
            }
            max_hash_store
        })
        .collect()
}

/// Go `getTiFlashComputeRPCContextByRoundRobin`.
fn get_tiflash_compute_rpc_context_by_round_robin(ids: &[u64], stores_str: &[String]) -> Vec<String> {
    let mut start_idx = tidb_fastrand::uint64_n(stores_str.len() as u64) as usize;
    ids.iter()
        .map(|_| {
            let addr = stores_str[start_idx % stores_str.len()].clone();
            start_idx += 1;
            addr
        })
        .collect()
}

/// The dispatch policy's node for each region.
fn get_tiflash_compute_rpc_contexts(
    dispatch_policy: DispatchPolicy,
    tasks: &[LocatedRegion],
    stores_str: &[String],
) -> Result<Vec<String>, TopologyError> {
    let region_ids: Vec<u64> = tasks.iter().map(|task| task.region.region.id).collect();
    match dispatch_policy {
        DispatchPolicy::RoundRobin => Ok(get_tiflash_compute_rpc_context_by_round_robin(&region_ids, stores_str)),
        DispatchPolicy::ConsistentHash => {
            Ok(get_tiflash_compute_rpc_context_by_consistent_hash(&region_ids, stores_str))
        }
        DispatchPolicy::Invalid => Err("unexpected dispatch policy 2".into()),
    }
}

/// The consistent-hash builders' grouping: all regions sent to one
/// tiflash_compute node are one batch task, in first-use order.
fn batch_cop_tasks_by_addr(tasks: Vec<LocatedRegion>, rpc_ctxs: Vec<String>) -> Vec<BatchCopTask> {
    let mut res: Vec<BatchCopTask> = Vec::new();
    let mut task_map: HashMap<String, usize> = HashMap::new();
    for (task, addr) in tasks.into_iter().zip(rpc_ctxs) {
        // tasks and rpcCtxs are correspond to each other.
        let region_info = RegionInfo {
            region: task.region,
            info: task.info,
            all_stores: Vec::new(),
            partition_index: task.partition_index,
        };
        if let Some(&i) = task_map.get(&addr) {
            res[i].region_infos.push(region_info);
        } else {
            task_map.insert(addr.clone(), res.len());
            res.push(BatchCopTask {
                store_id: 0,
                store_addr: addr,
                region_infos: vec![region_info],
            });
        }
    }
    res
}

/// Go `buildBatchCopTasksConsistentHash`: the regions over the alive
/// tiflash_compute nodes of the AutoScaler's topology.
async fn build_batch_cop_tasks_consistent_hash<S: tikv_client::PdClient>(
    store: &TikvStore<S>,
    ranges_for_each_physical_table: &[Ranges],
    ctx: &tidb_gocontext::Context,
    kv_context: &tidb_kv::StatementKvContext,
    dispatch_policy: DispatchPolicy,
) -> Result<Vec<BatchCopTask>, TopologyError> {
    failpoint_check_which_policy(dispatch_policy);
    // Go `backoff.NewBackofferWithVars(ctx, fetchTopoMaxBackoff, nil)`.
    let mut fetch_topo_bo =
        Backoffer::with_variables(Default::default(), FETCH_TOPO_MAX_BACKOFF, tikv_client::kv::default_variables());
    let tasks = split_ranges_for_each_physical_table(store, ranges_for_each_physical_table, ctx, kv_context)?;
    let mut retry_num = 0;
    let stores_str = loop {
        retry_num += 1;
        let fetcher = tidb_tiflashcompute::get_global_topo_fetcher()
            .ok_or_else(|| TopologyError::from("TiFlash compute topology fetcher is not initialized"))?;
        let stores_str = tokio::task::spawn_blocking(move || fetcher.fetch_and_get_topo())
            .await
            .map_err(|error| TopologyError::from(error.to_string()))??;
        let stores_bef_filter = stores_str.len();
        let stores_str = crate::mpp_client::filter_alive_stores_str(store, &stores_str, ctx).await;
        if stores_str.is_empty() {
            let err_msg = format!(
                "Cannot find proper topo to dispatch MPPTask: {}",
                if stores_bef_filter == 0 {
                    "topo from AutoScaler is empty"
                } else {
                    "detect aliveness failed, no alive ComputeNode"
                }
            );
            if tidb_intest::in_test() && retry_num > 3 {
                return Err(err_msg.into());
            }
            backoff_tiflash_rpc(&mut fetch_topo_bo, ctx, err_msg).await?;
            continue;
        }
        break stores_str;
    };
    let rpc_ctxs = get_tiflash_compute_rpc_contexts(dispatch_policy, &tasks, &stores_str)?;
    let res = batch_cop_tasks_by_addr(tasks, rpc_ctxs);
    failpoint_check_for_consistent_hash(&res);
    Ok(res)
}

/// Go `buildBatchCopTasksConsistentHashForPD`: the regions over PD's alive
/// tiflash_compute stores. Only called when UseAutoScaler is false.
async fn build_batch_cop_tasks_consistent_hash_for_pd<S: tikv_client::PdClient>(
    bo: &mut Backoffer,
    store: &TikvStore<S>,
    ranges_for_each_physical_table: &[Ranges],
    ctx: &tidb_gocontext::Context,
    kv_context: &tidb_kv::StatementKvContext,
    dispatch_policy: DispatchPolicy,
) -> Result<Vec<BatchCopTask>, TopologyError> {
    failpoint_check_which_policy(dispatch_policy);
    let pd = store.store().pd_client();
    loop {
        let tasks = split_ranges_for_each_physical_table(store, ranges_for_each_physical_table, ctx, kv_context)?;
        let stores = pd
            .get_tiflash_compute_stores()
            .await
            .map_err(|error| TopologyError::from(error.to_string()))?;
        let stores = crate::mpp_client::filter_alive_stores(store, &stores, ctx).await;
        if stores.is_empty() {
            if tidb_intest::in_test() {
                // To avoid keep retrying, which makes CI slow.
                return Err("tiflash_compute node is unavailable".into());
            }
            pd.invalidate_tiflash_compute_stores();
            backoff_tiflash_rpc(bo, ctx, "tiflash_compute node is unavailable".to_owned()).await?;
            continue;
        }
        let stores_str: Vec<String> = stores.into_iter().map(|store| store.address).collect();
        let rpc_ctxs = get_tiflash_compute_rpc_contexts(dispatch_policy, &tasks, &stores_str)?;
        if rpc_ctxs.is_empty() {
            backoff_tiflash_rpc(bo, ctx, "Cannot find region with TiFlash peer".to_owned()).await?;
            continue;
        }
        let res = batch_cop_tasks_by_addr(tasks, rpc_ctxs);
        failpoint_check_for_consistent_hash(&res);
        return Ok(res);
    }
}

/// Go `failpointCheckForConsistentHash`: every task goes to one of the
/// tiflash_compute nodes the failpoint lists, separated by semicolons. This
/// failpoint is tested in a test-infra case, which sets up a cluster.
fn failpoint_check_for_consistent_hash(tasks: &[BatchCopTask]) {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/store/copr/checkOnlyDispatchToTiFlashComputeNodes", |val| {
        let str = val.string();
        let addrs: Vec<&str> = str.split(';').collect();
        assert!(
            !addrs.is_empty(),
            "unexpected length of tiflash_compute node addrs: {}, {str}",
            addrs.len()
        );
        let addr_map: std::collections::HashSet<&str> = addrs.into_iter().collect();
        for batch_task in tasks {
            assert!(
                addr_map.contains(batch_task.store_addr.as_str()),
                "batchCopTask send to node which is not tiflash_compute: {}(tiflash_compute nodes: {str})",
                batch_task.store_addr
            );
        }
    });
}

/// Go `failpointCheckWhichPolicy`.
fn failpoint_check_which_policy(act: DispatchPolicy) {
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/store/copr/testWhichDispatchPolicy", |exp| {
        let exp_str = exp.string();
        let act_str = act.as_str();
        assert!(
            act_str == exp_str,
            "tiflash_compute dispatch should be {exp_str}, but got {act_str}"
        );
    });
}

/// Go `buildBatchCopTasksCore` on classic TiFlash over the regions covering
/// each physical table's ranges (`rangesForEachPhysicalTable`), each region
/// tagged with its table's index. Go's `ttl` is zero at every caller (the
/// deprecated `tidb_mpp_store_fail_ttl`). Answers the tasks and the warnings
/// Go's `appendWarning` receives.
#[allow(clippy::too_many_arguments)]
async fn build_batch_cop_tasks_core<S: tikv_client::PdClient>(
    bo: &mut Backoffer,
    store: &TikvStore<S>,
    ranges_for_each_physical_table: &[Ranges],
    ctx: &tidb_gocontext::Context,
    is_mpp: bool,
    balance_with_continuity: bool,
    balance_continuous_region_count: usize,
    mut tiflash_replica_read_policy: ReplicaRead,
    kv_context: &tidb_kv::StatementKvContext,
) -> Result<(Vec<BatchCopTask>, Vec<String>), TopologyError> {
    let mut warnings = Vec::new();
    let pd = store.store().pd_client();
    let config = tidb_config::config_tree::config::get_global_config();
    let tidb_zone = config.labels.get(tidb_placement::DC_LABEL_KEY).cloned();
    if tidb_zone.is_none() {
        tiflash_replica_read_policy = ReplicaRead::AllReplicas;
    }
    let tidb_zone = tidb_zone.unwrap_or_default();
    let mut retry_num = 0;
    loop {
        retry_num += 1;
        let mut tasks_for_partitions = Vec::with_capacity(ranges_for_each_physical_table.len());
        for (i, ranges) in ranges_for_each_physical_table.iter().enumerate() {
            let mut located =
                crate::mpp_client::split_key_ranges_by_locations(store, ranges, ctx, kv_context)?;
            for task in &mut located {
                task.partition_index = i as i64;
            }
            tasks_for_partitions.push(located);
        }
        let tasks: Vec<LocatedRegion> = if tasks_for_partitions.len() == 1 {
            tasks_for_partitions.pop().unwrap_or_default()
        } else {
            tasks_for_partitions.sort_by(|a, b| match (a.first(), b.first()) {
                (None, _) => std::cmp::Ordering::Less,
                (_, None) => std::cmp::Ordering::Greater,
                (Some(a), Some(b)) => first_start_key(a, ranges_for_each_physical_table).cmp(first_start_key(b, ranges_for_each_physical_table)),
            });
            // The ranges corresponding to each partiton do not intersect, so
            // we can merge tasks directly.
            tasks_for_partitions.into_iter().flatten().collect()
        };
        let mut rpc_stores = Vec::with_capacity(tasks.len());
        let mut used_tiflash_stores = Vec::with_capacity(tasks.len());
        let mut used_tiflash_stores_map = BTreeSet::new();
        let mut need_retry = false;
        let mut min_replica_num = u64::MAX;
        for task in &tasks {
            let selected = pd
                .get_tiflash_rpc_context(&task.region, is_mpp, TiFlashLabelFilter::NoWriteNode)
                .await
                .map_err(|error| error.to_string())?;
            // Go: a missing TiFlash route means the region moved or its TiFlash
            // stores crashed; every region is marked and located again.
            let Ok((_, selected_store)) = selected else {
                need_retry = true;
                continue;
            };
            let (all_stores, _) = pd
                .get_all_valid_tiflash_stores(
                    &task.region.ver_id(),
                    selected_store.id,
                    TiFlashLabelFilter::NoWriteNode,
                )
                .await;
            used_tiflash_stores_map.extend(all_stores.iter().copied());
            min_replica_num = min_replica_num.min(all_stores.len() as u64);
            rpc_stores.push(selected_store);
            used_tiflash_stores.push(all_stores);
        }

        let mut alive_stores = AliveStores::default();
        let mut max_remote_read_count_allowed = 0;
        if !need_retry {
            alive_stores = get_alive_stores_and_store_ids(
                store,
                ctx,
                pd.get_tiflash_stores(TiFlashLabelFilter::NoWriteNode),
                &used_tiflash_stores_map,
                tiflash_replica_read_policy,
                &tidb_zone,
            )
            .await;
            max_remote_read_count_allowed = alive_stores.store_ids_in_tidb_zone.len()
                * MAX_REMOTE_READ_COUNT_PER_NODE_FOR_CLOSEST_REPLICAS;
            let invalid = check_alive_store(
                &mut alive_stores,
                &used_tiflash_stores,
                &used_tiflash_stores_map,
                tiflash_replica_read_policy,
                retry_num,
                &tasks,
                min_replica_num,
                max_remote_read_count_allowed,
            );
            if !invalid.is_empty() {
                need_retry = true;
                // Go `handleInvalidRegions`.
                for region in invalid {
                    pd.invalidate_region_cache(region).await;
                }
            }
        }
        if need_retry {
            backoff_tiflash_rpc(bo, ctx, "Cannot find region with TiFlash peer".to_owned()).await?;
            continue;
        }

        let mut regions_in_other_zones = Vec::new();
        let mut needs_reload_on_send_fail = Vec::new();
        let mut all_region_infos = Vec::with_capacity(tasks.len());
        let mut store_task_map: BTreeMap<String, BatchCopTask> = BTreeMap::new();
        let mut store_ids_union = BTreeSet::new();
        for (index, task) in tasks.into_iter().enumerate() {
            let region_info = filter_accessible_stores_and_build_region_info(
                &used_tiflash_stores[index],
                task,
                &alive_stores,
                tiflash_replica_read_policy,
                &mut regions_in_other_zones,
                max_remote_read_count_allowed,
                &tidb_zone,
                &mut needs_reload_on_send_fail,
            );
            let region_info = match region_info {
                Ok(region_info) => region_info,
                Err(error) => {
                    // We need to reload the region cache here to avoid the
                    // failure throughout the region cache refresh TTL.
                    crate::mpp_client::region_cache_on_send_fail_for_batch_regions(
                        &*pd,
                        rpc_stores[index].id,
                        needs_reload_on_send_fail.into_iter(),
                        &error,
                    )
                    .await;
                    return Err(error.into());
                }
            };
            store_ids_union.extend(region_info.all_stores.iter().copied());
            let address = rpc_stores[index].address.clone();
            store_task_map
                .entry(address.clone())
                .or_insert_with(|| BatchCopTask {
                    store_id: rpc_stores[index].id,
                    store_addr: address,
                    region_infos: Vec::new(),
                })
                .region_infos
                .push(region_info.clone());
            all_region_infos.push(region_info);
        }
        if !regions_in_other_zones.is_empty() {
            let ids = regions_in_other_zones
                .iter()
                .take(3)
                .map(|id| format!("{id}, "))
                .collect::<String>();
            warnings.push(format!(
                "total {} region(s) can not be accessed by TiFlash in the zone [{tidb_zone}]:{ids}etc",
                regions_in_other_zones.len()
            ));
        }
        let batch_tasks: Vec<BatchCopTask> = store_task_map.into_values().collect();
        let stores_union: Vec<_> = alive_stores
            .stores_in_all_zones
            .iter()
            .filter(|store| store_ids_union.contains(&store.id))
            .cloned()
            .collect();
        let tasks = balance_batch_cop_task(
            &stores_union,
            batch_tasks,
            balance_with_continuity,
            balance_continuous_region_count,
            all_region_infos,
        );
        return Ok((tasks, warnings));
    }
}

/// Go `ranges.RefAt(0).StartKey`: a located region's first range start.
fn first_start_key<'a>(task: &'a LocatedRegion, inputs: &'a [Ranges]) -> &'a [u8] {
    task.info.first_start(&task.region, &inputs[task.partition_index as usize])
}

/// Go `convertRegionInfosToPartitionTableRegions`: each task's regions by
/// physical table (empty tables dropped), in place of its region list.
pub(crate) fn convert_region_infos_to_partition_table_regions(
    batch_tasks: &mut [BatchCopTask],
    partition_ids: &[i64],
    inputs: &mut [Ranges],
) -> Vec<Vec<tidb_proto::coprocessor::TableRegions>> {
    batch_tasks
        .iter_mut()
        .map(|cop_task| {
            let mut table_regions: Vec<tidb_proto::coprocessor::TableRegions> = partition_ids
                .iter()
                .map(|&pid| tidb_proto::coprocessor::TableRegions {
                    physical_table_id: pid,
                    ..Default::default()
                })
                .collect();
            for mut ri in std::mem::take(&mut cop_task.region_infos) {
                let index = ri.partition_index as usize;
                let info = ri.info.materialize(&mut ri.region, &mut inputs[index]);
                table_regions[index].regions.push(info);
            }
            table_regions.retain(|table| !table.regions.is_empty());
            table_regions
        })
        .collect()
}

/// The built tasks as their sender takes them: a partitioned build
/// (`partition_ids` not empty) runs Go's
/// `convertRegionInfosToPartitionTableRegions`, which leaves a task its
/// table regions in place of its region list.
pub(crate) fn store_tasks(
    mut tasks: Vec<BatchCopTask>,
    partition_ids: &[i64],
    inputs: &mut [Ranges],
) -> Vec<tidb_kv::MppStoreTask> {
    if let [input] = inputs {
        input.use_ordered_materialization(
            tasks.iter().flat_map(|task| task.region_infos.iter().map(|region| &region.info)),
        );
    }
    let mut partition_table_regions = if partition_ids.is_empty() {
        vec![Vec::new(); tasks.len()]
    } else {
        convert_region_infos_to_partition_table_regions(&mut tasks, partition_ids, inputs)
    };
    tasks
        .into_iter()
        .zip(partition_table_regions.drain(..))
        .map(|(task, partition_table_regions)| tidb_kv::MppStoreTask {
            address: task.store_addr,
            store_id: task.store_id,
            region_peers: task
                .region_infos
                .iter()
                .map(|region| region.region.region.peers.len())
                .collect(),
            regions: task
                .region_infos
                .into_iter()
                .map(|mut region| region.info.materialize(&mut region.region, &mut inputs[region.partition_index as usize]))
                .collect(),
            partition_table_regions,
        })
        .collect()
}

/// Go `getAliveStoresAndStoreIDs`.
async fn get_alive_stores_and_store_ids<S: tikv_client::PdClient>(
    store: &TikvStore<S>,
    ctx: &tidb_gocontext::Context,
    all_tiflash_stores: Vec<tidb_proto::metapb::Store>,
    used: &BTreeSet<u64>,
    policy: ReplicaRead,
    tidb_zone: &str,
) -> AliveStores {
    // Go `getAllUsedTiFlashStores`.
    let used_stores: Vec<_> = all_tiflash_stores
        .into_iter()
        .filter(|store| used.contains(&store.id))
        .collect();
    let stores_in_all_zones =
        crate::mpp_client::filter_alive_stores(store, &used_stores, ctx).await;
    let store_ids_in_all_zones = stores_in_all_zones.iter().map(|store| store.id).collect();
    let mut store_ids_in_tidb_zone = BTreeSet::new();
    if !policy.is_all_replicas() {
        for store in &stores_in_all_zones {
            // A TiFlash store with no zone label is in another zone.
            if store
                .labels
                .iter()
                .any(|label| label.key == tidb_placement::DC_LABEL_KEY && label.value == tidb_zone)
            {
                store_ids_in_tidb_zone.insert(store.id);
            }
        }
    }
    AliveStores {
        stores_in_all_zones,
        store_ids_in_all_zones,
        store_ids_in_tidb_zone,
    }
}

/// Go `checkAliveStore`: the regions with no alive TiFlash store, which are
/// invalidated and located again.
fn check_alive_store(
    alive_stores: &mut AliveStores,
    used_tiflash_stores: &[Vec<u64>],
    used_tiflash_stores_map: &BTreeSet<u64>,
    policy: ReplicaRead,
    retry_num: usize,
    tasks: &[LocatedRegion],
    min_replica_num: u64,
    max_remote_read_count_allowed: usize,
) -> Vec<tikv_client::RegionVerId> {
    if can_skip_check_alive_stores(
        alive_stores,
        used_tiflash_stores_map,
        policy,
        retry_num,
        min_replica_num,
    ) {
        return Vec::new();
    }
    let mut invalid = Vec::new();
    if alive_stores.store_ids_in_all_zones.is_empty() {
        invalid.extend(
            tasks
                .iter()
                .take(used_tiflash_stores.len())
                .map(|task| task.region.ver_id()),
        );
    } else if policy.is_closest_replicas() {
        let mut remote = Vec::new();
        for (index, stores) in used_tiflash_stores.iter().enumerate() {
            let local = stores
                .iter()
                .any(|id| alive_stores.store_ids_in_tidb_zone.contains(id));
            if local {
                continue;
            }
            if stores
                .iter()
                .any(|id| alive_stores.store_ids_in_all_zones.contains(id))
            {
                remote.push(tasks[index].region.ver_id());
            } else {
                invalid.push(tasks[index].region.ver_id());
            }
        }
        if remote.len() > max_remote_read_count_allowed {
            invalid.extend(remote);
        }
    } else {
        for (index, stores) in used_tiflash_stores.iter().enumerate() {
            if !stores
                .iter()
                .any(|id| alive_stores.store_ids_in_all_zones.contains(id))
            {
                invalid.push(tasks[index].region.ver_id());
            }
        }
    }
    invalid
}

/// Go `canSkipCheckAliveStores`, the fast path for `checkAliveStore`: if
/// minReplicaNum > deadStoreNum, there is at least one alive store for each
/// region, and the check is skipped.
fn can_skip_check_alive_stores(
    alive_stores: &mut AliveStores,
    used_tiflash_stores_map: &BTreeSet<u64>,
    policy: ReplicaRead,
    retry_num: usize,
    min_replica_num: u64,
) -> bool {
    let mut skip_check = tidb_intest::in_test();
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/store/copr/mockNoAliveTiFlash") {
        skip_check = false;
        if val.bool() && retry_num <= 1 {
            alive_stores.stores_in_all_zones = Vec::new();
        }
    }
    if skip_check {
        return true;
    }

    if !policy.is_closest_replicas() {
        let dead_store_num = used_tiflash_stores_map
            .len()
            .saturating_sub(alive_stores.store_ids_in_all_zones.len());
        return min_replica_num > dead_store_num as u64;
    }

    // For closest_replica, need to recompute minReplicaNum and other infos,
    // which is duplicated with the logic in checkAliveStore(), so return false directly.
    false
}

/// Go `filterAllStoresAccordingToTiFlashReplicaRead`: the stores the policy
/// admits, and whether the region must be read across zones.
fn filter_all_stores_according_to_tiflash_replica_read(
    all_stores: &[u64],
    alive_stores: &AliveStores,
    policy: ReplicaRead,
) -> (Vec<u64>, bool) {
    if policy.is_all_replicas() {
        let matched = all_stores
            .iter()
            .copied()
            .filter(|id| alive_stores.store_ids_in_all_zones.contains(id))
            .collect();
        return (matched, false);
    }
    let mut matched: Vec<u64> = all_stores
        .iter()
        .copied()
        .filter(|id| alive_stores.store_ids_in_tidb_zone.contains(id))
        .collect();
    let mut needs_cross_zone_access = false;
    if matched.is_empty() {
        needs_cross_zone_access = true;
        if policy == ReplicaRead::ClosestAdaptive {
            matched = all_stores
                .iter()
                .copied()
                .filter(|id| alive_stores.store_ids_in_all_zones.contains(id))
                .collect();
        } else if policy == ReplicaRead::ClosestReplicas {
            matched = alive_stores
                .store_ids_in_tidb_zone
                .iter()
                .copied()
                .collect();
        }
    }
    (matched, needs_cross_zone_access)
}

/// Go `filterAccessibleStoresAndBuildRegionInfo`.
fn filter_accessible_stores_and_build_region_info(
    all_stores: &[u64],
    task: LocatedRegion,
    alive_stores: &AliveStores,
    policy: ReplicaRead,
    regions_in_other_zones: &mut Vec<u64>,
    max_remote_read_count_allowed: usize,
    tidb_zone: &str,
    needs_reload_on_send_fail: &mut Vec<(tikv_client::RegionVerId, usize)>,
) -> Result<RegionInfo, String> {
    let (all_stores, needs_cross_zone_access) =
        filter_all_stores_according_to_tiflash_replica_read(all_stores, alive_stores, policy);
    if needs_cross_zone_access {
        regions_in_other_zones.push(task.region.region.id);
        needs_reload_on_send_fail.push((task.region.ver_id(), task.region.region.peers.len()));
        if policy.is_closest_replicas()
            && regions_in_other_zones.len() > max_remote_read_count_allowed
        {
            let ids = regions_in_other_zones
                .iter()
                .take(3)
                .map(|id| format!("{id}, "))
                .collect::<String>();
            return Err(format!(
                "no less than {} region(s) can not be accessed by TiFlash in the zone [{tidb_zone}]: \
                 {ids}etc",
                regions_in_other_zones.len()
            ));
        }
    }
    Ok(RegionInfo {
        region: task.region,
        info: task.info,
        all_stores,
        partition_index: task.partition_index,
    })
}

/// Go `balanceScore`.
fn balance_score(max_region_count: usize, min_region_count: usize, continuous: usize) -> i64 {
    if min_region_count == 0 {
        return i64::from(i32::MIN);
    }
    let unbalance = max_region_count - min_region_count;
    if unbalance <= continuous {
        return MAX_BALANCE_SCORE;
    }
    MAX_BALANCE_SCORE - (unbalance * 100 / min_region_count) as i64
}

/// Go `isBalance`.
fn is_balance(score: i64) -> bool {
    score >= BALANCE_SCORE_THRESHOLD
}

/// Go `checkBatchCopTaskBalance`.
fn check_batch_cop_task_balance(
    placements: &BTreeMap<u64, Vec<usize>>,
    continuous: usize,
) -> i64 {
    let mut counts = placements.values().map(Vec::len);
    let Some(first) = counts.next() else {
        return 0;
    };
    let (min, max) = counts.fold((first, first), |(min, max), count| {
        (min.min(count), max.max(count))
    });
    balance_score(max, min, continuous)
}

/// Go `balanceBatchCopTaskWithContinuity`, using indices into the original
/// region list so a trial placement need not clone the region records.
fn balance_batch_cop_task_with_continuity(
    placements: &BTreeMap<u64, Vec<usize>>,
    regions: &[RegionInfo],
    candidates: &[usize],
    continuous: usize,
) -> Option<BTreeMap<u64, Vec<usize>>> {
    if candidates.len() < 500 || continuous == 0 {
        return None;
    }
    let mut store_indexes = BTreeMap::<u64, Vec<usize>>::new();
    for &index in candidates {
        for id in &regions[index].all_stores {
            if placements.contains_key(id) {
                store_indexes.entry(*id).or_default().push(index);
            }
        }
    }
    let mut store_indexes: BTreeMap<_, _> = store_indexes
        .into_iter()
        .map(|(id, indexes)| (id, indexes.into_iter()))
        .collect();
    let mut placement = placements.clone();
    let mut selected = vec![false; regions.len()];
    let mut remaining = candidates.len();
    while remaining > 0 {
        let start = remaining;
        for (id, indexes) in &mut store_indexes {
            let selected = indexes.by_ref().filter(|&index| {
                let was_selected = selected[index];
                selected[index] = true;
                !was_selected
            });
            let task = &mut placement.get_mut(id).expect("known store");
            let before = task.len();
            task.extend(selected.take(continuous));
            remaining -= task.len() - before;
        }
        if remaining == start {
            return None;
        }
    }
    Some(placement)
}

struct CandidateQueue {
    indexes: std::vec::IntoIter<usize>,
    remaining: usize,
}

fn candidate_queues(
    placements: &BTreeMap<u64, Vec<usize>>,
    regions: &[RegionInfo],
    candidates: &[usize],
) -> Option<BTreeMap<u64, CandidateQueue>> {
    // The weighted path has always selected its store's smallest region key
    // first. Store only indexes and lazily skip choices made by other stores.
    let mut ordered: Vec<_> = candidates.iter()
        .map(|&index| (region_key(&regions[index]), index))
        .collect();
    ordered.sort_unstable();
    let mut store_indexes = BTreeMap::<u64, ((u64, u64, u64), Vec<usize>)>::new();
    for (key, index) in ordered {
        for id in &regions[index].all_stores {
            if !placements.contains_key(id) {
                continue;
            }
            let (previous, indexes) = store_indexes.entry(*id).or_insert_with(|| (key, Vec::new()));
            if !indexes.is_empty() && *previous == key {
                // A duplicated region for the same store gives up balancing.
                return None;
            }
            *previous = key;
            indexes.push(index);
        }
    }
    Some(store_indexes.into_iter().map(|(id, (_, indexes))| {
        let remaining = indexes.len();
        (id, CandidateQueue { indexes: indexes.into_iter(), remaining })
    }).collect())
}

fn find_next_store(
    preferred: Option<&[u64]>,
    queues: &BTreeMap<u64, CandidateQueue>,
    placements: &BTreeMap<u64, Vec<usize>>,
    avg_store_per_region: f64,
) -> Option<u64> {
    let lightest = |ids: &mut dyn Iterator<Item = &u64>| {
        let mut best: Option<(u64, f64)> = None;
        for id in ids {
            if let Some(queue) = queues.get(id) {
                let weight = queue.remaining as f64 / avg_store_per_region
                    + placements[id].len() as f64;
                if best.is_none_or(|(_, current)| weight < current) {
                    best = Some((*id, weight));
                }
            }
        }
        best.map(|(id, _)| id)
    };
    if let Some(id) = preferred.and_then(|ids| lightest(&mut ids.iter())) {
        return Some(id);
    }
    // Rotate ties so retries do not consistently favor the first store.
    let first = tidb_fastrand::uint64_n(placements.len() as u64) as usize;
    lightest(&mut placements.keys().cycle().skip(first).take(placements.len()))
}

fn weighted_placement(
    placements: &mut BTreeMap<u64, Vec<usize>>,
    mut queues: BTreeMap<u64, CandidateQueue>,
    regions: &[RegionInfo],
    total: usize,
) -> Option<()> {
    if total == 0 {
        return Some(());
    }
    let mut remaining = total;
    let mut memberships: usize = queues.values().map(|queue| queue.remaining).sum();
    let mut selected = vec![false; regions.len()];
    let mut store = find_next_store(None, &queues, placements, memberships as f64 / remaining as f64);
    while remaining > 0 {
        let id = store?;
        let index = queues.get_mut(&id)?.indexes.find(|&index| !selected[index])?;
        selected[index] = true;
        remaining -= 1;
        let affected = &regions[index].all_stores;
        for id in affected {
            if let Some(queue) = queues.get_mut(id) {
                queue.remaining -= 1;
                memberships -= 1;
                if queue.remaining == 0 {
                    queues.remove(id);
                }
            }
        }
        placements.get_mut(&id)?.push(index);
        if remaining > 0 {
            // Go checks only stores affected by this assignment first.
            store = find_next_store(Some(affected), &queues, placements, memberships as f64 / remaining as f64);
        }
    }
    Some(())
}

/// Go `balanceBatchCopTask`: keep pinned regions, then try the continuity
/// placement and the greedy weighted placement. Move the region records
/// once the winning placement is known.
pub(crate) fn balance_batch_cop_task(
    alive_stores: &[tidb_proto::metapb::Store],
    original_tasks: Vec<BatchCopTask>,
    balance_with_continuity: bool,
    continuous: usize,
    all_region_infos: Vec<RegionInfo>,
) -> Vec<BatchCopTask> {
    if original_tasks.is_empty() {
        return original_tasks;
    }
    let stores: BTreeMap<_, _> = alive_stores.iter().map(|store| (store.id, store)).collect();
    let mut placements: BTreeMap<_, Vec<usize>> = stores.keys().map(|&id| (id, Vec::new())).collect();
    let mut candidates = Vec::new();
    for (index, region) in all_region_infos.iter().enumerate() {
        let mut valid = region.all_stores.iter().filter(|id| stores.contains_key(id));
        let Some(id) = valid.next() else {
            return original_tasks;
        };
        if valid.next().is_some() {
            candidates.push(index);
        } else {
            placements.get_mut(id).expect("known store").push(index);
        }
    }
    let Some(queues) = candidate_queues(&placements, &all_region_infos, &candidates) else {
        return original_tasks;
    };
    let continuity = balance_with_continuity.then(|| {
        balance_batch_cop_task_with_continuity(&placements, &all_region_infos, &candidates, continuous)
    }).flatten();
    let placements = match continuity {
        Some(plan) if is_balance(check_batch_cop_task_balance(&plan, continuous)) => plan,
        alternate => {
            if weighted_placement(&mut placements, queues, &all_region_infos, candidates.len()).is_none() {
                return original_tasks;
            }
            match alternate {
                Some(plan) if !is_balance(check_batch_cop_task_balance(&placements, continuous)) => plan,
                _ => placements,
            }
        }
    };
    let mut regions: Vec<_> = all_region_infos.into_iter().map(Some).collect();
    placements.into_iter()
        .filter(|(_, indexes)| !indexes.is_empty())
        .map(|(id, indexes)| BatchCopTask {
            store_id: id,
            store_addr: stores[&id].address.clone(),
            region_infos: indexes.into_iter()
                .map(|index| regions[index].take().expect("region assigned once"))
                .collect(),
        })
        .collect()
}

/// Go `RegionVerID.String()` as `balanceBatchCopTask`'s region key.
fn region_key(region: &RegionInfo) -> (u64, u64, u64) {
    let ver = region.region.ver_id();
    (ver.id, ver.conf_ver, ver.ver)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(id: u64) -> tidb_proto::metapb::Store {
        tidb_proto::metapb::Store {
            id,
            address: format!("tiflash-{id}:3930"),
            ..Default::default()
        }
    }

    fn region(id: u64, all_stores: Vec<u64>) -> RegionInfo {
        RegionInfo {
            region: tikv_client::RegionWithLeader::from(tikv_client::RegionWithLeaderData {
                region: tidb_proto::metapb::Region {
                    id,
                    region_epoch: Some(tidb_proto::metapb::RegionEpoch {
                        conf_ver: 1,
                        version: 1,
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }),
            info: crate::mpp_client::RegionRangePlan::Native(tidb_proto::coprocessor::RegionInfo {
                region_id: id,
                ..Default::default()
            }),
            all_stores,
            partition_index: 0,
        }
    }

    fn task(store_id: u64, regions: Vec<RegionInfo>) -> BatchCopTask {
        BatchCopTask {
            store_id,
            store_addr: format!("tiflash-{store_id}:3930"),
            region_infos: regions,
        }
    }

    #[test]
    fn partitioned_store_tasks_move_keys_from_their_own_input_group() {
        let start = b"a".to_vec();
        let start_ptr = start.as_ptr();
        let mut inputs = [
            Ranges::Logical(vec![tidb_kv::KeyRange::new(start.into(), b"b".as_slice().into())]),
            Ranges::Logical(vec![tidb_kv::KeyRange::new(b"x".as_slice().into(), b"y".as_slice().into())]),
        ];
        let mut infos = Vec::new();
        for index in [1, 0] {
            let located = crate::mpp_client::plan_mpp_regions(
                &inputs[index],
                vec![region(index as u64 + 1, vec![]).region],
            )
            .pop()
            .unwrap();
            infos.push(RegionInfo {
                region: located.region,
                info: located.info,
                all_stores: Vec::new(),
                partition_index: index as i64,
            });
        }
        let tasks = store_tasks(vec![task(1, infos)], &[21, 35], &mut inputs);
        let tables = &tasks[0].partition_table_regions;
        assert_eq!(tables[0].physical_table_id, 21);
        assert_eq!(tables[0].regions[0].ranges[0].start.as_ptr(), start_ptr);
        assert_eq!(tables[1].physical_table_id, 35);
        assert_eq!(tables[1].regions[0].ranges[0].start.as_ref(), b"x");
    }

    fn counts(tasks: &[BatchCopTask]) -> BTreeMap<String, usize> {
        tasks
            .iter()
            .map(|task| (task.store_addr.clone(), task.region_infos.len()))
            .collect()
    }

    fn alive(all_zones: &[u64], tidb_zone: &[u64]) -> AliveStores {
        AliveStores {
            stores_in_all_zones: Vec::new(),
            store_ids_in_all_zones: all_zones.iter().copied().collect(),
            store_ids_in_tidb_zone: tidb_zone.iter().copied().collect(),
        }
    }

    /// Go `TestAliveStoreSkipCheck`.
    #[test]
    fn test_alive_store_skip_check() {
        let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/mockNoAliveTiFlash", "return(false)");
        let used_tiflash_stores_map = BTreeSet::from([1, 2, 3]);
        let can_skip = |alive_stores: &mut AliveStores, policy, min_replica_num| {
            can_skip_check_alive_stores(alive_stores, &used_tiflash_stores_map, policy, 2, min_replica_num)
        };

        {
            // Non closest_replica; min replica num is 1.
            let mut alive_stores = alive(&[1, 2, 3], &[1]);
            // 1, 2, 3 is alive, can skip check.
            assert!(can_skip(&mut alive_stores, ReplicaRead::ClosestAdaptive, 1));
            assert!(can_skip(&mut alive_stores, ReplicaRead::AllReplicas, 1));

            // 1, 2 is alive, cannot skip check.
            alive_stores.store_ids_in_all_zones = BTreeSet::from([1, 2]);
            assert!(!can_skip(&mut alive_stores, ReplicaRead::ClosestAdaptive, 1));
            assert!(!can_skip(&mut alive_stores, ReplicaRead::AllReplicas, 1));
        }

        {
            // Non closest_replica; min replica num is 2.
            // 1, 2, 3 is alive, can skip check.
            let mut alive_stores = alive(&[1, 2, 3], &[1, 2, 3]);
            assert!(can_skip(&mut alive_stores, ReplicaRead::ClosestAdaptive, 2));
            assert!(can_skip(&mut alive_stores, ReplicaRead::AllReplicas, 2));

            // 1, 2 is alive, can skip check.
            alive_stores.store_ids_in_all_zones = BTreeSet::from([1, 2]);
            assert!(can_skip(&mut alive_stores, ReplicaRead::ClosestAdaptive, 2));
            assert!(can_skip(&mut alive_stores, ReplicaRead::AllReplicas, 2));
        }

        for min_replica_num in [1, 2] {
            // closest_replica(always need check).
            for tidb_zone in [&[1][..], &[1, 2], &[1, 2, 3]] {
                let mut alive_stores = alive(&[1, 2, 3], tidb_zone);
                assert!(!can_skip(&mut alive_stores, ReplicaRead::ClosestReplicas, min_replica_num));
            }
        }
    }

    /// Go `TestCheckAliveStore`.
    #[test]
    fn test_check_alive_store() {
        let _fp = tidb_failpoint::enable_for_test("github.com/pingcap/tidb/pkg/store/copr/mockNoAliveTiFlash", "return(false)");
        let used_tiflash_stores_map = BTreeSet::from([1, 2, 3]);
        let used_tiflash_stores = [
            vec![1, 2], // region-1
            vec![2, 3], // region-2
            vec![3],    // region-3
        ];
        let tasks: Vec<LocatedRegion> = (1..=3)
            .map(|id| {
                let RegionInfo { region, info, .. } = region(id, Vec::new());
                LocatedRegion {
                    region,
                    info,
                    partition_index: 0,
                }
            })
            .collect();
        let min_replica_num = 0;
        let check = |mut alive_stores: AliveStores, max_allowed_remote| {
            check_alive_store(
                &mut alive_stores,
                &used_tiflash_stores,
                &used_tiflash_stores_map,
                ReplicaRead::ClosestReplicas,
                2,
                &tasks,
                min_replica_num,
                max_allowed_remote,
            )
            .into_iter()
            .map(|region| region.id)
            .collect::<Vec<_>>()
        };

        // Test closest_replica. 2 remote region, 1 tidb zone region.
        assert_eq!(check(alive(&[1, 2, 3], &[1]), 1), [2, 3]);
        assert_eq!(check(alive(&[1, 2, 3], &[1]), 3), [0_u64; 0]);
        // Store 3 is not alive: region-3 has no alive store.
        assert_eq!(check(alive(&[1, 2], &[1]), 3), [3]);
        assert_eq!(check(alive(&[], &[]), 3), [1, 2, 3]);
    }

    /// Go `TestBalanceBatchCopTaskWithEmptyTaskSet`.
    #[test]
    fn an_empty_task_set_stays_empty() {
        assert!(balance_batch_cop_task(&[store(1)], Vec::new(), false, 20, Vec::new()).is_empty());
    }

    /// Every region reaches one of its own stores, and regions with two
    /// replicas spread evenly across both.
    #[test]
    fn regions_are_balanced_across_the_stores_that_hold_them() {
        let regions: Vec<_> = (1..=10).map(|id| region(id, vec![1, 2])).collect();
        let original = vec![task(1, regions.clone())];
        let tasks = balance_batch_cop_task(&[store(1), store(2)], original, false, 20, regions);
        assert_eq!(
            counts(&tasks),
            BTreeMap::from([
                ("tiflash-1:3930".to_owned(), 5),
                ("tiflash-2:3930".to_owned(), 5)
            ])
        );
    }

    /// A region whose only replica is on one store goes there.
    #[test]
    fn a_region_with_one_alive_store_stays_on_it() {
        let regions = vec![region(1, vec![2]), region(2, vec![1, 2])];
        let original = vec![task(2, regions.clone())];
        let tasks = balance_batch_cop_task(&[store(1), store(2)], original, false, 20, regions);
        let placed: BTreeMap<u64, String> = tasks
            .iter()
            .flat_map(|task| {
                task.region_infos
                    .iter()
                    .map(|region| (region.region.region.id, task.store_addr.clone()))
            })
            .collect();
        assert_eq!(placed[&1], "tiflash-2:3930");
        assert_eq!(placed.len(), 2);
    }

    /// Go gives up balancing when a region has no alive store.
    #[test]
    fn a_region_without_an_alive_store_keeps_the_original_tasks() {
        let regions = vec![region(1, vec![3])];
        let original = vec![task(3, regions.clone())];
        let tasks = balance_batch_cop_task(&[store(1)], original.clone(), false, 20, regions);
        assert_eq!(tasks, original);
    }

    /// Go `balanceScore`.
    #[test]
    fn balance_scores_follow_go() {
        assert_eq!(balance_score(10, 0, 20), i64::from(i32::MIN));
        assert_eq!(balance_score(30, 15, 20), MAX_BALANCE_SCORE);
        assert_eq!(balance_score(150, 100, 20), 50);
        assert!(is_balance(85));
        assert!(!is_balance(84));
    }

    #[test]
    fn duplicate_region_key_for_an_eligible_store_preserves_the_original_tasks() {
        let regions = vec![region(1, vec![1, 2]), region(1, vec![2, 3])];
        let original = vec![task(2, regions.clone())];
        let balanced = balance_batch_cop_task(
            &[store(1), store(2), store(3)],
            original.clone(),
            true,
            20,
            regions,
        );
        assert_eq!(balanced, original);
    }

    /// Go `filterAllStoresAccordingToTiFlashReplicaRead`.
    #[test]
    fn replica_read_policies_filter_stores_as_go_does() {
        let alive = AliveStores {
            stores_in_all_zones: vec![store(1), store(2), store(3)],
            store_ids_in_all_zones: BTreeSet::from([1, 2, 3]),
            store_ids_in_tidb_zone: BTreeSet::from([3]),
        };
        assert_eq!(
            filter_all_stores_according_to_tiflash_replica_read(
                &[1, 2, 4],
                &alive,
                ReplicaRead::AllReplicas
            ),
            (vec![1, 2], false)
        );
        assert_eq!(
            filter_all_stores_according_to_tiflash_replica_read(
                &[1, 2],
                &alive,
                ReplicaRead::ClosestAdaptive
            ),
            (vec![1, 2], true)
        );
        assert_eq!(
            filter_all_stores_according_to_tiflash_replica_read(
                &[1, 2],
                &alive,
                ReplicaRead::ClosestReplicas
            ),
            (vec![3], true)
        );
        assert_eq!(
            filter_all_stores_according_to_tiflash_replica_read(
                &[3, 1],
                &alive,
                ReplicaRead::ClosestReplicas
            ),
            (vec![3], false)
        );
    }

    /// Go `testUseColumnarFTSConfig`.
    #[test]
    fn a_full_text_query_keeps_to_the_autoscaler_unless_columnar_nodes_take_it() {
        for bits in 0..16_u8 {
            let bit = |index: u8| bits & (1 << index) != 0;
            let (auto_scaler, columnar, columnar_fts, fts) = (bit(0), bit(1), bit(2), bit(3));
            let mut config = tidb_config::config_tree::config::Config::default();
            config.use_auto_scaler = auto_scaler;
            config.use_columnar = columnar;
            config.use_columnar_fts = columnar_fts;
            assert_eq!(
                should_dispatch_to_auto_scaler_for_disaggregated_tiflash(&config, fts),
                auto_scaler && (!columnar || (fts && !columnar_fts)),
                "{auto_scaler} {columnar} {columnar_fts} fts={fts}"
            );
        }
    }
}
