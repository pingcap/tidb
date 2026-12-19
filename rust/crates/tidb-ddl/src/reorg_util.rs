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

//! Go `pkg/ddl/reorg_util.go`: the table size a NextGen reorganization sizes
//! its concurrency and node count by.

use tidb_log::{Field, Value};

const MIB: i64 = 1 << 20;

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
    let Some(pd_cli) = store.pd_http_client() else {
        tidb_ddl_logutil::ddl_logger().warn(
            "failed to get PD HTTP client for calculating table size",
            &[
                Field::new("tableID", Value::I64(table.id)),
                Field::new("error", Value::Str("pd http client unavailable".to_owned())),
            ],
        );
        return 0;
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
            match get_pd_region_stats(store, &pd_cli, pid) {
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

/// The store's codec encoding of a region key range.
fn encode_region_range<S: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<S>,
    start: &[u8],
    end: &[u8],
) -> Result<(Vec<u8>, Vec<u8>), String> {
    Ok(match store.store().keyspace() {
        tikv_client::request::Keyspace::Enable { keyspace_id } => {
            tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, keyspace_id)
                .map_err(|error| error.to_string())?
                .encode_region_range(start, end)
        }
        _ => tikv_client::request::ApiV1Codec::new(tikv_client::request::KeyMode::Txn).encode_region_range(start, end),
    })
}

/// Go `estimateTableSizeByID`: the sum of the approximate sizes of the
/// physical table's record regions, 128 regions a page.
fn estimate_table_size_by_id<S: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<S>,
    pd_cli: &tikv_client::pd_http::Client,
    pid: i64,
) -> Result<i64, String> {
    let (sk, ek) = tidb_tablecodec::table_key::get_table_handle_key_range(pid);
    let (mut start, end) = encode_region_range(store, &sk, &ek)?;
    let mut total_size = 0;
    loop {
        let region_infos = tidb_store_driver_txn::cluster_http::block_on_pd_http(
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

/// Go `Helper.GetPDRegionStats(ctx, pid, false)`.
fn get_pd_region_stats<S: tikv_client::PdClient>(
    store: &tidb_kv::driver::tikv_store::TikvStore<S>,
    pd_cli: &tikv_client::pd_http::Client,
    pid: i64,
) -> Result<tikv_client::pd_http::RegionStats, String> {
    let start = tidb_tablecodec::table_key::gen_table_prefix(pid);
    let end = tidb_kv::Key::from(start.clone()).prefix_next().into_bytes();
    let (start, end) = encode_region_range(store, &start, &end)?;
    tidb_store_driver_txn::cluster_http::block_on_pd_http(
        pd_cli.get_region_status_by_key_range(&tikv_client::pd_http::KeyRange::new(start, end), false),
    )
}
