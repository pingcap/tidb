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

//! Go `pkg/server/handler/tikvhandler`'s region handlers over the store's
//! region cache and PD: `RegionHandler` (`/regions/meta`,
//! `/regions/{regionID}`) and `TableHandler`'s `regions`, `ranges` and
//! `disk-usage` operations, with `handler.RegionMeta` /
//! `TikvHandlerTool.GetRegionsMeta`. Go registers them only for a TiKV
//! store (`s.cfg.Store == config.StoreTypeTiKV`).

use serde::Serialize;
use tidb_gocontext::Context;
use tidb_kv::pd_client::{PdClient, Region};
use tidb_kv::region_map::RegionStore;
use tidb_proto::metapb;

/// The catalog the handlers read (Go `TikvHandlerTool.Schema()`).
pub type Schema = dyn Fn() -> tidb_infoschema::SessionExtendedInfoSchema + Send + Sync;

fn is_zero_u64(value: &u64) -> bool {
    *value == 0
}

fn is_zero_i32(value: &i32) -> bool {
    *value == 0
}

fn is_false(value: &bool) -> bool {
    !*value
}

/// Go `metapb.Peer` through `encoding/json` (gogoproto `omitempty` tags).
#[derive(Serialize)]
struct PeerJson {
    #[serde(skip_serializing_if = "is_zero_u64")]
    id: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    store_id: u64,
    #[serde(skip_serializing_if = "is_zero_i32")]
    role: i32,
    #[serde(skip_serializing_if = "is_false")]
    is_witness: bool,
}

impl From<&metapb::Peer> for PeerJson {
    fn from(peer: &metapb::Peer) -> Self {
        Self {
            id: peer.id,
            store_id: peer.store_id,
            role: peer.role,
            is_witness: peer.is_witness,
        }
    }
}

/// Go `metapb.RegionEpoch` through `encoding/json`.
#[derive(Serialize)]
struct RegionEpochJson {
    #[serde(skip_serializing_if = "is_zero_u64")]
    conf_ver: u64,
    #[serde(skip_serializing_if = "is_zero_u64")]
    version: u64,
}

/// Go `handler.RegionMeta`.
#[derive(Serialize)]
struct RegionMeta {
    region_id: u64,
    leader: Option<PeerJson>,
    peers: Option<Vec<PeerJson>>,
    region_epoch: Option<RegionEpochJson>,
}

impl RegionMeta {
    fn of(region_id: u64, region: &Region) -> Self {
        Self {
            region_id,
            leader: region.leader.as_ref().map(PeerJson::from),
            // Go's nil `Meta.Peers` marshals as `null`.
            peers: (!region.meta.peers.is_empty()).then(|| region.meta.peers.iter().map(PeerJson::from).collect()),
            region_epoch: region
                .meta
                .region_epoch
                .as_ref()
                .map(|epoch| RegionEpochJson { conf_ver: epoch.conf_ver, version: epoch.version }),
        }
    }
}

/// Go `RegionCache.PDClient()`.
fn pd_client(store: &dyn RegionStore) -> Result<&dyn PdClient, String> {
    store.pd_client().ok_or_else(|| "region cache unavailable".to_owned())
}

/// Go `TikvHandlerTool.GetRegionsMeta`.
fn get_regions_meta(store: &dyn RegionStore, region_ids: &[u64]) -> Result<Vec<RegionMeta>, String> {
    let pd_cli = pd_client(store)?;
    region_ids
        .iter()
        .map(|&region_id| {
            let mut region =
                pd_cli.get_region_by_id(&Context::background(), region_id).map_err(|error| error.to_string())?;
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/server/handler/errGetRegionByIDEmpty", |val| {
                if val.bool() {
                    region = None;
                }
            });
            let region = region.ok_or_else(|| format!("region not found for regionID {region_id}"))?;
            Ok(RegionMeta::of(region_id, &region))
        })
        .collect()
}

/// Go `RangeDetail`.
#[derive(Serialize)]
struct RangeDetail {
    start_key: Option<String>,
    end_key: Option<String>,
    start_key_hex: String,
    end_key_hex: String,
}

/// Go `createRangeDetail`.
fn create_range_detail(start: &[u8], end: &[u8]) -> RangeDetail {
    RangeDetail {
        start_key: tidb_goruntime::go_json::bytes_text(start),
        end_key: tidb_goruntime::go_json::bytes_text(end),
        start_key_hex: hex(start),
        end_key_hex: hex(end),
    }
}

fn hex(bytes: &[u8]) -> String {
    tidb_goruntime::go_hex::encode_to_string(&bytes)
}

/// Go `RegionDetail`: its `RangeDetail` is embedded, so its fields come
/// first.
#[derive(Serialize)]
struct RegionDetail {
    #[serde(flatten)]
    range_detail: RangeDetail,
    region_id: u64,
    frames: Option<Vec<tidb_store_helper::FrameItem>>,
}

impl RegionDetail {
    /// Go `addTableInRange`.
    fn add_table_in_range(
        &mut self,
        db_name: &str,
        cur_table: &tidb_model::TableInfo,
        r: &mut tidb_store_helper::RegionFrameRange,
    ) {
        let t_name = cur_table.name.original().to_owned();
        let t_id = cur_table.id;
        let pi = cur_table.get_partition_info().map(|pi| pi.read().definitions.snapshot());
        let is_common_handle = cur_table.is_common_handle;
        let mut frames = Vec::new();
        for index in cur_table.indices.iter_deref() {
            let index = index.read();
            if index.primary && is_common_handle {
                continue;
            }
            match &pi {
                Some(definitions) => {
                    for def in definitions {
                        let name = format!("{t_name}({})", def.name.original());
                        if let Some(f) = r.get_index_frame(def.id, index.id, db_name, &name, index.name.original()) {
                            frames.push(f);
                        }
                    }
                }
                None => {
                    if let Some(f) = r.get_index_frame(t_id, index.id, db_name, &t_name, index.name.original()) {
                        frames.push(f);
                    }
                }
            }
        }

        match &pi {
            Some(definitions) => {
                for def in definitions {
                    let name = format!("{t_name}({})", def.name.original());
                    if let Some(f) = r.get_record_frame(def.id, db_name, &name, is_common_handle) {
                        frames.push(f);
                    }
                }
            }
            None => {
                if let Some(f) = r.get_record_frame(t_id, db_name, &t_name, is_common_handle) {
                    frames.push(f);
                }
            }
        }
        if !frames.is_empty() {
            self.frames.get_or_insert_with(Vec::new).extend(frames);
        }
    }
}

/// Go `IndexRegions`.
#[derive(Serialize)]
struct IndexRegions {
    name: String,
    id: i64,
    regions: Vec<RegionMeta>,
}

/// Go `TableRegions`.
#[derive(Serialize)]
struct TableRegions {
    name: String,
    id: i64,
    record_regions: Vec<RegionMeta>,
    indices: Vec<IndexRegions>,
}

/// Go `TableRanges`.
#[derive(Serialize)]
struct TableRanges {
    name: String,
    id: i64,
    table: RangeDetail,
    record: RangeDetail,
    index: RangeDetail,
    #[serde(skip_serializing_if = "Option::is_none")]
    indices: Option<std::collections::BTreeMap<String, RangeDetail>>,
}

fn to_json(value: &impl Serialize) -> Result<String, String> {
    serde_json::to_string(value).map_err(|error| error.to_string())
}

/// The region store and the schema a TiKV node answers from.
fn region_sources<'a>(r: &'a crate::http_status::Request<'_>) -> Result<(&'a dyn RegionStore, &'a Schema), String> {
    use crate::http_status::served;
    Ok((served(&r.server.regions)?.as_ref(), served(&r.server.schema)?.as_ref()))
}

/// Go `RegionHandler.ServeHTTP`: `/regions/meta`, `/regions/hot` and
/// `/regions/{regionID}`.
pub(crate) fn region_response(r: &crate::http_status::Request<'_>) -> Result<String, String> {
    let (store, schema) = region_sources(r)?;
    match r.vars.first() {
        Some(region_id) => region_detail(store, schema, region_id),
        None if r.path == "/regions/meta" => regions_meta(store),
        None => regions_hot(store, schema),
    }
}

/// Go `opTableRegions`, `opTableRanges`, `opTableDiskUsage`, `opTableScatter`
/// and `opStopTableScatter`.
#[derive(Clone, Copy)]
pub(crate) enum TableOp {
    Regions,
    Ranges,
    DiskUsage,
    Scatter,
    StopScatter,
}

/// Go `RegionHandler` for `RegionsMeta`: the meta regions (`[m, n)`).
fn regions_meta(store: &dyn RegionStore) -> Result<String, String> {
    let record_region_ids = store.list_region_ids_in_key_range(b"m", b"n")?;
    to_json(&get_regions_meta(store, &record_region_ids)?)
}

/// Go `RegionHandler` for `/regions/{regionID}`.
fn region_detail(store: &dyn RegionStore, schema: &Schema, region_id: &str) -> Result<String, String> {
    let region_id_int = tidb_go_strconv::parse_int(region_id, 0, 64).map_err(|(_, error)| error.to_string())?;
    let region_id = region_id_int as u64;

    // locate region
    let (start_key, end_key) = store.locate_region_by_id(region_id)?;
    let mut frame_range = tidb_store_helper::new_region_frame_range(&start_key, &end_key)?;

    // create RegionDetail from RegionFrameRange
    let mut region_detail = RegionDetail {
        range_detail: create_range_detail(&start_key, &end_key),
        region_id,
        frames: None,
    };
    let catalog = schema();
    // Since we need a database's name for each frame, and a table's database
    // name can not get from table's ID directly, walk every table.
    for database in catalog.stored_schemas() {
        let database = database.read();
        if tidb_metadef::db::is_mem_db(database.name.lowercase()) {
            continue;
        }
        for table in catalog.schema_table_infos(database.name.original()).map_err(|e| e.to_string())? {
            region_detail.add_table_in_range(database.name.original(), &table.read(), &mut frame_range);
        }
    }
    to_json(&region_detail)
}

/// Go `TableHandler.getRegionsByID`.
fn get_regions_by_id(
    store: &dyn RegionStore,
    table: &tidb_model::TableInfo,
    id: i64,
    name: &str,
) -> Result<TableRegions, String> {
    let pd_cli = pd_client(store)?;
    let metas = |start: &[u8], end: &[u8]| -> Result<Vec<RegionMeta>, String> {
        let range = tidb_proto::pdpb::KeyRange { start_key: start.to_vec(), end_key: end.to_vec() };
        let opts = tikv_client::RegionScanOptions { allow_follower_handle: true, ..Default::default() };
        let regions =
            pd_cli.batch_scan_regions(&Context::background(), &[range], 0, opts).map_err(|error| error.to_string())?;
        Ok(regions.iter().map(|region| RegionMeta::of(region.meta.id, region)).collect())
    };
    // for record
    let (start_key, end_key) = tidb_tablecodec::table_key::get_table_handle_key_range(id);
    let record_regions = metas(&start_key, &end_key)?;

    // for indices
    let mut indices = Vec::new();
    for index in table.indices.iter_deref() {
        let index = index.read();
        let (start_key, end_key) = tidb_tablecodec::get_table_index_key_range(id, index.id);
        indices.push(IndexRegions {
            name: index.name.original().to_owned(),
            id: index.id,
            regions: metas(&start_key, &end_key)?,
        });
    }

    Ok(TableRegions {
        name: name.to_owned(),
        id,
        record_regions,
        indices,
    })
}

/// Go `createTableRanges`.
fn create_table_ranges(tbl_id: i64, tbl_name: &str, table: &tidb_model::TableInfo) -> TableRanges {
    use tidb_tablecodec::table_key::{encode_table_index_prefix, encode_table_prefix, gen_table_index_prefix, gen_table_record_prefix};
    let index_prefix = gen_table_index_prefix(tbl_id);
    let record_prefix = gen_table_record_prefix(tbl_id);
    let table_end = encode_table_prefix(tbl_id + 1);
    let mut ranges = TableRanges {
        name: tbl_name.to_owned(),
        id: tbl_id,
        table: create_range_detail(&encode_table_prefix(tbl_id), &table_end),
        record: create_range_detail(&record_prefix, &table_end),
        index: create_range_detail(&index_prefix, &record_prefix),
        indices: None,
    };
    let indexes: Vec<_> = table.indices.iter_deref().collect();
    if !indexes.is_empty() {
        let mut index_ranges = std::collections::BTreeMap::new();
        for index in indexes {
            let index = index.read();
            let start = encode_table_index_prefix(tbl_id, index.id);
            let end = encode_table_index_prefix(tbl_id, index.id + 1);
            index_ranges.insert(index.name.original().to_owned(), create_range_detail(&start, &end));
        }
        ranges.indices = Some(index_ranges);
    }
    ranges
}

/// Go `TableHandler.ServeHTTP`.
pub(crate) fn table_response(r: &crate::http_status::Request<'_>, op: TableOp) -> Result<String, String> {
    let (store, schema) = region_sources(r)?;
    let (db_name, table_name) = (r.vars[0], r.vars[1]);
    if matches!(op, TableOp::Scatter | TableOp::StopScatter) {
        // supports partition table, only get one physical table, prevent too many scatter schedulers.
        let (table, physical_id) = crate::mvcc_routes::get_table(schema, db_name, table_name)?;
        let handle = if matches!(op, TableOp::Scatter) {
            handle_scatter_table_request
        } else {
            handle_stop_scatter_table_request
        };
        let tbl = table.read();
        return handle(store, &r.server.security, &tbl, physical_id);
    }
    let (table_name, _) = crate::mvcc_routes::extract_table_and_partition_name(table_name);
    let catalog = schema();
    let Some((_, table)) = catalog.table_info_by_name(db_name, table_name) else {
        return Err(format!("[schema:1146]Table '{db_name}.{table_name}' doesn't exist"));
    };
    let meta = table.read();
    let partitions = meta.get_partition_info().map(|pi| pi.read().definitions.snapshot());
    match op {
        TableOp::Regions => match partitions {
            // Partitioned table.
            Some(definitions) => {
                let data = definitions
                    .iter()
                    .map(|def| get_regions_by_id(store, &meta, def.id, def.name.original()))
                    .collect::<Result<Vec<_>, _>>()?;
                to_json(&(!data.is_empty()).then_some(data))
            }
            None => to_json(&get_regions_by_id(store, &meta, meta.id, meta.name.original())?),
        },
        TableOp::Ranges => match partitions {
            // Partitioned table.
            Some(definitions) => {
                let data: Vec<_> = definitions
                    .iter()
                    .map(|def| create_table_ranges(def.id, def.name.original(), &meta))
                    .collect();
                to_json(&(!data.is_empty()).then_some(data))
            }
            None => to_json(&create_table_ranges(meta.id, meta.name.original(), &meta)),
        },
        _ => {
            // Go `handleDiskUsageRequest`: `GetPDRegionStats(ctx, id, false).StorageSize`.
            let client = tidb_store_helper::try_get_pdhttp_client(store)
                .ok_or_else(|| tidb_store_helper::PD_HTTP_CLIENT_UNAVAILABLE.to_owned())?;
            let stats = tidb_kv::driver::tikv_store::block_on_pd(tidb_store_helper::get_pd_region_stats(
                &client,
                store.keyspace(),
                meta.id,
                false,
            ))?;
            to_json(&stats.storage_size)
        }
    }
}

/// Go `RegionHandler` for `RegionHot`: `ScrapeHotInfo` of the hot writes and
/// reads, each hot region with the table or index its range covers.
fn regions_hot(store: &dyn RegionStore, schema: &Schema) -> Result<String, String> {
    let catalog = schema();
    let hot_read = tidb_store_helper::scrape_hot_info(store, tidb_store_helper::HotType::Read, &catalog)?;
    let hot_write = tidb_store_helper::scrape_hot_info(store, tidb_store_helper::HotType::Write, &catalog)?;
    to_json(&std::collections::BTreeMap::from([("read", hot_read), ("write", hot_write)]))
}

use tidb_go_url::query_escape_string as query_escape;

/// Go `TableHandler.getPDAddr`.
fn get_pd_addr(store: &dyn RegionStore) -> Result<Vec<String>, String> {
    let pd_addrs = store.get_pd_addrs()?;
    if pd_addrs.is_empty() {
        return Err("pd unavailable".to_owned());
    }
    Ok(pd_addrs)
}

/// Go `TableHandler.addScatterSchedule`: a PD `scatter-range` scheduler over
/// `[start_key, end_key)`.
fn add_scatter_schedule(
    store: &dyn RegionStore,
    security: &tidb_pd_client::ClusterSecurity,
    start_key: &[u8],
    end_key: &[u8],
    name: &str,
) -> Result<(), String> {
    let pd_addrs = get_pd_addr(store)?;
    let input = std::collections::BTreeMap::from([
        ("end_key", query_escape(end_key)),
        ("name", "scatter-range".to_owned()),
        ("range_name", name.to_owned()),
        ("start_key", query_escape(start_key)),
    ]);
    // Go `json.Marshal` escapes HTML characters.
    let v = tidb_stringutil::go_json_html_escape(
        &serde_json::to_string(&input).map_err(|error| error.to_string())?,
    );
    let schedule_url = format!(
        "{}://{}{}",
        tidb_store_driver_txn::cluster_http::internal_http_schema(security),
        pd_addrs[0],
        tikv_client::pd_http::SCHEDULERS
    );
    tidb_store_driver_txn::cluster_http::internal_http_client(security)?
        .post(schedule_url)
        .header("Content-Type", "application/json")
        .body(v)
        .send()
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Go `TableHandler.deleteScatterSchedule`.
fn delete_scatter_schedule(
    store: &dyn RegionStore,
    security: &tidb_pd_client::ClusterSecurity,
    name: &str,
) -> Result<(), String> {
    let pd_addrs = get_pd_addr(store)?;
    let schedule_url = format!(
        "{}://{}{}",
        tidb_store_driver_txn::cluster_http::internal_http_schema(security),
        pd_addrs[0],
        tikv_client::pd_http::scatter_range_scheduler_with_name(name)
    );
    tidb_store_driver_txn::cluster_http::internal_http_client(security)?
        .delete(schedule_url)
        .send()
        .map_err(|error| error.to_string())?;
    Ok(())
}

/// Go `TableHandler.handleScatterTableRequest`.
fn handle_scatter_table_request(
    store: &dyn RegionStore,
    security: &tidb_pd_client::ClusterSecurity,
    tbl: &tidb_model::TableInfo,
    table_id: i64,
) -> Result<String, String> {
    // for record
    let (start_key, end_key) = tidb_tablecodec::table_key::get_table_handle_key_range(table_id);
    let start_key = encode_bytes(&start_key);
    let end_key = encode_bytes(&end_key);
    let table_name = format!("{}-{table_id}", tbl.name.original());
    add_scatter_schedule(store, security, &start_key, &end_key, &table_name)
        .map_err(|error| format!("scatter record error: {error}"))?;
    // for indices
    for index in tbl.indices.iter_deref() {
        let index = index.read();
        let (start_key, end_key) = tidb_tablecodec::get_table_index_key_range(table_id, index.id);
        let start_key = encode_bytes(&start_key);
        let end_key = encode_bytes(&end_key);
        let name = format!("{table_name}-{}", index.name.original());
        add_scatter_schedule(store, security, &start_key, &end_key, &name)
            .map_err(|error| format!("scatter index({name}) error: {error}"))?;
    }
    to_json(&"success!")
}

/// Go `TableHandler.handleStopScatterTableRequest`.
fn handle_stop_scatter_table_request(
    store: &dyn RegionStore,
    security: &tidb_pd_client::ClusterSecurity,
    tbl: &tidb_model::TableInfo,
    table_id: i64,
) -> Result<String, String> {
    // for record
    let table_name = format!("{}-{table_id}", tbl.name.original());
    delete_scatter_schedule(store, security, &table_name)
        .map_err(|error| format!("stop scatter record error: {error}"))?;
    // for indices
    for index in tbl.indices.iter_deref() {
        let name = format!("{table_name}-{}", index.read().name.original());
        delete_scatter_schedule(store, security, &name)
            .map_err(|error| format!("delete scatter index({name}) error: {error}"))?;
    }
    to_json(&"success!")
}

/// Go `codec.EncodeBytes([]byte{}, key)`.
fn encode_bytes(key: &[u8]) -> Vec<u8> {
    let mut buffer = Vec::new();
    tidb_codec::encode_bytes(&mut buffer, key);
    buffer
}

#[cfg(test)]
pub(crate) mod hot_scatter_tests {
    use super::*;
    use crate::http_status::{route_answer, StatusRoutes};
    use std::io::{BufRead, Read, Write};
    use std::sync::Arc;
    use tidb_goruntime::sync::Mutex;

    /// A PD HTTP server answering each request with `reply(method, path)`,
    /// recording `(method, path, body)`.
    pub(crate) fn pd_fixture(
        reply: impl Fn(&str, &str) -> String + Send + 'static,
    ) -> (String, Arc<Mutex<Vec<(String, String, String)>>>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                let mut reader = std::io::BufReader::new(&mut stream);
                let mut request = String::new();
                reader.read_line(&mut request).unwrap();
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                }
                let mut body = vec![0; length];
                reader.read_exact(&mut body).unwrap();
                let mut parts = request.split_whitespace();
                let method = parts.next().unwrap().to_owned();
                let path = parts.next().unwrap().to_owned();
                let answer = reply(&method, &path);
                recorded.lock().unwrap().push((method, path, String::from_utf8(body).unwrap()));
                write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{answer}",
                    answer.len()
                )
                .unwrap();
            }
        });
        (address, requests)
    }

    pub(crate) struct Store {
        pub(crate) pd_http: Option<tikv_client::pd_http::Client>,
        pub(crate) pd_addrs: Vec<String>,
        pub(crate) regions: Vec<(u64, Vec<u8>, Vec<u8>)>,
    }

    impl std::fmt::Debug for Store {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("Store")
        }
    }

    impl RegionStore for Store {
        fn split_regions(&self, _: &tidb_gocontext::Context, _: Vec<Vec<u8>>, _: bool, _: Option<i64>) -> (Vec<u64>, Option<String>) {
            unreachable!()
        }
        fn wait_scatter_region_finish(&self, _: &tidb_gocontext::Context, _: u64, _: i64) -> Result<(), String> {
            unreachable!()
        }
        fn check_region_in_scattering(&self, _: u64) -> Result<bool, String> {
            unreachable!()
        }
        fn load_regions_in_key_range(&self, _: &[u8], _: &[u8]) -> Result<Vec<tidb_kv::region_map::RegionMeta>, String> {
            unreachable!()
        }
        fn pd_http_client(&self) -> Option<tikv_client::pd_http::Client> {
            self.pd_http.clone()
        }
        fn locate_region_by_id(&self, region_id: u64) -> Result<(Vec<u8>, Vec<u8>), String> {
            self.regions
                .iter()
                .find(|(id, _, _)| *id == region_id)
                .map(|(_, start, end)| (start.clone(), end.clone()))
                .ok_or_else(|| format!("region {region_id} not found"))
        }
        fn get_pd_addrs(&self) -> Result<Vec<String>, String> {
            Ok(self.pd_addrs.clone())
        }
    }

    fn table(id: i64, name: &str, indexes: &[(i64, &str)]) -> tidb_model::TableInfo {
        tidb_model::TableInfo {
            id,
            name: tidb_ast::CiString::new(name),
            state: tidb_model::SchemaState::PUBLIC,
            columns: vec![tidb_model::ColumnInfo {
                id: 1,
                name: tidb_ast::CiString::new("a"),
                offset: 0,
                state: tidb_model::SchemaState::PUBLIC,
                field_type: tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Long),
                ..tidb_model::ColumnInfo::default()
            }]
            .into(),
            indices: indexes
                .iter()
                .map(|(id, name)| tidb_model::IndexInfo {
                    id: *id,
                    name: tidb_ast::CiString::new(*name),
                    state: tidb_model::SchemaState::PUBLIC,
                    ..tidb_model::IndexInfo::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::TableInfo::default()
        }
    }

    fn schema_with(table: tidb_model::TableInfo) -> impl Fn() -> tidb_infoschema::SessionExtendedInfoSchema {
        move || {
            tidb_infoschema::SessionExtendedInfoSchema::init_with_db_infos(
                vec![tidb_model::GoShared::new(tidb_model::DBInfo {
                    id: 1,
                    name: tidb_ast::CiString::new("test"),
                    state: tidb_model::SchemaState::PUBLIC,
                    deprecated_tables: vec![table.clone_like_go()].into(),
                    ..tidb_model::DBInfo::default()
                })],
                Vec::new(),
                Vec::new(),
                1,
            )
        }
    }

    fn routes(store: Store, schema: impl Fn() -> tidb_infoschema::SessionExtendedInfoSchema + Send + Sync + 'static) -> StatusRoutes {
        routes_of(Arc::new(store), schema)
    }

    fn routes_of(
        regions: Arc<dyn RegionStore>,
        schema: impl Fn() -> tidb_infoschema::SessionExtendedInfoSchema + Send + Sync + 'static,
    ) -> StatusRoutes {
        StatusRoutes { regions: Some(regions), schema: Some(Arc::new(schema)), ..StatusRoutes::default() }
    }

    /// `/regions/meta` over a mock cluster with a region starting at each of
    /// `split_keys`.
    fn mock_cluster(split_keys: &[&[u8]]) -> (tidb_ddl::embedded_store::InProcessStack, impl Fn() -> Result<serde_json::Value, String>) {
        let stack = tidb_ddl::embedded_store::in_process_stack(&tidb_pd_client::ClusterSecurity::plaintext()).unwrap();
        let store = tidb_kv::tikv_region_store::TikvRegionStore::new((*stack.tikv_store).clone(), Vec::new());
        let codec = store.keyspace();
        stack.regions.split_arbitrary(&split_keys.iter().map(|key| codec.encode_key(key)).collect::<Vec<_>>());
        let routes = routes_of(Arc::new(store), schema_with(table(41, "t", &[])));
        let regions_meta =
            move || Ok(serde_json::from_str(&route_answer("GET", "/regions/meta", "", &routes).unwrap()?).unwrap());
        (stack, regions_meta)
    }

    /// Go `RegionHandler` for `RegionsMeta`: `ListRegionIDsInKeyRange` lists
    /// the region holding the range's end key too.
    #[test]
    fn regions_meta_lists_the_end_keys_region() {
        let (_stack, regions_meta) = mock_cluster(&[b"m", b"n"]);
        assert_eq!(regions_meta().unwrap().as_array().unwrap().len(), 2);
    }

    /// Go `GetRegionsMeta` asks PD for each region, not the region cache.
    #[test]
    fn regions_meta_answers_what_pd_has_now() {
        let (stack, regions_meta) = mock_cluster(&[b"m"]);
        let region = regions_meta().unwrap()[0].clone();
        assert_eq!(region["peers"].as_array().unwrap().len(), 1);
        stack.regions.add_peer(region["region_id"].as_u64().unwrap(), 1, 1_000);
        assert_eq!(regions_meta().unwrap()[0]["peers"].as_array().unwrap().len(), 2);
    }

    /// Go `GetRegionsMeta` of a region PD answers without its meta.
    #[test]
    fn regions_meta_names_the_region_pd_does_not_know() {
        let (_stack, regions_meta) = mock_cluster(&[b"m"]);
        let id = regions_meta().unwrap()[0]["region_id"].as_u64().unwrap();
        let _empty = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/server/handler/errGetRegionByIDEmpty",
            "return(true)",
        );
        assert_eq!(regions_meta().unwrap_err(), format!("region not found for regionID {id}"));
    }

    /// Go `TableHandler.ServeHTTP` drops the partition of `table(partition)`
    /// before it looks the table up.
    #[test]
    fn a_table_route_takes_a_partition_name() {
        let store = Store { pd_http: None, pd_addrs: Vec::new(), regions: Vec::new() };
        let schema = schema_with(table(41, "t", &[(1, "idx")]));
        let routes = routes(store, schema);
        let ranges = |path: &str| route_answer("GET", path, "", &routes).unwrap();
        let whole = ranges("/tables/test/t/ranges");
        assert!(whole.is_ok(), "{whole:?}");
        assert_eq!(ranges("/tables/test/t(p0)/ranges"), whole);
        assert!(ranges("/tables/test/u(p0)/ranges").is_err());
    }

    /// Go `TableHandler.handleScatterTableRequest` and
    /// `handleStopScatterTableRequest`: one PD `scatter-range` scheduler for
    /// the records and one per index, named `<table>-<id>[-<index>]`.
    #[test]
    fn table_scatter_adds_and_deletes_gos_schedulers() {
        let (address, requests) = pd_fixture(|_, _| "\"ok\"".to_owned());
        let store = Store { pd_http: None, pd_addrs: vec![address], regions: Vec::new() };
        let schema = schema_with(table(41, "t", &[(1, "idx")]));
        let routes = routes(store, schema);
        assert_eq!(
            route_answer("GET", "/tables/test/t/scatter", "", &routes).unwrap().unwrap(),
            "\"success!\""
        );
        assert_eq!(
            route_answer("GET", "/tables/test/t/stop-scatter", "", &routes).unwrap().unwrap(),
            "\"success!\""
        );
        let requests = requests.lock().unwrap().clone();
        let (start, end) = tidb_tablecodec::table_key::get_table_handle_key_range(41);
        let record: serde_json::Value = serde_json::from_str(&requests[0].2).unwrap();
        assert_eq!(
            (requests[0].0.as_str(), requests[0].1.as_str()),
            ("POST", "/pd/api/v1/schedulers")
        );
        assert_eq!(record["name"], "scatter-range");
        assert_eq!(record["range_name"], "t-41");
        assert_eq!(record["start_key"], query_escape(&encode_bytes(&start)));
        assert_eq!(record["end_key"], query_escape(&encode_bytes(&end)));
        let index: serde_json::Value = serde_json::from_str(&requests[1].2).unwrap();
        assert_eq!(index["range_name"], "t-41-idx");
        assert_eq!(
            requests[2..].iter().map(|(method, path, _)| (method.as_str(), path.as_str())).collect::<Vec<_>>(),
            [
                ("DELETE", "/pd/api/v1/schedulers/scatter-range-scheduler-t-41"),
                ("DELETE", "/pd/api/v1/schedulers/scatter-range-scheduler-t-41-idx"),
            ]
        );
    }

    /// Go `TestTikvRegionStatus`'s `TABLE_ID` cases: PD answers one region of
    /// each prefix asked for, and no key range covers the logical prefix of a
    /// partitioned table. Such a region has a NULL `TABLE_ID`, so a scan that
    /// names table IDs does not list it, and one that names none does.
    #[test]
    fn a_table_id_filter_leaves_out_regions_without_a_table() {
        fn hex(raw: &[u8]) -> String {
            tidb_goruntime::go_hex::encode_to_string(raw).to_uppercase()
        }
        let (address, _) = pd_fixture(|_, path| {
            let bounds = path
                .split_once('?')
                .map_or("", |(_, query)| query)
                .split('&')
                .filter_map(|pair| pair.split_once('='))
                .map(|(name, value)| {
                    let raw = percent_encoding::percent_decode_str(&value.replace('+', " ")).collect::<Vec<u8>>();
                    (name.to_owned(), hex(&raw))
                })
                .collect::<std::collections::HashMap<_, _>>();
            let bound = |name: &str| bounds.get(name).cloned().unwrap_or_default();
            let (start, end) = (bound("key"), bound("end_key"));
            // A region of its own for each table prefix.
            let id = (100..104)
                .find(|id| start == hex(&encode_bytes(&tidb_tablecodec::table_key::encode_table_prefix(*id))))
                .unwrap_or(1);
            format!(r#"{{"count":1,"regions":[{{"id":{id},"start_key":"{start}","end_key":"{end}"}}]}}"#)
        });
        let store = Store {
            pd_http: Some(
                tidb_kv::driver::tikv_store::new_pd_http_client_with_mock_service_discovery(
                    "test",
                    &[format!("http://{address}")],
                    Vec::new(),
                )
                .unwrap(),
            ),
            pd_addrs: Vec::new(),
            regions: Vec::new(),
        };
        let mut partitioned = table(100, "t", &[]);
        partitioned.partition = Some(tidb_model::GoShared::new(tidb_model::PartitionInfo {
            enable: true,
            partition_type: tidb_ast::PartitionType::HASH,
            expr: "`a`".to_owned(),
            num: 2,
            definitions: [(101, "p0"), (102, "p1")]
                .into_iter()
                .map(|(id, name)| tidb_model::PartitionDefinition {
                    id,
                    name: tidb_ast::CiString::new(name),
                    ..tidb_model::PartitionDefinition::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::PartitionInfo::default()
        }));
        let catalog = schema_with(partitioned)();
        let visibility = tidb_executor::infoschema_reader::SchemaVisibility::unrestricted();
        let rows = |tables: &[i64]| {
            let mut extractor = tidb_planner::memtable_predicate_extractor::TiKVRegionStatusExtractor::default();
            extractor.tables_id = tables.to_vec();
            tidb_executor::memtable_retrievers::set_data_for_tikv_region_status(Some(&extractor), &catalog, &store, &visibility)
                .unwrap()
                .iter()
                .map(|row| (row[0].int_bits().unwrap(), row[3].int_bits(), row[11].text()))
                .collect::<std::collections::BTreeSet<_>>()
        };
        assert_eq!(rows(&[100]), std::collections::BTreeSet::from([(101, Some(100), Some("p0".to_owned())), (102, Some(100), Some("p1".to_owned()))]));
        // An ID that names no table is skipped.
        assert!(rows(&[7]).is_empty());
    }
}
