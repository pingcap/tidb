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

//! The part of Go `pkg/store/helper` (`helper.go`) the PD-backed memory
//! tables read: `TryGetPDHTTPClient`, `GetRegions` and `GetPDRegionStats`
//! over the store's PD HTTP client; region-to-table attribution by key range
//! (`GetTablesInfoWithKeyRange`, `ParseRegionsTableInfos`,
//! `GetRegionsTableInfo`); and the hot-region scrape (`FetchHotRegion`,
//! `FetchRegionTableIndex`) with its region frames (`RegionFrameRange`,
//! `NewFrameItemFromRegionKey`, `GetRecordFrame`, `GetIndexFrame`).

// Every test binary runs on jemalloc, as the server binary does.
#[cfg(test)]
use tidb_jemalloc as _;
use tidb_kv::driver::tikv_store::block_on_pd;

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use tidb_tablecodec::table_key::{
    decode_key_head, decode_record_key, encode_table_prefix,
    get_table_handle_key_range, KeyHead, RecordHandle, TABLE_PREFIX, TABLE_SPLIT_KEY_LEN,
};
use tidb_kv::region_map::RegionStore;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::{DBInfo, GoShared, IndexInfo, PartitionDefinition};
use tikv_client::pd_http;
use tikv_client::request::Keyspace;

/// Go `helper.TryGetPDHTTPClient`'s failure for a store without PD.
pub const PD_HTTP_CLIENT_UNAVAILABLE: &str = "pd http client unavailable";

/// Go `helper.TryGetPDHTTPClient`: the store's PD HTTP client tagged with
/// the helper's caller ID, `None` for a store without PD.
pub fn try_get_pdhttp_client(store: &dyn RegionStore) -> Option<pd_http::Client> {
    store
        .pd_http_client()
        .map(|client| client.with_caller_id("tidb-store-helper"))
}

/// Go `kv.Key.PrefixNext`.
fn prefix_next(key: &[u8]) -> Vec<u8> {
    tidb_kv::Key::from(key.to_vec())
        .prefix_next()
        .as_bytes()
        .to_vec()
}

/// Go `Helper.GetRegions`: every region of the store's key range, from PD.
pub fn get_regions(client: &pd_http::Client, keyspace: Keyspace) -> Result<pd_http::RegionsInfo, String> {
    let (start_key, end_key) = keyspace.encode_region_range(&[], &[]);
    let key_range = pd_http::KeyRange::new(start_key, end_key);
    block_on_pd(client.get_regions_by_key_range(&key_range, -1))
}

/// The regions of one physical table's whole `t{id}` prefix, record and
/// index keys alike -- Go `memtableRetriever.getRegionsInfoForSingleTable`.
pub fn get_regions_by_table_prefix(
    client: &pd_http::Client,
    keyspace: Keyspace,
    table_id: i64,
) -> Result<pd_http::RegionsInfo, String> {
    let key_range = table_region_range(keyspace, table_id, false);
    block_on_pd(client.get_regions_by_key_range(&key_range, -1))
}

/// The regions of a table, or of its rows alone, as PD keys them: through
/// the store's codec, so in its keyspace.
fn table_region_range(keyspace: Keyspace, table_id: i64, no_index_stats: bool) -> pd_http::KeyRange {
    let start = if no_index_stats {
        tidb_tablecodec::table_key::gen_table_record_prefix(table_id)
    } else {
        encode_table_prefix(table_id)
    };
    let (start_key, end_key) = keyspace.encode_region_range(&start, &prefix_next(&start));
    pd_http::KeyRange::new(start_key, end_key)
}

/// Go `Helper.GetPDRegionStats`: PD's region statistics for the table's
/// whole `t{id}` prefix, or for its rows alone with `no_index_stats`.
pub async fn get_pd_region_stats(
    client: &pd_http::Client,
    keyspace: Keyspace,
    table_id: i64,
    no_index_stats: bool,
) -> Result<pd_http::RegionStats, tikv_client::Error> {
    let key_range = table_region_range(keyspace, table_id, no_index_stats);
    client.get_region_status_by_key_range(&key_range, false).await
}

/// Go `helper.TableInfo`: the table, partition or index a key range belongs
/// to.
#[derive(Clone, Debug)]
pub struct TableInfo {
    /// Go `DB`.
    pub db: GoShared<DBInfo>,
    /// Go `Table`.
    pub table: GoShared<tidb_model::TableInfo>,
    /// Go `Partition` when `IsPartition`.
    pub partition: Option<Arc<PartitionDefinition>>,
    /// Go `Index` when `IsIndex`.
    pub index: Option<GoShared<IndexInfo>>,
}

/// Go `helper.TableInfoWithKeyRange`: a table, partition or index with its
/// region key range as upper-case hex.
#[derive(Clone, Debug)]
pub struct TableInfoWithKeyRange {
    /// Go `TableInfo`.
    pub table_info: TableInfo,
    /// Go `StartKey`.
    pub start_key: String,
    /// Go `EndKey`.
    pub end_key: String,
}

/// Go `bytesKeyToHex`.
fn bytes_key_to_hex(key: &[u8]) -> String {
    hex::encode_upper(key)
}

/// Go `newTableInfoWithKeyRange`.
fn new_table_info_with_key_range(keyspace: Keyspace, table_info: TableInfo) -> TableInfoWithKeyRange {
    let physical_id = match &table_info.partition {
        None => table_info.table.read().id,
        Some(partition) => partition.id,
    };
    let (start, end) = match &table_info.index {
        None => get_table_handle_key_range(physical_id),
        Some(index) => tidb_tablecodec::get_table_index_key_range(physical_id, index.read().id),
    };
    let (start, end) = keyspace.encode_region_range(&start, &end);
    TableInfoWithKeyRange {
        table_info,
        start_key: bytes_key_to_hex(&start),
        end_key: bytes_key_to_hex(&end),
    }
}

/// Go `Helper.FilterMemDBs`.
pub fn filter_mem_dbs(mut schemas: Vec<GoShared<DBInfo>>) -> Vec<GoShared<DBInfo>> {
    schemas.retain(|db| !tidb_metadef::db::is_mem_db(db.read().name.lowercase()));
    schemas
}

/// The `filter` of the functions that walk the schemas, Go's `func` argument.
pub type Filter = fn(Vec<GoShared<DBInfo>>) -> Vec<GoShared<DBInfo>>;

/// Go `Helper.GetTablesInfoWithKeyRange`: every table (or partition) record
/// range and index range of the schemas `filter` keeps, sorted by start key.
pub fn get_tables_info_with_key_range(
    keyspace: Keyspace,
    is: &SessionExtendedInfoSchema,
    filter: Option<Filter>,
) -> Vec<TableInfoWithKeyRange> {
    let mut tables = Vec::new();
    let mut db_infos = is.all_schemas();
    if let Some(filter) = filter {
        db_infos = filter(db_infos);
    }
    for db in db_infos {
        let table_infos = is.schema_table_infos(db.read().name.original()).unwrap_or_default();
        for table in table_infos {
            let info = table.read();
            let definitions = info
                .partition
                .as_ref()
                .map(|partition| partition.read().definitions.map_visible(|definition| Arc::new(definition.clone())));
            let mut push = |partition: Option<&Arc<PartitionDefinition>>, index: Option<&GoShared<IndexInfo>>| {
                tables.push(new_table_info_with_key_range(keyspace, TableInfo {
                    db: db.clone(),
                    table: table.clone(),
                    partition: partition.cloned(),
                    index: index.cloned(),
                }));
            };
            // The records, then each index, of every physical table; a global
            // index is the logical table's.
            for index in std::iter::once(None).chain(info.indices.iter_deref().map(Some)) {
                match &definitions {
                    Some(definitions) if !index.as_ref().is_some_and(|index| index.read().global) => {
                        definitions.iter().for_each(|definition| push(Some(definition), index.as_ref()));
                    }
                    _ => push(None, index.as_ref()),
                }
            }
        }
    }
    tables.sort_by(|left, right| left.start_key.cmp(&right.start_key));
    tables
}

/// Go `isBeforeKeyRange` (`x` ends at or before `start_key`).
fn is_before_key_range(x_end_key: &str, start_key: &str) -> bool {
    !x_end_key.is_empty() && x_end_key <= start_key
}

/// Go `isBehindKeyRange` (`x` starts at or after `end_key`).
fn is_behind_key_range(x_start_key: &str, end_key: &str) -> bool {
    !end_key.is_empty() && x_start_key >= end_key
}

/// Go `isIntersecting`.
fn is_intersecting(x_start_key: &str, x_end_key: &str, y_start_key: &str, y_end_key: &str) -> bool {
    !is_before_key_range(x_end_key, y_start_key) && !is_behind_key_range(x_start_key, y_end_key)
}

/// Go `Helper.ParseRegionsTableInfos`: for each region, the tables,
/// partitions and indices its key range intersects. The first region past
/// the last table range reads an empty entry and ends the walk, so the
/// regions after it have no entry.
pub fn parse_regions_table_infos(
    regions: &[&pd_http::RegionInfo],
    tables: &[TableInfoWithKeyRange],
) -> HashMap<i64, Vec<TableInfo>> {
    let mut table_infos = HashMap::with_capacity(regions.len());
    if tables.is_empty() || regions.is_empty() {
        return table_infos;
    }
    // `tables` is sorted by `get_tables_info_with_key_range`.
    let mut regions = regions.to_vec();
    regions.sort_by(|left, right| left.start_key.cmp(&right.start_key));
    let mut idx = 0;
    'out: for region in regions {
        let infos = table_infos.entry(region.id).or_insert_with(Vec::new);
        infos.clear();
        while is_behind_key_range(&region.start_key, &tables[idx].end_key) {
            idx += 1;
            if idx >= tables.len() {
                break 'out;
            }
        }
        let mut i = idx;
        while i < tables.len()
            && is_intersecting(
                &region.start_key,
                &region.end_key,
                &tables[i].start_key,
                &tables[i].end_key,
            )
        {
            infos.push(tables[i].table_info.clone());
            i += 1;
        }
    }
    table_infos
}

/// Go `Helper.GetRegionsTableInfo`.
pub fn get_regions_table_info(
    keyspace: Keyspace,
    regions_info: &pd_http::RegionsInfo,
    is: &SessionExtendedInfoSchema,
    filter: Option<Filter>,
) -> HashMap<i64, Vec<TableInfo>> {
    let tables = get_tables_info_with_key_range(keyspace, is, filter);
    let regions = regions_info.regions.iter().collect::<Vec<_>>();
    parse_regions_table_infos(&regions, &tables)
}

/// Go `helper.RegionMetric`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct RegionMetric {
    /// Go `FlowBytes`.
    pub flow_bytes: u64,
    /// Go `MaxHotDegree`.
    pub max_hot_degree: i64,
    /// Go `Count`.
    #[serde(rename = "region_count")]
    pub count: i64,
}

/// Go `helper.HotRead` / `helper.HotWrite`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HotType {
    /// Go `HotRead`.
    Read,
    /// Go `HotWrite`.
    Write,
}

/// Go `Helper.FetchHotRegion`: each hot region PD reports as a leader, by
/// region ID. Go fills a map from PD's per-store map, a later store's entry
/// replacing an earlier one's; both are unordered there, and here the
/// stores are walked by ID and the regions listed by ID.
pub fn fetch_hot_region(
    client: &pd_http::Client,
    hot_type: HotType,
) -> Result<BTreeMap<u64, RegionMetric>, String> {
    let region_resp = match hot_type {
        HotType::Read => block_on_pd(client.get_hot_read_regions())?,
        HotType::Write => block_on_pd(client.get_hot_write_regions())?,
    };
    Ok(region_metrics(&region_resp))
}

/// The metric map Go `Helper.FetchHotRegion` builds from PD's answer.
pub fn region_metrics(
    region_resp: &pd_http::StoreHotPeersInfos,
) -> BTreeMap<u64, RegionMetric> {
    let mut stores = region_resp.as_leader.iter().collect::<Vec<_>>();
    stores.sort_by_key(|(store_id, _)| **store_id);
    let mut metric = BTreeMap::new();
    for (_, hot_regions) in stores {
        for region in &hot_regions.stats {
            metric.insert(
                region.region_id,
                RegionMetric {
                    flow_bytes: region.byte_rate as u64,
                    max_hot_degree: region.hot_degree,
                    count: 0,
                },
            );
        }
    }
    metric
}

/// Go `helper.FrameItem`: what one end of a region's key range names.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct FrameItem {
    /// Go `DBName`.
    pub db_name: String,
    /// Go `TableName`.
    pub table_name: String,
    /// Go `TableID`.
    pub table_id: i64,
    /// Go `IsRecord`.
    pub is_record: bool,
    /// Go `RecordID`, `omitempty`.
    #[serde(skip_serializing_if = "is_zero")]
    pub record_id: i64,
    /// Go `IndexName`, `omitempty`.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub index_name: String,
    /// Go `IndexID`, `omitempty`.
    #[serde(skip_serializing_if = "is_zero")]
    pub index_id: i64,
    /// Go `IndexValues`, `omitempty`.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub index_values: Vec<String>,
}

fn is_zero(value: &i64) -> bool {
    *value == 0
}

/// Go `helper.RegionFrameRange`: the frames at a region's two ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RegionFrameRange {
    /// Go `First`: start frame of the region
    pub first: FrameItem,
    /// Go `Last`: end frame of the region
    pub last: FrameItem,
}

/// Go `helper.NewRegionFrameRange` over a region's decoded key bounds.
pub fn new_region_frame_range(
    start_key: &[u8],
    end_key: &[u8],
) -> Result<RegionFrameRange, String> {
    let first = if start_key.is_empty() {
        // An empty start key starts at -infinity.
        FrameItem {
            index_id: i64::MIN,
            is_record: false,
            table_id: i64::MIN,
            ..FrameItem::default()
        }
    } else {
        new_frame_item_from_region_key(start_key)?
    };
    let last = if end_key.is_empty() {
        // An empty end key ends at +infinity.
        FrameItem {
            table_id: i64::MAX,
            index_id: i64::MAX,
            is_record: true,
            ..FrameItem::default()
        }
    } else {
        new_frame_item_from_region_key(end_key)?
    };
    Ok(RegionFrameRange { first, last })
}

/// Go `helper.NewFrameItemFromRegionKey`: an int handle is the record ID, a
/// common handle names the `PRIMARY` index with its values, an index key
/// carries its values; decode errors past the key head are ignored.
pub fn new_frame_item_from_region_key(key: &[u8]) -> Result<FrameItem, String> {
    let mut frame = FrameItem::default();
    match decode_key_head(key) {
        Ok(KeyHead::Record { table_id }) => {
            frame.table_id = table_id;
            frame.is_record = true;
            match decode_record_key(key) {
                Ok((_, RecordHandle::Int(handle))) => frame.record_id = handle,
                Ok((_, RecordHandle::Common(data))) => {
                    frame.index_name = "PRIMARY".to_owned();
                    if let Ok(values) = tidb_tablecodec::table_key::decode_values_bytes_to_strings(&data) {
                        frame.index_values = values;
                    }
                }
                Ok((_, RecordHandle::Partition { .. })) | Err(_) => {}
            }
            return Ok(frame);
        }
        Ok(KeyHead::Index { table_id, index_id }) => {
            frame.table_id = table_id;
            frame.index_id = index_id;
            if let Ok((_, _, values)) = tidb_tablecodec::table_key::decode_index_key(key) {
                frame.index_values = values;
            }
            return Ok(frame);
        }
        Err(_) => {}
    }
    if key.starts_with(TABLE_PREFIX) {
        // If SplitTable is enabled, the key may be `t{id}`.
        if key.len() == TABLE_SPLIT_KEY_LEN {
            frame.table_id = tidb_codec::decode_int(&key[TABLE_PREFIX.len()..])
                .map_or(0, |(_, table_id)| table_id);
            return Ok(frame);
        }
        // Go `tablecodec.DecodeKeyHead`'s error.
        if key.len() < TABLE_SPLIT_KEY_LEN {
            return Err("insufficient bytes to decode value".to_owned());
        }
        return Err(format!(
            "invalid key - {}",
            tidb_go_strconv::quote_bytes(key)
        ));
    }
    // A key before the table prefix is before every table; one after it is
    // after every table.
    if key < TABLE_PREFIX {
        frame.table_id = i64::MIN;
        frame.index_id = i64::MIN;
        frame.is_record = false;
    } else {
        frame.table_id = i64::MAX;
        frame.is_record = true;
    }
    Ok(frame)
}

impl RegionFrameRange {
    /// Go `RegionFrameRange.GetRecordFrame`.
    pub fn get_record_frame(
        &mut self,
        table_id: i64,
        db_name: &str,
        table_name: &str,
        is_common_handle: bool,
    ) -> Option<FrameItem> {
        let mut frame = if table_id == self.first.table_id && self.first.is_record {
            self.first.db_name = db_name.to_owned();
            self.first.table_name = table_name.to_owned();
            Some(self.first.clone())
        } else if table_id == self.last.table_id && self.last.is_record {
            self.last.db_name = db_name.to_owned();
            self.last.table_name = table_name.to_owned();
            Some(self.last.clone())
        } else if table_id >= self.first.table_id && table_id < self.last.table_id {
            Some(FrameItem {
                db_name: db_name.to_owned(),
                table_name: table_name.to_owned(),
                table_id,
                is_record: true,
                ..FrameItem::default()
            })
        } else {
            None
        };
        if let Some(frame) = frame.as_mut() {
            if frame.is_record && is_common_handle {
                frame.index_name = "PRIMARY".to_owned();
            }
        }
        frame
    }

    /// Go `RegionFrameRange.GetIndexFrame`.
    pub fn get_index_frame(
        &mut self,
        table_id: i64,
        index_id: i64,
        db_name: &str,
        table_name: &str,
        index_name: &str,
    ) -> Option<FrameItem> {
        if table_id == self.first.table_id
            && !self.first.is_record
            && index_id == self.first.index_id
        {
            self.first.db_name = db_name.to_owned();
            self.first.table_name = table_name.to_owned();
            self.first.index_name = index_name.to_owned();
            return Some(self.first.clone());
        }
        if table_id == self.last.table_id && index_id == self.last.index_id {
            self.last.db_name = db_name.to_owned();
            self.last.table_name = table_name.to_owned();
            self.last.index_name = index_name.to_owned();
            return Some(self.last.clone());
        }
        let greater_than_first = table_id > self.first.table_id
            || (table_id == self.first.table_id
                && !self.first.is_record
                && index_id > self.first.index_id);
        let less_than_last = table_id < self.last.table_id
            || (table_id == self.last.table_id
                && (self.last.is_record || index_id < self.last.index_id));
        if greater_than_first && less_than_last {
            return Some(FrameItem {
                db_name: db_name.to_owned(),
                table_name: table_name.to_owned(),
                table_id,
                is_record: false,
                index_name: index_name.to_owned(),
                index_id,
                ..FrameItem::default()
            });
        }
        None
    }
}

/// Go `findRangeInPhysicalTable`.
fn find_range_in_physical_table(
    hot_range: &mut RegionFrameRange,
    physical_id: i64,
    db_name: &str,
    table_name: &str,
    indices: &tidb_model::GoSharedPointerSlice<IndexInfo>,
    is_common_handle: bool,
) -> Option<FrameItem> {
    if let Some(frame) =
        hot_range.get_record_frame(physical_id, db_name, table_name, is_common_handle)
    {
        return Some(frame);
    }
    indices.iter_deref().find_map(|index| {
        let index = index.read();
        hot_range.get_index_frame(physical_id, index.id, db_name, table_name, index.name.original())
    })
}

/// Go `findRangeInTable`: a partition is named `table(partition)`.
fn find_range_in_table(
    hot_range: &mut RegionFrameRange,
    db: &DBInfo,
    table: &tidb_model::TableInfo,
) -> Option<FrameItem> {
    let (db_name, table_name) = (db.name.original(), table.name.original());
    let mut find = |physical_id, table_name: &str| {
        find_range_in_physical_table(hot_range, physical_id, db_name, table_name, &table.indices, table.is_common_handle)
    };
    let Some(pi) = table.get_partition_info() else {
        return find(table.id, table_name);
    };
    let pi = pi.read();
    pi.definitions.with_visible(|definitions| {
        definitions
            .iter()
            .find_map(|definition| find(definition.id, &format!("{table_name}({})", definition.name.original())))
    })
}

/// Go `Helper.FindTableIndexOfRegion`: the first table, in schema order,
/// whose record or index range the region covers.
pub fn find_table_index_of_region(
    is: &SessionExtendedInfoSchema,
    hot_range: &mut RegionFrameRange,
) -> Option<FrameItem> {
    is.all_schemas().iter().find_map(|db| {
        let db = db.read();
        let table_infos = is.schema_table_infos(db.name.original()).unwrap_or_default();
        table_infos.iter().find_map(|table| find_range_in_table(hot_range, &db, &table.read()))
    })
}

/// Go `helper.HotTableIndex`.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize)]
pub struct HotTableIndex {
    /// Go `RegionID`.
    pub region_id: u64,
    /// Go `RegionMetric`.
    pub region_metric: RegionMetric,
    /// Go `DbName`.
    pub db_name: String,
    /// Go `TableName`.
    pub table_name: String,
    /// Go `TableID`.
    pub table_id: i64,
    /// Go `IndexName`.
    pub index_name: String,
    /// Go `IndexID`.
    pub index_id: i64,
}

/// Go `Helper.ScrapeHotInfo`: PD's hot regions of one kind, each with the
/// table or index its range covers.
pub fn scrape_hot_info(store: &dyn RegionStore, hot_type: HotType, is: &SessionExtendedInfoSchema) -> Result<Vec<HotTableIndex>, String> {
    let client = try_get_pdhttp_client(store).ok_or_else(|| PD_HTTP_CLIENT_UNAVAILABLE.to_owned())?;
    let region_metrics = fetch_hot_region(&client, hot_type)?;
    fetch_region_table_index(store, &region_metrics, is)
}

/// Go `Helper.FetchRegionTableIndex`: each hot region with the table or
/// index its range covers. A region the region cache cannot locate is
/// skipped (Go logs it). Go's `filter` argument is unused there, so every
/// schema is searched.
pub fn fetch_region_table_index(
    store: &dyn RegionStore,
    metrics: &BTreeMap<u64, RegionMetric>,
    is: &SessionExtendedInfoSchema,
) -> Result<Vec<HotTableIndex>, String> {
    let mut hot_tables = Vec::with_capacity(metrics.len());
    for (region_id, region_metric) in metrics {
        let mut hot_table = HotTableIndex {
            region_id: *region_id,
            region_metric: *region_metric,
            ..HotTableIndex::default()
        };
        let (start_key, end_key) = match store.locate_region_by_id(*region_id) {
            Ok(bounds) => bounds,
            Err(error) => {
                tidb_logutil::bg_logger().error(
                    "locate region failed",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(error))],
                );
                continue;
            }
        };
        let mut hot_range = new_region_frame_range(&start_key, &end_key)?;
        if let Some(frame) = find_table_index_of_region(is, &mut hot_range) {
            hot_table.db_name = frame.db_name;
            hot_table.table_name = frame.table_name;
            hot_table.table_id = frame.table_id;
            hot_table.index_name = frame.index_name;
            hot_table.index_id = frame.index_id;
        }
        hot_tables.push(hot_table);
    }
    Ok(hot_tables)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `GetPDRegionStats` asks for the range `Store.GetCodec()` encodes: a
    /// keyspace's keys are not the bare table's.
    #[test]
    fn a_tables_regions_are_asked_for_in_its_keyspace() {
        let encoded = |keyspace: Option<u32>, key: &[u8]| {
            let mut raw = Vec::new();
            if let Some(id) = keyspace {
                raw.push(b'x');
                raw.extend_from_slice(&id.to_be_bytes()[1..]);
            }
            raw.extend_from_slice(key);
            let mut out = Vec::new();
            tidb_codec::encode_bytes(&mut out, &raw);
            out
        };
        for (keyspace, id) in [(Keyspace::Disable, None), (Keyspace::Enable { keyspace_id: 42 }, Some(42))] {
            for (no_index_stats, prefix) in [
                (true, tidb_tablecodec::table_key::gen_table_record_prefix(7)),
                (false, encode_table_prefix(7)),
            ] {
                assert_eq!(
                    table_region_range(keyspace, 7, no_index_stats),
                    pd_http::KeyRange::new(encoded(id, &prefix), encoded(id, &prefix_next(&prefix))),
                );
            }
        }
    }

    fn region(id: i64, start_key: &str, end_key: &str) -> pd_http::RegionInfo {
        pd_http::RegionInfo {
            id,
            start_key: start_key.to_owned(),
            end_key: end_key.to_owned(),
            ..pd_http::RegionInfo::default()
        }
    }

    /// Go `infoschema.MockInfoSchema`: `tables` in the schema `test`.
    fn schema(tables: Vec<tidb_model::TableInfo>) -> SessionExtendedInfoSchema {
        let test = DBInfo {
            id: 1,
            name: tidb_ast::CiString::new("test"),
            state: tidb_model::SchemaState::PUBLIC,
            deprecated_tables: tables.into(),
            ..DBInfo::default()
        };
        SessionExtendedInfoSchema::init_with_db_infos(vec![GoShared::new(test)], Vec::new(), Vec::new(), 1)
    }

    fn table(id: i64, name: &str, indices: &[(i64, &str)]) -> tidb_model::TableInfo {
        tidb_model::TableInfo {
            id,
            name: tidb_ast::CiString::new(name),
            state: tidb_model::SchemaState::PUBLIC,
            indices: indices
                .iter()
                .map(|(id, name)| IndexInfo {
                    id: *id,
                    name: tidb_ast::CiString::new(*name),
                    global: name.starts_with("global"),
                    ..IndexInfo::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::TableInfo::default()
        }
    }

    fn hex_region_key(raw: &[u8]) -> String {
        bytes_key_to_hex(&Keyspace::Disable.encode_region_range(raw, b"").0)
    }

    /// Go `TestParseRegionsTableInfos`-style attribution: a region covering
    /// a table's record and index ranges lists both, in key order; the first
    /// region past every range reads an empty entry and the next none; the
    /// first region (empty start key) sees the first table.
    #[test]
    fn parse_regions_table_infos_attributes_ranges() {
        let schemas = schema(vec![table(100, "t1", &[(1, "idx")]), table(102, "t2", &[])]);
        let tables = get_tables_info_with_key_range(Keyspace::Disable, &schemas, Some(filter_mem_dbs));
        // t100 index range sorts before its record range ('_i' < '_r').
        assert_eq!(tables.len(), 3);
        assert_eq!(tables[0].table_info.index.as_ref().unwrap().read().name.original(), "idx");
        assert!(tables[1].table_info.index.is_none());
        assert_eq!(tables[2].table_info.table.read().id, 102);

        let split_101 = hex_region_key(&encode_table_prefix(101));
        let split_200 = hex_region_key(&encode_table_prefix(200));
        let split_300 = hex_region_key(&encode_table_prefix(300));
        let regions = [
            region(1, "", &split_101),
            region(2, &split_101, &split_200),
            region(3, &split_200, &split_300),
            region(4, &split_300, ""),
        ];
        let refs = regions.iter().collect::<Vec<_>>();
        let infos = parse_regions_table_infos(&refs, &tables);
        let names = |id: i64| {
            infos.get(&id).map(|list| {
                list.iter()
                    .map(|info| {
                        (
                            info.table.read().name.original().to_owned(),
                            info.index.as_ref().map(|index| index.read().name.original().to_owned()),
                        )
                    })
                    .collect::<Vec<_>>()
            })
        };
        assert_eq!(
            names(1),
            Some(vec![
                ("t1".to_owned(), Some("idx".to_owned())),
                ("t1".to_owned(), None)
            ])
        );
        assert_eq!(names(2), Some(vec![("t2".to_owned(), None)]));
        assert_eq!(names(3), Some(Vec::new()));
        assert_eq!(names(4), None);
    }

    /// Go `GetTablesInfoWithKeyRange`: a partitioned table lists each
    /// partition's record and (local) index range, and a global index once
    /// under the logical table.
    #[test]
    fn partitioned_table_ranges() {
        let mut partitioned = table(110, "p", &[(1, "local_idx"), (2, "global_idx")]);
        partitioned.partition = Some(GoShared::new(tidb_model::PartitionInfo {
            enable: true,
            definitions: [(111, "p0"), (112, "p1")]
                .into_iter()
                .map(|(id, name)| PartitionDefinition {
                    id,
                    name: tidb_ast::CiString::new(name),
                    ..PartitionDefinition::default()
                })
                .collect::<Vec<_>>()
                .into(),
            ..tidb_model::PartitionInfo::default()
        }));
        let tables =
            get_tables_info_with_key_range(Keyspace::Disable, &schema(vec![partitioned]), Some(filter_mem_dbs));
        let described = tables
            .iter()
            .map(|range| {
                (
                    range.table_info.partition.as_ref().map(|p| p.id),
                    range.table_info.index.as_ref().map(|i| i.read().id),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            described,
            vec![
                (None, Some(2)),
                (Some(111), Some(1)),
                (Some(111), None),
                (Some(112), Some(1)),
                (Some(112), None),
            ]
        );
    }

    /// Go `regionKeyCodec.EncodeRegionRange`: PD's key bounds of a table in a
    /// keyspace carry its prefix, so a region of another keyspace's table with
    /// the same ID is not this table's.
    #[test]
    fn table_ranges_are_in_the_stores_keyspace() {
        let schemas = schema(vec![table(100, "t", &[])]);
        let of = |keyspace| get_tables_info_with_key_range(keyspace, &schemas, Some(filter_mem_dbs));
        let tables = of(Keyspace::Enable { keyspace_id: 42 });
        let codec = tikv_client::request::ApiV2Codec::new(tikv_client::request::KeyMode::Txn, 42).unwrap();
        let (start, end) = get_table_handle_key_range(100);
        let (start, end) = codec.encode_region_range(&start, &end);
        assert_eq!((&tables[0].start_key, &tables[0].end_key), (&bytes_key_to_hex(&start), &bytes_key_to_hex(&end)));

        let other = &of(Keyspace::Enable { keyspace_id: 43 })[0];
        let regions = [region(1, &tables[0].start_key, &tables[0].end_key), region(2, &other.start_key, &other.end_key)];
        let found = parse_regions_table_infos(&regions.iter().collect::<Vec<_>>(), &tables);
        assert_eq!(found[&1].len(), 1);
        assert!(found[&2].is_empty());
    }

    /// Go `NewFrameItemFromRegionKey` and `FindTableIndexOfRegion`: a region
    /// from inside one table's index to another table's records belongs to
    /// the first table whose range it covers.
    #[test]
    fn hot_region_frames_find_table_index() {
        let start = tidb_tablecodec::table_key::encode_index_seek_key(100, 1, &[]);
        let end = encode_table_prefix(102);
        let mut hot_range = new_region_frame_range(&start, &end).unwrap();
        assert_eq!(hot_range.first.table_id, 100);
        assert_eq!(hot_range.first.index_id, 1);
        assert!(!hot_range.first.is_record);
        assert_eq!(hot_range.last.table_id, 102);
        let schemas = schema(vec![table(100, "t1", &[(1, "idx")]), table(102, "t2", &[])]);
        let frame = find_table_index_of_region(&schemas, &mut hot_range).unwrap();
        // t1's record range follows its index range inside the region.
        assert_eq!(frame.table_name, "t1");
        assert!(frame.is_record);
        assert_eq!(frame.index_name, "");

        let mut open = new_region_frame_range(&[], &[]).unwrap();
        let frame = find_table_index_of_region(&schemas, &mut open).unwrap();
        assert_eq!((frame.table_id, frame.db_name.as_str()), (100, "test"));

        assert_eq!(
            new_frame_item_from_region_key(b"m").unwrap().table_id,
            i64::MIN
        );
        assert_eq!(
            new_frame_item_from_region_key(b"u").unwrap().table_id,
            i64::MAX
        );
        assert_eq!(
            new_frame_item_from_region_key(b"t\x80").unwrap_err(),
            "insufficient bytes to decode value"
        );
    }

    /// Go `FetchHotRegion`: the leader statistics by region, a later store's
    /// entry for the same region replacing an earlier one's.
    #[test]
    fn region_metrics_from_hot_peers() {
        let stat = |region_id: u64, byte_rate: f64, hot_degree: i64| pd_http::HotPeerStatShow {
            region_id,
            byte_rate,
            hot_degree,
            ..pd_http::HotPeerStatShow::default()
        };
        let mut infos = pd_http::StoreHotPeersInfos::default();
        infos.as_leader.insert(
            1,
            pd_http::HotPeersStat {
                stats: vec![stat(7, 10.9, 3)],
                ..pd_http::HotPeersStat::default()
            },
        );
        infos.as_leader.insert(
            2,
            pd_http::HotPeersStat {
                stats: vec![stat(7, 20.0, 4), stat(5, 1.0, 1)],
                ..pd_http::HotPeersStat::default()
            },
        );
        infos.as_peer.insert(
            3,
            pd_http::HotPeersStat {
                stats: vec![stat(9, 1.0, 1)],
                ..pd_http::HotPeersStat::default()
            },
        );
        let metrics = region_metrics(&infos);
        assert_eq!(metrics.keys().copied().collect::<Vec<_>>(), vec![5, 7]);
        assert_eq!(
            metrics[&7],
            RegionMetric {
                flow_bytes: 20,
                max_hot_degree: 4,
                count: 0
            }
        );
    }
}
