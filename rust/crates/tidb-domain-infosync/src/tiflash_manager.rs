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

//! Go `infosync/tiflash_manager.go` and the `infosync` entry points over it:
//! the TiFlash placement rules DDL jobs set (`ConfigureTiFlashPDForTable`,
//! `ConfigureTiFlashPDForPartitions`), the GC worker deletes
//! (`DeleteTiFlashPlacementRules`) and the replica poller's group config
//! (`SetTiFlashGroupConfig`).

use tidb_kv::driver::tikv_store::block_on_pd;
use std::sync::{Arc, PoisonError};
use tidb_goruntime::sync::Mutex;

use tidb_log::Field;
use tikv_client::pd_http;

/// Go `TiFlashReplicaManager`, the operations this node calls.
pub trait TiFlashReplicaManager: Send + Sync {
    /// Go `SetTiFlashGroupConfig`.
    fn set_tiflash_group_config(&self) -> Result<(), String>;
    /// Go `SetPlacementRule`.
    fn set_placement_rule(&self, rule: &pd_http::Rule) -> Result<(), String>;
    /// Go `SetPlacementRuleBatch`.
    fn set_placement_rule_batch(&self, rules: &[pd_http::Rule]) -> Result<(), String>;
    /// Go `GetPlacementRule`: the table's TiFlash rule; PD's zero rule (an
    /// empty id) when it has none.
    fn get_placement_rule(&self, table_id: i64) -> Result<pd_http::Rule, String>;
    /// Go `PostAccelerateScheduleBatch`.
    fn post_accelerate_schedule_batch(&self, table_ids: &[i64]) -> Result<(), String>;
    /// Go `UpdateTiFlashProgressCache` updates tiflashProgressCache.
    fn update_tiflash_progress_cache(&self, table_id: i64, progress: f64);
    /// Go `GetTiFlashProgressFromCache` gets tiflash replica progress from
    /// tiflashProgressCache.
    fn get_tiflash_progress_from_cache(&self, table_id: i64) -> Option<f64>;
    /// Go `DeleteTiFlashProgressFromCache` delete tiflash replica progress
    /// from tiflashProgressCache.
    fn delete_tiflash_progress_from_cache(&self, table_id: i64);
    /// Go `CleanTiFlashProgressCache` clean progress cache.
    fn clean_tiflash_progress_cache(&self);
    /// Go `GetStoresStat` gets the TiKV store information by accessing PD's
    /// api.
    fn get_stores_stat(&self) -> Result<pd_http::StoresInfo, String>;
    /// Go `SyncTiFlashTableSchema` syncs the table's schema to TiFlash.
    fn sync_tiflash_table_schema(&self, table_id: i64, stores: &[pd_http::StoreInfo]) -> Result<(), String>;
    /// Go `GetRegionCountFromPD`: PD's `/stats/region` count over the
    /// table's record range.
    fn get_region_count_from_pd(&self, table_id: i64) -> Result<i64, String>;
    /// Go `CalculateTiFlashProgress`: `(full replica progress, one replica
    /// progress)`.
    fn calculate_tiflash_progress(
        &self,
        table_id: i64,
        replica_count: u64,
        tiflash_stores: &[pd_http::StoreInfo],
    ) -> Result<(f64, f64), String> {
        let (security, keyspace_id) = (self.security(), self.keyspace_id());
        calculate_tiflash_progress(
            self.get_region_count_from_pd(table_id),
            table_id,
            replica_count,
            tiflash_stores,
            |addr| collect_tiflash_status_with_ctx(&security, addr, keyspace_id, table_id),
        )
    }
    /// Go `SetMockTiFlash`'s type assertion: only the mock manager takes a
    /// mock TiFlash.
    fn set_mock_tiflash(&self, _tiflash: Arc<MockTiFlash>) {}
    /// The cluster security Go's `util.InternalHTTPClient` is built from.
    fn security(&self) -> tidb_pd_client::ClusterSecurity {
        tidb_pd_client::ClusterSecurity::default()
    }
    /// Go `codec.GetKeyspaceID()`: the null keyspace under API V1.
    fn keyspace_id(&self) -> u32 {
        tikv_client::tikv::NULLSPACE_ID
    }
}

/// Go `tiflashProgressCache` with the four methods both of Go's managers
/// implement the same way over it.
#[derive(Default)]
pub struct TiFlashProgressCache(tidb_goruntime::sync::RwLock<std::collections::HashMap<i64, f64>>);

impl TiFlashProgressCache {
    /// Go `UpdateTiFlashProgressCache`.
    pub fn update(&self, table_id: i64, progress: f64) {
        self.0.write().unwrap_or_else(PoisonError::into_inner).insert(table_id, progress);
    }

    /// Go `GetTiFlashProgressFromCache`.
    pub fn get(&self, table_id: i64) -> Option<f64> {
        self.0.read().unwrap_or_else(PoisonError::into_inner).get(&table_id).copied()
    }

    /// Go `DeleteTiFlashProgressFromCache`.
    pub fn delete(&self, table_id: i64) {
        self.0.write().unwrap_or_else(PoisonError::into_inner).remove(&table_id);
    }

    /// Go `CleanTiFlashProgressCache`.
    pub fn clean(&self) {
        self.0.write().unwrap_or_else(PoisonError::into_inner).clear();
    }
}

/// Go `TiFlashReplicaManagerCtx` over the info syncer's PD HTTP client.
pub struct TiFlashReplicaManagerCtx {
    pd_http_client: pd_http::Client,
    security: tidb_pd_client::ClusterSecurity,
    tiflash_progress_cache: TiFlashProgressCache,
    /// Go `codec`: the store's.
    codec: tikv_client::request::Keyspace,
}

impl TiFlashReplicaManagerCtx {
    /// Over the store's PD HTTP client, as the info syncer derives it, and
    /// the cluster security Go's internal HTTP client is built from.
    pub fn new(pd_http_client: &pd_http::Client, security: &tidb_pd_client::ClusterSecurity) -> Self {
        Self {
            pd_http_client: crate::pd_http::info_syncer_pd_http_client(pd_http_client),
            security: security.clone(),
            tiflash_progress_cache: TiFlashProgressCache::default(),
            codec: tikv_client::request::Keyspace::Disable,
        }
    }

    /// Go `initTiFlashReplicaManager(codec)`: the rules and requests of a
    /// store's keyspace.
    #[must_use]
    pub fn with_codec(mut self, codec: tikv_client::request::Keyspace) -> Self {
        self.codec = codec;
        self
    }

    /// Go `helper.SyncTableSchemaToTiFlash`: only a failed request is an
    /// error; the response is dropped.
    fn sync_table_schema_to_tiflash(&self, status_address: &str, table_id: i64) -> Result<(), String> {
        let schema = tidb_store_driver_txn::cluster_http::internal_http_schema(&self.security);
        let stat_url = format!(
            "{schema}://{status_address}/tiflash/sync-schema/keyspace/{}/table/{table_id}",
            self.keyspace_id(),
        );
        let client = tidb_store_driver_txn::cluster_http::internal_http_client(&self.security)?;
        client.get(stat_url).send().map(drop).map_err(|error| error.to_string())
    }
}

impl TiFlashReplicaManager for TiFlashReplicaManagerCtx {
    fn set_tiflash_group_config(&self) -> Result<(), String> {
        let group_config = block_on_pd(
            self.pd_http_client
                .get_placement_rule_group_by_id(tidb_placement::TIFLASH_RULE_GROUP_ID),
        )?;
        if group_config.index == tidb_placement::RULE_INDEX_TIFLASH && !group_config.r#override {
            return Ok(());
        }
        block_on_pd(self.pd_http_client.set_placement_rule_group(&pd_http::RuleGroup {
            id: tidb_placement::TIFLASH_RULE_GROUP_ID.to_owned(),
            index: tidb_placement::RULE_INDEX_TIFLASH,
            r#override: false,
        }))
    }

    /// Go `SetPlacementRule` -> `doSetPlacementRule`: the group config, then
    /// the rule; a zero-count rule is deleted.
    fn set_placement_rule(&self, rule: &pd_http::Rule) -> Result<(), String> {
        let rule = &encode_rule(self.codec, rule);
        self.set_tiflash_group_config()?;
        if rule.count == 0 {
            return block_on_pd(self.pd_http_client.delete_placement_rule(&rule.group_id, &rule.id));
        }
        block_on_pd(self.pd_http_client.set_placement_rule(rule))
    }

    /// Go `doSetPlacementRuleBatch`: the group config, then one batch where
    /// a zero-count rule is a delete.
    fn set_placement_rule_batch(&self, rules: &[pd_http::Rule]) -> Result<(), String> {
        self.set_tiflash_group_config()?;
        let rule_ops: Vec<_> = rules
            .iter()
            .map(|rule| pd_http::RuleOp {
                rule: encode_rule(self.codec, rule),
                action: if rule.count == 0 {
                    pd_http::RULE_OP_DEL
                } else {
                    pd_http::RULE_OP_ADD
                },
                delete_by_id_prefix: false,
            })
            .collect();
        block_on_pd(self.pd_http_client.set_placement_rule_in_batch(&rule_ops))
    }

    fn get_placement_rule(&self, table_id: i64) -> Result<pd_http::Rule, String> {
        block_on_pd(
            self.pd_http_client
                .get_placement_rule(tidb_placement::TIFLASH_RULE_GROUP_ID, &encode_rule_id(self.codec, make_rule_id(table_id))),
        )
    }

    fn post_accelerate_schedule_batch(&self, table_ids: &[i64]) -> Result<(), String> {
        if table_ids.is_empty() {
            return Ok(());
        }
        let key_ranges: Vec<_> = table_ids
            .iter()
            .map(|&table_id| {
                let (start, end) = tiflash_region_range(self.codec, table_id);
                pd_http::new_key_range(start, end)
            })
            .collect();
        block_on_pd(self.pd_http_client.accelerate_schedule_in_batch(&key_ranges))
    }

    fn update_tiflash_progress_cache(&self, table_id: i64, progress: f64) {
        self.tiflash_progress_cache.update(table_id, progress);
    }

    fn get_tiflash_progress_from_cache(&self, table_id: i64) -> Option<f64> {
        self.tiflash_progress_cache.get(table_id)
    }

    fn delete_tiflash_progress_from_cache(&self, table_id: i64) {
        self.tiflash_progress_cache.delete(table_id);
    }

    fn clean_tiflash_progress_cache(&self) {
        self.tiflash_progress_cache.clean();
    }

    fn get_stores_stat(&self) -> Result<pd_http::StoresInfo, String> {
        block_on_pd(self.pd_http_client.get_stores())
    }

    fn sync_tiflash_table_schema(&self, table_id: i64, stores: &[pd_http::StoreInfo]) -> Result<(), String> {
        for store in stores {
            self.sync_table_schema_to_tiflash(&store.store.status_address, table_id)?;
        }
        Ok(())
    }

    fn get_region_count_from_pd(&self, table_id: i64) -> Result<i64, String> {
        let (start, end) = tiflash_region_range(self.codec, table_id);
        block_on_pd(
            self.pd_http_client
                .get_region_status_by_key_range(&pd_http::new_key_range(start, end), true),
        )
        .map(|stats| stats.count)
    }

    fn security(&self) -> tidb_pd_client::ClusterSecurity {
        self.security.clone()
    }

    fn keyspace_id(&self) -> u32 {
        match self.codec {
            tikv_client::request::Keyspace::Enable { keyspace_id } => keyspace_id,
            _ => tikv_client::tikv::NULLSPACE_ID,
        }
    }
}

/// Go `mockTiFlashTableInfo`: the regions TiFlash has synced for one table,
/// and whether its schedule was accelerated.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MockTiFlashTableInfo {
    /// Go `Regions`.
    pub regions: Vec<i64>,
    /// Go `Accel`.
    pub accel: bool,
}

impl std::fmt::Display for MockTiFlashTableInfo {
    /// Go `mockTiFlashTableInfo.String`: the region count, then one region
    /// per line (an empty line for none) -- the sync-status body.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut regions = String::new();
        for region in &self.regions {
            regions.push_str(&region.to_string());
            regions.push('\n');
        }
        if regions.is_empty() {
            regions.push('\n');
        }
        write!(f, "{}\n{regions}", self.regions.len())
    }
}

/// Go `MockTiFlash`'s state, under its mutex.
struct MockTiFlashState {
    group_index: i64,
    status_addr: String,
    sync_status: std::collections::HashMap<i64, MockTiFlashTableInfo>,
    store_info: std::collections::BTreeMap<u64, pd_http::MetaStore>,
    global_tiflash_placement_rules: std::collections::HashMap<String, pd_http::Rule>,
    pd_enabled: bool,
    tiflash_delay: std::time::Duration,
    start_time: i64,
    not_available: bool,
    network_error: bool,
}

/// Go `MockTiFlash`: a TiFlash with the PD support DDL needs -- placement
/// rules, store stats, region stats -- and a status server answering
/// `/tiflash/sync-status/...` and `/config` over HTTP (Go's
/// `httptest.Server`).
pub struct MockTiFlash {
    state: Arc<Mutex<MockTiFlashState>>,
    server: Mutex<Option<MockStatusServer>>,
}

/// Go `httptest.NewServer`: a status server on a local port, each connection
/// served by a goroutine until closed.
pub struct MockStatusServer {
    addr: std::net::SocketAddr,
    closed: Arc<std::sync::atomic::AtomicBool>,
    thread: Option<tidb_goruntime::proc::JoinHandle<()>>,
}

impl MockStatusServer {
    /// Serves `route`, which answers a request's target with a status and a
    /// body.
    ///
    /// # Errors
    /// The listener's error.
    pub fn new(route: impl Fn(&str) -> (u16, String) + Send + Sync + 'static) -> std::io::Result<Self> {
        let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
        let addr = listener.local_addr()?;
        let closed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop = Arc::clone(&closed);
        let route = Arc::new(route);
        let thread = tidb_goruntime::proc::spawn_thread(
            std::thread::Builder::new().name("mock-status-server".to_owned()),
            move || {
                for stream in listener.incoming() {
                    if stop.load(std::sync::atomic::Ordering::SeqCst) {
                        return;
                    }
                    if let Ok(stream) = stream {
                        let route = Arc::clone(&route);
                        // A thread per connection: these sockets block, which on a
                        // goroutine would hold up the worker its client may run on.
                        let _ = tidb_goruntime::proc::spawn_thread(
                            std::thread::Builder::new().name("mock-status-conn".to_owned()),
                            move || serve_mock_status(stream, &*route),
                        );
                    }
                }
            },
        )?;
        Ok(Self { addr, closed, thread: Some(thread) })
    }

    /// The host and port it listens on.
    #[must_use]
    pub fn addr(&self) -> String {
        self.addr.to_string()
    }

    fn close(&mut self) {
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
        // Wake the accept loop.
        let _ = std::net::TcpStream::connect(self.addr);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl Drop for MockStatusServer {
    fn drop(&mut self) {
        self.close();
    }
}

impl MockTiFlash {
    /// Go `NewMockTiFlash`: a MockTiFlash with a mocked TiFlash server.
    #[must_use]
    pub fn new() -> Self {
        let tiflash = Self {
            state: Arc::new(Mutex::new(MockTiFlashState {
                group_index: 0,
                status_addr: String::new(),
                sync_status: std::collections::HashMap::new(),
                store_info: std::collections::BTreeMap::new(),
                global_tiflash_placement_rules: std::collections::HashMap::new(),
                pd_enabled: true,
                tiflash_delay: std::time::Duration::ZERO,
                start_time: tidb_goruntime::time::unix_now(),
                not_available: false,
                network_error: false,
            })),
            server: Mutex::new(None),
        };
        tiflash.set_up_mock_tiflash_http_server();
        tiflash
    }

    fn lock(&self) -> tidb_goruntime::sync::MutexGuard<'_, MockTiFlashState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Go `setUpMockTiFlashHTTPServer`.
    fn set_up_mock_tiflash_http_server(&self) {
        let state = Arc::clone(&self.state);
        let Ok(server) = MockStatusServer::new(move |path| mock_tiflash_route(path, &state)) else {
            return;
        };
        self.lock().status_addr = server.addr();
        *self.server.lock().unwrap_or_else(PoisonError::into_inner) = Some(server);
    }

    /// Go `MockTiFlash.StatusAddr`.
    #[must_use]
    pub fn status_addr(&self) -> String {
        self.lock().status_addr.clone()
    }

    /// Go `MockTiFlash.StatusServer.Close()`.
    pub fn close_status_server(&self) {
        if let Some(mut server) = self.server.lock().unwrap_or_else(PoisonError::into_inner).take() {
            server.close();
        }
    }

    /// Go `HandleSetPlacementRule`: a rule of count zero is deleted; PD then
    /// "schedules" TiFlash, so the table's one region is synced (after
    /// `TiflashDelay`, when set).
    ///
    /// # Errors
    ///
    /// Go's `Can't parse rule` for an ID that is not `table-<id>-r`.
    pub fn handle_set_placement_rule(&self, rule: &pd_http::Rule) -> Result<(), String> {
        let mut state = self.lock();
        state.group_index = tidb_placement::RULE_INDEX_TIFLASH;
        if !state.pd_enabled {
            info("pd server is manually disabled, just quit", &[]);
            return Ok(());
        }
        if rule.count == 0 {
            state.global_tiflash_placement_rules.remove(&rule.id);
        } else {
            state.global_tiflash_placement_rules.insert(rule.id.clone(), rule.clone());
        }
        // Pd shall schedule TiFlash, we can mock here
        let tid = rule
            .id
            .strip_prefix("table-")
            .and_then(|rest| rest.strip_suffix("-r"))
            .and_then(|id| id.parse::<i64>().ok())
            .ok_or_else(|| "Can't parse rule".to_owned())?;
        // Set up mock TiFlash replica
        let synced = move |state: &mut MockTiFlashState| {
            state.sync_status.entry(tid).or_default().regions = vec![1];
        };
        let delay = state.tiflash_delay;
        if delay > std::time::Duration::ZERO {
            let state = Arc::clone(&self.state);
            tidb_goruntime::go::spawn_os_thread(move || {
                tidb_goruntime::proc::sleep(delay);
                info(
                    "TiFlash replica is available after delay",
                    &[Field::string("duration", format!("{delay:?}"))],
                );
                synced(&mut state.lock().unwrap_or_else(PoisonError::into_inner));
            });
        } else {
            synced(&mut state);
        }
        Ok(())
    }

    /// Go `HandleSetPlacementRuleBatch`.
    ///
    /// # Errors
    ///
    /// The first rule's error.
    pub fn handle_set_placement_rule_batch(&self, rules: &[pd_http::Rule]) -> Result<(), String> {
        for rule in rules {
            self.handle_set_placement_rule(rule)?;
        }
        Ok(())
    }

    /// Go `ResetSyncStatus`.
    pub fn reset_sync_status(&self, table_id: i64, can_available: bool) {
        let mut state = self.lock();
        if can_available {
            state.sync_status.entry(table_id).or_default().regions = vec![1];
        } else {
            state.sync_status.remove(&table_id);
        }
    }

    /// Go `HandleDeletePlacementRule`.
    pub fn handle_delete_placement_rule(&self, rule_id: &str) {
        self.lock().global_tiflash_placement_rules.remove(rule_id);
    }

    /// Go `HandleGetGroupRules`.
    #[must_use]
    pub fn handle_get_group_rules(&self) -> Vec<pd_http::Rule> {
        self.lock().global_tiflash_placement_rules.values().cloned().collect()
    }

    /// Go `HandlePostAccelerateSchedule` over the table's hex end key.
    pub fn handle_post_accelerate_schedule(&self, table_id: i64) {
        self.lock().sync_status.entry(table_id).or_default().accel = true;
    }

    /// Go `HandleGetPDRegionRecordStats`: always one region.
    #[must_use]
    pub fn handle_get_pd_region_record_stats(&self, _table_id: i64) -> i64 {
        1
    }

    /// Go `MockTiFlash{StoreInfo: ...}`: one TiKV store, whose status address
    /// is `status_address`.
    #[must_use]
    pub fn with_tikv_store(status_address: &str) -> Self {
        let tiflash = Self::new();
        let store = mock_tiflash_store(1, status_address, &tiflash.lock());
        let store = pd_http::MetaStore { status_address: status_address.to_owned(), labels: Vec::new(), ..store };
        tiflash.lock().store_info.insert(1, store);
        tiflash
    }

    /// Go `AddStore`.
    pub fn add_store(&self, store_id: u64, address: &str) {
        let mut state = self.lock();
        let store = mock_tiflash_store(i64::try_from(store_id).unwrap_or(i64::MAX), address, &state);
        state.store_info.insert(store_id, store);
    }

    /// Go `HandleGetStoresStat`: the mocked TiFlash server's address, on one
    /// default store when none was added.
    #[must_use]
    pub fn handle_get_stores_stat(&self) -> pd_http::StoresInfo {
        let state = self.lock();
        if state.store_info.is_empty() {
            return pd_http::StoresInfo {
                count: 1,
                stores: vec![pd_http::StoreInfo {
                    store: mock_tiflash_store(1, "127.0.0.1:3930", &state),
                    ..Default::default()
                }],
            };
        }
        let stores: Vec<_> = state
            .store_info
            .values()
            .map(|store| pd_http::StoreInfo { store: store.clone(), ..Default::default() })
            .collect();
        pd_http::StoresInfo { count: stores.len() as i64, stores }
    }

    /// Go `SetRuleGroupIndex`.
    pub fn set_rule_group_index(&self, group_index: i64) {
        self.lock().group_index = group_index;
    }

    /// Go `GetRuleGroupIndex`.
    #[must_use]
    pub fn get_rule_group_index(&self) -> i64 {
        self.lock().group_index
    }

    /// Go `CheckPlacementRule`: whether a set rule precisely matches `rule`.
    #[must_use]
    pub fn check_placement_rule(&self, rule: &pd_http::Rule) -> bool {
        self.lock()
            .global_tiflash_placement_rules
            .values()
            .any(|set| is_rule_match(rule, &set.start_key, &set.end_key, set.count, &set.location_labels))
    }

    /// Go `MockTiFlash.GetPlacementRule`.
    #[must_use]
    pub fn get_placement_rule(&self, rule_id: &str) -> Option<pd_http::Rule> {
        self.lock().global_tiflash_placement_rules.get(rule_id).cloned()
    }

    /// Go `CleanPlacementRules`.
    pub fn clean_placement_rules(&self) {
        self.lock().global_tiflash_placement_rules.clear();
    }

    /// Go `PlacementRulesLen`.
    #[must_use]
    pub fn placement_rules_len(&self) -> usize {
        self.lock().global_tiflash_placement_rules.len()
    }

    /// Go `GetTableSyncStatus`.
    #[must_use]
    pub fn get_table_sync_status(&self, table_id: i64) -> Option<MockTiFlashTableInfo> {
        self.lock().sync_status.get(&table_id).cloned()
    }

    /// Go `PdSwitch`.
    pub fn pd_switch(&self, enabled: bool) {
        self.lock().pd_enabled = enabled;
    }

    /// Go `SetNetworkError`.
    pub fn set_network_error(&self, error: bool) {
        self.lock().network_error = error;
    }

    /// Go `MockTiFlash.NotAvailable`.
    pub fn set_not_available(&self, not_available: bool) {
        self.lock().not_available = not_available;
    }

    /// Go `MockTiFlash.TiflashDelay`.
    pub fn set_tiflash_delay(&self, delay: std::time::Duration) {
        self.lock().tiflash_delay = delay;
    }
}

impl Default for MockTiFlash {
    fn default() -> Self {
        Self::new()
    }
}

/// Go `MockTiFlash`'s store record: `engine=tiflash`, its status server's
/// address.
fn mock_tiflash_store(id: i64, address: &str, state: &MockTiFlashState) -> pd_http::MetaStore {
    pd_http::MetaStore {
        id,
        address: address.to_owned(),
        state: 0,
        state_name: "Up".to_owned(),
        version: "4.0.0-alpha".to_owned(),
        status_address: state.status_addr.clone(),
        git_hash: "mock-tikv-githash".to_owned(),
        start_timestamp: state.start_time,
        labels: vec![pd_http::StoreLabel {
            key: "engine".to_owned(),
            value: "tiflash".to_owned(),
        }],
    }
}

/// Go `isRuleMatch`: compare the supposed rule with what was set.
fn is_rule_match(rule: &pd_http::Rule, start_key: &[u8], end_key: &[u8], count: i64, labels: &[String]) -> bool {
    if !(rule.start_key == start_key && rule.end_key == end_key) {
        return false;
    }
    let tiflash = rule.label_constraints.iter().any(|constraint| {
        constraint.key == "engine"
            && constraint.values.len() == 1
            && constraint.values[0] == "tiflash"
            && constraint.op == pd_http::IN
    });
    tiflash && rule.location_labels == labels && rule.count == count && rule.role == pd_http::LEARNER
}

/// One request to Go's mock TiFlash status router.
fn serve_mock_status(mut stream: std::net::TcpStream, route: &(impl Fn(&str) -> (u16, String) + ?Sized)) {
    use std::io::{BufRead, Write};
    let mut reader = std::io::BufReader::new(match stream.try_clone() {
        Ok(stream) => stream,
        Err(_) => return,
    });
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).is_err() {
        return;
    }
    // Drain the headers.
    loop {
        let mut line = String::new();
        match reader.read_line(&mut line) {
            Ok(0) | Err(_) => break,
            Ok(_) if line == "\r\n" || line == "\n" => break,
            Ok(_) => {}
        }
    }
    let path = request_line.split_whitespace().nth(1).unwrap_or("");
    let (status, body) = route(path);
    let reason = if status == 200 { "OK" } else { "Error" };
    let _ = write!(
        stream,
        "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = stream.flush();
}

/// Go `setUpMockTiFlashHTTPServer`'s two routes.
fn mock_tiflash_route(path: &str, state: &Mutex<MockTiFlashState>) -> (u16, String) {
    let state = state.lock().unwrap_or_else(PoisonError::into_inner);
    if let Some(rest) = path.strip_prefix("/tiflash/sync-status/keyspace/") {
        if state.network_error {
            return (404, String::new());
        }
        let mut parts = rest.split('/');
        let (Some(keyspace), Some("table"), Some(table), None) = (parts.next(), parts.next(), parts.next(), parts.next())
        else {
            return (404, String::new());
        };
        if keyspace.parse::<u64>().is_err() {
            return (404, String::new());
        }
        let Ok(table_id) = table.parse::<i64>() else {
            return (404, String::new());
        };
        let Some(mut table) = state.sync_status.get(&table_id).cloned() else {
            return (200, "0\n\n".to_owned());
        };
        if state.not_available {
            // No region is available, so the table is not available.
            table.regions.clear();
        }
        return (200, table.to_string());
    }
    if path == "/config" {
        let status_port = state.status_addr.rsplit(':').next().unwrap_or_default();
        return (200, format!("{{\n    \"engine-store\": {{\n        \"http_port\": {status_port}\n    }}\n}}"));
    }
    (404, String::new())
}

/// Go `mockTiFlashReplicaManagerCtx`: every write is a no-op, and the stores
/// are its mock TiFlash's. Its record of the calls is what tests read.
#[derive(Default)]
pub struct MockTiFlashReplicaManagerCtx {
    calls: Mutex<Vec<String>>,
    tiflash: Mutex<Option<Arc<MockTiFlash>>>,
    tiflash_progress_cache: TiFlashProgressCache,
}

impl MockTiFlashReplicaManagerCtx {
    /// The calls made so far, as `set <rule id> <count>`, `accel <ids>`.
    pub fn calls(&self) -> Vec<String> {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    fn record(&self, call: String) {
        self.calls.lock().unwrap_or_else(PoisonError::into_inner).push(call);
    }
}

impl TiFlashReplicaManager for MockTiFlashReplicaManagerCtx {
    /// Go's mock: the mock TiFlash's rule group index.
    fn set_tiflash_group_config(&self) -> Result<(), String> {
        if let Some(tiflash) = self.tiflash.lock().unwrap_or_else(PoisonError::into_inner).as_ref() {
            tiflash.set_rule_group_index(tidb_placement::RULE_INDEX_TIFLASH);
        }
        Ok(())
    }

    /// Go's mock: its mock TiFlash's `HandleSetPlacementRule`, nothing
    /// without one.
    fn set_placement_rule(&self, rule: &pd_http::Rule) -> Result<(), String> {
        self.record(format!("set {} {}", rule.id, rule.count));
        match self.tiflash.lock().unwrap_or_else(PoisonError::into_inner).as_ref() {
            Some(tiflash) => tiflash.handle_set_placement_rule(rule),
            None => Ok(()),
        }
    }

    /// Go's mock: `HandleSetPlacementRuleBatch`.
    fn set_placement_rule_batch(&self, rules: &[pd_http::Rule]) -> Result<(), String> {
        for rule in rules {
            self.record(format!("set {} {}", rule.id, rule.count));
        }
        if let Some(tiflash) = self.tiflash.lock().unwrap_or_else(PoisonError::into_inner).as_ref() {
            tiflash.handle_set_placement_rule_batch(rules)?;
        }
        Ok(())
    }

    /// Go's mock: `HandlePostAccelerateSchedule` per table (its end key).
    fn post_accelerate_schedule_batch(&self, table_ids: &[i64]) -> Result<(), String> {
        self.record(format!("accel {table_ids:?}"));
        if let Some(tiflash) = self.tiflash.lock().unwrap_or_else(PoisonError::into_inner).as_ref() {
            for &table_id in table_ids {
                tiflash.handle_post_accelerate_schedule(table_id);
            }
        }
        Ok(())
    }

    /// Go's mock: `errors.New("not implemented")`.
    fn get_placement_rule(&self, _table_id: i64) -> Result<pd_http::Rule, String> {
        Err("not implemented".to_owned())
    }

    fn update_tiflash_progress_cache(&self, table_id: i64, progress: f64) {
        self.tiflash_progress_cache.update(table_id, progress);
    }

    fn get_tiflash_progress_from_cache(&self, table_id: i64) -> Option<f64> {
        self.tiflash_progress_cache.get(table_id)
    }

    fn delete_tiflash_progress_from_cache(&self, table_id: i64) {
        self.tiflash_progress_cache.delete(table_id);
    }

    fn clean_tiflash_progress_cache(&self) {
        self.tiflash_progress_cache.clean();
    }

    /// Go's mock: `&MockTiFlashError{"MockTiFlash is not accessible"}` with
    /// no mock TiFlash.
    fn get_stores_stat(&self) -> Result<pd_http::StoresInfo, String> {
        self.tiflash
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map(|tiflash| tiflash.handle_get_stores_stat())
            .ok_or_else(|| MOCK_TIFLASH_NOT_ACCESSIBLE.to_owned())
    }

    fn sync_tiflash_table_schema(&self, _table_id: i64, _stores: &[pd_http::StoreInfo]) -> Result<(), String> {
        Ok(())
    }

    /// Go's mock: one region (`HandleGetPDRegionRecordStats`), none without
    /// a mock TiFlash.
    fn get_region_count_from_pd(&self, table_id: i64) -> Result<i64, String> {
        Ok(self
            .tiflash
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .map_or(0, |tiflash| tiflash.handle_get_pd_region_record_stats(table_id)))
    }

    fn set_mock_tiflash(&self, tiflash: Arc<MockTiFlash>) {
        *self.tiflash.lock().unwrap_or_else(PoisonError::into_inner) = Some(tiflash);
    }
}

/// Go `MockTiFlashError{"MockTiFlash is not accessible"}`: the mock
/// manager's answer without a mock TiFlash.
pub const MOCK_TIFLASH_NOT_ACCESSIBLE: &str = "MockTiFlash is not accessible";

/// The info syncer's `tiflashReplicaManager`.
static TIFLASH_REPLICA_MANAGER: Mutex<Option<Arc<dyn TiFlashReplicaManager>>> = Mutex::new(None);

/// Go `InfoSyncer.initTiFlashReplicaManager`: PD's manager, or a mock when
/// the node has no PD.
pub fn init_tiflash_replica_manager(manager: Option<Arc<dyn TiFlashReplicaManager>>) {
    *TIFLASH_REPLICA_MANAGER
        .lock()
        .unwrap_or_else(PoisonError::into_inner) =
        Some(manager.unwrap_or_else(|| Arc::new(MockTiFlashReplicaManagerCtx::default())));
}

/// The node's TiFlash replica manager; a node that installed none gets a mock.
pub fn tiflash_replica_manager() -> Arc<dyn TiFlashReplicaManager> {
    Arc::clone(
        TIFLASH_REPLICA_MANAGER
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_or_insert_with(|| Arc::new(MockTiFlashReplicaManagerCtx::default())),
    )
}

fn tiflash_enabled() -> bool {
    tidb_config::config_tree::config::get_global_config().cse.is_tiflash_enabled()
}

fn info(message: &str, fields: &[Field]) {
    tidb_logutil::bg_logger().info(message, fields);
}

/// Go `infosync.SetMockTiFlash`: the mock manager's TiFlash.
pub fn set_mock_tiflash(tiflash: Arc<MockTiFlash>) {
    tiflash_replica_manager().set_mock_tiflash(tiflash);
}

/// Go `infosync.GetTiFlashStoresStat`.
pub fn get_tiflash_stores_stat() -> Result<pd_http::StoresInfo, String> {
    tiflash_replica_manager().get_stores_stat()
}

/// Go `infosync.SyncTiFlashTableSchema`: the table's schema synced to every
/// store labelled `engine=tiflash`.
pub fn sync_tiflash_table_schema(table_id: i64) -> Result<(), String> {
    let manager = tiflash_replica_manager();
    let tikv_stats = manager.get_stores_stat()?;
    let tiflash_stores: Vec<pd_http::StoreInfo> = tikv_stats
        .stores
        .into_iter()
        .filter(|store| {
            tidb_util_engine::is_tiflash_write_http_resp(&store.store)
        })
        .collect();
    manager.sync_tiflash_table_schema(table_id, &tiflash_stores)
}

/// Go `helper.ColumnarStatusResp`: the response from the TiKV's status API.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColumnarStatusResp {
    /// `ready`.
    pub ready: u64,
    /// `vector-index-ready`.
    pub vector_index_ready: u64,
    /// `fts-index-ready`.
    pub fts_index_ready: u64,
    /// Whether the payload holds `fts-index-ready` (an older TiKV does not).
    pub has_fts_index_ready: bool,
    /// `total`.
    pub total: u64,
}

/// Go `helper.CollectColumnarStatus`: collects the columnar status from the
/// TiKV status API.
pub fn collect_columnar_status(
    security: &tidb_pd_client::ClusterSecurity,
    status_address: &str,
    keyspace_id: u32,
    table_id: i64,
    index_id: Option<i64>,
) -> Result<ColumnarStatusResp, String> {
    let schema = tidb_store_driver_txn::cluster_http::internal_http_schema(security);
    let mut stat_url = format!(
        "{schema}://{status_address}/kvengine/columnar_status?keyspace_id={keyspace_id}&table_id={table_id}",
    );
    if let Some(index_id) = index_id {
        stat_url.push_str(&format!("&index_id={index_id}"));
    }
    let client = tidb_store_driver_txn::cluster_http::internal_http_client(security)?;
    let resp = client.get(stat_url).send().map_err(|error| error.to_string())?;
    let status = resp.status().as_u16();
    let body = resp.text().map_err(|error| error.to_string())?;
    if status != 200 {
        return Err(format!("TiKV columnar status API returned status {status}: {body}"));
    }
    let value: serde_json::Value = serde_json::from_str(&body).map_err(|error| error.to_string())?;
    let field = |name: &str| match value.get(name) {
        None | Some(serde_json::Value::Null) => Ok(0),
        Some(count) => count
            .as_u64()
            .ok_or_else(|| format!("json: cannot unmarshal number {count} into Go struct field ColumnarStatusResp.{name} of type uint")),
    };
    let has_fts_index_ready = !matches!(value.get("fts-index-ready"), None | Some(serde_json::Value::Null));
    let columnar_status = ColumnarStatusResp {
        ready: field("ready")?,
        vector_index_ready: field("vector-index-ready")?,
        fts_index_ready: field("fts-index-ready")?,
        has_fts_index_ready,
        total: field("total")?,
    };
    if columnar_status.ready != columnar_status.total {
        info(
            "columnar status not ready",
            &[
                Field::uint("ready", columnar_status.ready),
                Field::uint("total", columnar_status.total),
            ],
        );
    }
    Ok(columnar_status)
}

/// Go `helper.StorageClassStatusResp`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StorageClassStatusResp {
    /// `ready`.
    pub ready: u64,
    /// `total`.
    pub total: u64,
}

/// Go `helper.CollectStorageClassStatusWithCtx`: collects a physical table's
/// status from one TiKV store.
pub fn collect_storage_class_status_with_ctx(
    security: &tidb_pd_client::ClusterSecurity,
    timeout: std::time::Duration,
    status_address: &str,
    keyspace_id: u32,
    table_id: i64,
    target: &str,
) -> Result<StorageClassStatusResp, String> {
    let schema = tidb_store_driver_txn::cluster_http::internal_http_schema(security);
    let stat_url = format!(
        "{schema}://{status_address}/kvengine/storage_class_status?keyspace_id={keyspace_id}&table_id={table_id}&target={target}",
    );
    let client = tidb_store_driver_txn::cluster_http::internal_http_client(security)?;
    let resp = client.get(stat_url).timeout(timeout).send().map_err(|error| error.to_string())?;
    let status = resp.status().as_u16();
    let body = resp.text().map_err(|error| error.to_string())?;
    if status != 200 {
        return Err(format!("TiKV storage class status API returned status {status}: {body}"));
    }
    #[derive(Default, serde::Deserialize)]
    #[serde(default)]
    struct WireStatus {
        ready: Option<u64>,
        total: Option<u64>,
    }
    let wire_status =
        serde_json::from_str::<Option<WireStatus>>(&body).map_err(|error| error.to_string())?.unwrap_or_default();
    let (Some(ready), Some(total)) = (wire_status.ready, wire_status.total) else {
        return Err("TiKV storage class status response must contain ready and total".to_owned());
    };
    if ready > total {
        return Err(format!("TiKV storage class status response has ready {ready} greater than total {total}"));
    }
    Ok(StorageClassStatusResp { ready, total })
}

/// Go `infosync.StorageClassStoreStatus`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StorageClassStoreStatus {
    /// The TiKV store.
    pub store_id: i64,
    /// Its replicas that reached the target.
    pub ready: u64,
    /// Its replicas.
    pub total: u64,
}

/// Go `infosync.CollectStorageClassStatus`: fans out requests to all TiKV
/// stores. Any failed non-tombstone store makes the whole observation
/// unusable.
pub fn collect_storage_class_status(
    ctx: &tidb_gocontext::Context,
    timeout: std::time::Duration,
    table_id: i64,
    target: &str,
    tikv_stores: &[pd_http::StoreInfo],
) -> Result<Vec<StorageClassStoreStatus>, String> {
    use tidb_gocontext::GoContext as _;

    let target = target.to_uppercase();
    if target != tidb_model::engine_attribute::STORAGE_CLASS_TIER_IA && target != tidb_model::engine_attribute::STORAGE_CLASS_TIER_STANDARD {
        return Err(format!("invalid storage class target {target:?}"));
    }
    let manager = tiflash_replica_manager();
    let (security, keyspace_id) = (manager.security(), manager.keyspace_id());
    let stores = tikv_stores.iter().filter(|store| store.store.state_name != "Tombstone").collect::<Vec<_>>();
    let (result_tx, result_rx) = tidb_goruntime::chan::bounded(stores.len());
    for store in &stores {
        let (security, target, result_tx) = (security.clone(), target.clone(), result_tx.clone());
        let (store_id, address) = (store.store.id, store.store.status_address.clone());
        let state_name = store.store.state_name.clone();
        tidb_goruntime::go::spawn(move || {
            let status = collect_storage_class_status_with_ctx(
                &security, timeout, &address, keyspace_id, table_id, &target,
            )
            .map(|status| StorageClassStoreStatus { store_id, ready: status.ready, total: status.total })
            .map_err(|error| {
                format!("failed to get storage class status from TiKV store {address} in state {state_name}: {error}")
            });
            let _ = result_tx.send(status);
        });
    }
    let mut statuses = Vec::with_capacity(stores.len());
    for _ in &stores {
        tidb_goruntime::select! {
            recv(result_rx) -> status => statuses.push(status.map_err(|error| error.to_string())??),
            recv(ctx.done()) -> _ => {
                return Err(ctx.err().map_or_else(|| "context canceled".to_owned(), |error| error.to_string()));
            }
        }
    }
    statuses.sort_by_key(|status| status.store_id);
    Ok(statuses)
}

/// The loop Go's `calculateColumnarProgressWithCtx` and
/// `CalculateColumnarIndexProgress` share: the `ready_of` count of every
/// TiKV store over their total, a failed store an error unless it is a
/// tombstone.
fn columnar_progress(
    table_id: i64,
    index_id: Option<i64>,
    tikv_stores: &[pd_http::StoreInfo],
    ready_of: &dyn Fn(&ColumnarStatusResp, &pd_http::StoreInfo) -> Result<u64, String>,
) -> Result<f64, String> {
    let manager = tiflash_replica_manager();
    let (security, keyspace_id) = (manager.security(), manager.keyspace_id());
    let mut ready = 0;
    let mut total = 0;
    for store_stat in tikv_stores {
        let addr = &store_stat.store.status_address;
        let Ok(columnar_status) = collect_columnar_status(&security, addr, keyspace_id, table_id, index_id) else {
            tidb_logutil::bg_logger().error(
                "Fail to get columnar status from TiKV.",
                &[
                    Field::int("tableID", table_id),
                    Field::string("addr", addr.clone()),
                ],
            );
            // If the store is not tombstone, return error
            if store_stat.store.state_name != "Tombstone" {
                return Err(format!(
                    "Failed to get columnar status from TiKV, store {addr} is {}",
                    store_stat.store.state_name
                ));
            }
            continue;
        };
        ready += ready_of(&columnar_status, store_stat)?;
        total += columnar_status.total;
    }
    if total == 0 {
        return Ok(0.0);
    }
    Ok(ready as f64 / total as f64)
}

/// Go `infosync.CalculateColumnarProgress` calculates columnar progress.
pub fn calculate_columnar_progress(table_id: i64, tikv_stores: &[pd_http::StoreInfo]) -> Result<f64, String> {
    columnar_progress(table_id, None, tikv_stores, &|status, _| Ok(status.ready))
}

/// Go `infosync.CalculateColumnarIndexProgress` calculates columnar index
/// progress.
pub fn calculate_columnar_index_progress(
    table_id: i64,
    index_id: i64,
    columnar_index_type: tidb_model::ColumnarIndexType,
    tikv_stores: &[pd_http::StoreInfo],
) -> Result<f64, String> {
    columnar_progress(table_id, Some(index_id), tikv_stores, &|status, store_stat| {
        if columnar_index_type == tidb_model::ColumnarIndexType::FULLTEXT {
            if !status.has_fts_index_ready {
                return Err(format!(
                    "fts-index-ready not found in TiKV columnar_status response from {} (store {}); please check TiKV version",
                    store_stat.store.status_address, store_stat.store.id
                ));
            }
            return Ok(status.fts_index_ready);
        }
        Ok(status.vector_index_ready)
    })
}

/// Go `helper.ComputeTiFlashStatus`: a count line followed by
/// space-separated region IDs.
///
/// # Errors
/// A missing line or an unparsable number.
pub fn compute_tiflash_status(body: &str) -> Result<Vec<i64>, String> {
    let mut lines = body.split_inclusive('\n');
    let mut next_line = || {
        lines
            .next()
            .filter(|line| line.ends_with('\n'))
            .map(|line| line.trim_matches(['\r', '\n', '\t']))
            .ok_or_else(|| "incomplete TiFlash sync-status response".to_owned())
    };
    let expected: i64 = next_line()?
        .parse()
        .map_err(|error| format!("TiFlash region count: {error}"))?;
    let regions: Vec<i64> = next_line()?
        .split(' ')
        .filter(|id| !id.is_empty())
        .map(|id| {
            id.parse()
                .map_err(|error| format!("TiFlash region ID: {error}"))
        })
        .collect::<Result<_, _>>()?;
    // Go warns on count disagreement but accepts the successfully parsed IDs.
    if expected != regions.len() as i64 {
        tidb_logutil::bg_logger().warn(
            "ComputeTiFlashStatus count check failed",
            &[
                Field::int("claim", expected),
                Field::int("real", regions.len()),
            ],
        );
    }
    Ok(regions)
}

/// Go `helper.CollectTiFlashStatusWithCtx`: the regions of the table one
/// TiFlash store holds, from its `sync-status` API.
/// The body is parsed whatever the HTTP status.
///
/// # Errors
/// The request or parse error.
pub fn collect_tiflash_status_with_ctx(
    security: &tidb_pd_client::ClusterSecurity,
    status_address: &str,
    keyspace_id: u32,
    table_id: i64,
) -> Result<Vec<i64>, String> {
    let schema = tidb_store_driver_txn::cluster_http::internal_http_schema(security);
    let stat_url = format!(
        "{schema}://{status_address}/tiflash/sync-status/keyspace/{keyspace_id}/table/{table_id}",
    );
    let client = tidb_store_driver_txn::cluster_http::internal_http_client(security)?;
    let body = client
        .get(stat_url)
        .send()
        .and_then(|response| response.text())
        .map_err(|error| error.to_string())?;
    compute_tiflash_status(&body)
}

/// Go `calculateTiFlashProgress` over `region_count` (Go
/// `GetTiFlashRegionCountFromPD`) and `collect` (Go
/// `CollectTiFlashStatusWithCtx` by status address): `(full replica
/// progress, one replica progress)`. A store that fails is skipped unless
/// it is up or disconnected (Go `getTiFlashPeerWithoutLagCount`).
///
/// # Errors
/// PD's error, a zero region count, or a live store's error.
pub fn calculate_tiflash_progress(
    region_count: Result<i64, String>,
    table_id: i64,
    replica_count: u64,
    tiflash_stores: &[pd_http::StoreInfo],
    collect: impl Fn(&str) -> Result<Vec<i64>, String>,
) -> Result<(f64, f64), String> {
    let region_count = region_count.inspect_err(|_| {
        tidb_logutil::bg_logger().warn(
            "Fail to get regionCount from PD.",
            &[Field::int("tableID", table_id)],
        );
    })?;
    if region_count <= 0 {
        tidb_logutil::bg_logger().warn(
            "region count getting from PD is 0.",
            &[Field::int("tableID", table_id)],
        );
        return Err("region count getting from PD is 0".to_owned());
    }
    // A region counts once even when several stores hold it.
    let mut regions_with_peer = std::collections::HashSet::new();
    let mut peer_count = 0usize;
    for store in tiflash_stores {
        let mut collected = collect(&store.store.status_address);
        // Go `getTiFlashPeerWithoutLagCount`: a test answers a Down store
        // with an error.
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/domain/infosync/OneTiFlashStoreDown", |_| {
            if store.store.state_name == "Down" {
                collected = Err("mock TiFlash down".to_owned());
            }
        });
        let store_regions: std::collections::HashSet<_> = match collected
        {
            Ok(regions) => regions.into_iter().collect(),
            // Down, offline or tombstone stores are skipped: PD migrates
            // their regions.
            Err(error)
                if store.store.state_name == "Up" || store.store.state_name == "Disconnected" =>
            {
                tidb_logutil::bg_logger().warn(
                    "Fail to get peer count from TiFlash.",
                    &[
                        Field::int("tableID", table_id),
                        Field::string("storeAddr", store.store.status_address.clone()),
                        Field::string("error", error.clone()),
                    ],
                );
                return Err(error);
            }
            Err(_) => continue,
        };
        peer_count += store_regions.len();
        regions_with_peer.extend(store_regions);
    }
    let region_count = region_count as f64;
    // Balancing between TiFlash stores may leave more than `replica_count`
    // peers on some regions.
    let full_replica_progress =
        (peer_count as f64 / (region_count * replica_count as f64)).min(1.0);
    let one_replica_progress = regions_with_peer.len() as f64 / region_count;
    Ok((full_replica_progress, one_replica_progress))
}

/// Go `infosync.GetTiFlashProgressStores`: the TiFlash write stores and the
/// TiKV stores, TiFlash compute nodes left out.
///
/// # Errors
/// PD's error.
pub fn get_tiflash_progress_stores(
) -> Result<(Vec<pd_http::StoreInfo>, Vec<pd_http::StoreInfo>), String> {
    let stats = get_tiflash_stores_stat()?;
    let (mut tiflash_stores, mut tikv_stores) = (Vec::new(), Vec::new());
    for store in stats.stores {
        if tidb_util_engine::is_tiflash_http_resp(&store.store) {
            if tidb_util_engine::is_tiflash_write_http_resp(&store.store) {
                tiflash_stores.push(store);
            }
            continue;
        }
        tikv_stores.push(store);
    }
    Ok((tiflash_stores, tikv_stores))
}

/// Go `infosync.MustGetTiFlashProgress`: the cached progress, or the
/// lower of the TiFlash progress (with TiFlash stores) and the columnar
/// progress (with TiKV stores), cached.
///
/// # Errors
/// The calculation's error.
pub fn must_get_tiflash_progress(
    table_id: i64,
    replica_count: u64,
    tiflash_stores: &[pd_http::StoreInfo],
    tikv_stores: &[pd_http::StoreInfo],
) -> Result<f64, String> {
    let manager = tiflash_replica_manager();
    if let Some(progress) = manager.get_tiflash_progress_from_cache(table_id) {
        return Ok(progress);
    }
    let mut tiflash_progress = 1.0;
    let mut columnar_progress = 1.0;
    if !tiflash_stores.is_empty() {
        tiflash_progress = manager
            .calculate_tiflash_progress(table_id, replica_count, tiflash_stores)?
            .0;
    }
    if !tikv_stores.is_empty() {
        columnar_progress = calculate_columnar_progress(table_id, tikv_stores)?;
    }
    let progress = f64::min(tiflash_progress, columnar_progress);
    manager.update_tiflash_progress_cache(table_id, progress);
    Ok(progress)
}

/// Go `infosync.MustGetTiFlashProgressWithCircuitBreaker`:
/// [`must_get_tiflash_progress`] bounded by `cse.columnar-collect-timeout`,
/// with whether that timeout passed (the progress is 1 then). The stores are
/// read on a thread of their own, so a store that does not answer cannot hold
/// the caller.
///
/// # Errors
/// The calculation's error.
pub fn must_get_tiflash_progress_with_circuit_breaker(
    table_id: i64,
    replica_count: u64,
    tiflash_stores: &Arc<Vec<pd_http::StoreInfo>>,
    tikv_stores: &Arc<Vec<pd_http::StoreInfo>>,
) -> Result<(f64, bool), String> {
    let nanos = tidb_config::config_tree::config::get_global_config().cse.columnar_collect_timeout;
    if nanos <= 0 {
        return Ok((1.0, true));
    }
    if let Some(progress) = get_tiflash_progress_from_cache(table_id) {
        return Ok((progress, false));
    }
    let (tiflash_stores, tikv_stores) = (Arc::clone(tiflash_stores), Arc::clone(tikv_stores));
    let (done_tx, done_rx) = tidb_goruntime::chan::bounded(1);
    tidb_goruntime::go::spawn_os_thread(move || {
        let _ = done_tx.send(must_get_tiflash_progress(table_id, replica_count, &tiflash_stores, &tikv_stores));
    });
    match done_rx.recv_timeout(std::time::Duration::from_nanos(nanos.unsigned_abs())) {
        Ok(progress) => Ok((progress?, false)),
        Err(tidb_goruntime::chan::RecvTimeoutError::Timeout) => Ok((1.0, true)),
        Err(tidb_goruntime::chan::RecvTimeoutError::Disconnected) => {
            Err("the TiFlash progress calculation panicked".to_owned())
        }
    }
}

/// Go `infosync.UpdateTiFlashProgressCache`.
pub fn update_tiflash_progress_cache(table_id: i64, progress: f64) {
    tiflash_replica_manager().update_tiflash_progress_cache(table_id, progress);
}

/// Go `infosync.GetTiFlashProgressFromCache`.
pub fn get_tiflash_progress_from_cache(table_id: i64) -> Option<f64> {
    tiflash_replica_manager().get_tiflash_progress_from_cache(table_id)
}

/// Go `infosync.DeleteTiFlashProgressFromCache`.
pub fn delete_tiflash_progress_from_cache(table_id: i64) {
    tiflash_replica_manager().delete_tiflash_progress_from_cache(table_id);
}

/// Go `infosync.CleanTiFlashProgressCache`.
pub fn clean_tiflash_progress_cache() {
    tiflash_replica_manager().clean_tiflash_progress_cache();
}

/// Go `infosync.DeleteTiFlashTableSyncProgress`: drops the cached progress
/// of the table, or of each of its partitions.
pub fn delete_tiflash_table_sync_progress(table_info: &tidb_model::table_info::TableInfo) {
    let manager = tiflash_replica_manager();
    if let Some(pi) = table_info.get_partition_info() {
        for p in pi.read().definitions.snapshot() {
            manager.delete_tiflash_progress_from_cache(p.id);
        }
    } else {
        manager.delete_tiflash_progress_from_cache(table_info.id);
    }
}

/// Go `infosync.SetTiFlashGroupConfig`.
pub fn set_tiflash_group_config() -> Result<(), String> {
    info("SetTiFlashGroupConfig", &[]);
    tiflash_replica_manager().set_tiflash_group_config()
}

/// Go `infosync.ConfigureTiFlashPDForTable`.
pub fn configure_tiflash_pd_for_table(id: i64, count: u64, location_labels: &[String]) -> Result<(), String> {
    if !tiflash_enabled() {
        return Ok(());
    }
    info(
        "ConfigureTiFlashPDForTable",
        &[Field::int("tableID", id), Field::uint("count", count)],
    );
    tiflash_replica_manager().set_placement_rule(&make_new_rule(id, count, location_labels))
}

/// Go `infosync.ConfigureTiFlashPDForPartitions`: one rule per partition in
/// one batch, then, when `accel`, the accelerated scheduling of them.
pub fn configure_tiflash_pd_for_partitions(
    accel: bool,
    partition_ids: &[i64],
    count: u64,
    location_labels: &[String],
    table_id: i64,
) -> Result<(), String> {
    if !tiflash_enabled() {
        return Ok(());
    }
    let rules: Vec<_> = partition_ids
        .iter()
        .map(|&id| {
            info(
                "ConfigureTiFlashPDForPartitions",
                &[
                    Field::int("tableID", table_id),
                    Field::int("partID", id),
                    Field::bool("accel", accel),
                    Field::uint("count", count),
                ],
            );
            make_new_rule(id, count, location_labels)
        })
        .collect();
    let manager = tiflash_replica_manager();
    manager.set_placement_rule_batch(&rules)?;
    if accel {
        manager.post_accelerate_schedule_batch(partition_ids)?;
    }
    Ok(())
}

/// Go `infosync.DeleteTiFlashPlacementRules`: a zero-count rule per table,
/// which the batch deletes.
pub fn delete_tiflash_placement_rules(physical_table_ids: &[i64]) -> Result<(), String> {
    info("DeleteTiFlashPlacementRules", &[]);
    let rules: Vec<_> = physical_table_ids
        .iter()
        .map(|&id| make_new_rule(id, 0, &[]))
        .collect();
    tiflash_replica_manager().set_placement_rule_batch(&rules)
}

/// Go `MakeRuleID`: the rule ID for TiFlash with the given table ID.
pub fn make_rule_id(id: i64) -> String {
    format!("table-{id}-r")
}

/// Go `MakeNewRule` (over `makeBaseRule`): the TiFlash learner rule of one
/// physical table. The raw keys are the record range, which the manager's
/// [`encode_rule`] puts in its keyspace; the rule's JSON carries them
/// memcomparable-encoded in hex.
pub fn make_new_rule(id: i64, count: u64, location_labels: &[String]) -> pd_http::Rule {
    pd_http::Rule {
        group_id: tidb_placement::TIFLASH_RULE_GROUP_ID.to_owned(),
        id: make_rule_id(id),
        index: tidb_placement::RULE_INDEX_TIFLASH,
        r#override: false,
        start_key: tidb_tablecodec::table_key::gen_table_record_prefix(id),
        end_key: tidb_tablecodec::table_key::encode_table_prefix(id + 1),
        role: pd_http::LEARNER,
        count: count as i64,
        label_constraints: vec![pd_http::LabelConstraint {
            key: tidb_placement::ENGINE_LABEL_KEY.to_owned(),
            op: pd_http::IN,
            values: vec![tidb_placement::ENGINE_LABEL_TIFLASH.to_owned()],
        }],
        location_labels: location_labels.to_vec(),
        ..pd_http::Rule::default()
    }
}

/// Go `encodeRule`: the rule with its range and ID in `codec`'s keyspace.
fn encode_rule(codec: tikv_client::request::Keyspace, rule: &pd_http::Rule) -> pd_http::Rule {
    let mut rule = rule.clone();
    (rule.start_key, rule.end_key) = codec.encode_range(&rule.start_key, &rule.end_key);
    rule.id = encode_rule_id(codec, rule.id);
    rule
}

/// Go `encodeRuleID`: `table-<tableID>-r` under API V1 and
/// `keyspace-<keyspaceID>-table-<tableID>-r` under API V2.
fn encode_rule_id(codec: tikv_client::request::Keyspace, rule_id: String) -> String {
    match codec {
        tikv_client::request::Keyspace::Enable { keyspace_id } => format!("keyspace-{keyspace_id}-{rule_id}"),
        _ => rule_id,
    }
}

/// The record range of `table_id` as PD's region APIs take it:
/// `EncodeRegionRange` over `GenTableRecordPrefix` .. `EncodeTablePrefix(id+1)`.
fn tiflash_region_range(codec: tikv_client::request::Keyspace, table_id: i64) -> (Vec<u8>, Vec<u8>) {
    codec.encode_region_range(
        &tidb_tablecodec::table_key::gen_table_record_prefix(table_id),
        &tidb_tablecodec::table_key::encode_table_prefix(table_id + 1),
    )
}

#[cfg(test)]
mod tests {
    /// Go `NewMockTiFlash`'s status server: a table TiFlash has not synced
    /// answers no region; a placement rule syncs its one region (Go's PD
    /// scheduling mock), `NotAvailable` hides it, and a network error is a
    /// 404 the status reader reports.
    #[test]
    fn mock_tiflash_status_server_answers_sync_status() {
        let tiflash = super::MockTiFlash::new();
        let addr = tiflash.status_addr();
        assert!(!addr.is_empty());
        let security = tidb_pd_client::ClusterSecurity::default();
        assert_eq!(super::collect_tiflash_status_with_ctx(&security, &addr, tikv_client::tikv::NULLSPACE_ID, 61).unwrap(), Vec::<i64>::new());
        tiflash.handle_set_placement_rule(&super::make_new_rule(61, 1, &[])).unwrap();
        assert_eq!(super::collect_tiflash_status_with_ctx(&security, &addr, tikv_client::tikv::NULLSPACE_ID, 61).unwrap(), vec![1]);
        assert_eq!(tiflash.placement_rules_len(), 1);
        assert!(tiflash.check_placement_rule(&super::make_new_rule(61, 1, &[])));
        assert!(!tiflash.check_placement_rule(&super::make_new_rule(61, 2, &[])));
        tiflash.set_not_available(true);
        assert_eq!(super::collect_tiflash_status_with_ctx(&security, &addr, tikv_client::tikv::NULLSPACE_ID, 61).unwrap(), Vec::<i64>::new());
        tiflash.set_not_available(false);
        tiflash.set_network_error(true);
        assert!(super::collect_tiflash_status_with_ctx(&security, &addr, tikv_client::tikv::NULLSPACE_ID, 61).is_err());
        tiflash.close_status_server();
    }

    fn storage_class_status(route: impl Fn(&str) -> (u16, String) + Send + Sync + 'static, keyspace: u32, target: &str) -> Result<StorageClassStatusResp, String> {
        let server = MockStatusServer::new(route).unwrap();
        collect_storage_class_status_with_ctx(
            &tidb_pd_client::ClusterSecurity::default(), std::time::Duration::from_secs(30), &server.addr(), keyspace, 123, target,
        )
    }

    /// Go `TestCollectStorageClassStatusWithCtx`.
    #[test]
    fn test_collect_storage_class_status_with_ctx() {
        for (body, ready, total) in [
            (r#"{"ready":7,"total":9}"#, 7, 9),
            (r#"{"ready":1,"total":1}"#, 1, 1),
            (r#"{"ready":0,"total":0}"#, 0, 0),
            (r#"{"ready":0,"total":1}"#, 0, 1),
        ] {
            let got = Arc::new(Mutex::new(String::new()));
            let seen = Arc::clone(&got);
            let status = storage_class_status(
                move |target| {
                    *seen.lock().unwrap() = target.to_owned();
                    (200, body.to_owned())
                },
                42,
                "STANDARD",
            );
            assert_eq!(status, Ok(StorageClassStatusResp { ready, total }), "{body}");
            assert_eq!(*got.lock().unwrap(), "/kvengine/storage_class_status?keyspace_id=42&table_id=123&target=STANDARD");
        }
    }

    /// Go `TestCollectStorageClassStatusWithCtxRejectsBadResponse`.
    #[test]
    fn test_collect_storage_class_status_with_ctx_rejects_bad_response() {
        let error = |status: u16, body: &'static str| {
            storage_class_status(move |_| (status, body.to_owned()), 1, "IA").expect_err(body)
        };
        assert!(error(503, "not ready").contains("status 503"));
        error(200, r#"{"ready":"#);
        for body in ["{}", "null", r#"{"ready":0}"#, r#"{"total":0}"#, r#"{"ready":null,"total":0}"#, r#"{"ready":0,"total":null}"#] {
            assert!(error(200, body).contains("must contain ready and total"), "{body}");
        }
        for body in [
            r#"{"ready":-1,"total":1}"#,
            r#"{"ready":0,"total":-1}"#,
            r#"{"ready":"1","total":1}"#,
            r#"{"ready":0,"total":"1"}"#,
            r#"{"ready":0.5,"total":1}"#,
            r#"{"ready":0,"total":1.5}"#,
        ] {
            error(200, body);
        }
        assert!(error(200, r#"{"ready":2,"total":1}"#).contains("ready 2 greater than total 1"));
    }

    fn tikv_store(id: i64, status_address: &str, state_name: &str) -> pd_http::StoreInfo {
        let mut store = pd_http::StoreInfo::default();
        store.store.id = id;
        store.store.status_address = status_address.to_owned();
        store.store.state_name = state_name.to_owned();
        store
    }

    /// Go `TestTiFlashManager`'s `storageClassStatusCollectsCounters`.
    #[test]
    fn storage_class_status_collects_counters() {
        let server = MockStatusServer::new(|_| (200, r#"{"ready":2,"total":3}"#.to_owned())).unwrap();
        let stores = [
            tikv_store(3, &server.addr(), "Up"),
            tikv_store(1, &server.addr(), "Offline"),
            tikv_store(2, "127.0.0.1:1", "Tombstone"),
        ];
        let statuses =
            collect_storage_class_status(&tidb_gocontext::Context::background(), std::time::Duration::from_secs(30), 1024, "IA", &stores);
        assert_eq!(
            statuses,
            Ok(vec![
                StorageClassStoreStatus { store_id: 1, ready: 2, total: 3 },
                StorageClassStoreStatus { store_id: 3, ready: 2, total: 3 },
            ])
        );
    }

    /// Go `TestTiFlashManager`'s `storageClassStatusCancelsPendingRequests`:
    /// a failed store's error is answered without waiting for the others.
    #[test]
    fn storage_class_status_does_not_wait_for_pending_requests() {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let (started_tx, release_rx) = (std::sync::Mutex::new(started_tx), std::sync::Mutex::new(release_rx));
        let started_rx = std::sync::Mutex::new(started_rx);
        let blocking = MockStatusServer::new(move |_| {
            let _ = started_tx.lock().unwrap().send(());
            let _ = release_rx.lock().unwrap().recv();
            (200, r#"{"ready":2,"total":3}"#.to_owned())
        })
        .unwrap();
        let failed = MockStatusServer::new(move |target| {
            let _ = started_rx.lock().unwrap().recv();
            assert!(!target.contains("schema_version"), "{target}");
            (503, "unavailable".to_owned())
        })
        .unwrap();
        let stores = [tikv_store(1, &failed.addr(), "Up"), tikv_store(2, &blocking.addr(), "Up")];
        let error =
            collect_storage_class_status(&tidb_gocontext::Context::background(), std::time::Duration::from_secs(300), 1024, "IA", &stores)
                .unwrap_err();
        assert!(error.contains("status 503"), "{error}");
        drop(release_tx);
    }

    use super::*;

    /// Go `info_test.go`'s `circuitBreakerReturnsOnTimeout`: a store that
    /// never answers holds the caller for the collect timeout only.
    #[test]
    fn the_progress_circuit_breaker_returns_on_timeout() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let mut silent = pd_http::StoreInfo::default();
        silent.store.id = 1;
        silent.store.status_address = listener.local_addr().unwrap().to_string();
        silent.store.state_name = "Up".to_owned();
        let restore = tidb_config::config_tree::config::restore_func();
        tidb_config::config_tree::config::update_global(|config| {
            config.cse.columnar_collect_timeout = 50_000_000;
        });
        let answer =
            must_get_tiflash_progress_with_circuit_breaker(1024, 1, &Arc::default(), &Arc::new(vec![silent]));
        restore();
        assert_eq!(answer, Ok((1.0, true)));
    }

    /// Go `encodeRule`, `encodeRuleID` and `GetRegionCountFromPD`'s range:
    /// bare under API V1, in the store's keyspace under API V2.
    #[test]
    fn a_keyspaces_rules_and_ranges_carry_the_keyspace() {
        use tikv_client::request::Keyspace;
        let rule = make_new_rule(100, 1, &[]);
        let v1 = super::encode_rule(Keyspace::Disable, &rule);
        assert_eq!((v1.id.as_str(), &v1.start_key, &v1.end_key), ("table-100-r", &rule.start_key, &rule.end_key));

        let codec = Keyspace::try_enable(42).unwrap();
        let v2 = super::encode_rule(codec, &rule);
        assert_eq!(v2.id, "keyspace-42-table-100-r");
        assert_eq!(v2.start_key, [&[b'x', 0, 0, 42][..], &rule.start_key].concat());
        assert_eq!(v2.end_key, [&[b'x', 0, 0, 42][..], &rule.end_key].concat());

        let mut start = Vec::new();
        tidb_codec::encode_bytes(&mut start, &v2.start_key);
        let mut end = Vec::new();
        tidb_codec::encode_bytes(&mut end, &v2.end_key);
        assert_eq!(super::tiflash_region_range(codec, 100), (start, end));
    }

    #[test]
    fn a_tiflash_rule_delete_is_go_make_new_rule_with_a_zero_count() {
        let rule = serde_json::to_value(make_new_rule(100, 0, &[])).unwrap();
        assert_eq!("tiflash", rule["group_id"]);
        assert_eq!("table-100-r", rule["id"]);
        assert_eq!(120, rule["index"]);
        assert_eq!(0, rule["count"]);
        // `t\x80\0\0\0\0\0\0\x64_r` and `t\x80\0\0\0\0\0\0\x65`, memcomparable.
        assert_eq!("7480000000000000ff645f720000000000fa", rule["start_key"]);
        assert_eq!("7480000000000000ff6500000000000000f8", rule["end_key"]);
    }

    fn store(state: &str, labels: &[(&str, &str)], addr: &str) -> pd_http::StoreInfo {
        pd_http::StoreInfo {
            store: pd_http::MetaStore {
                state_name: state.to_owned(),
                status_address: addr.to_owned(),
                labels: labels
                    .iter()
                    .map(|(key, value)| pd_http::StoreLabel {
                        key: (*key).to_owned(),
                        value: (*value).to_owned(),
                    })
                    .collect(),
                ..Default::default()
            },
            ..Default::default()
        }
    }

    /// Go `calculateTiFlashProgress`: a region counts once for the one
    /// replica progress, peers count toward the full one (capped at 1), and
    /// only a live store's failure is an error.
    #[test]
    fn tiflash_progress_counts_regions_and_peers_like_go() {
        let stores = [
            store("Up", &[], "a"),
            store("Up", &[], "b"),
            store("Down", &[], "c"),
        ];
        let collect = |addr: &str| match addr {
            "a" => Ok(vec![1, 2]),
            "b" => Ok(vec![2]),
            _ => Err("down".to_owned()),
        };
        assert_eq!(
            calculate_tiflash_progress(Ok(4), 7, 2, &stores, collect).unwrap(),
            (3.0 / 8.0, 0.5)
        );
        // More peers than replicas while PD balances: capped.
        assert_eq!(
            calculate_tiflash_progress(Ok(1), 7, 1, &stores, collect).unwrap(),
            (1.0, 2.0)
        );
        assert_eq!(
            calculate_tiflash_progress(Ok(0), 7, 1, &stores, collect).unwrap_err(),
            "region count getting from PD is 0"
        );
        calculate_tiflash_progress(Err("pd".to_owned()), 7, 1, &stores, collect).unwrap_err();
        let live_failure = [store("Disconnected", &[], "c")];
        assert_eq!(
            calculate_tiflash_progress(Ok(1), 7, 1, &live_failure, collect).unwrap_err(),
            "down"
        );
    }

    /// Go `ComputeTiFlashStatus`: the count line, then the IDs.
    #[test]
    fn compute_tiflash_status_reads_the_region_ids() {
        assert_eq!(
            compute_tiflash_status("2\n1009 1010 \n").unwrap(),
            vec![1009, 1010]
        );
        compute_tiflash_status("2\n1009").unwrap_err();
    }

    /// Go `engine.IsTiFlashWriteHTTPResp`: a compute node is not a write
    /// store.
    #[test]
    fn tiflash_write_stores_exclude_compute_nodes() {
        assert!(tidb_util_engine::is_tiflash_write_http_resp(
            &store("Up", &[("engine", "tiflash")], "").store
        ));
        assert!(!tidb_util_engine::is_tiflash_write_http_resp(
            &store("Up", &[("engine", "tiflash_compute")], "").store
        ));
        assert!(tidb_util_engine::is_tiflash_http_resp(
            &store("Up", &[("engine", "tiflash_compute")], "").store
        ));
    }
}
