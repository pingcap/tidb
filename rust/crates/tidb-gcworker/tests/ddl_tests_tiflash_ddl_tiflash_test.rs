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

//! Go `pkg/ddl/tests/tiflash/ddl_tiflash_test.go`'s tests that run Go's
//! `gcworker.NewMockGCWorker` over the test store. The rest of the file is
//! `tidb-session`'s `ddl_tests_tiflash_ddl_tiflash_test`; these live here
//! because the GC worker sits above the session.

// Runs on jemalloc, as the server binary does.
use tidb_jemalloc as _;
tidb_planner_init::link!();

use std::sync::Arc;
use std::time::Duration;

use tidb_domain_infosync::tiflash_manager::make_new_rule;
use tidb_infoschema::TableEntry;
use tidb_session::testkit::TestKit;

/// Go `RoundToBeAvailable`.
const ROUND_TO_BE_AVAILABLE: u32 = 2;
/// Go `RoundToBeAvailablePartitionTable`.
const ROUND_TO_BE_AVAILABLE_PARTITION_TABLE: u32 = 3;

/// Go `ddl.PollTiFlashInterval`.
fn poll_tiflash_interval() -> Duration {
    tidb_ddl::tiflash_replica_manager::poll_tiflash_interval()
}

/// Go `tb.Meta()` of `db.table` in the latest schema.
fn table_meta(tk: &TestKit, db: &str, table: &str) -> tidb_model::TableInfo {
    match tk.get_table_by_name(db, table) {
        TableEntry::Kv(table) => table.meta().read().clone(),
        other => panic!("{db}.{table} is not a stored table: {other:?}"),
    }
}

/// Go `ChangeGCSafePoint`.
fn change_gc_safe_point(
    tk: &mut TestKit,
    at: chrono::DateTime<chrono::Local>,
    enable: &str,
    life_time: &str,
) {
    let last_safe_point = at.format("%Y%m%d-%H:%M:%S %z").to_string();
    for (name, value) in [
        ("tikv_gc_safe_point", last_safe_point.as_str()),
        ("tikv_gc_enable", enable),
        ("tikv_gc_life_time", life_time),
    ] {
        tk.must_exec(&format!(
            "INSERT HIGH_PRIORITY INTO mysql.tidb VALUES ('{name}', '{value}', '') \
             ON DUPLICATE KEY UPDATE variable_value = '{value}'"
        ));
    }
}

/// Go `TempDisableEmulatorGC`: the emulator restored on drop.
struct TempDisableEmulatorGc(bool);

impl TempDisableEmulatorGc {
    fn new() -> Self {
        let origin = tidb_ddl_util::is_emulator_gc_enable();
        tidb_ddl_util::emulator_gc_disable();
        Self(origin)
    }
}

impl Drop for TempDisableEmulatorGc {
    fn drop(&mut self) {
        if self.0 {
            tidb_ddl_util::emulator_gc_enable();
        } else {
            tidb_ddl_util::emulator_gc_disable();
        }
    }
}

/// Go `gcworker.NewMockGCWorker(s.store)`.
fn new_mock_gc_worker(tk: &mut TestKit) -> tidb_gcworker::MockGcWorker {
    let (factory, opener) = tk.session().gc_worker_parts_for_test();
    let deps =
        tidb_gcworker::node::gc_worker_deps(&factory, opener.store(), Arc::new(opener.clone()));
    tidb_gcworker::MockGcWorker::new(deps).expect("the mock GC worker")
}

/// Go `tiflashContext.SetPdLoop`: `ddl.PullTiFlashPdTick` until the guard
/// drops.
struct SetPdLoop(u64);

impl SetPdLoop {
    fn new(tick: u64) -> Self {
        use std::sync::atomic::Ordering;
        Self(tidb_ddl::tiflash_replica_manager::PULL_TIFLASH_PD_TICK.swap(tick, Ordering::SeqCst))
    }
}

impl Drop for SetPdLoop {
    fn drop(&mut self) {
        use std::sync::atomic::Ordering;
        tidb_ddl::tiflash_replica_manager::PULL_TIFLASH_PD_TICK.store(self.0, Ordering::SeqCst);
    }
}

/// Go `TestTiFlashNoRedundantPDRules`.
#[test]
fn test_tiflash_no_redundant_pd_rules() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    let gc_worker = new_mock_gc_worker(&mut tk);
    // Disable emulator GC, otherwise delete range will be automatically called.
    let _gc = TempDisableEmulatorGc::new();
    let _ignore = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/ignoreDeleteRangeFailed",
        "return",
    );
    let _pd_loop = SetPdLoop::new(10000);

    // Clean all rules
    tiflash.clean_placement_rules();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");
    tk.must_exec("drop table if exists ddltiflashp");
    tk.must_exec("create table ddltiflash(z int)");
    tk.must_exec("create table ddltiflashp(z int) PARTITION BY RANGE(z) (PARTITION p0 VALUES LESS THAN (10),PARTITION p1 VALUES LESS THAN (20), PARTITION p2 VALUES LESS THAN (30))");

    let mut total = 0;
    assert_eq!(tiflash.placement_rules_len(), total);

    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    total += 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    assert_eq!(tiflash.placement_rules_len(), total);

    tk.must_exec("alter table ddltiflashp set tiflash replica 1");
    total += 3;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);

    let less_than = 40;
    tk.must_exec(&format!(
        "ALTER TABLE ddltiflashp ADD PARTITION (PARTITION pn VALUES LESS THAN ({less_than}))"
    ));
    total += 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);

    tk.must_exec("alter table ddltiflashp truncate partition p1");
    total += 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);
    // Now gc will trigger, and will remove dropped partition.
    gc_worker.delete_ranges(u64::MAX).unwrap();
    total -= 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);

    tk.must_exec("alter table ddltiflashp drop partition p2");
    gc_worker.delete_ranges(u64::MAX).unwrap();
    total -= 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);

    tk.must_exec("truncate table ddltiflash");
    total += 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);
    gc_worker.delete_ranges(u64::MAX).unwrap();
    total -= 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    assert_eq!(tiflash.placement_rules_len(), total);

    tk.must_exec("drop table ddltiflash");
    total -= 1;
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE_PARTITION_TABLE);
    gc_worker.delete_ranges(u64::MAX).unwrap();
    assert_eq!(tiflash.placement_rules_len(), total);
}

/// Go `TestSetPlacementRuleWithGCWorker`.
#[test]
fn test_set_placement_rule_with_gc_worker() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    let _ignore = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/store/gcworker/ignoreDeleteRangeFailed",
        "return",
    );
    let _pd_loop = SetPdLoop::new(10000);
    let gc_worker = new_mock_gc_worker(&mut tk);
    // Make SetPdLoop take effects.
    std::thread::sleep(Duration::from_secs(1));

    let _gc = TempDisableEmulatorGc::new();

    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash_gc");
    tk.must_exec("create table ddltiflash_gc(z int)");
    tk.must_exec("alter table ddltiflash_gc set tiflash replica 1 location labels 'a','b'");
    let meta = table_meta(&tk, "test", "ddltiflash_gc");

    let expect_rule = make_new_rule(meta.id, 1, &["a".to_owned(), "b".to_owned()]);
    assert!(tiflash.check_placement_rule(&expect_rule));

    change_gc_safe_point(
        &mut tk,
        chrono::Local::now() - chrono::Duration::hours(1),
        "true",
        "10m0s",
    );
    tk.must_exec("drop table ddltiflash_gc");
    // Run delete-range GC to remove the old KV range and its associated rules.
    gc_worker.delete_ranges(u64::MAX).unwrap();

    // Wait GC
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE);
    assert!(!tiflash.check_placement_rule(&expect_rule));
}

/// Go `CheckTableAvailable`.
fn check_table_available(tk: &TestKit, count: u64) {
    let meta = table_meta(tk, "test", "ddltiflash");
    let replica = meta
        .tiflash_replica
        .as_ref()
        .expect("a TiFlash replica")
        .read()
        .clone();
    assert!(replica.available);
    assert_eq!(replica.count, count);
    assert!(replica.location_labels.is_empty());
}

/// Go `TestTiFlashReorgPartition`.
#[test]
fn test_tiflash_reorg_partition() {
    tidb_ddl::worker::set_wait_time_when_error_occurred(std::time::Duration::from_micros(1));
    use std::sync::atomic::{AtomicBool, Ordering};
    let (mut tk, tiflash) = TestKit::new_with_tiflash_context();
    let _gc = TempDisableEmulatorGc::new();
    tk.must_exec("use test");
    tk.must_exec("drop table if exists ddltiflash");

    tk.must_exec(
        "create table ddltiflash (id int, vc varchar(255), i int, key (vc), key(i,vc)) \
         partition by range (id) \
         (partition p0 values less than (1000000), partition p1 values less than (2000000))",
    );
    tk.must_exec("alter table ddltiflash set tiflash replica 1");
    std::thread::sleep(poll_tiflash_interval() * ROUND_TO_BE_AVAILABLE * 3);
    check_table_available(&tk, 1);
    let meta = table_meta(&tk, "test", "ddltiflash");
    let first_partition_id = meta
        .partition
        .as_ref()
        .unwrap()
        .read()
        .definitions
        .snapshot()[0]
        .id;
    let rule_name = format!("table-{first_partition_id}-r");
    assert!(tiflash.get_placement_rule(&rule_name).is_some());

    // Note that the mock TiFlash does not have any data or regions, so the wait for regions being available will fail
    let done = Arc::new(AtomicBool::new(false));
    let hook = {
        let done = Arc::clone(&done);
        move |job: &mut dyn std::any::Any| {
            let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
            if !done.load(Ordering::SeqCst)
                && job.type_ == tidb_model::ActionType::ACTION_REORGANIZE_PARTITION
                && job.schema_state == tidb_model::SchemaState::DELETE_ONLY
            {
                // Let it fail once (to check that code path) then increase the count to skip retry
                if job.error_count > 0 {
                    job.error_count = 1000;
                    done.store(true, Ordering::SeqCst);
                }
            }
        }
    };
    let fail_once = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        hook,
    );
    tk.must_contain_err_msg(
        "alter table ddltiflash reorganize partition p0 into (partition p0 values less than (500000), partition p500k values less than (1000000))",
        "[ddl] add partition wait for tiflash replica to complete",
    );
    drop(fail_once);

    done.store(false, Ordering::SeqCst);
    let regions = tk.session().mock_region_manager_for_test();
    let hook = {
        let done = Arc::clone(&done);
        let regions = Arc::clone(&regions);
        move |job: &mut dyn std::any::Any| {
            let job = job.downcast_mut::<tidb_model::Job>().expect("a DDL job");
            if !done.load(Ordering::SeqCst)
                && job.type_ == tidb_model::ActionType::ACTION_REORGANIZE_PARTITION
                && job.schema_state == tidb_model::SchemaState::DELETE_ONLY
            {
                // Let it fail once (to check that code path) then mock the regions into the partitions
                if job.error_count > 0 {
                    // Add the tiflash stores as peers for the new regions, to fullfil the check
                    // in checkPartitionReplica
                    let args = tidb_model::get_table_partition_args(job).unwrap().unwrap();
                    let definitions = args
                        .read()
                        .part_info
                        .get()
                        .unwrap()
                        .read()
                        .definitions
                        .snapshot();
                    let stores = regions.get_all_stores();
                    for definition in definitions.iter() {
                        let (start_key, end_key) =
                            tidb_tablecodec::table_key::get_table_handle_key_range(definition.id);
                        // Go's PD client encodes the keys (client-go's codec PD client).
                        let (mut start, mut end) = (Vec::new(), Vec::new());
                        tidb_codec::encode_bytes(&mut start, &start_key);
                        tidb_codec::encode_bytes(&mut end, &end_key);
                        for (region, _) in regions.scan_regions(&start, &end, 0) {
                            // similar as storeHasEngineTiFlashLabel
                            for store in &stores {
                                if store.labels.iter().any(|label| {
                                    label.key == tidb_placement::ENGINE_LABEL_KEY
                                        && label.value == tidb_placement::ENGINE_LABEL_TIFLASH
                                }) {
                                    regions.add_peer(region.id, store.id, 1);
                                }
                            }
                        }
                    }
                    done.store(true, Ordering::SeqCst);
                }
            }
        }
    };
    let add_peers = tidb_failpoint::enable_call_for_test(
        "github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep",
        hook,
    );
    tk.must_exec("alter table ddltiflash reorganize partition p0 into (partition p0 values less than (500000), partition p500k values less than (1000000))");
    drop(add_peers);
    tk.must_exec("admin check table ddltiflash");
    assert!(tiflash.get_placement_rule(&rule_name).is_some());
    let gc_worker = new_mock_gc_worker(&mut tk);
    gc_worker.delete_ranges(u64::MAX).unwrap();
    assert!(tiflash.get_placement_rule(&rule_name).is_none());
    tk.must_exec("drop table ddltiflash");
}
