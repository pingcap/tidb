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

//! Go `pkg/domain/ru_stats_test.go`'s `TestWriteRUStatistics`.

use super::*;

use chrono::{DateTime, Duration, FixedOffset, NaiveDate, TimeZone};
use tidb_domain_core::domain::ru_stats::RuStatsWriter;
use tidb_domain_infosync::resource_manager_client as rm_client;

/// Go `testRMClient.groups[…].RUStats`, in the mock PD's group.
fn set_ru(group: &str, rru: f64, wru: f64) {
    let mut group = rm_client::get_resource_group(group).unwrap();
    let stats = group.ru_stats.get_or_insert_default();
    stats.r_r_u = rru;
    stats.w_r_u = wru;
    rm_client::modify_resource_group(group).unwrap();
}

/// Go `testWriteRUStatisticsTz`.
fn test_write_ru_statistics_tz<Z: TimeZone>(connection: u64, tz: Z) {
    let (stack, _users) = cop_backed_stack();
    let session = stack.factory.open_session(session_context(connection)).expect("session opens");
    let mut tk = crate::testkit::TestKit::from_session(session);
    tk.must_exec("create resource group test ru_per_sec = 1000");
    set_ru("default", 200.0, 150.0);
    set_ru("test", 100.0, 50.0);
    // A group of PD that the schema does not know has no row.
    rm_client::add_resource_group(tidb_proto::resource_manager::ResourceGroup {
        name: "unknown".to_owned(),
        ..Default::default()
    })
    .unwrap();
    set_ru("unknown", 1000.0, 1000.0);

    let mut writer = RuStatsWriter::new(
        &stack.factory,
        Arc::new(tidb_unistore::embedded_resource_groups::EmbeddedResourceGroupProvider::default()),
    );
    let at = |day, hour, second| -> DateTime<FixedOffset> {
        let time = NaiveDate::from_ymd_opt(2023, 12, day).unwrap().and_hms_opt(hour, 0, second).unwrap();
        tidb_go_zoneinfo::date(&tz, time).fixed_offset()
    };
    let mut query = |sql: &str| {
        tk.must_query(&format!("select resource_group, total_ru from mysql.request_unit_by_group {sql} order by 1"))
    };
    query("").check_empty();

    writer.start_time = at(26, 0, 1);
    writer.do_write_ru_statistics().unwrap();
    query("").check(["default 350", "test 150"]);

    // after 1 day, only 1 group has delta ru.
    set_ru("test", 500.0, 50.0);
    writer.start_time = at(27, 0, 1);
    writer.do_write_ru_statistics().unwrap();
    query("where end_time = '2023-12-27'").check(["test 400"]);

    // test after 1 day with 0 delta ru, no data inserted.
    writer.start_time = at(28, 0, 1);
    writer.do_write_ru_statistics().unwrap();
    query("where end_time = '2023-12-28'").check_empty();

    set_ru("default", 200.0, 200.0);
    writer.start_time = at(29, 0, 0);
    writer.do_write_ru_statistics().unwrap();
    query("where end_time = '2023-12-29'").check(["default 50"]);

    // after less than 1 day, even if ru changes, no new rows inserted.
    // This is to test after restart, no unexpected data are inserted.
    set_ru("default", 1000.0, 200.0);
    set_ru("test", 500.0, 2000.0);
    writer.start_time = at(29, 1, 0);
    writer.do_write_ru_statistics().unwrap();
    query("where end_time = '2023-12-29'").check(["default 50"]);

    // after 61 days, old record should be GCed.
    writer.start_time = at(26, 0, 0) + Duration::days(92);
    assert_eq!(query("where end_time = '2023-12-26'").len(), 2);
    writer.gc_outdated_records(&writer.start_time).unwrap();
    assert_eq!(query("where end_time = '2023-12-26'").len(), 0);
    assert_eq!(query("where end_time = '2023-12-27'").len(), 1);
}

/// Go `TestWriteRUStatistics`, one test for each of its time zones.
#[test]
fn test_write_ru_statistics_shanghai() {
    test_write_ru_statistics_tz(2292, "Asia/Shanghai".parse::<tidb_go_zoneinfo::Location>().unwrap());
}

/// "test with DST timezone."
#[test]
fn test_write_ru_statistics_lord_howe() {
    test_write_ru_statistics_tz(2293, "Australia/Lord_Howe".parse::<tidb_go_zoneinfo::Location>().unwrap());
}

#[test]
fn test_write_ru_statistics_local() {
    test_write_ru_statistics_tz(2294, chrono::Local);
}

#[test]
fn test_write_ru_statistics_utc() {
    test_write_ru_statistics_tz(2295, chrono::Utc);
}
