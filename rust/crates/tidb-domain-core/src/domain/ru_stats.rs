// Copyright 2025 PingCAP, Inc.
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

//! Go `pkg/domain/ru_stats.go`: the daily roll-up of each resource group's
//! request units into `mysql.request_unit_by_group`, and the removal of its
//! rows older than 92 days.

use std::fmt::Write as _;
use std::sync::{Arc, Weak};

use chrono::{DateTime, Duration, FixedOffset, NaiveTime, TimeZone};
use tidb_infoschema_issyncer::catalog_watch::InfoCache;
use tidb_kv::kv_storage::Storage;
use tidb_log::{Field, Value};
use tidb_meta::transaction::{new_reader, Consumption, DailyRuStats, GroupRuStats, KvTransaction, Mutator, RuStats};
use tidb_sqlescape::SqlArg;
use tikv_client::pd_resource_group::controller::ResourceGroupProvider;
use tikv_client::pd_resource_manager::with_ru_stats;

use super::runaway_owner::runaway_sessions;
use super::{Domain, DomainWorker, UsageWorkerStop};

/// Go `maxRetryCount`: a write is tried once and retried this many times.
const MAX_RETRY_COUNT: i64 = 10;
/// Go `ruStatsInterval`.
const RU_STATS_INTERVAL: Duration = Duration::hours(24);
/// Go `ruStatsGCDuration`: only the rows of the last 92 days are kept.
const RU_STATS_GC_DURATION: Duration = Duration::hours(92 * 24);
/// Go `gcBatchSize`.
const GC_BATCH_SIZE: i64 = 1000;
/// Go `time.DateTime`.
const DATE_TIME: &str = "%Y-%m-%d %H:%M:%S";

/// Go `RUStatsWriter`: writes the request-unit history into
/// `mysql.request_unit_by_group`.
pub struct RuStatsWriter {
    /// Go `Interval`.
    pub interval: Duration,
    /// Go `RMClient`.
    pub rm_client: Arc<dyn ResourceGroupProvider>,
    /// Go `InfoCache`.
    pub info_cache: Arc<InfoCache>,
    store: Arc<dyn Storage>,
    sess_pool: Arc<tidb_resourcegroup_runaway::SessionPool>,
    /// Go `StartTime`: the current time, kept here for the tests.
    pub start_time: DateTime<FixedOffset>,
}

impl RuStatsWriter {
    /// Go `NewRUStatsWriter`. `rm_client` is Go `do.GetPDClient()`.
    ///
    /// # Panics
    /// When the domain has no store yet.
    #[must_use]
    pub fn new(domain: &Arc<Domain>, rm_client: Arc<dyn ResourceGroupProvider>) -> Self {
        Self {
            interval: RU_STATS_INTERVAL,
            rm_client,
            info_cache: Arc::clone(&domain.catalog),
            store: Arc::clone(domain.store.get().expect("the domain's store")),
            sess_pool: runaway_sessions(domain.advanced_sys_session_pool()),
            start_time: chrono::Local::now().fixed_offset(),
        }
    }

    /// Go `DoWriteRUStatistics`.
    ///
    /// # Errors
    /// The first failure of a read or a write.
    pub fn do_write_ru_statistics(&self) -> Result<(), String> {
        // check if is already inserted
        let last_end_time = get_last_expected_time(&self.start_time, self.interval);
        if self.is_latest_data_inserted(&last_end_time)? {
            tidb_logutil::bg_logger().info(
                "[ru_stats] ru data is already inserted, skip",
                &[Field::new("end_time", Value::Str(last_end_time.fixed_offset().format(DATE_TIME).to_string()))],
            );
            return Ok(());
        }

        let last_stats = self.load_latest_ru_stats()?;
        let end_time = last_end_time.fixed_offset();
        let fetched = last_stats.as_ref().and_then(|stats| stats.latest.as_ref()).is_some_and(|latest| {
            latest.end_time == end_time && latest.end_time.offset() == end_time.offset()
        });
        let ru_stats = match last_stats {
            Some(stats) if fetched => stats,
            last_stats => {
                let stats = RuStats {
                    latest: Some(DailyRuStats { end_time, stats: Some(self.fetch_resource_group_stats()?) }),
                    previous: last_stats.and_then(|stats| stats.latest),
                };
                self.persist_latest_ru_stats(&stats)?;
                stats
            }
        };
        self.insert_ru_stats(&ru_stats)
    }

    /// Go `fetchResourceGroupStats`: a group the schema does not know is left
    /// out, and the others carry the schema's ID and name.
    fn fetch_resource_group_stats(&self) -> Result<Vec<GroupRuStats>, String> {
        let groups = tidb_kv::driver::tikv_store::block_on_pd(self.rm_client.list_resource_groups(&[with_ru_stats]))?;
        let infos = self.info_cache.get_latest();
        Ok(groups
            .into_iter()
            .filter_map(|group| {
                let info = infos.resource_group(&group.name)?;
                Some(GroupRuStats {
                    id: info.id,
                    name: info.name.original().to_owned(),
                    ru_consumption: group.ru_stats.map(|consumption| Consumption {
                        rru: consumption.r_r_u,
                        wru: consumption.w_r_u,
                        read_bytes: consumption.read_bytes,
                        write_bytes: consumption.write_bytes,
                        total_cpu_time_ms: consumption.total_cpu_time_ms,
                        sql_layer_cpu_time_ms: consumption.sql_layer_cpu_time_ms,
                        kv_read_rpc_count: consumption.kv_read_rpc_count,
                        kv_write_rpc_count: consumption.kv_write_rpc_count,
                        read_cross_az_traffic_bytes: consumption.read_cross_az_traffic_bytes,
                        write_cross_az_traffic_bytes: consumption.write_cross_az_traffic_bytes,
                        tikv_ru_v2: consumption.tikv_r_u_v2,
                        tidb_ru_v2: consumption.tidb_r_u_v2,
                        tiflash_ru_v2: consumption.tiflash_r_u_v2,
                    }),
                })
            })
            .collect())
    }

    /// Go `loadLatestRUStats`.
    fn load_latest_ru_stats(&self) -> Result<Option<RuStats>, String> {
        new_reader(self.store.get_snapshot(u64::MAX)).get_ru_stats().map_err(|error| error.to_string())
    }

    /// Go `persistLatestRUStats`.
    fn persist_latest_ru_stats(&self, stats: &RuStats) -> Result<(), String> {
        let ctx = tidb_kv::with_internal_source_type(
            &tidb_gocontext::Context::background(),
            tidb_kv::INTERNAL_TXN_OTHERS,
        );
        tidb_kv::run_in_new_txn(&ctx, &*self.store, true, |_, txn| {
            Ok(Mutator::new(KvTransaction::new(txn)).set_ru_stats(Some(stats))?)
        })
        .map_err(|error| error.to_string())
    }

    /// Go `runaway.ExecRCRestrictedSQL(r.sessPool, sql, params)`.
    fn exec_restricted_sql(&self, sql: &str, params: &[SqlArg<'_>]) -> Result<Vec<Vec<tidb_datatype::Datum>>, String> {
        tidb_resourcegroup_runaway::record::exec_rc_restricted_sql(&*self.sess_pool, sql, params)
    }

    /// Go `isLatestDataInserted`.
    fn is_latest_data_inserted<Z: TimeZone>(&self, last_end_time: &DateTime<Z>) -> Result<bool, String> {
        let end = last_end_time.fixed_offset().format(DATE_TIME).to_string();
        let start = (last_end_time.clone() - RU_STATS_INTERVAL).fixed_offset().format(DATE_TIME).to_string();
        let rows = self.exec_restricted_sql(
            "SELECT 1 from mysql.request_unit_by_group where start_time = %? and end_time = %? limit 1",
            &[SqlArg::string(start.as_bytes()), SqlArg::string(end.as_bytes())],
        )?;
        Ok(!rows.is_empty())
    }

    /// Go `insertRUStats`.
    fn insert_ru_stats(&self, stats: &RuStats) -> Result<(), String> {
        match generate_sql(stats) {
            Some(sql) => self.exec_restricted_sql(&sql, &[]).map(drop),
            None => Ok(()),
        }
    }

    /// Go `GCOutdatedRecords`: deletes the outdated records from the table.
    ///
    /// # Errors
    /// The first statement's failure; the batches after it are not run.
    pub fn gc_outdated_records<Z: TimeZone>(&self, last_end_time: &DateTime<Z>) -> Result<(), String> {
        // The date is of the earlier instant in `last_end_time`'s zone, whose
        // offset may be another one there.
        let gc_end_date = (last_end_time.clone() - RU_STATS_GC_DURATION).fixed_offset().format(DATE_TIME).to_string();
        let count_sql = format!("SELECT count(*) FROM mysql.request_unit_by_group where end_time <= '{gc_end_date}'");
        let total_count = self.exec_restricted_sql(&count_sql, &[])?[0][0].get_int64();

        let loop_count = (total_count + GC_BATCH_SIZE - 1) / GC_BATCH_SIZE;
        let sql = format!(
            "DELETE FROM mysql.request_unit_by_group where end_time <= '{gc_end_date}' order by end_time limit {GC_BATCH_SIZE}"
        );
        for _ in 0..loop_count {
            self.exec_restricted_sql(&sql, &[])?;
        }
        Ok(())
    }
}

/// Go `Domain.requestUnitsWriterLoop`. Go starts none in a unit test.
pub(super) fn request_units_writer_loop(
    domain: &Arc<Domain>,
    rm_client: Arc<dyn ResourceGroupProvider>,
) -> Option<DomainWorker> {
    if tidb_intest::in_test() {
        return None;
    }
    let mut ru_writer = RuStatsWriter::new(domain, rm_client);
    let domain: Weak<Domain> = Arc::downgrade(domain);
    let stop = Arc::new(UsageWorkerStop::default());
    let exit = Arc::clone(&stop);
    let thread = tidb_worker_stack::sql_worker_thread("requestUnitsWriterLoop")
        .spawn(move || loop {
            let start = chrono::Local::now();
            let last_time = get_last_expected_time(&start, ru_writer.interval);
            let Some(is_owner) = domain.upgrade().map(|domain| domain.ddl.is_owner()) else {
                return;
            };
            if is_owner {
                let mut count = 0;
                let last_error = loop {
                    ru_writer.start_time = chrono::Local::now().fixed_offset();
                    let Err(error) = ru_writer.do_write_ru_statistics() else {
                        break None;
                    };
                    tidb_logutil::bg_logger().error(
                        "failed to insert request_unit_by_group data",
                        &[Field::new("error", Value::Str(error.clone())), Field::new("retry", Value::I64(count))],
                    );
                    count += 1;
                    if count > MAX_RETRY_COUNT || exit.wait(std::time::Duration::from_secs(1)) {
                        break Some(error);
                    }
                };
                // try gc outdated rows
                if let Err(error) = ru_writer.gc_outdated_records(&last_time) {
                    tidb_logutil::bg_logger().warn(
                        "[ru_stats] gc outdated rowd failed, will try next time.",
                        &[Field::new("error", Value::Str(error))],
                    );
                }
                let mut fields = vec![
                    Field::new("end_time", Value::Str(last_time.format(DATE_TIME).to_string())),
                    Field::duration("interval", RU_STATS_INTERVAL.to_std().unwrap_or_default()),
                    Field::duration("cost", (chrono::Local::now() - start).to_std().unwrap_or_default()),
                ];
                fields.extend(last_error.map(|error| Field::new("error", Value::Str(error))));
                tidb_logutil::bg_logger().info("[ru_stats] finish write ru historical data", &fields);
            }

            let next_time = last_time + RU_STATS_INTERVAL;
            if exit.wait((next_time - chrono::Local::now()).to_std().unwrap_or_default()) {
                return;
            }
        })
        .expect("the RU statistics writer spawns");
    Some(DomainWorker::new(stop, thread))
}

/// Go `GetLastExpectedTime`: the last written RU time.
///
/// - A daylight-saving change makes the time between two of them shorter or
///   longer than `interval`.
/// - All the servers must run in one time zone for it to be the same on each.
/// - `interval` must not be longer than 24 hours.
#[must_use]
pub fn get_last_expected_time<Z: TimeZone>(now: &DateTime<Z>, interval: Duration) -> DateTime<chrono::Local> {
    get_last_expected_time_tz(now, interval, &chrono::Local)
}

/// Go `GetLastExpectedTimeTZ`: [`get_last_expected_time`] in the zone `tz`.
/// The day is the one of `now`'s own zone.
#[must_use]
pub fn get_last_expected_time_tz<Z: TimeZone, T: TimeZone>(
    now: &DateTime<Z>,
    interval: Duration,
    tz: &T,
) -> DateTime<T> {
    let start = tidb_go_zoneinfo::date(tz, now.naive_local().date().and_time(NaiveTime::MIN));
    let elapsed = now.clone().signed_duration_since(start.clone());
    let nanos = |duration: Duration| duration.num_nanoseconds().expect("less than a day or two");
    start + Duration::nanoseconds(nanos(elapsed) / nanos(interval) * nanos(interval))
}

/// Go `generateSQL` (`ru_stats.go:259`): one `REPLACE INTO` carrying the
/// delta of each group's consumption since the previous roll-up.
///
/// Returns `None` for Go's `""`, meaning there is nothing to write.
///
/// The details that are easy to get wrong and are reproduced exactly:
/// `start_time` is `end_time - 24h` from the package constant; a group whose
/// consumption is nil is skipped (Go also logs it); the previous value is
/// subtracted only when the *name* matches **and** the id matches too, so a
/// dropped-and-recreated group starts from zero rather than going negative;
/// a delta below `1.0` is dropped; and the value written is `int64(ru)`,
/// truncating toward zero.
///
/// # Panics
/// When `stats` has no latest daily stats, which Go dereferences as nil.
fn generate_sql(stats: &RuStats) -> Option<String> {
    let latest = stats.latest.as_ref().expect("the latest daily RU stats");

    let mut buf = String::from(
        "REPLACE INTO mysql.request_unit_by_group(start_time, end_time, resource_group, total_ru) VALUES ",
    );
    // Go builds `map[string]meta.GroupRUStats` keyed by name, keeping only
    // entries with a non-nil consumption. A duplicated name keeps the last.
    let mut prev_stats: std::collections::HashMap<&str, &GroupRuStats> =
        std::collections::HashMap::new();
    if let Some(previous) = stats.previous.as_ref() {
        for g in previous.stats.iter().flatten() {
            if g.ru_consumption.is_some() {
                prev_stats.insert(g.name.as_str(), g);
            }
        }
    }

    let end = latest.end_time.format(DATE_TIME).to_string();
    let start = (latest.end_time - RU_STATS_INTERVAL)
        .format(DATE_TIME)
        .to_string();
    let mut count = 0usize;
    for g in latest.stats.iter().flatten() {
        let Some(consumption) = &g.ru_consumption else {
            // Go warns with the group's name and id, then skips it
            // (`ru_stats.go:274-276`). A fresh cluster's `default` group has
            // no consumption yet, so this is the line such a round logs.
            tidb_logutil::bg_logger().warn(
                "group ru consumption statistics data is empty",
                &[
                    Field::new("name", Value::Str(g.name.clone())),
                    Field::new("id", Value::I64(g.id)),
                ],
            );
            continue;
        };
        let mut ru = consumption.rru + consumption.wru;
        if let Some(prev) = prev_stats.get(g.name.as_str()) {
            if let Some(prev_consumption) = &prev.ru_consumption {
                if g.id == prev.id {
                    ru -= prev_consumption.rru + prev_consumption.wru;
                }
            }
        }
        // ignore too small delta value
        if ru < 1.0 {
            continue;
        }
        if count > 0 {
            buf.push(',');
        }
        // Go `fmt.Sprintf("(\"%s\", \"%s\", \"%s\", %d)", start, end, g.Name,
        // int64(ru))`. The group name is interpolated unquoted-escaped, as in
        // Go; group names are validated identifiers upstream.
        let truncated = ru as i64;
        let _ = write!(buf, "(\"{start}\", \"{end}\", \"{}\", {truncated})", g.name);
        count += 1;
    }
    if count == 0 {
        return None;
    }
    buf.push(';');
    Some(buf)
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use tidb_go_zoneinfo::Location;

    use super::*;

    fn shanghai() -> Location {
        "Asia/Shanghai".parse().unwrap()
    }

    fn lord_howe() -> Location {
        "Australia/Lord_Howe".parse().unwrap()
    }

    fn at<Z: TimeZone>(tz: Z, y: i32, m: u32, d: u32, h: u32, mi: u32, s: u32) -> DateTime<Z> {
        tz.with_ymd_and_hms(y, m, d, h, mi, s).unwrap()
    }

    /// Go `TestGetLastExpectedTime`.
    #[test]
    fn test_get_last_expected_time() {
        for tz in [shanghai(), lord_howe(), Location::UTC] {
            test_get_last_expected_time_tz(tz);
        }
        test_get_last_expected_time_tz(chrono::Local);
    }

    fn test_get_last_expected_time_tz<Z: TimeZone + Copy>(tz: Z) {
        let now = at(tz, 2023, 12, 28, 10, 46, 23);
        let expect = |h, mi| at(tz, 2023, 12, 28, h, mi, 0);
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::minutes(5), &tz),
            expect(10, 45)
        );
        assert_eq!(
            get_last_expected_time_tz(
                &at(tz, 2023, 12, 28, 10, 45, 0),
                Duration::minutes(5),
                &tz
            ),
            expect(10, 45)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::minutes(10), &tz),
            expect(10, 40)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::minutes(30), &tz),
            expect(10, 30)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::hours(1), &tz),
            expect(10, 0)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::hours(3), &tz),
            expect(9, 0)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::hours(4), &tz),
            expect(8, 0)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::hours(12), &tz),
            expect(0, 0)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, RU_STATS_INTERVAL, &tz),
            expect(0, 0)
        );
        assert_eq!(
            get_last_expected_time_tz(&at(tz, 2023, 12, 28, 0, 0, 0), RU_STATS_INTERVAL, &tz),
            expect(0, 0)
        );
    }

    /// The interval walk is absolute-time arithmetic from local
    /// midnight, so on a DST day the buckets shift with the jump. Lord Howe
    /// moves its clock by 30 minutes on 2023-10-01 at 02:00 local.
    #[test]
    fn dst_shifts_the_intra_day_buckets_but_not_local_midnight() {
        let tz = lord_howe();
        let now = at(tz, 2023, 10, 1, 12, 0, 0);
        // A 24h interval still lands on local midnight.
        assert_eq!(
            get_last_expected_time_tz(&now, RU_STATS_INTERVAL, &tz),
            at(tz, 2023, 10, 1, 0, 0, 0)
        );
        // A 3h interval counts absolute time, so after the 30-minute jump the
        // boundary sits at 12:30 local, not 12:00.
        assert_eq!(
            get_last_expected_time_tz(&at(tz, 2023, 10, 1, 13, 0, 0), Duration::hours(3), &tz),
            at(tz, 2023, 10, 1, 12, 30, 0)
        );
    }

    /// Go's `now.Date()` reads `now`'s own zone, so a `now` in one
    /// zone with a `tz` in another takes the day boundary from the former.
    #[test]
    fn the_calendar_date_comes_from_nows_zone_not_the_target_zone() {
        let tz = shanghai();
        // 2023-12-27 20:00 UTC is already 2023-12-28 04:00 in Shanghai.
        let now = Utc.with_ymd_and_hms(2023, 12, 27, 20, 0, 0).unwrap();
        // Go takes the date from `now`'s zone — 12-27 — and reads midnight of
        // *that* day in Shanghai, 28 hours back, then walks 5-hour buckets
        // forward: 12-28 01:00 local. Had the date come from `tz` (12-28) the
        // walk would have started 24h later and landed on 12-28 00:00.
        // A 24h interval hides the difference, because the two candidate
        // midnights are exactly one interval apart; a 5h interval does not.
        assert_eq!(
            get_last_expected_time_tz(&now, Duration::hours(5), &tz),
            at(tz, 2023, 12, 28, 1, 0, 0)
        );
        assert_eq!(
            get_last_expected_time_tz(&now, RU_STATS_INTERVAL, &tz),
            at(tz, 2023, 12, 28, 0, 0, 0)
        );
    }

    fn fixed(y: i32, mo: u32, d: u32) -> DateTime<FixedOffset> {
        FixedOffset::east_opt(0)
            .unwrap()
            .with_ymd_and_hms(y, mo, d, 0, 0, 0)
            .unwrap()
    }

    fn group(id: i64, name: &str, rru: f64, wru: f64) -> GroupRuStats {
        GroupRuStats {
            id,
            name: name.to_owned(),
            ru_consumption: Some(Consumption { rru, wru, ..Default::default() }),
        }
    }

    /// The previous value is subtracted only when name *and* id
    /// match, so a recreated group restarts from zero instead of going
    /// negative.
    #[test]
    fn a_recreated_group_does_not_subtract_the_old_ids_consumption() {
        let stats = RuStats {
            latest: Some(DailyRuStats {
                end_time: fixed(2024, 5, 2),
                stats: Some(vec![group(7, "g", 100.0, 0.0)]),
            }),
            previous: Some(DailyRuStats {
                end_time: fixed(2024, 5, 1),
                stats: Some(vec![group(3, "g", 90.0, 0.0)]),
            }),
        };
        let sql = generate_sql(&stats).unwrap();
        assert!(sql.contains("\"g\", 100"), "{sql}");
    }

    /// A nil consumption on the latest side skips the group; a nil
    /// consumption on the previous side means no subtraction.
    #[test]
    fn nil_consumption_skips_the_group_and_suppresses_the_delta() {
        let stats = RuStats {
            latest: Some(DailyRuStats {
                end_time: fixed(2024, 5, 2),
                stats: Some(vec![
                    GroupRuStats {
                        id: 1,
                        name: "empty".to_owned(),
                        ru_consumption: None,
                    },
                    group(2, "kept", 10.0, 5.0),
                ]),
            }),
            previous: Some(DailyRuStats {
                end_time: fixed(2024, 5, 1),
                stats: Some(vec![GroupRuStats {
                    id: 2,
                    name: "kept".to_owned(),
                    ru_consumption: None,
                }]),
            }),
        };
        let sql = generate_sql(&stats).unwrap();
        assert!(!sql.contains("empty"), "{sql}");
        assert!(sql.contains("\"kept\", 15"), "{sql}");
    }

    /// Deltas under 1.0 — including negative ones — are dropped, and
    /// the surviving value truncates toward zero.
    #[test]
    fn sub_one_deltas_are_dropped_and_the_rest_truncate() {
        let stats = RuStats {
            latest: Some(DailyRuStats {
                end_time: fixed(2024, 5, 2),
                stats: Some(vec![
                    group(1, "tiny", 0.75, 0.0),
                    group(2, "shrunk", 5.0, 0.0),
                    group(3, "frac", 9.99, 0.0),
                ]),
            }),
            previous: Some(DailyRuStats {
                end_time: fixed(2024, 5, 1),
                stats: Some(vec![group(2, "shrunk", 50.0, 0.0)]),
            }),
        };
        let sql = generate_sql(&stats).unwrap();
        assert!(!sql.contains("tiny"), "{sql}");
        assert!(!sql.contains("shrunk"), "{sql}");
        assert!(sql.contains("\"frac\", 9"), "{sql}");
    }

    /// Nothing above the threshold means no statement at all, which
    /// is Go's `""`.
    #[test]
    fn nothing_to_write_yields_no_statement() {
        let stats = RuStats {
            latest: Some(DailyRuStats {
                end_time: fixed(2024, 5, 2),
                stats: Some(vec![group(1, "tiny", 0.5, 0.0)]),
            }),
            previous: None,
        };
        assert_eq!(generate_sql(&stats), None);
    }
}
