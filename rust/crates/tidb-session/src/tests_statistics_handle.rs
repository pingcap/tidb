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

//! Go `pkg/statistics/handle/handletest/handle_test.go`: what
//! `Cache.Update` reads of `mysql.stats_meta`, on a cache of its own beside
//! the domain's.

use std::sync::Arc;
use std::time::Duration;

use tidb_domain_core::sys_session::OwnedStatsPool;
use tidb_gocontext::Context;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_model::table_info::TableInfo;
use tidb_sqlexec::SqlExecError;
use tidb_stats::Table;
use tidb_stats_handle_cache::Cache;

use crate::testkit::TestKit;

/// Go `handle.NewHandle(ctx, time.Millisecond, do.AdvancedSysSessionPool(), …)`.
pub(crate) struct Handle {
    pub(crate) cache: Arc<Cache>,
    pub(crate) pool: OwnedStatsPool,
    pub(crate) lease: Duration,
}

impl Handle {
    fn new(tk: &mut TestKit) -> Self {
        let domain = tk.session().domain_handle().expect("the session's domain");
        Self {
            cache: Arc::new(Cache::new().unwrap()),
            pool: OwnedStatsPool(domain.advanced_sys_session_pool()),
            lease: Duration::from_millis(1),
        }
    }

    /// Go `dom.StatsHandle()`.
    pub(crate) fn of_domain(tk: &mut TestKit) -> Self {
        let domain = tk.session().domain_handle().expect("the session's domain");
        Self {
            cache: Arc::clone(domain.stats_handle().cache()),
            pool: OwnedStatsPool(domain.advanced_sys_session_pool()),
            lease: domain.stats_handle().lease(),
        }
    }

    pub(crate) fn update(&self, is: &SessionExtendedInfoSchema) -> Result<(), SqlExecError> {
        self.update_of(is, &[])
    }

    fn update_of(&self, is: &SessionExtendedInfoSchema, ids: &[i64]) -> Result<(), SqlExecError> {
        self.cache.update(&Context::background(), &self.pool, self.lease, is, ids.to_vec())
    }

    /// Go `h.GetPhysicalTableStats(id, tableInfo)` of a table that is not
    /// pseudo.
    pub(crate) fn loaded(&self, id: i64) -> Option<Arc<Table>> {
        self.cache.with_loaded_table(id, Arc::clone)
    }
}

/// Go `is.TableByName(ctx, "test", name)`'s `Meta()`.
pub(crate) fn table_info(is: &SessionExtendedInfoSchema, name: &str) -> TableInfo {
    match is.table_in("test", name) {
        Some(tidb_infoschema::TableEntry::Kv(table)) => {
            let info = table.meta();
            let info = info.read().clone();
            info
        },
        _ => panic!("test.{name} exists"),
    }
}

fn set_version(tk: &mut TestKit, id: i64, version: u64) {
    tk.must_exec(&format!("update mysql.stats_meta set version = {version} where table_id = {id}"));
}

/// Go `oracle.ComposeTS(1, 0)`.
const UNIT: u64 = 1 << 18;

/// Go `TestVersion`.
#[test]
fn test_version() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t1 (c1 int, c2 int)");
    tk.must_exec("analyze table t1 all columns");
    let is = tk.info_schema();
    let t1 = table_info(&is, "t1").id;
    let h = Handle::new(&mut tk);
    set_version(&mut tk, t1, 2 * UNIT);

    h.update(&is).unwrap();
    assert_eq!(h.cache.max_table_stats_version(), 2 * UNIT);
    assert!(h.loaded(t1).is_some());

    tk.must_exec("create table t2 (c1 int, c2 int)");
    tk.must_exec("analyze table t2 all columns");
    let is = tk.info_schema();
    let t2 = table_info(&is, "t2").id;
    // A smaller version write, and we can still read it.
    set_version(&mut tk, t2, UNIT);
    h.update(&is).unwrap();
    assert_eq!(h.cache.max_table_stats_version(), 2 * UNIT);
    assert!(h.loaded(t2).is_some());

    tk.must_exec("insert t1 values(1,2)");
    tk.must_exec("analyze table t1");
    let offset = 3 * UNIT;
    set_version(&mut tk, t1, offset + 4);
    h.update(&is).unwrap();
    assert_eq!(h.cache.max_table_stats_version(), offset + 4);
    assert_eq!(h.loaded(t1).unwrap().hist_coll.realtime_count, 1);

    tk.must_exec("insert t2 values(1,2)");
    tk.must_exec("analyze table t2");
    // A smaller version write, and we can still read it.
    set_version(&mut tk, t2, offset + 3);
    h.update(&is).unwrap();
    assert_eq!(h.cache.max_table_stats_version(), offset + 4);
    assert_eq!(h.loaded(t2).unwrap().hist_coll.realtime_count, 1);

    tk.must_exec("insert t2 values(1,2)");
    tk.must_exec("analyze table t2");
    // A smaller version write, and we cannot read it. Because at this time, lastThree Version is 4.
    set_version(&mut tk, t2, 1);
    h.update(&is).unwrap();
    assert_eq!(h.cache.max_table_stats_version(), offset + 4);
    assert_eq!(h.loaded(t2).unwrap().hist_coll.realtime_count, 1);

    // We add an index and analyze it, but DDL doesn't load.
    tk.must_exec("alter table t2 add column c3 int");
    tk.must_exec("analyze table t2 all columns");
    // load it with old schema.
    h.update(&is).unwrap();
    assert!(h.loaded(t2).unwrap().hist_coll.get_column(3).is_none());
    // Next time DDL updated.
    let is = tk.info_schema();
    h.update(&is).unwrap();
    assert!(h.loaded(t2).unwrap().hist_coll.get_column(3).is_none());
    let table_stats = h
        .cache
        .table_stats_from_storage(&h.pool, h.lease, &table_info(&is, "t2"), t2, true, 0)
        .unwrap()
        .unwrap();
    assert!(table_stats.hist_coll.get_column(3).is_some());
}

/// The branches of Go's `Update` its own tests leave out: a table the schema
/// does not know, one that did not move, one whose histograms did not, and
/// an update of named tables only.
#[test]
fn update_reads_only_what_moved() {
    let mut tk = TestKit::new();
    for name in ["moved", "still"] {
        tk.must_exec(&format!("create table {name} (a int, key ia(a))"));
        tk.must_exec(&format!("insert into {name} values (1),(2),(3)"));
        tk.must_exec(&format!("analyze table {name}"));
    }
    let is = tk.info_schema();
    let [moved, still] = ["moved", "still"].map(|name| table_info(&is, name).id);
    let h = Handle::new(&mut tk);
    h.update(&is).unwrap();
    let version = h.cache.max_table_stats_version();
    let (moved_before, still_before) = (h.loaded(moved).unwrap(), h.loaded(still).unwrap());
    assert!(moved_before.last_stats_hist_version > 0);

    // The rows changed and the histograms did not: only the counts move. An
    // update of named tables leaves the version for the next full one.
    tk.must_exec(&format!(
        "update mysql.stats_meta set version = {}, count = 30, modify_count = 27 where table_id = {moved}",
        version + 5
    ));
    h.update_of(&is, &[still, moved, moved]).unwrap();
    assert_eq!(h.cache.max_table_stats_version(), version);
    let moved_after = h.loaded(moved).unwrap();
    assert_eq!((moved_after.version, moved_after.last_stats_hist_version), (version + 5, moved_before.last_stats_hist_version));
    assert_eq!((moved_after.hist_coll.realtime_count, moved_after.hist_coll.modify_count), (30, 27));
    assert!(Arc::ptr_eq(&h.loaded(still).unwrap(), &still_before));

    // The full update finds the table where the named one left it.
    h.update(&is).unwrap();
    assert!(Arc::ptr_eq(&h.loaded(moved).unwrap(), &moved_after));

    // A table that is gone from the schema leaves the cache.
    tk.must_exec("drop table still");
    let is = tk.info_schema();
    set_version(&mut tk, still, version + 6);
    h.update(&is).unwrap();
    assert!(h.loaded(still).is_none());
    assert!(h.loaded(moved).is_some());
}

/// Go `Update`: a table whose statistics cannot be read is logged and
/// skipped, and an ended context ends the update.
#[test]
fn update_skips_a_table_it_cannot_read_and_stops_with_its_context() {
    let mut tk = TestKit::new();
    for name in ["broken", "sound"] {
        tk.must_exec(&format!("create table {name} (a int)"));
        tk.must_exec(&format!("insert into {name} values (1),(2),(3)"));
        tk.must_exec(&format!("analyze table {name} all columns"));
    }
    let is = tk.info_schema();
    let [broken, sound] = ["broken", "sound"].map(|name| table_info(&is, name).id);
    let h = Handle::new(&mut tk);

    let (ctx, cancel) = Context::with_cancel(&Context::background());
    cancel.cancel();
    let error = h.cache.update(&ctx, &h.pool, h.lease, &is, Vec::new()).unwrap_err();
    assert_eq!(error.to_string(), "context canceled");
    assert!(h.cache.loaded_tables().is_empty());

    // The cache holds every payload of the table, so an update reads them all.
    let full = h
        .cache
        .table_stats_from_storage(&h.pool, h.lease, &table_info(&is, "broken"), broken, true, 0)
        .unwrap()
        .unwrap();
    h.cache.put_tables(vec![Arc::new(full)]);
    let before = h.loaded(broken).unwrap();
    // A bound that is no value of the column.
    tk.must_exec(&format!("delete from mysql.stats_buckets where table_id = {broken}"));
    tk.must_exec(&format!(
        "insert into mysql.stats_buckets (table_id, is_index, hist_id, bucket_id, count, repeats, upper_bound, lower_bound) \
         values ({broken}, 0, 1, 0, 1, 1, 'x', 'x')"
    ));
    // Only a column whose histogram moved is read again.
    tk.must_exec(&format!("update mysql.stats_histograms set version = version + 1 where table_id = {broken}"));
    tk.must_exec(&format!(
        "update mysql.stats_meta set version = version + 1, last_stats_histograms_version = version where table_id = {broken}"
    ));
    h.update(&is).unwrap();
    assert!(Arc::ptr_eq(&h.loaded(broken).unwrap(), &before));
    assert!(h.loaded(sound).is_some());
}
