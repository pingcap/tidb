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

//! Go master `pkg/ddl/storage_class_interval_recalc_test.go` (74567244061):
//! interval selectors on admission, the recalculation period variable, and
//! the DDL owner's recalculation loop.

use super::*;
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDateTime, Utc};
use tidb_model::TableInfo;

const DDL: &str = "github.com/pingcap/tidb/pkg/ddl/";
const MOCK_GET_ALL_SERVER_INFO: &str =
    "github.com/pingcap/tidb/pkg/domain/serverinfo/mockGetAllServerInfo";
const NOT_UPGRADED_NODES: &str = r#"return(`{"new":{"storage_class_interval":true},"old":{}}`)"#;
const NOT_UPGRADED: &str = "some TiDB nodes do not support storage class interval selectors";

const STORAGE_CLASS_INTERVAL_TABLE: &str = r#"CREATE TABLE t (id INT, dt DATE)
ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'
PARTITION BY RANGE COLUMNS (dt) (
	PARTITION p202310 VALUES LESS THAN ('2023-10-01'),
	PARTITION p202311 VALUES LESS THAN ('2023-11-01'),
	PARTITION p202312 VALUES LESS THAN ('2023-12-01'),
	PARTITION pmax VALUES LESS THAN (MAXVALUE))"#;

/// Go `config.RestoreFunc()` with `EnableStorageClass = true`.
struct StorageClassConfig(Box<dyn Fn()>);

impl Drop for StorageClassConfig {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn enable_storage_class() -> StorageClassConfig {
    let restore = StorageClassConfig(Box::new(tidb_config::config_tree::config::restore_func()));
    set_enable_storage_class(true);
    restore
}

fn set_enable_storage_class(enabled: bool) {
    tidb_config::config_tree::config::update_global(|conf| conf.enable_storage_class = enabled);
}

fn new_tk(stack: &UnistoreClusterStack, id: u64) -> crate::testkit::TestKit {
    let mut tk = testkit(stack, id);
    tk.must_exec("create database if not exists test");
    tk.must_exec("use test");
    tk
}

/// Go `storageClassPartitionTiers`.
fn tiers(tk: &mut crate::testkit::TestKit, schema: &str, table: &str) -> BTreeMap<String, String> {
    tk.must_query(&format!(
        "select partition_name, tidb_storage_class from information_schema.partitions where table_schema = '{schema}' and table_name = '{table}'"
    ))
    .rows()
    .iter()
    .map(|row| (row[0].clone(), row[1].clone()))
    .collect()
}

fn tier(tk: &mut crate::testkit::TestKit, table: &str, partition: &str) -> String {
    tiers(tk, "test", table)
        .remove(partition)
        .unwrap_or_default()
}

fn map(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
    pairs
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect()
}

fn utc(text: &str) -> DateTime<Utc> {
    NaiveDateTime::parse_from_str(text, "%Y-%m-%d %H:%M:%S")
        .unwrap()
        .and_utc()
}

/// Go `require.Eventually(t, f, 10*time.Second, tick)`.
fn eventually(mut f: impl FnMut() -> bool, what: &str) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Go `mockStorageClassIntervalNow`.
fn mock_now() -> (Arc<Mutex<Option<DateTime<Utc>>>>, tidb_failpoint::Guard) {
    let now: Arc<Mutex<Option<DateTime<Utc>>>> = Arc::default();
    let guard =
        tidb_failpoint::enable_call_for_test(&format!("{DDL}mockStorageClassIntervalNow"), {
            let now = Arc::clone(&now);
            move |current| {
                if let Some(mocked) = *now.lock().unwrap() {
                    *current.downcast_mut::<DateTime<Utc>>().unwrap() = mocked;
                }
            }
        });
    (now, guard)
}

fn set_now(now: &Mutex<Option<DateTime<Utc>>>, text: &str) {
    *now.lock().unwrap() = Some(utc(text));
}

/// Go `storageClassIntervalRecalcHooks`: checks run every 10ms, and the
/// period defaults to 1ms so each check runs a round.
struct Hooks {
    now: Arc<Mutex<Option<DateTime<Utc>>>>,
    ticks: Arc<AtomicI64>,
    period: Arc<AtomicI64>,
    submitted: Arc<AtomicI64>,
    rounds: crossbeam_channel::Receiver<()>,
    /// Runs once, before the next job is submitted.
    before_submit: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>,
    _guards: Vec<tidb_failpoint::Guard>,
}

/// Go `enableStorageClassIntervalRecalcHooks`.
fn enable_hooks() -> Hooks {
    let (now, now_guard) = mock_now();
    set_now(&now, "2026-10-31 18:00:00");
    let ticks = Arc::new(AtomicI64::new(0));
    let period = Arc::new(AtomicI64::new(1_000_000));
    let submitted = Arc::new(AtomicI64::new(0));
    let (rounds_tx, rounds) = crossbeam_channel::unbounded();
    let before_submit: Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>> = Arc::default();
    let guards = vec![
        now_guard,
        tidb_failpoint::enable_call_for_test(
            &format!("{DDL}mockStorageClassIntervalRecalcCheckInterval"),
            {
                let ticks = Arc::clone(&ticks);
                move |interval| {
                    ticks.fetch_add(1, Ordering::SeqCst);
                    *interval.downcast_mut::<Duration>().unwrap() = Duration::from_millis(10);
                }
            },
        ),
        tidb_failpoint::enable_call_for_test(
            &format!("{DDL}mockStorageClassIntervalRecalcPeriod"),
            {
                let period = Arc::clone(&period);
                move |current| {
                    let overridden = period.load(Ordering::SeqCst);
                    if overridden >= 0 {
                        *current.downcast_mut::<Duration>().unwrap() =
                            Duration::from_nanos(overridden as u64);
                    }
                }
            },
        ),
        tidb_failpoint::enable_call_for_test(
            &format!("{DDL}afterStorageClassIntervalRecalcRound"),
            move |_| {
                let _ = rounds_tx.send(());
            },
        ),
        tidb_failpoint::enable_call_for_test(
            &format!("{DDL}beforeStorageClassIntervalRecalcSubmit"),
            {
                let submitted = Arc::clone(&submitted);
                let before_submit = Arc::clone(&before_submit);
                move |_| {
                    submitted.fetch_add(1, Ordering::SeqCst);
                    let hook = before_submit.lock().unwrap().take();
                    if let Some(hook) = hook {
                        hook();
                    }
                }
            },
        ),
    ];
    Hooks {
        now,
        ticks,
        period,
        submitted,
        rounds,
        before_submit,
        _guards: guards,
    }
}

impl Hooks {
    fn set_now(&self, text: &str) {
        set_now(&self.now, text);
    }

    /// Go `waitFreshRounds`: waits for `n` rounds that start after the call.
    fn wait_fresh_rounds(&self, n: usize) {
        while self.rounds.try_recv().is_ok() {}
        // A round may be in progress; it does not count.
        for _ in 0..=n {
            self.rounds
                .recv_timeout(Duration::from_secs(10))
                .expect("storage class interval recalculation round did not run");
        }
    }

    /// Go `waitTicks`.
    fn wait_ticks(&self, n: i64) {
        let before = self.ticks.load(Ordering::SeqCst);
        eventually(
            || self.ticks.load(Ordering::SeqCst) >= before + n,
            "the recalculation loop ticks",
        );
    }

    /// Go `waitTicksWithoutRounds`.
    fn wait_ticks_without_rounds(&self) {
        self.wait_ticks(1);
        while self.rounds.try_recv().is_ok() {}
        let submitted_before = self.submitted.load(Ordering::SeqCst);
        self.wait_ticks(5);
        assert!(self.rounds.is_empty(), "a round ran");
        assert_eq!(submitted_before, self.submitted.load(Ordering::SeqCst));
    }

    fn set_before_submit(&self, hook: impl FnOnce() + Send + 'static) {
        *self.before_submit.lock().unwrap() = Some(Box::new(hook));
    }
}

/// Go `waitStorageClassJobsDone`.
fn wait_jobs_done(tk: &mut crate::testkit::TestKit) {
    eventually(
        || {
            tk.must_query("SELECT COUNT(*) FROM mysql.tidb_ddl_job")
                .rows()[0][0]
                == "0"
        },
        "the DDL job queue drains",
    );
}

fn assert_err_contains(error: Option<tidb_terror::MysqlError>, expected: &str, what: &str) {
    let error =
        error.unwrap_or_else(|| panic!("{what}: expected an error containing {expected:?}"));
    assert!(
        error.error_string().contains(expected),
        "{what}: {}",
        error.error_string()
    );
}

/// Go `TestStorageClassIntervalSelector`.
#[test]
fn test_storage_class_interval_selector() {
    let _config = enable_storage_class();
    let (now, _now_guard) = mock_now();
    set_now(&now, "2026-10-31 18:00:00");
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3100);
    // The DDL owner's recalculation would otherwise move partitions under the test.
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = 0");

    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);
    assert_eq!(
        tiers(&mut tk, "test", "t"),
        map(&[
            ("p202310", "IA"),
            ("p202311", "STANDARD"),
            ("p202312", "STANDARD"),
            ("pmax", "STANDARD")
        ])
    );

    // ADD PARTITION evaluates new partitions at the current time.
    set_now(&now, "2026-12-01 00:00:00");
    tk.must_exec("ALTER TABLE t REORGANIZE PARTITION pmax INTO (PARTITION p202401 VALUES LESS THAN ('2024-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))");
    let current = tiers(&mut tk, "test", "t");
    assert_eq!(current["p202401"], "STANDARD");
    assert_eq!(
        current["p202311"], "STANDARD",
        "existing partitions keep their tier until recalculated"
    );

    // ALTER evaluates the whole table at the current time.
    tk.must_exec(r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'"#);
    assert_eq!(
        tiers(&mut tk, "test", "t"),
        map(&[
            ("p202310", "IA"),
            ("p202311", "IA"),
            ("p202312", "IA"),
            ("p202401", "STANDARD"),
            ("pmax", "STANDARD")
        ])
    );

    tk.must_exec(
        "CREATE TABLE days (dt DATE) PARTITION BY RANGE (TO_DAYS(dt)) (
	PARTITION p0 VALUES LESS THAN (TO_DAYS('2023-11-01')), PARTITION p1 VALUES LESS THAN (TO_DAYS('2023-12-02')))",
    );
    tk.must_exec(r#"ALTER TABLE days ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'"#);
    assert_eq!(
        tiers(&mut tk, "test", "days"),
        map(&[("p0", "IA"), ("p1", "STANDARD")])
    );

    // UNIX_TIMESTAMP boundaries are fixed in the session time zone at CREATE
    // time and compared with the less_than time as absolute seconds.
    tk.must_exec("SET time_zone = '+00:00'");
    tk.must_exec(
        "CREATE TABLE seconds (ts TIMESTAMP) PARTITION BY RANGE (UNIX_TIMESTAMP(ts)) (
	PARTITION p0 VALUES LESS THAN (UNIX_TIMESTAMP('2023-12-01 00:00:00')), PARTITION p1 VALUES LESS THAN (UNIX_TIMESTAMP('2023-12-01 00:00:01')))",
    );
    tk.must_exec(r#"ALTER TABLE seconds ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 36 MONTH"}}'"#);
    assert_eq!(
        tiers(&mut tk, "test", "seconds"),
        map(&[("p0", "IA"), ("p1", "STANDARD")])
    );

    tk.must_exec(
        "CREATE TABLE ints (id INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10))",
    );
    tk.must_exec("CREATE TABLE strs (s VARCHAR(10)) PARTITION BY RANGE COLUMNS (s) (PARTITION p0 VALUES LESS THAN ('2023-01-01'))");
    tk.must_exec("CREATE TABLE plain (dt DATE)");
    let tiers_before = tiers(&mut tk, "test", "t");
    for (table, storage_class, message) in [
        (
            "t",
            r#"{"tier": "STANDARD", "less_than": "INTERVAL 3 YEAR"}"#,
            "only supports tier 'IA'",
        ),
        (
            "t",
            r#"{"tier": "IA", "less_than": "INTERVAL 3 YEAR", "transitions": [{"tier": "IA", "after_days": 1}]}"#,
            "transition",
        ),
        (
            "t",
            r#"{"tier": "IA", "less_than": "INTERVAL 3 HOUR"}"#,
            "invalid 'less_than' interval",
        ),
        (
            "t",
            r#"{"tier": "IA", "less_than": "INTERVAL 0 DAY"}"#,
            "invalid 'less_than' interval",
        ),
        (
            "t",
            r#"{"tier": "IA", "less_than": "INTERVAL 1 DAY + INTERVAL 1 DAY"}"#,
            "invalid 'less_than' interval",
        ),
        (
            "t",
            r#"{"tier": "IA", "less_than": "INTERVAL @n DAY"}"#,
            "invalid 'less_than' interval",
        ),
        (
            "ints",
            r#"{"tier": "IA", "less_than": "INTERVAL 3 YEAR"}"#,
            "only supports RANGE COLUMNS",
        ),
        (
            "strs",
            r#"{"tier": "IA", "less_than": "INTERVAL 3 YEAR"}"#,
            "only supports RANGE COLUMNS",
        ),
    ] {
        assert_err_contains(
            tk.exec_to_err(&format!(
                r#"ALTER TABLE {table} ENGINE_ATTRIBUTE = '{{"storage_class": {storage_class}}}'"#
            )),
            message,
            storage_class,
        );
    }
    assert_eq!(tiers_before, tiers(&mut tk, "test", "t"));
    // A nonpartitioned table ignores partition selectors, so SHOW CREATE TABLE
    // after REMOVE PARTITIONING can be replayed.
    tk.must_exec(r#"ALTER TABLE plain ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'"#);
    tk.must_exec(r#"CREATE TABLE nonpartitioned (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'"#);
    tk.must_exec(r#"ALTER TABLE days ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "739215"}}'"#);

    // ALTER TABLE ... PARTITION BY checks the rules against the new key: an
    // interval cannot move to a string key, and a rule a nonpartitioned table
    // ignored cannot take effect unchecked.
    tk.must_exec(
        r#"CREATE TABLE t_ds (dt DATE, ds VARCHAR(20)) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'
PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))"#,
    );
    assert_err_contains(
        tk.exec_to_err("ALTER TABLE t_ds PARTITION BY RANGE COLUMNS (ds) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))"),
        "interval only supports",
        "t_ds",
    );
    tk.must_exec(r#"CREATE TABLE plain_std (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "STANDARD", "less_than": "INTERVAL 1 YEAR"}}'"#);
    assert_err_contains(
        tk.exec_to_err("ALTER TABLE plain_std PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))"),
        "only supports tier 'IA'",
        "plain_std",
    );

    // The rules can change after the SQL node checked them for the new key,
    // so the owner checks them again: an ALTER that sets an interval rule
    // runs first while PARTITION BY onto a string key waits behind it.
    tk.must_exec("CREATE TABLE t_race (dt DATE, ds VARCHAR(20)) PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))");
    let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(0);
    let alter_blocked = Arc::new(AtomicBool::new(false));
    let block_guard = tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeRunOneJobStep"), {
        let alter_blocked = Arc::clone(&alter_blocked);
        let release_rx = release_rx.clone();
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ == tidb_model::ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE
                && job.table_name.to_string() == "t_race"
                && alter_blocked
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                let _ = release_rx.recv();
            }
        }
    });
    let mut tk_alter = new_tk(&stack, 3101);
    let mut tk_repartition = new_tk(&stack, 3102);
    let alter = std::thread::spawn(move || {
        tk_alter
            .exec_to_err(r#"ALTER TABLE t_race ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'"#)
            .map(|error| error.error_string())
    });
    eventually(
        || alter_blocked.load(Ordering::SeqCst),
        "the ALTER job is blocked",
    );
    let repartition = std::thread::spawn(move || {
        tk_repartition.exec_to_err("ALTER TABLE t_race PARTITION BY RANGE COLUMNS (ds) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))")
    });
    eventually(
        || {
            tk.must_query("SELECT COUNT(*) FROM mysql.tidb_ddl_job")
                .rows()[0][0]
                == "2"
        },
        "both jobs are queued",
    );
    drop(release_tx);
    assert_eq!(alter.join().unwrap(), None);
    assert_err_contains(
        repartition.join().unwrap(),
        "interval only supports",
        "t_race",
    );
    drop(block_guard);
    // An out-of-range interval is rejected even when no partition reaches it.
    assert_err_contains(
        tk.exec_to_err(r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": [{"tier": "STANDARD", "names_in": ["p202310", "p202311", "p202312", "p202401", "pmax"]}, {"tier": "IA", "less_than": "INTERVAL 400 YEAR"}]}'"#),
        "out of range",
        "INTERVAL 400 YEAR",
    );

    // CREATE TABLE ... LIKE copies the interval rule.
    tk.must_exec("CREATE TABLE t_like LIKE t");
    assert_eq!(
        tiers_before["p202310"],
        tiers(&mut tk, "test", "t_like")["p202310"]
    );

    // While a TiDB node does not support interval selectors, new interval
    // rules are rejected and literal rules are not.
    {
        let _old_node =
            tidb_failpoint::enable_for_test(MOCK_GET_ALL_SERVER_INFO, NOT_UPGRADED_NODES);
        assert_err_contains(
            tk.exec_to_err(r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 2 YEAR"}}'"#),
            NOT_UPGRADED,
            "ALTER",
        );
        assert_err_contains(
            tk.exec_to_err(
                r#"CREATE TABLE mixed (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'
PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2023-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))"#,
            ),
            NOT_UPGRADED,
            "CREATE",
        );
        tk.must_exec(r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "2023-10-01"}}'"#);
    }
    // PARTITION BY onto a key that activates a stored interval rule is gated too.
    tk.must_exec(r#"CREATE TABLE plain_interval (dt DATE) ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 3 YEAR"}}'"#);
    {
        let _old_node =
            tidb_failpoint::enable_for_test(MOCK_GET_ALL_SERVER_INFO, NOT_UPGRADED_NODES);
        assert_err_contains(
            tk.exec_to_err("ALTER TABLE plain_interval PARTITION BY RANGE COLUMNS (dt) (PARTITION p0 VALUES LESS THAN ('2020-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))"),
            NOT_UPGRADED,
            "PARTITION BY",
        );
    }
    tk.must_exec(r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 2 YEAR"}}'"#);

    // A job an older SQL node submits skips admission; the owner repeats the
    // check. Here the node set changes after admission passed.
    let old_node: Arc<Mutex<Option<tidb_failpoint::Guard>>> = Arc::default();
    let owner_guard = tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeRunOneJobStep"), {
        let old_node = Arc::clone(&old_node);
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().unwrap();
            if job.type_ == tidb_model::ActionType::ACTION_MODIFY_ENGINE_ATTRIBUTE {
                let mut old_node = old_node.lock().unwrap();
                if old_node.is_none() {
                    *old_node = Some(tidb_failpoint::enable_for_test(
                        MOCK_GET_ALL_SERVER_INFO,
                        NOT_UPGRADED_NODES,
                    ));
                }
            }
        }
    });
    assert_err_contains(
        tk.exec_to_err(r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 1 YEAR"}}'"#),
        NOT_UPGRADED,
        "owner recheck",
    );
    drop(owner_guard);
    assert!(old_node.lock().unwrap().take().is_some());
    let create = tk.must_query("SHOW CREATE TABLE t").rows()[0][1].clone();
    assert!(create.contains("INTERVAL 2 YEAR"), "{create}");
}

/// Go `TestStorageClassIntervalRecalcPeriodVariable`.
#[test]
fn test_storage_class_interval_recalc_period_variable() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3110);
    let period = |tk: &mut crate::testkit::TestKit| {
        tk.must_query("SELECT @@global.tidb_storage_class_interval_recalc_period")
            .rows()[0][0]
            .clone()
    };
    let stored = || {
        Duration::from_nanos(
            tidb_vardef::STORAGE_CLASS_INTERVAL_RECALC_PERIOD.load(Ordering::SeqCst) as u64,
        )
    };
    assert_eq!(period(&mut tk), "24h0m0s");
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = '0s'");
    assert_eq!(period(&mut tk), "0s");
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = '1m'");
    tk.must_query("SHOW WARNINGS")
        .check_contain("Truncated incorrect tidb_storage_class_interval_recalc_period");
    assert_eq!(period(&mut tk), "10m0s");
    assert_eq!(stored(), Duration::from_secs(600));
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = '400h'");
    assert_eq!(period(&mut tk), "400h0m0s");
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = '9000h'");
    assert_eq!(period(&mut tk), "8760h0m0s");
    tk.must_get_err_code(
        "SET SESSION tidb_storage_class_interval_recalc_period = '1h'",
        1229,
    );
    tk.must_get_err_code(
        "SET GLOBAL tidb_storage_class_interval_recalc_period = 'abc'",
        1232,
    );
    tk.must_get_err_code(
        "SET GLOBAL tidb_storage_class_interval_recalc_period = '-1h'",
        1231,
    );
    assert_eq!(period(&mut tk), "8760h0m0s");
    assert_eq!(stored(), Duration::from_secs(8760 * 3600));
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = DEFAULT");
    assert_eq!(stored(), Duration::from_secs(24 * 3600));
}

/// Go `TestStorageClassIntervalRecalc`, without the owner resignation step.
#[test]
fn test_storage_class_interval_recalc() {
    let _config = enable_storage_class();
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3120);
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);
    let schema_version = |tk: &mut crate::testkit::TestKit| -> i64 {
        tk.must_query("admin show ddl").rows()[0][0]
            .parse()
            .unwrap()
    };

    // Nothing crossed the less_than time, so nothing is submitted.
    h.wait_fresh_rounds(2);
    assert_eq!(h.submitted.load(Ordering::SeqCst), 0);
    assert_eq!(tier(&mut tk, "t", "p202311"), "STANDARD");

    // p202311 crosses the less_than time at 2026-11-01 UTC.
    h.set_now("2026-11-01 00:00:00");
    eventually(
        || tier(&mut tk, "t", "p202311") == "IA",
        "p202311 moves to IA",
    );
    wait_jobs_done(&mut tk);
    assert_eq!(
        tiers(&mut tk, "test", "t"),
        map(&[
            ("p202310", "IA"),
            ("p202311", "IA"),
            ("p202312", "STANDARD"),
            ("pmax", "STANDARD")
        ])
    );
    // The job has its own type and no query, so an older owner cancels it and
    // BR incremental restore does not replay it.
    tk.must_query("SELECT job_type, query FROM information_schema.ddl_jobs WHERE table_name = 't' ORDER BY job_id DESC LIMIT 1")
        .check(["recalculate storage class interval "]);

    // The clock moves backwards: partitions would leave IA, so nothing is submitted.
    h.submitted.store(0, Ordering::SeqCst);
    h.set_now("2026-01-01 00:00:00");
    h.wait_fresh_rounds(3);
    assert_eq!(h.submitted.load(Ordering::SeqCst), 0);
    assert_eq!(tier(&mut tk, "t", "p202311"), "IA");

    // While DDL execution is blocked, later rounds skip the table that already
    // has a pending job, so only one job is queued for it.
    type JobHook = Box<dyn FnMut(&mut tidb_model::Job) + Send>;
    let before_job_step: Arc<Mutex<Option<JobHook>>> = Arc::default();
    let _step_guard = tidb_failpoint::enable_call_for_test(&format!("{DDL}beforeRunOneJobStep"), {
        let before_job_step = Arc::clone(&before_job_step);
        move |job| {
            let job = job.downcast_mut::<tidb_model::Job>().unwrap();
            if let Some(hook) = before_job_step.lock().unwrap().as_mut() {
                hook(job);
            }
        }
    });
    let (release_tx, release_rx) = crossbeam_channel::bounded::<()>(0);
    *before_job_step.lock().unwrap() = Some(Box::new(move |_| {
        let _ = release_rx.recv();
    }));
    h.submitted.store(0, Ordering::SeqCst);
    let schema_version_before = schema_version(&mut tk);
    h.set_now("2026-12-01 00:00:00");
    eventually(
        || h.submitted.load(Ordering::SeqCst) == 1,
        "one job is submitted",
    );
    h.wait_fresh_rounds(3);
    assert_eq!(h.submitted.load(Ordering::SeqCst), 1);
    // The blocked worker holds the hook until the release.
    drop(release_tx);
    wait_jobs_done(&mut tk);
    *before_job_step.lock().unwrap() = None;
    assert_eq!(tier(&mut tk, "t", "p202312"), "IA");
    assert_eq!(schema_version(&mut tk), schema_version_before + 1);

    // Start over with the interval rule.
    h.set_now("2026-10-31 18:00:00");
    tk.must_exec("DROP TABLE t");
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);
    h.wait_fresh_rounds(2);
    wait_jobs_done(&mut tk);
    assert_eq!(
        tiers(&mut tk, "test", "t"),
        map(&[
            ("p202310", "IA"),
            ("p202311", "STANDARD"),
            ("p202312", "STANDARD"),
            ("pmax", "STANDARD")
        ])
    );

    // A READ ONLY database does not block recalculation jobs.
    {
        let _ddl =
            tidb_failpoint::enable_for_test(&format!("{DDL}mockModifySchemaReadOnlyDDL"), "return");
        let _executor = tidb_failpoint::enable_for_test(
            "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL",
            "return",
        );
        tk.must_exec("ALTER DATABASE test READ ONLY = 1");
        h.set_now("2026-11-01 00:00:00");
        eventually(
            || tier(&mut tk, "t", "p202311") == "IA",
            "p202311 moves to IA in a read-only database",
        );
        wait_jobs_done(&mut tk);
        tk.must_exec("ALTER DATABASE test READ ONLY = 0");
    }

    // A cancelled recalculation job releases the table, so a later round
    // submits it again.
    let tk_cancel = Arc::new(Mutex::new(new_tk(&stack, 3121)));
    let cancelled = Arc::new(AtomicBool::new(false));
    *before_job_step.lock().unwrap() = Some(Box::new({
        let cancelled = Arc::clone(&cancelled);
        let tk_cancel = Arc::clone(&tk_cancel);
        move |job| {
            if job.type_ == tidb_model::ActionType::ACTION_RECALCULATE_STORAGE_CLASS_INTERVAL
                && cancelled
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
            {
                tk_cancel
                    .lock()
                    .unwrap()
                    .must_query(&format!("ADMIN CANCEL DDL JOBS {}", job.id));
            }
        }
    }));
    h.submitted.store(0, Ordering::SeqCst);
    h.set_now("2026-12-01 00:00:00");
    eventually(
        || tier(&mut tk, "t", "p202312") == "IA",
        "p202312 moves to IA after the cancel",
    );
    assert!(cancelled.load(Ordering::SeqCst));
    assert!(h.submitted.load(Ordering::SeqCst) >= 2);
    wait_jobs_done(&mut tk);
    *before_job_step.lock().unwrap() = None;

    // The partition a round wants to move is dropped before the job is
    // submitted: the job finds no change and does nothing.
    tk.must_exec("ALTER TABLE t REORGANIZE PARTITION pmax INTO (PARTITION p202401 VALUES LESS THAN ('2024-01-01'), PARTITION pmax VALUES LESS THAN (MAXVALUE))");
    assert_eq!(tier(&mut tk, "t", "p202401"), "STANDARD");
    let ver_after_drop = Arc::new(AtomicI64::new(0));
    let tk_drop = Mutex::new(new_tk(&stack, 3122));
    h.set_before_submit({
        let ver_after_drop = Arc::clone(&ver_after_drop);
        move || {
            let mut tk_drop = tk_drop.lock().unwrap();
            tk_drop.must_exec("ALTER TABLE test.t DROP PARTITION p202401");
            let version: i64 = tk_drop.must_query("admin show ddl").rows()[0][0]
                .parse()
                .unwrap();
            ver_after_drop.store(version, Ordering::SeqCst);
        }
    });
    h.submitted.store(0, Ordering::SeqCst);
    h.set_now("2027-01-01 00:00:00");
    eventually(
        || ver_after_drop.load(Ordering::SeqCst) != 0,
        "the partition is dropped before the submit",
    );
    wait_jobs_done(&mut tk);
    h.wait_fresh_rounds(2);
    assert_eq!(h.submitted.load(Ordering::SeqCst), 1);
    assert_eq!(
        tiers(&mut tk, "test", "t"),
        map(&[
            ("p202310", "IA"),
            ("p202311", "IA"),
            ("p202312", "IA"),
            ("pmax", "STANDARD")
        ])
    );
    assert_eq!(
        ver_after_drop.load(Ordering::SeqCst),
        schema_version(&mut tk)
    );
}

/// Go `TestStorageClassIntervalRecalcDisabled`.
#[test]
fn test_storage_class_interval_recalc_disabled() {
    let _config = enable_storage_class();
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3130);
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);

    // With storage class disabled, no round runs although p202311 crossed.
    set_enable_storage_class(false);
    h.wait_ticks(1);
    h.set_now("2026-11-01 00:00:00");
    h.wait_ticks_without_rounds();

    // A period of 0 disables recalculation.
    h.period.store(-1, Ordering::SeqCst);
    tk.must_exec("SET GLOBAL tidb_storage_class_interval_recalc_period = 0");
    set_enable_storage_class(true);
    h.wait_ticks_without_rounds();
    assert_eq!(tier(&mut tk, "t", "p202311"), "STANDARD");
}

/// Go `TestStorageClassIntervalRecalcWaitsForSysVarCache`.
#[test]
fn test_storage_class_interval_recalc_waits_for_sys_var_cache() {
    let _config = enable_storage_class();
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3140);
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);

    struct Loaded;
    impl Drop for Loaded {
        fn drop(&mut self) {
            tidb_vardef::SYS_VAR_CACHE_LOADED.store(true, Ordering::SeqCst);
        }
    }
    tidb_vardef::SYS_VAR_CACHE_LOADED.store(false, Ordering::SeqCst);
    let _loaded = Loaded;
    h.wait_ticks(1);
    h.set_now("2026-11-01 00:00:00");
    h.wait_ticks_without_rounds();
    assert_eq!(tier(&mut tk, "t", "p202311"), "STANDARD");

    // The cache is published, with a saved period of zero, right after the
    // loop read a nonzero period: no round runs on that stale period.
    let published = Arc::new(AtomicBool::new(false));
    let submitted_before = h.submitted.load(Ordering::SeqCst);
    let period_guard = tidb_failpoint::enable_call_for_test(
        &format!("{DDL}mockStorageClassIntervalRecalcPeriod"),
        {
            let published = Arc::clone(&published);
            move |period| {
                if published
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    // The loop read a nonzero period before the saved zero was stored.
                    *period.downcast_mut::<Duration>().unwrap() = Duration::from_millis(1);
                    tidb_vardef::STORAGE_CLASS_INTERVAL_RECALC_PERIOD.store(0, Ordering::SeqCst);
                    tidb_vardef::SYS_VAR_CACHE_LOADED.store(true, Ordering::SeqCst);
                }
            }
        },
    );
    h.wait_ticks(5);
    assert!(published.load(Ordering::SeqCst));
    assert_eq!(submitted_before, h.submitted.load(Ordering::SeqCst));
    wait_jobs_done(&mut tk);
    assert_eq!(tier(&mut tk, "t", "p202311"), "STANDARD");
    drop(period_guard);

    // A nonzero period after the cache is loaded runs a round.
    let _period = tidb_failpoint::enable_call_for_test(
        &format!("{DDL}mockStorageClassIntervalRecalcPeriod"),
        |period| {
            *period.downcast_mut::<Duration>().unwrap() = Duration::from_millis(1);
        },
    );
    eventually(
        || tier(&mut tk, "t", "p202311") == "IA",
        "p202311 moves to IA",
    );
}

/// Go `TestStorageClassIntervalRecalcFindsFinishedJobsInHistory`: a job that
/// finishes without closing its done signal is found in the DDL history, so
/// the table is not skipped for good.
#[test]
fn test_storage_class_interval_recalc_finds_finished_jobs_in_history() {
    let _config = enable_storage_class();
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3150);
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);

    let lost = Arc::new(AtomicBool::new(false));
    let _lost_guard = tidb_failpoint::enable_call_for_test(
        &format!("{DDL}afterStorageClassIntervalRecalcSubmit"),
        {
            let lost = Arc::clone(&lost);
            move |done| {
                if lost
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    *done
                        .downcast_mut::<Arc<tidb_ddl::real_tikv_ddl::JobDoneCh>>()
                        .unwrap() = Arc::default();
                }
            }
        },
    );
    h.set_now("2026-11-01 00:00:00");
    eventually(
        || tier(&mut tk, "t", "p202311") == "IA",
        "p202311 moves to IA",
    );
    wait_jobs_done(&mut tk);

    h.set_now("2026-12-01 00:00:00");
    eventually(
        || tier(&mut tk, "t", "p202312") == "IA",
        "p202312 moves to IA",
    );
}

/// Go `TestStorageClassIntervalRecalcMovesPartitionsInReadOnlySchema`.
#[test]
fn test_storage_class_interval_recalc_moves_partitions_in_read_only_schema() {
    let _config = enable_storage_class();
    let _ddl =
        tidb_failpoint::enable_for_test(&format!("{DDL}mockModifySchemaReadOnlyDDL"), "return");
    let _executor = tidb_failpoint::enable_for_test(
        "github.com/pingcap/tidb/pkg/executor/mockModifySchemaReadOnlyDDL",
        "return",
    );
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 3160);
    tk.must_exec("CREATE DATABASE ro");
    tk.must_exec("USE ro");
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);
    tk.must_exec("ALTER DATABASE ro READ ONLY = 1");
    tk.must_get_err_code(
        r#"ALTER TABLE t ENGINE_ATTRIBUTE = '{"storage_class": {"tier": "IA", "less_than": "INTERVAL 1 YEAR"}}'"#,
        tidb_errno::errcode::ErrSchemaInReadOnlyMode,
    );

    h.set_now("2026-11-01 00:00:00");
    eventually(
        || tiers(&mut tk, "ro", "t")["p202311"] == "IA",
        "p202311 moves to IA",
    );
}

/// Go `TestStorageClassIntervalRecalcDeniedByBDRDoesNotFailOtherDDL`.
#[test]
fn test_storage_class_interval_recalc_denied_by_bdr_does_not_fail_other_ddl() {
    let _config = enable_storage_class();
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3170);
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);
    tk.must_exec("ADMIN SET BDR ROLE PRIMARY");
    struct UnsetBdr(Mutex<crate::testkit::TestKit>);
    impl Drop for UnsetBdr {
        fn drop(&mut self) {
            self.0.lock().unwrap().must_exec("ADMIN UNSET BDR ROLE");
        }
    }
    let _unset = UnsetBdr(Mutex::new(new_tk(&stack, 3172)));

    // The submitter takes a recalculation job and a CREATE TABLE in one batch.
    let batching = Arc::new(AtomicBool::new(true));
    let batched = Arc::new(AtomicBool::new(false));
    let _batch_guard =
        tidb_failpoint::enable_call_for_test(&format!("{DDL}afterGetJobFromLimitCh"), {
            let batching = Arc::clone(&batching);
            let batched = Arc::clone(&batched);
            move |ch| {
                if batching
                    .compare_exchange(true, false, Ordering::SeqCst, Ordering::SeqCst)
                    .is_err()
                {
                    return;
                }
                let ch = ch.downcast_mut::<tidb_ddl::LimitJobCh>().unwrap();
                let deadline = Instant::now() + Duration::from_secs(10);
                while ch.is_empty() && Instant::now() < deadline {
                    std::thread::sleep(Duration::from_millis(1));
                }
                batched.store(!ch.is_empty(), Ordering::SeqCst);
            }
        });
    h.set_now("2026-11-01 00:00:00");
    eventually(
        || h.submitted.load(Ordering::SeqCst) >= 1,
        "a recalculation job is submitted",
    );
    let mut tk2 = new_tk(&stack, 3171);
    tk2.must_exec("CREATE TABLE test.t2 (id INT)");
    assert!(batched.load(Ordering::SeqCst));
    assert_eq!(tier(&mut tk, "t", "p202311"), "STANDARD");
    // The batch was admitted once CREATE TABLE returned, so a recalculation
    // job that passed the BDR admission would already be listed (the tier
    // read above can precede the job running).
    let jobs = tk.must_query("ADMIN SHOW DDL JOBS").rows().to_vec();
    assert!(
        !jobs.iter().any(|row| row
            .iter()
            .any(|cell| cell == "recalculate storage class interval")),
        "{jobs:?}"
    );
}

/// Go `TestStorageClassIntervalRecalcSkipsTablesNotInNormalMode`, the job
/// half: a log restore switches the table to restore mode after the round
/// read it, so the queued job finds the table in restore mode and leaves it
/// alone. The metadata is written directly, as the restore does, so the
/// information schema still shows the table in normal mode.
#[test]
fn test_storage_class_interval_recalc_skips_tables_not_in_normal_mode() {
    let _config = enable_storage_class();
    let h = enable_hooks();
    let (stack, _users) = cop_backed_stack();
    let mut tk = new_tk(&stack, 3180);
    tk.must_exec(STORAGE_CLASS_INTERVAL_TABLE);
    let catalog = stack.factory.catalog.get_latest();
    let db_id = catalog.schema_by_name("test").unwrap().read().id;
    let table_id = catalog.table_info_by_name("test", "t").unwrap().1.read().id;
    let meta_store = stack.factory.meta_store.get().unwrap().clone();
    // Reads the table from the metadata, or with a mode, writes that mode.
    let table_meta = move |mode: Option<tidb_model::TableMode>| -> TableInfo {
        let mut read = None;
        meta_store
            .run_in_new_txn(
                &tidb_gocontext::Context::background(),
                tidb_kv::INTERNAL_TXN_DDL,
                false,
                &mut |txn| {
                    let m = tidb_meta::transaction::Mutator::new(txn);
                    let mut info = m.table(db_id, table_id)?.expect("the table exists");
                    if let Some(mode) = mode {
                        info.mode = mode;
                        m.update_table(db_id, &mut info)?;
                    }
                    read = Some(info);
                    Ok(())
                },
            )
            .unwrap();
        read.unwrap()
    };
    let schema_version = |tk: &mut crate::testkit::TestKit| -> i64 {
        tk.must_query("admin show ddl").rows()[0][0]
            .parse()
            .unwrap()
    };
    let version_before = Arc::new(AtomicI64::new(0));
    let (mode_set_tx, mode_set) = crossbeam_channel::bounded::<()>(1);
    let mut tk_version = new_tk(&stack, 3181);
    h.set_before_submit({
        let version_before = Arc::clone(&version_before);
        let table_meta = table_meta.clone();
        move || {
            version_before.store(schema_version(&mut tk_version), Ordering::SeqCst);
            table_meta(Some(tidb_model::TableMode::RESTORE));
            let _ = mode_set_tx.send(());
        }
    });
    h.set_now("2026-11-01 00:00:00");
    mode_set
        .recv_timeout(Duration::from_secs(10))
        .expect("no recalculation job was submitted");
    // Wait for the job submitted after the mode change to finish.
    eventually(
        || {
            tk.must_query("admin show ddl jobs 20")
                .rows()
                .iter()
                .any(|row| row[3] == "recalculate storage class interval" && row[11] == "synced")
        },
        "the recalculation job finishes",
    );
    assert_eq!(
        schema_version(&mut tk),
        version_before.load(Ordering::SeqCst)
    );
    let info = table_meta(None);
    assert_eq!(info.mode, tidb_model::TableMode::RESTORE);
    let tier_of = |info: &TableInfo, name: &str| {
        info.partition
            .as_ref()
            .unwrap()
            .read()
            .definitions
            .snapshot()
            .into_iter()
            .find(|definition| definition.name.lowercase() == name)
            .map(|definition| definition.storage_class_tier)
    };
    assert_eq!(tier_of(&info, "p202311").as_deref(), Some("STANDARD"));
    // Once the restore ends, a job moves the partition.
    table_meta(Some(tidb_model::TableMode::NORMAL));
    eventually(
        || tier(&mut tk, "t", "p202311") == "IA",
        "p202311 moves to IA",
    );
}
