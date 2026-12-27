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

//! Go `pkg/executor/compact_table_test.go`: `ALTER TABLE ... COMPACT` against
//! TiFlash stores that answer from a script.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tikv_client::proto::kvrpcpb::{
    compact_error::Error, CompactError, CompactRequest, CompactResponse,
};

use crate::testkit::TestKit;

/// One expected request to a store, and the store's answer.
#[derive(Clone)]
struct Step {
    store: &'static str,
    /// The partition's position in the table; `None` for an unpartitioned
    /// table, or a request whose table Go's test does not check.
    partition: Option<usize>,
    start_key: &'static [u8],
    takes: Duration,
    answer: Answer,
}

#[derive(Clone)]
enum Answer {
    /// `HasRemaining: true` up to this key.
    Remaining(&'static [u8]),
    /// `HasRemaining: false`.
    Done,
    Fails(Error),
    /// The network's error, also for every later request.
    BadNetwork,
}

fn step(store: &'static str, start_key: &'static [u8], answer: Answer) -> Step {
    Step { store, partition: None, start_key, takes: Duration::ZERO, answer }
}

fn of_partition(partition: usize, start_key: &'static [u8], answer: Answer) -> Step {
    Step { partition: Some(partition), ..step("tiflash0", start_key, answer) }
}

fn too_many_pending_tasks() -> Answer {
    Answer::Fails(Error::ErrTooManyPendingTasks(Default::default()))
}

const T: &str = "create table t(a int)";
const RANGE_EMPLOYEES: &str = "CREATE TABLE employees (
    id INT NOT NULL AUTO_INCREMENT PRIMARY KEY, fname VARCHAR(25) NOT NULL, lname VARCHAR(25) NOT NULL,
    store_id INT NOT NULL, department_id INT NOT NULL
) PARTITION BY RANGE(id) (
    PARTITION p0 VALUES LESS THAN (5), PARTITION p1 VALUES LESS THAN (10),
    PARTITION p2 VALUES LESS THAN (15), PARTITION p3 VALUES LESS THAN MAXVALUE
)";
const HASH_EMPLOYEES: &str = "CREATE TABLE employees (
    id INT NOT NULL, fname VARCHAR(30), lname VARCHAR(30), hired DATE NOT NULL DEFAULT '1970-01-01',
    separated DATE DEFAULT '9999-12-31', job_code INT, store_id INT
) PARTITION BY HASH(store_id) PARTITIONS 3";

/// Runs `compact` on the table `create` makes, over `stores` TiFlash stores
/// that expect `steps`, each store its own in their order, and compares the
/// warnings. Every step must be asked for, and nothing else.
fn compacts(stores: usize, create: &str, compact: &str, steps: &[Step], warnings: &[&str]) {
    let mut tk = TestKit::new_with_mock_tiflash(stores);
    tk.must_exec(create);
    let table = if create == T { "t" } else { "employees" };
    tk.must_exec(&format!("alter table {table} set tiflash replica 1"));
    let mut ids = |sql: String| -> Vec<i64> {
        tk.must_query(&sql).rows().iter().map(|row| row[0].parse().unwrap()).collect()
    };
    let table_id =
        ids(format!("select tidb_table_id from information_schema.tables where table_name = '{table}'"))[0];
    let partitions = ids(format!(
        "select tidb_partition_id from information_schema.partitions where table_name = '{table}' \
         and tidb_partition_id is not null order by partition_ordinal_position"
    ));
    let left = Arc::new(Mutex::new(steps.to_vec()));
    let unexpected = Arc::new(Mutex::new(Vec::new()));
    let (script, surprises) = (Arc::clone(&left), Arc::clone(&unexpected));
    tk.session().set_store_client_hijacker(Some(Arc::new(move |address, request| {
        let request = request.as_any().downcast_ref::<CompactRequest>()?;
        let step = {
            let mut script = script.lock().unwrap();
            let Some(at) = script.iter().position(|step| step.store == address) else {
                surprises.lock().unwrap().push(format!("{address}: {request:?}"));
                return Some(Ok(Box::<CompactResponse>::default()));
            };
            let step = script[at].clone();
            // A store that is down stays down.
            if !matches!(step.answer, Answer::BadNetwork) {
                script.remove(at);
            }
            step
        };
        let expected = CompactRequest {
            start_key: step.start_key.to_vec().into(),
            physical_table_id: step.partition.map_or(table_id, |at| partitions[at]),
            logical_table_id: table_id,
            // client-go `setAPICtx` with the store's codec.
            api_version: request.api_version,
            keyspace: request.keyspace.clone(),
        };
        if *request != expected || request.keyspace.is_none() {
            surprises.lock().unwrap().push(format!("{address}: {request:?}, not {expected:?}"));
        }
        // A refusal that stops the other stores comes once they have asked.
        while matches!(step.answer, Answer::Fails(Error::ErrCompactInProgress(_)))
            && script.lock().unwrap().iter().any(|other| other.store != address)
        {
            tidb_goruntime::proc::sleep(Duration::from_millis(1));
        }
        tidb_goruntime::proc::sleep(step.takes);
        let response = match step.answer {
            Answer::Remaining(end_key) => CompactResponse {
                has_remaining: true,
                compacted_end_key: end_key.to_vec().into(),
                ..CompactResponse::default()
            },
            Answer::Done => CompactResponse { compacted_end_key: vec![0xFF].into(), ..CompactResponse::default() },
            Answer::Fails(error) => CompactResponse {
                error: Some(CompactError { error: Some(error) }),
                ..CompactResponse::default()
            },
            Answer::BadNetwork => return Some(Err(tikv_client::Error::StringError("Bad network".to_owned()))),
        };
        Some(Ok(Box::new(response)))
    })));
    tk.must_exec(compact);
    let mut got: Vec<String> = tk.must_query("show warnings").rows().iter().map(|row| row.join(" ")).collect();
    got.sort();
    assert_eq!(got, warnings, "{compact}");
    assert!(unexpected.lock().unwrap().is_empty(), "{compact}: {:?}", unexpected.lock().unwrap());
    let mut left = left.lock().unwrap();
    left.retain(|step| !matches!(step.answer, Answer::BadNetwork));
    assert_eq!(left.len(), 0, "{compact}: requests that never came");
}

const COMPACT_T: &str = "alter table t compact tiflash replica";

#[test]
fn test_compact_table_too_busy() {
    compacts(1, T, COMPACT_T, &[step("tiflash0", b"", too_many_pending_tasks())], &[
        "Warning 1105 compact on store tiflash0 failed: store is too busy",
    ]);
}

#[test]
fn test_compact_table_in_progress() {
    let in_progress = Answer::Fails(Error::ErrCompactInProgress(Default::default()));
    compacts(1, T, COMPACT_T, &[step("tiflash0", b"", in_progress)], &[
        "Warning 1105 compact on store tiflash0 failed: table is compacting in progress",
    ]);
}

#[test]
fn test_compact_table_internal_error() {
    let invalid = Answer::Fails(Error::ErrInvalidStartKey(Default::default()));
    let warning = "Warning 1105 compact on store tiflash0 failed: internal error (check logs for details)";
    compacts(1, T, COMPACT_T, &[step("tiflash0", b"", invalid)], &[warning]);
    // Not in Go's test: more to compact, but no key to go on from.
    compacts(1, T, COMPACT_T, &[step("tiflash0", b"", Answer::Remaining(b""))], &[warning]);
}

#[test]
fn test_compact_table_no_remaining() {
    compacts(1, T, COMPACT_T, &[step("tiflash0", b"", Answer::Done)], &[]);
    compacts(1, T, "alter table test.t compact", &[step("tiflash0", b"", Answer::Done)], &[]);
}

#[test]
fn test_compact_table_has_remaining() {
    compacts(1, T, COMPACT_T, &[
        step("tiflash0", b"", Answer::Remaining(b"\xff")),
        step("tiflash0", b"\xff", Answer::Remaining(b"\xff\x20")),
        step("tiflash0", b"\xff\x20", Answer::Done),
    ], &[]);
}

#[test]
fn test_compact_table_error_in_halfway() {
    compacts(1, T, COMPACT_T, &[
        step("tiflash0", b"", Answer::Remaining(b"\xff")),
        step("tiflash0", b"\xff", too_many_pending_tasks()),
    ], &["Warning 1105 compact on store tiflash0 failed: store is too busy"]);
}

#[test]
fn test_compact_table_no_remaining_multiple_tiflash() {
    compacts(2, T, COMPACT_T, &[
        step("tiflash0", b"", Answer::Done),
        step("tiflash1", b"", Answer::Done),
    ], &[]);
}

#[test]
fn test_compact_table_multiple_tiflash() {
    compacts(2, T, COMPACT_T, &[
        step("tiflash0", b"", Answer::Remaining(b"\xff")),
        step("tiflash0", b"\xff", Answer::Remaining(b"\xff\x20")),
        step("tiflash0", b"\xff\x20", Answer::Done),
        step("tiflash1", b"", Answer::Remaining(b"\xc0\xcc")),
        step("tiflash1", b"\xc0\xcc", Answer::Done),
    ], &[]);
}

/// Store 0's second answer comes after stores 1 and 2 have failed; it is
/// still asked a third time.
#[test]
fn test_compact_table_multiple_tiflash_with_error() {
    let late = Step { takes: Duration::from_secs(1), ..step("tiflash0", b"\xff", Answer::Remaining(b"\xff\x20")) };
    compacts(3, T, COMPACT_T, &[
        step("tiflash0", b"", Answer::Remaining(b"\xff")),
        late,
        step("tiflash0", b"\xff\x20", Answer::Done),
        step("tiflash1", b"", Answer::Remaining(b"\xc0\xcc")),
        step("tiflash1", b"\xc0\xcc", too_many_pending_tasks()),
        step("tiflash2", b"", too_many_pending_tasks()),
    ], &[
        "Warning 1105 compact on store tiflash1 failed: store is too busy",
        "Warning 1105 compact on store tiflash2 failed: store is too busy",
    ]);
}

/// Not a Go test: a store that is compacting the table already ends the
/// others' work too: store 0 is not asked for the rest.
#[test]
fn a_compaction_in_progress_stops_the_other_stores() {
    let slow = Step { takes: Duration::from_secs(1), ..step("tiflash0", b"", Answer::Remaining(b"\xff")) };
    let in_progress = Answer::Fails(Error::ErrCompactInProgress(Default::default()));
    compacts(2, T, COMPACT_T, &[slow, step("tiflash1", b"", in_progress)], &[
        "Warning 1105 compact on store tiflash1 failed: table is compacting in progress",
    ]);
}

#[test]
fn test_compact_table_with_range_partition() {
    compacts(1, RANGE_EMPLOYEES, "alter table employees compact tiflash replica", &[
        of_partition(0, b"", Answer::Done),
        of_partition(1, b"", Answer::Remaining(b"\xcc")),
        of_partition(1, b"\xcc", Answer::Remaining(b"\xff")),
        of_partition(1, b"\xff", Answer::Done),
        of_partition(2, b"", Answer::Done),
        of_partition(3, b"", Answer::Remaining(b"\xc0")),
        of_partition(3, b"\xc0", Answer::Done),
    ], &[]);
}

/// A partition the store does not have is no failure; the rest is compacted.
#[test]
fn test_compact_table_with_hash_partition_and_one_partition_failed() {
    let dropped = || Answer::Fails(Error::ErrPhysicalTableNotExist(Default::default()));
    compacts(1, HASH_EMPLOYEES, "alter table employees compact tiflash replica", &[
        of_partition(0, b"", Answer::Done),
        of_partition(1, b"", Answer::Remaining(b"\xa0")),
        of_partition(1, b"\xa0", dropped()),
        of_partition(2, b"", Answer::Done),
    ], &[]);
    // Go `TestCompactTableWithSpecifiedHashPartitionAndOnePartitionFailed`.
    compacts(1, HASH_EMPLOYEES, "alter table employees compact PARTITION p1,p2 tiflash replica", &[
        of_partition(1, b"", Answer::Remaining(b"\xa0")),
        of_partition(1, b"\xa0", dropped()),
        of_partition(2, b"", Answer::Done),
    ], &[]);
}

#[test]
fn test_compact_table_with_tiflash_down() {
    let slow = Step { takes: Duration::from_secs(1), ..step("tiflash0", b"", Answer::Remaining(b"\xff")) };
    compacts(2, T, COMPACT_T, &[
        slow,
        step("tiflash0", b"\xff", Answer::Done),
        step("tiflash1", b"", Answer::Remaining(b"\xa0")),
        step("tiflash1", b"\xa0", Answer::BadNetwork),
    ], &["Warning 1105 compact on store tiflash1 failed: Bad network"]);
}

#[test]
fn test_compact_table_with_specified_range_partition() {
    compacts(1, RANGE_EMPLOYEES, "alter table employees compact partition p1 tiflash replica", &[
        of_partition(1, b"", Answer::Remaining(b"\xcc")),
        of_partition(1, b"\xcc", Answer::Remaining(b"\xff")),
        of_partition(1, b"\xff", Answer::Done),
    ], &[]);
}

/// Not a Go test: what Go's executor logs of a store that fails, and of a
/// partition the store does not have.
#[test]
fn a_compaction_is_logged() {
    let _serial = tidb_logutil::global_logger_test_guard();
    let sink = Arc::new(tidb_log::MemorySink::default());
    let config = tidb_log::Config { level: "info".into(), disable_timestamp: true, ..Default::default() };
    let _restore = tidb_log::replace_globals(tidb_log::init_test_logger(sink.clone(), &config).unwrap().0);
    let dropped = Answer::Fails(Error::ErrPhysicalTableNotExist(Default::default()));
    compacts(1, HASH_EMPLOYEES, "alter table employees compact partition p0, p1 tiflash replica", &[
        of_partition(0, b"", dropped),
        of_partition(1, b"", too_many_pending_tasks()),
    ], &["Warning 1105 compact on store tiflash0 failed: store is too busy"]);
    let logs = sink.string();
    for (message, field) in [
        ("[INFO]", "[\"Begin compacting table in a store\"] [table=employees]"),
        ("[\"Compact physical table skipped\"]", "[response-error=\"{\\\"ErrPhysicalTableNotExist\\\":{}}\"]"),
        (
            "[\"Compact table failed\"] [table=employees]",
            "[error=\"compact on store tiflash0 failed: store is too busy\"]",
        ),
    ] {
        assert!(logs.lines().any(|line| line.contains(message) && line.contains(field)), "{message} {field}: {logs}");
    }
    assert!(!logs.contains("Compact table finished in a store"), "{logs}");
}
