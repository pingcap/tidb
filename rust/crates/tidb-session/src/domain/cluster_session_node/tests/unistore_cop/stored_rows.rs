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

//! What INSERT, UPDATE, DELETE and DDL store or refuse, against Go's answers
//! (`testdata/stored_rows_go.txt`, each section run on Go master).

use super::sql_kit::*;
use super::*;

go_answers! { "stored_rows_go.txt":
    auto_increment_offset,
    cleanup_global_index,
    create_with_global_indexes,
    exchange_conflicts,
    exchange_dropped_column,
    exchange_hash,
    exchange_ids,
    failed_grant,
    global_unique_index,
    intersection_filters,
    interval_amount_formats,
    interval_arithmetic_of_columns,
    invalid_date_arithmetic,
    /// A locking read that fails under lazy uniqueness checking keeps the
    /// transaction; only a failed write ends it.
    lazy_uniqueness_locking_read,
    partition_columns,
    renamed_parent,
    row_id,
    sequence_rename,
    set_var_hint,
    string_condition,
    temporary_table_keys,
    time_key,
    unchanged_row,
    year_comparison,
}

/// Go `locatePartitionCommon`: a row of a partition being dropped has no
/// partition, so its INSERT is refused rather than lost.
#[test]
fn a_partition_being_dropped_takes_no_row() {
    let (stack, _users) = cop_backed_stack();
    let factory = stack.factory.clone();
    let mut tk = session(&stack, 911);
    exec_all(&mut tk, &[
        "create table dr(a int,b int,key(b)) partition by range(a) (partition p0 values less than (10), partition p1 values less than (20))",
        "create table dl(a int,b int,key(b)) partition by list(a) (partition p0 values in (1,2), partition p1 values in (3,4))",
        "create table dd(a int,b int,key(b)) partition by list(a) (partition p0 values in (1,2), partition p1 values in (3,4), partition pd default)",
        "insert into dr values(1,1),(11,11)",
        "insert into dl values(1,1),(3,3)",
        "insert into dd values(1,1),(3,3)",
    ]);
    for table in ["dr", "dl", "dd"] {
        let seen = Arc::new(tidb_goruntime::sync::Mutex::new(Vec::new()));
        let hook = tidb_failpoint::enable_call_for_test("github.com/pingcap/tidb/pkg/ddl/beforeRunOneJobStep", {
            let (seen, factory) = (Arc::clone(&seen), factory.clone());
            move |job| {
                let job = job.downcast_mut::<tidb_model::Job>().unwrap();
                if job.type_ != tidb_model::ActionType::ACTION_DROP_TABLE_PARTITION
                    || job.schema_state != tidb_model::SchemaState::WRITE_ONLY
                {
                    return;
                }
                let mut writer = factory.open_session(session_context(912)).expect("session opens");
                rows(&mut writer, "use test");
                for sql in ["insert into {t} values(2,2)", "update {t} set a=2 where a in (3,11)"] {
                    seen.lock().unwrap().push(answer(&mut writer, &sql.replace("{t}", table)));
                }
            }
        });
        rows(&mut tk, &format!("alter table {table} drop partition p0"));
        drop(hook);
        let seen = seen.lock().unwrap().clone();
        assert!(!seen.is_empty(), "{table}");
        for got in seen {
            assert_eq!(got, "ERR 1526 Table has no partition for value matching a partition being dropped, 'p0'", "{table}");
        }
        rows(&mut tk, &format!("admin check table {table}"));
        assert_eq!(answer(&mut tk, &format!("select count(*) from {table}")), "1", "{table}");
    }
}

/// Go `applyNewAutoRandomBits`: with `AUTO_ID_CACHE 1` the next id comes from
/// the AUTO_INCREMENT counter.
#[test]
fn auto_random_continues_a_single_point_auto_increment() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 913);
    exec_all(&mut tk, &[
        "set tidb_allow_remove_auto_inc=1",
        "create table ar(a bigint primary key clustered auto_increment, b int) auto_id_cache 1",
        "insert into ar(b) values(1),(2),(3),(4),(5),(6),(7),(8)",
        "alter table ar modify column a bigint auto_random(1)",
    ]);
    for i in 0..8 {
        rows(&mut tk, &format!("replace into ar(b) values({})", 100 + i));
    }
    assert_eq!(answer(&mut tk, "select count(*),min(b) from ar"), "16|1");
}

/// Go `doOneJob` runs the job's statement tree, so a shard bound reaches the
/// comparison as the value read.
#[test]
fn batch_dml_reaches_every_shard_value() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = session(&stack, 914);
    exec_all(&mut tk, &[
        "create table bi(a varbinary(10),v int,key(a))",
        "insert into bi values(x'00ff',0),(x'5c27',0),(x'80',0),('a',0)",
        "create table bs(a varchar(20),v int,key(a))",
        "set sql_mode='NO_BACKSLASH_ESCAPES'",
        r"insert into bs values('a\b',1),('a\n',1),('x',1),('\',1)",
    ]);
    assert_eq!(answer(&mut tk, "batch on a limit 1 update bi set v=v+1"), "4|all succeeded");
    assert_eq!(answer(&mut tk, "select sum(v),max(v) from bi"), "4|1");
    assert_eq!(answer(&mut tk, r"batch on a limit 1 update bs set v=0 where a <> 'zz\'"), "4|all succeeded");
    assert_eq!(answer(&mut tk, "select sum(v) from bs"), "0");
}
