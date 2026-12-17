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

//! Go `SelectLockExec` (`pkg/executor/select.go`) over `PhysicalLock`'s
//! `TblID2Handle`.

use crate::support::testkit::TestKit;

/// Go `SelectLockExec.Next` builds each locked table's handle from the row
/// with `HandleCols.BuildHandle` -- for a left join's NULL side an integer
/// handle reads `GetInt64` of the NULL, 0 -- and skips a row only when its
/// partition id is 0, so a non-partitioned table's key with handle 0 is
/// locked. Go's errors (a testkit probe with a second pessimistic session).
#[test]
fn a_left_joins_null_side_locks_handle_zero_like_go() {
    let mut tk = TestKit::new();
    tk.must_exec("create table t1 (id int primary key, c int)");
    tk.must_exec("create table t2 (id int primary key, c int)");
    tk.must_exec("insert into t1 values (1, 5)");
    let mut tk2 = tk.new_tk();
    tk.must_exec("begin pessimistic");
    tk.must_query("select * from t1 left join t2 on t1.c = t2.c for update").check(["1 5 <nil> <nil>"]);
    for (sql, locked) in [
        ("select * from t2 where id = 0 for update nowait", true),
        ("select * from t1 where id = 1 for update nowait", true),
        ("select * from t1 where id = 0 for update nowait", false),
    ] {
        tk2.must_exec("begin pessimistic");
        match tk2.exec_to_err(sql) {
            Some(error) => assert!(locked && error.code == 3572, "{sql}: {error:?}"),
            None => assert!(!locked, "{sql} should wait for the lock"),
        }
        tk2.must_exec("rollback");
    }
    tk.must_exec("rollback");
}

/// When `buildSelection` constant-folds an always-false predicate (`WHERE 1 = 0`)
/// into a `LogicalTableDual` before `buildSelectLock`, no `DataSource` remains
/// under the lock to attach `_tidb_tid`. Go's `SelectLockExec` accepts the
/// empty `tblID2PhysTblIDCol` map and locks zero rows instead of failing with
/// `SelectLock requires its physical partition ID`.
#[test]
fn select_lock_on_partitioned_always_false_dual_succeeds() {
    let mut tk = TestKit::new();
    for mode in ["dynamic", "static"] {
        tk.must_exec(&format!("set @@session.tidb_partition_prune_mode = '{mode}'"));
        tk.must_exec("drop table if exists tp1, tp2");
        tk.must_exec(
            "create table tp1 (id int primary key, v int) \
             partition by range (id) ( \
               partition p0 values less than (10), \
               partition p1 values less than maxvalue \
             )",
        );
        tk.must_exec(
            "create table tp2 (id int primary key, v int) \
             partition by range (id) ( \
               partition p0 values less than (10), \
               partition p1 values less than maxvalue \
             )",
        );
        tk.must_exec("insert into tp1 values (1, 10), (15, 20)");
        tk.must_exec("insert into tp2 values (1, 100), (15, 200)");
        tk.must_exec("begin pessimistic");
        tk.must_query("select * from tp1 where 1 = 0 for update").check(Vec::<&str>::new());
        tk.must_exec("update tp1 set v = 99 where 1 = 0");
        tk.must_exec("delete from tp1 where 1 = 0");
        tk.must_exec("update tp1, tp2 set tp1.v = tp2.v where 1 = 0 and tp1.id = tp2.id");
        tk.must_exec("rollback");
    }
}

/// Go `buildUnionScanFromReader` (`pkg/executor/builder.go:1641`): when
/// dynamic/static partition pruning turns the reader under a `UnionScan` into
/// a `TableDualExec` (both in top-level queries and in `DataReaderBuilder` for
/// `INL_JOIN`), skip `UnionScan` and return the `TableDualExec` directly
/// instead of failing with `unexpected union scan children`.
#[test]
fn union_scan_over_pruned_partition_table_dual_succeeds() {
    let mut tk = TestKit::new();
    for mode in ["dynamic", "static"] {
        tk.must_exec(&format!("set @@session.tidb_partition_prune_mode = '{mode}'"));
        tk.must_exec("drop table if exists tp_us1, tp_us2");
        tk.must_exec(
            "create table tp_us1 (id int primary key, v int, key idx_v (v)) \
             partition by range (id) ( \
               partition p0 values less than (10), \
               partition p1 values less than maxvalue \
             )",
        );
        tk.must_exec(
            "create table tp_us2 (id int primary key, v int) \
             partition by range (id) ( \
               partition p0 values less than (10), \
               partition p1 values less than maxvalue \
             )",
        );
        tk.must_exec("insert into tp_us1 values (1, 10), (15, 20)");
        tk.must_exec("insert into tp_us2 values (15, 20)");
        tk.must_exec("begin");
        // Dirty tp_us1 so planner wraps readers over tp_us1 in UnionScan.
        tk.must_exec("insert into tp_us1 values (2, 20)");
        // Partition p0 pruned out by WHERE id IN (15, 20): TableReader -> TableDualExec under UnionScan.
        tk.must_exec("update tp_us1 partition (p0) set v = 99 where id in (15, 20)");
        tk.must_query("select * from tp_us1 partition (p0) where id in (15, 20)")
            .check(Vec::<&str>::new());
        // IndexLookUpJoin over dirty partitioned inner table whose partitions prune out for probe id=15.
        tk.must_query(
            "select /*+ INL_JOIN(tp_us1) */ tp_us2.id, tp_us1.v \
             from tp_us2 join tp_us1 partition (p0) on tp_us2.id = tp_us1.id",
        )
        .check(Vec::<&str>::new());
        tk.must_exec("rollback");
    }
}

/// In static partition prune mode, a dirty partitioned table is wrapped in
/// `LogicalUnionScan` before `buildSelectLock` appends `_tidb_tid` to its
/// underlying `DataSource` schema. Column pruning (`used_column_schema` and
/// `LogicalUnionScan::prune_columns_local`) must delegate through `UnionScan`
/// and `Lock` to the child's live schema so a parent `LogicalJoin` does not
/// drop `_tidb_tid` and fail with `SelectLock requires its physical partition ID`.
#[test]
fn select_lock_over_dirty_partitioned_table_in_join_preserves_phys_tbl_id() {
    let mut tk = TestKit::new();
    for mode in ["static", "dynamic"] {
        tk.must_exec(&format!("set @@session.tidb_partition_prune_mode = '{mode}'"));
        tk.must_exec("drop table if exists tp_lk1, tp_lk2");
        tk.must_exec(
            "create table tp_lk1 (c_int int primary key, c_str varchar(40)) \
             partition by hash (c_int) partitions 4",
        );
        tk.must_exec(
            "create table tp_lk2 (c_int int primary key, c_str varchar(40)) \
             partition by hash (c_int) partitions 4",
        );
        tk.must_exec("insert into tp_lk1 values (1, 'a'), (2, 'b')");
        tk.must_exec("insert into tp_lk2 values (1, 'x'), (2, 'y')");
        tk.must_exec("begin pessimistic");
        // Dirty tp_lk1 so buildDataSource wraps it in LogicalUnionScan.
        tk.must_exec("insert into tp_lk1 values (5, 'dirty')");
        tk.must_query(
            "select tp_lk1.c_int, tp_lk2.c_str \
             from tp_lk1 join tp_lk2 on tp_lk1.c_int = tp_lk2.c_int \
             order by tp_lk1.c_int for update",
        )
        .check(["1 x", "2 y"]);
        tk.must_query(
            "select tp_lk1.c_int, tp_lk1.c_str \
             from tp_lk1 where tp_lk1.c_int >= 1 order by tp_lk1.c_int for update",
        )
        .check(["1 a", "2 b", "5 dirty"]);
        tk.must_exec("rollback");
    }
}
