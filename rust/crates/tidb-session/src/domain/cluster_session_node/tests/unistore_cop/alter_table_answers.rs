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

//! ALTER TABLE against Go's answers (`testdata/alter_table_answers_go.txt`,
//! recorded on Go master): the ids a table issues after a change of its
//! allocators, and the values a MODIFY COLUMN keeps or rewrites.

use super::sql_kit::*;
use super::*;

go_answers! { "alter_table_answers_go.txt":
    auto_inc_to_auto_random_cache_0_add_column,
    auto_inc_to_auto_random_cache_0_add_index_first,
    auto_inc_to_auto_random_cache_1_add_column,
    auto_inc_to_auto_random_cache_1_add_index_first,
    dual_allocator_rebase_multi_schema_cache_0,
    dual_allocator_rebase_multi_schema_cache_1,
    auto_random_rebase_and_cache_modify,
    auto_id_cache_change_drops_the_reserved_ids,
    auto_id_cache_to_the_same_value,
    narrow_auto_inc_signedness_preserves_cache,
    remove_large_unsigned_auto_inc_keeps_rowid_working,
    modify_column_padding,
    modify_column_float_scale,
    modify_column_origin_defaults,
    modify_column_to_zero_length,
}

/// Go `TestModifyColumnPreserveOriginDefault/widenLegacyZeroLengthColumn`
/// (`pkg/ddl/modify_column_test.go`): older versions could narrow to
/// VARCHAR(0) without updating the origin default.
#[test]
fn widen_legacy_zero_length_column() {
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 2361);
    tk.must_exec("create database if not exists test");
    tk.must_exec("use test");
    tk.must_exec("create table t (id int primary key)");
    tk.must_exec("insert into t values (1)");
    tk.must_exec("alter table t add c varchar(0)");
    let latest = stack.factory.catalog.get_latest();
    let schema_id = latest.schema_by_name("test").unwrap().read().id;
    let legacy = latest.table_info_by_name("test", "t").unwrap().1.read().clone_like_go();
    tidb_model::column::find_column_info(&legacy.columns, "c")
        .unwrap()
        .write()
        .set_origin_default_value(tidb_model::ColumnDefaultValue::string_bytes("a"))
        .unwrap();
    tidb_kv::run_in_new_txn(&tidb_kv::with_internal_source_type(&tidb_gocontext::Context::background(), tidb_kv::INTERNAL_TXN_DDL), &**stack.factory.store.get().unwrap(), true, |_, txn| {
            Ok(tidb_meta::transaction::Mutator::new(tidb_meta::transaction::KvTransaction::new(txn)).update_table(schema_id, &mut legacy.clone_like_go())?)
        })
        .unwrap();
    tk.must_exec("alter table t comment = 'reload'");
    tk.must_query("select length(c) from t where id=1").check(["0"]);
    tk.must_exec("alter table t modify c varchar(10)");
    tk.must_query("select length(c) from t where id=1").check(["0"]);
}
