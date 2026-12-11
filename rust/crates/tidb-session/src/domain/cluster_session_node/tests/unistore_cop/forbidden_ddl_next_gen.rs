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

//! Go `TestForbiddenDDLInNextGen`'s "non-reserved persisted ids" subtest (Go
//! 11a74344310): with `mysql`, `sys` and the built-in tables moved to ordinary
//! IDs, as in a Classic-bootstrapped keyspace, NextGen still refuses the
//! DDLs by name. Runs under `--features tidb-config-kerneltype/nextgen`.

use super::*;

/// Go `moveSchemaToID`.
fn move_schema_to_id<T: tidb_meta::transaction::MetaTransaction>(
    meta: &tidb_meta::transaction::Mutator<T>,
    old_id: i64,
    new_id: i64,
    table_ids: &[(&str, i64)],
) -> tidb_meta::Result<()> {
    let mut database = meta.database(old_id)?.expect("database exists");
    let tables = meta.tables(old_id)?;
    meta.drop_database(old_id)?;
    database.id = new_id;
    meta.create_database(&database)?;
    let mut found = 0;
    for mut table in tables {
        if let Some((_, id)) = table_ids
            .iter()
            .find(|(name, _)| *name == table.name.lowercase())
        {
            table.id = *id;
            found += 1;
        }
        meta.create_table_or_view(new_id, &table)?;
    }
    assert_eq!(
        found,
        table_ids.len(),
        "every renumbered table exists in database {old_id}"
    );
    Ok(())
}

#[test]
fn test_forbidden_ddl_with_non_reserved_persisted_ids() {
    if tidb_config_kerneltype::is_classic() {
        // Go: "those forbidden DDLs are only for next-gen".
        return;
    }
    let (stack, _users) = cop_backed_stack();
    let mut tk = testkit(&stack, 2171);
    tk.must_exec("use test");
    tk.must_exec("create table t(id int)");
    tk.must_exec(
        "CREATE TABLE pt (
            table_id BIGINT(64) NOT NULL,
            sample_num BIGINT(64) NOT NULL DEFAULT 0,
            sample_rate DOUBLE NOT NULL DEFAULT -1,
            buckets BIGINT(64) NOT NULL DEFAULT 0,
            topn BIGINT(64) NOT NULL DEFAULT -1,
            column_choice enum('DEFAULT','ALL','PREDICATE','LIST') NOT NULL DEFAULT 'DEFAULT',
            column_ids TEXT(19372),
            PRIMARY KEY (table_id) CLUSTERED
        ) partition by range(table_id)(partition p0 values less than MAXVALUE)",
    );
    // Go `reassignPersistedSystemObjectIDs`: "A schema diff with
    // RegenerateSchemaMap forces the following reload to read those IDs back
    // from meta instead of reusing the bootstrapped schema cache."
    let mut mysql_id = 0;
    stack
        .factory
        .meta_store
        .get()
        .unwrap()
        .run_in_new_txn(
            &tidb_gocontext::Context::background(),
            tidb_kv::INTERNAL_TXN_META,
            false,
            &mut |txn| {
                let meta = tidb_meta::transaction::Mutator::new(txn);
                let ids = meta.gen_global_ids(4)?;
                move_schema_to_id(
                    &meta,
                    tidb_metadef::system::SYSTEM_DATABASE_ID,
                    ids[0],
                    &[("tidb_global_task", ids[2]), ("analyze_options", ids[3])],
                )?;
                move_schema_to_id(&meta, tidb_metadef::system::SYS_DATABASE_ID, ids[1], &[])?;
                let version = meta.gen_schema_version()?;
                meta.set_schema_diff(&tidb_model::SchemaDiff {
                    version,
                    action_type: tidb_model::ActionType::ACTION_FLASHBACK_CLUSTER,
                    regenerate_schema_map: true,
                    ..Default::default()
                })?;
                mysql_id = ids[0];
                Ok(())
            },
        )
        .unwrap();
    stack._reloader.waker().nudge();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while stack
        .factory
        .catalog
        .get_latest()
        .schema_by_name("mysql")
        .map(|db| db.read().id)
        != Some(mysql_id)
    {
        assert!(
            std::time::Instant::now() < deadline,
            "the renumbered schemas did not load"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    let latest = stack.factory.catalog.get_latest();
    for (schema, table) in [
        ("mysql", None),
        ("sys", None),
        ("mysql", Some("tidb_global_task")),
        ("mysql", Some("analyze_options")),
    ] {
        let id = match table {
            None => latest.schema_by_name(schema).unwrap().read().id,
            Some(table) => {
                latest
                    .table_info_by_name(schema, table)
                    .unwrap()
                    .1
                    .read()
                    .id
            }
        };
        assert!(!tidb_metadef::is_reserved_id(id), "{schema}.{table:?}");
    }
    for sql in [
        "drop database mysql",
        "drop database sys",
        "drop table mysql.tidb_global_task",
        "truncate table mysql.tidb_global_task",
        "rename table mysql.tidb_global_task to test.t1",
        "rename table test.t to test.t1, mysql.tidb_global_task to test.t2",
        "alter table mysql.analyze_options partition by hash(table_id) partitions 8",
        "alter table pt exchange partition p0 with table mysql.analyze_options",
    ] {
        let error = tk.must_exec_to_err(sql);
        assert_eq!(
            error.code,
            tidb_errno::errcode::ErrForbiddenDDL,
            "{sql}: {}",
            error.message
        );
    }
}
