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

//! DROP TABLE / VIEW / SEQUENCE and DROP DATABASE as Go submits them
//! (`executor.dropTableObject`, `executor.DropSchema`): one persisted job per
//! object, which the owner steps through `onDropTableOrView` / `onDropSchema`
//! -- write-only, delete-only, gone -- leaving the rows to the delete range.

use super::executor_alter::{Executor, ExecutorError, ExecutorResult};
use super::*;
use crate::executor::{ident_of, ExecutorStore};
use std::sync::Arc;
use tidb_infoschema::infoschema_errors::{
    ERR_DATABASE_DROP_EXISTS, ERR_DATABASE_NOT_EXISTS, ERR_SEQUENCE_DROP_EXISTS, ERR_TABLE_DROP_EXISTS,
    ERR_TABLE_NOT_EXISTS,
};
use tidb_terror::MysqlError;

/// Go `objectType`: what [`Executor::drop_table_object`] drops.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ObjectType {
    /// Go `tableObject`.
    Table,
    /// Go `viewObject`.
    View,
    /// Go `sequenceObject`.
    Sequence,
    /// Go `materializedViewObject`.
    MaterializedView,
    /// Go `materializedViewLogObject`.
    MaterializedViewLog,
    /// Go `materializedViewShadowObject`.
    MaterializedViewShadow,
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// The names a DROP statement writes, each under its schema or the
    /// current one.
    pub(crate) fn drop_targets(&self, paths: &[tidb_ast::NamePath]) -> ExecutorResult<Vec<(String, String)>> {
        paths
            .iter()
            .map(|path| Ok(split_name(path, self.current_db, "table")?))
            .collect()
    }

    /// Go `executor.dropTableObject`: one job per existing object, every
    /// object checked against the schema the statement started with, then the
    /// names that did not exist. The session releases a dropped table's lock.
    pub(crate) fn drop_table_object(
        &mut self,
        mut objects: Vec<(String, String)>,
        if_exists: bool,
        object_type: ObjectType,
    ) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let context = self.context;
        let mut fk_check = false;
        let mut drop_exist_err = &ERR_TABLE_DROP_EXISTS;
        let job_type = match object_type {
            ObjectType::Table => {
                fk_check = context.foreign_key_checks();
                for (schema, name) in &objects {
                    if let Some(referred) = crate::foreign_key_build::check_table_has_foreign_key_referred(
                        &catalog, schema, name, &objects, fk_check,
                    ) {
                        return Err(err_foreign_key_cannot_drop_parent(name, &referred).into());
                    }
                }
                if fk_check {
                    objects = order_drop_table_objects_by_foreign_key(&catalog, &objects);
                }
                ActionType::ACTION_DROP_TABLE
            }
            ObjectType::MaterializedView => ActionType::ACTION_DROP_MATERIALIZED_VIEW,
            ObjectType::MaterializedViewLog => ActionType::ACTION_DROP_MATERIALIZED_VIEW_LOG,
            ObjectType::MaterializedViewShadow => ActionType::ACTION_DROP_MATERIALIZED_VIEW_SHADOW,
            ObjectType::View => ActionType::ACTION_DROP_VIEW,
            ObjectType::Sequence => {
                drop_exist_err = &ERR_SEQUENCE_DROP_EXISTS;
                ActionType::ACTION_DROP_SEQUENCE
            }
        };
        let mut not_exist_tables = Vec::new();
        for (schema_name, name) in &objects {
            let Some((schema, table)) = catalog.table_info_by_name(schema_name, name) else {
                not_exist_tables.push(format!("{schema_name}.{name}"));
                continue;
            };
            let wrong_object = |kind: &str| {
                tidb_dbterror::ERR_WRONG_OBJECT.gen_with_stack_by_args(&[
                    schema_name.as_str().into(),
                    name.as_str().into(),
                    kind.into(),
                ])
            };
            let (job, lower_name) = {
                let table = table.read();
                rename_table::check_table_mode_is_normal(&table)?;
                // Protect important system tables from being dropped by a
                // mistake.
                tidb_ddl_build::table_lifecycle::check_undroppable_table(schema_name, name)?;
                match object_type {
                    ObjectType::View if !table.is_view() => return Err(wrong_object("VIEW").into()),
                    ObjectType::Sequence if !table.is_sequence() => {
                        let error = wrong_object("SEQUENCE");
                        if !if_exists {
                            return Err(error.into());
                        }
                        context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
                        continue;
                    }
                    ObjectType::View | ObjectType::Sequence => {}
                    _ if !table.is_base_table() => {
                        not_exist_tables.push(format!("{schema_name}.{name}"));
                        continue;
                    }
                    _ => {
                        if object_type == ObjectType::MaterializedViewShadow && table.materialized_view_shadow.is_none()
                        {
                            return Err(wrong_object("MATERIALIZED VIEW SHADOW TABLE").into());
                        }
                        if object_type == ObjectType::Table {
                            materialized_view::check_table_materialized_view_constraints(&table, "DROP TABLE")?;
                            tidb_failpoint::inject_call(
                                "github.com/pingcap/tidb/pkg/ddl/afterCheckDropTableMaterializedViewConstraints",
                                &mut table.id.clone(),
                            );
                        }
                        if tidb_config::config_tree::config::check_table_before_drop()
                            && table.temp_table_type == tidb_model::TempTableType::NONE
                        {
                            admin_check_table_before_drop(self.store.sess_pool(), schema_name, name)?;
                        }
                        check_not_cached(&table, "Drop Table")?;
                    }
                }
                let schema = schema.read();
                let mut job = session_job(context, job_type);
                job.schema_id = schema.id;
                job.table_id = table.id;
                job.schema_name = schema.name.lowercase().into();
                job.schema_state = schema.state;
                job.table_name = table.name.lowercase().into();
                job.involving_schema_info = GoSharedSlice::from_vec(build_drop_table_involving_schema_info(
                    &catalog,
                    schema.name.lowercase(),
                    &table,
                )?);
                (job, table.name.lowercase().to_owned())
            };
            let args = tidb_model::DropTableArgs {
                // The owner may ignore a self-reference, but it must not
                // assume that later objects in this statement have already
                // been dropped.
                identifiers: vec![ident_of(schema_name, name)].into(),
                fk_check,
                ..tidb_model::DropTableArgs::default()
            };
            match self.do_ddl_job2(job, JobArgsValue::DropTable(Some(GoShared::new(args)))) {
                Err(ExecutorError::Job(error))
                    if error.equal(&ERR_DATABASE_NOT_EXISTS) || error.equal(&ERR_TABLE_NOT_EXISTS) =>
                {
                    not_exist_tables.push(format!("{schema_name}.{name}"));
                    continue;
                }
                result => result?,
            }
            tidb_failpoint::inject_call(
                "github.com/pingcap/tidb/pkg/ddl/afterDropTableObject",
                &mut lower_name.clone(),
            );
        }
        if !not_exist_tables.is_empty() && !if_exists {
            return Err(drop_exist_err.fast_gen_by_args(&[not_exist_tables.join(",").into()]).into());
        }
        for table in not_exist_tables {
            context.append_sql_warn(crate::real_tikv_ddl::ddl_note(drop_exist_err.fast_gen_by_args(&[table.into()])));
        }
        Ok(())
    }

    /// Go `executor.DropSchema`.
    pub(crate) fn drop_schema(&mut self, name: &str, if_exists: bool) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let not_exists = || {
            if if_exists {
                return Ok(());
            }
            Err(ERR_DATABASE_DROP_EXISTS.gen_with_stack_by_args(&[name.into()]).into())
        };
        let Some(schema) = catalog.schema_by_name(name) else {
            return not_exists();
        };
        let fk_check = self.context.foreign_key_checks();
        let job = {
            let schema = schema.read();
            let lower = schema.name.lowercase();
            if tidb_ddl_build::ddl_executor::is_system_schema_in_next_gen(lower) {
                return Err(tidb_dbterror::ERR_FORBIDDEN_DDL
                    .fast_gen_by_args(&[format!("Drop '{lower}' database").into()])
                    .into());
            }
            check_database_has_foreign_key_referred(&catalog, &schema, fk_check)?;
            let mut job = session_job(self.context, ActionType::ACTION_DROP_SCHEMA);
            job.schema_id = schema.id;
            job.schema_name = lower.into();
            job.schema_state = schema.state;
            job.involving_schema_info = involving_schema(lower, None);
            job
        };
        let args = tidb_model::DropSchemaArgs {
            fk_check: GoField::new(fk_check),
            ..tidb_model::DropSchemaArgs::default()
        };
        match self.do_ddl_job2(job, JobArgsValue::DropSchema(Some(GoShared::new(args)))) {
            // The owner answers a database another job dropped with
            // `ErrDatabaseDropExists` (`checkSchemaExistAndCancelNotExistJob`).
            Err(ExecutorError::Job(error))
                if error.equal(&ERR_DATABASE_NOT_EXISTS) || error.equal(&ERR_DATABASE_DROP_EXISTS) =>
            {
                not_exists()
            }
            result => result,
        }
    }
}

/// Go `adminCheckTableBeforeDrop`: a build that sets `CheckTableBeforeDrop`
/// checks each table it drops.
fn admin_check_table_before_drop(
    sess_pool: Option<Arc<tidb_ddl_session::DynPool>>,
    schema: &str,
    table: &str,
) -> Result<(), MysqlError> {
    tidb_ddl_logutil::ddl_logger().warn(
        "admin check table before drop",
        &[tidb_log::Field::string("database", schema), tidb_log::Field::string("table", table)],
    );
    let unknown = |error: tidb_ddl_session::Error| MysqlError::unknown(error.to_string());
    let pool = sess_pool.ok_or_else(|| MysqlError::unknown("the DDL session pool has no sessions"))?;
    let session = pool.get().map_err(unknown)?;
    // Some features (e.g. partial index) don't support admin check with
    // `tidb_enable_fast_table_check = OFF`, so it is temporarily enabled in
    // the internal DDL session and restored afterward.
    let set_fast_table_check = |value: &str| {
        let mut previous = Ok(String::new());
        session.with_session_vars(&mut |vars| {
            previous = vars
                .set_system_var_with_old_state_as_ret(tidb_vardef::tidb_vars::TIDB_FAST_CHECK_TABLE, value.to_owned());
        });
        previous
    };
    let checked = set_fast_table_check("ON").and_then(|previous| {
        let checked = tidb_ddl_session::Session::new(Arc::clone(&session)).execute(
            &tidb_gocontext::Context::background(),
            "admin check table %n.%n",
            "admin_check_table_before_drop",
            &[schema.into(), table.into()],
        );
        set_fast_table_check(&previous)?;
        Ok(checked)
    });
    match checked {
        Ok(checked) => {
            pool.put(session);
            checked.map(|_| ()).map_err(|error| MysqlError::of_cause(error.as_ref()))
        }
        Err(error) => {
            tidb_ddl_logutil::ddl_logger().warn(
                "discard internal session because tidb_enable_fast_table_check change failed",
                &[tidb_logutil::zap_error(error.to_string())],
            );
            pool.destroy(session);
            Err(MysqlError::from(error))
        }
    }
}

/// Go `orderDropTableObjectsByForeignKey`: orders children before their
/// referenced parents. Each table is dropped by an independent DDL job, so
/// this prevents a referring child from being renamed between an earlier
/// parent job and its own later job. Cycles retain their input order and are
/// rejected by the owner-side foreign-key check unless foreign_key_checks is
/// disabled.
pub(crate) fn order_drop_table_objects_by_foreign_key(
    catalog: &SessionExtendedInfoSchema,
    objects: &[(String, String)],
) -> Vec<(String, String)> {
    let key = |schema: &str, table: &str| (tidb_hack::go_to_lower(schema), tidb_hack::go_to_lower(table));
    let object_index: std::collections::HashMap<(String, String), usize> = objects
        .iter()
        .enumerate()
        .map(|(i, (schema, table))| (key(schema, table), i))
        .collect();

    let mut children = vec![Vec::new(); objects.len()];
    let mut indegree = vec![0usize; objects.len()];
    let mut edges = std::collections::HashSet::new();
    for (child_idx, (schema, table)) in objects.iter().enumerate() {
        let Some((_, child_table)) = catalog.table_info_by_name(schema, table) else {
            continue;
        };
        for fk in child_table.read().foreign_keys.iter_deref() {
            let fk = fk.read();
            if fk.version < tidb_model::table::FK_VERSION1 {
                continue;
            }
            let parent_schema = if fk.ref_schema.lowercase().is_empty() {
                tidb_hack::go_to_lower(schema)
            } else {
                fk.ref_schema.lowercase().to_owned()
            };
            let Some(&parent_idx) = object_index.get(&(parent_schema, fk.ref_table.lowercase().to_owned())) else {
                continue;
            };
            if child_idx == parent_idx || !edges.insert((child_idx, parent_idx)) {
                continue;
            }
            children[child_idx].push(parent_idx);
            indegree[parent_idx] += 1;
        }
    }

    let mut ordered = Vec::with_capacity(objects.len());
    let mut processed = vec![false; objects.len()];
    while ordered.len() < objects.len() {
        let Some(selected) = (0..objects.len()).find(|&i| !processed[i] && indegree[i] == 0) else {
            ordered.extend(
                objects
                    .iter()
                    .zip(&processed)
                    .filter(|(_, processed)| !**processed)
                    .map(|(object, _)| object.clone()),
            );
            break;
        };
        processed[selected] = true;
        ordered.push(objects[selected].clone());
        for &parent_idx in &children[selected] {
            indegree[parent_idx] -= 1;
        }
    }
    ordered
}

/// Go master `buildDropTableInvolvingSchemaInfo`: the dropped object, the
/// base table of a log, and for a materialized view each existing base table
/// with that base's log when the log lists the view.
pub(crate) fn build_drop_table_involving_schema_info(
    catalog: &SessionExtendedInfoSchema,
    schema_name: &str,
    table_info: &TableInfo,
) -> Result<Vec<tidb_model::InvolvingSchemaInfo>, DdlPlanError> {
    let involving_of = |name: &str| tidb_model::InvolvingSchemaInfo {
        database: schema_name.to_owned().into(),
        table: name.to_owned().into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    };
    let mut involving_schemas = vec![involving_of(table_info.name.lowercase())];
    if let Some(mlog) = &table_info.materialized_view_log {
        if let Some(base_tbl) = catalog.table_info_by_id(mlog.read().base_table_id) {
            involving_schemas.push(involving_of(base_tbl.read().name.lowercase()));
        }
    }
    if let Some(mview) = &table_info.materialized_view {
        let base_table_ids: Vec<i64> = mview.read().base_table_ids.iter().copied().collect();
        for base_table_id in base_table_ids {
            let Some(base_tbl) = catalog.table_info_by_id(base_table_id) else {
                continue;
            };
            let base_tbl = base_tbl.read();
            involving_schemas.push(involving_of(base_tbl.name.lowercase()));
            let mlog_id = base_tbl.materialized_view_base.as_ref().map_or(0, |info| info.read().mlog_id);
            if mlog_id == 0 {
                continue;
            }
            let Some(mlog_tbl) = catalog.table_info_by_id(mlog_id) else {
                return Err(DdlPlanError::from(
                    tidb_infoschema::err_table_not_exists(schema_name, &format!("(Table ID {mlog_id})")),
                ));
            };
            let mlog_tbl = mlog_tbl.read();
            let dependent = match &mlog_tbl.materialized_view_log {
                Some(info) if info.read().base_table_id == base_table_id => {
                    info.read().dependent_mview_ids.iter().any(|&id| id == table_info.id)
                }
                _ => {
                    return Err(DdlPlanError::from(tidb_dbterror::ERR_INVALID_DDL_JOB.gen_with_stack_by_args(&[
                        "drop materialized view: invalid materialized view log metadata".into(),
                    ])));
                }
            };
            if dependent {
                involving_schemas.push(involving_of(mlog_tbl.name.lowercase()));
            }
        }
    }
    Ok(involving_schemas)
}

/// Go `ErrForeignKeyCannotDropParent` (3730): `table` (as the statement or
/// the schema names it) is cited by `referred`.
pub(super) fn err_foreign_key_cannot_drop_parent(
    table: &str,
    referred: &tidb_model::table::ReferredFKInfo,
) -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_FOREIGN_KEY_CANNOT_DROP_PARENT,
        format!(
            "Cannot drop table '{table}' referenced by a foreign key constraint '{}' on table '{}'.",
            referred.child_fk_name.original(),
            referred.child_table.original()
        ),
    )
}

/// Go `checkDatabaseHasForeignKeyReferred`: no table of `database` is cited
/// by a key from outside it. Off when `fk_check` is.
pub(super) fn check_database_has_foreign_key_referred(
    catalog: &SessionExtendedInfoSchema,
    database: &tidb_model::DBInfo,
    fk_check: bool,
) -> Result<(), DdlPlanError> {
    if !fk_check {
        return Ok(());
    }
    let schema_name = database.name.original().to_owned();
    // Go `is.SchemaSimpleTableInfos`: names only, no table loads under V2.
    let tables: Vec<(String, String)> = catalog
        .schema_simple_table_infos(&schema_name)
        .into_iter()
        .map(|table| (schema_name.clone(), table.table_name.original().to_owned()))
        .collect();
    for (_, table_name) in &tables {
        if let Some(referred) = crate::foreign_key_build::check_table_has_foreign_key_referred(
            catalog,
            &schema_name,
            table_name,
            &tables,
            true,
        ) {
            return Err(err_foreign_key_cannot_drop_parent(table_name, &referred));
        }
    }
    Ok(())
}
