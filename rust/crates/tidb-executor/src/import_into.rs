//! Go `pkg/executor/import_into.go`: `ImportIntoExec` (`IMPORT INTO`, from
//! files through DXF or a standalone task, or from a SELECT through a local
//! backend) and `ImportIntoActionExec` (`CANCEL IMPORT JOB`), and the
//! `ShowExec` rows of `SHOW IMPORT JOBS` / `SHOW IMPORT GROUPS`
//! (`fetchShowImportJobs`, `fetchShowImportGroups`, `FillOneImportJobInfo`).

use tidb_datatype::Datum;
use tidb_dxf_importinto::runtime_info::RuntimeInfo;
use tidb_executor_importer::job::{self as importer_job, JobInfo};
use tidb_executor_importer::precheck::PrecheckSession;
use tidb_executor_importer::{ASTArgs, ImportSessionInfo, LoadDataController, Plan as ImportPlan};
use tidb_gocontext::Context;

use crate::StmtOutput;
use tidb_driver_error::DriverError;

/// A failure of `tidb_dxf_importinto`, as the statement's error.
fn import_error(error: &tidb_dxf_importinto::Error) -> DriverError {
    if let Some(terror) = error.downcast_ref::<tidb_terror::TerrorError>() {
        return DriverError::from(terror.clone());
    }
    if let Some(mysql) = error.downcast_ref::<tidb_terror::MysqlError>() {
        return DriverError::from(mysql.clone());
    }
    DriverError::from(tidb_terror::MysqlError::unknown(error.to_string()))
}

fn other(error: impl std::fmt::Display) -> DriverError {
    DriverError::from(tidb_terror::MysqlError::unknown(error.to_string()))
}

/// Go `taskManager.WithNewSession(func(se) { ... })`, keeping the
/// closure's own error.
fn with_task_manager_session<T>(
    f: impl FnOnce(&dyn tidb_dxf_storage::SessionContext) -> Result<T, DriverError>,
) -> Result<T, DriverError> {
    let manager = tidb_dxf_storage::get_task_manager().map_err(other)?;
    let mut f = Some(f);
    let mut out: Option<Result<T, DriverError>> = None;
    let result = manager.with_new_session(&mut |se| {
        let f = f.take().expect("WithNewSession runs its closure once");
        let r = f(se);
        let failed = r.as_ref().err().map(ToString::to_string);
        out = Some(r);
        failed.map_or(Ok(()), |text| Err(tidb_dxf_storage::StorageError::Other(text)))
    });
    match out {
        Some(r) => r,
        None => Err(other(result.err().map_or_else(String::new, |e| e.to_string()))),
    }
}

/// Go `timeutil.ZoneName`.
fn zone_name(zone: &tidb_datatype::SessionTimeZone) -> String {
    let (name, offset) = zone.dag_zone();
    if !name.is_empty() {
        return name;
    }
    let (sign, offset) = if offset < 0 { ('-', -offset) } else { ('+', offset) };
    let (hours, minutes, seconds) = (offset / 3600, offset % 3600 / 60, offset % 60);
    if seconds != 0 {
        format!("{sign}{hours:02}:{minutes:02}:{seconds:02}")
    } else {
        format!("{sign}{hours:02}:{minutes:02}")
    }
}

/// Go `convertToMySQLTime`: a DATETIME at second precision in `zone`.
fn to_mysql_time(t: chrono::DateTime<chrono::FixedOffset>, zone: &tidb_datatype::SessionTimeZone) -> Datum {
    use chrono::Timelike;
    let t = t.with_nanosecond(0).unwrap_or(t).with_timezone(zone);
    tidb_datatype::Time::new(tidb_datatype::core_time_from_datetime(t), tidb_datatype::TimeType::DateTime, 0)
        .map_or(Datum::Null, Datum::Time)
}

fn time_or_null(t: Option<&tidb_datatype::Time>) -> Datum {
    t.filter(|t| !t.is_zero()).map_or(Datum::Null, |t| Datum::Time(*t))
}

/// Go `utils.EncloseName`.
fn enclose_name(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

/// Go `FillOneImportJobInfo`.
pub fn fill_one_import_job_info(
    info: &JobInfo,
    run_info: Option<&RuntimeInfo>,
    zone: &tidb_datatype::SessionTimeZone,
) -> Vec<Datum> {
    let s = |v: &str| Datum::new_string_datum(v.to_owned());
    let mut row = Vec::with_capacity(21);
    row.push(Datum::Int(info.id));
    row.push(if info.group_key.is_empty() { Datum::Null } else { s(&info.group_key) });
    row.push(s(&info.parameters.file_location));
    row.push(s(&format!("{}.{}", enclose_name(&info.table_schema), enclose_name(&info.table_name))));
    row.push(Datum::Int(info.table_id));
    row.push(s(&info.step));
    row.push(s(&info.status));
    row.push(if info.is_source_file_size_unknown() {
        s("N/A")
    } else {
        s(&tidb_config_configtypes::bytes_size(info.source_file_size as f64))
    });
    let summary = info.summary.clone().unwrap_or_default();
    row.push(match run_info {
        Some(ri) => Datum::UInt(ri.import_rows as u64),
        None if info.is_success() => Datum::UInt(summary.imported_rows as u64),
        None => Datum::Null,
    });
    if info.is_success() {
        let mut items = Vec::new();
        if summary.conflict_row_cnt > 0 {
            items.push(format!("{} conflicted rows.", summary.conflict_row_cnt));
        }
        if summary.too_many_conflicts {
            items.push("Too many conflicted rows, checksum skipped.".to_owned());
        }
        row.push(s(&items.join(" ")));
    } else {
        row.push(s(&info.error_message));
    }
    row.push(info.create_time.map_or(Datum::Null, Datum::Time));
    row.push(time_or_null(info.start_time.as_ref()));
    row.push(time_or_null(info.end_time.as_ref()));
    row.push(s(&info.created_by));
    let Some(ri) = run_info else {
        row.push(time_or_null(info.end_time.as_ref()));
        row.extend(std::iter::repeat_n(Datum::Null, 6));
        return row;
    };
    row.push(match ri.update_time {
        Some(t) => to_mysql_time(t, zone),
        None => time_or_null(info.update_time.as_ref()),
    });
    row.push(s(&tidb_dxf::step_2_str(&tidb_dxf::IMPORT_INTO, ri.step)));
    row.push(s(&ri.processed_size()));
    row.push(s(&ri.total_size()));
    row.push(s(&ri.percent()));
    row.push(s(&ri.speed_str()));
    row.push(s(&ri.eta()));
    row
}

/// Go `handleImportJobInfo`: a running job's row carries its task's
/// progress.
fn handle_import_job_info(
    ctx: &Context,
    mut info: JobInfo,
    zone: &tidb_datatype::SessionTimeZone,
) -> Result<Vec<Datum>, DriverError> {
    let mut run_info = None;
    if info.status == importer_job::JOB_STATUS_RUNNING {
        let ri = tidb_dxf_importinto::runtime_info::get_runtime_info_for_job(ctx, info.id)
            .map_err(|e| import_error(&e))?;
        if ri.status == tidb_dxf::TASK_STATE_AWAITING_RESOLUTION {
            info.status = ri.status.to_string();
            info.error_message = ri.error_msg.clone();
        }
        run_info = Some(ri);
    }
    Ok(fill_one_import_job_info(&info, run_info.as_ref(), zone))
}
/// Go `GetTargetNodeCPUCnt`.
fn get_target_node_cpu_cnt(ctx: &Context, from_query: bool, path: &str, enable_dist_task: bool) -> Result<usize, DriverError> {
    if from_query {
        return Ok(tidb_cpu::get_cpu_count());
    }
    let u = tidb_objstore::parse_raw_url(path).map_err(|e| {
        DriverError::from(tidb_exeerrors::ERR_LOAD_DATA_INVALID_URI.gen_with_stack_by_args(&[
            "data source".into(),
            e.to_string().into(),
        ]))
    })?;
    if tidb_objstore::is_local(&u) || !enable_dist_task {
        return Ok(tidb_cpu::get_cpu_count());
    }
    let cnt = tidb_dxf_handle::get_cpu_count_of_node(ctx).map_err(other)?;
    Ok(usize::try_from(cnt).unwrap_or(0))
}

/// Go `ValidateImportIntoColAssignmentsWithEncodeCtx`: a column assignment may
/// only call functions the encoder's evaluation context can serve.
fn validate_import_into_col_assignments_with_encode_ctx(
    sql_mode: i64,
    important_sys_vars: &std::collections::BTreeMap<String, String>,
    assigns: &[tidb_ast::Assignment],
) -> Result<(), DriverError> {
    let exprs = tidb_executor_importer::kv_encode::create_encode_ctx_col_assign_exprs(sql_mode, important_sys_vars, assigns)
        .map_err(|e| other(e.to_string()))?;
    exprs.iter().enumerate().try_for_each(|(idx, expr)| check_expr_with_provided_props(idx, expr))
}

/// Go `checkExprWithProvidedProps` for the encoder's context, which provides
/// no optional property.
fn check_expr_with_provided_props(idx: usize, expr: &tidb_expr::expression::Expression) -> Result<(), DriverError> {
    let tidb_expr::expression::Expression::ScalarFunction(function) = expr else { return Ok(()) };
    if requires_optional_eval_props(function.func_name.lowercase()) {
        return Err(other(format!(
            "FUNCTION {} is not supported in IMPORT INTO column assignment, index {idx}",
            function.func_name.original()
        )));
    }
    function.args.iter().try_for_each(|arg| check_expr_with_provided_props(idx, arg))
}

/// Whether the function's Go signature has a `RequiredOptionalEvalProps` that
/// is not empty.
fn requires_optional_eval_props(func_name: &str) -> bool {
    matches!(
        func_name,
        "validate_password_strength"
            | "embed_text"
            | "found_rows"
            | "current_user"
            | "current_role"
            | "current_resource_group"
            | "user"
            | "session_user"
            | "system_user"
            | "connection_id"
            | "last_insert_id"
            | "row_count"
            | "tidb_is_ddl_owner"
            | "tidb_mvcc_info"
            | "tidb_encode_record_key"
            | "tidb_encode_index_key"
            | "tidb_decode_key"
            | "tidb_decode_sql_digests"
            | "nextval"
            | "lastval"
            | "setval"
            | "sleep"
            | "get_lock"
            | "release_lock"
            | "is_free_lock"
            | "is_used_lock"
            | "release_all_locks"
            | "setvar"
            | "values"
            | "tidb_bounded_staleness"
            | "tidb_current_tso"
    )
}

/// The columns of a planned statement's result schema.
fn plan_columns(
    names: &[tidb_datatype::FieldName],
    schema: &tidb_expr::schema::Schema,
) -> Vec<(String, tidb_datatype::FieldType)> {
    names
        .iter()
        .zip(&schema.columns)
        .map(|(name, column)| {
            (
                name.names.column.original.to_string(),
                column.ret_type.as_deref().map_or_else(|| tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::Varchar), tidb_datatype::FieldType::clone),
            )
        })
        .collect()
}

/// The session reach Go's `ImportIntoExec` takes from its `sctx`.
pub trait ImportIntoSession {
    /// Go `sctx.GetSessionVars().User`: the user and host.
    fn import_identity(&self) -> Option<(String, String)>;
    /// Go `pm.RequestVerification(activeRoles, db, table, "", priv)`.
    fn has_any_scoped_privilege(&self, database: &str, table: &str, mask: u64) -> bool;
    /// Go `sctx.GetSessionVars()`.
    fn import_session_vars(&self) -> &tidb_variable::SessionVars;
    /// Go `sctx.GetSessionVars().StmtCtx`.
    fn import_statement_context(&self) -> tidb_sessionctx::StmtContext;
    /// Go `importer.CaptureQuerySource` over the IMPORT's SELECT `sql`.
    ///
    /// # Errors
    ///
    /// When the SELECT cannot be captured.
    fn capture_query_source(
        &self,
        sql: &str,
        stmt_ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<tidb_executor_importer::query_source::QuerySource, DriverError>;
    /// Go `domain.InfoSchema()`: the latest schema.
    fn refresh_latest_info_schema(&self) -> std::sync::Arc<tidb_infoschema::SessionExtendedInfoSchema>;
    /// The session's planning catalog (its temporary tables overlaid) for `plan`.
    ///
    /// # Errors
    ///
    /// `plan`'s, or the catalog's.
    fn with_planning_catalog<T>(
        &self,
        plan: impl FnOnce(&tidb_infoschema::SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError>;
    /// The statement context's warnings onto the session.
    fn drain_eval_warnings(&mut self, ctx: &tidb_sessionctx::StmtContext);
    /// Go `sctx.(StatsCollector)`.
    fn import_stats_collector(&self) -> Option<&std::sync::Arc<tidb_stats_handle_usage::SessionStatsItem>>;
    /// Go `StatementContext.SetMessage`.
    fn set_statement_message(&mut self, message: String);
    /// Go `sctx.GetSessionVars().SQLKiller`.
    fn sql_killer(&self) -> std::sync::Arc<tidb_sqlkiller::SqlKiller>;
}

/// Go `ImportIntoExec`, `ImportIntoActionExec` and the import `ShowExec`
/// fetches over a session.
pub trait ImportIntoExec: ImportIntoSession {
    /// Go `User.String()`.
    fn import_user(&self) -> String {
        self.import_identity().map_or_else(String::new, |(user, host)| format!("{user}@{host}"))
    }

    /// Go `pm.RequestVerification(..., mysql.SuperPriv)`.
    fn import_has_super_priv(&self) -> bool {
        self.has_any_scoped_privilege("", "", tidb_mysql::privilege::SuperPriv.0)
    }

    /// What Go `NewImportPlanFromInput` reads from the user's session.
    fn import_session_info(&self) -> ImportSessionInfo {
        let system = |name: &str| self.import_session_vars().get_system(name).ok();
        ImportSessionInfo {
            sql_mode: self.import_session_vars().sql_mode().0,
            important_sys_vars: tidb_executor_importer::get_important_sys_vars(system),
            location_id: zone_name(&self.import_session_vars().session_time_zone()),
            distsql_scan_concurrency: system(tidb_vardef::tidb_vars::TIDB_DIST_SQL_SCAN_CONCURRENCY)
                .and_then(|v| v.parse().ok())
                .unwrap_or(tidb_vardef::defaults::DEF_DIST_SQL_SCAN_CONCURRENCY as usize),
            user: self.import_user(),
            keyspace: tidb_config::config_tree::config::get_global_keyspace_name(),
            new_collation: tidb_datatype::new_collation_enabled(),
            max_dist_task_nodes: system(tidb_vardef::tidb_vars::TIDB_MAX_DIST_TASK_NODES),
            cloud_storage_allowed_endpoints: self
                .import_session_vars()
                .get_global(tidb_vardef::tidb_vars::TIDB_CLOUD_STORAGE_ALLOWED_ENDPOINTS)
                .unwrap_or_default(),
            max_node_count_by_stores: tidb_dxf_importinto::import_store().map_or(0, |s| s.max_node_count_by_stores()),
        }
    }

    /// Go `vardef.EnableDistTask.Load()`.
    fn enable_dist_task(&self) -> bool {
        self.import_session_vars()
            .get_global(tidb_vardef::tidb_vars::TIDB_ENABLE_DIST_TASK)
            .map_or(tidb_vardef::defaults::DEF_TIDB_ENABLE_DIST_TASK, |v| v.eq_ignore_ascii_case("ON") || v == "1")
    }

    /// Go `ImportIntoExec.Next`.
    fn import_into_exec(
        &mut self,
        plan: &tidb_planner::common_plans::ImportInto,
        stmt: &tidb_ast::ImportIntoStmt,
    ) -> Result<StmtOutput, DriverError> {
        // Go `ImportIntoExec.Open`: reject new user imports before opening
        // children so maintenance admission does not start query execution
        // or submit tasks.
        if tidb_config_kerneltype::is_next_gen()
            && tidb_config::config_tree::config::get_global_config().maintenance_mode
            && !self.import_session_vars().restricted_sql
        {
            return Err(DriverError::from(tidb_terror::MysqlError::from_terror(
                &tidb_exeerrors::ERR_MAINTENANCE_MODE.gen_with_stack_by_args(&["IMPORT INTO".into()]),
            )));
        }
        let ctx = tidb_dxf_storage::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_IMPORT_INTO);
        self.build_import_into_checks(plan)?;
        let from_select = plan.select_plan.is_some();
        // Go `Next`; an import from a SELECT answers no rows.
        if !from_select {
            self.import_statement_context().set_reading_rows();
        }
        let enable_dist_task = self.enable_dist_task();
        let import_plan = self.new_import_plan(&ctx, plan, stmt)?;
        let table_info = import_plan.table_info.clone().ok_or_else(|| other("import preparation requires target table metadata"))?;
        let new_collate = import_plan.get_use_new_collate_or_default(tidb_datatype::new_collation_enabled());
        let table = tidb_table::table_from_meta::table_from_meta(
            &table_info,
            &tidb_table::table_from_meta::AutoIdSource::Unavailable,
        )?
        .with_new_collation_mode(new_collate);
        let ast_args = ASTArgs::from_import_plan(plan);
        validate_import_into_col_assignments_with_encode_ctx(
            import_plan.sql_mode,
            &import_plan.important_sys_vars,
            &ast_args.column_assignments,
        )?;
        let mut controller = LoadDataController::new(import_plan, table, ast_args)?;
        if from_select {
            // Go `runsQueryOnWorker`: a next-gen kernel runs the SELECT on a
            // DXF worker (`ImportStepQuery`).
            if tidb_config_kerneltype::is_next_gen() {
                self.prepare_query(&ctx, plan, &mut controller)?;
            } else {
                // `import from select` doesn't return rows.
                return self.import_from_select(&ctx, plan, controller);
            }
        }
        let result = self.import_into_with_controller(&ctx, plan, &mut controller, enable_dist_task);
        controller.close();
        result
    }

    /// Go `NewImportPlan`: the import plan of the IMPORT INTO plan `plan`.
    fn new_import_plan(
        &self,
        ctx: &Context,
        plan: &tidb_planner::common_plans::ImportInto,
        stmt: &tidb_ast::ImportIntoStmt,
    ) -> Result<ImportPlan, DriverError> {
        let table_info = plan
            .table
            .table_info
            .as_ref()
            .map(|t| t.read().clone())
            .ok_or_else(|| other("import preparation requires target table metadata"))?;
        let (db_id, db_name) = plan
            .table
            .db_info
            .as_ref()
            .map(|d| {
                let d = d.read();
                (d.id, d.name.lowercase().to_owned())
            })
            .ok_or_else(|| other("import preparation requires target database metadata"))?;
        let cpu = get_target_node_cpu_cnt(ctx, plan.select_plan.is_some(), &plan.path, self.enable_dist_task())?;
        let cluster_id = tidb_dxf_importinto::import_store().ok().and_then(|s| s.cluster_id());
        let cloud_uri = tidb_dxf_importinto::job::get_cloud_storage_uri(cluster_id);
        Ok(ImportPlan::new_import_plan_from_input(
            stmt,
            &db_name,
            db_id,
            table_info,
            &self.import_session_info(),
            cpu,
            &cloud_uri,
        )?)
    }

    /// Go `ImportIntoExec.prepareQuery`: captures the SELECT for the query
    /// step on a DXF worker.
    fn prepare_query(
        &mut self,
        ctx: &Context,
        plan: &tidb_planner::common_plans::ImportInto,
        controller: &mut LoadDataController,
    ) -> Result<(), DriverError> {
        if !self.import_session_vars().in_mview_maintenance {
            return Err(DriverError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
                "IMPORT INTO FROM SELECT outside materialized view maintenance".into(),
            ])));
        }
        if controller.plan.is_local_sort() {
            return Err(DriverError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
                "IMPORT INTO FROM SELECT without global sort storage".into(),
            ])));
        }
        let stmt_ctx = self.import_statement_context();
        let query = self.capture_query_source(&plan.stmt, &stmt_ctx)?;
        controller.init_query_source(ctx, query)
    }

    /// Go `ImportIntoExec.fillQueryInfo`: the affected-row response of
    /// IMPORT FROM SELECT.
    fn fill_query_info(&mut self, ctx: &Context, job_id: i64, task_id: i64) -> Result<StmtOutput, DriverError> {
        let mgr = tidb_dxf_storage::get_dxf_svc_task_mgr().map_err(other)?;
        let finished = mgr.get_task_by_id_with_history(ctx, task_id).map_err(other)?;
        // waitTask also returns when the task is paused.
        if finished.base.state != tidb_dxf::TASK_STATE_SUCCEED {
            return Err(other(format!("import task {task_id} stopped in state {}", finished.base.state)));
        }
        let meta = tidb_dxf_importinto::proto::TaskMeta::from_json(&finished.meta).map_err(|e| import_error(&e))?;
        let imported = meta.summary.imported_rows;
        self.set_statement_message(format!("Records: {imported}, ID: {job_id}"));
        Ok(StmtOutput::Affected(u64::try_from(imported).unwrap_or_default()))
    }

    /// Go `executorBuilder.buildImportInto`'s target checks on the latest
    /// schema (see `planBuilder.buildImportInto` for why): the table exists,
    /// is a base table, and has no materialized view log.
    fn build_import_into_checks(&self, plan: &tidb_planner::common_plans::ImportInto) -> Result<(), DriverError> {
        let table_id = plan.table.table_info.as_ref().map(|t| t.read().id).unwrap_or_default();
        let table = self
            .refresh_latest_info_schema()
            .table_info_by_id(table_id)
            .ok_or_else(|| other(format!("Can not get table {table_id}")))?;
        let table = table.read();
        if !table.is_base_table() {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NON_UPDATABLE_TABLE.gen_with_stack_by_args(&[table.name.original().to_owned().into(), "IMPORT".into()]),
            ));
        }
        if table.materialized_view_base.as_ref().is_some_and(|base| base.read().mlog_id != 0) {
            return Err(DriverError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
                "IMPORT INTO on tables with materialized view log".into(),
            ])));
        }
        Ok(())
    }

    /// Go `ImportIntoExec.Next` after the plan: the prechecks, the task's
    /// submission, the wait, and the statement's answer.
    fn import_into_with_controller(
        &mut self,
        ctx: &Context,
        plan: &tidb_planner::common_plans::ImportInto,
        controller: &mut LoadDataController,
        enable_dist_task: bool,
    ) -> Result<StmtOutput, DriverError> {
        // Go `ShouldUseAsyncPrepare`: a next-gen global-sort import lists
        // its files in the task's prepare stage instead.
        let use_async_prepare = tidb_dxf_importinto::job::should_use_async_prepare(&controller.plan);
        let from_query = controller.plan.query_source.is_some();
        if !from_query && !use_async_prepare {
            controller.init_data_files(ctx)?;
            if tidb_config_kerneltype::is_next_gen() {
                let keyspace = tidb_dxf_importinto::import_store().map_err(|e| import_error(&e))?.keyspace();
                controller.cal_resource_params(ctx, &keyspace)?;
            }
        }
        let store = tidb_dxf_importinto::import_store().map_err(|e| import_error(&e))?;
        // Go `CreateSession(userSctx)`: the prechecks read the system tables
        // with an internal session.
        let etcd = store.etcd().map_err(other)?;
        with_task_manager_session(|se| {
            let conn = se.sql_executor();
            let pre = PrecheckSession { ctx, conn: conn.as_ref(), etcd: etcd.as_deref() };
            if use_async_prepare {
                controller.check_requirements_before_init_data_files(ctx, &pre)?;
            } else {
                controller.check_requirements(ctx, &pre)?;
            }
            // Go `InitTiKVConfigs`.
            controller.plan.is_raft_kv2 =
                tidb_dxf_importinto::job::is_raft_kv2(ctx, se).map_err(|e| import_error(&e))?;
            Ok(())
        })?;
        let (job_id, task) = self.submit_import_task(ctx, plan, controller, enable_dist_task)?;
        if !controller.plan.detached {
            self.wait_import_task(job_id, &task)?;
        }
        if from_query {
            return self.fill_query_info(ctx, job_id, task.id);
        }
        // Go `fillJobInfo`.
        let user = self.import_user();
        let info = with_task_manager_session(|se| {
            importer_job::get_job(ctx, se.sql_executor().as_ref(), job_id, &user, false)
        })?;
        let row = fill_one_import_job_info(&info, None, &self.import_session_vars().session_time_zone());
        Ok(StmtOutput::Rows { columns: plan_columns(&plan.names, &plan.schema), rows: vec![row] })
    }

    /// Go `ImportIntoExec.importFromSelect`: the SELECT's rows are encoded
    /// and ingested on this node through a local backend, without DXF; the
    /// statement answers the imported rows as affected rows.
    fn import_from_select(
        &mut self,
        ctx: &Context,
        plan: &tidb_planner::common_plans::ImportInto,
        mut controller: LoadDataController,
    ) -> Result<StmtOutput, DriverError> {
        // Go `CreateSession(userSctx)`: the prechecks and `InitTiKVConfigs`
        // run on an internal session; Go `store.NewEtcdCli` answers no client
        // for a store without one.
        let etcd = match tidb_dxf_importinto::import_store() {
            Ok(store) => store.etcd().map_err(other)?,
            Err(_) => None,
        };
        with_task_manager_session(|se| {
            let conn = se.sql_executor();
            let pre = PrecheckSession { ctx, conn: conn.as_ref(), etcd: etcd.as_deref() };
            controller.check_requirements(ctx, &pre)?;
            controller.plan.is_raft_kv2 =
                tidb_dxf_importinto::job::is_raft_kv2(ctx, se).map_err(|e| import_error(&e))?;
            Ok(())
        })?;
        if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockImportFromSelectSetupErr").is_some() {
            return Err(other("mock import from select setup error"));
        }
        // Go `NewTableImporter(ctx, e.controller, importID, e.Ctx().GetStore())`.
        let store = tidb_dxf_importinto::import_store().map_err(|e| import_error(&e))?;
        let import_id = uuid::Uuid::new_v4().to_string();
        let table_id = controller.plan.table_info.as_ref().map_or(0, |t| t.id);
        let import_plan = controller.plan.clone();
        let client = store.import_client().map_err(other)?;
        let logger = tidb_logutil::bg_logger();
        logger.info(
            "importing data from select statement",
            &[
                tidb_log::Field::string("import-id", &*import_id),
                tidb_log::Field::new("concurrency", tidb_log::Value::I64(controller.plan.thread_cnt as i64)),
                tidb_log::Field::string("target-table", controller.full_table_name()),
                tidb_log::Field::new("target-table-id", tidb_log::Value::I64(table_id)),
            ],
        );
        let ti = std::sync::Arc::new(
            tidb_executor_importer::table_import::TableImporter::new(ctx, controller, &import_id, client, store.keyspace())
                .map_err(other)?,
        );
        let Some(tidb_planner::common_plans::Plan::Physical(physical)) = plan.select_plan.as_deref() else {
            ti.close();
            return Err(other("IMPORT INTO ... FROM SELECT has no physical SELECT plan"));
        };
        let mut physical = physical.clone();
        let (chunk_tx, chunk_rx) = tidb_goruntime::chan::bounded::<tidb_executor_importer::chunk_process::QueryChunk>(1);
        ti.set_selected_chunk_ch(chunk_rx);
        let (import_ctx, cancel) = Context::with_cancel(ctx);
        let stmt_ctx = self.import_statement_context();
        // Go `cancelDispatch`: a KILL cancels the statement's context, which
        // ends the import of the rows already sent.
        let killer = self.sql_killer();
        let kill = killer.get_kill_event_chan();
        let (stop, stopped) = tidb_goruntime::chan::bounded::<()>(0);
        // Go's errgroup: one goroutine imports, one sends the SELECT's
        // chunks (`sendQueryChunks`); the first error cancels the other.
        let (imported, sent) = tidb_goruntime::thread::scope(|scope| {
            scope.spawn(|| {
                tidb_goruntime::select! {
                    recv(kill) -> _ => cancel.cancel(),
                    recv(stopped) -> _ => {}
                }
            });
            let importer = scope.spawn(|| {
                let result = ti.import_selected_rows(&import_ctx);
                if result.is_err() {
                    cancel.cancel();
                }
                result
            });
            let sent = self.with_planning_catalog(|catalog| {
                let mut source = crate::ImportSelectSource::open(&mut physical, catalog, &stmt_ctx)?;
                let mut row_id = 0i64;
                while let Some(rows) = source.next_chunk()? {
                    let count = rows.len() as i64;
                    let mut chunk = tidb_executor_importer::chunk_process::QueryChunk { rows, row_id_offset: row_id };
                    loop {
                        if let Some(e) = import_ctx.err() {
                            return Err(other(e));
                        }
                        match chunk_tx.send_timeout(chunk, std::time::Duration::from_millis(50)) {
                            Ok(()) => break,
                            Err(tidb_goruntime::chan::SendTimeoutError::Timeout(back)) => chunk = back,
                            Err(tidb_goruntime::chan::SendTimeoutError::Disconnected(_)) => return Err(other("context canceled")),
                        }
                    }
                    row_id += count;
                }
                Ok(())
            });
            if sent.is_err() {
                cancel.cancel();
            }
            drop(chunk_tx);
            let imported = importer.join().unwrap_or_else(|_| Err("import worker panicked".to_owned().into()));
            drop(stop);
            (imported, sent)
        });
        self.drain_eval_warnings(&stmt_ctx);
        let result = match (imported, sent) {
            // The killed statement answers its kill, not the canceled context.
            (Err(_), _) | (_, Err(_)) if killer.get_kill_signal() != tidb_sqlkiller::KillSignal::default() => {
                Err(tidb_memory::KillStop::from_killer(&killer)
                    .map_or_else(|| other("context canceled"), DriverError::from))
            }
            (Err(e), _) => Err(import_error(&e.0)),
            (Ok(_), Err(e)) => Err(e),
            (Ok(imported), Ok(())) => tidb_dxf_importinto::task_executor::post_process_with_new_session(
                ctx,
                &import_plan,
                &imported.max_ids,
                &imported.checksum,
                ti.logger(),
            )
            .map(|()| imported.data_kv_count)
            .map_err(|e| import_error(&e)),
        };
        ti.close();
        let imported_rows = result?;
        // Go `FlushTableStats`: the rows reach `mysql.stats_meta` through
        // the stats collector.
        if let Some(collector) = self.import_stats_collector() {
            if table_id > 0 {
                collector.update(table_id, imported_rows, imported_rows);
            }
        }
        self.set_statement_message(format!("Records: {imported_rows}, ID: {import_id}"));
        Ok(StmtOutput::Affected(u64::try_from(imported_rows).unwrap_or_default()))
    }

    /// Go `ImportIntoExec.submitTask`.
    fn submit_import_task(
        &self,
        ctx: &Context,
        plan: &tidb_planner::common_plans::ImportInto,
        controller: &LoadDataController,
        enable_dist_task: bool,
    ) -> Result<(i64, tidb_dxf::TaskBase), DriverError> {
        let submitted = if controller.plan.data_source_type == "file"
            && tidb_objstore::is_local_path(&controller.plan.path).map_err(|e| {
                DriverError::from(tidb_exeerrors::ERR_LOAD_DATA_INVALID_URI.gen_with_stack_by_args(&[
                    "data source".into(),
                    e.into(),
                ]))
            })? {
            let chunk_map = controller.populate_chunks(ctx).map_err(other)?;
            tidb_dxf_importinto::job::submit_standalone_task(ctx, &controller.plan, &plan.stmt, Some(chunk_map))
        } else if enable_dist_task {
            tidb_dxf_importinto::job::submit_task(ctx, &controller.plan, &plan.stmt)
        } else {
            tidb_dxf_importinto::job::submit_standalone_task(ctx, &controller.plan, &plan.stmt, None)
        };
        submitted.map_err(|e| import_error(&e))
    }

    /// Go `ImportIntoExec.waitTask`: a killed statement cancels the job and
    /// waits for it.
    fn wait_import_task(&self, job_id: i64, task: &tidb_dxf::TaskBase) -> Result<(), DriverError> {
        let (wait_ctx, cancel) = Context::with_cancel(&Context::background());
        let kill = self.sql_killer().get_kill_event_chan();
        let (stop, stopped) = tidb_goruntime::chan::bounded::<()>(0);
        let watcher = tidb_goruntime::go::spawn_os_thread(move || {
            tidb_goruntime::select! {
                recv(kill) -> _ => cancel.cancel(),
                recv(stopped) -> _ => {}
            }
        });
        let result = tidb_dxf_handle::wait_task_done_or_paused(&wait_ctx, task.id);
        drop(stop);
        let _ = watcher.join();
        match result {
            Err(tidb_dxf_handle::HandleError::Context(tidb_gocontext::CtxError::Canceled)) => {
                tidb_dxf_importinto::job::cancel_and_wait_import_job(&Context::background(), job_id)
                    .map_err(|e| import_error(&e))
            }
            Err(tidb_dxf_handle::HandleError::Task(e)) => Err(import_error(&e)),
            Err(e) => Err(other(e)),
            Ok(()) => Ok(()),
        }
    }

    /// Go `ImportIntoActionExec.Next`: CANCEL IMPORT JOB.
    fn cancel_import_job(&self, job_id: i64) -> Result<StmtOutput, DriverError> {
        let ctx = tidb_dxf_storage::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_DIST_TASK);
        let (user, has_super) = (self.import_user(), self.import_has_super_priv());
        // Go `checkPrivilegeAndStatus`.
        let info = with_task_manager_session(|se| {
            importer_job::get_job(&ctx, se.sql_executor().as_ref(), job_id, &user, has_super)
        })?;
        if !info.can_cancel() {
            return Err(DriverError::from(
                tidb_exeerrors::ERR_LOAD_DATA_INVALID_OPERATION.gen_with_stack_by_args(&["CANCEL".into()]),
            ));
        }
        tidb_dxf_importinto::job::cancel_and_wait_import_job(&ctx, job_id).map_err(|e| import_error(&e))?;
        Ok(StmtOutput::Affected(0))
    }

    /// Go `ShowExec.fetchShowImportJobs`.
    fn show_import_jobs_rows(&self, job_id: Option<i64>) -> Result<Vec<Vec<Datum>>, DriverError> {
        let ctx = tidb_dxf_storage::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_DIST_TASK);
        let (user, has_super) = (self.import_user(), self.import_has_super_priv());
        let zone = self.import_session_vars().session_time_zone();
        let infos = with_task_manager_session(|se| {
            let conn = se.sql_executor();
            match job_id {
                Some(id) => importer_job::get_job(&ctx, conn.as_ref(), id, &user, has_super).map(|i| vec![i]),
                None => importer_job::get_all_viewable_jobs(&ctx, conn.as_ref(), &user, has_super),
            }
        })?;
        infos.into_iter().map(|info| handle_import_job_info(&ctx, info, &zone)).collect()
    }

    /// Go `ShowExec.fetchShowImportGroups`.
    fn show_import_groups_rows(&self, group_key: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        let ctx = tidb_dxf_storage::with_internal_source_type(&Context::background(), tidb_kv::INTERNAL_DIST_TASK);
        let (user, has_super) = (self.import_user(), self.import_has_super_priv());
        let zone = self.import_session_vars().session_time_zone();
        let infos = with_task_manager_session(|se| {
            importer_job::get_jobs_by_group_key(&ctx, se.sql_executor().as_ref(), &user, group_key, has_super)
        })?;
        #[derive(Default)]
        struct GroupInfo {
            create_time: Option<tidb_datatype::Time>,
            update_time: Option<tidb_datatype::Time>,
            counts: [i64; 6],
        }
        let mut groups: std::collections::BTreeMap<String, GroupInfo> = std::collections::BTreeMap::new();
        let mut order = Vec::new();
        for info in infos {
            if !groups.contains_key(&info.group_key) {
                order.push(info.group_key.clone());
            }
            let mut update_time = None;
            if info.status == importer_job::JOB_STATUS_RUNNING {
                let ri = tidb_dxf_importinto::runtime_info::get_runtime_info_for_job(&ctx, info.id)
                    .map_err(|e| import_error(&e))?;
                update_time = match ri.update_time {
                    Some(t) => match to_mysql_time(t, &zone) {
                        Datum::Time(t) => Some(t),
                        _ => None,
                    },
                    None => info.update_time.filter(|t| !t.is_zero()),
                };
            }
            let g = groups.entry(info.group_key.clone()).or_default();
            if let Some(ct) = info.create_time.filter(|t| !t.is_zero()) {
                if g.create_time.is_none_or(|c| ct.compare(c).is_lt()) {
                    g.create_time = Some(ct);
                }
            }
            if let Some(ut) = update_time {
                if g.update_time.is_none_or(|u| ut.compare(u).is_gt()) {
                    g.update_time = Some(ut);
                }
            }
            g.counts[0] += 1;
            let slot = match info.status.as_str() {
                "pending" => 1,
                "running" => 2,
                "finished" => 3,
                "failed" => 4,
                "cancelled" => 5,
                _ => continue,
            };
            g.counts[slot] += 1;
        }
        Ok(order
            .into_iter()
            .map(|key| {
                let g = &groups[&key];
                let mut row = vec![Datum::new_string_datum(key.clone())];
                row.extend(g.counts.iter().map(|c| Datum::Int(*c)));
                row.push(time_or_null(g.create_time.as_ref()));
                row.push(time_or_null(g.update_time.as_ref()));
                row
            })
            .collect())
    }
}

impl<T: ImportIntoSession> ImportIntoExec for T {}

#[cfg(test)]
mod tests {
    use super::*;

    /// Go `TestImportIntoValidateColAssignmentsWithEncodeCtx`.
    #[test]
    fn test_import_into_validate_col_assignments_with_encode_ctx() {
        let cases: [(&[&str], Option<&str>); 8] = [
            (&["'x'", "1+@1", "concat('hello', 'world')", "getvar('var1')", "uncompress(compress(@raw))"], None),
            (&["setvar('a', 'b')"], Some("FUNCTION setvar is not supported in IMPORT INTO column assignment, index 0")),
            (&["current_user()"], Some("FUNCTION current_user is not supported in IMPORT INTO column assignment, index 0")),
            (&["current_role()"], Some("FUNCTION current_role is not supported in IMPORT INTO column assignment, index 0")),
            (&["connection_id()"], Some("FUNCTION connection_id is not supported in IMPORT INTO column assignment, index 0")),
            (&["1", "tidb_is_ddl_owner()"], Some("FUNCTION tidb_is_ddl_owner is not supported in IMPORT INTO column assignment, index 1")),
            (&["sleep(1)"], Some("FUNCTION sleep is not supported in IMPORT INTO column assignment, index 0")),
            (&["LAST_INSERT_ID()"], Some("FUNCTION last_insert_id is not supported in IMPORT INTO column assignment, index 0")),
        ];
        for (exprs, error) in cases {
            let assignments: Vec<String> = exprs.iter().map(|e| format!("a = {e}")).collect();
            let sql = format!("import into t set {} from '/a.csv'", assignments.join(", "));
            let tidb_ast::Stmt::Dml(dml) = tidb_parser::parse(&sql).unwrap() else { panic!("{sql}") };
            let tidb_ast::DmlStmt::ImportInto(stmt) = dml.as_ref() else { panic!("{sql}") };
            let got = validate_import_into_col_assignments_with_encode_ctx(0, &Default::default(), &stmt.column_assignments);
            assert_eq!(got.err().map(|e| e.to_mysql_error().message.to_string()).as_deref(), error, "{sql}");
        }
    }
}
