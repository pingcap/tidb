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

//! ADD COLUMN as Go runs it: the executor's `AddColumn` builds the column and
//! queues a job, and the owner's `onAddColumn` appends it with a fresh id and
//! steps it through delete-only, write-only and write-reorganization before
//! moving it to its position and publishing it. Cancelled, it rolls back
//! through `onDropColumn` (`rollingbackAddColumn`).

use super::add_index::action_step;
use super::table::{finish_table_job, job_args, update_version_and_table_info};
use super::executor_alter::{Executor, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;
use tidb_model::Ident;

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.AddColumn`; `built_type` is the type of a column that is
    /// not written as SQL.
    pub(super) fn add_column(
        &mut self,
        ident: &Ident,
        if_not_exists: bool,
        column: &tidb_ast::ColumnDef,
        built_type: Option<&FieldType>,
        position: &tidb_ast::ColumnPosition,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        tidb_failpoint::inject_call_ref::<AfterGetSchemaAndTableByIdent>(
            "github.com/pingcap/tidb/pkg/ddl/afterGetSchemaAndTableByIdent",
            |f| f(self.context),
        );
        let (job, added) = {
            let stored = table.read();
            check_add_column_too_many_columns(public_column_count(&stored) + 1)?;
            let Some(mut added) = check_and_create_new_column(
                &stored,
                ident,
                column,
                built_type,
                position,
                if_not_exists,
                self.context,
            )?
            else {
                return Ok(());
            };
            let bdr_role = self
                .snapshot()?
                .get(&key::bdr_role_kv_key())
                .map_err(DdlPlanError::from)?
                .unwrap_or_default();
            crate::cluster_bdr::admit_add_column(&bdr_role, ident.schema.original(), &column.options)?;
            // Go `columnDefToCol(ctx, len(t.Cols()), ...)`: the owner allocates
            // the id and moves the column.
            added.id = 0;
            added.offset = public_column_count(&stored) as i64;
            added.state = SchemaState::NONE;
            let mut job = self.table_job(ActionType::ACTION_ADD_COLUMN, &schema, &stored);
            let involving = super::materialized_view::materialized_view_log_involving_schema_info(
                &*self.info_schema()?,
                ident.schema.lowercase(),
                &stored,
            );
            if !involving.is_empty() {
                job.involving_schema_info = GoSharedSlice::from_vec(involving);
            }
            (job, added)
        };
        self.do_ddl_job2(
            job,
            JobArgsValue::TableColumn(Some(GoShared::new(tidb_model::TableColumnArgs {
                col: Some(GoShared::new(added)),
                pos: Some(GoShared::new(tidb_ast::JobColumnPosition::from_statement(position))),
                ignore_existence_err: if_not_exists,
                ..tidb_model::TableColumnArgs::default()
            }))),
        )
    }
}

/// What Go `checkAddColumn` found: the table, the column already appended
/// by an earlier step (if any), the column from the arguments and where it
/// goes.
struct AddColumnTarget {
    info: TableInfo,
    column: Option<GoShared<tidb_model::ColumnInfo>>,
    args: GoShared<tidb_model::TableColumnArgs>,
    position: tidb_ast::ColumnPosition,
}

/// Go `ErrColumnExists`.
fn column_exists(name: &str) -> DdlPlanError {
    DdlPlanError::from(
        tidb_dbterror::CLASS_SCHEMA
            .new_std(tidb_errno::errcode::ErrDupFieldName)
            .gen_with_stack_by_args(&[FormatArg::from(name)]),
    )
}

/// Go `checkAddColumn`. `Ok(Err((if_not_exists, error)))` when a public
/// column of that name already exists (the job is cancelled).
fn check_add_column(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<Result<AddColumnTarget, (bool, DdlPlanError)>, DdlPlanError> {
    let info = checked_job_table(txn, active, true)?.read().clone();
    let args = job_args(active, tidb_model::get_table_column_args)?;
    let (name, if_not_exists, position) = {
        let args = args.read();
        (
            args.col_name(),
            args.ignore_existence_err,
            args.pos
                .as_ref()
                .map(|position| position.read().to_statement())
                .unwrap_or(tidb_ast::ColumnPosition::Default),
        )
    };
    let column = tidb_model::column::find_column_info(&info.columns, name.lowercase());
    if column
        .as_ref()
        .is_some_and(|column| column.read().state == SchemaState::PUBLIC)
    {
        active.job.state = JobState::CANCELLED;
        return Ok(Err((if_not_exists, column_exists(name.original()))));
    }
    // Go `CheckAfterPositionExists`, answered as `ErrColumnExists`.
    if let tidb_ast::ColumnPosition::After(anchor) = &position {
        let anchor = anchor.last().map(|name| name.as_str()).unwrap_or_default();
        if tidb_model::column::find_column_info(&info.columns, anchor).is_none() {
            active.job.state = JobState::CANCELLED;
            return Err(column_exists(name.original()));
        }
    }
    Ok(Ok(AddColumnTarget {
        info,
        column,
        args,
        position,
    }))
}

/// Go `checkUnsupportedCharsetForTiFlash`.
pub(super) fn check_unsupported_charset_for_tiflash(
    info: &TableInfo,
    column: &tidb_model::ColumnInfo,
) -> Result<(), DdlPlanError> {
    if info.tiflash_replica.is_none() {
        return Ok(());
    }
    let charset = column.field_type.charset_name();
    if matches!(charset, "utf8" | "utf8mb4" | "ascii" | "latin1" | "binary") {
        return Ok(());
    }
    Err(coded_refusal(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMN,
        format!(
            "unsupported add column '{}' when altering '{}' with TiFlash replicas and {} encoding",
            column.name.original(),
            info.name.original(),
            charset
        ),
    ))
}

/// Go `refreshMLogAddedColumnFromBase`: a column added to a materialized
/// view log takes its base column's current type until it is public.
fn refresh_mlog_added_column_from_base(
    txn: &mut JobTxn<'_>,
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    mlog: &TableInfo,
    column: Option<&GoShared<tidb_model::ColumnInfo>>,
    args: &GoShared<tidb_model::TableColumnArgs>,
) -> Result<(), DdlPlanError> {
    let (Some(log), Some(from_args)) = (&mlog.materialized_view_log, args.read().col.clone()) else {
        return Ok(());
    };
    if column.is_some_and(|column| {
        !matches!(column.read().state, SchemaState::NONE | SchemaState::DELETE_ONLY | SchemaState::WRITE_ONLY)
    }) {
        return Ok(());
    }
    let base_id = log.read().base_table_id;
    let meta = txn.meta();
    // Go `t.GetTable`: nil without an error when the table key is absent.
    let base = meta
        .table(active.job.schema_id, base_id)
        .map_err(|error| job_meta_error(&meta, error))?;
    let Some(base) = base else {
        return Err(DdlPlanError::from(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[
            "ALTER MATERIALIZED VIEW LOG with invalid base table metadata".into(),
        ])));
    };
    let name = from_args.read().name.clone();
    let base_column = tidb_model::column::find_column_info(&base.columns, name.lowercase())
        .filter(|column| column.read().state == SchemaState::PUBLIC);
    let Some(base_column) = base_column else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_COLUMN_NOT_EXISTS
                .gen_with_stack_by_args(&[name.original().into(), base.name.original().into()]),
        ));
    };
    from_args.write().field_type =
        tidb_ddl_build::materialized_view::mlog_added_column_field_type(&base_column.read());
    Ok(())
}

/// Go master `(*worker).acquireMLogBaseMVRefreshLock`: ADD COLUMN on a
/// materialized view's own log takes the view's refresh advisory lock.
/// "Internal refresh sessions do not participate in MDL. Exclude refreshes
/// that could still write with the old MLog columns or skip logging updates
/// to newly tracked columns. The scheduler releases the lock after the whole
/// job, including multi-schema sub-jobs, rollback and schema
/// synchronization."
fn acquire_mlog_base_mv_refresh_lock(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &TableInfo,
    worker: &DdlStepWorker,
) -> Result<(), DdlPlanError> {
    let Some(log) = &info.materialized_view_log else {
        return Ok(());
    };
    let base_id = log.read().base_table_id;
    let base = super::materialized_view::get_table_info(txn, base_id, active.job.schema_id)?;
    if base.materialized_view.is_none() {
        return Ok(());
    }
    let lock_name = tidb_mviewutil::refresh_advisory_lock_name(active.job.schema_id, base.id);
    match worker.get_advisory_lock(&lock_name, 1) {
        Ok(()) => Ok(()),
        Err(tidb_sessionctx::advisory_lock_state::AdvisoryLockError::Timeout) => {
            let error = DdlPlanError::from(tidb_exeerrors::ERR_MV_ADVISORY_LOCK_CONFLICT.fast_gen_by_args(&[format!(
                "cannot alter materialized view log on {}.{}: materialized view refresh is running, please retry later",
                active.job.schema_name,
                base.name.original()
            )
            .into()]));
            if is_unstarted_mlog_add_column_job(&active.job, info) {
                // "A new job must not retain its DDL scheduling claim while an
                // OOP refresh holds the lock and waits for its cutover DDL. A
                // resumed job with existing schema changes must finish or roll
                // them back."
                return Err(cancel_ddl_job(active, error));
            }
            Err(error)
        }
        Err(error) => Err(DdlPlanError::plain_refusal(error.to_string())),
    }
}

/// Go master `isUnstartedMLogAddColumnJob`: "A StateNone proxy may follow an
/// already-started column sub-job. Its non-public columns persist across
/// pauses and owner changes."
fn is_unstarted_mlog_add_column_job(job: &tidb_model::Job, info: &TableInfo) -> bool {
    job.schema_state == SchemaState::NONE
        && info.columns.iter_deref().all(|column| column.read().state == SchemaState::PUBLIC)
}

/// Go master `isMLogAddColumnRefreshLockWait`: "Refresh lock contention is an
/// expected wait for an already-started MLog ADD COLUMN, including its
/// multi-schema parent."
pub(crate) fn is_mlog_add_column_refresh_lock_wait(job: &tidb_model::Job, error: &DdlPlanError) -> bool {
    job.is_running()
        && matches!(job.type_, ActionType::ACTION_ADD_COLUMN | ActionType::ACTION_MULTI_SCHEMA_CHANGE)
        && error.equal(&tidb_exeerrors::ERR_MV_ADVISORY_LOCK_CONFLICT)
}

/// Go `onAddColumn`.
pub(super) fn on_add_column(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
    worker: &DdlStepWorker,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.is_rollingback() {
        return drop_column::on_drop_column(txn, catalog, active, start_ts);
    }
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/errorBeforeDecodeArgs").is_some_and(|val| val.bool()) {
        return Err(DdlPlanError::plain_refusal("occur an error before decode args"));
    }
    let AddColumnTarget {
        mut info,
        column,
        args,
        position,
    } = match check_add_column(txn, active)? {
        Ok(target) => target,
        Err((true, error)) => {
            // Go: IF NOT EXISTS turns the error into the job's warning
            // (`toTError(err)`: its message, not its class prefix).
            active.job.warning = Some(GoShared::new(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrDupFieldName)
                    .generate(error.to_sql_error().message),
            ));
            active.job.state = JobState::DONE;
            return Ok(PersistedDdlActionStep {
                write: job_only_write(active.job.id, Vec::new()),
                update_raw_args: true,
                run_error: None,
                reorg: None,
            });
        }
        Err((false, error)) => return Err(error),
    };
    acquire_mlog_base_mv_refresh_lock(txn, active, &info, worker)?;
    refresh_mlog_added_column_from_base(txn, active, &info, column.as_ref(), &args)
        .map_err(|error| cancel_ddl_job(active, error))?;
    let column = match column {
        Some(column) => column,
        None => {
            // Go `InitAndAddColumnToTable`, mutating the arguments' column
            // the job re-encodes.
            let added =
                args.read().col.clone().ok_or_else(|| {
                    DdlPlanError::Encode("ADD COLUMN job has no column".to_owned())
                })?;
            if info.materialized_view_log.is_some() {
                tidb_ddl_build::materialized_view::set_mlog_added_column_origin_default(&mut added.write())
                    .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
            }
            {
                let mut added = added.write();
                info.max_column_id += 1;
                added.id = info.max_column_id;
                added.state = SchemaState::NONE;
                added.offset = info.columns.len() as i64;
            }
            // Go appends the arguments' own pointer, so the re-encoded
            // arguments carry the column's id and state too.
            info.columns.push_handle_go(Some(added.clone()));
            tidb_ddl_logutil::ddl_logger().info(
                "run add column job",
                &[
                    tidb_log::Field::string("job", active.job.to_string()),
                    tidb_log::Field::new(
                        "columnInfo",
                        tidb_log::Value::Reflect(serde_json::to_string(&*added.read()).unwrap_or_default()),
                    ),
                ],
            );
            check_add_column_too_many_columns(info.columns.len())
                .map_err(|error| cancel_ddl_job(active, error))?;
            check_unsupported_charset_for_tiflash(&info, &added.read())
                .map_err(|error| cancel_ddl_job(active, error))?;
            added
        }
    };
    let database_id = active.job.schema_id;
    let original_state = column.read().state;
    let next = match original_state {
        SchemaState::NONE => SchemaState::DELETE_ONLY,
        SchemaState::DELETE_ONLY => SchemaState::WRITE_ONLY,
        SchemaState::WRITE_ONLY => SchemaState::WRITE_REORGANIZATION,
        SchemaState::WRITE_REORGANIZATION => SchemaState::PUBLIC,
        state => {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                    FormatArg::from("column"),
                    schema_state_arg(state),
                ]),
            ))
        }
    };
    if next == SchemaState::PUBLIC {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/onAddColumnStateWriteReorg", &mut ());
        // Go `LocateOffsetToMove` then `MoveColumnInfo`.
        let offset = usize::try_from(column.read().offset).unwrap_or(0);
        let destination = locate_offset_to_move(offset, &position, &info)?;
        info.move_column_info(offset as isize, destination as isize);
    }
    column.write().state = next;
    if next == SchemaState::PUBLIC {
        tidb_ddl_build::materialized_view::sync_mlog_columns_after_add_column(&mut info);
    }
    // Go `updateVersionAndTableInfoWithCheck` on the first and last steps.
    if matches!(next, SchemaState::DELETE_ONLY | SchemaState::PUBLIC) {
        check_table_info_or_cancel(active, &mut info)?;
    }
    let write = update_version_and_table_info(txn, active, database_id, &mut info, true, start_ts)?;
    if next != SchemaState::PUBLIC {
        active.job.schema_state = next;
        if next == SchemaState::WRITE_REORGANIZATION {
            active.job.mark_non_revertible();
        }
        return Ok(action_step(write));
    }
    async_notify_event(
        txn,
        SchemaChangeEvent::add_columns(
            info.clone_like_go(),
            vec![column.read().clone_like_go()],
        ),
        &active.job,
        NO_SUB_JOB,
    )?;
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `rollingbackAddColumn`: before the column exists the job is
/// cancelled; afterwards it turns delete-only and rolls back as a drop.
pub(super) fn rollingback_add_column(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let AddColumnTarget { mut info, column, .. } =
        check_add_column(txn, active)?.map_err(|(_, error)| error)?;
    let Some(column) = column else {
        return Err(cancelled_ddl_job(active));
    };
    let original_state = column.read().state;
    column.write().state = SchemaState::DELETE_ONLY;
    active.job.schema_state = SchemaState::DELETE_ONLY;
    let name = column.read().name.clone();
    tidb_model::fill_roll_back_args_for_add_column(
        &mut active.job,
        tidb_model::TableColumnArgs {
            col: Some(GoShared::new(tidb_model::ColumnInfo {
                name,
                ..tidb_model::ColumnInfo::default()
            })),
            ..tidb_model::TableColumnArgs::default()
        },
    );
    let database_id = active.job.schema_id;
    let write = update_version_and_table_info(txn,
        active,
        database_id,
        &mut info,
        original_state != SchemaState::DELETE_ONLY,
        start_ts,
    )?;
    active.job.state = JobState::ROLLINGBACK;
    Ok(PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: Some(DdlPlanError::from(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB
                .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        )),
        reorg: None,
    })
}

/// Go `checkAndCreateNewColumn` and `CheckAfterPositionExists`. `None` when
/// the column exists and `if_not_exists` notes so.
#[allow(clippy::too_many_arguments)]
fn check_and_create_new_column(
    info: &TableInfo,
    ident: &tidb_model::Ident,
    column: &tidb_ast::ColumnDef,
    built_type: Option<&tidb_datatype::FieldType>,
    position: &tidb_ast::ColumnPosition,
    if_not_exists: bool,
    context: &dyn DdlSessionContext,
) -> Result<Option<tidb_model::ColumnInfo>, DdlPlanError> {
    let schema = ident.schema.original();
    check_unsupported_column_constraint(column, schema, ident.name.original())?;
    // Go `table.FindCol`: `strings.EqualFold(col.Name.O, name)`, so `s`
    // finds an existing `ſ` here although CREATE TABLE keys by `.L`.
    if info.columns.iter_deref().any(|candidate| {
        tidb_hack::GoCaseCompare::go_equal_fold(candidate.read().name.original(), &column.name)
    }) {
        let error = tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
            .gen_with_stack_by_args(&[column.name.clone().into()]);
        if if_not_exists {
            context.append_sql_warn(crate::real_tikv_ddl::ddl_note(error));
            return Ok(None);
        }
        return Err(error.into());
    }
    tidb_ddl_build::check_too_long_identifier(&column.name)
        .map_err(DdlPlanError::from_mysql_error)?;
    // An admission refusal already carries Go's own error number (8200 for
    // `ErrUnsupportedDDLOperation`); wrapping it as an encode failure both
    // flattened that to the generic 1105 and prefixed the client's message
    // with "catalog encode failed", which names an internal step the
    // statement never reached.
    let appended = info.columns.len();
    let destination = locate_offset_to_move(appended, position, info)?;
    // Go `checkDependedColExist`: a generated column reads only visible
    // columns.
    let generated_namespace = info
        .columns
        .iter_deref()
        .map(|column| column.read().clone_like_go())
        .filter(|column| !column.hidden)
        .collect::<Vec<_>>();
    let added = tidb_ddl_build::table_info_build::build_added_column(
        schema,
        info.name.original(),
        column,
        built_type,
        &info.charset,
        &info.collate,
        &context.metabuild_context(),
        context.enable_check_constraint(),
        &generated_namespace,
    )
    .map_err(DdlPlanError::Admission)?;
    // Go `verifyColumnGenerationSingle`: a generated column it reads must
    // come before the new column's position.
    if added.is_generated()
        && info.columns.iter_deref().any(|existing| {
            let existing = existing.read();
            existing.is_generated()
                && usize::try_from(existing.offset).is_ok_and(|offset| offset >= destination)
                && added.dependences.contains(existing.name.lowercase())
        })
    {
        return Err(coded_refusal(
            &tidb_dbterror::ERR_GENERATED_COLUMN_NON_PRIOR,
            "Generated column can refer only to generated columns defined prior to it.",
        ));
    }
    add_column::check_unsupported_charset_for_tiflash(info, &added)?;
    Ok(Some(added))
}

/// Go `checkUnsupportedColumnConstraint`: the column options ADD COLUMN
/// refuses, checked before the column's name.
fn check_unsupported_column_constraint(
    column: &tidb_ast::ColumnDef,
    schema: &str,
    table: &str,
) -> Result<(), DdlPlanError> {
    for option in &column.options {
        let constraint = match option {
            tidb_ast::ColumnOption::AutoIncrement => "AUTO_INCREMENT",
            tidb_ast::ColumnOption::InlineKey(key) => match key.kind {
                tidb_ast::InlineKeyKind::Primary { .. } => "PRIMARY KEY",
                tidb_ast::InlineKeyKind::Unique => "UNIQUE KEY",
            },
            tidb_ast::ColumnOption::AutoRandom(_) => {
                // `ErrInvalidAutoRandom.GenWithStackByArgs(AutoRandomAlterAddColumn)`.
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_INVALID_AUTO_RANDOM,
                    format!(
                        "Invalid auto random: unsupported add column '{}' constraint AUTO_RANDOM when altering '{schema}.{table}'",
                        column.name
                    ),
                ));
            }
            _ => continue,
        };
        return Err(coded_refusal(
            &tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMN,
            format!(
                "unsupported add column '{}' constraint {constraint} when altering '{schema}.{table}'",
                column.name
            ),
        ));
    }
    Ok(())
}
