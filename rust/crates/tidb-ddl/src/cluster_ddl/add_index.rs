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

//! ADD INDEX / ADD PRIMARY KEY as Go runs them: a persisted job
//! (`executor.createIndex`), stepped by the owner through
//! `onCreateIndex`'s schema states with a transactional reorganization in
//! `StateWriteReorganization`, and rolled back through `onDropIndex`'s states
//! when the reorganization finds a duplicate (`convertAddIdxJob2RollbackJob`).
//!
//! The reorganization itself is not planned here: a step that needs one
//! answers an [`AddIndexReorg`] request, the owner runs it in its own
//! transactions, and the next plan reads its [`ReorgOutcome`] -- Go's
//! `reorgCtx.doneCh` -- from the job's in-memory schema state.

use super::executor_alter::{Executor, ExecutorResult};
use super::table::{job_args, update_version_and_table_info, update_version_and_table_info_with_check};
use super::*;
use crate::executor::ExecutorStore;
use std::borrow::Cow;
use tidb_ast::{IndexOption, IndexPart};
use tidb_ddl_build::index::{build_index_columns, check_create_global_index, IndexPartSpecification};
use tidb_model::{ColumnarIndexType, Ident};




/// What the owner must reorganize before an ADD INDEX job moves on.
#[derive(Clone, Debug)]
pub struct AddIndexReorg {
    /// The job.
    pub job_id: i64,
    /// Go `job.SchemaName`.
    pub schema_name: tidb_goruntime::GoString,
    /// Go `job.Query`, which the reorganization's workers attach to Top SQL.
    pub query: tidb_goruntime::GoString,
    /// Go `job.Priority`, the priority of the reorganization's reads and writes.
    pub priority: i64,
    /// What to do.
    pub stage: ReorgStageRequest,
    /// The table as the job sees it, the indexes being added among its own.
    pub table: Box<TableInfo>,
    /// The indexes being added (Go's reorg elements).
    pub index_ids: Vec<i64>,
    /// Whether this is the temporary-index merge (`mergingTmpIdx`).
    pub merging: bool,
    /// Every physical table in reorganization order.
    pub physical_ids: Vec<i64>,
    /// Go `ReorgMeta.GetBatchSize`.
    pub batch_size: usize,
    /// Go `ReorgMeta.GetConcurrency`: the backfill workers to run.
    pub concurrency: usize,
    /// Go `ReorgMeta`'s SQL mode and time zone, for decoding rows and
    /// evaluating index expressions.
    pub session_vars: ReorgSessionVars,
    /// The job's row count, where the reorganization's count starts.
    pub row_count: i64,
    /// For a MODIFY COLUMN's row-rewrite stage, the column it rewrites (the
    /// reorganization's element is then the changing column, not an index).
    pub column: Option<ColumnReorgSpec>,
    /// The multi-schema sub-job that asked for it (its proxy's
    /// `MultiSchemaInfo.Seq`), `None` for a job of its own.
    pub sub_job: Option<i32>,
    /// Go `typeCleanUpIndexWorker`: the rows of the dropped partitions in
    /// `physical_ids` have their entries in the global indexes `index_ids`
    /// deleted, instead of an index being added.
    pub clean_up_global_index: bool,
    /// The phase of a partition reorganization this runs (Go
    /// `reorgPartitionDataAndIndex`), `None` for any other job.
    pub partition_phase: Option<PartitionReorgPhase>,
    /// The table's database, whose auto-ID counters a partition copy may
    /// draw a fresh `_tidb_rowid` from.
    pub schema_id: i64,
    /// What the backfill's metrics read of the job.
    pub metric: crate::backfill_metrics::JobMetricInfo,
}

impl AddIndexReorg {
    /// What every reorganization of `job` takes from it: `stage` over `table`,
    /// covering no index, column or physical table yet.
    pub(crate) fn of_job(job: &Job, stage: ReorgStageRequest, table: TableInfo) -> Self {
        Self {
            job_id: job.id,
            schema_name: job.schema_name.clone(),
            query: job.query.clone(),
            priority: job.priority,
            stage,
            table: Box::new(table),
            index_ids: Vec::new(),
            merging: false,
            physical_ids: Vec::new(),
            batch_size: job_batch_size(job, &tidb_vardef::snapshot::current()),
            concurrency: job_concurrency(job, &tidb_vardef::snapshot::current()),
            session_vars: ReorgSessionVars::of_job(job),
            row_count: job.row_count,
            column: None,
            sub_job: reorg_sub_job(job),
            clean_up_global_index: false,
            partition_phase: None,
            schema_id: job.schema_id,
            metric: crate::backfill_metrics::JobMetricInfo::of(job),
        }
    }
}

/// Go `reorgPartitionDataAndIndex`'s phases, in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartitionReorgPhase {
    /// The dropping partitions' rows copied into the adding ones (the
    /// reorganization's column element).
    CopyRows,
    /// Every index built on the adding partitions.
    AddingIndexes,
    /// The new global indexes filled from the partitions the job leaves
    /// untouched.
    UntouchedGlobalIndexes,
}

/// What a MODIFY COLUMN's row rewrite reorganizes: Go's column element.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColumnReorgSpec {
    /// The column being changed.
    pub old_column_id: i64,
    /// The temporary column the rows get, the reorganization's element.
    pub changing_column_id: i64,
}

/// A data check a step asks the owner to run outside the job's
/// transaction, as Go's owner runs `checkModifyColumnData` through its
/// session (Go `ExecRestrictedSQL`).
#[derive(Clone, Debug)]
pub struct ColumnDataCheck {
    /// The database's name.
    pub schema: String,
    /// The table as the job sees it.
    pub table: Box<TableInfo>,
    /// The column whose rows are checked.
    pub old_column_id: i64,
    /// The type the rows must fit.
    pub new_column: Box<tidb_model::ColumnInfo>,
    /// Go `checkValueRange`: whether the values must fit the new type, or
    /// only be non-NULL.
    pub check_value_range: bool,
}

/// The phase of the reorganization the owner runs.
#[derive(Clone, Debug)]
pub enum ReorgStageRequest {
    /// Go `getReorgInfo` with `SnapshotVer == 0`: take a fresh version,
    /// find the first physical table's range (or check the work can be
    /// skipped) and persist the reorg handle.
    Init,
    /// Go `runReorgJob`: resume from the persisted handle.
    Run(ReorgHandle),
    /// Go `checkModifyColumnData`.
    Check(ColumnDataCheck),
    /// Go `checkForeignKeyConstrain`: the child's existing rows against the
    /// parent, answered as a check.
    CheckForeignKey(Box<super::ForeignKeyCheck>),
    /// Go `checkExchangePartitionRecordValidation`: the standalone table's
    /// rows against the exchanged partition, answered as a check.
    CheckExchangePartition(Box<super::ExchangePartitionValidation>),
    /// Go master `buildCreateMaterializedViewData`: a new materialized
    /// view's initial rows, answered with the build's read TS.
    BuildMaterializedView(Box<super::materialized_view::MViewBuild>),
}

/// One `mysql.tidb_ddl_reorg` row.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReorgHandle {
    /// `ele_id`.
    pub element_id: i64,
    /// `ele_type`.
    pub element_type: Vec<u8>,
    /// `start_key`.
    pub start_key: Vec<u8>,
    /// `end_key`.
    pub end_key: Vec<u8>,
    /// `physical_id`.
    pub physical_id: i64,
}

/// What the owner's reorganization came to.
#[derive(Clone, Debug)]
pub struct ReorgOutcome {
    /// The job it ran for.
    pub job_id: i64,
    /// Whether it was the temporary-index merge.
    pub merging: bool,
    /// The column it rewrote, for a MODIFY COLUMN's row rewrite.
    pub column: Option<ColumnReorgSpec>,
    /// The multi-schema sub-job it ran for (see [`AddIndexReorg::sub_job`]).
    pub sub_job: Option<i32>,
    /// The partition reorganization phase it ran (see
    /// [`AddIndexReorg::partition_phase`]).
    pub partition_phase: Option<PartitionReorgPhase>,
    /// The job's row count the request started from, which a phase that
    /// only initialized or skipped carries on to the next.
    pub row_count: i64,
    /// A row rewrite's warnings (Go `backfillTaskContext.warnings`): each
    /// code's first warning and its count.
    pub warnings: Vec<(u16, String, i64)>,
    /// The result.
    pub result: ReorgResult,
}

impl ReorgOutcome {
    /// What the job's row check found, if the owner ran one.
    pub(super) fn checked(
        outcome: Option<&Self>,
        job_id: i64,
    ) -> Option<Option<tidb_terror::MysqlError>> {
        match outcome {
            Some(Self { job_id: checked, result: ReorgResult::Checked(found), .. }) if *checked == job_id => {
                Some(found.clone())
            }
            _ => None,
        }
    }
}

/// See [`ReorgOutcome`].
#[derive(Clone, Debug)]
pub enum ReorgResult {
    /// The handle was persisted at this snapshot version.
    Initialized(u64),
    /// The table (or the temporary index) holds nothing: Go's
    /// `checkIfTableReorgWorkCanSkip`.
    Skipped,
    /// The reorganization finished; the job's row count is now this (Go's
    /// `reorgCtx` count, which starts from the job's).
    Done(i64),
    /// Go `ErrWaitReorgTimeout`: still running after the owner's wait; the
    /// job records this row count and resumes from the handle.
    Progress(i64),
    /// Go `executeDistTask`: DXF paused for storage disk full; persist the
    /// system pause before the owning multi-schema job promotes its proxy.
    AutoPaused {
        /// The paused DXF task.
        task_id: i64,
        /// The error the task paused on.
        error: Option<std::sync::Arc<dyn std::error::Error + Send + Sync>>,
    },
    /// It failed with this error, having counted this many rows.
    /// Each job answers it as its Go caller of `runReorgJob` does.
    Failed {
        /// The error, with the Go identity the job error keeps (`[kv:8025]`).
        error: DdlPlanError,
        /// The job's row count when it failed.
        rows: i64,
    },
    /// It stopped between batches because the job is no longer runnable
    /// (Go `isReorgRunnable`: cancelling or pausing); the handle holds where
    /// it got to.
    Interrupted,
    /// A column check ran: `None` when every row fits, else the error Go's
    /// `checkModifyColumnData` answers (`checked == true`).
    Checked(Option<tidb_terror::MysqlError>),
    /// Go `getReorgInfo` failed: the next step's own error, which
    /// `countForError` counts and nothing turns into a rollback.
    StepError(DdlPlanError),
    /// A materialized view's initial build finished at this read TS (Go
    /// master `setCreateMaterializedViewBuildReadTSInReorgCtx`).
    Built(u64),
}

/// Go `checkIndexNameAndColumns`: the name the job adds and the hidden columns
/// of its expression parts, or `None` where IF NOT EXISTS notes an existing
/// one. Go names every sub-job of an ALTER against the table as it was before
/// the statement.
fn check_index_name_and_columns(
    ctx: &tidb_metabuild::Context,
    stored: &TableInfo,
    statement: &CreateIndexStmt,
    parts: &mut Cow<'_, [IndexPart]>,
    columnar_index_type: ColumnarIndexType,
) -> Result<Option<(CiString, Vec<tidb_model::ColumnInfo>)>, DdlPlanError> {
    let mut index_name = statement.name.clone();
    // Deal with anonymous index.
    if index_name.is_empty() {
        // Go `getAnonymousIndexPrefix`.
        let prefix = match statement.parts.first() {
            Some(tidb_ast::IndexPart::Column { name, .. }) => name.as_str(),
            _ if columnar_index_type == ColumnarIndexType::VECTOR => "vector_index",
            _ => "expression_index",
        };
        let existing = stored
            .indices
            .iter_deref()
            .map(|index| index.read().name.original().to_owned())
            .collect::<Vec<_>>();
        let existing = existing.iter().map(String::as_str).collect::<Vec<_>>();
        index_name = tidb_ddl_build::index::get_name_for_anonymous_index(&existing, prefix, "");
    }
    if let Some(existing) = find_index(stored, &index_name) {
        let error = if existing.read().state != SchemaState::PUBLIC {
            // NOTE: explicit error message. See issue #18363.
            tidb_dbterror::ERR_DUP_KEY_NAME.gen_with_stack(format!(
                "index already exist {index_name}; a background job is trying to add the same index, please check by `ADMIN SHOW DDL JOBS`"
            ))
        } else {
            tidb_dbterror::ERR_DUP_KEY_NAME.gen_with_stack_by_args(&[index_name.into()])
        };
        if !statement.if_not_exists {
            return Err(error.into());
        }
        ctx.append_note(tidb_context::WarnErr::Terror(error));
        return Ok(None);
    }
    tidb_ddl_build::check_too_long_identifier(&index_name)?;
    let index_name = CiString::new(index_name);
    // Build hidden columns if necessary.
    let hidden_cols = if columnar_index_type == ColumnarIndexType::NA {
        tidb_ddl_build::expression_index::build_hidden_column_info_with_check(ctx, parts, &index_name, stored)?
    } else {
        Vec::new()
    };
    check_add_column_too_many_columns(public_column_count(stored) + hidden_cols.len())?;
    Ok(Some((index_name, hidden_cols)))
}

/// Go `ast.ColumnName` of a key part.
fn job_column_name(qualifier: &tidb_ast::NamePath, name: &str) -> Box<tidb_ast::ColumnName> {
    let mut path = qualifier.clone();
    path.push(name);
    Box::new(tidb_ast::ColumnName::from_path(&path))
}

/// Go's `IndexPartSpecification`s of an ADD INDEX job. A columnar index's
/// `Expr` is cleared, since `FuncExpr` carries it as text; an ordinary one's
/// names its hidden column by now.
fn job_index_parts(parts: &[tidb_ast::IndexPart]) -> Vec<tidb_ast::IndexPartSpecification> {
    parts
        .iter()
        .map(|part| match part {
            tidb_ast::IndexPart::Column {
                qualifier,
                name,
                prefix_len,
                desc,
                parsers: _,
            } => tidb_ast::IndexPartSpecification {
                column: Some(job_column_name(qualifier, name)),
                length: prefix_len.unwrap_or(-1),
                desc: *desc,
                expr: None,
            },
            tidb_ast::IndexPart::Expr { desc, .. } => tidb_ast::IndexPartSpecification {
                column: None,
                length: -1,
                desc: *desc,
                expr: None,
            },
        })
        .collect()
}

/// Go `stmt.FullTextIndexPartSpecifications` of a FULLTEXT index job.
fn full_text_job_parts(parts: &[tidb_ast::IndexPart]) -> Vec<tidb_ast::FullTextIndexPartSpecification> {
    parts
        .iter()
        .filter_map(|part| match part {
            tidb_ast::IndexPart::Column {
                qualifier,
                name,
                parsers,
                ..
            } => Some(tidb_ast::FullTextIndexPartSpecification {
                column: Some(job_column_name(qualifier, name)),
                parser_specs: parsers.clone(),
            }),
            tidb_ast::IndexPart::Expr { .. } => None,
        })
        .collect()
}

/// The key parts `BuildIndexInfo` reads back from an ADD INDEX job: a
/// FULLTEXT index's columns with their parsers, and a vector index's part as
/// `FuncExpr` parsed again (Go `onCreateColumnarIndex`).
fn index_parts_of_job(arg: &tidb_model::IndexArg) -> Result<Vec<tidb_ast::IndexPart>, DdlPlanError> {
    let column_part = |column: &tidb_ast::ColumnName, length: i64, desc, parsers| {
        let mut qualifier = column.to_path();
        qualifier.pop();
        tidb_ast::IndexPart::Column {
            qualifier,
            name: column.name.original().to_owned(),
            prefix_len: (length != -1).then_some(length),
            desc,
            parsers,
        }
    };
    if !arg.full_text_index_part_specifications.is_empty() {
        return arg
            .full_text_index_part_specifications
            .iter_deref()
            .map(|part| {
                let part = part.read();
                let column = part.column.as_deref().ok_or_else(|| {
                    DdlPlanError::from(tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX.fast_gen_by_args(&[
                        "fulltext index must specify column names".into(),
                    ]))
                })?;
                Ok(column_part(column, -1, false, part.parser_specs.clone()))
            })
            .collect();
    }
    arg.index_part_specifications
        .iter_deref()
        .map(|part| {
            let part = part.read();
            Ok(match &part.column {
                Some(column) => column_part(column, part.length, part.desc, Vec::new()),
                None => tidb_ast::IndexPart::Expr {
                    expr: tidb_model::generated_expr::parse_expression(&arg.func_expr)
                        .map_err(|error| DdlPlanError::Encode(error.message))?,
                    desc: part.desc,
                },
            })
        })
        .collect()
}

/// Go `buildIndexPresplitOpt`: the index option's `PRE_SPLIT_REGIONS`, its
/// expressions kept as their restored SQL.
fn build_index_presplit_opt(
    opt: Option<&tidb_ast::IndexPreSplitRegions>,
) -> Result<Option<tidb_model::IndexArgSplitOpt>, DdlPlanError> {
    let restore = |exprs: &[tidb_ast::Expr]| -> Vec<String> {
        exprs.iter().map(|expr| expr.restore_with_flags(tidb_parser_format::RestoreFlags::DEFAULT)).collect()
    };
    // Go `ast.SplitOption`: `PRE_SPLIT_REGIONS = n` is `{Num: n}`.
    let (lower, upper, num, value_lists) = match opt {
        None | Some(tidb_ast::IndexPreSplitRegions::Auto) => return Ok(None),
        Some(tidb_ast::IndexPreSplitRegions::Count(num)) => (Vec::new(), Vec::new(), *num, Vec::new()),
        Some(tidb_ast::IndexPreSplitRegions::Boundaries(tidb_ast::SplitOption::By(lists))) => {
            (Vec::new(), Vec::new(), 0, lists.iter().map(|list| restore(list)).collect::<Vec<_>>())
        }
        Some(tidb_ast::IndexPreSplitRegions::Boundaries(tidb_ast::SplitOption::Between { lower, upper, regions })) => {
            (restore(lower), restore(upper), *regions, Vec::new())
        }
    };
    if !value_lists.is_empty() {
        return Ok(Some(tidb_model::IndexArgSplitOpt {
            num,
            value_lists: value_lists.into_iter().map(Into::into).collect::<Vec<_>>().into(),
            ..tidb_model::IndexArgSplitOpt::default()
        }));
    }
    let max_split_region_num = tidb_config::config_tree::config::get_global_config().split_region_max_num as i64;
    if num > max_split_region_num {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(format!(
            "Split index region num exceeded the limit {max_split_region_num}"
        ))));
    } else if num < 1 {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
            "Split index region num should be greater than 0",
        )));
    }
    Ok(Some(tidb_model::IndexArgSplitOpt {
        lower: lower.into(),
        upper: upper.into(),
        num,
        ..tidb_model::IndexArgSplitOpt::default()
    }))
}

/// Go `validateCommentLength(..., &indexOption.Comment, ErrTooLongIndexComment)`:
/// the comment may be truncated when it is too long and `sql_mode` is not
/// strict.
fn validate_index_comment(
    ctx: &tidb_metabuild::Context,
    index_name: &CiString,
    option: &mut IndexOption,
    owner: tidb_ddl_build::CommentOwner,
) -> Result<(), DdlPlanError> {
    option.comment = tidb_ddl_build::validate_comment_length(&option.comment, index_name.original(), owner, ctx)?;
    Ok(())
}

/// Go's `ModifyIndexArgs{IndexArgs: []*IndexArg{arg}, OpType: op}`.
pub(super) fn modify_index_args(arg: tidb_model::IndexArg, op_type: tidb_model::IndexOp) -> JobArgsValue {
    JobArgsValue::ModifyIndex(Some(GoShared::new(tidb_model::ModifyIndexArgs {
        index_args: vec![arg].into(),
        op_type,
        ..tidb_model::ModifyIndexArgs::default()
    })))
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateIndex` / `createIndex`.
    pub(crate) fn create_index(&mut self, statement: &CreateIndexStmt) -> ExecutorResult {
        // Go `checkCreateIndexGrammar` / `checkConstraintGrammar` in the
        // preprocessor.
        let (is_columnar, tp) = tidb_ddl_build::table_info_build::check_index_grammar(
            statement.kind,
            &statement.options,
            &statement.parts,
        )?;
        // Not support Spatial index.
        if statement.kind == tidb_ast::IndexKind::Spatial {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_INDEX_TYPE
                .gen_with_stack("SPATIAL index is not supported")
                .into());
        }
        let (schema, table) = split_name(&statement.table, self.current_db)?;
        let ident = crate::executor::ident_of(&schema, &table);
        if is_columnar {
            return self.create_columnar_index(&ident, statement, tp);
        }
        let unique = statement.kind == tidb_ast::IndexKind::Unique;
        let (schema, table) = self.get_schema_and_table_by_ident(&ident)?;
        let (job, arg) = {
            let stored = table.read();
            let op = if unique { "CREATE UNIQUE INDEX" } else { "CREATE INDEX" };
            super::materialized_view::check_index_operation_materialized_view_constraints(&stored, op, unique)?;
            check_not_cached(&stored, "Create Index")?;

            let ctx = self.context.metabuild_context();
            let mut parts = Cow::Borrowed(statement.parts.as_slice());
            let Some((index_name, mut hidden_cols)) =
                check_index_name_and_columns(&ctx, &stored, statement, &mut parts, ColumnarIndexType::NA)?
            else {
                // It means that there is already an index exists with same name.
                return Ok(());
            };
            let is_hypo = tp == tidb_ast::IndexType::HYPO;
            if !is_hypo {
                check_materialized_view_index_writable_column_constraints(&stored, &hidden_cols)?;
            }

            let tbl_info = self.validation_table(&stored);
            let final_columns = columns_with(tbl_info, &hidden_cols);
            // Check before the job is put to the queue. This check is
            // redundant, but useful: the fail path is particularly fast. For
            // the same reason, decide whether the index is global here.
            let specifications: Vec<_> = parts.iter().map(IndexPartSpecification::from).collect();
            let (index_columns, _) =
                build_index_columns(Some(&ctx), &final_columns, &specifications, ColumnarIndexType::NA)?;
            let mut option = IndexOption {
                tp: tp.0,
                ..IndexOption::from(&statement.options)
            };
            check_create_global_index(
                &mut |warning| ctx.append_warning(warning),
                tbl_info,
                index_name.original(),
                &index_columns.into(),
                unique,
                option.global,
            )?;
            validate_index_comment(&ctx, &index_name, &mut option, tidb_ddl_build::CommentOwner::Index)?;

            let condition = statement.options.condition.as_ref();
            if is_hypo {
                for (i, col) in hidden_cols.iter_mut().enumerate() {
                    col.id = tbl_info.max_column_id + i as i64 + 1;
                    col.offset = (tbl_info.columns.len() + i) as i64;
                    col.state = SchemaState::PUBLIC;
                }
                let mut hypo_tbl_info = tbl_info.clone_like_go();
                hypo_tbl_info.columns = columns_with(tbl_info, &hidden_cols);
                let index_info = tidb_ddl_build::index::build_index_info(
                    Some(&ctx),
                    &hypo_tbl_info,
                    &index_name,
                    false,
                    unique,
                    ColumnarIndexType::NA,
                    &parts,
                    Some(&option),
                    condition,
                    SchemaState::PUBLIC,
                )?;
                return Ok(self.context.add_hypo_index(
                    ident.schema.lowercase(),
                    stored.name.lowercase(),
                    index_info,
                    hidden_cols,
                )?);
            }

            let pre_split_regions = statement.options.pre_split_regions.as_ref();
            let split_opt = build_index_presplit_opt(pre_split_regions)?;
            let mut job = self.build_add_index_job_without_type_and_args(ActionType::ACTION_ADD_INDEX, &schema, &stored);
            add_ddl_analyze_vars(&mut job, self.context);
            self.init_job_reorg_meta_from_variables(&mut job, &stored)?;

            let condition_string =
                tidb_ddl_build::index::check_and_build_index_condition_string(Some(&ctx), tbl_info, condition)?;
            // A partial index needs a fast reorganization.
            if !condition_string.is_empty()
                && !job.reorg_meta.as_ref().is_some_and(|meta| meta.read().is_fast_reorg)
            {
                return Err(unsupported_partial_index().into());
            }
            // Check if we should warn about missing region split policy.
            check_and_warn_missing_region_split_policy(tbl_info, &index_name, self.context);
            let arg = tidb_model::IndexArg {
                unique,
                index_name,
                index_part_specifications: self.resolve_pre_rename_index_parts(job_index_parts(&parts)).into(),
                index_option: Some(GoShared::new(option)),
                hidden_cols: hidden_cols.into(),
                auto_pre_split: matches!(pre_split_regions, Some(tidb_ast::IndexPreSplitRegions::Auto)),
                split_opt: split_opt.map(GoShared::new),
                condition_string,
                ..tidb_model::IndexArg::default()
            };
            (job, arg)
        };
        let result = self.submit_or_collect(job, modify_index_args(arg, tidb_model::IndexOp::ADD_INDEX));
        // Key exists, but the IF NOT EXISTS flag is true, so we ignore this
        // error. Go passes `false` for a unique index of ALTER TABLE.
        self.ignore_job_error(result, statement.if_not_exists, &tidb_dbterror::ERR_DUP_KEY_NAME)
    }

    /// Go `buildAddIndexJobWithoutTypeAndArgs`.
    fn build_add_index_job_without_type_and_args(&self, action: ActionType, schema: &GoShared<DBInfo>, table: &TableInfo) -> Job {
        let mut job = self.table_job(action, schema, table);
        job.priority = self.context.ddl_reorg_priority();
        let (charset, collate) = self.context.connection_charset_info();
        job.charset = charset.to_owned().into();
        job.collate = collate.to_owned().into();
        job
    }

    /// Go `executor.createColumnarIndex`: the `ActionAddColumnarIndex` job of
    /// a vector, inverted or full-text index.
    fn create_columnar_index(
        &mut self,
        ident: &Ident,
        statement: &CreateIndexStmt,
        tp: tidb_ast::IndexType,
    ) -> ExecutorResult {
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (job, arg) = {
            let stored = table.read();
            super::materialized_view::check_index_operation_materialized_view_constraints(&stored, "CREATE INDEX", false)?;
            let columnar_index_type = tidb_ddl_build::index::columnar_index_type_of(tp)?;
            tidb_ddl_build::table_info_build::check_table_type_for_columnar_index(&stored)?;
            super::alter_table::check_columnar_storage_enabled_for_index(&|name| self.context.get_global_var(name))?;
            let ctx = self.context.metabuild_context();
            let mut parts = Cow::Borrowed(statement.parts.as_slice());
            let Some((index_name, _)) =
                check_index_name_and_columns(&ctx, &stored, statement, &mut parts, columnar_index_type)?
            else {
                // IF NOT EXISTS found the index, so there is nothing to add.
                return Ok(());
            };
            // Do some checks here to fast fail the DDL job.
            let mut option = IndexOption {
                tp: tp.0,
                ..IndexOption::from(&statement.options)
            };
            let columnar = tidb_ddl_build::table_info_build::build_columnar_info_with_check(
                columnar_index_type,
                &parts,
                option.normalized_full_text_parser().as_deref(),
                &stored,
            )?;
            let specification = IndexPartSpecification {
                column: columnar.column.original(),
                length: columnar.length,
            };
            build_index_columns(Some(&ctx), &stored.columns, &[specification], columnar_index_type)?;
            validate_index_comment(&ctx, &index_name, &mut option, tidb_ddl_build::CommentOwner::Table)?;
            let full_text_parts = if columnar_index_type == ColumnarIndexType::FULLTEXT {
                option.fill_legacy_full_text_parser_name();
                full_text_job_parts(&statement.parts)
            } else {
                Vec::new()
            };
            let arg = tidb_model::IndexArg {
                index_name,
                index_part_specifications: job_index_parts(&statement.parts).into(),
                full_text_index_part_specifications: full_text_parts.into(),
                index_option: Some(GoShared::new(option)),
                func_expr: columnar.func_expr,
                is_columnar: true,
                columnar_index_type,
                ..tidb_model::IndexArg::default()
            };
            (self.build_add_index_job_without_type_and_args(ActionType::ACTION_ADD_COLUMNAR_INDEX, &schema, &stored), arg)
        };
        let result = self.do_ddl_job2(job, modify_index_args(arg, tidb_model::IndexOp::ADD_INDEX));
        self.ignore_job_error(result, statement.if_not_exists, &tidb_dbterror::ERR_DUP_KEY_NAME)
    }

    /// Go `executor.CreatePrimaryKey`.
    pub(super) fn create_primary_key(&mut self, ident: &Ident, statement: &CreateIndexStmt) -> ExecutorResult {
        if statement.options.condition.is_some() {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX
                .gen_with_stack_by_args(&["create an primary key with partial index is not supported".into()])
                .into());
        }
        if matches!(
            statement.options.primary_key_tp,
            tidb_ast::PrimaryKeyType::Clustered
        ) {
            return Err(tidb_dbterror::ERR_UNSUPPORTED_MODIFY_PRIMARY_KEY
                .gen_with_stack(
                    "Adding clustered primary key is not supported. Please consider adding NONCLUSTERED primary key instead",
                )
                .into());
        }
        let (_, tp) = tidb_ddl_build::table_info_build::check_index_grammar(
            statement.kind,
            &statement.options,
            &statement.parts,
        )?;
        let (schema, table) = self.get_schema_and_table_by_ident(ident)?;
        let (job, arg) = {
            let stored = table.read();
            super::materialized_view::check_index_operation_materialized_view_constraints(
                &stored,
                "ALTER TABLE ADD PRIMARY KEY",
                true,
            )?;
            // The written name is checked, then every lookup and the job use
            // `mysql.PrimaryKeyName`.
            let index_name = CiString::new(tidb_mysql::consts::PrimaryKeyName);
            tidb_ddl_build::check_too_long_identifier(&statement.name)
                .map_err(|_| tidb_dbterror::ERR_TOO_LONG_IDENT.gen_with_stack_by_args(&[index_name.original().into()]))?;
            if find_index(&stored, index_name.original()).is_some() || stored.pk_is_handle {
                return Err(tidb_infoschema::infoschema_errors::ERR_MULTIPLE_PRI_KEY
                    .gen_with_stack_by_args(&[])
                    .into());
            }
            // A primary key requires the generated column to be stored, but an
            // expression part is implemented as a virtual one.
            if statement.parts.iter().any(|part| matches!(part, IndexPart::Expr { .. })) {
                return Err(tidb_dbterror::ERR_FUNCTIONAL_INDEX_PRIMARY_KEY
                    .gen_with_stack_by_args(&[])
                    .into());
            }
            // Check before the job is put to the queue, as `create_index` does.
            let tbl_info = self.validation_table(&stored);
            let ctx = self.context.metabuild_context();
            let specifications: Vec<_> = statement.parts.iter().map(IndexPartSpecification::from).collect();
            let (index_columns, _) =
                build_index_columns(Some(&ctx), &tbl_info.columns, &specifications, ColumnarIndexType::NA)?;
            tidb_ddl_build::index::check_pk_on_generated_column(tbl_info, &statement.parts)?;
            // The owner's NULL-to-NOT-NULL conversion requires a public
            // column.
            for part in &index_columns {
                let col = tbl_info.columns.get(part.offset as usize).expect("a column of the key");
                let col = col.read();
                if col.id < 0 && col.get_flag() & u64::from(tidb_datatype::FieldTypeFlags::NOT_NULL) == 0 {
                    return Err(tidb_dbterror::ERR_PRIMARY_CANT_HAVE_NULL.gen_with_stack_by_args(&[]).into());
                }
            }
            let mut option = IndexOption {
                tp: tp.0,
                ..IndexOption::from(&statement.options)
            };
            check_create_global_index(
                &mut |warning| ctx.append_warning(warning),
                tbl_info,
                index_name.original(),
                &index_columns.into(),
                true,
                option.global,
            )?;
            validate_index_comment(&ctx, &index_name, &mut option, tidb_ddl_build::CommentOwner::Index)?;
            let pre_split_regions = statement.options.pre_split_regions.as_ref();
            let split_opt = build_index_presplit_opt(pre_split_regions)?;
            let arg = tidb_model::IndexArg {
                unique: true,
                index_name,
                index_part_specifications: job_index_parts(&statement.parts).into(),
                index_option: Some(GoShared::new(option)),
                sql_mode: self.context.sql_mode().0 as u64,
                is_pk: true,
                auto_pre_split: matches!(pre_split_regions, Some(tidb_ast::IndexPreSplitRegions::Auto)),
                split_opt: split_opt.map(GoShared::new),
                ..tidb_model::IndexArg::default()
            };
            let mut job = self.table_job(ActionType::ACTION_ADD_PRIMARY_KEY, &schema, &stored);
            job.priority = self.context.ddl_reorg_priority();
            self.init_job_reorg_meta_from_variables(&mut job, &stored)?;
            (job, arg)
        };
        self.submit_or_collect(job, modify_index_args(arg, tidb_model::IndexOp::ADD_INDEX))
    }
}

/// Go's `finalColumns`: the table's columns with `hidden_cols` appended.
fn columns_with(
    tbl_info: &TableInfo,
    hidden_cols: &[tidb_model::ColumnInfo],
) -> tidb_model::GoSharedPointerSlice<tidb_model::ColumnInfo> {
    let hidden = hidden_cols.iter().map(|column| GoShared::new(column.clone_like_go()));
    tidb_model::GoSharedPointerSlice::from_handles(tbl_info.columns.iter_deref().chain(hidden).map(Some).collect())
}

/// Go `checkMaterializedViewIndexWritableColumnConstraints`.
fn check_materialized_view_index_writable_column_constraints(
    tbl_info: &TableInfo,
    hidden_cols: &[tidb_model::ColumnInfo],
) -> Result<(), DdlPlanError> {
    if tbl_info.materialized_view.is_none() || hidden_cols.is_empty() {
        return Ok(());
    }
    Err(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL
        .gen_with_stack_by_args(&["ADD INDEX on materialized view table that changes writable columns".into()])
        .into())
}

/// Go `checkPartialIndexOnTxnMerge` (455bee4611b): TIMESTAMP comparisons can
/// disagree between backfill and DML sessions in different time zones; NULL
/// predicates are independent of time zones.
fn check_partial_index_on_txn_merge(
    info: &tidb_model::TableInfo,
    indexes: &[GoShared<tidb_model::IndexInfo>],
) -> Result<(), DdlPlanError> {
    for index in indexes {
        let index = index.read();
        if !index.has_condition() {
            continue;
        }
        for column in index.affect_column.iter_deref() {
            let offset = column.read().offset;
            let is_timestamp = info
                .columns
                .iter_deref()
                .nth(usize::try_from(offset).unwrap_or(usize::MAX))
                .is_some_and(|column| column.read().field_type.code() == tidb_datatype::FieldTypeCode::Timestamp);
            if !is_timestamp {
                continue;
            }
            let condition = index.condition_expr().map_err(|error| DdlPlanError::Encode(error.message))?;
            if !matches!(
                condition,
                tidb_ast::Expr::Is { target: tidb_ast::IsTarget::Null | tidb_ast::IsTarget::Unknown, .. }
            ) {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX,
                    "Unsupported add partial index: TIMESTAMP comparisons with transactional backfill are not supported",
                ));
            }
        }
    }
    Ok(())
}

pub(super) fn unsupported_partial_index() -> DdlPlanError {
    coded_refusal(
        &tidb_dbterror::ERR_UNSUPPORTED_ADD_PARTIAL_INDEX,
        "Unsupported add partial index: add partial index without fast reorg is not supported",
    )
}


/// The multi-schema sub-job a reorganization request comes from: its proxy
/// job's sequence.
fn reorg_sub_job(job: &Job) -> Option<i32> {
    job.multi_schema_info.as_ref().map(|info| info.read().seq)
}

use tidb_ddl_build::session_pool::ReorgSessionVars;


pub(crate) fn job_batch_size(job: &Job, vardef: &tidb_vardef::VardefSnapshot) -> usize {
    let defaults = crate::index::reorg_defaults(vardef);
    job.reorg_meta
        .as_ref()
        .map_or(
            tidb_vardef::defaults::DEF_TIDB_DDL_REORG_BATCH_SIZE,
            |meta| meta.read().get_batch_size(defaults),
        )
        .max(1) as usize
}

/// Go `ReorgMeta.GetConcurrency`.
pub(crate) fn job_concurrency(job: &Job, vardef: &tidb_vardef::VardefSnapshot) -> usize {
    let defaults = crate::index::reorg_defaults(vardef);
    job.reorg_meta
        .as_ref()
        .map_or(
            tidb_vardef::defaults::DEF_TIDB_DDL_REORG_WORKER_COUNT,
            |meta| meta.read().get_concurrency(defaults),
        )
        .max(1) as usize
}

pub(crate) use tidb_ddl_build::partition::get_partition_ids;

/// The physical tables a non-global index's entries live under.
pub(crate) fn physical_ids(table: &TableInfo) -> Vec<i64> {
    let partitions = get_partition_ids(table);
    if partitions.is_empty() {
        vec![table.id]
    } else {
        partitions
    }
}

/// The physical IDs a temporary-index merge walks (Go `getReorgInfo` with
/// `mergingTmpIdx` and `getNextPartitionInfo`): a global index's temporary
/// entries are prefixed with the table ID, so any global index starts the
/// merge there; the partitions follow unless every index is global.
fn merge_physical_ids(table: &TableInfo, indexes: &[GoShared<IndexInfo>]) -> Vec<i64> {
    let partitions = get_partition_ids(table);
    if partitions.is_empty() || !indexes.iter().any(|index| index.read().global) {
        return physical_ids(table);
    }
    let mut ids = vec![table.id];
    if !indexes.iter().all(|index| index.read().global) {
        ids.extend(partitions);
    }
    ids
}

/// Go `loadCloudStorageURI`: a distributed reorganization sorts in cloud
/// storage when `tidb_cloud_storage_uri` is set; the owner's job context
/// keeps the URI for the task (`resolve_cloud_storage_uri`).
pub(super) fn load_cloud_storage_uri(job_key: crate::job_ctx::JobKey, job: &Job) {
    let Some(meta) = job.reorg_meta.as_ref() else {
        return;
    };
    let cloud_storage_uri = tidb_dxf_handle::get_cloud_storage_uri(tidb_dxf_handle::cluster_id());
    crate::job_ctx::with_job_ctx(job_key, |jc| jc.cloud_storage_uri = cloud_storage_uri.clone());
    let mut meta = meta.write();
    meta.use_cloud_storage = !cloud_storage_uri.is_empty() && meta.is_dist_reorg;
    drop(meta);
    let mut job = job.clone();
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterLoadCloudStorageURI", &mut job);
}

/// Go `initForReorgIndexes`' first check: a distributed reorg needs fast
/// reorg (`ErrUnsupportedDistTask`).
pub(super) fn check_dist_reorg_is_fast_reorg(job: &Job) -> Result<(), DdlPlanError> {
    if job.reorg_meta.as_ref().is_some_and(|meta| {
        let meta = meta.read();
        meta.is_dist_reorg && !meta.is_fast_reorg
    }) {
        return Err(DdlPlanError::Admission(
            tidb_terror::MysqlError::from_terror(
                &tidb_dbterror::ERR_UNSUPPORTED_DIST_TASK.gen_with_stack_by_args(&[]),
            ),
        ));
    }
    Ok(())
}

/// Go `initForReorgIndexes`' NextGen guard: global sort is the product
/// design for ADD INDEX / MODIFY COLUMN there, and local sort is not
/// supported. `LitInitialized` tells whether the ingest environment exists
/// (without it `pickBackfillType` falls back to a txn-merge backfill, which
/// does not sort locally), and a job that is not a fast reorganization (a
/// system-schema job during upgrade) backfills by txn and does not sort.
pub(super) fn check_next_gen_local_sort(job: &Job) -> Result<(), DdlPlanError> {
    let Some(meta) = job.reorg_meta.as_ref() else {
        return Ok(());
    };
    let (fast_reorg, cloud_storage) = {
        let meta = meta.read();
        (meta.is_fast_reorg, meta.use_cloud_storage)
    };
    if tidb_config_kerneltype::is_next_gen()
        && tidb_ddl_ingest::env::LIT_INITIALIZED.load(std::sync::atomic::Ordering::Acquire)
        && fast_reorg
        && !cloud_storage
    {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_NOT_SUPPORTED_YET
                .gen_with_stack_by_args(&["add index or modify column with local sort".into()]),
        ));
    }
    Ok(())
}

/// Go `pickBackfillType`.
pub(super) fn pick_backfill_type(job: &Job) -> Result<tidb_model::ReorgType, DdlPlanError> {
    let Some(meta) = job.reorg_meta.as_ref() else {
        return Ok(tidb_model::ReorgType::TXN);
    };
    let mut meta = meta.write();
    if meta.reorg_type != tidb_model::ReorgType::NONE {
        // The backfill task has been started.
        // Don't change the backfill type.
        return Ok(meta.reorg_type);
    }
    if !meta.is_fast_reorg {
        meta.reorg_type = tidb_model::ReorgType::TXN;
        return Ok(meta.reorg_type);
    }
    if tidb_ddl_ingest::env::LIT_INITIALIZED.load(std::sync::atomic::Ordering::SeqCst) {
        if !meta.use_cloud_storage {
            let checked = tidb_ddl_ingest::env::lightning_env()
                .map_or(Ok(()), |env| env.disk_root.pre_check_usage());
            if let Err(error) = checked {
                tidb_ddl_logutil::ddl_ingest_logger().info(
                    "ingest backfill is not available",
                    &[tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string()))],
                );
                return Err(ingest_error(error));
            }
        }
        meta.reorg_type = tidb_model::ReorgType::INGEST;
        return Ok(meta.reorg_type);
    }
    // The lightning environment is unavailable, but we can still use the txn-merge backfill.
    tidb_ddl_logutil::ddl_logger().info(
        "fallback to txn-merge backfill process",
        &[tidb_log::Field::new("lightning env initialized", tidb_log::Value::Bool(false))],
    );
    meta.reorg_type = tidb_model::ReorgType::TXN_MERGE;
    Ok(meta.reorg_type)
}

/// An ingest error as the job's error: its MySQL code and text.
fn ingest_error(error: tidb_ddl_ingest::Error) -> DdlPlanError {
    match error {
        tidb_ddl_ingest::Error::Database(error) => {
            DdlPlanError::from_mysql_error(tidb_terror::MysqlError::from_terror(&error))
        }
        error => DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error.to_string())),
    }
}

/// Go `job.ReorgMeta.ReorgTp`, as the backfill picked it.
pub(super) fn job_reorg_type(job: &Job) -> tidb_model::ReorgType {
    job.reorg_meta.as_ref().map_or(tidb_model::ReorgType::NONE, |meta| meta.read().reorg_type)
}

pub(super) fn action_step(write: DdlWrite) -> PersistedDdlActionStep {
    PersistedDdlActionStep {
        write,
        update_raw_args: true,
        run_error: None,
        reorg: None,
    }
}

/// A step that writes the job's arguments and state only.
pub(super) fn waiting_step(job: &Job) -> PersistedDdlActionStep {
    action_step(super::job_only_write(job.id, Vec::new()))
}

pub(super) fn reorg_step(job: &Job, reorg: AddIndexReorg) -> PersistedDdlActionStep {
    PersistedDdlActionStep {
        reorg: Some(reorg),
        ..super::job_control_step(job)
    }
}

/// Go `checkAndBuildIndexInfo`: the index the job adds, built against the
/// table from the job's arguments (and appended with its hidden columns) the
/// first time, found by name afterwards.
fn check_and_build_index_info(
    job: &Job,
    info: &mut TableInfo,
    arg: &tidb_model::IndexArg,
    is_pk: bool,
) -> Result<GoShared<IndexInfo>, DdlPlanError> {
    if let Some(existing) = find_index(info, arg.index_name.original()) {
        if existing.read().state == SchemaState::PUBLIC {
            if is_pk {
                return Err(DdlPlanError::Admission(
                    tidb_terror::MysqlError::from_terror(
                        &tidb_infoschema::infoschema_errors::ERR_MULTIPLE_PRI_KEY
                            .gen_with_stack_by_args(&[]),
                    ),
                ));
            }
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_DUP_KEY_NAME
                    .gen_with_stack(format!("index already exist {}", arg.index_name.original())),
            ));
        }
        return Ok(existing);
    }
    for hidden in arg.hidden_cols.iter_deref() {
        let hidden = hidden.read();
        if info.find_public_column_by_name(hidden.name.lowercase()).is_some() {
            // We already have a column with the same column name.
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_COLUMN_EXISTS
                    .gen_with_stack_by_args(&[hidden.name.original().into()]),
            ));
        }
    }
    // Go `InitAndAddColumnToTable`.
    for hidden in arg.hidden_cols.iter_deref() {
        let mut column = hidden.read().clone_like_go();
        info.max_column_id += 1;
        column.id = info.max_column_id;
        column.offset = info.columns.len() as i64;
        column.state = SchemaState::NONE;
        info.columns.push_go(column);
    }
    check_add_column_too_many_columns(info.columns.len())?;
    let option = arg.index_option.as_ref().map(|option| option.read().clone());
    let mut added = tidb_ddl_build::index::build_index_info(
        None,
        info,
        &arg.index_name,
        is_pk,
        arg.unique,
        arg.columnar_index_type,
        &index_parts_of_job(arg)?,
        option.as_ref(),
        None,
        SchemaState::NONE,
    )?;
    // The condition AST is not marshaled, so restore the predicate before
    // checking whether this index is an implicit primary key.
    if !arg.condition_string.is_empty() {
        added.condition_expr_string.clone_from(&arg.condition_string);
        added.affect_column = tidb_ddl_build::index::build_affect_column(&added, info)?;
    }
    if is_pk {
        tidb_ddl_build::index::check_pk_columns(
            info,
            &index_parts_of_job(arg)?,
            job.multi_schema_info.is_some(),
        )?;
    }
    added.id = allocate_index_id(info);
    let added = GoShared::new(added);
    info.indices.push_handle_go(Some(added.clone()));
    tidb_ddl_build::table_info_build::check_too_many_indexes(info.indices.len())?;
    // Here we need do this check before set state to `DeleteOnly`, because if
    // hidden columns has been set to `DeleteOnly`, the `DeleteOnly` columns
    // are missing when we do this check.
    tidb_ddl_build::table_info_build::check_invisible_index_on_pk(info)?;
    tidb_ddl_logutil::ddl_logger().info(
        "[ddl] run add index job",
        &[
            tidb_log::Field::string("job", job.to_string()),
            tidb_log::Field::new(
                "indexInfo",
                tidb_log::Value::Reflect(serde_json::to_string(&*added.read()).unwrap_or_default()),
            ),
        ],
    );
    Ok(added)
}

/// Go `moveAndUpdateHiddenColumnsToPublic`: the index's hidden columns become
/// public and move to the first non-public position, so `Columns` keeps the
/// `[public..., non-public...]` order every `Cols()` reader relies on -- a
/// column a sibling sub-job is still adding otherwise leaves a hole.
fn move_and_update_hidden_columns_to_public(info: &mut TableInfo, index: &GoShared<IndexInfo>) {
    let parts: Vec<_> = index.read().columns.iter_deref().collect();
    let mut first_non_public = 0;
    for part in parts {
        // Moving a hidden column also changes offsets of later key parts.
        let offset = part.read().offset;
        let column = info.columns.get(offset as usize).expect("an index part names a column");
        if !column.read().hidden || column.read().state == SchemaState::PUBLIC {
            continue;
        }
        while first_non_public < offset
            && info
                .columns
                .get(first_non_public as usize)
                .is_some_and(|column| column.read().state == SchemaState::PUBLIC)
        {
            first_non_public += 1;
        }
        column.write().state = SchemaState::PUBLIC;
        info.move_column_info(offset as isize, first_non_public as isize);
        first_non_public += 1;
    }
}

/// Plans one step of a persisted ADD INDEX / ADD PRIMARY KEY job: Go
/// `onCreateIndex`, and `onDropIndex` once it is rolling back. `outcome` is
/// the reorganization the owner ran since the last step, if any.
pub(super) fn on_create_index(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &super::DdlStepWorker,
    outcome: Option<&ReorgOutcome>,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    if active.job.is_rollingback() {
        return plan_rollback_add_index(txn, active);
    }
    let is_pk = active.job.type_ == ActionType::ACTION_ADD_PRIMARY_KEY;
    let stored = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    if stored.table_cache_status_type != tidb_model::TableCacheStatusType::DISABLE {
        return Err(cancel_ddl_job(
            active,
            coded_refusal(
                &tidb_dbterror::ERR_OPT_ON_CACHE_TABLE,
                "'Create Index' is unsupported on cache tables.",
            ),
        ));
    }
    let args = job_args(active, tidb_model::get_modify_index_args)?;
    let index_args: Vec<tidb_model::IndexArg> = args
        .read()
        .index_args
        .iter_deref()
        .map(|arg| arg.read().clone())
        .collect();
    let mut info = stored.clone_like_go();
    let mut indexes = Vec::with_capacity(index_args.len());
    for arg in &index_args {
        match check_and_build_index_info(&active.job, &mut info, arg, is_pk) {
            Ok(index) => indexes.push(index),
            Err(error) => return Err(cancel_ddl_job(active, error)),
        }
    }
    let original_state = indexes[0].read().state;
    match original_state {
        SchemaState::NONE => {
            // Go `initForReorgIndexes`.
            if let Err(error) = check_dist_reorg_is_fast_reorg(&active.job) {
                return Err(cancel_ddl_job(active, error));
            }
            load_cloud_storage_uri(txn.job_key(active.job.id), &active.job);
            if let Err(error) = check_next_gen_local_sort(&active.job) {
                return Err(cancel_ddl_job(active, error));
            }
            let reorg_type = match pick_backfill_type(&active.job) {
                Ok(reorg_type) => reorg_type,
                Err(error) => return Err(cancel_ddl_job(active, error)),
            };
            // Go 455bee4611b: standalone TiDB backfills a partial index
            // transactionally and merges its temporary index.
            let standalone_txn_merge = tidb_kv::standalone_tidb()
                && active.job.type_ == ActionType::ACTION_ADD_INDEX
                && reorg_type == tidb_model::ReorgType::TXN_MERGE;
            if reorg_type != tidb_model::ReorgType::INGEST && !standalone_txn_merge {
                for index in &indexes {
                    if index.read().has_condition() {
                        return Err(cancel_ddl_job(active, unsupported_partial_index()));
                    }
                }
            }
            if reorg_type == tidb_model::ReorgType::TXN_MERGE {
                if let Err(error) = check_partial_index_on_txn_merge(&info, &indexes) {
                    return Err(cancel_ddl_job(active, error));
                }
            }
            // Only a split waits, so only one needs the step's context.
            let pre_split = if index_args.iter().any(|arg| arg.split_opt.is_some() || arg.auto_pre_split) {
                crate::real_tikv_ddl::add_index_reorg::with_step_ctx(
                    sessions.sess_pool.as_ref(),
                    active.job.id,
                    sessions.check_owner.as_ref(),
                    |ctx| {
                        crate::index_presplit::pre_split_index_regions(
                            ctx,
                            txn.region_store().as_deref(),
                            &info,
                            &indexes,
                            reorg_type,
                            &args.read(),
                            &tidb_ddl_build::session_pool::ReorgSessionVars::of_job(&active.job),
                            crate::pre_split::SPLIT_REGION_TIMEOUT,
                            index_args
                                .iter()
                                .any(|arg| arg.auto_pre_split)
                                .then(|| sessions.sess_pool.auto_pre_split_stats_provider())
                                .flatten()
                                .as_deref(),
                        )
                    },
                )
            } else {
                Ok(())
            };
            if let Err(error) = pre_split {
                // Go: the step of a paused job ends as it is.
                if error.mysql_error_code() == Some(tidb_errno::errcode::ErrPausedDDLJob) {
                    return Ok(waiting_step(&active.job));
                }
                if !crate::real_tikv_ddl::is_retryable_job_error(
                    &error,
                    active.job.error_count,
                    tidb_vardef::ddl_error_count_limit(),
                ) {
                    return Err(cancel_ddl_job(active, error));
                }
                return Err(error);
            }
            for handle in &indexes {
                let mut index = handle.write();
                if reorg_type.need_merge_process() {
                    index.backfill_state = tidb_model::BackfillState::RUNNING;
                }
                index.state = SchemaState::DELETE_ONLY;
                drop(index);
                move_and_update_hidden_columns_to_public(&mut info, handle);
            }
            let write = update_version_and_table_info_with_check(txn, active, &mut info, &mut [], true)?;
            active.job.schema_state = SchemaState::DELETE_ONLY;
            Ok(action_step(write))
        }
        SchemaState::DELETE_ONLY | SchemaState::WRITE_ONLY => {
            let next = if original_state == SchemaState::DELETE_ONLY {
                SchemaState::WRITE_ONLY
            } else {
                SchemaState::WRITE_REORGANIZATION
            };
            for index in &indexes {
                index.write().state = next;
            }
            if is_pk {
                if let Some(rollback) = check_primary_key_not_null(txn, active, sessions, &mut info, &indexes)? {
                    return Ok(rollback);
                }
            }
            if next == SchemaState::WRITE_REORGANIZATION {
                active.job.snapshot_version = 0;
            }
            active.job.schema_state = next;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_REORGANIZATION => plan_write_reorganization(txn, active, info, indexes, outcome, is_pk),
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("index"),
                schema_state_arg(state),
            ]),
        )),
    }
}

/// Go `onCreateColumnarIndex`: one step of an `ActionAddColumnarIndex` job.
/// The columnar replica builds the index; the job walks the schema states and
/// waits on the replica's progress.
pub(super) fn on_create_columnar_index(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &super::recover_table::DdlStepWorker,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // Handle the rolling back job.
    if active.job.is_rollingback() {
        return plan_rollback_add_index(txn, active);
    }
    // Handle normal job.
    let stored = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    tidb_ddl_build::table_info_build::check_table_type_for_columnar_index(&stored)?;
    let args = job_args(active, tidb_model::get_modify_index_args)?;
    let arg = args
        .read()
        .index_args
        .iter_deref()
        .next()
        .map(|arg| arg.read().clone())
        .ok_or_else(|| DdlPlanError::Encode("ADD COLUMNAR INDEX job has no index argument".to_owned()))?;
    let mut info = stored.clone_like_go();
    let index = match check_and_build_index_info(&active.job, &mut info, &arg, false) {
        Ok(index) => index,
        Err(error) => return Err(cancel_ddl_job(active, error)),
    };
    let original_state = index.read().state;
    match original_state {
        SchemaState::NONE | SchemaState::DELETE_ONLY | SchemaState::WRITE_ONLY => {
            // Refused before the first schema change: Columnar Storage may
            // have been turned off since the job was submitted.
            if original_state == SchemaState::NONE {
                let pool = txn.session().pool;
                super::alter_table::check_columnar_storage_enabled_for_index(&|name| pool.get_global_var(name))
                    .map_err(|error| cancel_ddl_job(active, error))?;
            }
            // none -> delete only -> write only -> reorganization
            let next = match original_state {
                SchemaState::NONE => SchemaState::DELETE_ONLY,
                SchemaState::DELETE_ONLY => SchemaState::WRITE_ONLY,
                _ => SchemaState::WRITE_REORGANIZATION,
            };
            index.write().state = next;
            if next == SchemaState::WRITE_REORGANIZATION {
                // Initialize SnapshotVer to 0 for later reorganization check.
                active.job.snapshot_version = 0;
            }
            active.job.schema_state = next;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            Ok(action_step(write))
        }
        SchemaState::WRITE_REORGANIZATION => {
            // reorganization -> public
            let indexes = [index];
            if active.job.is_cancelling() {
                let error = DdlPlanError::from(
                    tidb_dbterror::ERR_CANCELLED_DDL_JOB
                        .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
                );
                return rollback_add_index_step(txn, active, &mut info, &indexes, error);
            }
            // Send sync schema notification to TiFlash.
            if active.job.snapshot_version == 0 {
                tidb_domain_infosync::info_syncer::sync_tiflash_table_schema(info.id)
                    .map_err(DdlPlanError::Encode)?;
                // Go `getValidCurrentVersion`; the step's start timestamp
                // is a version the store has reached.
                active.job.snapshot_version = start_ts;
                return Ok(waiting_step(&active.job));
            }
            // Check the progress of the TiFlash backfill index.
            let index_id = indexes[0].read().id;
            match check_columnar_index_process(txn, &mut active.job, &info, index_id, sessions.check_owner.as_ref()) {
                Ok(true) => {}
                // Go `ErrWaitReorgTimeout`: the job runs this state again.
                Ok(false) => return Ok(waiting_step(&active.job)),
                Err(error) => {
                    if !crate::real_tikv_ddl::is_retryable_job_error(
                        &error,
                        active.job.error_count,
                        tidb_vardef::ddl_error_count_limit(),
                    ) {
                        tidb_ddl_logutil::ddl_logger().warn(
                            "run add columnar index job failed, convert job to rollback",
                            &[
                                tidb_log::Field::string("job", active.job.to_string()),
                                tidb_logutil::zap_error(&error),
                            ],
                        );
                        return rollback_add_index_step(txn, active, &mut info, &indexes, error);
                    }
                    return Err(error);
                }
            }
            indexes[0].write().state = SchemaState::PUBLIC;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            let index_args = vec![tidb_model::IndexArg { index_id, ..tidb_model::IndexArg::default() }];
            tidb_ddl_logutil::ddl_logger().info(
                "[ddl] run add columnar index job done",
                &[
                    tidb_log::Field::new("ver", tidb_log::Value::I64(write.schema_version)),
                    tidb_log::Field::string("charset", active.job.charset.to_utf8_lossy_go()),
                    tidb_log::Field::string("collation", active.job.collate.to_utf8_lossy_go()),
                ],
            );
            Ok(finish_add_index(active, write, &info, index_args))
        }
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("index"),
                schema_state_arg(state),
            ]),
        )),
    }
}

/// The last step of an ADD INDEX job: the finished arguments, which history
/// and the delete range read, and the job's end.
fn finish_add_index(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    write: DdlWrite,
    info: &TableInfo,
    index_args: Vec<tidb_model::IndexArg>,
) -> PersistedDdlActionStep {
    active.job.fill_finished_args(Some(GoShared::new(tidb_model::ModifyIndexArgs {
        index_args: index_args.into(),
        partition_ids: get_partition_ids(info).into(),
        op_type: tidb_model::IndexOp::ADD_INDEX,
    })));
    active.job.finish_table_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        write.schema_version,
        Some(GoShared::new(info.clone())),
    );
    action_step(write)
}

/// Go `convertAddIdxJob2RollbackJob` as the job's step.
fn rollback_add_index_step(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
    indexes: &[GoShared<IndexInfo>],
    error: DdlPlanError,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let (write, error) = convert_add_index_to_rollback(txn, active, info, indexes, error)?;
    Ok(PersistedDdlActionStep { run_error: Some(error), ..action_step(write) })
}

/// Go `checkColumnarIndexProcess`: polls the replica's build for one
/// 500 ms tick. `Ok(false)` is Go's `ErrWaitReorgTimeout`, the tick spent
/// with the build unfinished; the job's `RowCount` follows the rows indexed.
fn check_columnar_index_process(
    txn: &JobTxn<'_>,
    job: &mut Job,
    table: &TableInfo,
    index_id: i64,
    check_owner: &dyn Fn() -> Result<(), String>,
) -> Result<bool, DdlPlanError> {
    let wait_timeout = std::time::Duration::from_millis(500);
    let started = std::time::Instant::now();
    let mut not_added_row_cnt = -1;
    while started.elapsed() < wait_timeout {
        check_owner().map_err(|_| DdlPlanError::from(tidb_dbterror::ERR_NOT_OWNER.clone()))?;
        let (is_done, not_added_index_cnt, added_index_cnt) = check_columnar_index_process_once(txn, table, index_id)?;
        not_added_row_cnt = not_added_index_cnt;
        job.row_count = added_index_cnt;
        if is_done {
            return Ok(true);
        }
    }
    let int = |name, value| tidb_log::Field::new(name, tidb_log::Value::I64(value));
    let index_name = table.find_index_by_id(index_id).map(|index| index.read().name.original().to_owned());
    tidb_ddl_logutil::ddl_logger().info(
        "index backfill state running, check columnar index process",
        &[
            tidb_log::Field::string("job", job.to_string()),
            tidb_log::Field::string("index name", index_name.unwrap_or_default()),
            int("index ID", index_id),
            tidb_log::Field::duration("wait time", wait_timeout),
            int("total added row count", job.row_count),
            int("not added row count", not_added_row_cnt),
        ],
    );
    Ok(false)
}

/// Go `checkColumnarIndexProcessFromTiKV` checks the backfill process of a
/// columnar index from TiKV.
pub(crate) fn check_columnar_index_process_from_tikv(table: &TableInfo, index_id: i64) -> Result<bool, DdlPlanError> {
    use tidb_domain_infosync::info_syncer;
    let Some(index) = table.find_index_by_id(index_id) else {
        return Err(DdlPlanError::Encode(format!("could not find indexInfo by {index_id}")));
    };
    let columnar_index_type = index.read().get_columnar_index_type();
    if columnar_index_type == tidb_model::ColumnarIndexType::NA {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_UNSUPPORTED_ADD_COLUMNAR_INDEX
                .gen_with_stack_by_args(&["Columnar does not support index types.".into()]),
        ));
    }
    let tikv_stats = info_syncer::get_tiflash_stores_stat().map_err(DdlPlanError::Encode)?;
    let tikv_stores: Vec<_> = tikv_stats
        .stores
        .into_iter()
        .filter(|store| !tidb_util_engine::is_tiflash_http_resp(&store.store))
        .collect();
    let progress =
        info_syncer::calculate_columnar_index_progress(table.id, index_id, columnar_index_type, &tikv_stores)
            .map_err(DdlPlanError::Encode)?;
    Ok(progress >= 1.0)
}

/// Go `checkColumnarIndexProcessOnce`: whether the build is done, and the
/// rows not yet and already indexed.
fn check_columnar_index_process_once(
    txn: &JobTxn<'_>,
    table: &TableInfo,
    index_id: i64,
) -> Result<(bool, i64, i64), DdlPlanError> {
    let table_id = table.id;
    #[cfg(feature = "failpoints")]
    if let Some(val) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/MockCheckColumnarIndexProcess").map(|val| val.int()) {
        return match val {
            val if val < 0 => Err(DdlPlanError::from(
                tidb_dbterror::ERR_TI_FLASH_BACKFILL_INDEX.fast_gen_by_args(&["mock a check error".into()]),
            )),
            0 => Ok((false, 0, 0)),
            val => Ok((true, 0, val)),
        };
    }

    let cse = &tidb_config::config_tree::config::get_global_config().cse;
    // If columnar store is enabled, Go checks the columnar index process
    // from TiKV (`CalculateColumnarIndexProgress`).
    let done = !cse.is_columnar_store_enabled() || check_columnar_index_process_from_tikv(table, index_id)?;
    // If TiFlash is not enabled, we return the result directly.
    if !cse.is_tiflash_enabled() {
        return Ok((done, 0, 0));
    }

    // TODO: Support partition table
    let sql = format!(
        "select rows_stable_not_indexed, rows_stable_indexed, error_message from information_schema.tiflash_indexes where table_id = {table_id} and index_id = {index_id};"
    );
    let rows = match txn.execute(&sql, "add_vector_index_check_result", &[]) {
        Ok(rows) if !rows.is_empty() => rows,
        Err(error) => return Err(DdlPlanError::from_mysql_error(error)),
        Ok(_) => return Ok((false, 0, 0)),
    };
    // Get and process info from multiple TiFlash nodes.
    let mut not_added_index_cnt = 0;
    let mut added_index_cnt = 0;
    for row in &rows {
        not_added_index_cnt += row[0].get_int64();
        added_index_cnt += row[1].get_int64();
        let err_msg = row[2].get_string().into_owned();
        if !err_msg.is_empty() {
            return Err(DdlPlanError::from(
                tidb_dbterror::ERR_TI_FLASH_BACKFILL_INDEX.fast_gen_by_args(&[err_msg.into()]),
            ));
        }
    }
    if not_added_index_cnt != 0 {
        return Ok((false, 0, 0));
    }
    Ok((true, not_added_index_cnt, added_index_cnt))
}

/// Go's `create-index-stuck-*` failpoints: with a signal file's path as
/// the value, the step waits, a second at a time, until that file exists.
pub(crate) fn stuck_until_sig_file(val: &tidb_failpoint::Value) -> Result<(), DdlPlanError> {
    let Some(sig_file) = val.as_string() else {
        return Ok(());
    };
    loop {
        tidb_goruntime::proc::sleep(std::time::Duration::from_secs(1));
        match std::fs::metadata(&sig_file) {
            Ok(_) => return Ok(()),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(DdlPlanError::Encode(error.to_string())),
        }
    }
}

/// Go `getNullColInfos`: the key columns without NOT NULL, or still
/// carrying `PreventNullInsertFlag`.
pub(super) fn get_null_col_infos(info: &TableInfo, index: &IndexInfo) -> Vec<GoShared<tidb_model::ColumnInfo>> {
    index
        .columns
        .iter_deref()
        .filter_map(|part| {
            let name = part.read().name.lowercase().to_owned();
            tidb_model::find_column_info(&info.columns, &name)
        })
        .filter(|column| {
            let column = column.read();
            !column.field_type.has_flag(tidb_datatype::FieldTypeFlags::NOT_NULL)
                || column.field_type.has_flag(tidb_datatype::FieldTypeFlags::PREVENT_NULL_INSERT)
        })
        .collect()
}

/// Go `checkPrimaryKeyNotNull`: a nullable key column gets
/// `PreventNullInsertFlag` (Go `modifyColsFromNull2NotNull`); one holding a
/// NULL converts the job to a rollback (`convertAddIdxJob2RollbackJob`),
/// whose step this returns.
fn check_primary_key_not_null(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &super::DdlStepWorker,
    info: &mut TableInfo,
    indexes: &[GoShared<IndexInfo>],
) -> Result<Option<PersistedDdlActionStep>, DdlPlanError> {
    let index = indexes[0].read().clone_like_go();
    if !index.primary {
        return Ok(None);
    }
    let db_info = check_schema_exist_and_cancel_not_exist_job(txn, active)?;
    let db_name = db_info.read().name.lowercase().to_owned();
    let null_cols = get_null_col_infos(info, &index);
    if null_cols.is_empty() {
        return Ok(None);
    }
    // Go `modifyColsFromNull2NotNull`'s `checkForNullValue`: if there is a
    // null value inserted, it cannot be modified and needs to be rollback.
    let names: Vec<String> = null_cols.iter().map(|column| column.read().name.lowercase().to_owned()).collect();
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let has_null = super::modify_column::has_null_value(
        sessions.sess_pool.as_ref(),
        &db_name,
        info.name.lowercase(),
        &names,
    )
    .map_err(DdlPlanError::from_mysql_error)?;
    if !has_null {
        // Prevent this field from inserting null values.
        for column in &null_cols {
            column.write().field_type.add_flags(tidb_datatype::FieldTypeFlags::PREVENT_NULL_INSERT);
        }
        return Ok(None);
    }
    let error = coded_refusal(&tidb_dbterror::ERR_INVALID_USE_OF_NULL, "Invalid use of NULL value");
    rollback_add_index_step(txn, active, info, &indexes[..1], error).map(Some)
}

#[allow(clippy::too_many_arguments)]
fn plan_write_reorganization(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    mut info: TableInfo,
    indexes: Vec<GoShared<IndexInfo>>,
    outcome: Option<&ReorgOutcome>,
    is_pk: bool,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let analyze_state = active
        .job
        .reorg_meta
        .as_ref()
        .map_or(tidb_model::reorg::analyze_state::NONE, |meta| {
            meta.read().analyze_state
        });
    if analyze_state == tidb_model::reorg::analyze_state::NONE {
        match do_reorg_work_for_create_index(txn, active, &mut info, &indexes, outcome)? {
            ReorgWork::Step(step) => return Ok(step),
            ReorgWork::Failed(error) => {
                // Go `runReorgJobAndHandleErr` turns a non-retryable failure
                // into a rollback.
                return rollback_add_index_step(txn, active, &mut info, &indexes, error);
            }
            ReorgWork::Done => {}
        }
        // For multi-schema change, analyze is done by parent job.
        if active.job.multi_schema_info.is_none() && super::analyze::check_need_analyze(&active.job, &info) {
            if let Some(meta) = &active.job.reorg_meta {
                meta.write().analyze_state = tidb_model::reorg::analyze_state::RUNNING;
            }
        } else {
            if let Some(meta) = &active.job.reorg_meta {
                meta.write().analyze_state = tidb_model::reorg::analyze_state::SKIPPED;
            }
            check_and_mark_non_revertible(&mut active.job);
        }
        let write = update_version_and_table_info(txn, active, &mut info, true)?;
        return Ok(action_step(write));
    }
    if analyze_state == tidb_model::reorg::analyze_state::RUNNING {
        super::analyze::start_analyze_and_wait(txn, &active.job, &info);
        return Ok(waiting_step(&active.job));
    }
    // Analyze done or skipped: public.
    // Set column index flag.
    for index in &indexes {
        let mut index = index.write();
        super::add_index_column_flag(&info, &index);
        if is_pk {
            super::rollingback::update_cols_null_2_not_null(&info, &index);
        }
        index.state = SchemaState::PUBLIC;
    }
    // Inject the failpoint to prevent the progress of index creation.
    let mut stuck = Ok(());
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/create-index-stuck-before-public", |val| {
        stuck = stuck_until_sig_file(&val);
    });
    stuck?;
    let write = update_version_and_table_info(txn, active, &mut info, true)?;
    // Go `asyncNotifyEvent(NewAddIndexEvent(...))`, skipped for the memory
    // and system databases.
    let analyzed = active.job.reorg_meta.as_ref().is_some_and(|meta| {
        meta.read().analyze_state == tidb_model::reorg::analyze_state::DONE
    });
    let added = indexes
        .iter()
        .map(|index| index.read().clone_like_go())
        .collect();
    async_notify_event(
        txn,
        SchemaChangeEvent::new_add_index_event(info.clone_like_go(), added, analyzed),
        &active.job,
        NO_SUB_JOB,
    )?;
    let index_args = indexes
        .iter()
        .map(|index| {
            let index = index.read();
            tidb_model::IndexArg {
                index_id: index.id,
                if_exist: false,
                is_global: index.global,
                ..tidb_model::IndexArg::default()
            }
        })
        .collect();
    tidb_ddl_logutil::ddl_logger().info(
        "run add index job done",
        &[
            tidb_log::Field::string("charset", active.job.charset.to_utf8_lossy_go()),
            tidb_log::Field::string("collation", active.job.collate.to_utf8_lossy_go()),
        ],
    );
    Ok(finish_add_index(active, write, &info, index_args))
}

/// What one visit of a reorganization (Go `doReorgWorkForCreateIndex`,
/// `doReorgWorkForModifyColumn`, `doPartitionReorgWork`) came to.
pub(super) enum ReorgWork {
    /// The step to take: a reorganization request, a recorded count, or a
    /// backfill-state change.
    Step(PersistedDdlActionStep),
    /// The work is done; the caller moves on in this same visit.
    Done,
    /// The reorganization failed with this error; the job's row count is
    /// recorded.
    Failed(DdlPlanError),
}

/// What [`run_reorg_job`] came to.
pub(super) enum ReorgRun<'a> {
    /// The step to take: a reorganization request, or the job recorded as it
    /// is while the reorganization goes on.
    Step(PersistedDdlActionStep),
    /// There was nothing to reorganize.
    Skipped,
    /// It finished.
    Done,
    /// It failed; each caller answers the error its own way.
    Failed(&'a DdlPlanError),
}

/// Go `getReorgInfo` and `runReorgJob`: the next part of the reorganization
/// the owner runs between the job's steps, by what its last part came to. The
/// first visit asks for the snapshot and the reorg handle, the later ones for
/// a run from the handle; the job takes over the count and the warnings.
pub(super) fn run_reorg_job<'a>(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    outcome: Option<&'a ReorgOutcome>,
    request: impl FnOnce(&tidb_ddl_systable::ddl_job_table::ActiveDdlJob, ReorgStageRequest) -> AddIndexReorg,
) -> Result<ReorgRun<'a>, DdlPlanError> {
    if let Some(outcome) = outcome {
        merge_warnings_into_job(&active.job, &outcome.warnings);
    }
    let stage = match outcome.map(|outcome| (&outcome.result, outcome.row_count)) {
        None if active.job.snapshot_version == 0 => ReorgStageRequest::Init,
        None | Some((ReorgResult::Interrupted, _)) => {
            let handle = get_ddl_reorg_handle(txn, active)?;
            // A job submitted without reorg settings runs under the default
            // ones.
            active.job.reorg_meta.get_or_insert_with(|| {
                let mut meta = tidb_model::DDLReorgMeta::new(0, tidb_model::TimeZoneLocation::new("UTC", 0), "");
                meta.use_new_collate = None;
                GoShared::new(meta)
            });
            ReorgStageRequest::Run(handle)
        }
        Some((ReorgResult::Initialized(version), started)) => {
            active.job.snapshot_version = *version;
            active.job.row_count = started;
            return Ok(ReorgRun::Step(waiting_step(&active.job)));
        }
        // `ErrWaitReorgTimeout`: the job keeps its state.
        Some((ReorgResult::Progress(rows), _)) => {
            active.job.row_count = *rows;
            return Ok(ReorgRun::Step(waiting_step(&active.job)));
        }
        Some((ReorgResult::Skipped, started)) => {
            active.job.row_count = started;
            return Ok(ReorgRun::Skipped);
        }
        Some((ReorgResult::Done(rows), _)) => {
            active.job.row_count = *rows;
            return Ok(ReorgRun::Done);
        }
        Some((ReorgResult::Failed { error, rows }, _)) => {
            active.job.row_count = *rows;
            return Ok(ReorgRun::Failed(error));
        }
        Some((ReorgResult::StepError(error), _)) => return Err(error.clone()),
        Some((ReorgResult::Checked(_) | ReorgResult::AutoPaused { .. } | ReorgResult::Built(_), _)) => {
            return Err(DdlPlanError::Encode("a reorganization got another kind of work's outcome".to_owned()))
        }
    };
    let reorg = request(active, stage);
    Ok(ReorgRun::Step(reorg_step(&active.job, reorg)))
}

/// Go `reorgCtx.mergeWarnings` into `job.ReorgMeta.Warnings` /
/// `WarningsCount`, keyed by the warning's error id.
fn merge_warnings_into_job(job: &Job, warnings: &[(u16, String, i64)]) {
    if warnings.is_empty() {
        return;
    }
    let Some(meta) = &job.reorg_meta else {
        return;
    };
    let mut meta = meta.write();
    let warnings_map = meta
        .warnings
        .get_or_insert_with(|| GoShared::new(Default::default()))
        .clone();
    let counts = meta
        .warnings_count
        .get_or_insert_with(|| GoShared::new(Default::default()))
        .clone();
    let (mut warnings_map, mut counts) = (warnings_map.write(), counts.write());
    for (code, message, count) in warnings {
        let key: tidb_goruntime::GoString = format!("types:{code}").into();
        *counts.entry(key.clone()).or_insert(0) += count;
        warnings_map.entry(key).or_insert_with(|| {
            Some(GoShared::new(
                tidb_dbterror::CLASS_TYPES
                    .new_std(*code)
                    .generate(message.clone()),
            ))
        });
    }
}

/// Go `doReorgWorkForCreateIndex` over `indexes` of `info`: the
/// transactional backfill, and for a merge reorganization the
/// running -> ready-to-merge -> merging -> inapplicable backfill states,
/// each persisted by its own step. The owner runs a requested
/// reorganization and hands its [`ReorgOutcome`] to the next visit.
pub(super) fn do_reorg_work_for_create_index(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
    indexes: &[GoShared<IndexInfo>],
    outcome: Option<&ReorgOutcome>,
) -> Result<ReorgWork, DdlPlanError> {
    let reorg_type = pick_backfill_type(&active.job)?;
    let backfill_state = indexes[0].read().backfill_state;
    let merging =
        reorg_type.need_merge_process() && backfill_state == tidb_model::BackfillState::MERGING;
    // A merge's reorg phases are its own: an outcome from the backfill phase
    // is not the merge's.
    let outcome = outcome.filter(|outcome| {
        outcome.job_id == active.job.id && outcome.merging == merging && outcome.column.is_none()
    });
    if reorg_type.need_merge_process()
        && backfill_state == tidb_model::BackfillState::READY_TO_MERGE
    {
        tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeBackfillMerge", &mut ());
        tidb_ddl_logutil::ddl_logger()
            .info("index backfill state ready to merge", &backfill_state_fields(&active.job, info, &indexes[0], None));
        // Go: ReadyToMerge -> Merging, with a fresh txn for the merge.
        for index in indexes {
            index.write().backfill_state = tidb_model::BackfillState::MERGING;
        }
        active.job.snapshot_version = 0;
        let write = update_version_and_table_info(txn, active, info, true)?;
        return Ok(ReorgWork::Step(action_step(write)));
    }
    let request =
        |active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob, stage| AddIndexReorg {
            index_ids: indexes.iter().map(|index| index.read().id).collect(),
            merging,
            physical_ids: if merging { merge_physical_ids(info, indexes) } else { physical_ids(info) },
            ..AddIndexReorg::of_job(&active.job, stage, info.clone_like_go())
        };
    // Go `runReorgJobAndHandleErr`'s entry, with the job's index infos.
    let mut all_index_infos: Vec<IndexInfo> = indexes.iter().map(|index| index.read().clone()).collect();
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/beforeRunReorgJobAndHandleErr", &mut all_index_infos);
    // Go runs the transactional backfill without a backfill state.
    let running = reorg_type.need_merge_process() && backfill_state == tidb_model::BackfillState::RUNNING;
    let starts = match outcome.map(|outcome| &outcome.result) {
        // Whether the table is empty is not known before the first handle.
        None => active.job.snapshot_version != 0,
        Some(ReorgResult::Initialized(_) | ReorgResult::Interrupted) => true,
        _ => false,
    };
    if running && starts {
        let ingest_mode = reorg_type == tidb_model::ReorgType::INGEST;
        tidb_ddl_logutil::ddl_logger().info(
            "index backfill state running",
            &backfill_state_fields(&active.job, info, &indexes[0], Some(ingest_mode)),
        );
    }
    if let Some(ReorgResult::AutoPaused { task_id, error }) = outcome.map(|outcome| &outcome.result) {
        crate::index::auto_pause_add_index_job_on_kv_disk_full(
            &mut active.job,
            *task_id,
            error.as_ref().map(|error| error.as_ref() as &(dyn std::error::Error + 'static)),
        );
        return Ok(ReorgWork::Step(waiting_step(&active.job)));
    }
    match run_reorg_job(txn, active, outcome, request)? {
        ReorgRun::Step(step) => {
            let timed_out = matches!(outcome.map(|outcome| &outcome.result), Some(ReorgResult::Progress(_)));
            if timed_out && backfill_state == tidb_model::BackfillState::RUNNING {
                after_run_ingest_reorg_job(&active.job, reorg_type, false);
            }
            return Ok(ReorgWork::Step(step));
        }
        ReorgRun::Skipped => {
            // Go `doReorgWorkForCreateIndex`: the merging state skips an
            // empty temporary index, the running state an empty table; the
            // txn backfill's skip has no failpoint.
            let fields = [
                tidb_log::Field::new("jobID", tidb_log::Value::I64(active.job.id)),
                tidb_log::Field::string("table", info.name.original()),
            ];
            if merging {
                tidb_ddl_logutil::ddl_logger().info("temp index is empty, skipping reorg work", &fields);
            } else {
                tidb_ddl_logutil::ddl_logger().info("table is empty, skipping reorg work", &fields);
            }
            if merging {
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterCheckTempIndexReorgCanSkip", &mut ());
            } else if reorg_type.need_merge_process() {
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterCheckTableReorgCanSkip", &mut ());
            }
        }
        // Go `runReorgJobAndHandleErr`, done.
        ReorgRun::Done => {
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterRunReorgJobAndHandleErr", &mut ());
        }
        ReorgRun::Failed(error) => return run_reorg_job_error(active, error.clone()),
    }
    if active.job.reorg_meta.as_ref().is_some_and(|m|m.read().is_dist_reorg) { active.job.clear_resume_reason(); }
    if reorg_type.need_merge_process() {
        if backfill_state == tidb_model::BackfillState::RUNNING {
            after_run_ingest_reorg_job(&active.job, reorg_type, true);
            for index in indexes {
                index.write().backfill_state = tidb_model::BackfillState::READY_TO_MERGE;
            }
            let write = update_version_and_table_info(txn, active, info, true);
            tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterBackfillStateRunningDone", &mut active.job);
            return Ok(ReorgWork::Step(action_step(write?)));
        }
        // The merge finished: no more double writes.
        for index in indexes {
            index.write().backfill_state = tidb_model::BackfillState::INAPPLICABLE;
        }
    }
    Ok(ReorgWork::Done)
}

/// The fields of Go `doReorgWorkForCreateIndex`'s "index backfill state …"
/// lines.
fn backfill_state_fields(
    job: &Job,
    info: &TableInfo,
    index: &GoShared<IndexInfo>,
    ingest_mode: Option<bool>,
) -> Vec<tidb_log::Field> {
    let mut fields = vec![
        tidb_log::Field::new("job ID", tidb_log::Value::I64(job.id)),
        tidb_log::Field::string("table", info.name.original()),
    ];
    fields.extend(ingest_mode.map(|ingest| tidb_log::Field::new("ingest mode", tidb_log::Value::Bool(ingest))));
    fields.push(tidb_log::Field::string("index", index.read().name.original()));
    fields
}

/// Go `runReorgJobAndHandleErr` on the reorganization's error: one that is
/// not retryable (or past `tidb_ddl_error_count_limit`) rolls the job back;
/// any other is the step's error, which the job counts and retries.
fn run_reorg_job_error(
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    error: DdlPlanError,
) -> Result<ReorgWork, DdlPlanError> {
    let retryable =
        crate::real_tikv_ddl::is_retryable_job_error(&error, active.job.error_count, tidb_vardef::ddl_error_count_limit());
    if !retryable {
        tidb_ddl_logutil::ddl_logger().warn(
            "run add index job failed, convert job to rollback",
            &[
                tidb_log::Field::new("job", tidb_log::Value::Str(active.job.to_string())),
                tidb_log::Field::new("error", tidb_log::Value::Str(error.to_string())),
            ],
        );
    }
    // Go `runIngestReorgJob` (the local ingest, not DXF) names the error again.
    let local_ingest = active
        .job
        .reorg_meta
        .as_ref()
        .is_some_and(|meta| meta.read().reorg_type == tidb_model::ReorgType::INGEST && !meta.read().is_dist_reorg);
    if local_ingest {
        let logger = tidb_ddl_logutil::ddl_logger();
        let job = tidb_log::Field::string("job", active.job.to_string());
        let zap_error = tidb_logutil::zap_error(error.to_string());
        if error.equal(&tidb_kv::kv_errors::ERR_KEY_EXISTS) {
            logger.warn("import index duplicate key, convert job to rollback", &[job, zap_error]);
        } else if !retryable {
            logger.warn("run reorg job failed, convert job to rollback", &[job, zap_error]);
        } else {
            logger.warn("run add index ingest job error", &[zap_error]);
        }
    }
    if retryable {
        Err(error)
    } else {
        Ok(ReorgWork::Failed(error))
    }
}

/// Go `runIngestReorgJob` (the local ingest, not DXF) ends a run without
/// error with `InjectCall("afterRunIngestReorgJob", job, done)`.
fn after_run_ingest_reorg_job(job: &Job, reorg_type: tidb_model::ReorgType, done: bool) {
    if reorg_type == tidb_model::ReorgType::INGEST
        && !job.reorg_meta.as_ref().is_some_and(|m| m.read().is_dist_reorg)
    {
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/afterRunIngestReorgJob",
            &mut (job.clone(), done),
        );
    }
}

/// Go `convertAddIdxJob2RollbackJob`: the indexes back to delete-only, the
/// job rolling back with `error`.
fn convert_add_index_to_rollback(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    info: &mut TableInfo,
    indexes: &[GoShared<IndexInfo>],
    error: DdlPlanError,
) -> Result<(DdlWrite, DdlPlanError), DdlPlanError> {
    if tidb_failpoint::eval("github.com/pingcap/tidb/pkg/ddl/mockConvertAddIdxJob2RollbackJobError").is_some_and(|val| val.bool()) {
        return Err(DdlPlanError::plain_refusal("mock convert add index job to rollback job error"));
    }
    let original_state = indexes[0].read().state;
    let mut drop_args = tidb_model::ModifyIndexArgs {
        partition_ids: get_partition_ids(info).into(),
        op_type: tidb_model::IndexOp::ROLLBACK_ADD_INDEX,
        ..tidb_model::ModifyIndexArgs::default()
    };
    let mut index_args = Vec::new();
    for index in indexes {
        let mut index = index.write();
        if index.primary {
            for part in index.columns.iter_deref() {
                let offset = part.read().offset as usize;
                if let Some(column) = info.columns.get(offset) {
                    column
                        .write()
                        .field_type
                        .del_flag(tidb_datatype::FieldTypeFlags::PREVENT_NULL_INSERT);
                }
            }
        }
        index.state = SchemaState::DELETE_ONLY;
        index_args.push(tidb_model::IndexArg {
            index_name: index.name.clone(),
            if_exist: false,
            ..tidb_model::IndexArg::default()
        });
    }
    drop_args.index_args = index_args.into();
    active
        .job
        .fill_finished_args(Some(GoShared::new(drop_args)));
    active.job.schema_state = SchemaState::DELETE_ONLY;
    // Go `updateVersionAndTableInfo(..., originalState != StateDeleteOnly)`,
    // then the job rolls back.
    let write = update_version_and_table_info(txn, active, info, original_state != SchemaState::DELETE_ONLY)?;
    active.job.state = JobState::ROLLINGBACK;
    super::step_savepoint::keep_rollback_transition(txn, write.schema_version);
    // TODO(tangenta): get duplicate column and match index.
    Ok((write, complete_err(error, &indexes[0].read())))
}

/// Go `completeErr`: an expression index's invalid-JSON CAST error names
/// the index.
fn complete_err(error: DdlPlanError, index: &IndexInfo) -> DdlPlanError {
    let proto = &tidb_expr::expression_errors::ERR_INVALID_JSON_FOR_FUNC_INDEX;
    if error.identity() == Some(proto.identity()) {
        return DdlPlanError::Source(proto.gen_with_stack_by_args(&[index.name.original().into()]));
    }
    error
}

/// Go `onDropIndex` for a rolled-back ADD INDEX: delete-only ->
/// delete-reorganization -> gone, then ROLLBACK DONE.
fn plan_rollback_add_index(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let stored = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let mut info = stored.clone_like_go();
    let args = tidb_model::get_finished_modify_index_args(&mut active.job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode("rolling back ADD INDEX has nil args".to_owned()))?;
    let names: Vec<String> = args
        .read()
        .index_args
        .iter_deref()
        .map(|arg| arg.read().index_name.original().to_owned())
        .collect();
    let indexes: Vec<GoShared<IndexInfo>> = names
        .iter()
        .filter_map(|name| find_index(&info, name))
        .collect();
    let Some(first) = indexes.first() else {
        // Nothing left to remove (the index was never added).
        active.job.state = JobState::ROLLBACK_DONE;
        return Ok(super::job_control_step(&active.job));
    };
    let original_state = first.read().state;
    match original_state {
        SchemaState::PUBLIC | SchemaState::WRITE_ONLY | SchemaState::DELETE_ONLY => {
            let next = match original_state {
                SchemaState::PUBLIC => SchemaState::WRITE_ONLY,
                SchemaState::WRITE_ONLY => SchemaState::DELETE_ONLY,
                _ => SchemaState::DELETE_REORGANIZATION,
            };
            for index in &indexes {
                index.write().state = next;
            }
            active.job.schema_state = next;
            let write = update_version_and_table_info(txn, active, &mut info, true)?;
            Ok(action_step(write))
        }
        SchemaState::DELETE_REORGANIZATION => {
            let (write, index_ids) = super::drop_index::drop_index_infos(txn, active, &mut info, &indexes)?;
            let finished = GoShared::new(tidb_model::ModifyIndexArgs {
                partition_ids: args.read().partition_ids.clone(),
                op_type: tidb_model::IndexOp::ADD_INDEX,
                index_args: index_ids
                    .iter()
                    .zip(args.read().index_args.iter_deref())
                    .zip(&indexes)
                    .map(|((id, arg), index)| tidb_model::IndexArg {
                        index_id: *id,
                        if_exist: arg.read().if_exist,
                        is_global: index.read().global,
                        ..tidb_model::IndexArg::default()
                    })
                    .collect::<Vec<_>>()
                    .into(),
            });
            active.job.finish_table_job(
                JobState::ROLLBACK_DONE,
                SchemaState::NONE,
                write.schema_version,
                Some(GoShared::new(info.clone())),
            );
            active.job.fill_finished_args(Some(finished));
            // Go `needUpdateRawArgs`: the delete range reads these.
            Ok(action_step(write))
        }
        state => Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("index"),
                schema_state_arg(state),
            ]),
        )),
    }
}

/// Go `RemoveDependentHiddenColumns`: the hidden columns of `index` that no
/// other index uses, e.g. a copy of it that a partition reorganization made.
pub(super) fn remove_dependent_hidden_columns(info: &mut TableInfo, index: &IndexInfo) {
    let mut hidden: Vec<i64> = index
        .columns
        .iter_deref()
        .map(|part| part.read().offset)
        .filter(|offset| {
            info.columns.get(*offset as usize).is_some_and(|column| column.read().hidden)
                && !is_column_used_by_other_index(info, index.id, *offset)
        })
        .collect();
    hidden.sort_unstable();
    for offset in hidden.into_iter().rev() {
        remove_column(info, offset as usize);
    }
}

/// Go `removeIndexInfo`.
pub(super) fn remove_index_info(info: &mut TableInfo, index_id: i64) {
    let kept: Vec<_> = info
        .indices
        .handles()
        .into_iter()
        .filter(|existing| existing.as_ref().is_none_or(|existing| existing.read().id != index_id))
        .collect();
    info.indices = tidb_model::GoSharedPointerSlice::from_handles(kept);
}

/// Removes the column at `offset`: `MoveColumnInfo` to the end, which keeps
/// every offset that names a column behind it right, then the cut.
pub(super) fn remove_column(info: &mut TableInfo, offset: usize) {
    let last = info.columns.len() - 1;
    info.move_column_info(offset as isize, last as isize);
    info.columns.delete_go(last, last + 1);
}

/// Go `isColumnUsedByOtherIndex`: whether an index other than `index_id`
/// uses the column at `offset`, e.g. a copy of the index a partition
/// reorganization made.
fn is_column_used_by_other_index(info: &TableInfo, index_id: i64, offset: i64) -> bool {
    info.indices.iter_deref().any(|other| {
        let other = other.read();
        other.id != index_id && other.columns.iter_deref().any(|part| part.read().offset == offset)
    })
}

/// Go `DropIndexColumnFlag`: the flag the index gave its columns goes, and
/// another index led by the same first column puts its own flag back.
pub(super) fn drop_index_column_flag(info: &TableInfo, index: &IndexInfo) {
    use tidb_datatype::FieldTypeFlags;
    let unflag = |offset: i64, flag| {
        if let Some(column) = usize::try_from(offset)
            .ok()
            .and_then(|offset| info.columns.get(offset))
        {
            column.write().field_type.del_flag(flag);
        }
    };
    let Some(first) = index.columns.get(0) else {
        return;
    };
    if index.primary {
        for part in index.columns.iter_deref() {
            unflag(part.read().offset, FieldTypeFlags::PRI_KEY);
        }
    } else if index.unique && index.columns.len() == 1 {
        unflag(first.read().offset, FieldTypeFlags::UNIQUE_KEY);
    } else {
        unflag(first.read().offset, FieldTypeFlags::MULTIPLE_KEY);
    }
    let first_name = first.read().name.lowercase().to_owned();
    for other in info.indices.iter_deref() {
        let other = other.read();
        // By id: a partition reorganization keeps index copies with the same
        // name.
        if other.id == index.id {
            continue;
        }
        if other
            .columns
            .get(0)
            .is_none_or(|part| part.read().name.lowercase() != first_name)
        {
            continue;
        }
        super::add_index_column_flag(info, &other);
    }
}

/// Go `rollingbackAddIndex` for `ADMIN CANCEL DDL JOB`: the job turns into
/// its rollback, from wherever it stood.
pub(super) fn rollingback_add_index(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let _ = start_ts;
    // Go `convertNotReorgAddIdxJob2RollbackJob`: a job that has not
    // published any index metadata is cancelled as it is. A same-named index
    // may belong to an earlier job and must not be rolled back here.
    if active.job.schema_state == SchemaState::NONE {
        return Err(cancelled_ddl_job(active));
    }
    let stored = get_table_info_and_cancel_fault_job(txn, active.job.schema_id, active)?;
    let mut info = stored.clone_like_go();
    let args = tidb_model::get_modify_index_args(&mut active.job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?;
    let names: Vec<String> = args
        .map(|args| {
            args.read()
                .index_args
                .iter_deref()
                .map(|arg| arg.read().index_name.original().to_owned())
                .collect()
        })
        .unwrap_or_default();
    let indexes: Vec<GoShared<IndexInfo>> = names
        .iter()
        .filter_map(|name| find_index(&info, name))
        .collect();
    if indexes.is_empty() {
        // Go `convertNotReorgAddIdxJob2RollbackJob` before the index exists.
        return Err(cancelled_ddl_job(active));
    }
    let error = DdlPlanError::from(
        tidb_dbterror::ERR_CANCELLED_DDL_JOB
            .generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
    );
    rollback_add_index_step(txn, active, &mut info, &indexes, error)
}

/// Go `getReorgInfo`'s `rh.GetDDLReorgHandle`: the job's
/// `mysql.tidb_ddl_reorg` row, selected on the step's session. A job without
/// one takes a new snapshot in its next step.
pub(super) fn get_ddl_reorg_handle(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<ReorgHandle, DdlPlanError> {
    if let Some(handle) = find_ddl_reorg_handle(txn, active)? {
        return Ok(handle);
    }
    active.job.snapshot_version = 0;
    tidb_ddl_logutil::ddl_logger().warn(
        "get reorg info, the element does not exist",
        &[tidb_log::Field::new("job", tidb_log::Value::Str(active.job.to_string()))],
    );
    Err(DdlPlanError::Source(tidb_meta::meta_errors::ERR_DDL_REORG_ELEMENT_NOT_EXIST.gen_with_stack_by_args(&[])))
}

/// Go `GetDDLReorgHandle` with `meta.ErrDDLReorgElementNotExist` as `None`.
pub(super) fn find_ddl_reorg_handle(
    txn: &mut JobTxn<'_>,
    active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<Option<ReorgHandle>, DdlPlanError> {
    let sql = format!(
        "select ele_id, ele_type, start_key, end_key, physical_id, reorg_meta from mysql.tidb_ddl_reorg where job_id = {}",
        active.job.id
    );
    let handle = txn
        .execute(&sql, "get_handle", &[])
        .map_err(DdlPlanError::from_mysql_error)?
        .first()
        .map(|row| ReorgHandle {
            element_id: row[0].get_int64(),
            element_type: row[1].go_bytes().to_vec(),
            start_key: row[2].go_bytes().to_vec(),
            end_key: adjust_end_key_across_version(&active.job, row[3].go_bytes().to_vec()),
            physical_id: row[4].get_int64(),
        });
    Ok(handle)
}

/// Go `adjustEndKeyAcrossVersion`: #46306 changed the table range from
/// `[start_key, end_key]` to `[start_key, end_key.next)`, so the end key an
/// old TiDB stored is still inclusive.
fn adjust_end_key_across_version(job: &Job, mut end_key: Vec<u8>) -> Vec<u8> {
    let Some(version) = job.reorg_meta.as_ref().map(|meta| meta.read().version) else {
        return end_key;
    };
    if version == tidb_model::reorg::REORG_META_VERSION0 {
        tidb_ddl_logutil::ddl_logger().info(
            "adjust range end key for old version ReorgMetas",
            &[
                tidb_log::Field::new("jobID", tidb_log::Value::I64(job.id)),
                tidb_log::Field::new("reorgMetaVersion", tidb_log::Value::I64(version)),
                tidb_log::Field::string("endKey", tidb_goruntime::go_hex::encode_to_string(&end_key)),
            ],
        );
        // Go `Key.Next`.
        end_key.push(0);
    }
    end_key
}

#[cfg(test)]
mod next_gen_local_sort_tests {
    use super::*;

    /// Go `TestInitForReorgIndexesRequiresGlobalSort` (NextGen only): with
    /// the ingest environment, a fast reorganization that would sort locally
    /// is refused; without it, without fast reorg, or with cloud storage the
    /// job proceeds.
    #[test]
    fn test_init_for_reorg_indexes_requires_global_sort() {
        if !tidb_config_kerneltype::is_next_gen() {
            return; // Go: "global sort is only enforced on the NextGen kernel".
        }
        use std::sync::atomic::Ordering;
        let lit = &tidb_ddl_ingest::env::LIT_INITIALIZED;
        let old = lit.load(Ordering::Acquire);
        let new_job = |fast: bool, cloud: bool| {
            let mut meta = tidb_model::reorg::DDLReorgMeta::default();
            meta.is_fast_reorg = fast;
            meta.is_dist_reorg = fast;
            meta.use_cloud_storage = cloud;
            let mut job = Job::default();
            job.id = 1;
            job.reorg_meta = Some(GoShared::new(meta));
            job
        };
        // Without the ingest environment the backfill falls back to
        // txn-merge, which does not sort locally.
        lit.store(false, Ordering::Release);
        assert!(check_next_gen_local_sort(&new_job(true, false)).is_ok());
        // Local sort is refused when the ingest environment is available.
        lit.store(true, Ordering::Release);
        let error = check_next_gen_local_sort(&new_job(true, false)).unwrap_err();
        assert!(error.equal(&tidb_dbterror::ERR_NOT_SUPPORTED_YET), "{error}");
        assert!(error.to_string().contains("add index or modify column with local sort"), "{error}");
        // Jobs without fast reorg don't sort locally.
        assert!(check_next_gen_local_sort(&new_job(false, false)).is_ok());
        // Global sort is allowed.
        assert!(check_next_gen_local_sort(&new_job(true, true)).is_ok());
        lit.store(old, Ordering::Release);
    }
}

#[cfg(test)]
mod rollingback_tests {
    use super::*;

    /// Go `TestMultiSchemaPlannerMixedIndexPublication`: publishing an index's
    /// new hidden columns leaves its other columns' states alone.
    #[test]
    fn test_multi_schema_planner_mixed_index_publication() {
        let table_of = |columns: &[(bool, SchemaState)], parts: &[i64]| {
            let columns: Vec<_> = (0_i64..)
                .zip(columns)
                .map(|(offset, (hidden, state))| tidb_model::ColumnInfo {
                    id: offset + 1,
                    offset,
                    hidden: *hidden,
                    state: *state,
                    ..Default::default()
                })
                .collect();
            let parts: Vec<_> =
                parts.iter().map(|offset| tidb_model::IndexColumn { offset: *offset, ..Default::default() }).collect();
            let mut info = TableInfo { columns: columns.into(), ..Default::default() };
            info.indices.push_go(IndexInfo { columns: parts.into(), ..Default::default() });
            let index = info.indices.get(0).unwrap();
            move_and_update_hidden_columns_to_public(&mut info, &index);
            let columns: Vec<_> =
                info.columns.iter_deref().map(|col| col.read().clone()).map(|col| (col.id, col.offset, col.state)).collect();
            let parts: Vec<_> = index.read().columns.iter_deref().map(|part| part.read().offset).collect();
            (columns, parts)
        };
        let (public, reorganizing) = (SchemaState::PUBLIC, SchemaState::WRITE_REORGANIZATION);
        // A hidden column that is already public stays where it is.
        assert_eq!(
            table_of(&[(false, public), (true, public), (true, reorganizing)], &[2, 1]),
            (vec![(1, 0, public), (2, 1, public), (3, 2, public)], vec![2, 1])
        );
        // The hidden column moves before the column added beside it.
        assert_eq!(
            table_of(&[(false, reorganizing), (true, SchemaState::NONE)], &[1, 0]),
            (vec![(2, 0, public), (1, 1, reorganizing)], vec![0, 1])
        );
    }

    /// Go `TestCancelQueuedAddIndexKeepsExistingIndex` (8523c574c48), its
    /// queued half: a cancelled add-index job that has published no index
    /// metadata is cancelled as it is, and a same-named public index from an
    /// earlier job stays.
    #[test]
    fn test_cancel_queued_add_index_keeps_existing_index() {
        for version in [tidb_model::JobVersion::V1, tidb_model::JobVersion::V2] {
            let mut store = crate::job_txn::EmptySnapshot;
            let mut txn = JobTxn::new(&mut store, 1, crate::job_txn::unused_step_session(crate::StartMode::Normal));
            let mut job = Job::default();
            job.id = 10;
            job.version = version;
            job.type_ = ActionType::ACTION_ADD_INDEX;
            job.schema_id = 1;
            job.table_id = 2;
            job.state = tidb_model::JobState::CANCELLING;
            let index = IndexInfo {
                id: 3,
                name: tidb_ast::CiString::new("idx"),
                state: SchemaState::PUBLIC,
                ..IndexInfo::default()
            };
            job.fill_args(Some(GoShared::new(tidb_model::ModifyIndexArgs {
                index_args: vec![tidb_model::IndexArg {
                    index_name: index.name.clone(),
                    ..tidb_model::IndexArg::default()
                }]
                .into(),
                ..tidb_model::ModifyIndexArgs::default()
            })));
            job.encode(true).unwrap();
            let db = tidb_model::db::DBInfo { id: 1, name: tidb_ast::CiString::new("test"), ..Default::default() };
            txn.meta().create_database(&db).unwrap();
            let table = TableInfo {
                id: 2,
                name: tidb_ast::CiString::new("t"),
                state: SchemaState::PUBLIC,
                indices: vec![index].into(),
                ..TableInfo::default()
            };
            txn.meta().create_table_or_view(1, &table).unwrap();
            let mut active = tidb_ddl_systable::ddl_job_table::ActiveDdlJob {
                job,
                reorg: true,
                schema_ids: "1".to_owned(),
                table_ids: "2".to_owned(),
                type_: i64::from(ActionType::ACTION_ADD_INDEX.0),
                processing: true,
            };
            let Err(error) = rollingback_add_index(&mut txn, &mut active, 1) else {
                panic!("{version:?}: the queued job was rolled back instead of cancelled");
            };
            assert!(error.to_string().contains("Cancelled DDL job"), "{version:?}: {error}");
            let updated = txn.meta().table(1, 2).unwrap().unwrap();
            assert_eq!(updated.indices.len(), 1);
            let updated_index = updated.indices.iter_deref().next().unwrap();
            assert_eq!(updated_index.read().id, 3);
            // A queued job has not created an index. The public index belongs
            // to an earlier job and must not become a rollback target.
            assert_eq!(updated_index.read().state, SchemaState::PUBLIC, "{version:?}");
            assert_eq!(active.job.state, tidb_model::JobState::CANCELLED, "{version:?}");
            assert_eq!(active.job.schema_state, SchemaState::NONE, "{version:?}");
        }
    }
}
