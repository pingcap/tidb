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

//! Go `ddl/sequence.go`: CREATE and ALTER SEQUENCE. The executor builds the
//! sequence's table info and queues an `ActionCreateSequence` or
//! `ActionAlterSequence` job; the owner applies either in one step.

use super::create_table::{args_table, publish_new_object};
use super::executor_alter::{Executor, ExecutorResult};
use super::table::{check_table_not_exists, finish_table_job, job_args, update_version_and_table_info};
use super::*;
use crate::executor::{ident_of, ExecutorStore};
use crate::{CreateTableConfig, OnExist};
use tidb_ddl_systable::ddl_job_table::ActiveDdlJob;

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go `executor.CreateSequence`.
    pub(crate) fn create_sequence(&mut self, statement: &tidb_ast::CreateSequenceStmt) -> ExecutorResult {
        let (schema, name) = split_name(&statement.name, self.current_db, "sequence")?;
        let (sequence, comment) = tidb_ddl_build::sequence::build_create_sequence(statement, &schema, &name)?;
        self.create_table_with_info(
            &schema,
            build_sequence_table_info(&name, sequence, comment),
            &[],
            CreateTableConfig {
                on_exist: OnExist::if_not_exists(statement.if_not_exists),
                ..CreateTableConfig::default()
            },
        )
    }

    /// Go `executor.AlterSequence`.
    pub(crate) fn alter_sequence(&mut self, statement: &tidb_ast::AlterSequenceStmt) -> ExecutorResult {
        let (schema, name) = split_name(&statement.name, self.current_db, "sequence")?;
        // Go's preprocessor resolves the name before the executor runs, so a
        // missing sequence or database is 1146, IF EXISTS or not.
        let (database, stored) = self
            .info_schema()?
            .table_info_by_name(&schema, &name)
            .ok_or_else(|| tidb_infoschema::err_table_not_exists(&schema, &name))?;
        let job = {
            let stored = stored.read();
            let Some(old) = stored.sequence.as_ref().map(|sequence| sequence.read().clone()) else {
                return Err(coded_refusal(
                    &tidb_dbterror::ERR_WRONG_OBJECT,
                    format!("'{schema}.{name}' is not SEQUENCE"),
                )
                .into());
            };
            // Validate the new sequence option value in old sequenceInfo.
            tidb_ddl_build::sequence::alter_sequence_options(old, &statement.options, &schema, &name)?;
            let mut job = session_job(self.context, ActionType::ACTION_ALTER_SEQUENCE);
            job.table_id = stored.id;
            job.table_name = stored.name.lowercase().into();
            let database = database.read();
            job.schema_id = database.id;
            job.schema_name = database.name.lowercase().into();
            job
        };
        let args = tidb_model::AlterSequenceArgs {
            ident: ident_of(&schema, &name),
            seq_options: statement
                .options
                .iter()
                .map(tidb_ast::JobSequenceOption::from_option)
                .collect(),
        };
        self.do_ddl_job2(job, JobArgsValue::AlterSequence(Some(GoShared::new(args))))
    }
}

/// Go `createSequenceWithCheck`, which `onCreateSequence` and
/// `onCreateTables` share.
pub(super) fn create_sequence_with_check(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    info: &mut TableInfo,
    start_ts: u64,
) -> Result<(), DdlPlanError> {
    let state = info.state;
    if !matches!(state, SchemaState::NONE | SchemaState::PUBLIC) {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                FormatArg::from("sequence"),
                schema_state_arg(state),
            ]),
        ));
    }
    info.state = SchemaState::PUBLIC;
    info.update_ts = start_ts;
    check_table_info_or_cancel(active, info)?;
    let increment_and_start = info
        .sequence
        .as_ref()
        .map(|sequence| {
            let sequence = sequence.read();
            (sequence.increment, sequence.start)
        })
        .ok_or_else(|| DdlPlanError::Encode("CREATE SEQUENCE has no sequence".to_owned()))?;
    // Go `CreateSequenceAndSetSeqValue`.
    let meta = txn.meta();
    meta.create_sequence_and_set_seq_value(
        active.job.schema_id,
        info,
        sequence_base_for(increment_and_start.0, increment_and_start.1),
    )
    .map_err(|error| job_meta_error(&meta, error))
}

/// Go `onCreateSequence`.
pub(super) fn on_create_sequence(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_create_table_args)?;
    let handle = args_table(&args.read())?;
    let mut info = handle.read().clone();
    info.state = SchemaState::NONE;
    check_table_not_exists(catalog, active.job.schema_id, info.name.lowercase())
        .map_err(|error| cancel_ddl_job(active, error))?;
    create_sequence_with_check(txn, active, &mut info, start_ts)?;
    let step = publish_new_object(txn, active, &info, 0)?;
    *handle.write() = info;
    Ok(step)
}

/// Go `onAlterSequence`.
pub(super) fn on_alter_sequence(
    txn: &mut JobTxn<'_>,
    active: &mut ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = job_args(active, tidb_model::get_alter_sequence_args)?;
    let (ident, options) = {
        let args = args.read();
        let options: Vec<tidb_ast::SequenceOption> = args
            .seq_options
            .iter()
            .filter_map(tidb_ast::JobSequenceOption::to_option)
            .collect();
        (args.ident.clone(), options)
    };
    let mut info = checked_job_table(txn, active, false)?.read().clone();
    let database_id = active.job.schema_id;
    let Some(old) = info.sequence.as_ref().map(|shared| shared.read().clone()) else {
        return Err(cancel_ddl_job(
            active,
            coded_refusal(
                &tidb_dbterror::ERR_WRONG_OBJECT,
                format!(
                    "'{}.{}' is not SEQUENCE",
                    ident.schema.original(),
                    ident.name.original()
                ),
            ),
        ));
    };
    let (altered, restart) = tidb_ddl_build::sequence::alter_sequence_options(
        tidb_model::table::SequenceInfo::clone(&old),
        &options,
        ident.schema.original(),
        ident.name.original(),
    )
    .map_err(|error| cancel_ddl_job(active, DdlPlanError::from_mysql_error(error)))?;
    // The options apply over the stored ones, so the comment rides along.
    // Go: nothing changes and nothing restarts -- done, nothing published.
    if altered == old && restart.is_none() {
        active.job.state = JobState::DONE;
        return Ok(job_control_step(&active.job));
    }
    let increment = altered.increment;
    info.sequence = Some(GoShared::new(altered));
    let mut restart_write = Vec::new();
    if let Some(value) = restart {
        // Go `restartSequenceValue`.
        restart_write.push(BufferMutation::set(
            sequence_value_kv_key(database_id, info.id),
            value::encode_int_value(sequence_base_for(increment, value)),
        )?);
    }
    let mut write = update_version_and_table_info(txn, active, database_id, &mut info, true, start_ts)?;
    write.mutations.extend(restart_write);
    Ok(finish_table_job(active, JobState::DONE, SchemaState::PUBLIC, write, info))
}

/// Go `CreateSequence`'s `BuildTableInfo(ctx, name, nil, nil, "", "")` with
/// `Sequence` set: a column-less `TableInfo` of the current version.
pub(crate) fn build_sequence_table_info(
    name: &str,
    info: tidb_model::table::SequenceInfo,
    comment: String,
) -> TableInfo {
    TableInfo {
        name: CiString::new(name.to_owned()),
        version: tidb_model::table_info::CURR_LATEST_TABLE_INFO_VERSION,
        sequence: Some(GoShared::new(tidb_model::table::SequenceInfo {
            comment,
            ..info
        })),
        ..TableInfo::default()
    }
}

/// Go `Mutator.sequenceKey` in the database hash: the sequence's counter.
fn sequence_value_kv_key(db_id: i64, sequence_id: i64) -> Vec<u8> {
    tidb_tablecodec::table_key::encode_meta_key(&key::db_key(db_id), &key::sequence_key(sequence_id))
}

/// Go `createSequenceWithCheck` / `restartSequenceValue`: the counter sits one
/// step outside `value`, so the next congruence seek returns `value` itself.
fn sequence_base_for(increment: i64, value: i64) -> i64 {
    if increment >= 0 {
        value - 1
    } else {
        value + 1
    }
}
