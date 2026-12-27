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

//! LOCK TABLES, UNLOCK TABLES and ADMIN CLEANUP TABLE LOCK as Go runs them:
//! the session's executor (`executor.LockTables`, `UnlockTables`,
//! `CleanupTableLock`) checks the statement and queues one job carrying
//! `LockTablesArgs`; the owner's `onLockTables` / `onUnlockTables` first
//! release the session's earlier locks one table per step, then take each
//! new lock through `none -> pre-lock -> public`, a schema version each step.

use super::add_index::{action_step, update_version_and_table_info};
use super::executor_alter::{Executor, ExecutorError, ExecutorResult};
use super::*;
use crate::executor::ExecutorStore;

/// The table a lock statement names; a view or a sequence takes no lock.
fn lockable_table(
    catalog: &SessionExtendedInfoSchema,
    context: &dyn DdlSessionContext,
    (db, name): (&str, &str),
) -> ExecutorResult<(i64, GoShared<TableInfo>)> {
    tidb_ddl_build::table_lock::throw_err_if_in_mem_or_sys_db(
        context
            .session_user()
            .map(|user| (user.username.as_str(), user.hostname.as_str())),
        db,
    )?;
    let (database, table) = crate::executor::get_schema_and_table_by_ident(catalog, db, name)?;
    if table.read().is_view() || table.read().is_sequence() {
        return Err(tidb_table::table_errors::ERR_UNSUPPORTED_OP
            .gen_with_stack_by_args(&[])
            .into());
    }
    let schema_id = database.read().id;
    Ok((schema_id, table))
}

/// Go `infoschema.ErrNonuniqTable`: a statement names one table twice.
fn err_nonuniq_table(table: &TableInfo) -> ExecutorError {
    tidb_infoschema::infoschema_errors::ERR_NONUNIQ_TABLE
        .gen_with_stack_by_args(&[table.name.original().into()])
        .into()
}

impl<E: ExecutorStore> Executor<'_, E> {
    /// Go's `SessionInfo{ServerID: e.uuid, SessionID: ConnectionID}`; the
    /// DDL's uuid is its owner manager's id.
    fn table_lock_session_info(&self) -> tidb_model::SessionInfo {
        tidb_model::SessionInfo {
            server_id: self.store.uuid().to_owned(),
            session_id: self.context.ddl_connection_id(),
        }
    }

    /// Go `executor.LockTables`.
    pub(crate) fn lock_tables(&mut self, locks: &[tidb_ast::TableLock]) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let context = self.context;
        let session_info = self.table_lock_session_info();
        let mut lock_tables = Vec::with_capacity(locks.len());
        let mut unique_table_id = std::collections::HashSet::new();
        for lock in locks {
            let (db, name) = split_name(&lock.table, self.current_db, "table")?;
            let (schema_id, table) = lockable_table(&catalog, context, (&db, &name))?;
            let table = table.read();
            let held = table.lock.as_ref().map(|lock| lock.read().clone());
            tidb_ddl_build::table_lock::check_table_locked(
                table.name.lowercase(),
                held.as_ref(),
                lock.lock_type,
                &session_info,
            )?;
            if !unique_table_id.insert(table.id) {
                return Err(err_nonuniq_table(&table));
            }
            lock_tables.push(tidb_model::TableLockTpInfo {
                schema_id,
                table_id: table.id,
                tp: lock.lock_type,
            });
        }
        let session_locks = context.table_lock_context();
        let unlock_tables = session_locks
            .as_ref()
            .map(|locks| locks.get_all_table_locks())
            .unwrap_or_default();
        let job = table_lock_job(
            &catalog,
            tidb_model::LockTablesArgs {
                lock_tables: lock_tables.clone(),
                unlock_tables: unlock_tables.clone(),
                session_info,
                ..Default::default()
            },
            context,
            true,
        )?;
        // Go: check admission before recording provisional session locks.
        crate::executor::check_user_ddl_job_allowed(context, ActionType::ACTION_LOCK_TABLE)?;
        // Go: added before the job, so a session killed once the job has run
        // still holds what it locked.
        if let Some(locks) = &session_locks {
            locks.add_table_lock(&lock_tables);
        }
        let result = self.do_ddl_job_wrapper(job);
        if let Some(locks) = &session_locks {
            match &result {
                Ok(()) => {
                    locks.release_table_locks(&unlock_tables);
                    locks.add_table_lock(&lock_tables);
                }
                // The owner refuses a read-only schema before it changes any
                // persisted lock: the session holds what it held.
                Err(ExecutorError::Job(error)) if error.equal(&tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE) => {
                    locks.release_table_locks(&lock_tables);
                    locks.add_table_lock(&unlock_tables);
                }
                // Any other error may follow a partial run, so the
                // provisional locks stay for the session's cleanup.
                Err(_) => {}
            }
        }
        result
    }

    /// Go `executor.UnlockTables`: none to unlock submits no job.
    pub(crate) fn unlock_tables(&mut self, unlock_tables: Vec<tidb_model::TableLockTpInfo>) -> ExecutorResult {
        if unlock_tables.is_empty() {
            return Ok(());
        }
        let catalog = self.info_schema()?;
        let job = table_lock_job(
            &catalog,
            tidb_model::LockTablesArgs {
                unlock_tables,
                session_info: self.table_lock_session_info(),
                ..Default::default()
            },
            self.context,
            false,
        )?;
        self.do_ddl_job_wrapper(job)?;
        if let Some(locks) = self.context.table_lock_context() {
            locks.release_all_table_locks();
        }
        Ok(())
    }

    /// Go `executor.CleanupTableLock`: no job when every named table is
    /// unlocked.
    pub(crate) fn cleanup_table_lock(&mut self, tables: &[tidb_ast::NamePath]) -> ExecutorResult {
        let catalog = self.info_schema()?;
        let mut unique_table_id = std::collections::HashSet::new();
        let mut cleanup_tables = Vec::with_capacity(tables.len());
        let mut unlocked = 0;
        for path in tables {
            let (db, name) = split_name(path, self.current_db, "table")?;
            let (schema_id, table) = lockable_table(&catalog, self.context, (&db, &name))?;
            let table = table.read();
            if !table.is_locked() {
                unlocked += 1;
            }
            if !unique_table_id.insert(table.id) {
                return Err(err_nonuniq_table(&table));
            }
            cleanup_tables.push(tidb_model::TableLockTpInfo {
                schema_id,
                table_id: table.id,
                ..Default::default()
            });
        }
        if cleanup_tables.len() == unlocked {
            return Ok(());
        }
        let job = table_lock_job(
            &catalog,
            tidb_model::LockTablesArgs {
                unlock_tables: cleanup_tables.clone(),
                is_cleanup: true,
                ..Default::default()
            },
            self.context,
            false,
        )?;
        self.do_ddl_job_wrapper(job)?;
        if let Some(locks) = self.context.table_lock_context() {
            locks.release_table_locks(&cleanup_tables);
        }
        Ok(())
    }
}

/// The job of a LOCK TABLES, or of an UNLOCK TABLES or ADMIN CLEANUP TABLE
/// LOCK.
fn table_lock_job(
    catalog: &SessionExtendedInfoSchema,
    mut args: tidb_model::LockTablesArgs,
    job_context: &dyn DdlSessionContext,
    lock: bool,
) -> Result<tidb_ddl_jobsubmit::JobSpec, DdlPlanError> {
    // Go names each table the job touches; an unlock skips a table dropped
    // since it was locked.
    let involving = |tables: &[tidb_model::TableLockTpInfo]| {
        tables
            .iter()
            .filter_map(|table| {
                let database = catalog.schema_by_id(table.schema_id)?;
                // Go `InfoSchema.TableByID`: a V2 image resolves the table
                // lazily rather than through `DBInfo.Deprecated.Tables`.
                let stored = catalog.table_info_by_id(table.table_id)?;
                let stored = stored.read();
                let database = database.read().name.lowercase().to_owned();
                Some(tidb_model::InvolvingSchemaInfo {
                    database: database.into(),
                    table: stored.name.lowercase().to_owned().into(),
                    ..tidb_model::InvolvingSchemaInfo::default()
                })
            })
            .collect::<Vec<_>>()
    };
    let tables = if lock {
        &args.lock_tables
    } else {
        &args.unlock_tables
    };
    let first = tables.first().ok_or_else(|| {
        DdlPlanError::Admission(DdlAdmissionError::plain(
            if lock {
                "LOCK TABLES names no table"
            } else {
                "UNLOCK TABLES names no table"
            }
            .to_owned(),
        ))
    })?;
    let mut job = session_job(
        job_context,
        if lock {
            ActionType::ACTION_LOCK_TABLE
        } else {
            ActionType::ACTION_UNLOCK_TABLE
        },
    );
    job.schema_id = first.schema_id;
    job.table_id = first.table_id;
    job.involving_schema_info = GoSharedSlice::from_vec(involving(tables));
    if !lock {
        job.query = String::new().into();
        if args.is_cleanup {
            args.session_info = tidb_model::SessionInfo::default();
        }
    }
    Ok(tidb_ddl_jobsubmit::JobSpec {
        job,
        args: JobArgsValue::LockTables(Some(GoShared::new(args))),
        id_allocated: true,
    })
}

fn lock_tables_args(
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<tidb_model::LockTablesArgs, DdlPlanError> {
    let args = tidb_model::get_lock_tables_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("lock tables job has nil args".to_owned()),
            )
        })?;
    let args = args.read().clone();
    Ok(args)
}

/// A step that changes no table.
fn no_table_write(active: &tidb_ddl_systable::ddl_job_table::ActiveDdlJob) -> DdlWrite {
    job_only_write(active.job.id, Vec::new())
}

/// Go `ddl.unlockTables`: the next table of `UnlockTables` lets go of the
/// session's lock (every holder's, for a cleanup), a version only when the
/// lock changed; a table dropped since it was locked is skipped.
fn unlock_tables(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    args: &mut tidb_model::LockTablesArgs,
    start_ts: u64,
) -> Result<DdlWrite, DdlPlanError> {
    let Some(target) = usize::try_from(args.index_of_unlock)
        .ok()
        .and_then(|index| args.unlock_tables.get(index))
        .copied()
    else {
        return Ok(no_table_write(active));
    };
    active.job.schema_id = target.schema_id;
    active.job.table_id = target.table_id;
    let write = match stored_table_by_ids(txn, target.schema_id, target.table_id)? {
        None => no_table_write(active),
        Some(stored) => {
            let stored = stored.read();
            let current = stored.lock.as_ref().map(|lock| lock.read().clone());
            match tidb_ddl_build::table_lock::unlock_table(
                current.as_ref(),
                &args.session_info,
                args.is_cleanup,
            ) {
                None => no_table_write(active),
                Some(next) => {
                    let mut info = stored.clone();
                    info.lock = next.map(GoShared::new);
                    update_version_and_table_info(txn, active, target.schema_id, &mut info, true, start_ts)?
                }
            }
        }
    };
    args.index_of_unlock += 1;
    active.job.fill_args(Some(GoShared::new(args.clone())));
    Ok(write)
}

/// The job's current table (Go `GetTableInfoAndCancelFaultJob` after the
/// step points the job at it).
fn job_table(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    target: &tidb_model::TableLockTpInfo,
) -> Result<GoShared<TableInfo>, DdlPlanError> {
    active.job.schema_id = target.schema_id;
    active.job.table_id = target.table_id;
    checked_job_table(txn, active, true)
}

/// Go `onLockTables`.
pub(super) fn on_lock_tables(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut args = lock_tables_args(active)?;
    // The session's earlier locks go first.
    if (args.index_of_unlock as usize) < args.unlock_tables.len() {
        return unlock_tables(txn, active, &mut args, start_ts).map(action_step);
    }
    // Another session's lock is checked once, before the first lock.
    if args.index_of_lock == 0 {
        for target in &args.lock_tables {
            let info = job_table(txn, active, target)?;
            let info = info.read();
            let current = info.lock.as_ref().map(|lock| lock.read().clone());
            tidb_ddl_build::table_lock::check_table_locked(
                info.name.lowercase(),
                current.as_ref(),
                target.tp,
                &args.session_info,
            )
            .map_err(|error| cancel_ddl_job(active, lock_plan_error(error)))?;
        }
    }
    let Some(target) = usize::try_from(args.index_of_lock)
        .ok()
        .and_then(|index| args.lock_tables.get(index))
        .copied()
    else {
        return Ok(action_step(no_table_write(active)));
    };
    let mut info = job_table(txn, active, &target)?.read().clone();
    let current = info.lock.as_ref().map(|lock| lock.read().clone());
    let mut lock = tidb_ddl_build::table_lock::lock_table(
        info.name.lowercase(),
        current.as_ref(),
        target.tp,
        &args.session_info,
    )
    .map_err(|error| cancel_ddl_job(active, lock_plan_error(error)))?;
    let finished = match lock.state {
        // none -> pre-lock.
        tidb_model::TableLockState::NONE => {
            lock.state = tidb_model::TableLockState::PRE_LOCK;
            false
        }
        // A public lock is a READ lock another session already holds: this
        // request needs no pre-lock.
        tidb_model::TableLockState::PRE_LOCK | tidb_model::TableLockState::PUBLIC => {
            lock.state = tidb_model::TableLockState::PUBLIC;
            true
        }
        state => {
            return Err(cancel_ddl_job(
                active,
                DdlPlanError::from(
                    tidb_dbterror::ERR_INVALID_DDL_STATE.gen_with_stack_by_args(&[
                        FormatArg::from("table lock"),
                        FormatArg::new(
                            state.to_string(),
                            state.0.to_string(),
                            "model.TableLockState",
                        ),
                    ]),
                ),
            ));
        }
    };
    lock.ts = start_ts;
    info.lock = Some(GoShared::new(lock));
    let write = update_version_and_table_info(txn, active, target.schema_id, &mut info, true, start_ts)?;
    if finished {
        args.index_of_lock += 1;
        active.job.fill_args(Some(GoShared::new(args.clone())));
        if args.index_of_lock as usize == args.lock_tables.len() {
            active.job.finish_table_job(
                JobState::DONE,
                SchemaState::PUBLIC,
                write.schema_version,
                None,
            );
        }
    }
    Ok(action_step(write))
}

/// Go `onUnlockTables`.
pub(super) fn on_unlock_tables(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    start_ts: u64,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let mut args = lock_tables_args(active)?;
    let write = unlock_tables(txn, active, &mut args, start_ts)?;
    if args.index_of_unlock as usize == args.unlock_tables.len() {
        active.job.finish_table_job(
            JobState::DONE,
            SchemaState::NONE,
            write.schema_version,
            None,
        );
    }
    Ok(action_step(write))
}
