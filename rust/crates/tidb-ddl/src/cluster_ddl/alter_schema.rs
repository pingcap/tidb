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

//! ALTER DATABASE as Go runs it: the executor's
//! `ModifySchemaCharsetAndCollate` and `ModifySchemaDefaultPlacement` queue
//! a job over the whole database, and the owner's
//! `onModifySchemaCharsetAndCollate` / `onModifySchemaDefaultPlacement`
//! update the database in one step, finishing without a new version when
//! nothing changes.

use super::add_index::{action_step, AddIndexSubmission};
use super::*;

/// Go `executor.AlterSchema`'s resolved local state, before any job runs.
pub struct AlterSchemaOptions {
    /// Go `isAlterCharsetAndCollate`, `toCharset`, `toCollate`.
    pub charset_collate: Option<(String, String)>,
    /// Go `placementPolicyRef`.
    pub placement_policy: Option<String>,
    /// Go `tiflashReplica`.
    pub tiflash_replica: Option<(u64, Vec<String>)>,
    /// Go `modifyReadOnlyOption` and `readOnly` (bf712cf67f6): `READ ONLY
    /// = 1` asks for read-only, `0` or `DEFAULT` for read-write.
    pub read_only: Option<bool>,
}

/// Go `executor.AlterSchema`: validate every option before the first job.
pub fn resolve_schema_options(
    options: &[tidb_ast::DatabaseOption],
    context: &dyn DdlSessionContext,
) -> Result<AlterSchemaOptions, DdlPlanError> {
    use tidb_ast::DatabaseOption;
    if options
        .iter()
        .filter(|o| matches!(o, DatabaseOption::SetTiFlashReplica { .. }))
        .count()
        > 1
    {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_RUN_MULTI_SCHEMA_CHANGES
                .gen_with_stack_by_args(&["set tiflash replica".into()]),
        ));
    }
    let mut charset = String::new();
    let mut collate = String::new();
    let mut alter_charset = false;
    let mut placement_policy = None;
    let mut tiflash_replica = None;
    let mut read_only = None;
    for option in options {
        let selected = match option {
            DatabaseOption::CharacterSet(value) => {
                alter_charset = true;
                Some(value.clone())
            }
            DatabaseOption::Collate(value) => {
                let info = tidb_ddl_build::column_types::get_collation_by_name(value)
                    .map_err(DdlPlanError::from_mysql_error)?;
                collate = info.name;
                alter_charset = true;
                Some(info.charset_name)
            }
            DatabaseOption::PlacementPolicy(value) => {
                placement_policy = Some(value.clone());
                None
            }
            DatabaseOption::SetTiFlashReplica { count, labels } => {
                tiflash_replica = Some((*count, labels.clone()));
                None
            }
            DatabaseOption::ReadOnly(value) => {
                // Go `databaseReadOnly`: "1" is read-only, "0" or "default"
                // read-write.
                read_only = Some(value == "1");
                None
            }
            DatabaseOption::Encryption(_) => None,
        };
        if let Some(selected) = selected {
            if charset.is_empty() {
                charset = selected;
            } else if charset != selected {
                return Err(DdlPlanError::from(
                    tidb_dbterror::ERR_CONFLICTING_DECLARATIONS
                        .gen_with_stack_by_args(&[charset.into(), selected.into()]),
                ));
            }
        }
    }
    let charset_collate = if alter_charset {
        if collate.is_empty() {
            collate = tidb_ddl_build::column_types::get_default_collation(
                &charset,
                context.default_collation_for_utf8mb4(),
            )
            .map_err(DdlPlanError::from_mysql_error)?;
        }
        Some((charset, collate))
    } else {
        None
    };
    Ok(AlterSchemaOptions {
        charset_collate,
        placement_policy,
        tiflash_replica,
        read_only,
    })
}

/// Go `executor.ModifySchemaCharsetAndCollate`.
pub fn modify_schema_charset_and_collate<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &String,
    charset: &String,
    collate: &String,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let catalog = tidb_infoschema::cluster_catalog::load_executor_info_schema(snapshot)?;
    let (name, action, args, policy) = {
        let Some(database) = find_database(&catalog, name) else {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(name.clone()).into()]),
            ));
        };
        if database.read().charset == *charset && database.read().collate == *collate {
            return Ok(Some(AddIndexSubmission::AlreadySatisfied {
                detail: format!("database `{name}` is already {charset}/{collate}"),
                warnings: Vec::new(),
            }));
        }
        (
            name,
            ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE,
            tidb_model::ModifySchemaArgs {
                to_charset: GoField::new(charset.clone().into()),
                to_collate: GoField::new(collate.clone().into()),
                ..tidb_model::ModifySchemaArgs::default()
            },
            None::<String>,
        )
    };
    let database = find_database(&catalog, name).expect("checked above");
    let mut job = session_job(job_context, action);
    job.schema_id = database.read().id;
    job.schema_name = database.read().name.lowercase().to_owned().into();
    let mut involving = vec![tidb_model::InvolvingSchemaInfo {
        database: job.schema_name.clone(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }];
    if let Some(policy) = policy {
        involving.push(tidb_model::InvolvingSchemaInfo {
            policy: policy.into(),
            mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
            ..tidb_model::InvolvingSchemaInfo::default()
        });
    }
    job.involving_schema_info = GoSharedSlice::from_vec(involving);
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::ModifySchema(Some(GoShared::new(args))),
            id_allocated: true,
        }),
        Vec::new(),
    );
    submit_built_job(snapshot, Some(built), start_ts, upgrading)
}

/// Go `executor.ModifySchemaDefaultPlacement`.
pub fn modify_schema_default_placement<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &String,
    placement_policy: &String,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let catalog = tidb_infoschema::cluster_catalog::load_executor_info_schema(snapshot)?;
    let (name, action, args, policy) = {
        if find_database(&catalog, name).is_none() {
            return Err(DdlPlanError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                    .gen_with_stack_by_args(&[(name.clone()).into()]),
            ));
        }
        if let Some(ignored) = check_ignore_placement_ddl(job_context) {
            return Ok(Some(ignored));
        }
        let reference = check_and_normalize_placement_policy(snapshot, policy_ref_named(placement_policy))?;
        let policy = reference
            .as_ref()
            .map(|reference| reference.read().name.lowercase().to_owned());
        (
            name,
            ActionType::ACTION_MODIFY_SCHEMA_DEFAULT_PLACEMENT,
            tidb_model::ModifySchemaArgs {
                policy_ref: GoField::new(reference),
                ..tidb_model::ModifySchemaArgs::default()
            },
            policy,
        )
    };
    let database = find_database(&catalog, name).expect("checked above");
    let mut job = session_job(job_context, action);
    job.schema_id = database.read().id;
    job.schema_name = database.read().name.lowercase().to_owned().into();
    let mut involving = vec![tidb_model::InvolvingSchemaInfo {
        database: job.schema_name.clone(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }];
    if let Some(policy) = policy {
        involving.push(tidb_model::InvolvingSchemaInfo {
            policy: policy.into(),
            mode: tidb_model::InvolvingSchemaInfoMode::SHARED,
            ..tidb_model::InvolvingSchemaInfo::default()
        });
    }
    job.involving_schema_info = GoSharedSlice::from_vec(involving);
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::ModifySchema(Some(GoShared::new(args))),
            id_allocated: true,
        }),
        Vec::new(),
    );
    submit_built_job(snapshot, Some(built), start_ts, upgrading)
}

/// Go `onModifySchemaCharsetAndCollate` / `onModifySchemaDefaultPlacement`.
pub(super) fn on_modify_schema_charset_and_collate(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = tidb_model::get_modify_schema_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("ALTER DATABASE job has nil args".to_owned()),
            )
        })?;
    // Go `checkSchemaExistAndCancelNotExistJob`.
    let Some(database) = job_schema(txn, active.job.schema_id)?
    else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrBadDB)
                    .generate(format!(
                        "Unknown database '(Schema ID {})'",
                        active.job.schema_id
                    )),
            ),
        ));
    };
    let mut info = database.read().clone();
    let unchanged = if active.job.type_ == ActionType::ACTION_MODIFY_SCHEMA_CHARSET_AND_COLLATE {
        let (charset, collate) = {
            let args = args.read();
            (
                args.to_charset.get().to_string(),
                args.to_collate.get().to_string(),
            )
        };
        let unchanged = info.charset == charset && info.collate == collate;
        info.charset = charset;
        info.collate = collate;
        unchanged
    } else {
        let reference = args.read().policy_ref.get();
        // Double check the policy still exists while the job runs.
        placement_policy::check_placement_policy_ref_valid_and_can_non_valid_job(txn, active, &reference)?;
        let wanted = reference.as_ref().map(|reference| reference.read().clone());
        let current = info
            .placement_policy_ref
            .as_ref()
            .map(|reference| reference.read().clone());
        let unchanged = wanted.is_some() && current == wanted;
        info.placement_policy_ref = reference;
        unchanged
    };
    if unchanged {
        active.job.finish_db_job(
            JobState::DONE,
            SchemaState::PUBLIC,
            0,
            Some(GoShared::new(database.read().clone())),
        );
        return Ok(action_step(job_only_write(active.job.id, Vec::new())));
    }
    // Go: `UpdateDatabase`, then `updateSchemaVersion`.
    let meta = txn.meta();
    meta.update_database(&info)
        .map_err(|error| job_meta_error(&meta, error))?;
    let action_type = active.job.type_;
    let (schema_version, diff) = update_schema_version(
        &meta,
        active,
        SchemaDiff {
            action_type,
            schema_id: info.id,
            ..SchemaDiff::default()
        },
    )?;
    active.job.finish_db_job(
        JobState::DONE,
        SchemaState::PUBLIC,
        schema_version,
        Some(GoShared::new(info)),
    );
    let mut write = job_only_write(active.job.id, Vec::new());
    write.schema_version = schema_version;
    write.diff = diff;
    Ok(action_step(write))
}

/// Go `ModifySchemaSetTiFlashReplica`'s checks before its job loop, over the
/// latest schema: the database exists (1049), is not a memory or system
/// schema (8200), and holds a table (Go `ErrEmptyDatabase`). Answers the
/// database's name as stored and its tables (Go `SchemaTableInfos`).
///
/// # Errors
///
/// Those three refusals.
pub fn schema_tiflash_replica_tables<'catalog>(
    catalog: &'catalog SessionExtendedInfoSchema,
    name: &str,
) -> Result<(String, Vec<GoShared<TableInfo>>), DdlPlanError> {
    let Some(database) = catalog.schema_by_name(name) else {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[name.into()]),
        )));
    };
    if tidb_metadef::is_mem_or_sys_db(database.read().name.lowercase()) {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_dbterror::ERR_UNSUPPORTED_TI_FLASH_OPERATION_FOR_SYS_OR_MEM_TABLE
                .gen_with_stack_by_args(&[]),
        )));
    }
    // Go `is.SchemaTableInfos`.
    let tables = catalog
        .schema_table_infos(database.read().name.original())
        .map_err(DdlPlanError::Meta)?;
    if tables.is_empty() {
        return Err(DdlPlanError::Admission(DdlAdmissionError::from_terror(
            &tidb_infoschema::infoschema_errors::ERR_EMPTY_DATABASE
                .gen_with_stack(format!("Empty database '{name}'")),
        )));
    }
    let name = database.read().name.original().to_owned();
    Ok((name, tables))
}

/// Go `getPendingTiFlashTableCount`'s count: tables outside the memory and
/// system schemas whose TiFlash replica is not available yet.
#[must_use]
pub fn pending_tiflash_table_count(catalog: &SessionExtendedInfoSchema) -> u32 {
    // Go `is.ListTablesWithSpecialAttribute(TiFlashAttribute)`.
    let count = catalog
        .list_tables_with_special_attribute(|table| table.tiflash_replica.is_some())
        .into_iter()
        .filter(|(database, _)| !tidb_metadef::is_mem_or_sys_db(database.lowercase()))
        .flat_map(|(_, tables)| tables)
        .filter(|table| {
            table
                .read()
                .tiflash_replica
                .as_ref()
                .is_some_and(|replica| !replica.read().available)
        })
        .count();
    u32::try_from(count).unwrap_or(u32::MAX)
}

/// Go `checkSchemaReadOnlyCompatibility` (bf712cf67f6): every TiDB in the
/// cluster advertises `SchemaReadOnly`, so none of them drops the flag.
///
/// The members are the statement's keyspace's (multi-keyspace design
/// §6.2): the info syncer a session enters for its statement, or a DDL job
/// step for its DDL, reads that keyspace's server-info entries. A member
/// serving only another keyspace never enforces this one's flag.
pub(crate) fn check_schema_read_only_compatibility() -> Result<(), DdlPlanError> {
    let servers = tidb_domain_infosync::info_syncer::get_all_server_info()
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error)))?;
    if servers.is_empty() {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
            "cannot determine whether all TiDB nodes support database read-only mode".to_owned(),
        )));
    }
    if servers.values().any(|server| !server.static_info.schema_read_only) {
        return Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
            "some TiDB nodes do not support database read-only mode; finish upgrading all nodes before enabling it"
                .to_owned(),
        )));
    }
    Ok(())
}

/// Go `executor.modifySchemaReadOnlyState` (bf712cf67f6): a job over the
/// whole database, submitted even when the flag already matches, since a
/// pending transition publishes its flag before existing transactions drain.
pub fn modify_schema_read_only_state<S: MetaSnapshot>(
    snapshot: &mut S,
    name: &String,
    read_only: bool,
    ddl_start_ts: u64,
    job_context: &dyn DdlSessionContext,
    start_ts: u64,
    upgrading: bool,
) -> Result<Option<AddIndexSubmission>, DdlPlanError> {
    let lower = name.go_to_lower();
    if tidb_metadef::is_mem_or_sys_db(&lower) {
        return Err(DdlPlanError::from(
            tidb_dbterror::ERR_ACCESS_SYSTEM_DB_REJECTED.gen_with_stack_by_args(&[lower.into()]),
        ));
    }
    if read_only {
        check_schema_read_only_compatibility()?;
    }
    let catalog = tidb_infoschema::cluster_catalog::load_executor_info_schema(snapshot)?;
    let Some(database) = find_database(&catalog, name) else {
        return Err(DdlPlanError::from(
            tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                .gen_with_stack_by_args(&[(name.clone()).into()]),
        ));
    };
    let mut job = session_job(job_context, ActionType::ACTION_MODIFY_SCHEMA_READ_ONLY);
    job.schema_id = database.read().id;
    job.schema_name = database.read().name.lowercase().to_owned().into();
    job.involving_schema_info = GoSharedSlice::from_vec(vec![tidb_model::InvolvingSchemaInfo {
        database: job.schema_name.clone(),
        table: tidb_model::job::INVOLVING_ALL.into(),
        ..tidb_model::InvolvingSchemaInfo::default()
    }]);
    let args = tidb_model::ModifySchemaArgs {
        read_only: GoField::new(read_only),
        ddl_start_ts: GoField::new(ddl_start_ts),
        ..tidb_model::ModifySchemaArgs::default()
    };
    let built = AddIndexSubmission::Job(
        Box::new(tidb_ddl_jobsubmit::JobSpec {
            job,
            args: JobArgsValue::ModifySchema(Some(GoShared::new(args))),
            id_allocated: true,
        }),
        Vec::new(),
    );
    submit_built_job(snapshot, Some(built), start_ts, upgrading)
}

/// Go `executeReadOnlyTxnQuery` requires a complete cluster transaction scan:
/// a node that cannot answer is a warning rather than an error of a cluster
/// information table.
fn execute_read_only_txn_query(
    session: &tidb_ddl_session::DdlSession,
    sql: &str,
    label: &str,
) -> Result<Vec<Vec<tidb_datatype::Datum>>, DdlPlanError> {
    let rows = tidb_ddl_build::session_pool::execute(session, sql, label, &[]).map_err(DdlPlanError::from_mysql_error)?;
    let mut scan = ReadOnlyTxnScan { sql: sql.to_owned(), rows, warnings: session.session().statement_warnings() };
    tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/afterReadOnlyTxnQuery", &mut scan);
    match scan.warnings.first() {
        Some(warning) => Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(format!(
            "incomplete transaction scan for database read-only transition: {}",
            warning.err
        )))),
        None => Ok(scan.rows),
    }
}

/// What the `afterReadOnlyTxnQuery` failpoint sees of a transaction scan.
pub struct ReadOnlyTxnScan {
    /// The statement.
    pub sql: String,
    /// Its rows.
    pub rows: Vec<Vec<tidb_datatype::Datum>>,
    /// Its warnings.
    pub warnings: Vec<tidb_context::SqlWarn>,
}

/// Go `getUncommittedTxnIDs`: the transactions other than the DDL's own,
/// started before now, that touched a table of the database.
fn get_uncommitted_txn_ids(
    txn: &mut JobTxn<'_>,
    pool: &dyn tidb_ddl_build::session_pool::DdlSessionPool,
    session: &tidb_ddl_session::DdlSession,
    target_db_id: i64,
    trx_table_name: &str,
    ddl_start_ts: u64,
) -> Result<std::collections::BTreeSet<i64>, DdlPlanError> {
    let curr_ts = pool
        .current_version()
        .map_err(|error| DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error.to_string())))?;
    let sql = format!(
        "SELECT RELATED_TABLE_IDS, ID FROM INFORMATION_SCHEMA.{trx_table_name} WHERE ID != {ddl_start_ts} AND ID < {curr_ts}"
    );
    let started = std::time::Instant::now();
    let rows = execute_read_only_txn_query(session, &sql, "get uncommitted txn id")?;
    let query_dur = started.elapsed();
    let meta = txn.meta();
    let mut ids = std::collections::BTreeSet::new();
    for row in rows {
        let txn_id = row.get(1).map_or(0, tidb_datatype::Datum::get_int64);
        let related_table_ids = row
            .first()
            .map(|datum| String::from_utf8_lossy(datum.go_bytes()).into_owned())
            .unwrap_or_default();
        if related_table_ids.is_empty() {
            continue;
        }
        for table_id in related_table_ids.split(',') {
            let id: i64 = table_id.parse().map_err(|error: std::num::ParseIntError| {
                DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(error.to_string()))
            })?;
            // A transaction can retain IDs dropped after MDL was disabled:
            // read the target database's authoritative metadata so those and
            // other databases' IDs are skipped without hiding storage errors.
            let table = meta.table(target_db_id, id).map_err(|error| job_meta_error(&meta, error))?;
            if table.is_some() {
                ids.insert(txn_id);
                break;
            }
        }
    }
    tidb_ddl_logutil::ddl_logger().info(
        "get uncommitted txn id",
        &[
            tidb_log::Field::new("txn count", tidb_log::Value::I64(ids.len() as i64)),
            tidb_log::Field::new(
                "query time",
                tidb_log::Value::Duration(i64::try_from(query_dur.as_nanos()).unwrap_or(i64::MAX)),
            ),
            tidb_log::Field::new(
                "parse time",
                tidb_log::Value::Duration(
                    i64::try_from(started.elapsed().saturating_sub(query_dur).as_nanos()).unwrap_or(i64::MAX),
                ),
            ),
        ],
    );
    Ok(ids)
}

/// Go `worker.onModifySchemaReadOnly` (bf712cf67f6): read-write goes in one
/// step; read-only publishes the flag (`StatePendingReadOnly`), waits until
/// every transaction that touched the database before it has ended, then
/// publishes again and finishes.
pub(super) fn on_modify_schema_read_only(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
    sessions: &DdlStepWorker,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    let args = tidb_model::get_modify_schema_args(&mut active.job)
        .map_err(|error| cancel_ddl_job(active, DdlPlanError::Encode(error.to_string())))?
        .ok_or_else(|| {
            cancel_ddl_job(
                active,
                DdlPlanError::Encode("ALTER DATABASE READ ONLY job has nil args".to_owned()),
            )
        })?;
    let (read_only, ddl_start_ts) = {
        let args = args.read();
        (args.read_only.get(), args.ddl_start_ts.get())
    };
    // Go `checkSchemaExistAndCancelNotExistJob`.
    let Some(database) = job_schema(txn, active.job.schema_id)? else {
        return Err(cancel_ddl_job(
            active,
            DdlPlanError::from(
                tidb_dbterror::CLASS_SCHEMA
                    .new_std(tidb_errno::errcode::ErrBadDB)
                    .generate(format!("Unknown database '(Schema ID {})'", active.job.schema_id)),
            ),
        ));
    };
    let mut info = database.read().clone();

    if active.job.schema_state == SchemaState::NONE && info.read_only == read_only {
        active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, 0, Some(GoShared::new(info)));
        return Ok(action_step(job_only_write(active.job.id, Vec::new())));
    }
    // A failed step discards its metadata writes but persists job progress.
    // Retry publication if that happened before the flag became effective.
    if active.job.schema_state == SchemaState::PENDING_READ_ONLY && info.read_only != read_only {
        active.job.schema_state = SchemaState::NONE;
    }
    let publish = |txn: &mut JobTxn<'_>,
                   active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
                   info: &tidb_model::DBInfo|
     -> Result<(i64, SchemaDiff), DdlPlanError> {
        let meta = txn.meta();
        meta.update_database(info).map_err(|error| job_meta_error(&meta, error))?;
        let action_type = active.job.type_;
        update_schema_version(
            &meta,
            active,
            SchemaDiff {
                action_type,
                schema_id: info.id,
                ..SchemaDiff::default()
            },
        )
    };
    // If the database is set to read-write from read-only, no middle state.
    if info.read_only && !read_only {
        // Record progress before any metadata mutation.
        active.job.schema_state = SchemaState::PENDING_READ_ONLY;
        info.read_only = read_only;
        let (schema_version, diff) = publish(txn, active, &info)?;
        let mut injected = Ok(());
        tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnly2ReadWrite", |_| {
            injected = Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                "mock error at read only to read write".to_owned(),
            )));
        });
        injected?;
        active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, schema_version, Some(GoShared::new(info)));
        let mut write = job_only_write(active.job.id, Vec::new());
        write.schema_version = schema_version;
        write.diff = diff;
        return Ok(action_step(write));
    }
    let mut trx_table_name = "CLUSTER_TIDB_TRX";
    tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockModifySchemaReadOnlyDDL", |_| {
        trx_table_name = "TIDB_TRX";
    });

    match active.job.schema_state {
        SchemaState::NONE => {
            if let Err(error) = check_schema_read_only_compatibility() {
                return Err(cancel_ddl_job(active, error));
            }
            // In-flight physical ingestion may continue writing after the
            // database becomes read-only: IMPORT INTO checks read-only mode
            // only at statement entry. Rollback can skip StateNone only
            // because all mutations follow this assignment.
            active.job.schema_state = SchemaState::PENDING_READ_ONLY;
            info.read_only = read_only;
            let (schema_version, diff) = match publish(txn, active, &info) {
                Ok(published) => published,
                Err(error) => return Err(cancel_ddl_job(active, error)),
            };
            let mut injected = Ok(());
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStateNone", |_| {
                injected = Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                    "mock error at StateNone".to_owned(),
                )));
            });
            injected?;
            let mut write = job_only_write(active.job.id, Vec::new());
            write.schema_version = schema_version;
            write.diff = diff;
            Ok(action_step(write))
        }
        SchemaState::PENDING_READ_ONLY => {
            let pool = sessions.sess_pool.as_ref();
            let session = pool.open_sql_session().map_err(DdlPlanError::from_mysql_error)?;
            let mut uncommitted = get_uncommitted_txn_ids(txn, pool, &session, info.id, trx_table_name, ddl_start_ts);
            tidb_failpoint::inject("github.com/pingcap/tidb/pkg/ddl/mockErrorOnModifySchemaReadOnlyStatePendingReadOnly", |_| {
                uncommitted = Err(DdlPlanError::from_mysql_error(tidb_terror::MysqlError::unknown(
                    "mock error at StatePendingReadOnly".to_owned(),
                )));
            });
            let mut uncommitted = uncommitted?;
            // Check and wait for every uncommitted transaction.
            while !uncommitted.is_empty() {
                tidb_goruntime::proc::sleep(std::time::Duration::from_millis(300));
                // The cluster table enumerates all connections even with an
                // ID predicate, so confirm the whole pending set in one scan.
                let ids = uncommitted.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
                let rows = execute_read_only_txn_query(
                    &session,
                    &format!("SELECT ID FROM INFORMATION_SCHEMA.{trx_table_name} WHERE ID IN ({ids})"),
                    "check if txns committed",
                )?;
                let active_ids: std::collections::BTreeSet<i64> = rows
                    .iter()
                    .filter_map(|row| row.first().map(tidb_datatype::Datum::get_int64))
                    .collect();
                uncommitted.retain(|txn_id| {
                    let still_active = active_ids.contains(txn_id);
                    if still_active {
                        tidb_ddl_logutil::ddl_logger().info(
                            "uncommitted txn block read only ddl",
                            &[
                                tidb_log::Field::new("txn ID", tidb_log::Value::I64(*txn_id)),
                                tidb_log::Field::new("job ID", tidb_log::Value::I64(active.job.id)),
                            ],
                        );
                    }
                    still_active
                });
                tidb_failpoint::inject_call("github.com/pingcap/tidb/pkg/ddl/checkUncommittedTxns", &mut uncommitted);
            }
            let (schema_version, diff) = publish(txn, active, &info)?;
            active.job.finish_db_job(JobState::DONE, SchemaState::PUBLIC, schema_version, Some(GoShared::new(info)));
            let mut write = job_only_write(active.job.id, Vec::new());
            write.schema_version = schema_version;
            write.diff = diff;
            Ok(action_step(write))
        }
        _ => Ok(action_step(job_only_write(active.job.id, Vec::new()))),
    }
}

/// Go `rollbackModifySchemaReadOnly` (bf712cf67f6): a job cancelled before
/// any metadata write is just cancelled; otherwise the database gets the
/// opposite of the requested flag back.
pub(super) fn rollback_modify_schema_read_only(
    txn: &mut JobTxn<'_>,
    active: &mut tidb_ddl_systable::ddl_job_table::ActiveDdlJob,
) -> Result<PersistedDdlActionStep, DdlPlanError> {
    // The execution path records progress before writing database metadata:
    // a cancelled queued job must not undo a preceding job's change.
    if active.job.schema_state == SchemaState::NONE {
        return Err(super::cancelled_ddl_job(active));
    }
    let meta = txn.meta();
    let database = meta
        .database(active.job.schema_id)
        .map_err(|error| job_meta_error(&meta, error))?;
    let args = tidb_model::get_modify_schema_args(&mut active.job)
        .map_err(|error| DdlPlanError::Encode(error.to_string()))?
        .ok_or_else(|| DdlPlanError::Encode("ALTER DATABASE READ ONLY job has nil args".to_owned()))?;
    let mut info = database.unwrap_or_default();
    info.read_only = !args.read().read_only.get();
    meta.update_database(&info).map_err(|error| job_meta_error(&meta, error))?;
    let action_type = active.job.type_;
    let (schema_version, diff) = update_schema_version(
        &meta,
        active,
        SchemaDiff {
            action_type,
            schema_id: info.id,
            ..SchemaDiff::default()
        },
    )?;
    active.job.state = JobState::ROLLBACK_DONE;
    active.job.schema_state = SchemaState::NONE;
    if active.job.error.is_none() {
        active.job.error = Some(GoShared::new(
            tidb_dbterror::ERR_CANCELLED_DDL_JOB.generate(tidb_errno::errname::ErrCancelledDDLJob.raw),
        ));
    }
    let mut write = job_only_write(active.job.id, Vec::new());
    write.schema_version = schema_version;
    write.diff = diff;
    Ok(action_step(write))
}

/// Go `checkSchemaReadOnlyBeforeJob` (bf712cf67f6): closes the gap between
/// statement preprocessing and a queued DDL's execution. Shared dependencies
/// are read sources; a missing database is left to the operation's own
/// error.
pub(super) fn check_schema_read_only_before_job(
    txn: &mut JobTxn<'_>,
    catalog: &SessionExtendedInfoSchema,
    job: &tidb_model::Job,
) -> Result<(), DdlPlanError> {
    for target in job.get_involving_schema_info().snapshot() {
        let database = target.database.to_string();
        if target.mode != tidb_model::InvolvingSchemaInfoMode::EXCLUSIVE
            || database == tidb_model::job::INVOLVING_NONE
            || database == tidb_model::job::INVOLVING_ALL
        {
            continue;
        }
        let Some(latest) = find_database(catalog, &database) else {
            continue;
        };
        let id = latest.read().id;
        let meta = txn.meta();
        let stored = meta.database(id).map_err(|error| job_meta_error(&meta, error));
        tidb_failpoint::inject_call(
            "github.com/pingcap/tidb/pkg/ddl/afterSchemaReadOnlyPrecheckRead",
            &mut (job.id, stored.is_err()),
        );
        if let Some(stored) = stored? {
            if stored.read_only {
                return Err(DdlPlanError::from(
                    tidb_dbterror::ERR_SCHEMA_IN_READ_ONLY_MODE
                        .gen_with_stack_by_args(&[stored.name.original().to_owned().into()]),
                ));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod keyspace_member_tests {
    use std::sync::Arc;

    use tidb_domain_infosync::info_syncer::{enter, InfoSyncer};
    use tidb_domain_serverinfo::serverinfo::ServerInfo;
    use tidb_domain_serverinfo::serverinfo_syncer::{set_global_syncer, StaticMembers, Syncer};

    use super::check_schema_read_only_compatibility;

    fn member(id: &str, schema_read_only: bool) -> ServerInfo {
        let mut info = ServerInfo::default();
        id.clone_into(&mut info.static_info.id);
        info.static_info.schema_read_only = schema_read_only;
        info
    }

    /// One keyspace's info syncer, over a server-info syncer whose members
    /// are `members` (this node first).
    fn keyspace(members: Vec<ServerInfo>) -> Arc<InfoSyncer> {
        let syncer = Syncer::new(
            members[0].clone(),
            Some(Arc::new(StaticMembers::new(members))),
        );
        let info_syncer = Arc::new(InfoSyncer::default());
        info_syncer.init_server_info_syncer(Some(Arc::new(syncer)));
        info_syncer
    }

    /// A mixed fleet: this node serves keyspaces A (the process's) and B,
    /// and an older TiDB without read-only support serves only B. B's
    /// ALTER DATABASE READ ONLY (its submission and its job step both enter
    /// B's info syncer) must see that member; A's must not.
    #[test]
    fn schema_read_only_checks_the_statement_keyspaces_members() {
        let a = keyspace(vec![member("node", true)]);
        let b = keyspace(vec![member("node", true), member("b-only-old", false)]);
        set_global_syncer(a.server_info_syncer());
        let in_a = {
            let _entered = enter(Arc::clone(&a));
            check_schema_read_only_compatibility()
        };
        let in_b = {
            let _entered = enter(Arc::clone(&b));
            check_schema_read_only_compatibility()
        };
        set_global_syncer(None);
        in_a.expect("every member of A supports read-only mode");
        let error = in_b.expect_err("B's older member does not support read-only mode");
        assert!(
            format!("{error:?}").contains("do not support database read-only"),
            "{error:?}"
        );
    }
}
