//! Go's ADMIN executors and the `SimpleExec` arms that touch no user table.
//!
//! `ADMIN CHECK TABLE` / `ADMIN CHECK INDEX`: the `AdminStmt::AdminCheck` arm
//! of the session's ADMIN dispatch.
//!
//! The check itself lives in `crate::admin_check` (which mirrors Go
//! `pkg/executor/check_table_index.go`); this file is only the statement
//! seam -- name resolution, the output SHAPE, and the refusals.
//!
//! # The shapes, from TiDB's own recording
//!
//! From `tests/integrationtest/r/util/admin.result` and
//! `tests/integrationtest/r/executor/admin.result`, which are TiDB's oracle
//! and are only ever read here:
//!
//! - `admin check table t;` -- NO output at all: Go's `CheckTable` plan has
//!   an EMPTY schema, so the server sends an OK packet, not a zero-column
//!   result set (see [`admin_check_passed`]). Producing nothing is the whole
//!   success contract, which is exactly why the check underneath must be
//!   real: an `Ok` returned without reading a byte is indistinguishable from
//!   a passing check, and would be a success return that is not one.
//! - `admin check index t idx;` -- also no output; the same consistency
//!   check, narrowed to one index.
//! - `admin check index t idx (2, 4);` -- a RESULT SET: the indexed columns
//!   followed by `extra_handle`, in index order, for the rows whose handle
//!   falls in a half-open interval.
//!
//! # What this refuses, by name
//!
//! A table whose rows are not stored as index-bearing bytes has no index
//! entries to check against, so `ADMIN CHECK` over one is REFUSED rather than
//! answered OK. Same for the multi-table `ADMIN CHECK TABLE t1, t2` form,
//! which Go's own planner rejects.

use tidb_meta::BdrRoleStore;
use tidb_datatype::{Datum, FieldType, FieldTypeCode};

use crate::DriverError;
use crate::StmtOutput;

/// Go `SimpleExec.executeFlush`.
///
/// Most targets are accepted and do nothing observable here: the counters and
/// caches they reset are per-instance, and this node re-reads accounts from
/// the cluster rather than holding the privilege cache Go notifies. The two
/// that are NOT no-ops keep Go's exact answers.
///
/// `keyspace` is the session's: a multi-keyspace node counts client errors
/// per keyspace.
pub fn flush_stmt(flush: &tidb_ast::FlushStmt, keyspace: &str) -> Result<StmtOutput, DriverError> {
    match &flush.target {
        tidb_ast::FlushStmtType::Tables { read_lock, .. } => {
            if *read_lock {
                // Go returns this as a plain error, double space and all.
                return Err(DriverError::unsupported(
                    "FLUSH TABLES WITH READ LOCK is not supported.  Please use @@tidb_snapshot",
                ));
            }
        }
        // Go `plugin.NotifyFlush` fails for a name no loaded plugin answers
        // to, and no plugin framework runs here, so every name fails.
        tidb_ast::FlushStmtType::TiDbPlugins(plugins) => {
            if let Some(name) = plugins.first() {
                return Err(DriverError::unsupported(format!(
                    "plugin '{name}' not found"
                )));
            }
        }
        // Go `executeFlushStatsDeltaOnCurrentInstance` dumps the domain's
        // buffered deltas through the statistics handle: the session's node
        // routes the statement to its statistics service.
        tidb_ast::FlushStmtType::StatsDelta { .. } => {
            return Err(DriverError::unsupported(
                "statistics statements run on the session's node",
            ));
        }
        tidb_ast::FlushStmtType::ClientErrorsSummary => {
            let keyspace = if tidb_keyspace::is_multi_keyspace_mode() { keyspace } else { "" };
            tidb_errno::infoschema::flush_stats_in(keyspace);
        }
        tidb_ast::FlushStmtType::Status
        | tidb_ast::FlushStmtType::Privileges
        | tidb_ast::FlushStmtType::Hosts
        | tidb_ast::FlushStmtType::Logs(_) => {}
    }
    Ok(StmtOutput::Done(true))
}

/// Go `ShowDDLExec`'s six columns. The rows come from the session, which owns
/// the node identity and the followed schema version.
pub fn show_ddl_output(rows: &[Vec<Datum>]) -> StmtOutput {
    let varchar = |size: i64| FieldType::new(FieldTypeCode::Varchar).with_flen(size);
    StmtOutput::Rows {
        columns: vec![
            (
                "SCHEMA_VER".to_owned(),
                FieldType::new(FieldTypeCode::LongLong).with_flen(4),
            ),
            ("OWNER_ID".to_owned(), varchar(64)),
            ("OWNER_ADDRESS".to_owned(), varchar(32)),
            ("RUNNING_JOBS".to_owned(), varchar(256)),
            ("SELF_ID".to_owned(), varchar(64)),
            ("QUERY".to_owned(), varchar(256)),
        ],
        rows: rows.to_vec(),
    }
}

/// Go `ShowImports`, which `buildShowSchema` has no case for: this tier
/// answers the empty `Job_ID | State` listing.
pub fn show_imports() -> StmtOutput {
    StmtOutput::Rows {
        columns: vec![
            ("Job_ID".to_owned(), FieldType::new(FieldTypeCode::LongLong)),
            ("State".to_owned(), FieldType::new(FieldTypeCode::Varchar)),
        ],
        rows: Vec::new(),
    }
}

/// Go's ADMIN executors (`ShowDDLJobsExec`, `ShowDDLJobQueriesExec`,
/// `ShowSlowExec`, `ChecksumTableExec`, `SplitTableRegionExec`,
/// `CancelDDLJobsExec` and its siblings) over the session primitives.
/// Go `executor.TakeSnapshot`: the workload repository's manual snapshot,
/// installed by the repository when it is set up (`SetupRepository`).
pub type TakeSnapshot = std::sync::Arc<dyn Fn() -> Result<(), tidb_terror::MysqlError> + Send + Sync>;

/// Go `processJobs`' answer when `mysql.tidb_ddl_job` holds none of the
/// ids: `ErrDDLJobNotFound` for each.
#[must_use]
pub fn ddl_jobs_not_found(job_ids: &[i64]) -> Vec<Option<String>> {
    job_ids
        .iter()
        .map(|job_id| Some(format!("[ddl:8224]DDL Job:{job_id} not found")))
        .collect()
}

/// The administrative statements a session runs (ADMIN, KILL, SHUTDOWN and the
/// other server controls), as Go's `executor` package's executors for them.
pub trait AdminExec: crate::index_advisor::RecommendIndexExec {
    /// The keyspace whose slow-query memory `ADMIN SHOW SLOW` reads and for
    /// which BACKUP and RESTORE run (the session's; design §6.8).
    fn slow_query_keyspace(&self) -> String {
        String::new()
    }
    /// Go `admin.getCount`: `ExecRestrictedSQL(ctx,
    /// []OptionFuncAlias{ExecOptionWithSnapshot(snapshot)}, sql)` under
    /// `kv.InternalTxnAdmin`, run while `CheckIndicesCount` holds the
    /// session's `OptimizerUseInvisibleIndexes` on ("Here we need check all
    /// indexes, includes invisible index").
    fn admin_check_count(&mut self, sql: &str, snapshot: u64) -> Result<i64, DriverError>;
    /// Go `SQLBindExec.reloadBindings`: `BindingHandle().
    /// LoadFromStorageToCache(true, false)`.
    fn reload_bindings(&mut self) -> Result<(), DriverError>;
    /// Go `DDLJobRetriever.initial`: the running jobs, then the meta
    /// history newest first, read on a fresh system-session transaction.
    fn all_ddl_jobs(&mut self) -> Result<(Vec<tidb_model::Job>, Vec<tidb_model::Job>), DriverError>;
    /// Resolves a written table path against the current database.
    fn split_table_path(
        &self,
        path: &[tidb_ast::Name],
    ) -> Result<(String, String), DriverError> {
        match path {
            [name] => Ok((self.require_current_database()?.to_owned(), name.to_string())),
            [database, name] => Ok((database.to_string(), name.to_string())),
            _ => Err(DriverError::unsupported("empty table name")),
        }
    }

    /// go `SplitTableRegionExec` / `SplitIndexRegionExec`
    /// (`pkg/executor/split.go`): one `(TOTAL_SPLIT_REGION,
    /// SCATTER_FINISH_RATIO)` row.
    fn split_region_stmt(
        &mut self,
        split: &tidb_ast::SplitRegionStmt,
    ) -> Result<StmtOutput, DriverError> {
        let (database, name) = self.split_table_path(&split.table)?;
        let current_db = self.session_vars().current_db.clone();
        let ctx = self.statement_context(false);
        let wait_finish = self
            .session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_WAIT_SPLIT_REGION_FINISH)
            .is_ok_and(|value| value.eq_ignore_ascii_case("ON") || value == "1");
        let timeout = self.session_vars().split_region_timeout();
        let mut resolved = false;
        let row = self.with_catalog_mut(|catalog| {
            let catalog = &*catalog;
            // Go splits whatever `TableInfo` the name has: a view or a
            // sequence has no index and an implicit row handle.
            let without_rows = |id: i64, name: &str| {
                tidb_table::tables::TableCommon::loaded(
                    tidb_model::TableInfo {
                        id,
                        name: tidb_ast::CiString::new(name),
                        ..Default::default()
                    },
                    Vec::new(),
                )
            };
            let built;
            let table = match catalog.table_in(&database, &name) {
                Some(crate::TableEntry::Kv(table)) => &**table,
                Some(crate::TableEntry::View(view)) => {
                    built = without_rows(view.read().id, view.read().name.original());
                    &built
                }
                Some(crate::TableEntry::Sequence(sequence)) => {
                    built = without_rows(sequence.id, &sequence.name);
                    &built
                }
                None => {
                    return Err(DriverError::from(
                        tidb_infoschema::err_table_not_exists(&tidb_hack::go_to_lower(&database), &name),
                    ))
                }
            };
            resolved = true;
            crate::split_region::split_region(split, table, catalog, &current_db, &ctx, wait_finish, timeout)
        });
        if !resolved {
            self.set_compile_failed();
        }
        let row = row?;
        Ok(StmtOutput::Rows {
            columns: crate::split_region::build_split_regions_schema(),
            rows: vec![row],
        })
    }

    /// go `ChecksumTableExec` (`pkg/executor/checksum.go`), built by
    /// `buildChecksumTable`: one coprocessor checksum request per physical
    /// table (the table's own ID plus every partition) and per public index
    /// on each, all at the statement's snapshot, folded per table by
    /// `updateChecksumResponse` (see [`crate::checksum`]). One
    /// `(Db_name, Table_name, Checksum_crc64_xor, Total_kvs, Total_bytes)`
    /// row per distinct table, the schema of `buildChecksumTableSchema`.
    fn admin_checksum_stmt(
        &mut self,
        tables: &[tidb_ast::NamePath],
    ) -> Result<StmtOutput, DriverError> {
        let mut paths = Vec::with_capacity(tables.len());
        for path in tables {
            paths.push(self.split_table_path(path)?);
        }
        let contexts = self.with_catalog_mut(|catalog| {
            let mut contexts = Vec::with_capacity(paths.len());
            for (database, name) in &paths {
                match catalog.table_in(database, name) {
                    // Go `checkAdminCheckTableGrammar` (`preprocess.go:908`).
                    Some(crate::TableEntry::Kv(table)) if table.is_temporary() => {
                        return Err(DriverError::from(
                            tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                                .gen_with_stack_by_args(&["admin checksum table".into()]),
                        ));
                    }
                    Some(crate::TableEntry::Kv(table)) => {
                        contexts.push(crate::checksum::ChecksumContext::new(
                            database, table,
                        ));
                    }
                    Some(crate::TableEntry::View(view)) => {
                        contexts.push(crate::checksum::ChecksumContext::without_rows(
                            database, view.read().name.original(), view.read().id,
                        ));
                    }
                    Some(crate::TableEntry::Sequence(sequence)) => {
                        contexts.push(crate::checksum::ChecksumContext::without_rows(
                            database, &sequence.name, sequence.id,
                        ));
                    }
                    None => {
                        return Err(DriverError::from(
                            tidb_infoschema::err_table_not_exists(&tidb_hack::go_to_lower(&database), &name),
                        ))
                    }
                }
            }
            Ok(contexts)
        });
        let contexts = self.compile_step(contexts)?;
        // Go `getChecksumTableConcurrency`.
        let concurrency = self
            .session_vars()
            .system_value(tidb_vardef::tidb_vars::TIDB_CHECKSUM_TABLE_CONCURRENCY)
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(4);
        let explicit_request_source_type = self
            .session_vars()
            .explicit_request_source_type().to_owned();
        let ctx = self.statement_context(false);
        // Go `GetClient()` and `getSnapshotTS()`: the session transaction's
        // coprocessor client and snapshot.
        let store = crate::statement_store(&ctx);
        let (client, start_ts) = match store.client() {
            Some(client) => (Some(client), store.start_ts()),
            None => (None, 0),
        };
        let tables = crate::checksum::ChecksumTableExec::new(
            contexts,
            client,
            start_ts,
            explicit_request_source_type,
            &ctx,
        )
        .run(usize::try_from(concurrency).unwrap_or(1))?;
        let rows = tables
            .into_iter()
            .map(|table| {
                vec![
                    Datum::Bytes(table.db_name.into_bytes()),
                    Datum::Bytes(table.table_name.into_bytes()),
                    Datum::UInt(table.response.checksum()),
                    Datum::UInt(table.response.total_kvs()),
                    Datum::UInt(table.response.total_bytes()),
                ]
            })
            .collect();
        let ulonglong = || unsigned_column(FieldTypeCode::LongLong);
        Ok(StmtOutput::Rows {
            columns: vec![
                ("Db_name".to_owned(), FieldType::new(FieldTypeCode::Varchar)),
                ("Table_name".to_owned(), FieldType::new(FieldTypeCode::Varchar)),
                ("Checksum_crc64_xor".to_owned(), ulonglong()),
                ("Total_kvs".to_owned(), ulonglong()),
                ("Total_bytes".to_owned(), ulonglong()),
            ],
            rows,
        })
    }

    /// Go `CancelJobs` / `PauseJobs` / `ResumeJobs` on a system session
    /// (`CommandDDLJobsExec.Open`): one error per id, printed as Go's `%v`,
    /// `None` where the command succeeded. A session without the domain's
    /// DDL finds no job, as Go's command does in an empty
    /// `mysql.tidb_ddl_job`.
    ///
    /// # Errors
    ///
    /// The command's transaction error.
    fn command_ddl_jobs(
        &mut self,
        kind: tidb_ast::AdminDdlJobControlKind,
        job_ids: &[i64],
    ) -> Result<Vec<Option<String>>, DriverError> {
        let _ = kind;
        Ok(ddl_jobs_not_found(job_ids))
    }

    /// Go `CommandDDLJobsExec` (`pkg/executor/operate_ddl_jobs.go`): one
    /// `(JOB_ID, RESULT)` row per requested id, `successful` or the id's
    /// `error: %v`.
    fn ddl_job_control_stmt(
        &mut self,
        control: &tidb_ast::AdminDdlJobControlStmt,
    ) -> Result<StmtOutput, DriverError> {
        let varchar = || FieldType::new(FieldTypeCode::Varchar);
        let errs = self.command_ddl_jobs(control.kind, &control.job_ids)?;
        let rows = control
            .job_ids
            .iter()
            .zip(errs)
            .map(|(job_id, err)| {
                let result =
                    err.map_or_else(|| "successful".to_owned(), |err| format!("error: {err}"));
                vec![
                    Datum::Bytes(job_id.to_string().into_bytes()),
                    Datum::Bytes(result.into_bytes()),
                ]
            })
            .collect();
        Ok(StmtOutput::Rows {
            columns: vec![
                ("JOB_ID".to_owned(), varchar()),
                ("RESULT".to_owned(), varchar()),
            ],
            rows,
        })
    }

    /// go `buildShowSlowSchema` (`pkg/planner/core/planbuilder.go:3340`)
    /// rendered over the recorded slow statements.
    fn admin_show_slow_stmt(
        &mut self,
        show: &tidb_ast::AdminShowSlowStmt,
    ) -> Result<StmtOutput, DriverError> {
        use tidb_datatype::{from_go_time, Time, TimeType};
        let records = tidb_domain::topn_slow_query::show_slow_query(&self.slow_query_keyspace(), &show.mode, show.count);
        let varchar = || FieldType::new(FieldTypeCode::Varchar);
        let rows = records
            .into_iter()
            .map(|record| {
                let start: chrono::DateTime<chrono::Local> = record
                    .start
                    .unwrap_or(std::time::SystemTime::UNIX_EPOCH)
                    .into();
                let nanos = record.duration.subsec_nanos() as i64
                    + i64::try_from(record.duration.as_secs()).unwrap_or(0) * 1_000_000_000;
                vec![
                    // The text carries a byte that is not UTF-8 as its
                    // `raw_bytes` escape; Go's string holds the byte.
                    Datum::Bytes(tidb_hack::raw_bytes::string_into_bytes(record.sql)),
                    Datum::new_time(
                        Time::new(
                            from_go_time(start),
                            TimeType::Timestamp,
                            6,
                        )
                        .unwrap_or_else(|_| {
                            Time::new(
                                from_go_time(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH.with_timezone(&chrono::Local)),
                                TimeType::Timestamp,
                                0,
                            )
                            .expect("fsp 0 is valid")
                        }),
                    ),
                    Datum::new_duration(
                        tidb_datatype::MySqlDuration::from_nanoseconds(nanos, 6)
                            .unwrap_or_else(|_| {
                                tidb_datatype::MySqlDuration::from_nanoseconds(0, 0)
                                    .expect("fsp 0 is valid")
                            }),
                    ),
                    Datum::Bytes(record.detail.into_bytes()),
                    Datum::Int(i64::from(record.succ)),
                    Datum::UInt(record.conn_id),
                    Datum::UInt(record.txn_ts),
                    Datum::Bytes(record.user.into_bytes()),
                    Datum::Bytes(record.db.into_bytes()),
                    Datum::Bytes(record.table_ids.into_bytes()),
                    Datum::Bytes(record.index_names.into_bytes()),
                    Datum::Int(i64::from(record.internal)),
                    Datum::Bytes(record.digest.into_bytes()),
                    Datum::Bytes(record.sess_alias.into_bytes()),
                    Datum::UInt(record.ia_remote_read_segment_count),
                    Datum::UInt(record.ia_remote_read_segment_size),
                    Datum::Real(record.ia_remote_read_segment_wait_time.as_secs_f64()),
                ]
            })
            .collect();
        Ok(StmtOutput::Rows {
            columns: vec![
                ("SQL".to_owned(), varchar()),
                ("START".to_owned(), unsigned_column(FieldTypeCode::Timestamp)),
                ("DURATION".to_owned(), unsigned_column(FieldTypeCode::Duration)),
                ("DETAILS".to_owned(), varchar()),
                ("SUCC".to_owned(), unsigned_column(FieldTypeCode::Tiny)),
                ("CONN_ID".to_owned(), unsigned_column(FieldTypeCode::LongLong)),
                ("TRANSACTION_TS".to_owned(), unsigned_column(FieldTypeCode::LongLong)),
                ("USER".to_owned(), varchar()),
                ("DB".to_owned(), varchar()),
                ("TABLE_IDS".to_owned(), varchar()),
                ("INDEX_IDS".to_owned(), varchar()),
                ("INTERNAL".to_owned(), unsigned_column(FieldTypeCode::Tiny)),
                ("DIGEST".to_owned(), varchar()),
                ("SESSION_ALIAS".to_owned(), varchar()),
                (
                    "IA_REMOTE_READ_SEGMENT_COUNT".to_owned(),
                    unsigned_column(FieldTypeCode::LongLong),
                ),
                (
                    "IA_REMOTE_READ_SEGMENT_SIZE".to_owned(),
                    unsigned_column(FieldTypeCode::LongLong),
                ),
                (
                    "IA_REMOTE_READ_SEGMENT_WAIT_TIME".to_owned(),
                    unsigned_column(FieldTypeCode::Double),
                ),
            ],
            rows,
        })
    }

    /// Go `ShowDDLJobQueriesExec` / `ShowDDLJobQueriesWithRangeExec`: the
    /// queries of the named jobs, searched in the running jobs and the newest
    /// ten history jobs (the range form: the newest `offset + count`).
    fn admin_show_ddl_job_queries_stmt(
        &mut self,
        show: &tidb_ast::AdminShowDdlJobQueriesStmt,
    ) -> Result<StmtOutput, DriverError> {
        /// Go `ddl.DefNumHistoryJobs`.
        const DEF_NUM_HISTORY_JOBS: usize = 10;
        let history_limit = match show {
            tidb_ast::AdminShowDdlJobQueriesStmt::JobIds(_) => DEF_NUM_HISTORY_JOBS,
            tidb_ast::AdminShowDdlJobQueriesStmt::Limit { offset, count } => {
                usize::try_from(offset.saturating_add(*count)).unwrap_or(usize::MAX)
            }
        };
        let (running, history) = self.all_ddl_jobs()?;
        // Deduplicated by job id, running jobs first.
        let mut seen = std::collections::BTreeSet::new();
        let jobs = running
            .iter()
            .chain(history.iter().take(history_limit))
            .filter(|job| seen.insert(job.id))
            .collect::<Vec<_>>();
        let varchar = || FieldType::new(FieldTypeCode::Varchar);
        let text = |value: &str| Datum::Bytes(value.as_bytes().to_vec());
        match show {
            tidb_ast::AdminShowDdlJobQueriesStmt::JobIds(ids) => {
                // Go's executor answers nothing once the named ids are at
                // least as many as the jobs it found.
                let rows = if ids.len() >= jobs.len() {
                    Vec::new()
                } else {
                    ids.iter()
                        .flat_map(|id| {
                            jobs.iter()
                                .filter(move |job| job.id == *id)
                                .map(|job| vec![text(&job.query.to_utf8_lossy_go())])
                        })
                        .collect()
                };
                Ok(StmtOutput::Rows {
                    columns: vec![("QUERY".to_owned(), varchar())],
                    rows,
                })
            }
            tidb_ast::AdminShowDdlJobQueriesStmt::Limit { offset, count } => {
                let offset = usize::try_from(*offset).unwrap_or(usize::MAX);
                let end = offset.saturating_add(usize::try_from(*count).unwrap_or(usize::MAX));
                let rows = if offset > jobs.len() {
                    Vec::new()
                } else {
                    jobs.iter()
                        .enumerate()
                        .skip(offset)
                        .take_while(|(index, _)| *index < end)
                        .map(|(_, job)| vec![text(&job.id.to_string()), text(&job.query.to_utf8_lossy_go())])
                        .collect()
                };
                Ok(StmtOutput::Rows {
                    columns: vec![
                        ("JOB_ID".to_owned(), varchar()),
                        ("QUERY".to_owned(), varchar()),
                    ],
                    rows,
                })
            }
        }
    }

    /// Go `ShowDDLJobsExec`: the newest `job_number` jobs of the DDL history
    /// (Go's `DefNumHistoryJobs`, ten, when the statement names none), each
    /// rendered by `appendJobToChunk` with its COMMENTS, a multi-schema
    /// change followed by its sub-jobs. The statement checks no table
    /// privilege.
    fn admin_show_ddl_jobs_stmt(
        &mut self,
        show: &tidb_ast::AdminShowDdlJobsStmt,
    ) -> Result<StmtOutput, DriverError> {
        /// Go `ddl.DefNumHistoryJobs`.
        const DEF_NUM_HISTORY_JOBS: usize = 10;
        // Go `buildAdmin`: `LogicalShowDDLJobs` under the WHERE's selection.
        let ctx = self.statement_context(false);
        let current_db = self.session_vars().current_db.clone();
        let planned = self.with_catalog_mut(|catalog| {
            crate::driver::plan_admin_show_ddl_jobs(
                show.job_number,
                show.where_clause.as_ref(),
                catalog,
                &current_db,
                &ctx,
            )
        });
        let mut physical = self.compile_step(planned)?;
        if let Some(leaf) = crate::driver::physical_show_ddl_jobs_of(&physical) {
            let job_number = if leaf.job_number > 0 {
                usize::try_from(leaf.job_number).unwrap_or(usize::MAX)
            } else {
                DEF_NUM_HISTORY_JOBS
            };
            let plan_id = leaf.base.base.id();
            // Go `ShowDDLJobsExec.Next`: every running job, then at most
            // `job_number` history jobs.
            let (running, history) = self.all_ddl_jobs()?;
            // Go `ShowDDLJobsExec.Open`: names resolve through the
            // statement's InfoSchema (`DDLJobRetriever.is = e.is`), times
            // through the session's zone (`TZLoc`).
            let tz = ctx.location();
            let rows = self.with_catalog_mut(|catalog| {
                Ok(running
                    .iter()
                    .chain(history.iter().take(job_number))
                    .flat_map(|job| crate::ddl_jobs::ddl_job_rows(job, true, catalog, &tz))
                    .collect::<Vec<_>>())
            })?;
            ctx.show_retrieval().supply(plan_id, rows);
        }
        ctx.set_reading_rows();
        let (columns, rows) = self.with_catalog_retrieving(&ctx, |catalog| {
            crate::driver::open_show_plan(&mut physical, catalog, &ctx)?.collect()
        })?;
        Ok(StmtOutput::Rows { columns, rows })
    }

    /// Go `CheckTableExec` / `CheckIndexRangeExec`.
    fn admin_check_stmt(
        &mut self,
        check: &tidb_ast::AdminCheckStmt,
    ) -> Result<StmtOutput, DriverError> {
        match check {
            tidb_ast::AdminCheckStmt::Table { tables } => {
                let [path] = tables.as_slice() else {
                    // Go's parser accepts the list and its planner then
                    // refuses it; refusing here keeps the same outcome.
                    return Err(DriverError::unsupported(
                        "ADMIN CHECK TABLE checks one table at a time",
                    ));
                };
                let (database, name) = self.split_table_path(path)?;
                self.run_admin_check(&database, &name, None, "admin check table")?;
                Ok(admin_check_passed())
            }
            tidb_ast::AdminCheckStmt::Index {
                table,
                index,
                handle_ranges,
            } => {
                let (database, name) = self.split_table_path(table)?;
                if handle_ranges.is_empty() {
                    self.run_admin_check(&database, &name, Some(index), "admin check index")?;
                    return Ok(admin_check_passed());
                }
                self.admin_check_index_range(&database, &name, index, handle_ranges)
            }
        }
    }

    /// Go `buildCheckIndexSchema` and `CheckIndexRangeExec`: the index's
    /// own entries, read over the whole index in order, whose handle falls
    /// in one of the ranges -- each index column under its column's type,
    /// then `extra_handle`.
    fn admin_check_index_range(
        &mut self,
        database: &str,
        name: &str,
        index_name: &str,
        handle_ranges: &[tidb_ast::AdminCheckHandleRange],
    ) -> Result<StmtOutput, DriverError> {
        let table_info = self.with_catalog_mut(|catalog| {
            if matches!(
                catalog.table_in(database, name),
                Some(crate::TableEntry::View(_) | crate::TableEntry::Sequence(_))
            ) {
                return Err(DriverError::Mysql(crate::MysqlError::unknown(format!(
                    "index {} not found",
                    index_name.to_lowercase()
                ))));
            }
            let table = admin_check_table_mut(catalog, database, name, "admin check index")?;
            Ok(table.read_meta().clone())
        });
        let table_info = self.compile_step(table_info)?;
        let lower = index_name.to_lowercase();
        let cols = table_info.cols();
        let mut columns = Vec::new();
        let mut index_info = None;
        for idx_info in table_info.indices.iter_deref() {
            let idx_info = idx_info.read();
            if idx_info.name.lowercase() != lower {
                continue;
            }
            for idx_col in idx_info.columns.iter_deref() {
                let idx_col = idx_col.read();
                let col = usize::try_from(idx_col.offset)
                    .ok()
                    .and_then(|offset| cols.get(offset))
                    .ok_or_else(|| DriverError::unsupported("an index column is not a public table column"))?;
                columns.push((idx_col.name.original().to_owned(), col.read().field_type.clone()));
            }
            columns.push((
                "extra_handle".to_owned(),
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::LongLong),
            ));
            index_info = Some(idx_info.clone());
        }
        let Some(index_info) = index_info else {
            return self.compile_step(Err(DriverError::Mysql(crate::MysqlError::unknown(format!("index {lower} not found")))));
        };
        let ctx = self.statement_context(false);
        let store = ctx
            .txn_store()
            .ok_or_else(|| DriverError::unsupported("ADMIN CHECK INDEX reads through the statement's store"))?;
        let client = store
            .client()
            .ok_or_else(|| DriverError::unsupported("the store has no coprocessor client"))?;
        let start_ts = store.start_ts();
        let schema = tidb_expr::schema::Schema::new(
            columns
                .iter()
                .map(|(_, field_type)| {
                    let mut column = tidb_expr::column::Column::default();
                    column.ret_type = Some(tidb_datatype::SharedFieldType::new(field_type.clone()));
                    column
                })
                .collect(),
        );
        let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
        // Go `newBaseExecutor`: the session's `AllocPool`.
        let meta = tidb_executor_internal_exec::ExecutorMeta::new(schema, 0, init_cap, max_chunk_size)
            .with_alloc_pool(ctx.chunk_allocator());
        let field_types = meta.ret_field_types().to_vec();
        let mut exec = crate::check_index_range::CheckIndexRangeExec::new(
            meta,
            ctx.clone(),
            client,
            table_info,
            index_info,
            handle_ranges.to_vec(),
            start_ts,
        );
        crate::Executor::open(&mut exec)?;
        let mut rows = Vec::new();
        let mut chunk = crate::Executor::new_chunk(&exec);
        let drained = loop {
            if let Err(error) = crate::Executor::next(&mut exec, &mut chunk) {
                break Err(error);
            }
            if chunk.num_rows() == 0 {
                break Ok(());
            }
            for i in 0..chunk.num_rows() {
                let row = chunk.get_row(i);
                rows.push(field_types.iter().enumerate().map(|(col, tp)| row.get_datum(col, tp)).collect());
            }
        };
        crate::Executor::close(&mut exec)?;
        drained?;
        Ok(StmtOutput::Rows { columns, rows })
    }

    /// What Go's admin index executors reach through `sctx`: the
    /// statement, its store's coprocessor client and `GetStore()`.
    fn admin_index_context(&mut self, database: String) -> Result<crate::admin_index_exec::AdminIndexContext, DriverError> {
        let ctx = self.statement_context(true);
        let store = crate::statement_store(&ctx);
        let client = store
            .client()
            .ok_or_else(|| DriverError::unsupported("the store has no coprocessor client"))?;
        let kv_storage = store
            .kv_storage()
            .ok_or_else(|| DriverError::unsupported("the store begins no new transaction"))?;
        let (init_cap, max_chunk_size) = ctx.executor_chunk_sizes();
        Ok(crate::admin_index_exec::AdminIndexContext { ctx, database, client, kv_storage, init_cap, max_chunk_size })
    }

    /// Go `RecoverIndexExec`: `ADDED_COUNT` and `SCAN_COUNT` for the rows
    /// whose missing entries of the named index were written back.
    fn admin_recover_index_stmt(
        &mut self,
        recover: &tidb_ast::AdminRecoverIndexStmt,
    ) -> Result<StmtOutput, DriverError> {
        let (database, name) = self.split_table_path(&recover.table)?;
        let index = recover.index.clone();
        let table =
            self.with_catalog_mut(|catalog| Ok(admin_index_table_mut(catalog, &database, &name, &index)?.clone()))?;
        let table_name = table.name().to_owned();
        let admin = self.admin_index_context(database)?;
        let mut exec = crate::admin_index_exec::RecoverIndexExec::build(admin, table, &index)
            .ok_or_else(|| secondary_index_not_found(&index, &table_name))?;
        let (added, scanned) = exec.next().map_err(DriverError::from)?;
        let count = unsigned_column(FieldTypeCode::LongLong);
        Ok(StmtOutput::Rows {
            columns: vec![
                ("ADDED_COUNT".to_owned(), count.clone()),
                ("SCAN_COUNT".to_owned(), count),
            ],
            rows: vec![vec![Datum::Int(added), Datum::Int(scanned)]],
        })
    }

    /// Go `CleanupIndexExec`: `REMOVED_COUNT` for the entries of the named
    /// index whose row is gone.
    fn admin_cleanup_index_stmt(
        &mut self,
        cleanup: &tidb_ast::AdminRecoverIndexStmt,
    ) -> Result<StmtOutput, DriverError> {
        let (database, name) = self.split_table_path(&cleanup.table)?;
        let index = cleanup.index.clone();
        let removed = self.with_catalog_mut(|catalog| {
            let table = admin_index_table_mut(catalog, &database, &name, &index)?;
            let table_name = table.name().to_owned();
            // Go `buildCleanupIndex` refuses a columnar index.
            let columnar = table.read_meta().indices.iter_deref().any(|info| {
                let info = info.read();
                info.state == tidb_model::SchemaState::PUBLIC
                    && tidb_hack::GoCaseCompare::go_lower_eq(info.name.original(), &index)
                    && info.is_columnar_index()
            });
            if columnar {
                return Err(DriverError::Mysql(crate::driver::MysqlError::unknown(format!(
                    "columnar index `{index}` is not supported for cleanup index"
                ))));
            }
            Ok((table.clone(), table_name))
        })?;
        let (table, table_name) = removed;
        let admin = self.admin_index_context(database)?;
        let mut exec = crate::admin_index_exec::CleanupIndexExec::build(admin, table, &index)
            .ok_or_else(|| secondary_index_not_found(&index, &table_name))?;
        let removed = exec.next().map_err(DriverError::from)?;
        Ok(StmtOutput::Rows {
            columns: vec![(
                "REMOVED_COUNT".to_owned(),
                unsigned_column(FieldTypeCode::LongLong),
            )],
            rows: vec![vec![Datum::UInt(removed)]],
        })
    }

    /// Go `CheckTableExec.Next`'s consistency check over one table, or one
    /// of its indexes.
    fn run_admin_check(
        &mut self,
        database: &str,
        name: &str,
        only_index: Option<&str>,
        statement: &'static str,
    ) -> Result<usize, DriverError> {
        let (database, name) = (database.to_owned(), name.to_owned());
        let only_index = only_index.map(str::to_owned);
        let ctx = self.statement_context(false);
        // Go `buildCheckTable`: `FastCheckTableExec` under
        // `tidb_enable_fast_table_check` when no checked index is columnar
        // or over a column prefix.
        let fast_check = self.session_vars().system_bool("tidb_enable_fast_table_check", true);
        let plan = self.with_catalog_mut(|catalog| {
            if matches!(
                catalog.table_in(&database, &name),
                Some(crate::TableEntry::View(_) | crate::TableEntry::Sequence(_))
            ) {
                return match only_index.as_deref() {
                    Some(index) => Err(DriverError::Mysql(crate::MysqlError::unknown(format!(
                        "secondary index {index} does not exist"
                    )))),
                    None => Ok(None),
                };
            }
            let table = admin_check_table_mut(catalog, &database, &name, statement)?;
            Ok(Some(fast_check_plan(&table.read_meta(), only_index.as_deref())))
        });
        let plan = self.compile_step(plan)?;
        // Go `buildAdminCheckTable`: views and sequences have no secondary
        // indexes (`tbl.Indices()` is empty), so `ADMIN CHECK TABLE` is a no-op.
        let Some(plan) = plan else {
            return Ok(0);
        };
        if let Some((table_info, index_infos)) = plan.filter(|_| fast_check) {
            let checked = index_infos.len();
            let is = self.with_catalog_mut(|catalog| Ok(catalog.clone()))?;
            crate::fast_check_table::FastCheckTableExec::new(
                &ctx,
                self.session_vars(),
                database,
                (table_info, index_infos),
                self.snapshot_ts(&ctx),
                is,
            )?
            .next(&|| self.get_sys_session())?;
            return Ok(checked);
        }
        self.run_check_table_exec(&database, &name, only_index.as_deref(), statement, &ctx)
    }

    /// Go `executorBuilder.getSnapshotTS`: `tidb_snapshot`, or the
    /// transaction's start.
    fn snapshot_ts(&self, ctx: &tidb_sessionctx::StmtContext) -> u64 {
        match self.session_vars().snapshot_ts() {
            0 => ctx.txn_store().map_or(0, |store| store.start_ts()),
            snapshot => snapshot,
        }
    }

    /// Go `buildAdminCheckTable` and `buildCheckTable`'s `CheckTableExec`,
    /// run to its end; answers how many indexes it checked.
    fn run_check_table_exec(
        &mut self,
        database: &str,
        name: &str,
        only_index: Option<&str>,
        statement: &'static str,
        ctx: &tidb_sessionctx::StmtContext,
    ) -> Result<usize, DriverError> {
        let decode_context = crate::RowDecodeContext::for_query(ctx);
        let current_db = self.require_current_database().map(str::to_owned).unwrap_or_default();
        let planned = self.with_catalog_mut(|catalog| {
            admin_check_table_mut(catalog, database, name, statement)?;
            let plan = crate::driver::planner_bridge::admin_check_table_plan(
                catalog,
                &current_db,
                ctx,
                database,
                name,
                only_index,
            )?;
            let srcs = crate::driver::physical_builder::build_check_table_lookups(
                &plan.index_look_up_readers,
                catalog,
                ctx,
            )?;
            Ok((plan, srcs))
        });
        let (plan, srcs) = self.compile_step(planned)?;
        let checked = plan.index_infos.len();
        let table_name = plan.table_info.read().name.original().to_owned();
        let mut exec = crate::check_table_index::CheckTableExec::new(
            database.to_owned(),
            table_name,
            plan.index_infos,
            srcs,
            plan.check_index,
            ctx.logger(),
        );
        exec.open()?;
        let snapshot = self.snapshot_ts(ctx);
        let result = exec.next(&mut AdminCheckTableSession {
            exec: self,
            database,
            name,
            statement,
            ctx,
            decode_context: &decode_context,
            snapshot,
        });
        let closed = exec.close();
        result?;
        closed?;
        Ok(checked)
    }

    /// Go `ExplainExec` over the planned statement.
    fn explain_stmt(
        &mut self,
        explain: &tidb_ast::ExplainStmt,
    ) -> Result<Option<StmtOutput>, DriverError>;
    /// Go `session.ExecuteStmt` for the statement `TraceExec` runs.
    fn execute_statement_owned(
        &mut self,
        stmt: tidb_ast::Stmt,
        sql: &str,
    ) -> Result<StmtOutput, DriverError>;
    /// Go `meta.Mutator`'s BDR role, read and written in a new transaction.
    fn bdr_role_store(&self) -> Result<std::sync::Arc<dyn BdrRoleStore>, DriverError>;
    /// Go `SimpleExec.executeAdminFlushPlanCache`.
    fn flush_session_plan_cache(
        &mut self,
        scope: tidb_ast::AdminPlanCacheScope,
    ) -> Result<(), DriverError>;
    /// Go `executor.TakeSnapshot`, which the workload repository installs.
    fn take_snapshot(&self) -> Option<TakeSnapshot>;
    /// Go `BaseExecutor.GetSysSession`: a system session of the domain, whose
    /// SQL `FastCheckTableExec` runs under `kv.InternalTxnAdmin`.
    fn get_sys_session(&self) -> Result<Box<dyn crate::fast_check_table::SysSession>, DriverError>;
    /// Go `SimpleExec.executeFlush`'s `FlushPrivileges` arm: reload the
    /// privilege cache and notify the domain.
    fn flush_privileges(&mut self) -> Result<(), DriverError>;
    /// Go `ShowDDLExec`'s rows: the DDL owner, this node and the running
    /// jobs.
    /// Go `ddl.OwnerManager`, when this node runs DDL.
    fn ddl_owner_manager(&self) -> Option<&std::sync::Arc<dyn tidb_owner::Manager>>;
    /// Go `GetDDLInfoWithNewTxn`'s store.
    fn ddl_job_history_store(&self) -> Option<&std::sync::Arc<dyn tidb_ddl::ddl_history::DdlJobHistoryStore>>;
    /// The cluster's schema version, for a session with no DDL (0 without one).
    fn cluster_schema_version(&self) -> i64;
    /// Go `ShowDDLExec.Next` (`executor/show_ddl.go`): one row describing the
    /// DDL owner and this node.
    ///
    /// Two of Go's six columns are structurally empty here rather than
    /// invented. `RUNNING_JOBS` and `QUERY` join the owner's in-flight job
    /// list, and this node publishes a catalog change in one transaction
    /// instead of queueing a job, so no later statement can ever observe one
    /// in flight. The owner columns name THIS node: it runs no election
    /// (`pkg/owner` is unported), and every catalog change it accepts, it
    /// performs itself, which is what a single-node deployment reports.
    /// Go `ShowDDLExec` as `buildShowDDL` prepares it: the owner from the
    /// DDL owner manager (`GetOwnerID`, its address from
    /// `infosync.GetServerInfoByID`), this node's id, and `GetDDLInfoWithNewTxn`'s
    /// schema version and running jobs. A session with no DDL (the
    /// in-process tier) reports itself with no jobs.
    ///
    /// # Errors
    ///
    /// The owner, server-info or DDL-info lookup's failure.
    fn show_ddl_rows(&self) -> Result<Vec<Vec<Datum>>, DriverError> {
        let text = |value: &str| Datum::Bytes(value.as_bytes().to_vec());
        let (Some(owner), Some(syncer), Some(store)) = (
            self.ddl_owner_manager(),
            self.server_info_syncer(),
            self.ddl_job_history_store(),
        ) else {
            let schema_version = self.cluster_schema_version();
            let (id, address) = self.server_info_syncer().map_or_else(
                || (String::new(), String::new()),
                |syncer| {
                    let info = syncer.get_local_server_info();
                    (
                        info.static_info.id.clone(),
                        tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
                            &info.static_info.ip,
                            info.static_info.port,
                        ),
                    )
                },
            );
            return Ok(vec![vec![
                Datum::Int(schema_version),
                text(&id),
                text(&address),
                text(""),
                text(&id),
                text(""),
            ]]);
        };
        let owner_id = owner
            .get_owner_id(&tidb_owner::Context::background())
            .map_err(DriverError::unsupported)?;
        let info = store.get_ddl_info().map_err(DriverError::unsupported)?;
        let server = syncer
            .get_server_info_by_id(&owner_id)
            .map_err(DriverError::unsupported)?;
        let address = format!("{}:{}", server.static_info.ip, server.static_info.port);
        let jobs: Vec<String> = info.jobs.iter().map(ToString::to_string).collect();
        let queries: Vec<&[u8]> = info.jobs.iter().map(|job| job.query.as_bytes()).collect();
        Ok(vec![vec![
            Datum::Int(info.schema_ver),
            text(&owner_id),
            text(&address),
            text(&jobs.join("\n")),
            text(owner.id()),
            Datum::Bytes(queries.join(&b'\n')),
        ]])
    }
    /// The statement did not compile, so there is no statement to run, record
    /// or count.
    fn set_compile_failed(&mut self);
    /// A step of an ADMIN statement that Go takes while it compiles.
    fn compile_step<T>(&mut self, result: Result<T, DriverError>) -> Result<T, DriverError> {
        result.inspect_err(|_| self.set_compile_failed())
    }
    /// Go `Compile` + `runStmt` over `buildShow`'s plan.
    fn run_planned_show(&mut self, show: &tidb_ast::ShowStmt) -> Result<StmtOutput, DriverError>;
    /// Go `globalconn`'s server id of this node.
    /// Go `PlanReplayerExec.Next`.
    fn plan_replayer_stmt(
        &mut self,
        stmt: &tidb_ast::PlanReplayerStmt,
    ) -> Result<Option<StmtOutput>, DriverError>;
    /// Go `querywatch.AddExecutor.Next` / `ExecDropQueryWatch` over the
    /// domain's runaway manager.
    fn query_watch_stmt(&mut self, stmt: &tidb_ast::AdminStmt) -> Result<StmtOutput, DriverError>;

    /// Go `SimpleExec.executeAlterRange` against the statement's infoschema.
    fn alter_range_stmt(&mut self, stmt: &tidb_ast::AlterRangeStmt) -> Result<StmtOutput, DriverError>;
    /// Go `calibrateresource.Executor.Next`.
    fn calibrate_resource_stmt(
        &mut self,
        stmt: &tidb_ast::CalibrateResourceStmt,
    ) -> Result<StmtOutput, DriverError>;

    /// Go `infoschema.GetClusterServerInfo(e.Ctx())`.
    fn cluster_server_info(&mut self) -> Result<Vec<tidb_domain::cluster_topology::ClusterServer>, DriverError>;

    /// Go `TrafficCaptureExec`, `TrafficReplayExec`, `TrafficCancelExec` and
    /// `TrafficShowExec` (`executor/traffic.go`).
    fn traffic_stmt(&mut self, stmt: &tidb_ast::TrafficStmt) -> Result<StmtOutput, DriverError> {
        use crate::traffic;
        let addrs = traffic::get_tiproxy_addrs(&self.cluster_server_info()?)?;
        // Go `hasTrafficPriv`.
        let capture_priv = self.has_dynamic_privilege("TRAFFIC_CAPTURE_ADMIN", false);
        let replay_priv = self.has_dynamic_privilege("TRAFFIC_REPLAY_ADMIN", false);
        let logger = self.session_vars().logger();
        match stmt {
            tidb_ast::TrafficStmt::Capture { dir, options } => {
                traffic::traffic_capture(&logger, &addrs, traffic::capture_args(dir, options))?;
            }
            tidb_ast::TrafficStmt::Replay { dir, options } => {
                let ctx = tidb_gocontext::Context::background();
                if let Some(warning) = traffic::traffic_replay(&ctx, &logger, &addrs, traffic::replay_args(dir, options), None)? {
                    self.append_sql_warning(tidb_context::SqlWarn::with_code(
                        tidb_context::WarningLevel::Warning,
                        tidb_errno::errcode::ErrUnknown,
                        warning,
                    ));
                }
            }
            tidb_ast::TrafficStmt::CancelJobs => traffic::traffic_cancel(&logger, &addrs, capture_priv, replay_priv)?,
            tidb_ast::TrafficStmt::ShowJobs => {
                let rows = traffic::traffic_show(&logger, &addrs, capture_priv, replay_priv, &mut |error| {
                    self.append_sql_warning(tidb_context::SqlWarn::with_code(
                        tidb_context::WarningLevel::Error,
                        tidb_errno::errcode::ErrUnknown,
                        error,
                    ));
                })?;
                let (schema, names) = tidb_planner::show_schema::build_show_traffic_jobs_schema();
                let columns = schema
                    .columns
                    .iter()
                    .zip(names)
                    .filter_map(|(column, name)| {
                        Some((name.names.column.original.to_string(), column.ret_type.as_deref()?.clone()))
                    })
                    .collect();
                return Ok(StmtOutput::Rows { columns, rows });
            }
        }
        Ok(StmtOutput::Affected(0))
    }

    /// The id of the TiDB server this session runs on (Go `GetServerID`).
    fn server_id(&self) -> u64;
    /// The session's statement-kill switch, which a BRIE task watches (Go
    /// `cancelBRIEOnKill`).
    fn brie_sql_killer(&self) -> std::sync::Arc<tidb_sqlkiller::SqlKiller>;
    /// Go's TiDB peer RPC client (`KILL` of another node's connection).
    fn cluster_peer(&self) -> Option<&std::sync::Arc<crate::cluster_peer::ClusterPeerClient>>;
    /// Go `infosync`'s server discovery.
    fn server_info_syncer(&self)
        -> Option<&std::sync::Arc<tidb_domain_serverinfo::serverinfo_syncer::Syncer>>;

    /// The `AdminStmt` dispatch for the whole admin/inspection surface: the `SHOW` family here, plus
    /// `EXPLAIN`, `GRANT`/`REVOKE`/`SHOW GRANTS`, and `KILL` delegated to
    /// their own modules.
    /// Go `executorBuilder.build` over the ADMIN plans and the executors
    /// `Next` runs: one arm per statement.
    fn admin_next(
        &mut self,
        admin: &tidb_ast::AdminStmt,
    ) -> Result<Option<StmtOutput>, DriverError> {
        match admin {
            // `EXPLAIN <select>`: plan the statement and report the plan,
            // running nothing. Go's EXPLAIN plans without executing (an
            // `EXPLAIN INSERT` inserts no row, captured), and so does
            // this: `crate::explain_select_stmt` re-runs the
            // driver's own read-path decisions without touching storage.
            //
            // See `crate::explain`'s module doc for every place
            // this tier's plan text diverges from Go's and why.
            tidb_ast::AdminStmt::Brie(stmt) => {
                crate::brie::require_brie_privilege(self, stmt.kind)?;
                let stmt = &crate::brie::keyspace::tenant_statement(stmt, &self.slow_query_keyspace())?;
                let queue = crate::brie::keyspace::StatementBrie::current()?.queue;
                match stmt.kind {
                    tidb_ast::BrieKind::ShowBackupMetadata => {
                        crate::brie::show_meta_next(stmt, &self.session_time_zone()).map(Some)
                    }
                    tidb_ast::BrieKind::ShowQuery => Ok(Some(crate::brie::show_query_next(
                        &queue, stmt.job_id as u64,
                    ))),
                    tidb_ast::BrieKind::CancelJob => Ok(Some(crate::brie::cancel_job_next(
                        &queue, stmt.job_id as u64, self,
                    ))),
                    tidb_ast::BrieKind::Backup | tidb_ast::BrieKind::Restore => {
                        let exec = crate::brie::build_brie(stmt, &self.session_time_zone())?;
                        let conn_id = self.session_vars().connection_id.unwrap_or(0);
                        crate::brie::brie_next(&tidb_gocontext::Context::background(), exec, conn_id, self.brie_sql_killer()).map(Some)
                    }
                    _ => Ok(None),
                }
            }
            tidb_ast::AdminStmt::Explain(explain) => self.explain_stmt(explain),
            // Go `executeAdminSetBDRRole` / `executeAdminUnsetBDRRole` write
            // the meta key `BDRRole`; `AdminShowBDRRoleExec` reads it.
            tidb_ast::AdminStmt::SetBdrRole(_)
            | tidb_ast::AdminStmt::UnsetBdrRole
            | tidb_ast::AdminStmt::ShowBdrRole => {
                let role = match admin {
                    tidb_ast::AdminStmt::SetBdrRole(tidb_ast::BdrRole::Primary) => "primary",
                    tidb_ast::AdminStmt::SetBdrRole(tidb_ast::BdrRole::Secondary) => "secondary",
                    tidb_ast::AdminStmt::UnsetBdrRole => "",
                    _ => {
                        let role = self
                            .bdr_role_store()?
                            .get()
                            .map_err(DriverError::unsupported)?;
                        let mut field_type =
                            tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::String);
                        field_type.set_flen(1);
                        return Ok(Some(StmtOutput::Rows {
                            columns: vec![("BDR_ROLE".to_owned(), field_type)],
                            rows: vec![vec![Datum::Bytes(role.into_bytes())]],
                        }));
                    }
                };
                self.bdr_role_store()?
                    .set(role)
                    .map_err(DriverError::unsupported)?;
                Ok(Some(StmtOutput::Done(true)))
            }
            tidb_ast::AdminStmt::FlushPlanCache(scope) => {
                self.flush_session_plan_cache(*scope)?;
                Ok(Some(StmtOutput::Done(true)))
            }
            // SQL bindings. See `crate::binding_arm`, and `crate::binding`
            // for the normalization and hint-transfer they are built on.
            tidb_ast::AdminStmt::CreateBinding(create) => {
                Ok(Some(self.create_binding_stmt(create)?))
            }
            tidb_ast::AdminStmt::DropBinding(drop) => Ok(Some(self.drop_binding_stmt(drop)?)),
            tidb_ast::AdminStmt::SetBinding(set) => Ok(Some(self.set_binding_stmt(set)?)),
            // ANALYZE, LOAD STATS and DROP STATS write the statistics storage
            // and the domain's cache: the session's node runs them
            // (`StatementRoute::Analyze` / `LoadStats` / `DropStats`).
            tidb_ast::AdminStmt::AnalyzeTable(_)
            | tidb_ast::AdminStmt::AnalyzeIncremental(_)
            | tidb_ast::AdminStmt::LoadStats(_)
            | tidb_ast::AdminStmt::DropStats(_)
            | tidb_ast::AdminStmt::LockStats(_)
            | tidb_ast::AdminStmt::UnlockStats(_) => Err(DriverError::unsupported(
                "statistics statements run on the session's node",
            )),
            tidb_ast::AdminStmt::CreateWorkloadSnapshot => {
                // Go's repository installs `TakeSnapshot` before a connection
                // is served; a session outside a server has none.
                let take_snapshot = self.take_snapshot().ok_or_else(|| {
                    DriverError::unsupported("the workload repository is not set up")
                })?;
                take_snapshot()?;
                Ok(Some(StmtOutput::Done(true)))
            }
            // `ADMIN RELOAD <blacklist>`: Go's `ReloadExprPushdownBlacklist`
            // and `ReloadOptRuleBlacklist` executors, each of which reads its
            // `mysql.*` table and publishes what the optimizer consults. Both
            // answer no rows, as every ADMIN maintenance statement does.
            tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::ExprPushdownBlacklist) => {
                self.reload_expr_pushdown_blacklist()?;
                Ok(Some(StmtOutput::Done(true)))
            }
            tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::OptRuleBlacklist) => {
                self.reload_opt_rule_blacklist()?;
                Ok(Some(StmtOutput::Done(true)))
            }
            // go `SimpleExec.executeReloadBindings` (`pkg/executor/simple.go`):
            // the reload re-syncs the binding cache from storage and answers
            // no rows, like every maintenance statement.
            tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::Bindings) => {
                self.reload_bindings()?;
                Ok(Some(StmtOutput::Done(true)))
            }
            // Go `executeAdminReloadStatistics`.
            tidb_ast::AdminStmt::Reload(tidb_ast::AdminReloadKind::Statistics) => {
                Err(DriverError::Mysql(crate::MysqlError::unknown(
                    "Extended statistics feature has been removed",
                )))
            }
            // Go `plugin.ChangeDisableFlagAndFlush`: no plugin is loaded
            // here, so the first named plugin is unknown.
            tidb_ast::AdminStmt::Plugins { plugins, .. } => match plugins.first() {
                Some(name) => Err(DriverError::Mysql(crate::MysqlError::unknown(format!(
                    "plugin '{name}' not found"
                )))),
                None => Ok(Some(StmtOutput::Done(true))),
            },
            // go `SimpleExec.executeAdminBindingControl` (`pkg/executor/simple.go`):
            // `ADMIN FLUSH BINDINGS` publishes the cache and answers OK;
            // `CAPTURE`/`EVOLVE` refuse with the two messages Go's own
            // feature gates produce (`Auto Capture is not supported` when
            // `tidb_capture_plan_baselines` is off, and the baseline-evolution
            // GA refusal).
            tidb_ast::AdminStmt::BindingControl(kind) => match kind {
                tidb_ast::AdminBindingControlKind::Flush => Ok(Some(StmtOutput::Done(true))),
                tidb_ast::AdminBindingControlKind::Capture => {
                    Err(DriverError::unsupported("Auto Capture is not supported"))
                }
                tidb_ast::AdminBindingControlKind::Evolve => Err(DriverError::unsupported(
                    "Cannot enable baseline evolution feature, it is not generally available now",
                )),
            },
            // go `execCommandOnDDLJobs` (`pkg/executor/admin.go`): one
            // `(JOB_ID, RESULT)` row per requested id, not an error.
            tidb_ast::AdminStmt::DdlJobControl(control) => {
                Ok(Some(self.ddl_job_control_stmt(control)?))
            }
            tidb_ast::AdminStmt::SplitRegion(split) => Ok(Some(self.split_region_stmt(split)?)),
            // go `ChecksumTableExec` (`pkg/executor/checksum.go`).
            tidb_ast::AdminStmt::AdminChecksum(checksum) => {
                Ok(Some(self.admin_checksum_stmt(&checksum.tables)?))
            }
            // go `adminShowSlowExec` over the domain's slow-query memory.
            tidb_ast::AdminStmt::ShowSlow(show) => Ok(Some(self.admin_show_slow_stmt(show)?)),
            // go `fetchShowDDLJobs` over the finished-job history.
            tidb_ast::AdminStmt::ShowDdlJobs(show) => {
                Ok(Some(self.admin_show_ddl_jobs_stmt(show)?))
            }
            // go `ShowDDLJobQueriesExec` / `...WithRangeExec`.
            tidb_ast::AdminStmt::ShowDdlJobQueries(show) => {
                Ok(Some(self.admin_show_ddl_job_queries_stmt(show)?))
            }
            // go `SimpleExec.executeExplainFor` (`pkg/executor/simple.go`).
            tidb_ast::AdminStmt::ExplainFor(explain_for) => {
                let explained = self.explain_for_stmt(explain_for);
                self.compile_step(explained)
            }
            // Go `TraceExec`: runs the statement, then reports the spans.
            tidb_ast::AdminStmt::Trace(trace) => self.trace_stmt(trace),
            // Go `PlanReplayerExec`.
            tidb_ast::AdminStmt::PlanReplayer(replayer) => self.plan_replayer_stmt(replayer),
            // Go `querywatch.AddExecutor` and `SimpleExec.executeDropQueryWatch`.
            tidb_ast::AdminStmt::AddQueryWatch(_) | tidb_ast::AdminStmt::DropQueryWatch(_) => {
                self.query_watch_stmt(admin).map(Some)
            }
            // Go `calibrateresource.Executor`.
            tidb_ast::AdminStmt::CalibrateResource(calibrate) => {
                self.calibrate_resource_stmt(calibrate).map(Some)
            }
            // Go `executorBuilder.buildTraffic`.
            tidb_ast::AdminStmt::Traffic(traffic) => self.traffic_stmt(traffic).map(Some),
            // Go `RecommendIndexExec` (`executor/recommend_index.go`).
            tidb_ast::AdminStmt::RecommendIndex(recommend) => {
                self.recommend_index_stmt(recommend).map(Some)
            }
            tidb_ast::AdminStmt::Grant(grant) => {
                self.grant_stmt(grant)?;
                // Go `GrantExec.Next`: `NotifyUpdatePrivilege(userSpecToUserList(e.Users))`.
                self.notify_update_privilege(grant.users.iter().map(|spec| spec.user.user.clone()).collect())?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            tidb_ast::AdminStmt::Revoke(revoke) => {
                self.revoke_stmt(revoke)?;
                // Go `RevokeExec.Next`.
                self.notify_update_privilege(revoke.users.iter().map(|spec| spec.user.user.clone()).collect())?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            tidb_ast::AdminStmt::GrantRole(grant) => {
                self.grant_role_stmt(grant)?;
                // Go `executeGrantRole`.
                self.notify_update_privilege(grant.users.iter().map(|user| user.user.clone()).collect())?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            tidb_ast::AdminStmt::RevokeRole(revoke) => {
                self.revoke_role_stmt(revoke)?;
                // Go `executeRevokeRole`.
                self.notify_update_privilege(revoke.users.iter().map(|user| user.user.clone()).collect())?;
                Ok(Some(StmtOutput::Affected(0)))
            }
            // Go `SimpleExec.executeFlush`.
            tidb_ast::AdminStmt::Flush(flush) => {
                // Go `Preprocess` resolves the statement's table names.
                if let tidb_ast::FlushStmtType::Tables { tables, .. } = &flush.target {
                    for path in tables {
                        let (database, name) = self.split_table_path(path)?;
                        self.with_catalog_mut(|catalog| {
                            catalog.table_by_name(&tidb_hack::go_to_lower(&database), &name)?;
                            Ok(())
                        })?;
                    }
                }
                if matches!(flush.target, tidb_ast::FlushStmtType::Status) {
                    self.session_vars_mut().keys_examined = 0;
                }
                if matches!(flush.target, tidb_ast::FlushStmtType::Privileges) {
                    self.flush_privileges()?;
                }
                return flush_stmt(flush, &self.slow_query_keyspace()).map(Some);
            }
            tidb_ast::AdminStmt::ShowDdl => {
                return Ok(Some(show_ddl_output(&self.show_ddl_rows()?)));
            }
            // Go `Compile` + `runStmt` over `buildShow`'s plan.
            tidb_ast::AdminStmt::Show(show) if crate::show::is_planned_show(show.tp) => {
                self.run_planned_show(show).map(Some)
            }
            // Go has no `ShowImports` fetcher or schema (`buildShowSchema`
            // names no columns for it); this tier answers the empty
            // `Job_ID | State` listing.
            tidb_ast::AdminStmt::Show(show) if show.tp == tidb_ast::ShowStmtType::Imports => {
                Ok(Some(show_imports()))
            }
            // Go `SimpleExec.executeKillStmt`.
            tidb_ast::AdminStmt::Kill(kill) => self.kill_stmt(kill),
            // Go `CheckTableExec` / `CheckIndexRangeExec`.
            tidb_ast::AdminStmt::AdminCheck(check) => {
                self.admin_check_stmt(check.as_ref()).map(Some)
            }
            // Go `RecoverIndexExec` / `CleanupIndexExec`.
            tidb_ast::AdminStmt::AdminRecoverIndex(recover) => {
                self.admin_recover_index_stmt(recover.as_ref()).map(Some)
            }
            tidb_ast::AdminStmt::AdminCleanupIndex(cleanup) => {
                self.admin_cleanup_index_stmt(cleanup.as_ref()).map(Some)
            }
            tidb_ast::AdminStmt::Show(show) if crate::show::answers_no_columns(show.tp) => {
                Ok(Some(StmtOutput::Affected(0)))
            }
            // Go `SimpleExec.executeShutdown` + `asyncDelayShutdown`
            // (pkg/executor/simple.go:3584-3611): the statement answers
            // success immediately, and a 1-second-delayed task SIGTERMs this
            // very process, whose installed handler performs the graceful
            // stop. `RESTART`/`HELP` keep their unsupported report.
            tidb_ast::AdminStmt::AlterRange(range) => self.alter_range_stmt(range).map(Some),
            // Go `CancelDistributionJobExec`.
            tidb_ast::AdminStmt::CancelDistributionJob(job_id) => {
                crate::distribute::cancel_distribution_job(*job_id as u64).map(|()| Some(StmtOutput::Affected(0)))
            }
            // Go `SimpleExec.Next`: `case *ast.BinlogStmt: // We just
            // ignore it.`
            tidb_ast::AdminStmt::Binlog(_) => Ok(Some(StmtOutput::Affected(0))),
            // Go `PlanBuilder.Build` has no case for these, so its default
            // names the AST node (`Unsupported type %T`, 8108).
            tidb_ast::AdminStmt::CreateStatistics(_) => {
                self.compile_step(Err(unsupported_type("*ast.CreateStatisticsStmt")))
            }
            tidb_ast::AdminStmt::DropStatistics(_) => {
                self.compile_step(Err(unsupported_type("*ast.DropStatisticsStmt")))
            }
            tidb_ast::AdminStmt::GrantProxy(_) => self.compile_step(Err(unsupported_type("*ast.GrantProxyStmt"))),
            tidb_ast::AdminStmt::ServerControl(control) => match &**control {
                tidb_ast::ServerControlStmt::Shutdown => {
                    execute_shutdown(self.session_vars().connection_id.unwrap_or(0));
                    Ok(Some(StmtOutput::Affected(0)))
                }
                // Go's executor builder names the AST node of the statements
                // it has no executor for (`Unsupported type *ast.HelpStmt`,
                // 8108).
                tidb_ast::ServerControlStmt::Restart => self.compile_step(Err(unsupported_type("*ast.RestartStmt"))),
                tidb_ast::ServerControlStmt::Help(_) => self.compile_step(Err(unsupported_type("*ast.HelpStmt"))),
            },
            _ => Ok(None),
        }
    }

    /// Go `KillStmt` (`executor/simple.go`'s `executeKillStmt`): kills a local
    /// connection or query, or forwards the kill to the server owning the id.
    fn kill_stmt(&mut self, kill: &tidb_ast::KillStmt) -> Result<Option<StmtOutput>, DriverError> {
        const INVALID_OPERATION: &str = "Invalid operation. Please use 'KILL TIDB [CONNECTION | QUERY] [connectionID | CONNECTION_ID()]' instead";
        let registry = self.process_registry();
        let target = match &kill.target {
            tidb_ast::KillTarget::ConnectionId(id) => *id,
            tidb_ast::KillTarget::Expr(tidb_ast::Expr::Func { name, args, .. })
                if name.eq_ignore_ascii_case("connection_id") && args.is_empty() =>
            {
                // Go executes this local expression before numeric ID/config gates.
                if let Some(registry) = registry {
                    kill_by_sql_stmt(
                        &registry,
                        self.session_vars().connection_id.unwrap_or(0),
                        kill.query,
                        false,
                    );
                }
                return Ok(Some(StmtOutput::Affected(0)));
            }
            tidb_ast::KillTarget::Expr(_) => {
                return Err(DriverError::unsupported(INVALID_OPERATION));
            }
        };

        let config = tidb_config::config_tree::config::get_global_config();
        if !config.enable_global_kill {
            if kill.tidb_extension || config.compatible_kill_query {
                if let Some(registry) = registry {
                    kill_by_sql_stmt(&registry, target, kill.query, false);
                }
            } else {
                self.append_sql_warning(tidb_context::SqlWarn::with_code(
                    tidb_context::WarningLevel::Warning,
                    1105,
                    INVALID_OPERATION.to_owned(),
                ));
            }
            return Ok(Some(StmtOutput::Affected(0)));
        }
        let Some(registry) = registry else {
            return Ok(Some(StmtOutput::Affected(0)));
        };
        match tidb_globalconn::parse_conn_id(target) {
            Err(error) => {
                self.append_sql_warning(tidb_context::SqlWarn::with_code(
                    tidb_context::WarningLevel::Warning,
                    1105,
                    format!("Parse ConnectionID failed: {error}"),
                ));
            }
            Ok((_, true)) => {
                const TRUNCATED: &str = "Kill failed: Received a 32bits truncated ConnectionID, expect 64bits. Please execute 'KILL [CONNECTION | QUERY] ConnectionID' to send a Kill without truncating ConnectionID.";
                tidb_logutil::bg_logger().warn(TRUNCATED, &[tidb_log::Field::new("conn", tidb_log::Value::U64(target))]);
                self.append_sql_warning(tidb_context::SqlWarn::with_code(
                    tidb_context::WarningLevel::Warning,
                    1105,
                    TRUNCATED.to_owned(),
                ));
            }
            Ok((id, false)) => {
                if id.server_id == self.server_id() {
                    kill_by_sql_stmt(&registry, target, kill.query, false);
                } else if let Err(error) = self.kill_remote_connection(id, kill.query) {
                    self.append_sql_warning(tidb_context::SqlWarn::with_code(
                        tidb_context::WarningLevel::Warning,
                        1105,
                        format!("KILL remote connection failed: {error}"),
                    ));
                }
            }
        }
        Ok(Some(StmtOutput::Affected(0)))
    }

    /// Go `killRemoteConn`: asks the TiDB server that owns `id` to kill the
    /// connection, or only its query when `query` is set.
    fn kill_remote_connection(
        &self,
        id: tidb_globalconn::Gcid,
        query: bool,
    ) -> Result<(), String> {
        if id.server_id == 0 {
            return Err("Unexpected ZERO ServerID. Please file a bug to the TiDB Team".into());
        }
        let client = self
            .cluster_peer()
            .ok_or("TiDB peer RPC client is not installed")?;
        let syncer = self
            .server_info_syncer()
            .ok_or("TiDB peer discovery is not installed")?;
        let servers: Vec<_> = syncer.get_all_server_info()?.into_values().collect();
        client.kill(
            &servers,
            id,
            query,
            &self.statement_context(false),
            &self.session_time_zone(),
        )?;
        tidb_logutil::bg_logger().info(
            "Killed remote connection",
            &[
                tidb_log::Field::new("serverID", tidb_log::Value::U64(id.server_id)),
                tidb_log::Field::new("conn", tidb_log::Value::U64(id.to_conn_id())),
                tidb_log::Field::new("query", tidb_log::Value::Bool(query)),
            ],
        );
        Ok(())
    }

    /// go `SimpleExec.executeExplainFor` (`pkg/executor/simple.go`):
    /// the target connection must exist on this server
    /// (`ErrNoSuchThread` 1094, `Unknown thread id: %d`); its running
    /// statement then explains through the ordinary machinery.
    fn explain_for_stmt(
        &mut self,
        explain_for: &tidb_ast::ExplainForStmt,
    ) -> Result<Option<StmtOutput>, DriverError> {
        let target = explain_for.connection_id;
        let Some(registry) = self.process_registry() else {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NO_SUCH_THREAD
                    .gen_with_stack_by_args(&[target.into()]),
            ));
        };
        let Some(target_row) = registry.snapshot().into_iter().find(|row| row.id == target) else {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_NO_SUCH_THREAD
                    .gen_with_stack_by_args(&[target.into()]),
            ));
        };
        let plan = registry.plan_of(target);
        // Go `buildExplainFor`: another user's connection needs SUPER,
        // refused with `plannererrors.ErrAccessDenied` (class optimizer,
        // `ErrAccessDeniedNoPassword`'s two-name message).
        if let Some((_, user, host)) = self.privilege_context() {
            if user != target_row.user && !self.has_scoped_privilege("", "", tidb_mysql::SuperPriv)
            {
                return Err(DriverError::from(
                    tidb_plannererrors::ERR_ACCESS_DENIED
                        .gen_with_stack_by_args(&[user.into(), host.into()]),
                ));
            }
        }
        let format = explain_for.format.to_lowercase();
        let text = |name: &str| {
            (
                name.to_owned(),
                tidb_datatype::FieldType::new(tidb_datatype::FieldTypeCode::VarString),
            )
        };
        // Go `buildExplainFor`: no plan at all is the statement's own
        // empty result; any other plan needs one of the three formats.
        if matches!(plan, tidb_sessmgr::ProcessPlan::None) {
            return Ok(Some(StmtOutput::Affected(0)));
        }
        // Go `buildExplainFor`: the plan holds original values of a masked
        // column and belongs to a session that keeps running. Show the rows
        // that session rendered without them, as a snapshot; the formats
        // that need the plan itself are not available (checked before the
        // format is, as Go builds the plan before it renders it).
        if let tidb_sessmgr::ProcessPlan::Plan(published) = &plan {
            if published.redact_plan_values {
                let rows = published
                    .plan_explain_rows
                    .clone()
                    .filter(|rows| matches!(format.as_str(), "" | "row") && !rows.is_empty())
                    .ok_or_else(|| {
                        DriverError::from(tidb_plannererrors::ERR_NOT_SUPPORTED_YET.gen_with_stack_by_args(&[
                            "EXPLAIN FOR CONNECTION in this format for a statement that reads a masked column".into(),
                        ]))
                    })?;
                let (columns, _) =
                    crate::explain::explain_ddl_plan(&self.statement_context(false), crate::ExplainFormat::Row, false)?;
                return Ok(Some(StmtOutput::Rows {
                    columns,
                    rows: rows
                        .iter()
                        .map(|row| row.iter().map(|value| tidb_datatype::Datum::Bytes(value.as_bytes().to_vec())).collect())
                        .collect(),
                }));
            }
        }
        let explain_format = match format.as_str() {
            "" | "row" => crate::ExplainFormat::Row,
            "brief" => crate::ExplainFormat::Brief,
            "verbose" => crate::ExplainFormat::Verbose,
            other => {
                return Err(DriverError::Mysql(crate::MysqlError::unknown(format!(
                    "explain format '{other}' for connection is not supported now"
                ))));
            }
        };
        let tidb_sessmgr::PublishedPlan {
            plan,
            runtime_stats_coll,
            statement_memory,
            brief_binary_plan,
            in_execute,
            ..
        } = match plan {
            tidb_sessmgr::ProcessPlan::Plan(published) => published,
            // An `Explain` plan renders nothing, under the analyze
            // header of the format.
            _ => {
                let names: &[&str] = if explain_format == crate::ExplainFormat::Verbose {
                    &[
                        "id",
                        "estRows",
                        "estCost",
                        "actRows",
                        "task",
                        "access object",
                        "execution info",
                        "operator info",
                        "memory",
                        "disk",
                    ]
                } else {
                    &[
                        "id",
                        "estRows",
                        "actRows",
                        "task",
                        "access object",
                        "execution info",
                        "operator info",
                        "memory",
                        "disk",
                    ]
                };
                return Ok(Some(StmtOutput::Rows {
                    columns: names.iter().map(|name| text(name)).collect(),
                    rows: Vec::new(),
                }));
            }
        };
        // Go `shouldDecodeBriefBinaryPlan`: a target without a collector, or
        // an `Execute` plan, whose parameters belong to its own execution,
        // renders from the brief binary plan its process info recorded.
        if !brief_binary_plan.is_empty() && (runtime_stats_coll.is_none() || in_execute) {
            return crate::explain_connection_brief_plan(
                &brief_binary_plan.get(),
                explain_format,
                runtime_stats_coll.is_some(),
            )
            .map(|(columns, rows)| Some(StmtOutput::Rows { columns, rows }));
        }
        // Go `buildExplainFor`: the target's `RuntimeStatsColl`, or none.
        let ctx = self.statement_context(false).with_executor_runtime_stats_source(
            runtime_stats_coll
                .and_then(|coll| coll.get::<tidb_execdetails::runtime_stats::RuntimeStatsColl>())
                .map(|coll| coll as _),
        )
        .with_explain_target_memory(
            statement_memory
                .and_then(|memory| memory.get::<tidb_variable::mem_quota::StatementMemoryParts>())
                .map(crate::StatementMemory::from_parts),
        );
        let (columns, rows) = self.with_catalog_mut(|catalog| {
            crate::explain_connection_plan(
                &plan
                    .get::<tidb_planner_core_operator_physicalop::PhysicalPlan>()
                    .expect("a stored plan is the planner's"),
                catalog,
                &ctx,
                explain_format,
            )
        })?;
        Ok(Some(StmtOutput::Rows { columns, rows }))
    }

    /// Go `TraceExec`: runs the statement, then reports the spans.
    fn trace_stmt(
        &mut self,
        trace: &tidb_ast::TraceStmt,
    ) -> Result<Option<StmtOutput>, DriverError> {
        crate::trace::check(trace, self.preprocess_context())?;
        self.stmt_ctx_shared().set_reading_rows();
        crate::trace::refuse_trace_plan(trace)
            .map_err(|message| DriverError::Mysql(crate::MysqlError::unknown(message)))?;
        let (columns, rows) = crate::trace::trace_exec_next(&mut TraceSession(self), trace)
            .map_err(|message| DriverError::Mysql(crate::MysqlError::unknown(message)))?;
        Ok(Some(StmtOutput::Rows { columns, rows }))
    }

    /// Go `LoadExprPushdownBlacklist`, and the `ADMIN RELOAD
    /// EXPR_PUSHDOWN_BLACKLIST` that calls it.
    fn reload_expr_pushdown_blacklist(&mut self) -> Result<(), DriverError> {
        let rows =
            // Go `LoadExprPushdownBlacklist`'s `kv.InternalTxnSysVar`.
            self.exec_restricted_sql(tidb_kv::INTERNAL_TXN_SYS_VAR, "SELECT name, store_type FROM mysql.expr_pushdown_blacklist")?;
        let mut loaded = crate::ExprPushDownBlacklist::new();
        for row in rows {
            let Some(name) = row
                .first()
                .and_then(tidb_datatype::datum_text::sysvar_datum_text)
            else {
                continue;
            };
            let name = crate::blacklist_name(&name);
            let store_types = row
                .get(1)
                .and_then(tidb_datatype::datum_text::sysvar_datum_text)
                .unwrap_or_default();
            let value =
                loaded.get(&name).copied().unwrap_or(0) | crate::blacklist_store_mask(&store_types);
            loaded.insert(name, value);
        }
        self.pushdown_blacklists().publish_expressions(loaded);
        Ok(())
    }

    /// Go `LoadOptRuleBlacklist`, and the `ADMIN RELOAD OPT_RULE_BLACKLIST`
    /// that calls it. The names are the rules' own `Name()` strings and are
    /// NOT case-folded, which is Go's behaviour: `row.GetString(0)` goes into
    /// the set as written.
    fn reload_opt_rule_blacklist(&mut self) -> Result<(), DriverError> {
        // Go `LoadOptRuleBlacklist`'s `kv.InternalTxnPrivilege`.
        let rows = self.exec_restricted_sql(tidb_kv::INTERNAL_TXN_PRIVILEGE, "SELECT name FROM mysql.opt_rule_blacklist")?;
        let mut loaded = std::collections::HashSet::new();
        for row in rows {
            if let Some(name) = row
                .first()
                .and_then(tidb_datatype::datum_text::sysvar_datum_text)
            {
                loaded.insert(name);
            }
        }
        self.pushdown_blacklists().publish_rules(loaded);
        Ok(())
    }
}

/// Go `TraceExec`'s `sctx` over a session that answers a statement with its
/// whole result.
struct TraceSession<'a, E: ?Sized>(&'a mut E);

impl<E: AdminExec + ?Sized> crate::trace::TraceExecSession for TraceSession<'_, E> {
    fn execute_child(
        &mut self,
        sql: &str,
        stmt: &tidb_ast::Stmt,
    ) -> Result<crate::trace::TraceChild<'_>, crate::trace::TraceChildError> {
        let _execute_stmt = tidb_tracing::begin_thread_region_scope("session.ExecuteStmt");
        match self.0.execute_statement_owned(stmt.clone(), sql) {
            Ok(StmtOutput::Rows { rows, .. }) => Ok(crate::trace::TraceChild::Rows(Box::new(ReadRows(rows.len())))),
            Ok(StmtOutput::Affected(count)) => Ok(crate::trace::TraceChild::Done(count)),
            Ok(_) => Ok(crate::trace::TraceChild::Done(0)),
            Err(error) => {
                let error = error.to_mysql_error();
                Err(crate::trace::TraceChildError { code: error.code, message: error.message })
            }
        }
    }
}

/// The rows of a record set that was read already.
struct ReadRows(usize);

impl crate::trace::TraceChildRows for ReadRows {
    fn next_batch(&mut self) -> Result<usize, crate::trace::TraceChildError> {
        Ok(std::mem::take(&mut self.0))
    }
}

/// What a passing `ADMIN CHECK TABLE`/`CHECK INDEX` answers.
///
/// NOT an empty result set: Go's `CheckTable` plan is a
/// `SimpleSchemaProducer` that never calls `SetSchema`, so its schema is
/// EMPTY and the server replies with an OK packet rather than a zero-column
/// result set. `r/util/admin.result` records the statement with nothing
/// under it, which a zero-column result set would render as a blank header
/// line -- one line where TiDB wrote none.
pub(crate) fn admin_check_passed() -> StmtOutput {
    StmtOutput::Affected(0)
}

/// The storage-backed table `ADMIN CHECK` needs, or the refusal that names
/// why it is not checkable.
/// Go `buildAdminCheckTable`'s checked indexes (`buildPhysicalIndexLookUpReaders`:
/// public, not the clustered primary key) when `buildCheckTable` can use
/// `FastCheckTableExec` for them; `None` for `CheckTableExec`, or for an
/// `ADMIN CHECK INDEX` whose index the table lacks or has not made public,
/// which that path refuses.
fn fast_check_plan(
    table: &tidb_model::TableInfo,
    only_index: Option<&str>,
) -> Option<(tidb_model::GoShared<tidb_model::TableInfo>, Vec<tidb_model::GoShared<tidb_model::IndexInfo>>)> {
    let candidates: Vec<_> = match only_index {
        Some(name) => {
            let found = table
                .indices
                .iter_deref()
                .find(|index| index.read().name.lowercase() == name.to_lowercase())
                .filter(|index| index.read().state == tidb_model::SchemaState::PUBLIC)?;
            vec![found]
        }
        None => table.indices.iter_deref().collect(),
    };
    let index_infos: Vec<_> = candidates
        .into_iter()
        .filter(|index| {
            let index = index.read();
            !(table.is_common_handle && index.primary) && index.state == tidb_model::SchemaState::PUBLIC
        })
        .collect();
    let can_use_fast_check = index_infos.iter().all(|index| {
        let index = index.read();
        !index.is_columnar_index()
            && (index.mv_index
                || index.columns.iter_deref().all(|col| col.read().length == tidb_datatype::UNSPECIFIED_LENGTH))
    });
    can_use_fast_check.then(|| (tidb_model::GoShared::new(table.clone()), index_infos))
}

pub(crate) fn admin_check_table_mut<'a>(
    catalog: &'a mut crate::SessionExtendedInfoSchema,
    database: &str,
    name: &str,
    // The statement name Go's 8006 carries: `admin check table` or
    // `admin check index`, spelled as Go spells it.
    statement: &'static str,
) -> Result<&'a mut tidb_table::tables::TableCommon, DriverError> {
    let Some(entry) = catalog.table_mut_in(database, name) else {
        return Err(DriverError::from(
            tidb_infoschema::err_table_not_exists(&tidb_hack::go_to_lower(&database), &name),
        ));
    };
    match entry {
        // Go `checkAdminCheckTableGrammar` (`preprocess.go:908`): a temporary
        // table's rows are in a session membuffer, never in TiKV, so there is
        // no stored index for the check to compare them against and TiDB
        // refuses the statement instead of answering OK about nothing. Both
        // scopes are refused; the argument names the statement, which is why
        // the caller passes it.
        crate::TableEntry::Kv(table) if table.is_temporary() => Err(DriverError::from(
            tidb_plannererrors::ERR_OPT_ON_TEMPORARY_TABLE
                .gen_with_stack_by_args(&[statement.into()]),
        )),
        crate::TableEntry::Kv(table) => Ok(std::sync::Arc::make_mut(table)),
        // A view has no rows of its own and a sequence has no index; a
        // `MemTable` has rows but stores no index entries, so "consistent"
        // would be a statement about nothing.
        _ => Err(DriverError::unsupported(
            "ADMIN CHECK needs a storage-backed table: this table stores no index entries to \
             check its rows against",
        )),
    }
}

/// The stored table `ADMIN RECOVER INDEX` / `ADMIN CLEANUP INDEX` works on.
pub(crate) fn admin_index_table_mut<'a>(
    catalog: &'a mut crate::SessionExtendedInfoSchema,
    database: &str,
    name: &str,
    index: &str,
) -> Result<&'a mut tidb_table::tables::TableCommon, DriverError> {
    match catalog.table_mut_in(database, name) {
        Some(crate::TableEntry::Kv(table)) => Ok(std::sync::Arc::make_mut(table)),
        // A view and a sequence have no index.
        Some(crate::TableEntry::View(view)) => Err(secondary_index_not_found(index, view.read().name.original())),
        Some(crate::TableEntry::Sequence(sequence)) => {
            Err(secondary_index_not_found(index, &sequence.name))
        }
        None => Err(DriverError::from(
            tidb_infoschema::err_table_not_exists(&tidb_hack::go_to_lower(&database), &name),
        )),
    }
}

/// Go `buildColumnWithName`'s type: every column that is not a string is
/// unsigned.
fn unsigned_column(code: tidb_datatype::FieldTypeCode) -> tidb_datatype::FieldType {
    tidb_datatype::FieldType::new(code).with_flags(tidb_datatype::FieldTypeFlags::UNSIGNED)
}

/// Go `executorBuilder.buildRecoverIndex`/`buildCleanupIndex`'s
/// `errors.Errorf("secondary index `%v` is not found in table `%v`")`, which
/// names the index as written and the table by its stored name.
pub(crate) fn secondary_index_not_found(index: &str, table: &str) -> DriverError {
    DriverError::Mysql(crate::driver::MysqlError::unknown(
        format!("secondary index `{index}` is not found in table `{table}`"),
    ))
}

/// Maps the check's own outcome onto the errors TiDB reports.
pub(crate) fn admin_check_error(error: crate::admin_check::AdminCheckError) -> DriverError {
    use crate::admin_check::AdminCheckError;
    match error {
        AdminCheckError::CountMismatch {
            table_count,
            index,
            index_count,
        } => DriverError::from(
            crate::admin_errors::ERR_ADMIN_CHECK_TABLE.gen_with_stack(format!(
                "table count {table_count} != index({index}) count {index_count}"
            )),
        ),
        AdminCheckError::Report(error) => DriverError::from(error),
        AdminCheckError::UnknownIndex { index, .. } => DriverError::from(
            crate::ExecError::internal(format!("secondary index {index} does not exist")),
        ),
        AdminCheckError::NotStored(detail) | AdminCheckError::Decode(detail) => {
            DriverError::unsupported(detail)
        }
        AdminCheckError::NotNullWithoutValue { column, handle } => DriverError::from(crate::ExecError::internal(
            format!("Column {column} define as not null, but can't find the value where handle is {handle}"),
        )),
        AdminCheckError::PartialIndexWithoutFastCheck => DriverError::from(
            crate::executor_errors::ERR_CHECK_PARTIAL_INDEX_WITHOUT_FAST_CHECK
                .gen_with_stack_by_args(&[]),
        ),
    }
}


/// The session `CheckTableExec` runs against.
struct AdminCheckTableSession<'a, E: AdminExec + ?Sized> {
    exec: &'a mut E,
    database: &'a str,
    name: &'a str,
    statement: &'static str,
    ctx: &'a crate::StmtContext,
    decode_context: &'a crate::RowDecodeContext,
    snapshot: u64,
}

impl<E: AdminExec + ?Sized> crate::check_table_index::CheckTableSession for AdminCheckTableSession<'_, E> {
    fn count(&mut self, sql: &str) -> Result<i64, DriverError> {
        self.exec.admin_check_count(sql, self.snapshot)
    }

    fn check_table_record(&mut self, index: &tidb_model::IndexInfo) -> Result<(), DriverError> {
        let (database, name, statement, ctx, decode_context) =
            (self.database, self.name, self.statement, self.ctx, self.decode_context);
        let index_id = index.id;
        self.exec.with_catalog_mut(|catalog| {
            let table = admin_check_table_mut(catalog, database, name, statement)?;
            let Some(index) = table.index_list_for_check().into_iter().find(|index| index.read().id == index_id) else {
                return Ok(());
            };
            let store = crate::statement_store(ctx);
            let report = crate::admin_check::ReportContext::of(ctx);
            crate::admin_check::check_record_and_index(table, &*store, &index, decode_context, &report)
                .map_err(admin_check_error)
        })
    }
}

/// Go `PlanBuilder.Build`'s default: `ErrUnsupportedType.GenWithStack(
/// "Unsupported type %T", node)` for the Go type `go_type`.
fn unsupported_type(go_type: &str) -> DriverError {
    DriverError::from(
        (&tidb_plannererrors::ERR_UNSUPPORTED_TYPE).gen_with_stack(format!("Unsupported type {go_type}")),
    )
}

/// Where ALTER RANGE journals the range bundle it writes: the keyspace's
/// meta store, and the node that writes it.
pub struct RangeJournal<'a> {
    /// The session's keyspace meta store.
    pub store: &'a dyn tidb_meta::MetaStore,
    /// The writing node, for the intent (`session/<server id>`).
    pub owner: String,
}

/// Go `SimpleExec.executeAlterRange`: the `global` or `meta` range's rule
/// bundle rebuilt from the policy (or emptied for `DEFAULT`, which removes
/// it) and put to PD through the keyspace's PD journal: the statement
/// succeeds only once the bundle's record committed over the generation it
/// prepared against, so of two sessions altering one range the later one
/// to commit is refused and PD keeps the winner's bundle
/// ([`tidb_ddl_pdjournal::direct::write_through`]).
///
/// # Errors
/// An unsupported range or option, an unknown policy, a range without a
/// journal baseline (before the keyspace's cutover), PD's refusal, or a
/// concurrent ALTER RANGE that committed first.
pub fn execute_alter_range(
    s: &tidb_ast::AlterRangeStmt,
    is: &tidb_infoschema::SessionExtendedInfoSchema,
    journal: &RangeJournal<'_>,
) -> Result<(), DriverError> {
    let unknown = |message: String| DriverError::Mysql(tidb_terror::MysqlError::unknown(message));
    let range_name = s.range_name.to_lowercase();
    if range_name != tidb_placement::KEY_RANGE_GLOBAL && range_name != tidb_placement::KEY_RANGE_META {
        return Err(unknown("range name is not supported".to_owned()));
    }
    let Some(tidb_ast::PlacementOption::Policy(policy_name)) = &s.placement else {
        return Err(unknown("only support alter range policy".to_owned()));
    };
    let policy_name_l = policy_name.to_lowercase();
    let bundle = if policy_name_l != tidb_placement::DEFAULT_KWD {
        let Some(policy) = is.policy(policy_name) else {
            return Err(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS
                    .gen_with_stack_by_args(&[policy_name.clone().into()]),
            ));
        };
        let settings = policy.placement_settings.as_ref().map(|settings| settings.read().clone());
        let mut tmp_bundle = tidb_placement::new_bundle_from_options(settings.as_ref())
            .map_err(|error| unknown(error.to_string()))?;
        // reset according range
        tmp_bundle.rebuild_for_range(&range_name, &policy_name_l);
        tmp_bundle
    } else {
        // delete all rules
        let mut bundle = tidb_placement::Bundle::default();
        bundle.rebuild_for_range(&range_name, &policy_name_l);
        tidb_placement::Bundle {
            id: bundle.id,
            ..tidb_placement::Bundle::default()
        }
    };
    let syncer = tidb_domain_infosync::info_syncer::get();
    let (key, value) = tidb_ddl_pdjournal::pd::bundle_entry(&syncer.pd_bundle(&bundle).map_err(unknown)?);
    let planned = tidb_ddl_pdjournal::Planned::new(key, value);
    let scope = tidb_ddl_pdjournal::pd::scope(&syncer);
    tidb_ddl_pdjournal::direct::write_through(
        journal.store,
        &tidb_ddl_pdjournal::pd::InfoSyncerPd(syncer),
        &journal.owner,
        scope,
        &[planned],
    )
    .map_err(|error| unknown(error.to_string()))
}

/// Go `killBySQLStmt`: a SQL `KILL` of a connection (not `KILL QUERY`) marks
/// it as normally closed.
pub fn kill_by_sql_stmt(
    registry: &tidb_sessmgr::ProcessRegistry,
    connection_id: u64,
    query: bool,
    from_remote: bool,
) {
    let normal_close_msg = if query {
        ""
    } else if from_remote {
        tidb_sessmgr::NORMAL_CLOSE_MSG_KILL_STMT_FROM_REMOTE
    } else {
        tidb_sessmgr::NORMAL_CLOSE_MSG_KILL_STMT
    };
    registry.kill_with_normal_close_msg(connection_id, query, false, false, normal_close_msg);
}

/// Go `SimpleExec.executeShutdown`: the statement answers at once, and
/// [`async_delay_shutdown`] stops this process after a second.
fn execute_shutdown(connection_id: u64) {
    tidb_logutil::bg_logger().info(
        "execute shutdown statement",
        &[tidb_log::Field::new("conn", tidb_log::Value::U64(connection_id))],
    );
    tidb_goruntime::go::spawn_os_thread(|| async_delay_shutdown(std::time::Duration::from_secs(1)));
}

/// Go `asyncDelayShutdown`: SIGTERM after `delay`, which the installed
/// handler turns into the graceful stop; SIGKILL once the stop overran its
/// allowance ([`shutdown_kill_delay`]).
fn async_delay_shutdown(delay: std::time::Duration) {
    tidb_goruntime::proc::sleep(delay);
    // Send SIGTERM instead of SIGKILL to allow graceful shutdown and cleanups
    // to work properly.
    signal_hook::low_level::raise(signal_hook::consts::SIGTERM).expect("SIGTERM this process");
    // Sending SIGKILL should not be needed, as SIGTERM causes a graceful
    // shutdown after GracefulWaitBeforeShutdown; this is here in case that
    // does not work for some reason.
    let config = tidb_config::config_tree::config::get_global_config();
    tidb_goruntime::proc::sleep(shutdown_kill_delay(&config));
    tidb_logutil::bg_logger().info(
        "Killing process as grace period is over",
        &[
            tidb_log::Field::new("pid", tidb_log::Value::I64(i64::from(std::process::id()))),
            tidb_log::Field::new("graceTime", tidb_log::Value::I64(config.graceful_wait_before_shutdown)),
        ],
    );
    signal_hook::low_level::raise(signal_hook::consts::SIGKILL).expect("SIGKILL this process");
}

/// Go `asyncDelayShutdown`'s wait before SIGKILL: the shutdown starts at
/// `GracefulWaitBeforeShutdown`, drains clients for up to
/// `GracefulCloseConnectionsTimeout`, and may take 10s more for the rest of
/// the cleanup.
fn shutdown_kill_delay(config: &tidb_config::config_tree::config::Config) -> std::time::Duration {
    let seconds = config.graceful_wait_before_shutdown + config.graceful_close_connections_timeout + 10;
    std::time::Duration::from_secs(u64::try_from(seconds).unwrap_or(0))
}

#[cfg(test)]
mod shutdown_tests {
    // Go asyncDelayShutdown: graceTime + GracefulCloseConnectionsTimeout + 10.
    #[test]
    fn shutdown_kill_delay_covers_the_graceful_stop() {
        let mut config = tidb_config::config_tree::config::Config::default();
        assert_eq!(super::shutdown_kill_delay(&config), std::time::Duration::from_secs(25));
        config.graceful_wait_before_shutdown = 30;
        config.graceful_close_connections_timeout = 5;
        assert_eq!(super::shutdown_kill_delay(&config), std::time::Duration::from_secs(45));
    }
}
