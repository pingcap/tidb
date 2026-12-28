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

//! Go `ShowExec` (`executor/show.go`, `show_stats.go`,
//! `show_placement.go`): `fetchAll` and the fetchers it dispatches to, as
//! provided methods over the session primitives Go's executor reads through
//! `sctx` and its domain.

use tidb_planner_core_operator_logicalop::ShowContents;
use tidb_stats_handle::catalog_statistics::CatalogStatistics;
use tidb_datatype::Datum;
use tidb_stats_handle_autoanalyze::analyze_jobs::AnalyzeStatusProvider;
use tidb_stats_handle_usage_predicatecolumn::cluster_predicate_column::ColumnStatsUsageProvider;
use tidb_hack::{GoCaseCompare, GoToLower};
use tidb_hack::go_to_lower;

use super::placement::*;
use crate::DriverError;

/// Go `ShowExec.Next`: a VARCHAR column is as wide as the longest value SHOW
/// fetched, those a WHERE drops afterwards included.
pub fn raise_varchar_flen(columns: &mut [(String, tidb_datatype::FieldType)], result: &[Vec<Datum>]) {
    for (index, (_, field_type)) in columns.iter_mut().enumerate() {
        if !field_type.code().is_type_varchar() {
            continue;
        }
        let longest = result.iter().filter_map(|row| row[index].as_raw_bytes()).map(<[u8]>::len).max().unwrap_or(0);
        let longest = i64::try_from(longest).unwrap_or(i64::MAX);
        if field_type.flen() < longest {
            field_type.set_flen(longest);
        }
    }
}

/// Go `ShowExec`.
pub trait ShowExec: crate::simple::account_password::AccountPasswordExec {
    /// The statement's infoschema under a name scope: with or without the
    /// session's LOCAL temporary tables (Go `preprocess.go` detaching them
    /// for `SHOW CREATE VIEW` / `SEQUENCE`).
    fn with_catalog_scope<T>(
        &mut self,
        include_local: bool,
        body: impl FnOnce(&mut crate::SessionExtendedInfoSchema) -> Result<T, DriverError>,
    ) -> Result<T, DriverError>;
    /// Go `GlobalBindingHandle`'s bindings, loaded from the domain's cache
    /// or the binding storage.
    fn load_global_bindings(
        &mut self,
    ) -> Result<tidb_bindinfo::binding::SessionBindings, DriverError>;
    /// Go `SessionBindingHandle`: the session's own bindings.
    fn session_bindings_mut(&mut self) -> &mut tidb_bindinfo::binding::SessionBindings;
    /// Go `e.Ctx().Txn(true)`'s start timestamp (`fetchShowMasterStatus`).
    fn activated_txn_start_ts(&mut self) -> i64;
    /// The account table and the session's identity, `None` for a session
    /// with no privilege manager.
    fn privilege_context(&self) -> Option<(&tidb_privilege::PrivilegeRegistry, &str, &str)>;
    /// Go `RequestVerification` with any of `mask`'s privileges.
    fn has_any_scoped_privilege(&self, database: &str, table: &str, mask: u64) -> bool;
    /// Go `DBIsVisible`.
    fn database_is_visible(&self, database: &str) -> bool;
    /// The schema visibility the information_schema readers filter by.
    fn schema_visibility(&self) -> crate::infoschema_reader::SchemaVisibility;
    /// Go `buildShow`'s 1044 gate on the schema.
    fn require_visible_database(&self, database: &str) -> Result<(), DriverError>;
    /// Go `ErrNoDB` for an unqualified name with no current database.
    fn require_current_database(&self) -> Result<&str, DriverError>;
    /// Go `infoschema`'s `TableSizeStats` image: the statement's catalog
    /// with the table-size cache folded in.
    fn table_storage_statistics_catalog(&mut self) -> Result<crate::SessionExtendedInfoSchema, DriverError>;
    /// The `ctx` Go hands `ShowExec.Next`: the running command's.
    fn execution_context(&self) -> tidb_gocontext::Context;
    /// Go `ExecRestrictedSQL` with `options` on the session's restricted
    /// executor: the rows.
    ///
    /// # Errors
    ///
    /// The statement's failure.
    fn exec_restricted_sql_with_options(
        &mut self,
        ctx: &tidb_gocontext::Context,
        options: &[tidb_sqlexec::OptionFuncAlias],
        sql: &str,
        args: &[tidb_sqlescape::SqlArg],
    ) -> Result<Vec<Vec<Datum>>, DriverError>;
    /// Go `ShowExec.fetchShowTableStatus`: the 1044 gate SHOW TABLES applies,
    /// the unknown schema, then a query over `information_schema.tables` on
    /// the issuer, using its transaction timestamp unless tidb_snapshot
    /// overrides it; each table the extractor admits by its lowercased name.
    ///
    /// # Errors
    ///
    /// The query's failure.
    fn fetch_show_table_status(
        &mut self,
        database: &str,
        extractor: crate::show::Extractor<'_>,
    ) -> Result<Vec<Vec<Datum>>, DriverError>
    where
        Self: crate::sessionctx::SessionContext,
    {
        self.require_visible_database(database)?;
        if self.table_storage_statistics_catalog()?.table_names(database).is_none() {
            return Err(DriverError::from(
                tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS.gen_with_stack_by_args(&[database.into()]),
            ));
        }
        let vars = self.session_vars();
        let snapshot = if vars.snapshot_ts() != 0 {
            vars.snapshot_ts()
        } else {
            u64::try_from(vars.current_tso.value()).unwrap_or_default()
        };
        let context = tidb_kv::with_internal_source_type(
            &self.execution_context(),
            tidb_kv::INTERNAL_TXN_STATS_FOREGROUND_PRIORITY,
        );
        let options = [
            tidb_sqlexec::exec_option_with_snapshot(snapshot),
            std::sync::Arc::new(tidb_sqlexec::exec_option_use_cur_session) as tidb_sqlexec::OptionFuncAlias,
        ];
        let mut rows = self.exec_restricted_sql_with_options(&context, &options,
            "SELECT table_name, engine, version, row_format, table_rows, avg_row_length, data_length, max_data_length, index_length, data_free, auto_increment, create_time, update_time, check_time, table_collation, IFNULL(checksum,''), create_options, table_comment FROM information_schema.tables WHERE lower(table_schema)=%? ORDER BY table_name",
            &[tidb_sqlescape::SqlArg::from(go_to_lower(database).as_str())],
        )?;
        rows.retain(|row| {
            let name = go_to_lower(tidb_datatype::datum_text::sysvar_datum_text(&row[0]).unwrap_or_default());
            crate::show::extractor_admits(extractor, &name, &name)
        });
        Ok(rows)
    }
    /// Go `statstypes.ColumnStatsUsage` storage reader.
    fn column_stats_usage_provider(&self) -> Option<std::sync::Arc<dyn ColumnStatsUsageProvider>>;
    /// Go's `mysql.analyze_jobs` reader.
    fn analyze_status_provider(&self) -> Option<std::sync::Arc<dyn AnalyzeStatusProvider>>;
    /// Whether SEM hides the status variable `name`.
    fn sem_hides_status_var(&self, name: &str) -> bool;
    /// Go `ShowExec.fetchShowStatus`: one `Variable_name | Value` row per
    /// status variable `variable.GetStatusVars` collects from the registered
    /// `Statistics` providers, sorted by name; `GLOBAL` skips the
    /// session-only ones, and SEM hides its invisible ones.
    ///
    /// # Errors
    ///
    /// A provider's failure.
    fn fetch_show_status(&self, global: bool) -> Result<Vec<Vec<Datum>>, DriverError>
    where
        Self: crate::sessionctx::SessionContext,
    {
        let status_vars = tidb_variable::statusvar::get_status_vars(Some(self.session_vars()))
            .map_err(|error| DriverError::Mysql(tidb_terror::MysqlError::unknown(error)))?;
        Ok(status_vars
            .into_iter()
            .filter(|(name, status)| {
                !(global && status.scope == tidb_variable::sysvar::SCOPE_SESSION)
                    && !self.sem_hides_status_var(name)
            })
            .map(|(name, status)| vec![Datum::Bytes(name.into_bytes()), Datum::Bytes(status.value.into_bytes())])
            .collect())
    }
    /// The warnings the previous statement reported.
    fn statement_warnings(&self) -> &[tidb_context::SqlWarn];
    /// Go `ShowExec.fetchShowWarnings(errOnly)`: one `Level | Code | Message`
    /// row per reported warning (errors only for SHOW ERRORS), or, for SHOW
    /// COUNT(*), the one count.
    fn fetch_show_warnings(&self, count_only: bool, errors_only: bool) -> Vec<Vec<Datum>> {
        let reported = self
            .statement_warnings()
            .iter()
            .filter(|warning| !errors_only || warning.warning_level() == tidb_context::WarningLevel::Error);
        if count_only {
            return vec![vec![Datum::Int(reported.count() as i64)]];
        }
        reported
            .map(|warning| {
                vec![
                    Datum::Bytes(warning.level.as_bytes().to_vec()),
                    Datum::Int(i64::from(warning.code())),
                    // A message quoting the client's SQL (a parse error's
                    // `near` text) carries a byte that is not UTF-8 as its
                    // `raw_bytes` escape; Go's message holds the byte.
                    Datum::Bytes(tidb_hack::raw_bytes::str_to_bytes(&warning.message()).into_owned()),
                ]
            })
            .collect()
    }
    /// What the instance-wide `information_schema` readers read of this
    /// session.
    fn viewer_state(&self) -> crate::memtable_reader::ViewerState;
    /// Go `SessionManager`: this server's process registry.
    fn process_registry(&self) -> Option<tidb_sessmgr::ProcessRegistry>;
    /// Go `fetchShowSessionStates` over `EncodeStates`.
    fn fetch_show_session_states(&self) -> Result<Vec<Vec<Datum>>, DriverError>;
    /// Go `fetchShowClusterConfigs`.
    fn fetch_cluster_config(
        &mut self,
        filters: &[tidb_planner::memtable_predicate_extractor::ClusterTableFilter],
    ) -> Result<Vec<Vec<Datum>>, DriverError>;

    /// Go `buildShow`'s selections over a virtual SHOW result: `LIKE`
    /// matches the first column and `WHERE` is a `LogicalSelection` over the
    /// result's own columns. A `WHERE` that reads a subquery is planned as
    /// that selection, which builds the subquery the way any SELECT's does
    /// (`field IN (SELECT ...)`, `field < ALL (SELECT ...)`); any other
    /// predicate evaluates row by row against the same columns.
    /// Go `ShowExec.fetchShowAffinity`: one row per table (`table` level) or
    /// partition (`partition` level) carrying an AFFINITY, with its PD group's
    /// state from `affinity.GetGroupStates` -- NULL where PD holds no such
    /// group. The rows follow `ListTablesWithSpecialAttribute` over infoschema
    /// v2: schema name, then table id, both descending, each table the
    /// extractor admits by its lowercased name.
    fn fetch_show_affinity(
        &mut self,
        extractor: crate::show::Extractor<'_>,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        struct AffinityRow {
            db: String,
            table: String,
            partition: Option<String>,
            group_id: String,
        }
        // Go master 727915525b9: read the statement's infoschema, including
        // tidb_snapshot. V2 already has all affinity tables resident. V1
        // enumerates the shared catalog so local temporary tables can't hide them.
        let databases = self.with_catalog_mut(|catalog| {
            let matches = |table: &tidb_model::TableInfo| {
                let name = table.name.lowercase();
                table.affinity.is_some() && crate::show::extractor_admits(extractor, name, name)
            };
            if catalog.is_v2() {
                return Ok(catalog.list_tables_with_special_attribute(matches));
            }

            // Match V2's descending database name and table ID order.
            let mut databases = Vec::new();
            for database in catalog.database_names() {
                let mut tables = Vec::new();
                for name in catalog.table_names(&database).unwrap_or_default() {
                    let Some(crate::TableEntry::Kv(table)) =
                        catalog.shared_table_in(&database, &name)
                    else {
                        continue;
                    };
                    if matches(&table.read_meta()) {
                        tables.push(table.meta());
                    }
                }
                if !tables.is_empty() {
                    tables.sort_by_cached_key(|table| std::cmp::Reverse(table.read().id));
                    databases.push((tidb_ast::CiString::new(database), tables));
                }
            }
            databases.sort_by(|(left, _), (right, _)| right.lowercase().cmp(left.lowercase()));
            Ok(databases)
        })?;

        let codec = self.region_store().keyspace();
        // Go checks visibility once per table, before expanding its partitions.
        let mut infos = Vec::new();
        for (database, tables) in databases {
            let db = database.original();
            for table in tables {
                let table = table.read();
                let table_name = table.name.original();
                if !self.has_any_scoped_privilege(db, table_name, tidb_privilege::all_priv_mask()) {
                    continue;
                }
                let Some(affinity) = table.affinity.as_ref() else {
                    continue;
                };
                let table_id = table.id;
                let row = |partition: Option<String>, group_id: String| AffinityRow {
                    db: db.to_owned(),
                    table: table_name.to_owned(),
                    partition,
                    group_id,
                };
                match affinity.read().level.as_str() {
                    "table" => infos.push(row(
                        None,
                        tidb_ddl::ddl_affinity::get_table_affinity_group_id(&codec, table_id),
                    )),
                    "partition" => {
                        let Some(partition) = table.get_partition_info() else {
                            continue;
                        };
                        partition.read().definitions.with_visible(|definitions| {
                            for definition in definitions {
                                infos.push(row(
                                    Some(definition.name.original().to_owned()),
                                    tidb_ddl::ddl_affinity::get_partition_affinity_group_id(
                                        &codec,
                                        table_id,
                                        definition.id,
                                    ),
                                ));
                            }
                        });
                    }
                    _ => {}
                };
            }
        }
        // Query only the groups of the tables the SHOW filters and the
        // privileges admit.
        let group_ids: Vec<String> = infos.iter().map(|info| info.group_id.clone()).collect();
        let states = tidb_domain_affinity::get_group_states(&group_ids).map_err(|error| {
            DriverError::Mysql(crate::MysqlError::unknown(error.to_string()))
        })?;
        let rows = infos
            .into_iter()
            .map(|info| {
                let state = states.get(&info.group_id);
                let text = |text: &str| Datum::Bytes(text.as_bytes().to_vec());
                vec![
                    text(&info.db),
                    text(&info.table),
                    info.partition.as_deref().map_or(Datum::Null, text),
                    state
                        .filter(|state| state.group.leader_store_id != 0)
                        .map_or(Datum::Null, |state| {
                            Datum::UInt(state.group.leader_store_id)
                        }),
                    state
                        .filter(|state| !state.group.voter_store_ids.is_empty())
                        .map_or(Datum::Null, |state| {
                            text(
                                &state
                                    .group
                                    .voter_store_ids
                                    .iter()
                                    .map(u64::to_string)
                                    .collect::<Vec<_>>()
                                    .join(","),
                            )
                        }),
                    state.map_or(Datum::Null, |state| {
                        text(match state.phase.as_str() {
                            "pending" => "Pending",
                            "preparing" => "Preparing",
                            "stable" => "Stable",
                            other => other,
                        })
                    }),
                    state.map_or(Datum::Null, |state| Datum::Int(state.region_count)),
                    state.map_or(Datum::Null, |state| Datum::Int(state.affinity_region_count)),
                    // Go dae13f380e6: PD's policy, `auto` when PD reports none.
                    state.map_or(Datum::Null, |state| {
                        text(match state.group.balance_policy.as_str() {
                            "" => tidb_ast::TABLE_AFFINITY_POLICY_AUTO,
                            policy => policy,
                        })
                    }),
                ]
            })
            .collect();
        Ok(rows)
    }

    /// Go `ShowExec.fetchShowCreateDatabase`.
    fn fetch_show_create_database(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let database = &contents.db_name;
        self.require_visible_database(database)?;
        let (reported, charset, placement, read_only) = self.with_catalog_mut(|catalog| {
            let (reported, charset) =
                catalog.database_definition(database).ok_or_else(|| {
                    DriverError::from(
                        tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                            .gen_with_stack_by_args(&[(database.clone()).into()]),
                    )
                })?;
            let placement = catalog
                .database_placement_policy(database)
                .map(|reference| reference.name.original().to_owned());
            let read_only = catalog.schema_by_name(database).is_some_and(|info| info.read().read_only);
            Ok((reported, charset, placement, read_only))
        })?;
        Ok(crate::show::create_database::rows(
            reported,
            charset,
            placement.as_deref(),
            read_only,
            contents.if_not_exists,
            self.session_vars().sql_mode().has_ansi_quotes_mode(),
        ))
    }

    /// Go `ShowExec.fetchShowCreateResourceGroup`: the group by name, reported
    /// under the name as written beside `CREATE RESOURCE GROUP` followed by
    /// its settings.
    fn fetch_show_create_resource_group(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let group_name = &contents.resource_group_name;
        let text = self.with_catalog_mut(|catalog| {
            let group = catalog.resource_group(group_name).ok_or_else(|| {
                DriverError::Mysql(tidb_terror::MysqlError::from_terror(
                    &tidb_infoschema::infoschema_errors::ERR_RESOURCE_GROUP_NOT_EXISTS
                        .gen_with_stack_by_args(&[group_name.into()]),
                ))
            })?;
            let settings = group
                .settings
                .as_ref()
                .map(|settings| settings.to_string())
                .unwrap_or_default();
            Ok(format!(
                "CREATE RESOURCE GROUP `{}` {settings}",
                group.name.original()
            ))
        })?;
        Ok(vec![vec![
            Datum::Bytes(group_name.clone().into_bytes()),
            Datum::Bytes(text.into_bytes()),
        ]])
    }

    /// Go `ShowExec.fetchShowCreatePlacementPolicy`: the written name beside
    /// `ConstructResultOfShowCreatePlacementPolicy`.
    fn fetch_show_create_placement_policy(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let policy_name = &contents.db_name;
        let (reported, clause) = self.with_catalog_mut(|catalog| {
            catalog
                .policy(policy_name)
                .map(|policy| {
                    let settings = policy
                        .placement_settings
                        .as_ref()
                        .map(|settings| settings.read().to_clause())
                        .unwrap_or_default();
                    (policy.name.original().to_owned(), settings)
                })
                .ok_or_else(|| {
                    DriverError::from(
                        tidb_infoschema::infoschema_errors::ERR_PLACEMENT_POLICY_NOT_EXISTS
                            .gen_with_stack_by_args(&[policy_name.clone().into()]),
                    )
                })
        })?;
        Ok(crate::show::create_placement_policy::rows(policy_name, &reported, &clause))
    }

    /// Go `ShowExec.fetchShowCreateTable` over the object the name resolves
    /// to for the session, a view's or a sequence's own definition included.
    fn fetch_show_create_table(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let (database, table_name) = (&contents.db_name, contents.table_name.as_deref().unwrap_or_default());
        let ctx = self.statement_context(false);
        let sql_mode = self.session_vars().sql_mode();
        self.with_catalog_scope(true, |catalog| {
            let table = match catalog.table_by_name(&go_to_lower(database), table_name)? {
                crate::TableEntry::View(view) => return Ok(vec![create_view_row(&view.read(), sql_mode)]),
                crate::TableEntry::Sequence(sequence) => return Ok(vec![create_sequence_row(sequence, sql_mode)]),
                crate::TableEntry::Kv(table) => table,
            };
            let stored = match table.name() {
                name if name.is_empty() => table_name.to_owned(),
                name => name,
            };
            // Go `ConstructResultOfShowCreateTable`: the policies of a
            // non-temporary table.
            let masking_policies = if table.temp_table_type() == tidb_model::TempTableType::NONE {
                catalog
                    .all_masking_policies(&tidb_gocontext::Context::background())
                    .map_err(DriverError::Mysql)?
            } else {
                Vec::new()
            };
            let text = crate::show::create::construct_result_of_show_create_table(
                database,
                &stored,
                table,
                &ctx,
                true,
                &masking_policies,
            )?;
            Ok(vec![vec![Datum::Bytes(stored.into_bytes()), Datum::Bytes(text.into_bytes())]])
        })
    }

    /// Go `ShowExec.fetchShowCreateSequence`. The preprocessor detaches the
    /// LOCAL temporary tables, so one of the same name does not shadow it.
    fn fetch_show_create_sequence(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let table_name = contents.table_name.as_deref().unwrap_or_default();
        let sql_mode = self.session_vars().sql_mode();
        self.with_catalog_scope(false, |catalog| match catalog.table_by_name(&go_to_lower(&contents.db_name), table_name)? {
            crate::TableEntry::Sequence(sequence) => Ok(vec![create_sequence_row(sequence, sql_mode)]),
            entry => Err(wrong_object(&contents.db_name, &entry.stored_name(), "SEQUENCE")),
        })
    }

    /// Go `ShowExec.fetchShowCreateView`, over the persistent tables too.
    fn fetch_show_create_view(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let table_name = contents.table_name.as_deref().unwrap_or_default();
        let sql_mode = self.session_vars().sql_mode();
        self.with_catalog_scope(false, |catalog| match catalog.table_by_name(&go_to_lower(&contents.db_name), table_name)? {
            crate::TableEntry::View(view) => Ok(vec![create_view_row(&view.read(), sql_mode)]),
            // Go names the schema as stored here, as written for a sequence.
            entry => {
                let schema = catalog.schema_by_name(&contents.db_name);
                let stored = schema.map_or_else(|| contents.db_name.clone(), |info| info.read().name.original().to_owned());
                Err(wrong_object(&stored, &entry.stored_name(), "VIEW"))
            }
        })
    }

    /// Go `ShowNextRowIDExec.Next`: one row per allocator of the table, read
    /// through the domain's infoschema, which holds no local temporary table.
    fn show_next_row_id_rows(&mut self, path: &[String]) -> Result<Vec<Vec<Datum>>, DriverError> {
        let [database, table_name] = path else {
            return Err(DriverError::unsupported("SHOW TABLE NEXT_ROW_ID without its table"));
        };
        let ctx = self.statement_context(false);
        let ids = self.with_catalog_mut(|catalog| {
            let Some(entry) = catalog.persistent_table_in(database, table_name) else {
                return Err(DriverError::from(
                    tidb_infoschema::err_table_not_exists(&tidb_hack::go_to_lower(&database), &table_name),
                ));
            };
            // Go gives every table without an integer primary key a row id
            // allocator; a view's and a sequence's hands out nothing.
            let unused_row_id = || (tidb_model::column::EXTRA_HANDLE_NAME.to_owned(), 1, "_TIDB_ROWID");
            match entry {
                crate::TableEntry::Kv(table) => table
                    .next_global_row_ids(Some(&ctx as &dyn tidb_tblctx::MutateContext))
                    .map_err(|error| DriverError::from(tidb_terror::MysqlError::from(error))),
                crate::TableEntry::View(_) => Ok(vec![unused_row_id()]),
                crate::TableEntry::Sequence(sequence) => {
                    let next = sequence.allocator.next_global_auto_id().map_err(|error| match error {
                        tidb_autoid::sequence::SequenceError::Store(error) => DriverError::from(error),
                        error => DriverError::from(tidb_terror::MysqlError::unknown(error.to_string())),
                    })?;
                    Ok(vec![unused_row_id(), (String::new(), next, "SEQUENCE")])
                }
            }
        })?;
        Ok(ids
            .into_iter()
            .map(|(column, next, id_type)| {
                vec![
                    Datum::Bytes(database.as_bytes().to_vec()),
                    Datum::Bytes(table_name.as_bytes().to_vec()),
                    Datum::Bytes(column.into_bytes()),
                    Datum::Int(next),
                    Datum::Bytes(id_type.as_bytes().to_vec()),
                ]
            })
            .collect())
    }

    /// Go `ShowExec.fetchShowImportJobs`: the import jobs this user may
    /// see, or the one `job_id` names.
    fn fetch_show_import_jobs(&mut self, _job_id: Option<i64>) -> Result<Vec<Vec<Datum>>, DriverError> {
        Ok(Vec::new())
    }

    /// Go master `ShowExec.fetchAll`'s materialized view arms (SHOW
    /// MATERIALIZED VIEWS / VIEW LOGS / CREATE MATERIALIZED VIEW (LOG) /
    /// REMAIN_LOGS / WAIT_PURGE), which read the logs on a system session.
    fn fetch_show_materialized_view(
        &mut self,
        contents: &ShowContents,
        _extractor: crate::show::Extractor<'_>,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        Err(DriverError::unsupported(format!("SHOW {:?} on this tier", contents.tp)))
    }

    /// Go `ShowExec.fetchShowImportGroups`.
    fn fetch_show_import_groups(&mut self, _group_key: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        Ok(Vec::new())
    }

    /// Go `ShowExec.fetchAll`: the rows of one planned SHOW, by its type.
    /// Only the kinds [`is_planned_show`] lists reach it.
    fn fetch_all(&mut self, leaf: &tidb_planner_core_operator_physicalop::PhysicalShow) -> Result<Vec<Vec<Datum>>, DriverError> {
        use tidb_ast::ShowStmtType as T;
        let contents = &leaf.contents;
        let extractor = base_extractor(leaf);
        match contents.tp {
            T::Charset => Ok(crate::show::fetch_show_charset(self)),
            T::Collation => Ok(crate::show::fetch_show_collation(self, extractor)),
            T::Columns => self.fetch_show_columns(contents, extractor),
            T::Config => self.fetch_cluster_config(&[Default::default()]),
            T::CreateTable => self.fetch_show_create_table(contents),
            T::CreateSequence => self.fetch_show_create_sequence(contents),
            T::CreateUser => {
                let spec = contents
                    .user
                    .as_ref()
                    .ok_or_else(|| DriverError::unsupported("SHOW CREATE USER without a user"))?;
                self.fetch_show_create_user(spec)
            }
            T::CreateView => self.fetch_show_create_view(contents),
            T::CreateDatabase => self.fetch_show_create_database(contents),
            T::CreatePlacementPolicy => self.fetch_show_create_placement_policy(contents),
            T::CreateResourceGroup => self.fetch_show_create_resource_group(contents),
            T::MaskingPolicies => self.fetch_show_masking_policies(
                &contents.db_name,
                contents.table_name.as_deref().unwrap_or_default(),
            ),
            T::Databases => {
                // Go `infoschema.AllSchemaNames(e.is)`: the statement's
                // infoschema, a `tidb_snapshot` one included.
                let catalog = self.with_catalog_mut(|catalog| Ok(catalog.clone()))?;
                Ok(crate::show::fetch_show_databases(self, &catalog, extractor))
            }
            T::Engines => Ok(crate::show::fetch_show_engines()),
            T::Grants => self.fetch_show_grants(contents.user.as_ref(), &contents.roles),
            T::Index => self.fetch_show_index(&contents.db_name, contents.table_name.as_deref().unwrap_or_default()),
            T::Status => self.fetch_show_status(contents.global_scope),
            T::MaterializedViews
            | T::MaterializedViewLogs
            | T::MaterializedViewRemainLogs
            | T::MaterializedViewLogWaitPurge
            | T::CreateMaterializedView
            | T::CreateMaterializedViewLog => self.fetch_show_materialized_view(contents, extractor),
            T::Tables => {
                // Go `fetchShowTables` reads `e.is`, the statement's
                // infoschema (a `tidb_snapshot` one included), and lists no
                // LOCAL temporary table.
                let catalog = self.with_catalog_scope(false, |catalog| Ok(catalog.clone()))?;
                crate::show::fetch_show_tables(self, &catalog, &contents.db_name, contents.full, extractor)
            }
            T::TableStatus => self.fetch_show_table_status(&contents.db_name, extractor),
            T::Variables => Ok(crate::show::fetch_show_variables(self, contents.global_scope, extractor)),
            T::Warnings => Ok(self.fetch_show_warnings(contents.count_warnings_or_errors, false)),
            T::Errors => Ok(self.fetch_show_warnings(contents.count_warnings_or_errors, true)),
            T::ProcessList => Ok(self.fetch_show_process_list(contents.full)),
            // Go `fetchShowProcedureStatus`, `fetchShowTriggers` and the
            // `ShowEvents` / `ShowProfiles` / `ShowFunctionStatus` arms
            // answer nothing; `fetchShowOpenTables` answers the empty set;
            // `fetchShowPlugins` lists an empty `plugin.GetAll()`.
            T::ProcedureStatus
            | T::FunctionStatus
            | T::Triggers
            | T::Events
            | T::Profiles
            | T::OpenTables
            | T::Plugins => Ok(Vec::new()),
            T::StatsExtended => Err(DriverError::unsupported("Extended statistics feature has been removed")),
            T::StatsMeta => crate::show_stats::fetch_show_stats_meta(self, leaf.extractor.as_deref()),
            T::StatsHistograms => crate::show_stats::fetch_show_stats_histogram(self),
            T::StatsBuckets => crate::show_stats::fetch_show_stats_buckets(self),
            T::StatsTopN => crate::show_stats::fetch_show_stats_top_n(self),
            T::StatsHealthy => crate::show_stats::fetch_show_stats_healthy(self, leaf.extractor.as_deref()),
            T::StatsLocked => crate::show_stats::fetch_show_stats_locked(self),
            T::HistogramsInFlight => crate::show_stats::fetch_show_histograms_in_flight(self),
            T::ColumnStatsUsage => crate::show_stats::fetch_show_column_stats_usage(self),
            // Go `executorBuilder.buildShow`: "show master status need start
            // ts", then `fetchShowMasterStatus`.
            T::MasterStatus | T::BinlogStatus => Ok(super::fetch_show_master_status(self.activated_txn_start_ts())),
            T::Privileges => Ok(super::fetch_show_privileges()),
            // LIKE is a case-sensitive selection on `Original_sql`: Go gives
            // BINDINGS no extractor.
            T::Bindings => self.fetch_show_bind(contents.global_scope),
            T::BindingCacheStatus => self.fetch_show_binding_cache_status(),
            T::AnalyzeStatus => self.fetch_show_analyze_status(),
            T::Regions => {
                let store = self.region_store();
                self.with_catalog_mut(|catalog| {
                    crate::show_regions::fetch_show_table_regions(
                        catalog,
                        store.as_ref(),
                        &contents.db_name,
                        contents.table_name.as_deref().unwrap_or_default(),
                        &contents.table_partitions,
                        (!contents.index_name.is_empty()).then_some(contents.index_name.as_str()),
                    )
                })
            }
            T::Distributions => {
                let keyspace = self.region_store().keyspace();
                self.with_catalog_mut(|catalog| {
                    crate::show_regions::fetch_show_distributions(
                        catalog,
                        &keyspace,
                        &contents.db_name,
                        contents.table_name.as_deref().unwrap_or_default(),
                        &contents.table_partitions,
                    )
                })
            }
            // Go `fetchShowBuiltins`.
            T::Builtins => {
                Ok(crate::get_builtin_list().into_iter().map(|name| vec![Datum::new_string_datum(name)]).collect())
            }
            T::Backups => Ok(crate::brie::GLOBAL_BRIE_QUEUE.fetch_show_brie(tidb_ast::BrieKind::Backup)),
            T::Restores => Ok(crate::brie::GLOBAL_BRIE_QUEUE.fetch_show_brie(tidb_ast::BrieKind::Restore)),
            // Go gives the placement forms no extractor, so LIKE is the
            // plan's selection. The labels' restricted SQL fails with the
            // store-status retriever's plain error.
            T::PlacementLabels => crate::memtable_retrievers::fetch_show_placement_labels(self.region_store().as_ref())
                .map_err(|message| DriverError::Mysql(crate::MysqlError::unknown(message))),
            T::Placement => self.fetch_show_placement(),
            T::PlacementForDatabase => self.fetch_show_placement_for_db(&contents.db_name),
            T::PlacementForTable => self.fetch_show_placement_for_table(contents),
            T::PlacementForPartition => self.fetch_show_placement_for_partition(contents),
            T::SessionStates => self.fetch_show_session_states(),
            T::ImportJobs => self.fetch_show_import_jobs(contents.import_job_id),
            T::ImportGroups => self.fetch_show_import_groups(&contents.import_group_key),
            T::DistributionJobs => crate::distribute::fetch_show_distribution_jobs(
                contents.distribution_job_id,
                &*self.region_store(),
                &self.session_vars().logger(),
            ),
            T::Affinity => self.fetch_show_affinity(extractor),
            other => Err(DriverError::unsupported(format!("SHOW {other:?} is not planned"))),
        }
    }

    /// Go `ShowExec.fetchShowIndex`: one row per index COLUMN, the clustered
    /// primary key first, then the table's own indexes in definition order.
    ///
    /// Cardinality is each column's NDV from the table's stats and Sub_part
    /// the declared prefix length; Packed is NULL and Comment empty, as Go
    /// writes them; Expression is NULL when no expression key part exists;
    /// Global is the stored `IndexInfo.Global` flag.
    fn fetch_show_index(&mut self, database: &str, table_name: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.require_any_table_privilege(database, table_name, tidb_privilege::all_priv_mask())?;
        let stats_handle = self.stats_handle();
        self.with_catalog_mut(|catalog| {
            let entry = catalog.table_by_name(&go_to_lower(database), table_name)?;
            let table = match entry {
                crate::TableEntry::Kv(table) => table,
                // A view's `TableInfo` carries no indexes (Go answers
                // the header and no rows).
                crate::TableEntry::View(_)
                | crate::TableEntry::Sequence(_) => return Ok(Vec::new()),
            };
            // Go `GetPhysicalTableStats(tb.Meta().ID, ...)`.
            let statistics = catalog.table_statistics_in(&stats_handle, table.table_id());
            Ok(crate::show::index::show_index_rows(&table.name(), table, |column_id| {
                statistics
                    .as_ref()
                    .and_then(|statistics| statistics.hist_coll.get_column(column_id))
                    .map_or(0, |column| {
                        column
                            .histogram
                            .ndv
                    })
            }))
        })
    }

    /// Go `ShowExec.getTable` and the check that follows it in
    /// `fetchShowColumns` and `fetchShowIndex`: once the table resolves, the
    /// account needs one of `mask`'s privileges on it, and is refused as a
    /// denied SELECT on the table as stored. A missing table is left to the
    /// caller, which reports it.
    fn require_any_table_privilege(&self, database: &str, table_name: &str, mask: u64) -> Result<(), DriverError> {
        let Some(stored_name) = self
            .lock_catalog()?
            .table_in(database, table_name)
            .map(|entry| match entry {
                crate::TableEntry::Kv(table) if !table.name().is_empty() => table.name().to_owned(),
                crate::TableEntry::View(view) => view.read().name.original().to_owned(),
                _ => table_name.to_owned(),
            })
        else {
            return Ok(());
        };
        match self.privilege_context() {
            Some((_, user, host)) if !self.has_any_scoped_privilege(database, table_name, mask) => {
                Err(DriverError::from(tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                    "SELECT".into(),
                    user.to_owned().into(),
                    host.to_owned().into(),
                    stored_name.into(),
                ])))
            }
            _ => Ok(()),
        }
    }

    /// Go `ShowExec.fetchShowColumns`: one row per column of the table (its
    /// hidden ones too with `extended`), the `FULL` shape with `full`, each
    /// column the extractor admits by its lowercased name.
    fn fetch_show_columns(
        &mut self,
        contents: &ShowContents,
        extractor: crate::show::Extractor<'_>,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        let (database, table_name) = (&contents.db_name, contents.table_name.as_deref().unwrap_or_default());
        let (full, extended) = (contents.full, contents.extended);
        let admits = |name: &str| {
            let lower = go_to_lower(name);
            crate::show::extractor_admits(extractor, &lower, &lower)
        };
        self.require_any_table_privilege(database, table_name, tidb_privilege::all_column_privs_mask())?;
        let ctx = self.statement_context(false);
        let rows = self.with_catalog_mut(|catalog| {
            let entry = catalog.table_by_name(&go_to_lower(database), table_name)?;
            if let crate::TableEntry::View(view) = entry {
                // Go re-plans the body here (`tryFillViewColumnType`), so the
                // types reported are the ones the base tables have now, and a
                // body that no longer resolves fails the statement with its
                // own error rather than with ErrViewInvalid.
                let view = view.clone();
                let columns = crate::view_column_list(&view.read(), database, catalog, &ctx)?;
                return Ok(columns
                    .iter()
                    .filter(|(candidate, _)| admits(candidate))
                    .map(|(name, field_type)| crate::show::columns::view_column_description(name, field_type, full))
                    .collect::<Vec<_>>());
            }
            let table = match entry {
                crate::TableEntry::Kv(table) => table,
                // A sequence has no columns.
                crate::TableEntry::Sequence(_) => return Ok(Vec::new()),
                _ => return Err(DriverError::unsupported("SHOW COLUMNS needs a storage-backed table")),
            };
            // `EXTENDED` adds the hidden columns MySQL keeps internally
            // (`tb.Cols()` rather than `tb.VisibleCols()`).
            let listed = if extended {
                table.columns().iter().enumerate().collect()
            } else {
                table.visible_columns()
            };
            listed
                .into_iter()
                .filter(|(_, candidate)| admits(candidate.read().name.original()))
                .map(|(offset, candidate)| crate::show::columns::new_col_desc(candidate, offset, table, full, &ctx))
                .collect::<Result<Vec<_>, _>>()
        })?;
        Ok(rows)
    }

    /// Go `dataForAnalyzeStatusHelper`, which both `SHOW ANALYZE STATUS` and
    /// `information_schema.ANALYZE_STATUS` answer with: the recorded analyze
    /// jobs the session may see, with a running job's progress estimate.
    fn fetch_show_analyze_status(&mut self) -> Result<Vec<Vec<Datum>>, DriverError> {
        let provider = self.analyze_status_provider();
        let ctx = self.execution_context();
        let visibility = self.schema_visibility();
        let zone = self.session_time_zone();
        let stats_handle = self.stats_handle();
        self.with_catalog_mut(|catalog| {
            crate::infoschema_reader::data_for_analyze_status_helper(
                provider.as_deref(),
                &ctx,
                &visibility,
                &zone,
                &stats_handle,
                catalog,
            )
        })
    }

    /// Go `ShowExec.fetchShowPlacementForDB`.
    fn fetch_show_placement_for_db(&mut self, database: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.require_visible_database(database)?;
        self.with_catalog_mut(|catalog| {
            let Some(name) = catalog
                .database_names()
                .into_iter()
                .find(|name| name.go_lower_eq(database))
            else {
                return Err(DriverError::from(
                    tidb_infoschema::infoschema_errors::ERR_DATABASE_NOT_EXISTS
                        .gen_with_stack_by_args(&[database.into()]),
                ));
            };
            Ok(database_rows(catalog, &mut ScheduleStates::new(), &name)?.into_iter().collect())
        })
    }

    /// Go `ShowExec.fetchShowPlacementForTable`.
    fn fetch_show_placement_for_table(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let (database, table_name) = (&contents.db_name, contents.table_name.as_deref().unwrap_or_default());
        self.with_catalog_mut(|catalog| {
            let (database, entry_name, entry) =
                placement_table(catalog, database, table_name)?;
            table_rows(catalog, &mut ScheduleStates::new(), &database, entry, &entry_name)
                .map(|(own, _)| own.into_iter().collect())
        })
    }

    /// Go `ShowExec.fetchShowPlacementForPartition`.
    fn fetch_show_placement_for_partition(&mut self, contents: &ShowContents) -> Result<Vec<Vec<Datum>>, DriverError> {
        let (database, table_name) = (&contents.db_name, contents.table_name.as_deref().unwrap_or_default());
        let partition = &contents.partition;
        self.with_catalog_mut(|catalog| {
            let (database, entry_name, entry) =
                placement_table(catalog, database, table_name)?;
            let unknown = || {
                DriverError::from(
                    tidb_table::table_errors::ERR_UNKNOWN_PARTITION
                        .gen_with_stack_by_args(&[
                            partition.clone().into(),
                            entry_name.clone().into(),
                        ]),
                )
            };
            let crate::TableEntry::Kv(table) = entry else {
                return Err(unknown());
            };
            let Some(pi) = table.read_meta().get_partition_info() else {
                return Err(unknown());
            };
            let definitions = pi.read().definitions.snapshot();
            let Some(definition) = definitions
                .iter()
                .find(|definition| definition.name.original().go_lower_eq(partition))
            else {
                return Err(unknown());
            };
            let table_placement = crate::show_regions::get_policy_placement(catalog, table.placement_policy().as_ref())?;
            let policy = definition
                .placement_policy_ref
                .as_ref()
                .map(|reference| reference.read().clone());
            let placement = crate::show_regions::get_policy_placement(catalog, policy.as_ref())?
                .or(table_placement);
            let Some(placement) = placement else {
                return Ok(Vec::new());
            };
            Ok(vec![row(
                format!(
                    "TABLE {database}.{entry_name} PARTITION {}",
                    definition.name
                ),
                &placement,
                fetch_schedule_state(&mut ScheduleStates::new(), definition.id)?,
            )])
        })
    }

    /// Go `ShowExec.fetchShowMaskingPolicies`: the table's policies by
    /// column, then by name, to a user with any of INSERT, SELECT, UPDATE
    /// or REFERENCES on it.
    fn fetch_show_masking_policies(&mut self, database: &str, table_name: &str) -> Result<Vec<Vec<Datum>>, DriverError> {
        let (table_id, stored_name) = {
            let catalog = self.lock_catalog()?;
            let table = catalog.table_by_name(database, table_name)?;
            // A view or a sequence has no policies.
            let table_id = match table {
                crate::TableEntry::Kv(table) => Some(table.table_id()),
                _ => None,
            };
            (table_id, table.stored_name())
        };
        if let Some((_, user, host)) = self.privilege_context() {
            let privileges = tidb_mysql::InsertPriv.0
                | tidb_mysql::SelectPriv.0
                | tidb_mysql::UpdatePriv.0
                | tidb_mysql::ReferencesPriv.0;
            if !self.has_any_scoped_privilege(database, table_name, privileges) {
                return Err(DriverError::from(tidb_plannererrors::ERR_TABLEACCESS_DENIED.gen_with_stack_by_args(&[
                    "SELECT".into(),
                    user.to_owned().into(),
                    host.to_owned().into(),
                    stored_name.into(),
                ])));
            }
        }
        let mut policies = self
            .lock_catalog()?
            .all_masking_policies(&tidb_gocontext::Context::background())
            .map_err(DriverError::Mysql)?;
        policies.retain(|policy| Some(policy.table_id) == table_id);
        policies.sort_by(|a, b| {
            a.column_name
                .lowercase()
                .cmp(b.column_name.lowercase())
                .then_with(|| a.name.lowercase().cmp(b.name.lowercase()))
        });
        Ok(policies
            .into_iter()
            .map(|policy| {
                vec![
                    Datum::new_string_datum(policy.name.original()),
                    Datum::new_string_datum(policy.column_name.original()),
                    Datum::new_string_datum(policy.expression),
                    Datum::new_string_datum(policy.status.to_string()),
                    Datum::new_string_datum(policy.masking_type.as_str()),
                    Datum::new_string_datum(tidb_meta_masking::restrict_ops_to_string(policy.restrict_ops)),
                ]
            })
            .collect())
    }

    /// Go `fetchShowPlacement`: policies, then databases, then tables.
    fn fetch_show_placement(&mut self) -> Result<Vec<Vec<Datum>>, DriverError> {
        struct TableSet {
            database: String,
            name: String,
            rows: Vec<Vec<Datum>>,
        }
        let (mut rows, databases, tables) = self.with_catalog_mut(|catalog| {
            let mut policies: Vec<_> = catalog.policies().collect();
            policies.sort_by(|a, b| a.name.original().cmp(b.name.original()));
            let rows: Vec<Vec<Datum>> = policies
                .into_iter()
                .map(|policy| {
                    vec![
                        Datum::Bytes(format!("POLICY {}", policy.name.original()).into_bytes()),
                        Datum::Bytes(
                            policy
                                .placement_settings
                                .as_ref()
                                .map(|settings| settings.read().to_string())
                                .unwrap_or_default()
                                .into_bytes(),
                        ),
                        Datum::Bytes(b"NULL".to_vec()),
                    ]
                })
                .collect();
            let mut names = catalog.database_names();
            names.sort();
            let mut schedule_state = ScheduleStates::new();
            let mut databases = Vec::new();
            for name in &names {
                databases.push((name.clone(), database_rows(catalog, &mut schedule_state, name)?));
            }
            // The v2 infoschema walks its table btree downwards, so the
            // schemas come out by lower-cased name, last first.
            let mut by_lower = names.clone();
            by_lower.sort_by_key(|name| std::cmp::Reverse(name.go_to_lower()));
            let mut tables = Vec::new();
            for database in by_lower {
                let mut sets = Vec::new();
                for table_name in catalog.table_names(&database).unwrap_or_default() {
                    let Some(entry) = catalog.table_in(&database, &table_name) else {
                        continue;
                    };
                    let (own, partitions) = table_rows(catalog, &mut schedule_state, &database, entry, &table_name)?;
                    let rows: Vec<_> = own.into_iter().chain(partitions).collect();
                    if !rows.is_empty() {
                        sets.push(TableSet {
                            database: database.clone(),
                            name: table_name,
                            rows,
                        });
                    }
                }
                sets.sort_by(|a, b| a.name.cmp(&b.name));
                tables.extend(sets);
            }
            Ok((rows, databases, tables))
        })?;
        for (database, database_rows) in databases {
            if self.database_is_visible(&database) {
                rows.extend(database_rows);
            }
        }
        for set in tables {
            if self.has_any_scoped_privilege(
                &set.database,
                &set.name,
                tidb_privilege::all_priv_mask(),
            ) {
                rows.extend(set.rows);
            }
        }
        // Go `fetchRangesPlacementPlocy`: the `global`, then the `meta`
        // range, when a policy holds it.
        for range_bundle_id in [
            tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_GLOBAL,
            tidb_placement::TIDB_BUNDLE_RANGE_PREFIX_FOR_META,
        ] {
            let policy_name = tidb_ddl::cluster_ddl::placement_policy::get_range_placement_policy_name(range_bundle_id)
                .map_err(|error| DriverError::Mysql(crate::MysqlError::unknown(error)))?;
            if policy_name.is_empty() {
                continue;
            }
            let settings = self.with_catalog_mut(|catalog| {
                Ok(catalog.policy(&policy_name).map(|policy| {
                    policy
                        .placement_settings
                        .as_ref()
                        .map(|settings| settings.read().to_string())
                        .unwrap_or_default()
                }))
            })?;
            let Some(settings) = settings else {
                return Err(DriverError::Mysql(crate::MysqlError::unknown(format!(
                    "Policy with name '{policy_name}' not found"
                ))));
            };
            let (start_key, end_key) = tidb_placement::get_range_start_and_end_key_hex(range_bundle_id);
            let state = replication_state(
                &tidb_goruntime::go_hex::decode_string(&start_key).unwrap_or_default(),
                &tidb_goruntime::go_hex::decode_string(&end_key).unwrap_or_default(),
            )?;
            rows.push(vec![
                Datum::Bytes(format!("RANGE {range_bundle_id}").into_bytes()),
                Datum::Bytes(settings.into_bytes()),
                Datum::Bytes(state.to_string().into_bytes()),
            ]);
        }
        Ok(rows)
    }

    /// Go `ShowExec.fetchShowProcessList`: one row per connection the session
    /// may see (`FULL` keeps the statement text whole); without the `PROCESS`
    /// privilege that is its own user's. A session with no server lists itself
    /// alone.
    fn fetch_show_process_list(&self, full: bool) -> Vec<Vec<Datum>> {
        let rows = self.viewer_state().visible_process_rows(full);
        let nullable_text = |value: String| {
            if value.is_empty() {
                Datum::Null
            } else {
                Datum::Bytes(value.into_bytes())
            }
        };
        rows.into_iter()
            .map(|row| {
                vec![
                    Datum::UInt(row.id),
                    Datum::Bytes(row.user.into_bytes()),
                    Datum::Bytes(row.host.into_bytes()),
                    // Go reports an unselected schema as SQL NULL.
                    nullable_text(row.db),
                    Datum::Bytes(row.command.into_bytes()),
                    Datum::Int(i64::try_from(row.time).unwrap_or(i64::MAX)),
                    Datum::Bytes(row.state.into_bytes()),
                    // Go reports an idle connection's statement as NULL,
                    // and truncates a running one to 100 runes without
                    // FULL.
                    // The text carries a byte that is not UTF-8 as its
                    // `raw_bytes` escape; Go's string holds the byte.
                    match row.info {
                        Some(info) => Datum::Bytes(
                            tidb_hack::raw_bytes::str_to_bytes(
                                &tidb_sessmgr::truncate_process_info(&info, full),
                            )
                            .into_owned(),
                        ),
                        None => Datum::Null,
                    },
                ]
            })
            .collect()
    }

    /// Go `ShowExec.fetchShowBindingCacheStatus`: the cache count is the
    /// enabled/`using` bindings the handle holds, the table count is
    /// `count(*)` over the same statuses, and the usage is the sum of
    /// `Binding.size()` -- each string field's byte length plus two 16-byte
    /// `types.Time` stamps (the `ID` a fresh binding carries is empty).
    /// This tier's cache IS the table, so the two counts agree by
    /// construction; on real TiDB they differ only while the cache lags a
    /// peer's write. Captured: a fresh store answers
    /// `0|0|0 Bytes|64 MB`, one binding `1|1|156 Bytes|64 MB`.
    fn fetch_show_binding_cache_status(&mut self) -> Result<Vec<Vec<Datum>>, DriverError> {
        use tidb_bindinfo::binding::STATUS_USING;
        let loaded = self.load_global_bindings()?;
        let all = loaded.all_sorted();
        // A DISABLED row counts in NEITHER column but still holds cache
        // memory (captured: disabling flips `1|1|156 Bytes` to
        // `0|0|157 Bytes` -- one byte more, `disabled` over `enabled`).
        let live = all
            .iter()
            .filter(|binding| {
                binding.status == tidb_bindinfo::binding::STATUS_ENABLED
                    || binding.status == STATUS_USING
            })
            .count();
        let usage: i64 = all
            .iter()
            .map(|binding| tidb_bindinfo::binding_cache::binding_size(binding))
            .sum();
        let quota = self
            .session_vars()
            .system_value("tidb_mem_quota_binding_cache")
            .ok()
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(64 << 20);
        let count = i64::try_from(live).unwrap_or(i64::MAX);
        Ok(vec![vec![
            Datum::Int(count),
            Datum::Int(count),
            Datum::new_string_datum(tidb_memory::format_bytes(usage)),
            Datum::new_string_datum(tidb_memory::format_bytes(quota)),
        ]])
    }

    /// Go `ShowExec.fetchShowBind`: the GLOBAL or SESSION bindings, one row
    /// each, their times as the `TIMESTAMP(6)` values `mysql.bind_info` keeps.
    fn fetch_show_bind(&mut self, global_scope: bool) -> Result<Vec<Vec<Datum>>, DriverError> {
        // Each time keeps its own precision: `mysql.bind_info`'s
        // `TIMESTAMP(6)` for a global binding, Go `CreateSessionBinding`'s
        // fsp 3 for a session one.
        let time = |text: &str| {
            let fsp = text.split_once('.').map_or(0, |(_, fraction)| fraction.len().min(6) as i64);
            tidb_datatype::parse_time(
                text,
                tidb_datatype::TimeType::DateTime,
                fsp,
                false,
                true,
                false,
                tidb_datatype::SessionTimeZone::utc_ref(),
            )
            .map_or(Datum::Null, |parsed| Datum::Time(parsed.time))
        };
        let global;
        let listed = if global_scope {
            global = self.load_global_bindings()?;
            global.all_sorted()
        } else {
            self.session_bindings_mut().all_sorted()
        };
        let rows = listed
            .into_iter()
            .map(|binding| {
                vec![
                    Datum::Bytes(binding.original_sql.clone().into_bytes()),
                    Datum::Bytes(binding.bind_sql.clone().into_bytes()),
                    Datum::Bytes(binding.db.clone().into_bytes()),
                    Datum::Bytes(binding.status.as_bytes().to_vec()),
                    time(&binding.create_time),
                    time(&binding.update_time),
                    Datum::Bytes(binding.charset.clone().into_bytes()),
                    Datum::Bytes(binding.collation.clone().into_bytes()),
                    Datum::Bytes(binding.source.as_bytes().to_vec()),
                    Datum::Bytes(binding.sql_digest.clone().into_bytes()),
                    // Go leaves `Plan_digest` empty for a manually created
                    // binding; only `FROM HISTORY` fills it.
                    Datum::Bytes(binding.plan_digest.clone().into_bytes()),
                ]
            })
            .collect();
        Ok(rows)
    }
}

fn create_view_row(view: &tidb_model::TableInfo, sql_mode: tidb_mysql::SqlMode) -> Vec<Datum> {
    let text = crate::show::create::construct_result_of_show_create_view(view, sql_mode.has_ansi_quotes_mode());
    vec![
        Datum::new_string_datum(view.name.original()),
        Datum::new_string_datum(text),
        Datum::new_string_datum(view.charset.as_str()),
        Datum::new_string_datum(view.collate.as_str()),
    ]
}

fn create_sequence_row(sequence: &tidb_table::sequence::SequenceDef, sql_mode: tidb_mysql::SqlMode) -> Vec<Datum> {
    vec![
        Datum::new_string_datum(sequence.name.as_str()),
        Datum::new_string_datum(crate::show_create_sequence(sequence, sql_mode)),
    ]
}

/// The error for an object that is not of the kind asked for.
pub(crate) fn wrong_object(schema: &str, name: &str, wanted: &str) -> DriverError {
    DriverError::from(
        tidb_exeerrors::ERR_WRONG_OBJECT.gen_with_stack_by_args(&[schema.into(), name.into(), wanted.into()]),
    )
}

/// The `ShowBaseExtractor` `buildShow` installed on a planned SHOW.
fn base_extractor(
    leaf: &tidb_planner_core_operator_physicalop::PhysicalShow,
) -> Option<&tidb_planner::show_predicate_extractor::ShowBaseExtractor> {
    leaf.extractor
        .as_deref()?
        .as_any()
        .downcast_ref::<tidb_planner::show_predicate_extractor::ShowBaseExtractor>()
}
