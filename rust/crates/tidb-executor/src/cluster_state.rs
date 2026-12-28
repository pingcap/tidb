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

//! The diagnostic and cluster `information_schema` tables, read through the
//! executor-owned retrievers: the transaction, deadlock and lock-wait tables,
//! the `CLUSTER_*` tables and their peer fan-out, and the tables that ask the
//! cluster's servers (`CLUSTER_INFO`, `CLUSTER_CONFIG`, `CLUSTER_LOG`, the
//! server-info tables, `TIDB_SERVERS_INFO`, `TIDB_HOT_REGIONS_HISTORY`).
//!
//! What they read of the viewing session is the [`ViewerState`] snapshot; the
//! warnings a read raises go to the statement context, which the session
//! drains into its own warnings.

use tidb_datatype::{Datum, FieldType};
use tidb_txninfo::txn_info::{TxnRunningState, TXN_RUNNING_STATE_STRS};
use crate::SessionExtendedInfoSchema;
use crate::DriverError;

use crate::memtable_reader::ViewerState;
use std::sync::Arc;
use crate::infoschema_reader::unix_time_datum;
use crate::memtable_reader::go_uptime_string;


impl ViewerState {
    /// Go `SQLDigestTextRetriever` over this node and, with `global`, its
    /// peers.
    fn sql_digest_texts(
        &self,
        _ctx: &crate::StmtContext,
        digests: impl IntoIterator<Item = String>,
        global: bool,
    ) -> Result<std::collections::HashMap<String, String>, DriverError> {
        let mut retriever = tidb_expr::expr_util::SqlDigestTextRetriever::new();
        retriever
            .sql_digests_map
            .extend(digests.into_iter().map(|digest| (digest, String::new())));
        if retriever.sql_digests_map.is_empty() {
            return Ok(retriever.sql_digests_map);
        }
        let exec = self.restricted_sql.as_deref().ok_or_else(|| {
            DriverError::unsupported("restricted SQL runs on the session's node".to_owned())
        })?;
        let retrieved = if global {
            retriever.retrieve_global(exec)
        } else {
            retriever.retrieve_local(exec)
        };
        retrieved.map_err(tidb_driver_error::sql_exec_driver_error)?;
        Ok(retriever.sql_digests_map)
    }

    /// Go fetchClusterConfig checks CONFIG before discovery and reports per-node
    /// failures as warnings while retaining successful nodes.
    pub fn cluster_config_rows(
        &self,
        ctx: &crate::StmtContext,
        filters: &[tidb_planner::memtable_predicate_extractor::ClusterTableFilter],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        if filters.iter().all(|filter| filter.skip_request()) {
            return Ok(Vec::new());
        }
        if !self.config_scoped {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["CONFIG".into()]),
            ));
        }
        let client = self.cluster_config.clone().ok_or_else(|| {
            DriverError::unsupported("CLUSTER_CONFIG live retrieval is not installed")
        })?;
        let mut warnings: Vec<String> = Vec::new();
        let mut servers = match self.cluster_topology.clone() {
            Some(topology) => topology.servers(&mut warnings).map_err(DriverError::unsupported),
            None => Err(DriverError::unsupported("CLUSTER_CONFIG cluster discovery is not installed")),
        };
        for warning in warnings.drain(..) {
            ctx.append_warning_parts(1105, &warning);
        }
        if let Some(mocked) = tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockClusterConfigServerInfo")
            .map(|value| value.string())
            .filter(|mocked| !mocked.is_empty())
        {
            // erase the error
            servers = Ok(parse_failpoint_server_info(&mocked));
        }
        let servers: Vec<_> = servers?
            .into_iter()
            .filter(|server| {
                filters
                    .iter()
                    .any(|filter| filter.matches(&server.server_type, &server.address))
            })
            .collect();
        let rows = client.fetch(&servers, &mut warnings);
        for warning in warnings {
            ctx.append_warning_parts(1105, &warning);
        }
        Ok(rows)
    }


    /// Go `infoschema.GetClusterServerInfo` filtered by the scans'
    /// `FilterClusterServerInfo` needs, or None when this session has no
    /// cluster discovery or diagnostics client (an embedded session, which
    /// reads these tables as empty).
    #[allow(clippy::type_complexity)]
    fn cluster_diagnostics_servers(
        &self,
        ctx: &crate::StmtContext,
        matches: impl Fn(&str, &str) -> bool,
    ) -> Result<
        Option<(
            Arc<crate::cluster_diagnostics::ClusterDiagnosticsClient>,
            Vec<tidb_domain::cluster_topology::ClusterServer>,
        )>,
        DriverError,
    > {
        let (Some(client), Some(topology)) = (
            self.cluster_diagnostics.clone(),
            self.cluster_topology.clone(),
        ) else {
            return Ok(None);
        };
        let mut warnings: Vec<String> = Vec::new();
        let servers = topology.servers(&mut warnings);
        for warning in warnings {
            ctx.append_warning_parts(1105, &warning);
        }
        let servers = servers
            .map_err(DriverError::unsupported)?
            .into_iter()
            .filter(|server| matches(&server.server_type, &server.address))
            .collect();
        Ok(Some((client, servers)))
    }


    /// Go `clusterServerInfoRetriever.retrieve` after its privilege check:
    /// ask every matching server's diagnostics service; a server that fails
    /// is a warning.
    pub fn cluster_server_info_rows(
        &self,
        ctx: &crate::StmtContext,
        tp: tidb_proto::diagnosticspb::ServerInfoType,
        extractors: &[tidb_planner::memtable_predicate_extractor::ClusterTableExtractor],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        let extractors: Vec<_> = extractors
            .iter()
            .filter(|extractor| !extractor.skip_request)
            .collect();
        if extractors.is_empty() {
            return Ok(Vec::new());
        }
        let Some((client, servers)) = self.cluster_diagnostics_servers(ctx, |tp, addr| {
            extractors.iter().any(|extractor| {
                (extractor.node_types.is_empty() || extractor.node_types.contains(tp))
                    && (extractor.instances.is_empty() || extractor.instances.contains(addr))
            })
        })?
        else {
            return Ok(Vec::new());
        };
        let mut warnings: Vec<String> = Vec::new();
        let rows = client.fetch_cluster_server_info_without_privilege_check(&servers, tp, &mut warnings);
        for warning in warnings {
            ctx.append_warning_parts(1105, &warning);
        }
        Ok(rows)
    }


    /// Go `clusterLogRetriever.retrieve` and `initialize`: a contradiction
    /// reads nothing; otherwise PROCESS is required, and the search needs a
    /// start time, an end time, and at least one pattern, level, instance or
    /// node type. Each matching server's diagnostics `SearchLog` stream is
    /// merged by time; a failing server is a warning.
    pub fn cluster_log_rows(
        &self,
        ctx: &crate::StmtContext,
        extractors: &[tidb_planner::memtable_predicate_extractor::ClusterLogTableExtractor],
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        let Some(extractor) = extractors.iter().find(|extractor| !extractor.skip_request) else {
            return Ok(Vec::new());
        };
        let tenant = self.keyspace.as_deref().map(crate::cluster_log_keyspace::TenantRecords::of);
        if !self.process_scoped {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["PROCESS".into()]),
            ));
        }
        let refusal = if extractor.start_time == 0 {
            Some("denied to scan logs, please specified the start time, such as `time > '2020-01-01 00:00:00'`")
        } else if extractor.end_time == 0 {
            Some("denied to scan logs, please specified the end time, such as `time < '2020-01-01 00:00:00'`")
        } else if extractor.patterns.is_empty()
            && extractor.log_levels.is_empty()
            && extractor.instances.is_empty()
            && extractor.node_types.is_empty()
        {
            Some("denied to scan full logs (use `SELECT * FROM cluster_log WHERE message LIKE '%'` explicitly if intentionally)")
        } else {
            None
        };
        if let Some(refusal) = refusal {
            return Err(DriverError::Exec(crate::ExecError::Eval(
                crate::EvalError::Unsupported(refusal),
            )));
        }
        let extractor = extractor.clone();
        let matches = |tp: &str, addr: &str| {
            (extractor.node_types.is_empty() || extractor.node_types.contains(tp))
                && (extractor.instances.is_empty() || extractor.instances.contains(addr))
        };
        let Some((client, servers)) = self.cluster_diagnostics_servers(ctx, &matches)? else {
            return Ok(Vec::new());
        };
        // Go `mockClusterLogServerInfo`: `type,address,statusAddr` triples
        // (`parseFailpointServerInfo`) in place of the cluster's servers.
        let servers = match tidb_failpoint::eval("github.com/pingcap/tidb/pkg/executor/mockClusterLogServerInfo")
            .map(|value| value.string())
            .filter(|servers| !servers.is_empty())
        {
            Some(mocked) => parse_failpoint_server_info(&mocked)
                .into_iter()
                .filter(|server| matches(&server.server_type, &server.address))
                .collect(),
            None => servers,
        };
        let mut servers = servers;
        let mut patterns = extractor.patterns.clone();
        if let Some(tenant) = &tenant {
            servers.retain(|server| crate::cluster_log_keyspace::TenantRecords::on_server(&server.server_type));
            patterns.push(tenant.pattern());
        }
        let request = tidb_proto::diagnosticspb::SearchLogRequest {
            start_time: extractor.start_time,
            end_time: extractor.end_time,
            levels: extractor
                .log_levels
                .iter()
                .map(|level| tidb_sysutil::parse_log_level(level) as i32)
                .collect(),
            patterns,
            target: 0,
        };
        let mut warnings: Vec<String> = Vec::new();
        let mut rows = client.search_log(&servers, &request, &mut warnings);
        if let Some(tenant) = &tenant {
            tenant.keep(&mut rows);
        }
        for warning in warnings {
            ctx.append_warning_parts(1105, &warning);
        }
        Ok(rows)
    }


    /// Go's seven-source GetClusterServerInfo in dataForTiDBClusterInfo column order.
    pub fn cluster_info_rows(
        &self,
        ctx: &crate::StmtContext,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        use tidb_datatype::Datum;
        let Some(topology) = self.cluster_topology.as_ref() else {
            return Ok(Vec::new());
        };
        let mut warnings: Vec<String> = Vec::new();
        let servers = topology.servers(&mut warnings);
        for warning in warnings {
            ctx.append_warning_parts(1105, &warning);
        }
        let servers = servers.map_err(DriverError::unsupported)?;
        let now = tidb_goruntime::time::unix_now();
        let redact = self.hides_cluster_metadata;
        Ok(servers
            .into_iter()
            .map(|info| {
                let text = |value: &str| Datum::Bytes(value.as_bytes().to_vec());
                let (start, uptime) = if info.start_timestamp > 0 {
                    (
                        info.start_timestamp,
                        go_uptime_string(now - info.start_timestamp),
                    )
                } else {
                    (now, String::new())
                };
                vec![
                    text(if info.server_type == "tiflash" && info.engine_role == "write" {
                        "tiflash_write"
                    } else {
                        &info.server_type
                    }),
                    if redact {
                        text(&info.server_id.to_string())
                    } else {
                        text(&info.address)
                    },
                    if redact {
                        Datum::Null
                    } else {
                        text(&info.status_address)
                    },
                    text(&info.version),
                    text(&info.git_hash),
                    if redact {
                        Datum::Null
                    } else {
                        unix_time_datum(start)
                    },
                    if redact { Datum::Null } else { text(&uptime) },
                    Datum::UInt(info.server_id),
                ]
            })
            .collect())
    }


    /// Go infoschema.GetInstanceAddr uses local status identity. This does not
    /// discover peers: loss of etcd cannot relabel or hide local process rows.
    pub fn cluster_instance_address(&self) -> String {
        let Some(syncer) = self.server_info_syncer.as_ref() else {
            return String::new();
        };
        let info = syncer.get_local_server_info();
        if self.hides_cluster_metadata {
            info.static_info.id.clone()
        } else {
            tidb_domain_serverinfo::serverinfo_syncer::join_host_port(
                &info.static_info.ip,
                info.static_info.status_port,
            )
        }
    }


    /// Go `setDataForServersInfo` (`infoschema_reader.go:2730`): one row per
    /// server `GetAllServerInfo` reports, in Go's column order.
    ///
    /// Without a syncer the table is EMPTY rather than invented: a tier with
    /// no node identity has no server to report. With one and no etcd
    /// client, the syncer answers this node alone -- Go's `etcdCli == nil`
    /// path -- and the same call picks up peers once a client is present.
    ///
    /// The rows are ordered by id so the table reads deterministically;
    /// Go's map iteration leaves the order unspecified.
    pub fn set_data_for_servers_info(
        &self,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        use tidb_datatype::Datum;
        let Some(syncer) = self.server_info_syncer.as_ref() else {
            return Ok(Vec::new());
        };
        let all = syncer.get_all_server_info().map_err(DriverError::unsupported)?;
        let mut ids: Vec<&String> = all.keys().collect();
        ids.sort();
        let redact = self.hides_cluster_metadata;
        Ok(ids
            .into_iter()
            .map(|id| {
                let info = &all[id];
                let text = |value: &str| Datum::Bytes(value.as_bytes().to_vec());
                vec![
                    text(&info.static_info.id),
                    if redact {
                        Datum::Null
                    } else {
                        text(&info.static_info.ip)
                    },
                    Datum::Int(info.static_info.port as i64),
                    Datum::Int(info.static_info.status_port as i64),
                    text(&info.static_info.lease),
                    text(&info.static_info.version_info.version),
                    text(&info.static_info.version_info.git_hash),
                    text(&tidb_domain_serverinfo::serverinfo_syncer::build_string_from_labels(
                        &info.dynamic_info.labels,
                    )),
                ]
            })
            .collect())
    }


    /// Go `MemTableReaderExec` on the node a cluster table's coprocessor
    /// request reaches: this node's rows of the table, with its instance
    /// address first. Receiving scan requirements use original column names,
    /// including predicates; None retains full-row callers, a present empty
    /// set needs no expensive fields. `extractor` is the one Go's
    /// `PBPlanBuilder.pbToTableScan` gives the table.
    #[allow(clippy::too_many_arguments)]
    pub fn local_cluster_table_rows_for(
        &self,
        ctx: &crate::StmtContext,
        catalog: &SessionExtendedInfoSchema,
        table_name: &str,
        registry: Option<&tidb_sessmgr::ProcessRegistry>,
        zone: &tidb_datatype::SessionTimeZone,
        required: Option<&std::collections::HashSet<String>>,
        extractor: Option<&tidb_planner::memtable_predicate_extractor::MemTableExtractor>,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        use tidb_planner::memtable_predicate_extractor::MemTableExtractor;
        // Go's DDL owner reads `TIFLASH_REPLICA` with its memtable retriever
        // (`dataForTableTiFlashReplica`); it has no INSTANCE column.
        if table_name.eq_ignore_ascii_case("TIFLASH_REPLICA") {
            return crate::infoschema_reader::data_for_table_tiflash_replica(catalog, &self.visibility);
        }
        let source = tidb_infoschema::infoschema_meta::cluster_table_source(table_name)
            .ok_or_else(|| DriverError::unsupported("unsupported TiDB cluster table"))?;
        let mut rows = match source {
            "PROCESSLIST" => {
                if let Some(registry) = registry {
                    crate::memtable_reader::format_process_rows(
                        self.set_data_for_process_list(registry.snapshot()),
                        zone,
                    )
                } else {
                    crate::memtable_reader::format_process_rows(self.visible_process_rows(true), zone)
                }
            }
            "TRX_SUMMARY" => self.set_data_for_trx_summary(registry),
            // Go `stmtSummaryRetriever` over its extractor: a skipped request
            // reads nothing, and an empty digest set is no filter.
            "STATEMENTS_SUMMARY"
            | "STATEMENTS_SUMMARY_HISTORY"
            | "STATEMENTS_SUMMARY_EVICTED"
            | "TIDB_STATEMENTS_STATS"
                if matches!(
                    extractor,
                    Some(MemTableExtractor::StatementsSummary(summary)) if summary.skip_request
                ) =>
            {
                Vec::new()
            }
            "STATEMENTS_SUMMARY"
            | "STATEMENTS_SUMMARY_HISTORY"
            | "STATEMENTS_SUMMARY_EVICTED"
            | "TIDB_STATEMENTS_STATS" => {
                let digests: Option<std::collections::HashSet<String>> = match extractor {
                    Some(MemTableExtractor::StatementsSummary(summary)) => summary
                        .digests
                        .as_ref()
                        .filter(|digests| !digests.is_empty())
                        .map(|digests| digests.iter().cloned().collect()),
                    _ => None,
                };
                let digests = digests.as_ref();
                let columns = tidb_infoschema::infoschema_meta::table_schema(source).expect("registered summary source");
                let offsets: Vec<_> = columns
                    .iter()
                    .enumerate()
                    .filter(|(_, (name, _))| required.is_none_or(|set| set.contains(name)))
                    .map(|(index, _)| index)
                    .collect();
                let selected: Vec<_> = offsets
                    .iter()
                    .map(|index| columns[*index].clone())
                    .collect();
                // Go `buildTimeRanges(extractor.CoarseTimeRange)`, which the
                // persistent (v2) retriever reads.
                let time_ranges = match extractor {
                    Some(MemTableExtractor::StatementsSummary(summary)) => {
                        build_time_ranges(summary.coarse_time_range.as_ref())
                    }
                    _ => Vec::new(),
                };
                self.statement_summary_rows(source, &selected, zone, false, digests, time_ranges)?
                    .into_iter()
                    .map(|row| {
                        let mut full = vec![tidb_datatype::Datum::Null; columns.len()];
                        for (index, value) in offsets.iter().zip(row) {
                            full[*index] = value;
                        }
                        full
                    })
                    .collect()
            }
            // Go `slowQueryRetriever` with `PBPlanBuilder`'s extractor (its
            // time ranges, `Desc` and row-limit hint) and the reader's own
            // memory tracker under the statement's.
            "SLOW_QUERY" => {
                let extractors: Vec<_> = match extractor {
                    Some(MemTableExtractor::SlowQuery(extractor)) => vec![extractor],
                    _ => Vec::new(),
                };
                let mem_tracker = ctx.statement_memory().persistent_operator_tracker(0);
                let (rows, warnings, _) = self.slow_query_rows(
                    &extractors,
                    zone,
                    Some(&mem_tracker),
                    usize::try_from(ctx.dist_sql_scan_concurrency()).unwrap_or(usize::MAX),
                )?;
                for warning in warnings {
                    ctx.append_warning_parts(1105, &warning);
                }
                rows
            }
            _ => self.diagnostic_rows(ctx, catalog, source, registry, required, extractor)?,
        };
        let instance = self.cluster_instance_address();
        for row in &mut rows {
            row.insert(0, tidb_datatype::Datum::new_string_datum(instance.as_str()));
        }
        Ok(rows)
    }


    /// Local and received diagnostics borrow the same data and admission owners.
    fn diagnostic_rows(
        &self,
        ctx: &crate::StmtContext,
        catalog: &SessionExtendedInfoSchema,
        source: &str,
        registry: Option<&tidb_sessmgr::ProcessRegistry>,
        required: Option<&std::collections::HashSet<String>>,
        extractor: Option<&tidb_planner::memtable_predicate_extractor::MemTableExtractor>,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        let needs = |name: &str| required.is_none_or(|set| set.contains(name));
        Ok(match source {
            "TIDB_TRX" => self.tidb_trx_rows(ctx, registry, needs("CURRENT_SQL_DIGEST_TEXT"))?,
            "DEADLOCKS" => {
                if !self.has_process {
                    return Err(DriverError::from(
                        tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                            .gen_with_stack_by_args(&["PROCESS".into()]),
                    ));
                }
                self.deadlock_history_rows(ctx, catalog, 
                    needs("CURRENT_SQL_DIGEST_TEXT"),
                    needs("KEY_INFO"),
                )?
            }
            "MEMORY_USAGE" => crate::memtable_reader::memory_usage_table_rows(ctx),
            "MEMORY_USAGE_OPS_HISTORY" => {
                crate::memtable_reader::memory_ops_history_rows(self.keyspace.as_deref())
            }
            "TIDB_INDEX_USAGE" => crate::infoschema_reader::set_data_from_index_usage(
                catalog,
                &self.visibility,
                &*crate::infoschema_reader::info_schema_extractor(extractor, source)?,
                self.index_usage.as_ref(),
            )?,
            // Go `setDataFromPlanCache` lists the instance plan cache, which
            // is off by default (`tidb_enable_instance_plan_cache`) and not
            // modelled here.
            "TIDB_PLAN_CACHE" => Vec::new(),
            _ => {
                return Err(DriverError::unsupported(
                    "unsupported local diagnostic table",
                ))
            }
        })
    }


    /// Pinned Go `tidbTrxTableRetriever.retrieve` for this node.
    fn tidb_trx_rows(
        &self,
        ctx: &crate::StmtContext,
        registry: Option<&tidb_sessmgr::ProcessRegistry>,
        needs_text: bool,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        use chrono::{DateTime, Local};
        use tidb_datatype::{from_go_time, Datum, MysqlEnum, Time, TimeType};
use tidb_charset::Collation;

        // Go (bf712cf67f6): an internal reader, which has no session manager
        // of its own, reads the domain's (`InfoSyncer().GetSessionManager()`;
        // `CLUSTER_TIDB_TRX` the server's): the database read-only drain
        // scans it.
        let Some(registry) = registry
            .or(self.domain_registry.as_ref())
            .or_else(|| self.registry.as_ref())
        else {
            return Ok(Vec::new());
        };
        let login_username = self.user.as_deref().map(|user| user.username.as_str());
        let has_process = self.has_process;
        let own_connection = self.own_process_id;
        let mut transactions = registry.transaction_snapshot();
        // Go: "Internal SQL requests have no authenticated user, including on
        // remote TiDB coprocessors. Only these requests need internal write
        // transactions for database read-only draining; preserve
        // client-visible TIDB_TRX rows."
        if login_username.is_none() {
            transactions.extend(registry.internal_transaction_snapshot());
        }
        let transactions: Vec<_> = transactions
            .into_iter()
            .map(|mut transaction| {
                // Go `ExecuteStmt` returns the record set before any row is
                // fetched, and its deferred `LazyTxn.onStmtEnd` has by then
                // made the transaction Idle with no current statement: the
                // statement reading `TIDB_TRX` sees its own row that way.
                // The rows here are built while the statement still runs.
                if Some(transaction.session_id) == own_connection
                    && transaction.state == TxnRunningState::Running
                {
                    transaction.state = TxnRunningState::Idle;
                    transaction.current_sql_digest = None;
                }
                transaction
            })
            .filter(|transaction| {
                has_process
                    || login_username.is_none_or(|username| username == transaction.user.as_str())
            })
            .collect();
        let texts = if needs_text {
            self.sql_digest_texts(ctx, 
                transactions
                    .iter()
                    .filter_map(|transaction| transaction.current_sql_digest.clone()),
                false,
            )?
        } else {
            Default::default()
        };
        Ok(transactions
            .into_iter()
            .map(|transaction| {
                let current_sql_digest_text = transaction
                    .current_sql_digest
                    .as_ref()
                    .and_then(|digest| texts.get(digest))
                    .filter(|text| !text.is_empty())
                    .cloned();
                let start = DateTime::from_timestamp_millis(tikv_client::oracle::extract_physical(transaction.start_ts))
                    .map(DateTime::<Local>::from)
                    .map(|value| {
                        Datum::new_time(
                            Time::new(from_go_time(value), TimeType::Timestamp, 6)
                                .expect("fsp 6 is valid"),
                        )
                    })
                    .unwrap_or(Datum::Null);
                let waiting_start = transaction
                    .waiting_start
                    .map(DateTime::<Local>::from)
                    .map(|value| {
                        Datum::new_time(
                            Time::new(from_go_time(value), TimeType::Timestamp, 6)
                                .expect("fsp 6 is valid"),
                        )
                    })
                    .unwrap_or(Datum::Null);
                let waiting_time = transaction
                    .waiting_start
                    .map(|started| {
                        Datum::Real(
                            chrono::Utc::now()
                                .signed_duration_since(started)
                                .num_microseconds()
                                .unwrap_or(0) as f64
                                / 1_000_000.0,
                        )
                    })
                    .unwrap_or(Datum::Null);
                // Go `types.NewMysqlEnum(int(info.State + 1))`.
                let state_index = transaction.state as u64 + 1;
                vec![
                    Datum::UInt(transaction.start_ts),
                    start,
                    transaction
                        .current_sql_digest
                        .clone()
                        .map(Datum::new_string_datum)
                        .unwrap_or(Datum::Null),
                    current_sql_digest_text
                        .map(Datum::new_string_datum)
                        .unwrap_or(Datum::Null),
                    Datum::new_enum(
                        MysqlEnum::new(TXN_RUNNING_STATE_STRS[transaction.state as usize], state_index),
                        Collation::Utf8Mb4Bin,
                    ),
                    waiting_start,
                    Datum::UInt(transaction.mem_buffer_keys),
                    Datum::Int(transaction.mem_buffer_bytes),
                    Datum::UInt(transaction.session_id),
                    Datum::new_string_datum(transaction.user),
                    Datum::new_string_datum(transaction.db),
                    Datum::new_string_datum(
                        serde_json::to_string(&transaction.all_sql_digests)
                            .expect("SQL digest strings serialize"),
                    ),
                    Datum::new_string_datum(
                        transaction
                            .related_table_ids
                            .iter()
                            .map(i64::to_string)
                            .collect::<Vec<_>>()
                            .join(","),
                    ),
                    waiting_time,
                ]
            })
            .collect())
    }


    /// Pinned Go `dataLockWaitsTableRetriever.retrieve` for pessimistic waits.
    fn data_lock_waits_rows(
        &self,
        ctx: &crate::StmtContext,
        catalog: &SessionExtendedInfoSchema,
        required: Option<&std::collections::HashSet<String>>,
    ) -> Result<Vec<Vec<tidb_datatype::Datum>>, DriverError> {
        use tidb_datatype::Datum;

        if !self.has_process {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["PROCESS".into()]),
            ));
        }
        let Some(provider) = self.data_lock_waits.as_ref().map(std::sync::Arc::clone) else {
            return Ok(Vec::new());
        };
        let waits = provider.lock_waits().map_err(DriverError::unsupported)?;
        let logger = ctx.logger();
        let digests: Vec<_> = waits
            .iter()
            .map(|wait| {
                tidb_resourcegrouptag::decode_resource_group_tag(&wait.resource_group_tag)
                    .inspect_err(|error| {
                        logger.warn("failed to decode resource group tag", &[tidb_logutil::zap_error(error.to_string())]);
                    })
                    .ok()
                    .flatten()
                    .map(|bytes| tidb_goruntime::go_hex::encode_to_string(&bytes))
            })
            .collect();
        let texts = if required.is_none_or(|set| set.contains("SQL_DIGEST_TEXT")) {
            self.sql_digest_texts(ctx, digests.iter().flatten().cloned(), true)?
        } else {
            Default::default()
        };
        let key_info = if required.is_none_or(|set| set.contains("KEY_INFO")) {
            waits
                .iter()
                .map(|wait| {
                    tidb_keydecoder::decode_key(&wait.key, catalog)
                        .inspect_err(|error| {
                            ctx.logger().warn("decode key failed", &[tidb_logutil::zap_error(error.to_string())]);
                        })
                        .ok()
                        .and_then(|decoded| serde_json::to_vec(&decoded).ok())
                        .map(Datum::Bytes)
                        .unwrap_or(Datum::Null)
                })
                .collect::<Vec<_>>()
        } else {
            vec![Datum::Null; waits.len()]
        };

        Ok(waits
            .into_iter()
            .zip(key_info)
            .zip(digests)
            .map(|((wait, key_info), digest)| {
                let key_hex = tidb_goruntime::go_hex::encode_uppercase_to_string(&wait.key);
                let digest_text = digest
                    .as_ref()
                    .and_then(|digest| texts.get(digest))
                    .filter(|text| !text.is_empty())
                    .cloned()
                    .map(Datum::new_string_datum)
                    .unwrap_or(Datum::Null);
                vec![
                    Datum::new_string_datum(key_hex),
                    key_info,
                    Datum::UInt(wait.txn),
                    Datum::UInt(wait.wait_for_txn),
                    digest.map(Datum::new_string_datum).unwrap_or(Datum::Null),
                    digest_text,
                ]
            })
            .collect())
    }


    /// Go `dctx.Client` for a reader on the `kv.TiDB` store: copr's TiDB
    /// tasks over every TiDB the server-info syncer lists (Go
    /// `infosync.GetAllServerInfo`), each answered at its status port, and
    /// the login user `buildTableReader` puts on the DAG. A session with no
    /// syncer or no peer client is the only TiDB and answers with its own
    /// coprocessor handler.
    pub fn tidb_store_reader(
        &self,
        catalog: &SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
    ) -> crate::table_reader::TiDbStoreReader {
        // Go carries Username/Hostname (the presented login), not AuthHostname.
        let user = self
            .user
            .as_deref()
            .map(|user| tidb_proto::tipb::UserIdentity {
                user_name: Some(user.username.clone()),
                user_host: Some(user.hostname.clone()),
            });
        // A node serving several keyspaces reads its `CLUSTER_*` tables
        // here only (design §6.8): every keyspace's server info names this
        // node's one status port, whose peer service cannot tell which
        // keyspace asks, and a peer may be such a node too.
        let peers = if self.keyspace.is_some() {
            (None, None)
        } else {
            (self.server_info_syncer.as_ref(), self.cluster_peer.as_ref())
        };
        let client: Arc<dyn tidb_kv::Client> = match peers {
            (Some(syncer), Some(peer)) => {
                let syncer = Arc::clone(syncer);
                Arc::new(crate::cluster_peer::TiDbMemCopClient::new(
                    Arc::clone(peer),
                    Arc::new(move || {
                        // Go ranges over the map; its order is unspecified.
                        let mut servers: Vec<_> =
                            syncer.get_all_server_info()?.into_values().collect();
                        servers.sort_by(|a, b| a.static_info.id.cmp(&b.static_info.id));
                        Ok(servers)
                    }),
                ))
            }
            _ => Arc::new(LocalTiDbCopClient {
                viewer: self.clone(),
                catalog: catalog.clone(),
                zone: ctx.session_zone(),
            }),
        };
        crate::table_reader::TiDbStoreReader {
            client,
            user,
            ddl_owner_server_id: self.ddl_owner_server_id.clone(),
        }
    }

    /// Go `CoprocessorDAGHandler.HandleRequest` for a memory-table plan
    /// `PBPlanBuilder` built: run it over this node's tables and encode the
    /// unary response.
    ///
    /// # Errors
    /// The plan or its table reader fails.
    pub fn handle_cop_plan(
        &self,
        ctx: &crate::StmtContext,
        catalog: &SessionExtendedInfoSchema,
        registry: Option<&tidb_sessmgr::ProcessRegistry>,
        dag: &tidb_proto::tipb::DagRequest,
        plan: &crate::coprocessor::PbPlan,
    ) -> Result<tidb_proto::tipb::SelectResponse, String> {
        let source = ViewerMemTableSource {
            viewer: self,
            ctx,
            catalog,
            registry,
        };
        let tps = crate::coprocessor::pb_plan_tps(plan);
        crate::coprocessor::handle_pb_plan(dag, plan, &source, ctx, &tps)
    }

    /// Executor-owned rows of `INFORMATION_SCHEMA.DEADLOCKS`.
    fn deadlock_history_rows(
        &self,
        ctx: &crate::StmtContext,
        catalog: &SessionExtendedInfoSchema,
        needs_text: bool,
        needs_key_info: bool,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        use tidb_datatype::StringDatum;
use tidb_charset::Collation;
        use tidb_deadlockhistory::{
            COL_CURRENT_SQL_DIGEST, COL_DEADLOCK_ID, COL_KEY, COL_OCCUR_TIME, COL_RETRYABLE,
            COL_TRX_HOLDING_LOCK, COL_TRY_LOCK_TRX_ID, GLOBAL_DEADLOCK_HISTORY,
        };
        // On a node serving several keyspaces, the history keeps every
        // keyspace's records: the viewer reads its own (design §6.8).
        let records = GLOBAL_DEADLOCK_HISTORY.get_all_in_keyspace(self.keyspace.as_deref());
        let texts = if needs_text {
            self.sql_digest_texts(ctx, 
                records.iter().flat_map(|record| {
                    record.wait_chain.iter().map(|item| item.sql_digest.clone())
                }),
                true,
            )?
        } else {
            Default::default()
        };
        let render = |catalog: Option<&SessionExtendedInfoSchema>| {
            records
                .into_iter()
                .flat_map(|record| {
                    (0..record.wait_chain.len())
                        .map(|idx| {
                            let item = &record.wait_chain[idx];
                            let digest_text = texts
                                .get(&item.sql_digest)
                                .filter(|text| !text.is_empty())
                                .cloned()
                                .map(Datum::new_string_datum)
                                .unwrap_or(Datum::Null);
                            let key_info = if item.key.is_empty() || !needs_key_info {
                                Datum::Null
                            } else {
                                tidb_keydecoder::decode_key(
                                    &item.key,
                                    catalog.expect("requested key metadata"),
                                )
                                .inspect_err(|error| {
                                    ctx.logger().warn("decode key failed", &[tidb_logutil::zap_error(error.to_string())]);
                                })
                                .ok()
                                .and_then(|decoded| serde_json::to_vec(&decoded).ok())
                                .map(|json| {
                                    Datum::String(StringDatum::new(json, Collation::DEFAULT))
                                })
                                .unwrap_or(Datum::Null)
                            };
                            vec![
                                record.to_datum(idx, COL_DEADLOCK_ID),
                                record.to_datum(idx, COL_OCCUR_TIME),
                                record.to_datum(idx, COL_RETRYABLE),
                                record.to_datum(idx, COL_TRY_LOCK_TRX_ID),
                                record.to_datum(idx, COL_CURRENT_SQL_DIGEST),
                                digest_text,
                                record.to_datum(idx, COL_KEY),
                                key_info,
                                record.to_datum(idx, COL_TRX_HOLDING_LOCK),
                            ]
                        })
                        .collect::<Vec<_>>()
                })
                .collect()
        };
        if needs_key_info {
            Ok(render(Some(catalog)))
        } else {
            Ok(render(None))
        }
    }

    /// Go `hotRegionsHistoryRetriver.retrieve`: PD's hot-region history for
    /// the scan's extractor, after the PROCESS check.
    fn hot_regions_history_rows(
        &self,
        ctx: &crate::StmtContext,
        catalog: &SessionExtendedInfoSchema,
        extractor: Option<&tidb_planner::memtable_predicate_extractor::HotRegionsHistoryTableExtractor>,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        let Some(extractor) = extractor else {
            return Ok(Vec::new());
        };
        if extractor.skip_request {
            return Ok(Vec::new());
        }
        if !self.process_scoped {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["PROCESS".into()]),
            ));
        }
        // Go `infoschema.GetPDServerInfo`, whose per-member failures are
        // warnings.
        let mut warnings: Vec<String> = Vec::new();
        let pd_servers = match &self.cluster_topology {
            Some(topology) => topology.pd_servers(&mut warnings),
            None => Ok(Vec::new()),
        };
        for warning in &warnings {
            ctx.append_warning_parts(1105, warning);
        }
        let pd_servers = pd_servers
            .map_err(DriverError::unsupported)?
            .into_iter()
            .map(|server| server.status_address)
            .collect::<Vec<_>>();
        crate::memtable_retrievers::tidb_hot_regions_history_rows(
            extractor,
            &pd_servers,
            catalog,
            ctx.region_store().as_ref(),
            |warning| ctx.append_warning_parts(1105, warning),
        )
    }

    /// Go `clusterServerInfoRetriever.retrieve`: hardware needs CONFIG, load
    /// and system info PROCESS, checked before the extractor's SkipRequest.
    fn cluster_server_info_dispatch(
        &self,
        ctx: &crate::StmtContext,
        table_name: &str,
        extractor: Option<&tidb_planner::memtable_predicate_extractor::MemTableExtractor>,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        use tidb_hack::GoCaseCompare;
        use tidb_proto::diagnosticspb::ServerInfoType;
        let (allowed, name, tp) = if table_name.go_lower_eq("CLUSTER_HARDWARE") {
            (self.config_scoped, "CONFIG", ServerInfoType::HardwareInfo)
        } else if table_name.go_lower_eq("CLUSTER_LOAD") {
            (self.process_scoped, "PROCESS", ServerInfoType::LoadInfo)
        } else {
            (self.process_scoped, "PROCESS", ServerInfoType::SystemInfo)
        };
        if !allowed {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&[name.to_owned().into()]),
            ));
        }
        let extractors = [extractor
            .and_then(tidb_planner::memtable_predicate_extractor::MemTableExtractor::as_cluster_table)
            .cloned()
            .unwrap_or_default()];
        self.cluster_server_info_rows(ctx, tp, &extractors)
    }
}

/// The columns a scan reads, upper-cased, which retrievers use to skip
/// expensive fields; a cluster table's scan names them by id (`offset + 1`).
fn required_columns(
    read: &crate::mem_table_retrieval::MemTableRead,
    columns: &[(String, FieldType)],
) -> std::collections::HashSet<String> {
    let mut required: std::collections::HashSet<String> = read
        .columns
        .iter()
        .map(|name| name.to_ascii_uppercase())
        .collect();
    required.extend(read.column_ids.iter().filter_map(|id| {
        let offset = usize::try_from(id - 1).ok()?;
        columns
            .get(offset)
            .map(|(name, _)| name.to_ascii_uppercase())
    }));
    required
}

/// This node's memory tables as a coprocessor plan reads them.
struct ViewerMemTableSource<'a> {
    viewer: &'a ViewerState,
    ctx: &'a crate::StmtContext,
    catalog: &'a SessionExtendedInfoSchema,
    registry: Option<&'a tidb_sessmgr::ProcessRegistry>,
}

impl crate::coprocessor::PbMemTableSource for ViewerMemTableSource<'_> {
    fn mem_table_rows(
        &self,
        table: &crate::coprocessor::PbMemTable,
    ) -> Result<Vec<Vec<Datum>>, String> {
        let required = crate::coprocessor::required_columns(table);
        let rows = self
            .viewer
            .local_cluster_table_rows_for(
                self.ctx,
                self.catalog,
                table.table_name,
                self.registry,
                &self.ctx.session_zone(),
                Some(&required),
                table.extractor.as_ref(),
            )
            .map_err(|error| error.to_string())?;
        Ok(rows
            .into_iter()
            .map(|row| table.columns.iter().map(|offset| row[*offset].clone()).collect())
            .collect())
    }
}

/// The `kv.TiDB` store of a session that is the only TiDB: its own
/// coprocessor handler answers the one task.
struct LocalTiDbCopClient {
    viewer: ViewerState,
    catalog: SessionExtendedInfoSchema,
    /// The requesting statement's zone, the DAG's.
    zone: tidb_datatype::SessionTimeZone,
}

impl std::fmt::Debug for LocalTiDbCopClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("LocalTiDbCopClient").finish_non_exhaustive()
    }
}

impl tidb_kv::Client for LocalTiDbCopClient {
    fn send(&self, request: &tidb_kv::TransportRequest) -> Box<dyn tidb_kv::Response + Send> {
        // Go `Send` answers every failure as a response (`copErrorResponse`).
        (|| -> Result<Box<dyn tidb_kv::Response + Send>, String> {
        use prost::Message;
        let metadata = request.metadata();
        // A session that discovers TiDBs but cannot reach them. A
        // multi-keyspace node answers from itself alone (design §6.8).
        if let Some(syncer) = self.viewer.server_info_syncer.as_deref().filter(|_| self.viewer.keyspace.is_none()) {
            let local_id = syncer.get_local_server_info().static_info.id;
            if syncer
                .get_all_server_info()?
                .into_values()
                .any(|server| server.static_info.id != local_id && !server.static_info.is_disable_rpc())
            {
                return Err("TiDB peer RPC client is not installed".into());
            }
        }
        let dag = tidb_proto::tipb::DagRequest::decode(metadata.data.as_deref().unwrap_or_default())
            .map_err(|error| error.to_string())?;
        let ranges: Vec<_> = metadata
            .key_ranges
            .as_ref()
            .map(|ranges| {
                ranges
                    .first_partition_ranges()
                    .iter()
                    .map(|range| tidb_proto::coprocessor::KeyRange {
                        start: range.start_key.as_bytes().to_vec().into(),
                        end: range.end_key.as_bytes().to_vec().into(),
                    })
                    .collect()
            })
            .unwrap_or_default();
        let ctx = tidb_sessionctx::StmtContext::for_query().with_time_zone(self.zone.clone());
        let mut builder = crate::coprocessor::PBPlanBuilder::new(&ctx, &ranges);
        // Go `buildErrorResponse`'s `OtherError`, which copr reports as
        // `other error: ...` (`handleCopResponse`).
        let answer = builder
            .build(&dag.executors)
            .and_then(|plan| self.viewer.handle_cop_plan(&ctx, &self.catalog, None, &dag, &plan))
            .map(|response| tidb_kv::QueryResultSubset {
                data: response.encode_to_vec().into(),
                runtime: None,
            })
            .map_err(|error| tidb_kv::QueryResponseError::Sql {
                code: 1105,
                message: format!("other error: {error}"),
            });
        Ok(Box::new(LocalTiDbCopResponse(Some(answer))))
    })()
        .unwrap_or_else(|error| tidb_kv::CopErrorResponse::boxed(tidb_kv::QueryResponseError::Source(error)))
    }

    fn is_request_type_supported(&self, request_type: i64, sub_type: i64) -> bool {
        tidb_kv::RequestTypeSupportedChecker.is_request_type_supported(request_type, sub_type)
    }
}

/// The one answer of [`LocalTiDbCopClient`].
struct LocalTiDbCopResponse(
    Option<Result<tidb_kv::QueryResultSubset, tidb_kv::QueryResponseError>>,
);

impl tidb_kv::Response for LocalTiDbCopResponse {
    fn next(&mut self) -> Result<Option<tidb_kv::QueryResultSubset>, tidb_kv::QueryResponseError> {
        match self.0.take() {
            None => Ok(None),
            Some(Ok(subset)) => Ok(Some(subset)),
            Some(Err(error)) => Err(error),
        }
    }

    fn close(&mut self) -> Result<(), tidb_kv::QueryResponseError> {
        self.0 = None;
        Ok(())
    }
}

/// The retriever for the diagnostic and cluster tables.
pub struct ClusterTablesRetriever {
    viewer: ViewerState,
}

impl ClusterTablesRetriever {
    /// A retriever answering for the session `viewer` describes.
    pub fn new(viewer: ViewerState) -> Self {
        Self { viewer }
    }
}

impl crate::mem_table_retrieval::MemTableRetriever for ClusterTablesRetriever {
    fn tidb_store_reader(
        &self,
        read: &crate::mem_table_retrieval::MemTableRead,
        catalog: &SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
    ) -> Option<crate::table_reader::TiDbStoreReader> {
        read.cop_destination
            .is_some()
            .then(|| self.viewer.tidb_store_reader(catalog, ctx))
    }

    fn serves(&self, read: &crate::mem_table_retrieval::MemTableRead) -> bool {
        use tidb_hack::GoCaseCompare;
        if !read
            .db_name
            .go_lower_eq(tidb_infoschema::infoschema_meta::INFORMATION_SCHEMA)
        {
            return false;
        }
        tidb_infoschema::infoschema_meta::cluster_table_source(&read.table_name).is_some()
            // Go `TIFLASH_REPLICA`'s reader on the DDL owner.
            || (read.cop_destination.is_some() && read.table_name.go_lower_eq("TIFLASH_REPLICA"))
            || (!read.is_cluster_scan
                && [
                    "TIDB_TRX",
                    "DEADLOCKS",
                    "DATA_LOCK_WAITS",
                    "CLUSTER_LOG",
                    "TIDB_HOT_REGIONS_HISTORY",
                    "CLUSTER_HARDWARE",
                    "CLUSTER_LOAD",
                    "CLUSTER_SYSTEMINFO",
                    "CLUSTER_CONFIG",
                    "TIDB_SERVERS_INFO",
                    "CLUSTER_INFO",
                ]
                .iter()
                .any(|name| read.table_name.go_lower_eq(name)))
    }

    fn retrieve(
        &self,
        read: &crate::mem_table_retrieval::MemTableRead,
        catalog: &SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        self.viewer
            .inspection_table_cache
            .retrieve(&read.table_name, || self.retrieve_table(read, catalog, ctx))
    }
}

impl ClusterTablesRetriever {
    /// Go `e.retriever.retrieve(ctx, e.Ctx())` for the tables this serves.
    fn retrieve_table(
        &self,
        read: &crate::mem_table_retrieval::MemTableRead,
        catalog: &SessionExtendedInfoSchema,
        ctx: &crate::StmtContext,
    ) -> Result<Vec<Vec<Datum>>, DriverError> {
        use tidb_hack::GoCaseCompare;
        use tidb_planner::memtable_predicate_extractor::{
            ClusterTableFilter, MemTableExtractor as Extractor,
        };
        let table = read.table_name.as_str();
        let columns = tidb_infoschema::infoschema_meta::table_schema(table);
        let required = columns
            .as_deref()
            .map(|columns| required_columns(read, columns));
        // A CLUSTER_* table is read by its TiDB-store reader
        // (`tidb_store_reader`), never retrieved.
        if tidb_infoschema::infoschema_meta::cluster_table_source(table).is_some() {
            return Err(DriverError::unsupported(
                "a cluster table is read through its TiDB-store reader",
            ));
        }
        if table.go_lower_eq("TIDB_TRX") || table.go_lower_eq("DEADLOCKS") {
            return self.viewer.diagnostic_rows(
                ctx,
                catalog,
                &table.to_ascii_uppercase(),
                None,
                required.as_ref(),
                read.extractor.as_ref(),
            );
        }
        if table.go_lower_eq("DATA_LOCK_WAITS") {
            return self
                .viewer
                .data_lock_waits_rows(ctx, catalog, required.as_ref());
        }
        if table.go_lower_eq("CLUSTER_LOG") {
            let extractors = [read
                .extractor
                .as_ref()
                .and_then(Extractor::as_cluster_log_table)
                .cloned()
                .unwrap_or_default()];
            return self.viewer.cluster_log_rows(ctx, &extractors);
        }
        if table.go_lower_eq("TIDB_HOT_REGIONS_HISTORY") {
            let extractor = match &read.extractor {
                Some(Extractor::HotRegionsHistoryTable(extractor)) => Some(extractor),
                _ => None,
            };
            return self.viewer.hot_regions_history_rows(ctx, catalog, extractor);
        }
        if ["CLUSTER_HARDWARE", "CLUSTER_LOAD", "CLUSTER_SYSTEMINFO"]
            .iter()
            .any(|name| table.go_lower_eq(name))
        {
            return self
                .viewer
                .cluster_server_info_dispatch(ctx, table, read.extractor.as_ref());
        }
        if table.go_lower_eq("CLUSTER_CONFIG") {
            let filters = [ClusterTableFilter::of(read.extractor.as_ref())];
            return self.viewer.cluster_config_rows(ctx, &filters);
        }
        if table.go_lower_eq("TIDB_SERVERS_INFO") {
            return self.viewer.set_data_for_servers_info();
        }
        // CLUSTER_INFO: Go `memtableRetriever.retrieve` needs PROCESS.
        if !self.viewer.process_scoped {
            return Err(DriverError::from(
                tidb_plannererrors::ERR_SPECIFIC_ACCESS_DENIED
                    .gen_with_stack_by_args(&["PROCESS".into()]),
            ));
        }
        self.viewer.cluster_info_rows(ctx)
    }
}

/// Go `parseFailpointServerInfo`: `type,address,statusAddr` triples split by
/// `;`.
fn parse_failpoint_server_info(s: &str) -> Vec<tidb_domain::cluster_topology::ClusterServer> {
    s.split(';')
        .map(|server| {
            let parts: Vec<&str> = server.split(',').collect();
            tidb_domain::cluster_topology::ClusterServer {
                status_address: parts[2].to_owned(),
                address: parts[1].to_owned(),
                server_type: parts[0].to_owned(),
                ..Default::default()
            }
        })
        .collect()
}

/// Go `buildTimeRanges` (`pkg/executor/stmtsummary.go`). Records carry
/// whole-second begin/end, while the coarse range can carry a
/// fractional-second bound: the lower bound is floored and the upper one
/// ceiled, so the range only widens and every row the exact SQL predicates
/// keep survives the coarse clipping (63cd22c529a).
fn build_time_ranges(
    range: Option<&tidb_planner::memtable_predicate_extractor::TimeRange>,
) -> Vec<tidb_stmtsummary::v2::reader::StmtTimeRange> {
    let Some(range) = range else {
        return Vec::new();
    };
    let end = range.end_time.timestamp() + i64::from(range.end_time.timestamp_subsec_nanos() != 0);
    vec![tidb_stmtsummary::v2::reader::StmtTimeRange { begin: range.start_time.timestamp(), end }]
}

#[cfg(test)]
mod build_time_ranges_tests {
    /// Go `buildTimeRanges`: a fractional upper bound is ceiled, a
    /// fractional lower one floored.
    #[test]
    fn build_time_ranges_widens_fractional_bounds() {
        let at = |secs: i64, nanos: u32| chrono::DateTime::from_timestamp(secs, nanos).unwrap();
        let range = |start, end| tidb_planner::memtable_predicate_extractor::TimeRange { start_time: start, end_time: end };
        assert!(super::build_time_ranges(None).is_empty());
        let ranges = super::build_time_ranges(Some(&range(at(100, 500_000), at(200, 500_000))));
        assert_eq!((ranges[0].begin, ranges[0].end), (100, 201));
        let ranges = super::build_time_ranges(Some(&range(at(100, 0), at(200, 0))));
        assert_eq!((ranges[0].begin, ranges[0].end), (100, 200));
    }
}
