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

//! Complete standalone `FLUSH` payload translated from `pkg/parser/ast/misc.go`.


use crate::util::restore_list;
use crate::StatsObject;

/// A standalone `FLUSH` statement.
#[derive(Debug, Clone, PartialEq)]
pub struct FlushStmt {
    /// `NO_WRITE_TO_BINLOG`; `LOCAL` parses to the same state.
    pub no_write_to_binlog: bool,
    /// Flush target and its target-specific payload.
    pub target: FlushStmtType,
}

/// Complete Go `FlushStmtType` target set.
#[derive(Debug, Clone, PartialEq)]
pub enum FlushStmtType {
    /// `STATUS`.
    Status,
    /// `PRIVILEGES`.
    Privileges,
    /// `TABLE[S] [table [, ...]] [WITH READ LOCK]`.
    Tables {
        /// Empty means every table.
        tables: Vec<crate::NamePath>,
        /// Whether `WITH READ LOCK` was present.
        read_lock: bool,
    },
    /// `TIDB PLUGINS plugin [, ...]`.
    TiDbPlugins(Vec<String>),
    /// `HOSTS`.
    Hosts,
    /// One of the log flush forms.
    Logs(FlushLogType),
    /// `CLIENT_ERRORS_SUMMARY`.
    ClientErrorsSummary,
    /// `STATS_DELTA object [, ...] [CLUSTER]`.
    StatsDelta {
        /// Table, database, or global statistics targets.
        objects: Vec<StatsObject>,
        /// Whether every TiDB node must flush its local deltas.
        cluster: bool,
    },
}

/// Go's complete `LogType` set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushLogType {
    /// `LOGS`.
    Default,
    /// `BINARY LOGS`.
    Binary,
    /// `ENGINE LOGS`.
    Engine,
    /// `ERROR LOGS`.
    Error,
    /// `GENERAL LOGS`.
    General,
    /// `SLOW LOGS`.
    Slow,
}

impl FlushStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("FLUSH ");
        if self.no_write_to_binlog {
            out.push_str("NO_WRITE_TO_BINLOG ");
        }
        match &self.target {
            FlushStmtType::Status => out.push_str("STATUS"),
            FlushStmtType::Privileges => out.push_str("PRIVILEGES"),
            FlushStmtType::Tables { tables, read_lock } => {
                out.push_str("TABLES");
                for (index, table) in tables.iter().enumerate() {
                    out.push_str(if index == 0 { " " } else { ", " });
                    crate::select::restore_table_name(table, out, context);
                }
                if *read_lock {
                    out.push_str(" WITH READ LOCK");
                }
            }
            FlushStmtType::TiDbPlugins(plugins) => {
                out.push_str("TIDB PLUGINS");
                for (index, plugin) in plugins.iter().enumerate() {
                    out.push_str(if index == 0 { " " } else { ", " });
                    out.push_str(plugin);
                }
            }
            FlushStmtType::Hosts => out.push_str("HOSTS"),
            FlushStmtType::Logs(log_type) => out.push_str(match log_type {
                FlushLogType::Default => "LOGS",
                FlushLogType::Binary => "BINARY LOGS",
                FlushLogType::Engine => "ENGINE LOGS",
                FlushLogType::Error => "ERROR LOGS",
                FlushLogType::General => "GENERAL LOGS",
                FlushLogType::Slow => "SLOW LOGS",
            }),
            FlushStmtType::ClientErrorsSummary => out.push_str("CLIENT_ERRORS_SUMMARY"),
            FlushStmtType::StatsDelta { objects, cluster } => {
                out.push_str("STATS_DELTA ");
                restore_list(out, objects.iter(), ", ", |out, object| object.restore_into(out));
                if *cluster {
                    out.push_str(" CLUSTER");
                }
            }
        }
    }

    /// Applies Go's `FlushStmt.DedupFlushObjects` shadowing rules.
    pub fn dedup_stats_objects(&mut self) {
        if let FlushStmtType::StatsDelta { objects, .. } = &mut self.target {
            crate::traffic::dedup_stats_objects(objects);
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(struct FlushStmt { no_write_to_binlog: _, target });

crate::visitable!(enum FlushStmtType {
    Status,
    Privileges,
    Tables { tables: _, read_lock: _ },
    TiDbPlugins(_),
    Hosts,
    Logs(child),
    ClientErrorsSummary,
    StatsDelta { objects, cluster: _ },
});

crate::visitable!(leaf FlushLogType);
// END GENERATED AST VISITOR IMPLEMENTATIONS
