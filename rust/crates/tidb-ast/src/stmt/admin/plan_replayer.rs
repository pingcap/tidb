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

//! `PLAN REPLAYER`, mirroring Go's `PlanReplayerStmt` in
//! `pkg/parser/ast/misc.go`.

use crate::util::restore_list;
use super::*;

/// Complete parser-visible `PLAN REPLAYER` operation.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanReplayerStmt {
    /// `PLAN REPLAYER LOAD 'file'`.
    Load(String),
    /// `PLAN REPLAYER CAPTURE [REMOVE] 'sql-digest' 'plan-digest'`.
    Capture {
        /// Whether the capture is removed rather than added.
        remove: bool,
        /// SQL digest.
        sql_digest: String,
        /// Plan digest.
        plan_digest: String,
    },
    /// `PLAN REPLAYER [DUMP] [WITH STATS ...] EXPLAIN [ANALYZE] target`.
    Dump {
        /// Optional historical-statistics timestamp expression.
        historical_stats: Option<Box<Expr>>,
        /// Whether the target is executed while collecting the replay.
        analyze: bool,
        /// Dump target.
        target: Box<PlanReplayerTarget>,
    },
}

/// Target carried by a Plan Replayer dump.
#[derive(Debug, Clone, PartialEq)]
pub enum PlanReplayerTarget {
    /// An ordinary parsed statement.
    Statement(Box<Stmt>),
    /// A file containing SQL.
    File(String),
    /// One or more literal SQL statements.
    Statements(Vec<String>),
    /// The special slow-query selector.
    SlowQuery {
        /// Optional predicate.
        where_clause: Option<Box<Expr>>,
        /// Optional ordering.
        order_by: Vec<crate::OrderItem>,
        /// Optional row limit.
        limit: Option<Box<crate::Limit>>,
    },
}

impl PlanReplayerStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        match self {
            Self::Load(file) => {
                out.push_str("PLAN REPLAYER LOAD '");
                out.push_str(&double_quotes(file));
                out.push('\'');
            }
            Self::Capture {
                remove,
                sql_digest,
                plan_digest,
            } => {
                out.push_str("PLAN REPLAYER CAPTURE ");
                if *remove {
                    out.push_str("REMOVE ");
                }
                out.push('\'');
                out.push_str(&double_quotes(sql_digest));
                out.push_str("' '");
                out.push_str(&double_quotes(plan_digest));
                out.push('\'');
            }
            Self::Dump {
                historical_stats,
                analyze,
                target,
            } => {
                out.push_str("PLAN REPLAYER DUMP ");
                if let Some(timestamp) = historical_stats {
                    out.push_str("WITH STATS AS OF TIMESTAMP ");
                    timestamp.restore_into(out);
                    out.push(' ');
                }
                out.push_str(if *analyze {
                    "EXPLAIN ANALYZE "
                } else {
                    "EXPLAIN "
                });
                target.restore_into(out, context);
            }
        }
    }
}

impl PlanReplayerTarget {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        match self {
            Self::Statement(statement) => statement.restore_into_with_context(out, context),
            Self::File(file) => {
                out.push('\'');
                out.push_str(&double_quotes(file));
                out.push('\'');
            }
            Self::Statements(statements) => {
                out.push('(');
                restore_list(out, statements.iter(), ", ", |out, statement| {
                    out.push('\'');
                    out.push_str(&double_quotes(statement));
                    out.push('\'');
                });
                out.push(')');
            }
            Self::SlowQuery {
                where_clause,
                order_by,
                limit,
            } => {
                out.push_str("SLOW QUERY");
                if let Some(where_clause) = where_clause {
                    out.push_str(" WHERE ");
                    where_clause.restore_into(out);
                }
                if !order_by.is_empty() {
                    out.push_str(" ORDER BY ");
                    restore_list(out, order_by.iter(), ",", |out, item| item.restore_into_with_context(out, &crate::RestoreContext::default()));
                }
                if let Some(limit) = limit {
                    out.push_str(" LIMIT ");
                    if let Some(offset) = &limit.offset {
                        offset.restore_into(out);
                        out.push(',');
                    }
                    limit.count.restore_into(out);
                }
            }
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(enum PlanReplayerStmt {
    Load(_),
    Capture { remove: _, sql_digest: _, plan_digest: _ },
    Dump { historical_stats, analyze: _, target },
});

crate::visitable!(enum PlanReplayerTarget {
    Statement(child),
    File(_),
    Statements(_),
    SlowQuery { where_clause, order_by, limit },
});
// END GENERATED AST VISITOR IMPLEMENTATIONS
