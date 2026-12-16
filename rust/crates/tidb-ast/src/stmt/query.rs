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
// See the License for the specific language governing permissions and
// limitations under the License.

//! Query statements and their shared restore boundary.

use crate::{RestoreContext, SelectStmt, SetOprStmt};

/// A statement that produces a result set.
///
/// Keeping the two query shapes behind this envelope makes every query-only
/// position (`WITH`, derived tables, `IN` subqueries, and `INSERT ... SELECT`)
/// statically unable to contain DDL, DML, or session commands.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryStmt {
    /// A plain `SELECT` statement.
    Select(Box<SelectStmt>),
    /// A set operation (`UNION` / `EXCEPT` / `INTERSECT`).
    SetOpr(Box<SetOprStmt>),
}

impl QueryStmt {
    /// Restores this query to canonical SQL.
    ///
    /// Public mirror of [`Stmt::restore`](crate::Stmt::restore) for the query
    /// envelope a scalar subquery carries: a caller evaluating
    /// `SET @x = (SELECT ..)` needs the INNER query's SQL, which no
    /// `Stmt`-level restore exposes.
    pub fn restore(&self) -> String {
        let mut out = String::new();
        self.restore_into(&mut out);
        out
    }

    /// Restores this query using `flags` (Go `Restore` with a
    /// `format.RestoreCtx` of those flags).
    pub fn restore_with_flags(&self, flags: tidb_parser_format::RestoreFlags) -> String {
        let mut out = String::new();
        self.restore_into_with_context(&mut out, &RestoreContext::new(flags));
        out
    }

    /// Appends the query's canonical SQL to `out`.
    pub(crate) fn restore_into(&self, out: &mut String) {
        self.restore_into_with_context(out, &RestoreContext::default());
    }

    /// Appends the query using the caller's restore flags.
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        match self {
            Self::Select(select) => select.restore_into_with_context(out, context),
            Self::SetOpr(setopr) => setopr.restore_into_with_context(out, context),
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for QueryStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Select(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetOpr(field_0) => {
                if !crate::Visitable::accept(field_0.as_mut(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Select(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
            Self::SetOpr(field_0) => {
                if !crate::Visitable::accept_ref(field_0.as_ref(), visitor) {
                    return false;
                }
                let _ = field_0;
            }
        }
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
