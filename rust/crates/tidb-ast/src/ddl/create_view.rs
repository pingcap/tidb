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

//! The source-owned `CREATE VIEW` AST and canonical restore boundary.

use crate::util::back_quote;
use crate::{QueryStmt, ViewAlgorithm, ViewCheckOption, ViewSecurity};

/// A `CREATE [OR REPLACE] [ALGORITHM = ...] VIEW` definition.
///
/// The grammar carries Go's default `CURRENT_USER` definer and `DEFINER`
/// security mode, and retains explicit alternatives with the shared typed
/// user-identity representation. View execution is deliberately rejected by
/// `tidb-exec` before it changes catalog or transaction state.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateViewStmt {
    /// Whether the source wrote `OR REPLACE`.
    pub or_replace: bool,
    /// The view algorithm, including Go's always-restored default.
    pub algorithm: ViewAlgorithm,
    /// The view definer, including Go's always-restored `CURRENT_USER`
    /// default. This is syntactic metadata only until view execution has a
    /// privilege-aware catalog.
    pub definer: crate::UserSpec,
    /// The view security mode, including Go's always-restored `DEFINER`
    /// default. This is syntactic metadata only until view execution has a
    /// privilege-aware catalog.
    pub security: ViewSecurity,
    /// The view name path.
    pub name: crate::NamePath,
    /// Optional output column names, in written order.
    pub columns: Vec<String>,
    /// The view query. This uses the typed query envelope so a view cannot
    /// accidentally contain a DDL/DML/session statement.
    pub query: crate::NodeBox<QueryStmt>,
    /// The optional view check option.
    pub check_option: ViewCheckOption,
}

impl CreateViewStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("CREATE ");
        if self.or_replace {
            out.push_str("OR REPLACE ");
        }
        out.push_str("ALGORITHM = ");
        out.push_str(self.algorithm.sql());
        out.push_str(" DEFINER = ");
        // `CreateViewStmt.Restore` deliberately differs from
        // `auth.UserIdentity.Restore`: a view's explicitly empty hostname
        // (`DEFINER=``@```) is omitted, while ordinary user statements still
        // restore `@``. Keep that Go-specific behavior at this AST boundary.
        if self.definer.current_user {
            out.push_str("CURRENT_USER");
        } else {
            out.push_str(&back_quote(&self.definer.user));
            if !self.definer.host.is_empty() {
                out.push('@');
                out.push_str(&back_quote(&self.definer.host));
            }
        }
        out.push_str(" SQL SECURITY ");
        out.push_str(self.security.sql());
        out.push_str(" VIEW ");
        crate::select::restore_table_name(&self.name, out, context);
        if !self.columns.is_empty() {
            out.push_str(" (");
            for (index, column) in self.columns.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&back_quote(column));
            }
            out.push(')');
        }
        out.push_str(" AS ");
        self.query.restore_into_with_context(out, context);
        // Go restores the clause for anything that is not CASCADED, spelling
        // the scope with `ViewCheckOption.String()`, which answers "CASCADED"
        // for a value it has no constant for.
        if self.check_option != ViewCheckOption::CASCADED {
            out.push_str(" WITH ");
            out.push_str(self.check_option.sql());
            out.push_str(" CHECK OPTION");
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

/// `ALTER VIEW name [(cols)] AS query` — the view-definition modification.
///
/// go `ast.AlterViewStmt` carries the same shape minus the CREATE-time
/// algorithm/definer/security clauses, which `ALTER VIEW` does not take.
#[derive(Debug, Clone, PartialEq)]
pub struct AlterViewStmt {
    /// The view name path.
    pub name: crate::NamePath,
    /// Optional output column names, in written order.
    pub columns: Vec<String>,
    /// The replacement view query.
    pub query: crate::NodeBox<QueryStmt>,
}

impl AlterViewStmt {
    /// Restores `ALTER VIEW name [(cols)] AS query`, matching go's
    /// `AlterViewStmt.Restore`.
    pub fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("ALTER VIEW ");
        crate::select::restore_table_name(&self.name, out, context);
        if !self.columns.is_empty() {
            out.push_str(" (");
            for (index, column) in self.columns.iter().enumerate() {
                if index > 0 {
                    out.push(',');
                }
                out.push_str(&back_quote(column));
            }
            out.push(')');
        }
        out.push_str(" AS ");
        self.query.restore_into_with_context(out, context);
    }
}

impl crate::Visitable for AlterViewStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        self.query.accept(visitor)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        self.query.accept_ref(visitor)
    }
}

impl crate::Visitable for CreateViewStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            or_replace,
            algorithm,
            definer,
            security,
            name,
            columns,
            query,
            check_option,
        } = self;
        if !crate::Visitable::accept(algorithm, visitor) {
            return false;
        }
        if !crate::Visitable::accept(definer, visitor) {
            return false;
        }
        if !crate::Visitable::accept(security, visitor) {
            return false;
        }
        if !crate::Visitable::accept(query.as_mut(), visitor) {
            return false;
        }
        if !crate::Visitable::accept(check_option, visitor) {
            return false;
        }
        let _ = or_replace;
        let _ = algorithm;
        let _ = definer;
        let _ = security;
        let _ = name;
        let _ = columns;
        let _ = query;
        let _ = check_option;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            or_replace,
            algorithm,
            definer,
            security,
            name,
            columns,
            query,
            check_option,
        } = self;
        if !crate::Visitable::accept_ref(algorithm, visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(definer, visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(security, visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(query.as_ref(), visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(check_option, visitor) {
            return false;
        }
        let _ = or_replace;
        let _ = algorithm;
        let _ = definer;
        let _ = security;
        let _ = name;
        let _ = columns;
        let _ = query;
        let _ = check_option;
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
