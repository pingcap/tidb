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

//! `CREATE TABLE` statement envelope and canonical restore.
//!
//! This leaf owns the statement-level data flow: temporary-table mode, table
//! name, LIKE, the ordered body, trailing options, partitioning, creation-side
//! SPLIT, CTAS, and the global-temporary `ON COMMIT` tail. The element grammar
//! and shared payloads deliberately remain in their owning leaves.

use crate::util::{back_quote, push_name_path};
use crate::{QueryStmt, RestoreContext};

use super::{ColumnDef, CreateTableSplit, TableConstraint, TableOption, TablePartitioning};

/// The temporary-table modifier of a `CREATE TABLE` declaration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateTableTemporary {
    /// An ordinary persistent table.
    None,
    /// `CREATE TEMPORARY TABLE`, whose session-local catalog is not modelled.
    Local,
    /// `CREATE GLOBAL TEMPORARY TABLE`, which always carries an `ON COMMIT`
    /// policy in the Go grammar.
    Global,
}

/// Go's `OnDuplicateKeyHandlingType` as attached to a `CREATE TABLE ...
/// [IGNORE|REPLACE] AS <result-set>` statement.
///
/// The policy belongs to CTAS rather than to the base table declaration: Go
/// only restores it when `CreateTableStmt.Select` is non-nil. Keeping it in
/// the same payload as the result source prevents a dangling `IGNORE` from
/// being restored for the source-accepted `CREATE TABLE t IGNORE` form.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum OnDuplicateKeyHandlingType {
    /// The source's ordinary error-on-duplicate policy; restores as `AS`.
    #[default]
    Error,
    /// `IGNORE AS`.
    Ignore,
    /// `REPLACE AS`.
    Replace,
}

/// The result-set payload of `CREATE TABLE ... AS <query>`.
///
/// This intentionally owns one typed [`QueryStmt`] instead of lowering CTAS
/// into a synthetic `CREATE TABLE` followed by `INSERT`. TiDB's AST keeps a
/// result-set node directly, which makes `SELECT`, `TABLE`, `VALUES`, and
/// `WITH` sources observable through one restore path. The outer braces are
/// also syntactic data: they survive Go's canonical restore even when the
/// contained query is a plain `SELECT`.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTableAsQuery {
    /// Go's duplicate-key policy for rows materialized by this CTAS.
    pub on_duplicate: OnDuplicateKeyHandlingType,
    /// The CTAS result source.
    pub query: crate::NodeBox<QueryStmt>,
    /// Whether the source result set was wrapped in outer `(...)`.
    pub parenthesized: bool,
}

/// A `CREATE TABLE` statement: the table name and its column definitions.
/// Table-level `PRIMARY KEY (...)`, `UNIQUE [KEY] (...)`, basic non-unique
/// `KEY|INDEX (...)`, `CHECK (...)`, and `FOREIGN KEY (...)` constraints are
/// captured. `CREATE [GLOBAL] TEMPORARY TABLE target LIKE source` has no
/// column list; its source table is represented separately so the executor
/// cannot mistake it for an empty ordinary table.
#[derive(Debug, Clone, PartialEq)]
pub struct CreateTableStmt {
    /// The declaration's temporary-table kind.
    pub temporary: CreateTableTemporary,
    /// The global temporary table's required `ON COMMIT` policy. `true` is
    /// `DELETE ROWS`; `false` is `PRESERVE ROWS`. It is meaningful only for
    /// [`CreateTableTemporary::Global`], mirroring Go's `OnCommitDelete`
    /// field.
    pub on_commit_delete: bool,
    /// Whether `IF NOT EXISTS` was specified.
    pub if_not_exists: bool,
    /// The table name path.
    pub name: crate::NamePath,
    /// The source table for `CREATE [TEMPORARY] TABLE target LIKE source`.
    /// A present value means this statement has no column list, constraints,
    /// or table options.
    pub like_table: Option<crate::NamePath>,
    /// The declared columns, in order.
    pub columns: Vec<ColumnDef>,
    /// The declared table-level constraints (`PRIMARY KEY`/`UNIQUE`/basic
    /// `INDEX`/`CHECK`/`FOREIGN KEY`), in the order they were written — like
    /// [`TableOption`] below, real TiDB restores these in WRITTEN order
    /// (confirmed via `godump restore`, not assumed: e.g. `UNIQUE(b), PRIMARY
    /// KEY(a)` restores in that exact order, not `PRIMARY KEY` first). A
    /// single-column primary/unique key is more commonly declared inline via
    /// a column's own `ColumnOption` instead.
    pub table_constraints: Vec<TableConstraint>,
    /// Trailing table options (`ENGINE=...`, `COMMENT='...'`, ...), in the
    /// order they were written — unlike most other lists in this AST, real
    /// TiDB restores these in WRITTEN order rather than a fixed canonical
    /// order (confirmed via `godump restore` on several reorderings, not
    /// assumed). Options this parser does not recognize (`ROW_FORMAT=...`,
    /// `KEY_BLOCK_SIZE=...`, ...) are parsed but discarded, not retained
    /// here.
    pub table_options: Vec<TableOption>,
    /// Creation-side `PARTITION BY` payload. It is deliberately not an ALTER
    /// action: it owns the method, submethod, definitions and index-locality
    /// attributes that exist only while constructing a table.
    pub partitioning: Option<TablePartitioning>,
    /// Creation-side `SPLIT [REGION] {TABLE|PRIMARY KEY|INDEX name}` options,
    /// in source order. This is intentionally distinct from ALTER TABLE's
    /// `SplitTarget`: CREATE owns its table name in this statement and Go
    /// represents the payload as `CreateTableStmt.SplitIndex`.
    pub splits: Vec<CreateTableSplit>,
    /// Optional `CREATE TABLE ... [IGNORE|REPLACE] AS <result-set>` payload.
    /// A bare `CREATE TABLE name` remains source-valid with this absent; the
    /// executor owns the separate capability rejection for that no-column
    /// declaration.
    pub ctas: Option<CreateTableAsQuery>,
}

impl CreateTableStmt {
    /// Appends the ordinary canonical SQL used by default restoration.
    pub(crate) fn restore_into(&self, out: &mut String) {
        self.restore_into_with_context(out, &RestoreContext::default());
    }

    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        out.push_str(match self.temporary {
            CreateTableTemporary::None => "CREATE TABLE ",
            CreateTableTemporary::Local => "CREATE TEMPORARY TABLE ",
            CreateTableTemporary::Global => "CREATE GLOBAL TEMPORARY TABLE ",
        });
        if self.if_not_exists {
            out.push_str("IF NOT EXISTS ");
        }
        push_name_path(out, &self.name);
        if let Some(source) = &self.like_table {
            out.push_str(" LIKE ");
            push_name_path(out, source);
            if self.temporary == CreateTableTemporary::Global {
                out.push_str(if self.on_commit_delete {
                    " ON COMMIT DELETE ROWS"
                } else {
                    " ON COMMIT PRESERVE ROWS"
                });
            }
            return;
        }
        if !self.columns.is_empty() || !self.table_constraints.is_empty() {
            out.push_str(" (");
            let mut first = true;
            for c in &self.columns {
                if !first {
                    out.push(',');
                }
                first = false;
                c.restore_into_with_context(out, context);
            }
            // Table-level constraints restore in WRITTEN order (like table
            // options below) — confirmed via `godump restore` on several
            // reorderings, not assumed.
            for tc in &self.table_constraints {
                if !first {
                    out.push(',');
                }
                first = false;
                match tc {
                    TableConstraint::Index(constraint) => {
                        constraint.restore_into_with_context(out, context)
                    }
                    TableConstraint::Check(check) => check.restore_into_with_context(out, context),
                    TableConstraint::ForeignKey(fk) => fk.restore_into_with_context(out, context),
                }
            }
            out.push(')');
        }
        // Table options restore in WRITTEN order (unlike most other lists
        // here, which restore in a fixed canonical order) — confirmed via
        // `godump restore` on several reorderings.
        let mut has_ttl_definition = false;
        for opt in &self.table_options {
            if context.flags().has_with_ttl_enable_off() && matches!(opt, TableOption::TtlEnable(_))
            {
                continue;
            }
            out.push(' ');
            opt.restore_into_with_context(out, context);
            has_ttl_definition |= matches!(opt, TableOption::Ttl { .. });
        }
        if context.flags().has_with_ttl_enable_off() && has_ttl_definition {
            out.push(' ');
            TableOption::TtlEnable(false).restore_into_with_context(out, context);
        }
        if let Some(partitioning) = &self.partitioning {
            partitioning.restore_into_with_context(out, context);
        }
        // Go restores creation-side SPLIT after partitioning, but before a
        // CTAS result source and GLOBAL TEMPORARY's ON COMMIT clause.
        for split in &self.splits {
            out.push(' ');
            split.restore_into(out);
        }
        if let Some(ctas) = &self.ctas {
            out.push_str(match ctas.on_duplicate {
                OnDuplicateKeyHandlingType::Error => " AS ",
                OnDuplicateKeyHandlingType::Ignore => " IGNORE AS ",
                OnDuplicateKeyHandlingType::Replace => " REPLACE AS ",
            });
            if ctas.parenthesized {
                out.push('(');
            }
            ctas.query.restore_into(out);
            if ctas.parenthesized {
                out.push(')');
            }
        }
        if self.temporary == CreateTableTemporary::Global {
            out.push_str(if self.on_commit_delete {
                " ON COMMIT DELETE ROWS"
            } else {
                " ON COMMIT PRESERVE ROWS"
            });
        }
    }

    /// Restores a CREATE TABLE statement without requiring arbitrary ENUM/SET
    /// members to be valid UTF-8. Ordinary statements continue to use the
    /// existing String sink; this path is selected by the parser differential
    /// ring when it needs the Go AST's raw byte contract.
    pub(crate) fn restore_into_bytes(&self, out: &mut Vec<u8>, context: &RestoreContext) {
        out.extend_from_slice(match self.temporary {
            CreateTableTemporary::None => b"CREATE TABLE ".as_slice(),
            CreateTableTemporary::Local => b"CREATE TEMPORARY TABLE ".as_slice(),
            CreateTableTemporary::Global => b"CREATE GLOBAL TEMPORARY TABLE ".as_slice(),
        });
        if self.if_not_exists {
            out.extend_from_slice(b"IF NOT EXISTS ");
        }
        push_name_path_bytes(out, &self.name);
        if let Some(source) = &self.like_table {
            out.extend_from_slice(b" LIKE ");
            push_name_path_bytes(out, source);
            if self.temporary == CreateTableTemporary::Global {
                out.extend_from_slice(if self.on_commit_delete {
                    b" ON COMMIT DELETE ROWS"
                } else {
                    b" ON COMMIT PRESERVE ROWS"
                });
            }
            return;
        }
        if !self.columns.is_empty() || !self.table_constraints.is_empty() {
            out.extend_from_slice(b" (");
            let mut first = true;
            for column in &self.columns {
                if !first {
                    out.push(b',');
                }
                first = false;
                column.restore_into_bytes(out, context);
            }
            for constraint in &self.table_constraints {
                if !first {
                    out.push(b',');
                }
                first = false;
                let mut text = String::new();
                match constraint {
                    TableConstraint::Index(value) => {
                        value.restore_into_with_context(&mut text, context)
                    }
                    TableConstraint::Check(value) => {
                        value.restore_into_with_context(&mut text, context)
                    }
                    TableConstraint::ForeignKey(value) => {
                        value.restore_into_with_context(&mut text, context)
                    }
                }
                out.extend_from_slice(text.as_bytes());
            }
            out.push(b')');
        }
        for option in &self.table_options {
            out.push(b' ');
            let mut text = String::new();
            option.restore_into_with_context(&mut text, context);
            out.extend_from_slice(text.as_bytes());
        }
        if let Some(partitioning) = &self.partitioning {
            let mut text = String::new();
            partitioning.restore_into_with_context(&mut text, context);
            out.extend_from_slice(text.as_bytes());
        }
        for split in &self.splits {
            out.push(b' ');
            let mut text = String::new();
            split.restore_into(&mut text);
            out.extend_from_slice(text.as_bytes());
        }
        if let Some(ctas) = &self.ctas {
            out.extend_from_slice(match ctas.on_duplicate {
                OnDuplicateKeyHandlingType::Error => b" AS".as_slice(),
                OnDuplicateKeyHandlingType::Ignore => b" IGNORE AS".as_slice(),
                OnDuplicateKeyHandlingType::Replace => b" REPLACE AS".as_slice(),
            });
            if ctas.parenthesized {
                out.push(b'(');
            }
            let mut text = String::new();
            ctas.query.restore_into(&mut text);
            out.extend_from_slice(text.as_bytes());
            if ctas.parenthesized {
                out.push(b')');
            }
        }
        if self.temporary == CreateTableTemporary::Global {
            out.extend_from_slice(if self.on_commit_delete {
                b" ON COMMIT DELETE ROWS"
            } else {
                b" ON COMMIT PRESERVE ROWS"
            });
        }
    }
}

fn push_name_path_bytes(out: &mut Vec<u8>, path: &[crate::Name]) {
    for (index, part) in path.iter().enumerate() {
        if index > 0 {
            out.push(b'.');
        }
        out.extend_from_slice(back_quote(part).as_bytes());
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

impl crate::Visitable for CreateTableTemporary {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::None => {}
            Self::Local => {}
            Self::Global => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::None => {}
            Self::Local => {}
            Self::Global => {}
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for OnDuplicateKeyHandlingType {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Error => {}
            Self::Ignore => {}
            Self::Replace => {}
        }
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        match self {
            Self::Error => {}
            Self::Ignore => {}
            Self::Replace => {}
        }
        visitor.leave(self)
    }
}

impl crate::Visitable for CreateTableAsQuery {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            on_duplicate,
            query,
            parenthesized,
        } = self;
        if !crate::Visitable::accept(on_duplicate, visitor) {
            return false;
        }
        if !crate::Visitable::accept(query.as_mut(), visitor) {
            return false;
        }
        let _ = on_duplicate;
        let _ = query;
        let _ = parenthesized;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            on_duplicate,
            query,
            parenthesized,
        } = self;
        if !crate::Visitable::accept_ref(on_duplicate, visitor) {
            return false;
        }
        if !crate::Visitable::accept_ref(query.as_ref(), visitor) {
            return false;
        }
        let _ = on_duplicate;
        let _ = query;
        let _ = parenthesized;
        visitor.leave(self)
    }
}

impl crate::Visitable for CreateTableStmt {
    fn accept<V: crate::Visitor>(&mut self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            temporary,
            on_commit_delete,
            if_not_exists,
            name,
            like_table,
            columns,
            table_constraints,
            table_options,
            partitioning,
            splits,
            ctas,
        } = self;
        if !crate::Visitable::accept(temporary, visitor) {
            return false;
        }
        for value in columns.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        for value in table_constraints.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        for value in table_options.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        if let Some(value) = partitioning.as_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        for value in splits.iter_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        if let Some(value) = ctas.as_mut() {
            if !crate::Visitable::accept(value, visitor) {
                return false;
            }
        }
        let _ = temporary;
        let _ = on_commit_delete;
        let _ = if_not_exists;
        let _ = name;
        let _ = like_table;
        let _ = columns;
        let _ = table_constraints;
        let _ = table_options;
        let _ = partitioning;
        let _ = splits;
        let _ = ctas;
        visitor.leave(self)
    }

    fn accept_ref<V: crate::VisitorRef>(&self, visitor: &mut V) -> bool {
        if visitor.enter(self) {
            return visitor.leave(self);
        }
        let Self {
            temporary,
            on_commit_delete,
            if_not_exists,
            name,
            like_table,
            columns,
            table_constraints,
            table_options,
            partitioning,
            splits,
            ctas,
        } = self;
        if !crate::Visitable::accept_ref(temporary, visitor) {
            return false;
        }
        for value in columns.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        for value in table_constraints.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        for value in table_options.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        if let Some(value) = partitioning.as_ref() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        for value in splits.iter() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        if let Some(value) = ctas.as_ref() {
            if !crate::Visitable::accept_ref(value, visitor) {
                return false;
            }
        }
        let _ = temporary;
        let _ = on_commit_delete;
        let _ = if_not_exists;
        let _ = name;
        let _ = like_table;
        let _ = columns;
        let _ = table_constraints;
        let _ = table_options;
        let _ = partitioning;
        let _ = splits;
        let _ = ctas;
        visitor.leave(self)
    }
}
// END GENERATED AST VISITOR IMPLEMENTATIONS
