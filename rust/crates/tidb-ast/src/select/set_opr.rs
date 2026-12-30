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

//! Set-operation statements (`UNION` / `EXCEPT` / `INTERSECT` chains) and
//! their restore, mirroring Go's `SetOprStmt` family in `pkg/parser/ast/dml.go`.

use super::*;

/// A set-operation statement: a chain of `SELECT` terms joined by set operators,
/// with optional statement-level `ORDER BY` / `LIMIT`.
#[derive(Debug, Clone, PartialEq)]
pub struct SetOprStmt {
    /// A leading `WITH` clause. TiDB attaches a CTE prefix to the entire
    /// set-operation wrapper (`WITH c AS (...) SELECT ... UNION SELECT ...`),
    /// rather than pretending it belongs only to the first `SELECT` term.
    /// Keeping that ownership here preserves both restore and the eventual
    /// query-planning scope boundary.
    pub with: Option<WithClause>,
    /// Whether the whole statement, its ORDER BY/LIMIT included, was enclosed
    /// in source parentheses. A tail written after them makes a set operation
    /// of one term, this statement.
    pub is_in_braces: bool,
    /// The terms; the first has `op == None`, each later term carries the
    /// operator that joins it to the accumulated result.
    pub terms: Vec<SetOprTerm>,
    /// A statement-level `ORDER BY`.
    pub order_by: Vec<OrderItem>,
    /// A statement-level `LIMIT`.
    pub limit: Option<Limit>,
}

impl SetOprStmt {
    pub(crate) fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        let scoped_context = self
            .with
            .as_ref()
            .map(|with| with.restore_into_with_context(out, context));
        if self.with.is_some() {
            out.push(' ');
        }
        let context = scoped_context.as_ref().unwrap_or(context);
        if self.is_in_braces {
            out.push('(');
        }
        for term in &self.terms {
            if let Some(op) = &term.op {
                out.push(' ');
                out.push_str(op.string());
                out.push(' ');
            }
            if term.in_braces {
                out.push('(');
                term.body.restore_into_with_context(out, context);
                out.push(')');
            } else {
                term.body.restore_into_with_context(out, context);
            }
        }
        // A trailing locking clause belongs to the last SELECT (Go's
        // `SetOprStmt` has no lock), so it restores with that term, before
        // the statement's `ORDER BY`/`LIMIT`.
        restore_order_by(out, &self.order_by, context);
        restore_limit(out, &self.limit, context);
        if self.is_in_braces {
            out.push(')');
        }
    }

    /// The `SELECT` used for output-column naming/shape — real MySQL/
    /// TiDB always uses the FIRST term's own column list, even when that
    /// term is itself a parenthesized [`SetOprTermBody::Nested`] set
    /// operation (in which case ITS OWN first term is used, recursively
    /// — a `SetOprStmt` always has at least one term, see
    /// `SetOprTerm::body`'s own doc for why `Nested` can only ever arise
    /// from a parenthesized term, never as the sole content of a
    /// statement, so this recursion always bottoms out).
    pub fn representative_select(&self) -> &SelectStmt {
        self.terms[0].body.representative_select()
    }
}

/// One term of a [`SetOprStmt`].
#[derive(Debug, Clone, PartialEq)]
pub struct SetOprTerm {
    /// The operator joining this term to the previous ones (`None` on the first).
    pub op: Option<SetOp>,
    /// Whether the term was parenthesized (preserved on restore). Always
    /// `true` when `body` is [`SetOprTermBody::Nested`] — that variant
    /// can only arise from a parenthesized term in the first place.
    pub in_braces: bool,
    /// The term's own body.
    pub body: SetOprTermBody,
}

/// The body of one [`SetOprTerm`]: either a plain `SELECT`, or — only
/// reachable when the term was parenthesized — a NESTED set operation
/// (`t1 UNION (t2 UNION ALL t3)`), preserving its own scoped `ORDER BY`/
/// `LIMIT` distinct from the outer statement's own (confirmed via
/// `godump restore`: `t1 UNION (t2 UNION ALL t3 ORDER BY x LIMIT 5)`
/// applies `ORDER BY x LIMIT 5` to just the `(t2 UNION ALL t3)` group
/// before folding it into the outer `UNION`, not to the whole
/// statement). Mirrors real TiDB's own `ast.SetOprSelectList` wrapper
/// (`pkg/parser/select_clauses_parser.go`'s `parseSetOprRest`), which
/// nests a fresh `SetOprSelectList` INTO the parent's flat `Selects`
/// list instead of flattening a parenthesized child — this crate's own
/// flat `Vec<SetOprTerm>` model otherwise has no way to represent that a
/// specific sub-run of terms was independently grouped.
#[derive(Debug, Clone, PartialEq)]
pub enum SetOprTermBody {
    /// A plain `SELECT` term. Boxed to keep this enum's own size close
    /// to `Nested`'s (a bare `SelectStmt` is over 1KB, dwarfing a
    /// `Box<SetOprStmt>` pointer) — the SAME reason [`QueryStmt::Select`]
    /// boxes its own `SelectStmt`.
    Select(Box<SelectStmt>),
    /// A parenthesized nested set operation.
    Nested(Box<SetOprStmt>),
}

impl SetOprTermBody {
    fn restore_into_with_context(&self, out: &mut String, context: &RestoreContext) {
        match self {
            SetOprTermBody::Select(sel) => sel.restore_into_with_context(out, context),
            SetOprTermBody::Nested(so) => so.restore_into_with_context(out, context),
        }
    }

    /// See [`SetOprStmt::representative_select`]'s own doc.
    pub fn representative_select(&self) -> &SelectStmt {
        match self {
            SetOprTermBody::Select(sel) => sel,
            SetOprTermBody::Nested(so) => so.representative_select(),
        }
    }
}

/// A set operator with its all/distinct modifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetOp {
    /// `UNION` (`all` = `UNION ALL`).
    Union {
        /// Whether `ALL` was specified (keep duplicates).
        all: bool,
    },
    /// `EXCEPT`.
    Except {
        /// Whether `ALL` was specified.
        all: bool,
    },
    /// `INTERSECT`.
    Intersect {
        /// Whether `ALL` was specified.
        all: bool,
    },
}

impl SetOp {
    /// Go `SetOprType.String()`.
    #[must_use]
    pub const fn string(self) -> &'static str {
        match self {
            SetOp::Union { all: false } => "UNION",
            SetOp::Union { all: true } => "UNION ALL",
            SetOp::Except { all: false } => "EXCEPT",
            SetOp::Except { all: true } => "EXCEPT ALL",
            SetOp::Intersect { all: false } => "INTERSECT",
            SetOp::Intersect { all: true } => "INTERSECT ALL",
        }
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(struct SetOprStmt { with, is_in_braces: _, terms, order_by, limit });
crate::visitable!(struct SetOprTerm { op, in_braces: _, body });

crate::visitable!(enum SetOprTermBody {
    Select(child),
    Nested(child),
});

crate::visitable!(enum SetOp {
    Union { all: _ },
    Except { all: _ },
    Intersect { all: _ },
});
// END GENERATED AST VISITOR IMPLEMENTATIONS
