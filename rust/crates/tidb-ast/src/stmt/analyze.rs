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

//! `ANALYZE TABLE` payloads and restore translated from
//! `pkg/parser/ast/stats.go`.

use crate::util::{back_quote, restore_list};

#[path = "analyze/incremental.rs"]
mod incremental;

pub use incremental::AnalyzeIncrementalStmt;

/// Go's `ANALYZE TABLE` AST payload.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeTableStmt {
    /// One or more dotted table-name paths, in source order.
    pub tables: Vec<crate::NamePath>,
    /// Optional simple partition names.
    pub partitions: Vec<String>,
    /// Whether `NO_WRITE_TO_BINLOG` or its `LOCAL` alias was specified.
    pub no_write_to_binlog: bool,
    /// The one optional analysis target selector.
    pub target: AnalyzeTarget,
    /// Ordered `WITH` options.
    pub options: Vec<AnalyzeOption>,
}

/// Mutually exclusive analysis target grammar after the table/partition list.
#[derive(Debug, Clone, PartialEq)]
pub enum AnalyzeTarget {
    /// No explicit selector: Go's default analysis behavior.
    Default,
    /// `INDEX` with its optional list of names (an empty list is valid).
    Index(Vec<String>),
    /// `ALL COLUMNS`.
    AllColumns,
    /// `PREDICATE COLUMNS`.
    PredicateColumns,
    /// `COLUMNS name [, ...]`.
    Columns(Vec<String>),
    /// `UPDATE|DROP HISTOGRAM ON name [, ...]`.
    Histogram {
        /// Whether histogram data is updated or removed.
        operation: HistogramOperation,
        /// Simple column names in source order.
        columns: Vec<String>,
    },
}

/// The histogram operation selected by `ANALYZE TABLE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HistogramOperation {
    /// `UPDATE HISTOGRAM`.
    Update,
    /// `DROP HISTOGRAM`.
    Drop,
}

/// A source-backed `ANALYZE TABLE ... WITH` option.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeOption {
    /// The number as written; `None` is `DEFAULT`, which resets the saved
    /// value.
    pub value: Option<String>,
    /// The requested statistics option.
    pub kind: AnalyzeOptionKind,
}

/// `WITH` option kinds present in the current integration parser inventory.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalyzeOptionKind {
    /// `TOPN`.
    TopN,
    /// `BUCKETS`.
    Buckets,
    /// `CMSKETCH DEPTH`.
    CmSketchDepth,
    /// `CMSKETCH WIDTH`.
    CmSketchWidth,
    /// `SAMPLES`.
    Samples,
    /// `SAMPLERATE`.
    SampleRate,
    /// `NDVRATE`.
    NdvRate,
}

impl AnalyzeOption {
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str(self.value.as_deref().unwrap_or("DEFAULT"));
        out.push(' ');
        out.push_str(match self.kind {
            AnalyzeOptionKind::TopN => "TOPN",
            AnalyzeOptionKind::Buckets => "BUCKETS",
            AnalyzeOptionKind::CmSketchDepth => "CMSKETCH DEPTH",
            AnalyzeOptionKind::CmSketchWidth => "CMSKETCH WIDTH",
            AnalyzeOptionKind::Samples => "SAMPLES",
            AnalyzeOptionKind::SampleRate => "SAMPLERATE",
            AnalyzeOptionKind::NdvRate => "NDVRATE",
        });
    }
}

impl AnalyzeTableStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("ANALYZE ");
        if self.no_write_to_binlog {
            out.push_str("NO_WRITE_TO_BINLOG ");
        }
        out.push_str("TABLE ");
        restore_analyze_body(
            out,
            context,
            &self.tables,
            &self.partitions,
            &self.target,
            &self.options,
        );
    }
}

pub(crate) fn restore_analyze_body(
    out: &mut String,
    context: &crate::RestoreContext,
    tables: &[crate::NamePath],
    partitions: &[String],
    target: &AnalyzeTarget,
    options: &[AnalyzeOption],
) {
    restore_list(out, tables.iter(), ",", |out, table| crate::select::restore_table_name(table, out, context));
    if !partitions.is_empty() {
        out.push_str(" PARTITION ");
        restore_list(out, partitions.iter(), ",", |out, partition| out.push_str(&back_quote(partition)));
    }
    match target {
        AnalyzeTarget::Default => {}
        AnalyzeTarget::Index(indexes) => {
            out.push_str(" INDEX");
            if !indexes.is_empty() {
                out.push(' ');
                restore_list(out, indexes.iter(), ",", |out, index| out.push_str(&back_quote(index)));
            }
        }
        AnalyzeTarget::AllColumns => out.push_str(" ALL COLUMNS"),
        AnalyzeTarget::PredicateColumns => out.push_str(" PREDICATE COLUMNS"),
        AnalyzeTarget::Columns(columns) => {
            out.push_str(" COLUMNS ");
            restore_list(out, columns.iter(), ",", |out, column| out.push_str(&back_quote(column)));
        }
        AnalyzeTarget::Histogram { operation, columns } => {
            out.push_str(match operation {
                HistogramOperation::Update => " UPDATE HISTOGRAM ON ",
                HistogramOperation::Drop => " DROP HISTOGRAM ON ",
            });
            restore_list(out, columns.iter(), ",", |out, column| out.push_str(&back_quote(column)));
        }
    }
    if !options.is_empty() {
        out.push_str(" WITH ");
        restore_list(out, options.iter(), ", ", |out, option| option.restore_into(out));
    }
}

// BEGIN GENERATED AST VISITOR IMPLEMENTATIONS

crate::visitable!(struct AnalyzeTableStmt {
    tables: _, partitions: _, no_write_to_binlog: _, target, options,
});

crate::visitable!(enum AnalyzeTarget {
    Default,
    Index(_),
    AllColumns,
    PredicateColumns,
    Columns(_),
    Histogram { operation, columns: _ },
});

crate::visitable!(leaf HistogramOperation);
crate::visitable!(struct AnalyzeOption { value: _, kind });
crate::visitable!(leaf AnalyzeOptionKind);
// END GENERATED AST VISITOR IMPLEMENTATIONS
