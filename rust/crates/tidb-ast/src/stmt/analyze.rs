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

/// Go's `ANALYZE TABLE` AST payload.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzeTableStmt {
    /// One or more dotted table-name paths, in source order.
    pub tables: Vec<crate::NamePath>,
    /// Optional simple partition names.
    pub partitions: Vec<String>,
    /// Whether `NO_WRITE_TO_BINLOG` or its `LOCAL` alias was specified.
    pub no_write_to_binlog: bool,
    /// `ANALYZE INCREMENTAL TABLE`.
    pub incremental: bool,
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
    pub r#type: AnalyzeOptionType,
}

/// Go `AnalyzeOptionType`, in Go's order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum AnalyzeOptionType {
    /// Go `AnalyzeOptNumBuckets`.
    NumBuckets,
    /// Go `AnalyzeOptNumTopN`.
    NumTopN,
    /// Go `AnalyzeOptCMSketchDepth`.
    CmSketchDepth,
    /// Go `AnalyzeOptCMSketchWidth`.
    CmSketchWidth,
    /// Go `AnalyzeOptNumSamples`.
    NumSamples,
    /// Go `AnalyzeOptSampleRate`: the bits of an `f64`.
    SampleRate,
    /// Go `AnalyzeOptNDVRate` (f40ad1d845c): the bits of an `f64`.
    NdvRate,
}

impl AnalyzeOptionType {
    /// Go `AnalyzeOptionString`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::NumBuckets => "BUCKETS",
            Self::NumTopN => "TOPN",
            Self::CmSketchDepth => "CMSKETCH DEPTH",
            Self::CmSketchWidth => "CMSKETCH WIDTH",
            Self::NumSamples => "SAMPLES",
            Self::SampleRate => "SAMPLERATE",
            Self::NdvRate => "NDVRATE",
        }
    }
}

impl AnalyzeOption {
    pub(crate) fn restore_into(&self, out: &mut String) {
        out.push_str(self.value.as_deref().unwrap_or("DEFAULT"));
        out.push(' ');
        out.push_str(self.r#type.as_str());
    }
}

impl AnalyzeTableStmt {
    pub(crate) fn restore_into(&self, out: &mut String, context: &crate::RestoreContext) {
        out.push_str("ANALYZE ");
        if self.no_write_to_binlog {
            out.push_str("NO_WRITE_TO_BINLOG ");
        }
        if self.incremental {
            out.push_str("INCREMENTAL ");
        }
        out.push_str("TABLE ");
        restore_list(out, self.tables.iter(), ",", |out, table| crate::select::restore_table_name(table, out, context));
        if !self.partitions.is_empty() {
            out.push_str(" PARTITION ");
            restore_list(out, self.partitions.iter(), ",", |out, partition| out.push_str(&back_quote(partition)));
        }
        match &self.target {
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
        if !self.options.is_empty() {
            out.push_str(" WITH ");
            restore_list(out, self.options.iter(), ", ", |out, option| option.restore_into(out));
        }
    }
}

crate::visitable!(struct AnalyzeTableStmt {
    tables: _, partitions: _, no_write_to_binlog: _, incremental: _, target, options,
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
crate::visitable!(struct AnalyzeOption { value: _, r#type });
crate::visitable!(leaf AnalyzeOptionType);
