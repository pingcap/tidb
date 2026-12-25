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

//! Go `util.AccessPath`'s helpers that need the operator's scan metadata:
//! `SplitCorColAccessCondFromFilters` and the resolved TiKV table-scan descriptor a table reader is explained by.

/// Go AccessPath.SplitCorColAccessCondFromFilters. Extends an equality
/// prefix through correlated equalities, optionally ending in a range.
/// The caller also records Go's correlated-subquery plan-cache exclusion.
pub fn split_correlated_access_conditions(
    filters: &[tidb_expr::expression::Expression],
    columns: &[tidb_expr::column::Column],
    lengths: &[i64],
    eq_or_in_count: usize,
) -> (
    Vec<tidb_expr::expression::Expression>,
    Vec<tidb_expr::expression::Expression>,
    Vec<usize>,
) {
    use tidb_expr::expression::Expression;
    fn matches(
        expr: &Expression,
        col: &tidb_expr::column::Column,
        constant: bool,
        range: bool,
    ) -> bool {
        let Expression::ScalarFunction(fun) = expr else {
            return false;
        };
        if if range {
            !["lt", "le", "gt", "ge"].contains(&fun.func_name.lowercase())
        } else {
            fun.func_name.lowercase() != "eq"
        } {
            return false;
        }
        let [left, right] = fun.args.as_slice() else {
            return false;
        };
        for (column, value) in [(left, right), (right, left)] {
            let Expression::Column(column) = column else {
                continue;
            };
            if column.ret_type.as_deref().is_some_and(|tp| {
                tp.eval_type() == tidb_datatype::EvalType::String
                    && !tidb_datatype::compatible_collate(
                        fun.collation.charset_and_collation().1,
                        tp.collation_name(),
                    )
            }) {
                return false;
            }
            if column.unique_id == col.unique_id
                && if constant {
                    matches!(value, Expression::Constant(_))
                } else {
                    matches!(value, Expression::CorrelatedColumn(_))
                }
            {
                return true;
            }
        }
        false
    }
    let mut access = Vec::new();
    let mut used = vec![false; filters.len()];
    let mut reserved = vec![false; filters.len()];
    let mut reserve_suffix = false;
    // Go `markConstCol`'s positions.
    let mut const_cols = Vec::new();
    for i in eq_or_in_count..columns.len() {
        let mut matched = false;
        for (j, filter) in filters.iter().enumerate() {
            if used[j] {
                continue;
            }
            let constant = matches(filter, &columns[i], true, false);
            if i == eq_or_in_count && constant {
                return (Vec::new(), filters.to_vec(), Vec::new());
            }
            if constant || matches(filter, &columns[i], false, false) {
                access.push(filter.clone());
                // A runtime TIMESTAMP bound may be calendar-invalid. Range
                // fallback can discard this column and the remaining suffix,
                // so keep their predicates.
                reserve_suffix = reserve_suffix
                    || columns[i].ret_type.as_deref().is_some_and(|tp| {
                        tp.code() == tidb_datatype::FieldTypeCode::Timestamp
                    });
                reserved[j] = reserve_suffix;
                if lengths[i] == -1 {
                    used[j] = true;
                    const_cols.push(i);
                }
                matched = true;
                break;
            }
        }
        if !matched {
            if let Some((_, filter)) = filters
                .iter()
                .enumerate()
                .find(|(j, filter)| !used[*j] && matches(filter, &columns[i], false, true))
            {
                access.push(filter.clone());
            }
            break;
        }
    }
    let remained = filters
        .iter()
        .zip(used.into_iter().zip(reserved))
        .filter_map(|(expr, (used, reserved))| (!used || reserved).then(|| expr.clone()))
        .collect();
    (access, remained, const_cols)
}

/// Source-resolved table-scan kind returned by Go's
/// `PhysicalTableScan.IsFullScan` decision.
///
/// Cluster-table and index-lookup child identities are outside the bounded
/// ordinary TiKV table path, so only the full/range branches are admitted.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ResolvedTableScanKind {
    /// Every source range is a full range for the table handle type.
    Full,
    /// At least one source range restricts the table handle domain.
    Range,
    /// The table side of an index lookup reads rows by handles emitted by
    /// the index side. Go names this `TableRowIDScan` regardless of the
    /// source table's ordinary handle-range classification.
    RowId,
}

impl ResolvedTableScanKind {
    /// Returns the exact Go plan-codec identity for this bounded scan kind.
    #[must_use]
    pub const fn plan_type(self) -> &'static str {
        match self {
            Self::Full => "TableFullScan",
            Self::Range => "TableRangeScan",
            Self::RowId => "TableRowIDScan",
        }
    }
}

/// Source statement-context policy for `PhysicalTableScan.ExplainID`.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum TableScanExplainIdSuffix {
    /// Normal Go explain output appends the physical plan ID.
    IncludePlanId,
    /// `StmtCtx.IgnoreExplainIDSuffix` suppresses the physical plan ID.
    Omit,
}

/// Authoritative source descriptor for one ordinary TiKV table scan.
///
/// Go derives table identity, common-handle state, range kind, and explain-ID
/// policy from the same table/range/session objects used to build the physical
/// scan. Keeping them together prevents caller-proposed protobuf metadata from
/// silently naming another table or dropping reader metadata.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ResolvedTableDescriptor {
    table_id: i64,
    is_common_handle: bool,
    scan_kind: ResolvedTableScanKind,
    explain_id_suffix: TableScanExplainIdSuffix,
}

impl ResolvedTableDescriptor {
    /// Creates one source-resolved bounded table descriptor.
    #[must_use]
    pub const fn new(
        table_id: i64,
        is_common_handle: bool,
        scan_kind: ResolvedTableScanKind,
        explain_id_suffix: TableScanExplainIdSuffix,
    ) -> Self {
        Self {
            table_id,
            is_common_handle,
            scan_kind,
            explain_id_suffix,
        }
    }

    /// Returns the authoritative table identity.
    #[must_use]
    pub const fn table_id(self) -> i64 {
        self.table_id
    }

    /// Returns whether the source table uses a common handle.
    #[must_use]
    pub const fn is_common_handle(self) -> bool {
        self.is_common_handle
    }

    /// Returns the source full/range classification.
    #[must_use]
    pub const fn scan_kind(self) -> ResolvedTableScanKind {
        self.scan_kind
    }

    /// Returns the source explain-ID suffix policy.
    #[must_use]
    pub const fn explain_id_suffix(self) -> TableScanExplainIdSuffix {
        self.explain_id_suffix
    }
}

// ---------------------------------------------------------------------------
// Go `getPossibleAccessPaths` (`planbuilder.go:1320`): the ENUMERATION step.
// ---------------------------------------------------------------------------
