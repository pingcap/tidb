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

//! Go `pkg/expression/aggregation/explain.go`: how an aggregate renders in
//! `EXPLAIN` output.
//!

use super::names;
use super::AggFuncDesc;
use std::fmt::Write as _;
use tidb_expr::explain::{physical_expression_text_with_columns, ExpressionTextStyle};
use tidb_expr::expr_util::explain_normalized_info;
use tidb_expr::expression::Expression;
use tidb_exprctx::context::Columns;

/// Go `ExplainAggFunc`'s `showMode`: whether the `show-agg-mode` failpoint is
/// enabled.
#[must_use]
pub fn show_agg_mode() -> bool {
    tidb_failpoint::eval("github.com/pingcap/tidb/pkg/expression/aggregation/show-agg-mode")
        .is_some_and(|val| val.bool())
}

/// Go `ExplainAggFunc(ctx, agg, normalized)` (`explain.go:27`): the
/// arguments and the GROUP_CONCAT order-by items through `ExplainInfo(ctx)`,
/// or `ExplainNormalizedInfo` when `normalized`.
#[must_use]
pub fn explain_agg_func(ctx: &dyn Columns, agg: &AggFuncDesc, normalized: bool) -> String {
    let explain = |expr: &Expression| {
        if normalized {
            explain_normalized_info(expr)
        } else {
            physical_expression_text_with_columns(ctx, expr, &[], ExpressionTextStyle::Explain)
                .unwrap_or_default()
        }
    };
    let mut buffer = String::new();
    if show_agg_mode() {
        let _ = write!(buffer, "{}({},", agg.name(), agg.mode.as_str());
    } else {
        let _ = write!(buffer, "{}(", agg.name());
    }

    if agg.has_distinct {
        buffer.push_str("distinct ");
    }
    let arg_count = agg.args().len();
    for (i, arg) in agg.args().iter().enumerate() {
        if agg.name() == names::GROUP_CONCAT && i == arg_count - 1 {
            // The last GROUP_CONCAT argument is the separator, and the
            // aggregate's own ORDER BY prints just before it.
            if !agg.order_by_items.is_empty() {
                buffer.push_str(" order by ");
                let last = agg.order_by_items.len() - 1;
                for (j, item) in agg.order_by_items.iter().enumerate() {
                    buffer.push_str(&explain(&item.expr));
                    if item.desc {
                        buffer.push_str(" desc");
                    }
                    if j < last {
                        buffer.push_str(", ");
                    }
                }
            }
            buffer.push_str(" separator ");
        } else if i != 0 {
            buffer.push_str(", ");
        }
        buffer.push_str(&explain(arg));
    }
    buffer.push(')');
    buffer
}
