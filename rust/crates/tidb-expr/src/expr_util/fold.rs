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

//! Go `FoldConstant` (`pkg/expression/constant_fold.go`) over an expression
//! that is already built. The walk itself is [`crate::fold_constant_in_mode`],
//! which every `NewFunction` runs too.

use super::builder::FunctionBuilder;
use crate::eval_expression_once;
use crate::expression::Expression;

/// Go `FoldConstant(ctx, expr)`. The warnings its evaluation raises belong to
/// the statement, as those of a fold at construction do.
///
/// Go's partly constant branch under `IsInNullRejectCheck` has no counterpart:
/// the null-rejection proof folds only functions of constants
/// ([`crate::expression::is_null_rejected`]).
#[must_use]
pub fn fold_constant(expr: &Expression, builder: &dyn FunctionBuilder) -> Expression {
    let ctx = builder.fold_context();
    let bookmark = ctx.warning_count();
    let mut folded = expr.clone();
    match &mut folded {
        Expression::ScalarFunction(_) => {
            crate::fold_constant_in_mode(&mut folded, ctx, crate::ConstantFoldMode::Normal);
        }
        // A constant that is computed per execution takes its current value.
        Expression::Constant(constant) => {
            let value = if constant.param_marker.is_some() {
                constant.eval_in(ctx).ok()
            } else {
                constant.deferred_expr.as_deref().and_then(|deferred| eval_expression_once(deferred, ctx).ok())
            };
            if let Some(value) = value {
                constant.value = value;
            }
        }
        _ => {}
    }
    crate::constant_fold::move_live_warnings_to_stash(ctx, bookmark);
    folded
}
