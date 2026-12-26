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

//! Go `chunk_executor.go`: vector kernel admission and typed result allocation.

use crate::expression::Expression;

/// Go `Expression.Vectorized`: a column or constant is, a scalar function
/// when its signature is and so are all of its arguments
/// (`isChildrenVectorized`).
pub(crate) fn vectorized(expression: &Expression) -> bool {
    match expression {
        Expression::Column(_) | Expression::CorrelatedColumn(_) => true,
        Expression::Constant(constant) => constant
            .deferred_expr
            .as_deref()
            .is_none_or(|deferred| vectorized(deferred)),
        Expression::ScalarFunction(function) => {
            crate::scalar_function::vec_eval::has_kernel(function)
                && function.args.iter().all(|arg| vectorized(arg))
        }
        // The evaluator has no vectorized path for an unevaluated subquery.
        Expression::ScalarSubQuery(_) => false,
    }
}
