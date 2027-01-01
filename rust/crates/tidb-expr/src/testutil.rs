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

//! What the expression, planner and executor tests build expressions with
//! (Go `pkg/expression/constant_test.go`).

use tidb_datatype::{FieldType, FieldTypeCode};

use crate::expression::Expression;

/// Go `newFunctionWithMockCtx`: `func_name` over `args`, declared `bigint`.
/// A constant call stays a call; Go's helper folds it.
#[must_use]
pub fn new_function_with_mock_ctx(func_name: &str, args: Vec<Expression>) -> Expression {
    let ret_type = FieldType::new(FieldTypeCode::LongLong);
    crate::new_function::new_function_base(&crate::NoColumns, func_name, ret_type, args)
        .unwrap_or_else(|error| panic!("NewFunction({func_name}): {error:?}"))
}
