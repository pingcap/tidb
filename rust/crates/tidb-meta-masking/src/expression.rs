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

//! Go `pkg/meta/masking/expression.go` (fc2f94543c).

use tidb_ast::Expr;
use tidb_terror::TerrorError;

/// Go `CheckExpressionSyntax`: rejects syntax that could access sequences or
/// evaluate defaults during masking policy validation. It does not resolve
/// or evaluate the expression.
pub fn check_expression_syntax(expr: &Expr) -> Result<(), TerrorError> {
    let mut checker = ExpressionSyntaxChecker { err: None };
    tidb_ast::Visitable::accept_ref(expr, &mut checker);
    checker.err.map_or(Ok(()), Err)
}

/// Go `expressionSyntaxChecker`.
struct ExpressionSyntaxChecker {
    err: Option<TerrorError>,
}

impl tidb_ast::VisitorRef for ExpressionSyntaxChecker {
    fn enter(&mut self, node: &dyn std::any::Any) -> bool {
        let reason = match node.downcast_ref::<Expr>() {
            Some(Expr::Default(_)) => Some("DEFAULT() in masking policy expressions"),
            Some(Expr::Func { name, .. } | Expr::GenericFuncCall { name, .. })
                if ["nextval", "setval", "lastval"].iter().any(|f| name.eq_ignore_ascii_case(f)) =>
            {
                Some("sequence functions in masking policy expressions")
            }
            _ => None,
        };
        if let Some(reason) = reason {
            self.err = Some(tidb_dbterror::ERR_GENERAL_UNSUPPORTED_DDL.gen_with_stack_by_args(&[reason.into()]));
        }
        self.err.is_some()
    }

    fn leave(&mut self, _node: &dyn std::any::Any) -> bool {
        self.err.is_none()
    }
}
