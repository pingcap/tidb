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

//! Go `types/parser_driver.ValueExpr` built around a datum: what
//! [`tidb_ast::Expr::Value`] carries, read back by the rewriter.

use tidb_datatype::{Datum, FieldType};

/// Go `driver.ValueExpr`'s `Datum` and `Type`.
#[derive(Debug, Clone, PartialEq)]
pub struct ValueExprDatum {
    /// Go `ValueExpr.Datum`.
    pub datum: Datum,
    /// Go `ValueExpr.Type`.
    pub field_type: FieldType,
    /// The value of a system variable, for which Go builds a constant and no
    /// `ValueExpr`: the constant does not say that it is not NULL.
    pub system_variable: bool,
}

impl ValueExprDatum {
    /// Go `&driver.ValueExpr{Datum: d}` with `v.Type = ft`, as the AST node
    /// [`tidb_ast::Expr::Value`].
    #[must_use]
    pub fn into_expr(self) -> tidb_ast::Expr {
        let restored = self.restore();
        tidb_ast::Expr::Value(tidb_ast::ValueExpr {
            value: tidb_ast::ParamValue::new(self),
            restored,
        })
    }

    /// The datum an [`tidb_ast::Expr::Value`] holds.
    #[must_use]
    pub fn of(value: &tidb_ast::ValueExpr) -> Option<&Self> {
        value.value.downcast_ref::<Self>()
    }
}

impl ValueExprDatum {
    /// Go `ValueExpr.Restore` under `format.DefaultRestoreFlags`.
    fn restore(&self) -> String {
        let charset = match &self.datum {
            Datum::String(_) => self.field_type.charset_name(),
            _ => "",
        };
        let introducer = if charset.is_empty() { String::new() } else { format!("_{}", charset.to_uppercase()) };
        let literal = match self.datum.restore_value_expr() {
            Ok(literal) => String::from_utf8_lossy(&literal).into_owned(),
            // Go's `ValueExpr` refuses these kinds.
            Err(_) => tidb_datatype::wrap_str_in_single_quotes(&self.datum.text().unwrap_or_default()),
        };
        format!("{introducer}{literal}")
    }
}

