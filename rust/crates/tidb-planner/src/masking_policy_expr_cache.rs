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

//! Go `pkg/planner/core/masking_policy_expr_cache.go`: builds a masking
//! policy's expression over a placeholder for its column.
//!
//! Go keeps the built expressions in a session cache keyed by the schema
//! version, SQL mode and charset (`SessionVars.MaskingPolicyExprCache`); a
//! hit returns a clone of an entry that passed `isMaskingPolicyExprCacheable`.
//! This port builds the expression on every call: the expression and the
//! plan-cache decision are the same, as only cacheable expressions are kept
//! and an uncacheable one marks the statement on every build in Go too.

use std::collections::BTreeMap;

use tidb_datatype::{FieldName, FieldNameMetadata, IdentifierMetadata};
use tidb_expr::column::Column;
use tidb_expr::expression::Expression;
use tidb_expr::schema::Schema;
use tidb_expr::simple_expr::{parse_simple_expr, BuildOptions};
use tidb_exprctx::Columns;
use tidb_infoschema::table_source::TableSource;
use tidb_datatype::SessionTimeZone;
use tidb_planner_core_base::{ColumnIdAllocator, PlanError};

use crate::plan_builder::{PlanBuilder, PlanScopeResolver};

/// Go `maskingPolicyIdentityFunctions`: functions a policy may call that are
/// constant within a statement but differ between the users that run it.
const MASKING_POLICY_IDENTITY_FUNCTIONS: &[&str] = &[
    "current_user",
    "current_role",
    "user",
    "session_user",
    "system_user",
];

/// Go `isMaskingPolicyExprCacheable`'s explicit set: functions whose
/// build-time dependencies are covered by the plan-cache key and the
/// expression-cache settings.
const MASKING_POLICY_CACHEABLE_FUNCTIONS: &[&str] = &[
    "mask_full",
    "mask_partial",
    "mask_null",
    "mask_date",
    "case",
    "if",
    "ifnull",
    "cast",
    "eq",
    "ne",
    "lt",
    "le",
    "gt",
    "ge",
    "nulleq",
    "in",
    "and",
    "or",
    "xor",
    "not",
    "isnull",
    "istrue",
    "istrue_with_null",
    "isfalse",
    "plus",
    "minus",
    "mul",
    "mod",
    "unaryminus",
    "abs",
    "ceil",
    "floor",
    "lower",
    "upper",
    "length",
    "char_length",
    "substring",
    "left",
    "right",
    "trim",
    "ltrim",
    "rtrim",
];

/// Go `isMaskingPolicyExprCacheable`.
pub(crate) fn is_masking_policy_expr_cacheable(expr: &Expression) -> bool {
    match expr {
        Expression::Column(_) => true,
        Expression::Constant(constant) => {
            if constant.param_marker.is_some() {
                return false;
            }
            constant
                .deferred_expr
                .as_deref()
                .is_none_or(is_masking_policy_expr_cacheable)
        }
        Expression::ScalarFunction(function) => {
            let name = function.func_name.lowercase();
            if MASKING_POLICY_IDENTITY_FUNCTIONS.contains(&name) {
                return true;
            }
            // The ordinary AST cache checker cannot inspect policy SQL. Other
            // functions may capture settings such as max_allowed_packet or the
            // decimal division precision, so rebuild them conservatively.
            if !MASKING_POLICY_CACHEABLE_FUNCTIONS.contains(&name) {
                return false;
            }
            function.get_args().iter().all(is_masking_policy_expr_cacheable)
        }
        _ => false,
    }
}

impl<S: TableSource, C: Columns> PlanBuilder<'_, S, C> {
    /// Go `getMaskingPolicyExpr`: the policy's expression and the placeholder
    /// column it reads.
    ///
    /// # Errors
    ///
    /// The policy expression does not build.
    pub(crate) fn get_masking_policy_expr(
        &self,
        policy: &tidb_model::MaskingPolicyInfo,
        tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
        col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
    ) -> Result<(Expression, Column), PlanError> {
        get_masking_policy_expr(self.ctx, self.column_ids, self.time_zone.clone(), policy, tbl_info, col_info)
    }
}

/// Go `getMaskingPolicyExpr` over a statement's build context.
///
/// # Errors
///
/// The policy expression does not build.
pub(crate) fn get_masking_policy_expr<C: Columns>(
    ctx: &C,
    column_ids: &ColumnIdAllocator,
    time_zone: SessionTimeZone,
    policy: &tidb_model::MaskingPolicyInfo,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
) -> Result<(Expression, Column), PlanError> {
    let (expr, placeholder) = build_masking_policy_expr(ctx, column_ids, time_zone, policy, tbl_info, col_info)?;
    if !is_masking_policy_expr_cacheable(&expr) {
        ctx.set_skip_plan_cache("masking policy contains a function that cannot be safely cached");
    }
    Ok((expr, placeholder))
}

/// Go `buildMaskingPolicyExpr`.
fn build_masking_policy_expr<C: Columns>(
    ctx: &C,
    column_ids: &ColumnIdAllocator,
    time_zone: SessionTimeZone,
    policy: &tidb_model::MaskingPolicyInfo,
    tbl_info: &tidb_model::GoShared<tidb_model::TableInfo>,
    col_info: &tidb_model::GoShared<tidb_model::ColumnInfo>,
) -> Result<(Expression, Column), PlanError> {
    // Go `expression.ColumnInfos2ColumnsAndNames(ctx, policy.DBName,
    // tblInfo.Name, []*model.ColumnInfo{colInfo}, tblInfo)`. A policy
    // column is never a generated one, so no virtual expression is built.
    let tbl_name = tbl_info.read().name.clone();
    let col = col_info.read();
    let table = IdentifierMetadata::from_parts(tbl_name.original(), tbl_name.lowercase());
    let column_name = IdentifierMetadata::from_parts(col.name.original(), col.name.lowercase());
    let name = FieldName::new(FieldNameMetadata {
        original_table: table.clone(),
        original_column: column_name.clone(),
        database: IdentifierMetadata::from_parts(policy.db_name.original(), policy.db_name.lowercase()),
        table,
        column: column_name,
    });
    let mut placeholder = Column::new(column_ids.alloc(), col.field_type.clone());
    placeholder.id = col.id;
    placeholder.index = col.offset as i64;
    placeholder.orig_name = name.display_name();
    placeholder.is_hidden = col.hidden;
    drop(col);

    let markers = BTreeMap::new();
    let empty = Schema::new(Vec::new());
    let resolver = PlanScopeResolver::new(&empty, &[], &markers, time_zone)
        .with_connection_charset_info(ctx.connection_charset_info())
        .with_like_default_escape(ctx.like_default_escape())
        .with_no_unsigned_subtraction(ctx.no_unsigned_subtraction())
        .with_div_precision_increment(ctx.div_precision_increment())
        .with_warning_context(ctx);
    let options = BuildOptions::new()
        .with_input_schema_and_names(Schema::new(vec![placeholder.clone()]), vec![name])
        .with_disable_constant_folding()
        .with_deferred_functions(MASKING_POLICY_IDENTITY_FUNCTIONS);
    let expr = parse_simple_expr(&resolver, &policy.expression, &options)
        .map_err(|error| PlanError::internal(error.to_string()))?;
    Ok((expr, placeholder))
}
