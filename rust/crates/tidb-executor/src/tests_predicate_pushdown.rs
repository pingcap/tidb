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

//! What the planner admits for TiKV against what `ExprToPB` expresses.

mod tests {
    use tidb_expr::column_resolver::ContextResolver;
    use tidb_expr::simple_expr::{parse_simple_expr, BuildOptions};

    /// Builds an expression over these columns.
    fn over_columns(columns: &[(&str, tidb_datatype::FieldType)]) -> BuildOptions<'static> {
        let schema = columns.iter().enumerate().map(|(i, (_, ty))| {
            let mut column = tidb_expr::column::Column::new(i as i64 + 1, ty.clone());
            column.id = i as i64 + 1;
            column.index = i as i64;
            column
        });
        let names = columns.iter().map(|(name, _)| tidb_datatype::FieldName {
            names: tidb_datatype::FieldNameMetadata {
                column: tidb_datatype::IdentifierMetadata::from_parts(name, name),
                ..Default::default()
            },
            ..Default::default()
        });
        BuildOptions::new()
            .with_input_schema_and_names(tidb_expr::schema::Schema::new(schema.collect()), names.collect())
    }

    /// Whether TiKV evaluates `condition` and `ExprToPB` expresses it.
    fn converts(condition: &tidb_expr::expression::Expression, context: &crate::StmtContext) -> bool {
        tidb_expr::infer_pushdown::can_exprs_push_down_tikv(std::slice::from_ref(condition))
            && tidb_expr::expr_to_pb::PbConverter::new(context, true, tidb_datatype::SessionTimeZone::utc_ref())
                .expr_to_pb(condition)
                .is_some()
    }

    /// The planner splits a Selection per conjunct (Go `PushDownExprs`); the
    /// request builder then converts the planner's pushed list whole. The two
    /// must agree: a condition the planner admits for TiKV is one `ExprToPB`
    /// converts, or the executor would silently keep a Selection the plan says
    /// the coprocessor evaluates.
    #[test]
    fn the_converter_expresses_every_condition_the_planner_admits() {
        use tidb_datatype::{FieldType, FieldTypeCode};
        let int = FieldType::new(FieldTypeCode::LongLong);
        let text = FieldType::new(FieldTypeCode::Varchar).with_flen(10);
        let columns = vec![
            ("a", int.clone()),
            ("b", int.clone()),
            ("c", int.clone()),
            ("s", text),
            (
                "u",
                FieldType::new(FieldTypeCode::LongLong)
                    .with_flags(tidb_datatype::FieldTypeFlags::UNSIGNED),
            ),
            (
                "d",
                FieldType::new(FieldTypeCode::Datetime).with_decimal(0),
            ),
        ];
        let context = crate::StmtContext::for_query();
        let options = over_columns(&columns);
        const PREDICATES: &[&str] = &[
            "a > 5",
            "5 < a",
            "a = b",
            "a <> c",
            "a IS NULL",
            "a IS NOT NULL",
            "a IN (1, 2, 3)",
            "a NOT IN (1, 2)",
            "s = 'x'",
            "s IN ('x', 'y')",
            "s LIKE 'x%'",
            "s NOT LIKE '%y'",
            "a BETWEEN 1 AND 9",
            "a > 1 AND b < 3",
            "a = 1 OR b = 2",
            "NOT (a > 1)",
            "a + b > 3",
            "b * 2 = c",
            "a - 1 = 0",
            "ABS(a - b) = 1",
            "COALESCE(b, 0) > 0",
            "IF(b > 0, a, c) > 2",
            "CASE WHEN b > 0 THEN a > 1 ELSE FALSE END",
            "a IN (b, 1)",
            "b IS TRUE",
            "b IS NOT TRUE",
            "u > 2",
            "u >= 9223372036854775808",
            "d > '2024-01-01'",
            "a = '5'",
            "a > 1.5",
            "s > 'u' AND a > 1",
            "UPPER(s) = 'X'",
            "LENGTH(s) > 2",
            "SUBSTRING(s, 1, 2) = 'ab'",
            "a % 3 = 0",
            "a DIV 2 = 1",
            "IFNULL(a, 0) = 0",
            "LEAST(a, b) > 1",
            "a IN (1, 2) AND s LIKE 'a%'",
        ];
        let mut refused = Vec::new();
        for sql in PREDICATES {
            let Ok(mut condition) = parse_simple_expr(&ContextResolver(&context), sql, &options)
            else {
                continue;
            };
            tidb_expr::scalar_function::into_coprocessor_form(&mut condition);
            if !tidb_expr::infer_pushdown::can_exprs_push_down_tikv(std::slice::from_ref(&condition)) {
                continue;
            }
            if !converts(&condition, &context) {
                refused.push(*sql);
            }
        }
        // The planner's admission is Go's name whitelist; the catalog holds
        // the signatures converted so far. These are the admitted shapes it
        // does not hold yet: their Selection is evaluated locally, whole (never
        // a subset), while EXPLAIN keeps Go's cop Selection. The list may only
        // shrink -- a new entry is a planner/converter disagreement.
        const NOT_CONVERTED_YET: &[&str] = &[];
        assert_eq!(
            refused, NOT_CONVERTED_YET,
            "the planner admits for TiKV what ExprToPB refuses"
        );
    }

    /// Go `scalarExprSupportedByTiKV`: `round` travels to TiKV only as the
    /// one-argument `RoundInt`/`RoundReal`/`RoundDec` ("We don't push round
    /// with frac"), though `ExprToPB` itself expresses `RoundWithFrac*`, for
    /// TiFlash.
    #[test]
    fn the_request_carries_only_what_tikv_evaluates() {
        use tidb_datatype::{FieldType, FieldTypeCode};
        let columns = vec![("a", FieldType::new(FieldTypeCode::LongLong))];
        let context = crate::StmtContext::for_query();
        let options = over_columns(&columns);
        for (sql, travels) in [("ROUND(a) = 1", true), ("ROUND(a, 1) = 1", false)] {
            let mut condition =
                parse_simple_expr(&ContextResolver(&context), sql, &options).expect("rewrites");
            tidb_expr::scalar_function::into_coprocessor_form(&mut condition);
            let zone = tidb_datatype::SessionTimeZone::utc();
            assert!(
                tidb_expr::expr_to_pb::PbConverter::new(&tidb_exprctx::NoColumns, false, &zone)
                    .expr_to_pb(&condition)
                    .is_some(),
                "ExprToPB expresses {sql}"
            );
            assert_eq!(converts(&condition, &context), travels, "{sql}");
        }
    }

}
