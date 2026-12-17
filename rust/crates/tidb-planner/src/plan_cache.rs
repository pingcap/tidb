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

//! Go `pkg/planner/core/plan_cache.go`: a prepared statement's parameter
//! values bound onto its markers (`SetParameterValuesIntoSCtx`) and the
//! cached physical plan a hit rebuilds and runs (`GetPlanFromPlanCache`,
//! `generateNewPlan`).

use crate::plan_cache_instance::InstancePlanCache;
use crate::plan_cache_lru::{LruPlanCache, PlanCacheValue};
pub use crate::plan_cache_utils::PhysicalPlanCacheKey;
use crate::plan_cache_utils::{PreparedParameterType, prepared_parameter_types_compatible};
use std::sync::{Arc, OnceLock};
use tidb_goruntime::sync::{Condvar, Mutex};
use tidb_ast::Stmt;
use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use tidb_infoschema::SessionExtendedInfoSchema;
use tidb_planner_core_operator_physicalop::PhysicalPlan;
use tidb_sessionctx::StmtContext;

use crate::plan_cache_utils::{
    PreparedPlanCacheEnvironment, collect_prepared_table_names, prepared_dml_kind,
    prepared_dml_table_names,
};

use crate::plan_cache_rebuild::RebuildPlanForCache as _;

/// Binds a prepared statement's parameters, replacing every `?` marker with
/// the literal for its execute-time value.
///
/// Go keeps the parsed statement and installs the values on the markers
/// themselves; this tier reaches execution through SQL text, so the markers
/// become literals and the statement is restored. That round trip is exact
/// for every value kind `datum_to_literal` covers, and a byte string that is
/// not UTF-8 becomes a hex literal rather than a lossy conversion.
///
/// Returns the bound SQL, or `ErrWrongParamCount` when the count does not
/// match the markers the statement carries.
pub fn bind_parameters(
    sql: &str,
    values: &[Datum],
    // The scanner `sql_mode` the statement was PREPARED under: binding
    // re-parses the prepared text, and the restore below then writes it in
    // the parser's canonical form, exactly as Go's stored AST would.
    sql_mode: tidb_lexer::SqlMode,
) -> Result<String, DriverError> {
    let stmt = tidb_parser::parse_with_sql_mode(sql, sql_mode)
        .map_err(|e| DriverError::from(tidb_util::misc::syntax_error(format!("{e:?}"))))?;
    bind_statement(stmt, values).map(|stmt| stmt.restore())
}

/// Binds execute-time values into an already parsed prepared statement.
///
/// Go keeps the parsed AST on the prepared statement and changes only its
/// parameter-marker nodes for each execute.  Keeping this seam separate from
/// [`bind_parameters`] lets the wire front end reuse that parse without
/// changing the ordinary text-query path.
pub fn bind_statement(mut stmt: Stmt, values: &[Datum]) -> Result<Stmt, DriverError> {
    let mut bound = 0usize;
    bind_statement_markers(&mut stmt, values, &mut bound)?;
    if bound != values.len() {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(stmt)
}

/// The order in which [`bind_statement`] visits `stmt`'s parameter markers,
/// as their marker numbers: what [`check_bind`] needs to report the error a
/// bind would, without binding (a prepared statement computes it once).
#[must_use]
pub fn statement_marker_orders(stmt: &Stmt) -> Vec<usize> {
    let mut stmt = stmt.clone();
    let mut orders = Vec::new();
    walk_markers(&mut stmt, &mut |expr| {
        if let tidb_ast::Expr::ParamMarker { order, .. } = expr {
            orders.push(*order);
        }
    });
    orders
}

/// [`bind_statement`]'s outcome for a statement whose markers `orders`
/// lists ([`statement_marker_orders`]), without cloning and binding it: the
/// same error (the last marker that fails, then a count mismatch) or none.
///
/// # Errors
///
/// What [`bind_statement`] would return.
fn can_bind_datum(value: &Datum) -> bool {
    matches!(
        value,
        Datum::Null
            | Datum::Int(_)
            | Datum::UInt(_)
            | Datum::Real(_)
            | Datum::Decimal(_)
            | Datum::String(_)
            | Datum::Bytes(_)
            | Datum::BinaryLiteral(_)
            | Datum::Bit(_)
    )
}

pub fn check_bind(orders: &[usize], values: &[Datum]) -> Result<(), DriverError> {
    let mut failure = None;
    let mut bound = 0usize;
    for &order in orders {
        match values.get(order) {
            Some(value) => {
                if can_bind_datum(value) {
                    bound += 1;
                } else if let Err(error) = datum_to_literal(value) {
                    failure = Some(error);
                } else {
                    bound += 1;
                }
            }
            None => {
                failure = Some(DriverError::from(
                    tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
                ));
            }
        }
    }
    if let Some(error) = failure {
        return Err(error);
    }
    if bound != values.len() {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// Binds execute-time values into a clone of the AST retained by PREPARE.
///
/// Go stores `PlanCacheStmt.PreparedAst` and assigns values to its parameter
/// markers without lexing the SQL text again. Cloning before binding keeps the
/// retained tree immutable across executions and retries while preserving the
/// SQL mode that gave the statement its meaning at PREPARE time.
pub fn bind_prepared_statement(stmt: &Stmt, values: &[Datum]) -> Result<Stmt, DriverError> {
    let mut bound_stmt = stmt.clone();
    let mut bound = 0usize;
    install_statement_marker_values(&mut bound_stmt, values, &mut bound)?;
    if bound != values.len() {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(bound_stmt)
}

/// Recover the current parameters at the owned, marker-bearing AST entry.
/// Cached executions carry this snapshot directly and do not walk the AST.
pub fn bound_parameter_values(
    stmt: &mut Stmt,
) -> Result<Option<std::sync::Arc<[Datum]>>, DriverError> {
    let mut values = Vec::new();
    walk_markers(stmt, &mut |expr| {
        let tidb_ast::Expr::ParamMarker { order, value, .. } = expr else {
            unreachable!()
        };
        if values.len() <= *order {
            values.resize_with(*order + 1, || None);
        }
        values[*order] = value
            .as_ref()
            .and_then(|value| value.downcast_ref::<Datum>())
            .cloned();
    });
    if values.is_empty() {
        return Ok(None);
    }
    values
        .into_iter()
        .collect::<Option<Vec<_>>>()
        .map(|values| Some(values.into()))
        .ok_or(DriverError::from(
            tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
        ))
}

/// Rebinds markers on the complete statement retained by a cached DML root.
/// SELECT and DML cache entries use this same complete-statement operation;
/// marker nodes remain present so their physical roots can rebuild
/// parameter-derived ranges on every execution.
pub fn bind_prepared_statement_in_place(
    stmt: &mut Stmt,
    values: &[Datum],
) -> Result<(), DriverError> {
    let mut bound = 0usize;
    install_statement_marker_values(stmt, values, &mut bound)?;
    if bound != values.len() {
        return Err(DriverError::from(
            tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
        ));
    }
    Ok(())
}

/// Installs execute-time values without replacing marker nodes. Go's
/// `ParamMarkerExpr` embeds a `ValueExpr`, so the ordinary planner sees both
/// the current datum and the stable marker order. Cached physical expressions
/// can then retain `Constant.ParamMarker` and rebind it recursively.
fn install_statement_marker_values(
    stmt: &mut Stmt,
    values: &[Datum],
    bound: &mut usize,
) -> Result<(), DriverError> {
    install_marker_values(stmt, values, bound)
}

fn install_marker_values<T: tidb_ast::Visitable>(
    node: &mut T,
    values: &[Datum],
    bound: &mut usize,
) -> Result<(), DriverError> {
    let mut failure = None;
    walk_markers(node, &mut |expr| {
        let tidb_ast::Expr::ParamMarker {
            order,
            in_execute,
            value,
            ..
        } = expr
        else {
            return;
        };
        match values.get(*order) {
            Some(parameter) => {
                *value = Some(tidb_ast::ParamValue::new(parameter.clone()));
                *in_execute = true;
                *bound += 1;
            }
            None => {
                failure = Some(DriverError::from(
                    tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
                ))
            }
        }
    });
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// The number of `?` markers a statement carries, which `COM_STMT_PREPARE`
/// reports to the client.
pub fn parameter_count(sql: &str, sql_mode: tidb_lexer::SqlMode) -> Result<usize, DriverError> {
    let mut stmt = tidb_parser::parse_with_sql_mode(sql, sql_mode)
        .map_err(|e| DriverError::from(tidb_util::misc::syntax_error(format!("{e:?}"))))?;
    let mut counted = 0usize;
    // Counting binds nothing: every marker reports itself and stays put.
    count_statement_markers(&mut stmt, &mut counted);
    Ok(counted)
}

/// Counts markers on an already parsed statement without changing its tree.
#[must_use]
pub fn parsed_parameter_count(stmt: &Stmt) -> usize {
    let mut stmt = stmt.clone();
    let mut counted = 0usize;
    count_statement_markers(&mut stmt, &mut counted);
    counted
}

/// Walks a statement's expressions, applying `visit` to every marker.
fn walk_markers<T: tidb_ast::Visitable>(node: &mut T, visit: &mut dyn FnMut(&mut tidb_ast::Expr)) {
    struct MarkerVisitor<'a> {
        visit: &'a mut dyn FnMut(&mut tidb_ast::Expr),
    }

    impl tidb_ast::Visitor for MarkerVisitor<'_> {
        fn enter(&mut self, node: &mut dyn std::any::Any) -> bool {
            let Some(expr @ tidb_ast::Expr::ParamMarker { .. }) =
                node.downcast_mut::<tidb_ast::Expr>()
            else {
                return false;
            };
            (self.visit)(expr);
            true
        }

        fn leave(&mut self, _node: &mut dyn std::any::Any) -> bool {
            true
        }
    }

    tidb_ast::Visitable::accept(node, &mut MarkerVisitor { visit });
}

/// Replaces each marker with its value, in the parser's own left-to-right
/// marker order.
fn bind_statement_markers<N: tidb_ast::Visitable>(
    stmt: &mut N,
    values: &[Datum],
    bound: &mut usize,
) -> Result<(), DriverError> {
    let mut failure = None;
    walk_markers(stmt, &mut |expr| {
        let order = match expr {
            tidb_ast::Expr::ParamMarker { order, .. } => *order,
            _ => return,
        };
        match values.get(order) {
            Some(value) => match datum_to_literal(value) {
                Ok(literal) => {
                    *expr = literal;
                    *bound += 1;
                }
                Err(error) => failure = Some(error),
            },
            None => {
                failure = Some(DriverError::from(
                    tidb_plannererrors::ERR_WRONG_PARAM_COUNT.gen_with_stack_by_args(&[]),
                ))
            }
        }
    });
    match failure {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Counts the markers without changing them.
fn count_statement_markers(stmt: &mut Stmt, counted: &mut usize) {
    walk_markers(stmt, &mut |_| *counted += 1);
}

#[cfg(test)]
mod tests {
    use super::{bind_parameters, parameter_count};
    use tidb_datatype::Datum;

    /// `check_bind` over a statement's marker orders reports what binding a
    /// copy of it would: success, the wrong-count error for too few or too
    /// many values, and an unconvertible value's error (the last failing
    /// marker's).
    #[test]
    fn check_bind_reports_what_bind_statement_returns() {
        let stmt = tidb_parser::parse("SELECT c FROM t WHERE id = ? AND k IN (?, ?) OR v > ?").unwrap();
        let orders = super::statement_marker_orders(&stmt);
        assert_eq!(orders.len(), 4);
        let cases: Vec<Vec<Datum>> = vec![
            vec![Datum::Int(1), Datum::Int(2), Datum::Int(3), Datum::Int(4)],
            vec![Datum::Int(1), Datum::Int(2)],
            vec![Datum::Int(1), Datum::Int(2), Datum::Int(3), Datum::Int(4), Datum::Int(5)],
            vec![Datum::Int(1), Datum::MaxValue, Datum::Int(3), Datum::MinNotNull],
            vec![Datum::MaxValue, Datum::Int(2)],
        ];
        for values in cases {
            let checked = super::check_bind(&orders, &values).map_err(|error| format!("{error:?}"));
            let bound = super::bind_statement(stmt.clone(), &values).map(|_| ()).map_err(|error| format!("{error:?}"));
            assert_eq!(checked, bound, "{values:?}");
        }
    }

    #[test]
    fn markers_in_derived_tables_and_join_conditions_are_counted_and_bound() {
        let sql = "SELECT COUNT(*) FROM (SELECT o.o_id FROM orders o \
                   LEFT JOIN order_line ol ON ol.ol_o_id = ? \
                   WHERE o.o_w_id = ?) AS t WHERE t.o_id > 0";
        let mode = tidb_lexer::SqlMode::default();

        assert_eq!(parameter_count(sql, mode).unwrap(), 2);
        let bound = bind_parameters(sql, &[Datum::Int(7), Datum::Int(3)], mode).unwrap();
        assert_eq!(parameter_count(&bound, mode).unwrap(), 0);
        assert!(bound.contains("`ol`.`ol_o_id`=7"), "{bound}");
        assert!(bound.contains("`o`.`o_w_id`=3"), "{bound}");
    }

    #[test]
    fn markers_inside_row_in_are_bound_in_order() {
        let sql = "SELECT o_d_id FROM orders WHERE (o_w_id, o_d_id, o_id) IN ((?,?,?),(?,?,?))";
        let mode = tidb_lexer::SqlMode::default();
        let bound = bind_parameters(
            sql,
            &[
                Datum::Int(1),
                Datum::Int(2),
                Datum::Int(3),
                Datum::Int(4),
                Datum::Int(5),
                Datum::Int(6),
            ],
            mode,
        )
        .unwrap();
        assert_eq!(parameter_count(&bound, mode).unwrap(), 0);
        assert!(bound.contains("ROW(1,2,3)"), "{bound}");
        assert!(bound.contains("ROW(4,5,6)"), "{bound}");
    }

    #[test]
    fn borrowed_plan_cache_key_matches_owned_hash_eq_and_env_invalidation() {
        use crate::plan_cache_lru::{LruPlanCache, PlanCacheValue};
        use crate::plan_cache_utils::{
            PhysicalPlanCacheKey, PhysicalPlanCacheKeyRef, PhysicalPlanCacheKeyView,
            PreparedPlanCacheEnvironment,
        };
        use std::hash::{Hash, Hasher};

        #[derive(Clone, Debug, PartialEq, Eq)]
        struct TestVal {
            param: i64,
            id: u64,
        }
        impl PlanCacheValue for TestVal {
            type ParamTypes = i64;
            fn param_types(&self) -> &Self::ParamTypes {
                &self.param
            }
            fn memory_usage(&self) -> i64 {
                16
            }
        }

        fn hash_of<T: Hash + ?Sized>(val: &T) -> u64 {
            let mut h = std::collections::hash_map::DefaultHasher::new();
            val.hash(&mut h);
            h.finish()
        }

        let env_a = PreparedPlanCacheEnvironment::default()
            .with_user_identity("root@%".to_owned())
            .with_binding_sql(Some("SELECT /*+ USE_INDEX(t, idx) */ 1"), false);
        let _warm_cached_hash = hash_of(&env_a);
        let env_b = env_a.clone().with_user_identity("bench@%".to_owned());
        assert_ne!(env_a, env_b);
        assert_ne!(hash_of(&env_a), hash_of(&env_b));

        let mut cache: LruPlanCache<TestVal, PhysicalPlanCacheKey> = LruPlanCache::new(16, 0, 0.0);
        let key_ref = PhysicalPlanCacheKeyRef {
            statement: "sbtest:SELECT c FROM sbtest1 WHERE id=?",
            schema_version: 0,
            stats_version_hash: 42,
            environment: &env_a,
            limit_values: &[10, 20],
            dirty_tables: &[7],
            relate_version: &[(7, 3), (9, 1)],
            snapshot_version: Some(&[(7, 3), (9, 1)]),
        };
        let owned = key_ref.to_owned_key();
        let view: &dyn PhysicalPlanCacheKeyView = &key_ref;
        assert_eq!(hash_of(&owned), hash_of(view));

        let expected = TestVal { param: 1, id: 999 };
        cache.put(owned.clone(), 1, expected.clone());
        assert_eq!(cache.get_matching(view, |&p| p == 1), Some(expected));
        assert_eq!(cache.get_matching(view, |&p| p == 2), None);

        // Mutated environment must invalidate CachedEnvHash and miss.
        let key_ref_mut_env = PhysicalPlanCacheKeyRef {
            environment: &env_b,
            ..key_ref
        };
        let view_mut_env: &dyn PhysicalPlanCacheKeyView = &key_ref_mut_env;
        assert_eq!(cache.get_matching(view_mut_env, |&p| p == 1), None);

        // None vs Some snapshot_version must not collide.
        let key_ref_no_snap = PhysicalPlanCacheKeyRef {
            snapshot_version: None,
            ..key_ref
        };
        let view_no_snap: &dyn PhysicalPlanCacheKeyView = &key_ref_no_snap;
        assert_eq!(cache.get_matching(view_no_snap, |&p| p == 1), None);
    }
}

/// Go `PlanCacheValue.Plan` beside the `PlanCacheStmt.PreparedAst` it was
/// planned from, for any cached statement (a query, an UPDATE or a DELETE). A
/// hit recursively rebuilds every parameter-dependent range in place
/// (`RebuildPlan4CachedPlan`); nothing is re-planned.
#[derive(Debug)]
pub struct CachedPlan {
    statement: tidb_ast::Stmt,
    /// Shared with the process list of the execution that ran it; the next
    /// execution rebuilds it in place, copying it only if that execution's
    /// tree is still read ([`PhysicalPlan::make_unique`]).
    physical: std::sync::Arc<PhysicalPlan>,
    generation: u64,
    /// Go `PlanCacheStmt.NormalizedPlan` / `PlanDigest`, shared by every
    /// execution of this entry.
    digest: std::sync::Arc<std::sync::OnceLock<(String, String)>>,
    /// Go `PlanCacheStmt.PointGet.ColumnInfos`: the result's column
    /// descriptions as the connection writes them, kept by the first
    /// execution and reused by every later one of this entry. A new plan
    /// (Go clears it on a schema change) starts empty.
    column_infos: std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>,
    /// The statement as the preprocessor walked it, with what the walk
    /// returned, for an execution to reuse instead of walking it again (Go
    /// preprocesses a prepared statement once, and again only when the
    /// schema changed). A new plan starts empty.
    preprocessed: std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>,
    /// Go `PlanCacheValue.maskingPolicyChecks`: the planning statement's
    /// `StmtCtx.MaskingPolicyChecks`, checked again by each reuse.
    masking_policy_checks: std::sync::Arc<[tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck]>,
}

impl CachedPlan {
    /// Go `NewPlanCacheValue`'s `slices.Clone(StmtCtx.MaskingPolicyChecks)`.
    #[must_use]
    pub fn with_masking_policy_checks(
        mut self,
        checks: Vec<tidb_stmtctx::masking_diagnostics::MaskingPolicyCheck>,
    ) -> Self {
        self.masking_policy_checks = checks.into();
        self
    }

    /// An entry `generateNewPlan` just planned, not yet rebuilt.
    #[must_use]
    pub fn new(statement: tidb_ast::Stmt, physical: PhysicalPlan) -> Self {
        Self {
            statement,
            physical: std::sync::Arc::new(physical),
            generation: 0,
            digest: std::sync::Arc::default(),
            column_infos: std::sync::Arc::default(),
            preprocessed: std::sync::Arc::default(),
            masking_policy_checks: std::sync::Arc::from([]),
        }
    }

    /// The cached plan itself.
    pub fn physical_mut(&mut self) -> &mut PhysicalPlan {
        PhysicalPlan::make_unique(&mut self.physical)
    }

    /// A copy an execution owns, sharing the entry's digest.
    pub fn clone_for_execution(&self) -> Self {
        Self {
            statement: self.statement.clone(),
            physical: std::sync::Arc::new(self.physical.deep_clone()),
            generation: self.generation,
            digest: std::sync::Arc::clone(&self.digest),
            column_infos: std::sync::Arc::clone(&self.column_infos),
            preprocessed: std::sync::Arc::clone(&self.preprocessed),
            masking_policy_checks: std::sync::Arc::clone(&self.masking_policy_checks),
        }
    }

    /// Go `PlanCacheValue.MemoryUsage` of the cached plan.
    pub fn memory_usage(&self) -> i64 {
        crate::plan_cache_rebuild::cached_plan_memory_usage(&self.physical) as i64
    }

    /// Go `RebuildPlan4CachedPlan` with this execute's `values`: the
    /// entry's generation once rebuilt.
    ///
    /// # Errors
    ///
    /// Why the entry cannot serve this execute.
    pub fn bind(
        &mut self,
        values: &[tidb_datatype::Datum],
        ctx: Option<&StmtContext>,
    ) -> Result<u64, crate::plan_cache_rebuild::CachedPlanBindFailure> {
        bind_prepared_statement_in_place(&mut self.statement, values)
            .map_err(|_| crate::plan_cache_rebuild::CachedPlanBindFailure::unbound())?;
        // Rebuild through the current execute parameters, never the datum
        // cached when the marker-bearing expression was first planned.
        let needs_statement = std::sync::atomic::AtomicBool::new(false);
        let statement = crate::plan_cache_rebuild::deferred_rebuild_context(ctx, values);
        let parameters = crate::plan_cache_rebuild::CachedPlanRebuildContext::new(values);
        let evaluator = |expression: &tidb_expr::expression::Expression| {
            crate::plan_cache_rebuild::rebuild_evaluate(
                expression,
                statement.as_ref(),
                &parameters,
                &needs_statement,
            )
        };
        let rebuilt = PhysicalPlan::make_unique(&mut self.physical).rebuild_plan_for_cache_in_place(
            &crate::plan_cache_rebuild::CachedPlanRebuildContext::new(values)
                .with_deferred_evaluator(&evaluator),
        );
        if needs_statement.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(crate::plan_cache_rebuild::CachedPlanBindFailure::NeedsStatement);
        }
        rebuilt.map_err(crate::plan_cache_rebuild::CachedPlanBindFailure::rebuild_failed)?;
        self.generation = self.generation.wrapping_add(1);
        Ok(self.generation)
    }

    /// The preprocessed statement's slot ([`Self::preprocessed`]).
    pub fn preprocessed(&self) -> std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo> {
        std::sync::Arc::clone(&self.preprocessed)
    }

    /// Go `PlanCacheStmt.PointGet.ColumnInfos`' slot.
    pub fn column_infos(&self) -> std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo> {
        std::sync::Arc::clone(&self.column_infos)
    }

    /// Go `PlanCacheStmt.NormalizedPlan` / `PlanDigest`, once computed.
    pub fn digest(&self) -> std::sync::Arc<std::sync::OnceLock<(String, String)>> {
        std::sync::Arc::clone(&self.digest)
    }

    /// The statement and plan of `generation`, when it is still current.
    pub fn execution_mut(
        &mut self,
        generation: u64,
    ) -> Option<(&tidb_ast::Stmt, &mut std::sync::Arc<PhysicalPlan>)> {
        (self.generation == generation).then_some((&self.statement, &mut self.physical))
    }
}

/// Builds the same logical and physical plan as ordinary execution, with
/// plan-cache-safe logical rewrites enabled so parameter markers are not
/// folded into a value-specific shape.
pub fn cached_query_plan(
    hooks: &dyn crate::optimize::PlanningHooks,
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_database: &str,
    ctx: &StmtContext,
    cacheability: crate::plan_cache_rebuild::PlanCacheabilityContext,
) -> Result<Option<(CachedPlan, bool)>, tidb_driver_error::DriverError> {
    let Some((physical, cacheable)) =
        cached_physical_query_plan(hooks, query, catalog, current_database, ctx, cacheability)?
    else {
        return Ok(None);
    };
    Ok(Some((
        CachedPlan {
            statement: tidb_ast::Stmt::Query(tidb_ast::NodeBox::new(query.clone())),
            physical: std::sync::Arc::new(physical),
            generation: 0,
            digest: std::sync::Arc::default(),
            column_infos: std::sync::Arc::default(),
            preprocessed: std::sync::Arc::default(),
            masking_policy_checks: std::sync::Arc::from([]),
        },
        cacheable,
    )))
}

/// Builds and admits the physical source tree shared by cached queries and
/// cached DML roots.
///
/// # Errors
/// The optimizer's error: Go `generateNewPlan` returns it as the statement's.
pub fn cached_physical_query_plan(
    hooks: &dyn crate::optimize::PlanningHooks,
    query: &tidb_ast::QueryStmt,
    catalog: &SessionExtendedInfoSchema,
    current_database: &str,
    ctx: &StmtContext,
    cacheability: crate::plan_cache_rebuild::PlanCacheabilityContext,
) -> Result<Option<(PhysicalPlan, bool)>, tidb_driver_error::DriverError> {
    if matches!(query, tidb_ast::QueryStmt::Select(select) if select.rollup) {
        return Ok(None);
    }
    ctx.start_prepared_range_tracking();
    // Go `optimize` tries `TryFastPlan` before the optimizer, for a cached
    // statement too; the point plan keeps its parameter markers
    // (`HandleConstant` / `IndexConstants`) so a hit rebuilds its keys.
    let fast = match query {
        tidb_ast::QueryStmt::Select(select) if ctx.isolation_read_contains_tikv() => {
            crate::point_get_plan::try_fast_plan(select, catalog, current_database, ctx)?
        }
        tidb_ast::QueryStmt::Select(_) | tidb_ast::QueryStmt::SetOpr(_) => None,
    };
    let physical = match fast {
        Some(physical) => physical,
        None => {
            // Go `generateNewPlan` -> `Optimize`'s warm-up (`optimize.go:361`).
            ctx.advise_txn_warmup();
            crate::statement_plan::planner_physical_query(
                hooks,
                query,
                catalog,
                current_database,
                ctx,
                true,
            )
            .map_err(crate::optimize::planner_error_to_driver)?
            .1
        }
    };
    if ctx.skip_plan_cache() {
        return Ok(Some((physical, false)));
    }
    // Go `generateNewPlan`: an uncacheable physical plan still executes, and
    // `SetSkipPlanCache` says why.
    if let Err(reason) = crate::plan_cache_rebuild::is_plan_cacheable(&physical, cacheability) {
        ctx.set_skip_plan_cache(reason);
        return Ok(Some((physical, false)));
    }
    Ok(Some((physical, true)))
}

/// The lowercase, even-length hex digits an `Expr::Hex` carries.
fn hex_digits(bytes: &[u8]) -> tidb_ast::Name {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut digits = tidb_ast::NameBuilder::with_capacity(bytes.len() * 2);
    for byte in bytes {
        digits.push(char::from(HEX[usize::from(byte >> 4)]));
        digits.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    digits.finish()
}

fn datum_to_literal(value: &Datum) -> Result<tidb_ast::Expr, DriverError> {
    use tidb_ast::Expr;
    Ok(match value {
        Datum::Null => Expr::Null,
        Datum::Int(v) => {
            // A negative literal is a unary minus over a positive one, which
            // is how the parser itself represents it.
            if *v < 0 {
                Expr::Unary(
                    tidb_ast::UnaryOp::Minus,
                    Box::new(Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&v.unsigned_abs()))),
                )
            } else {
                Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&v))
            }
        }
        Datum::UInt(v) => Expr::Int(tidb_ast::ToSmolStr::to_smolstr(&v)),
        Datum::Real(v) => Expr::Float(*v),
        Datum::Decimal(d) => Expr::Decimal(tidb_ast::ToSmolStr::to_smolstr(&d)),
        // A byte string that is not UTF-8 becomes a hex literal, which is
        // lossless where a lossy string conversion would corrupt it.
        Datum::String(s) => bytes_to_literal(s.bytes()),
        Datum::Bytes(b) => bytes_to_literal(b),
        Datum::BinaryLiteral(literal) | Datum::Bit(literal) => {
            Expr::Hex(hex_digits(literal.as_bytes()))
        }
        _ => {
            return Err(DriverError::unsupported(
                "this subquery result kind is not supported yet",
            ));
        }
    })
}

/// Go turns a subquery's result `Datum` into an `expression.Constant`; the
/// same value has to travel back through the AST here, so it becomes the
/// literal that parses to it.
/// A byte string as a literal expression: readable text stays a string, and
/// anything that is not UTF-8 becomes a hex literal so no byte is lost.
fn bytes_to_literal(bytes: &[u8]) -> tidb_ast::Expr {
    match std::str::from_utf8(bytes) {
        Ok(text) => tidb_ast::Expr::String(text.to_owned()),
        Err(_) => tidb_ast::Expr::Hex(hex_digits(bytes)),
    }
}

/// A cached entry, shared by its executions.
pub type CachedPhysicalPlan = Arc<Mutex<CachedPlan>>;

#[derive(Clone)]
struct CachedPlanValue {
    parameter_types: Arc<[PreparedParameterType]>,
    plan: CachedPhysicalPlan,
    memory: i64,
}

impl PlanCacheValue for CachedPlanValue {
    type ParamTypes = Arc<[PreparedParameterType]>;
    fn param_types(&self) -> &Self::ParamTypes {
        &self.parameter_types
    }
    fn parameter_types_compatible(cached: &Self::ParamTypes, requested: &Self::ParamTypes) -> bool {
        prepared_parameter_types_compatible(cached, requested)
    }
    fn memory_usage(&self) -> i64 {
        self.memory
    }
}

struct CacheState {
    plans: LruPlanCache<CachedPlanValue, PhysicalPlanCacheKey>,
    monitor_memory: bool,
    epoch: u64,
}

impl CacheState {
    fn account(&self, previous_size: usize, previous_memory: i64) {
        if self.plans.size() != previous_size {
            tidb_planner_core_metrics::get_plan_cache_instance_num_counter(false)
                .add(self.plans.size() as f64 - previous_size as f64);
        }
        if self.monitor_memory && self.plans.memory_usage() != previous_memory {
            tidb_planner_core_metrics::plan_cache_instance_memory_usage(false)
                .add((self.plans.memory_usage() - previous_memory) as f64);
        }
    }
}

impl Drop for CacheState {
    fn drop(&mut self) {
        let size = self.plans.size();
        let memory = self.plans.memory_usage();
        self.plans.close();
        self.account(size, memory);
    }
}

/// Domain-owned invalidation state for ADMIN FLUSH INSTANCE PLAN_CACHE.
/// An epoch represents Go's expiry timestamp without depending on clock precision.
pub struct PlanCacheInvalidation {
    epoch: std::sync::atomic::AtomicU64,
    instance: Arc<InstancePlanCache<PhysicalPlanCacheKey, CachedPlanValue>>,
    maintenance: OnceLock<CacheMaintenance>,
}

struct CacheMaintenance {
    stop: Arc<(Mutex<bool>, Condvar)>,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}
impl CacheMaintenance {
    fn stop(&self) {
        let (lock, wake) = &*self.stop;
        *lock.lock().expect("plan cache stop poisoned") = true;
        wake.notify_all();
        if let Some(worker) = self
            .worker
            .lock()
            .expect("plan cache worker poisoned")
            .take()
        {
            let _ = worker.join();
        }
    }
}
impl Drop for CacheMaintenance {
    fn drop(&mut self) {
        self.stop();
    }
}
impl Default for PlanCacheInvalidation {
    fn default() -> Self {
        let (soft, hard) = instance_limits();
        Self {
            epoch: Default::default(),
            instance: Arc::new(InstancePlanCache::new(soft, hard)),
            maintenance: OnceLock::new(),
        }
    }
}
impl std::fmt::Debug for PlanCacheInvalidation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PlanCacheInvalidation")
            .field("epoch", &self.epoch())
            .field("instance_size", &self.instance.size())
            .finish()
    }
}
fn instance_limits() -> (i64, i64) {
    use std::sync::atomic::Ordering::Acquire;
    let hard = tidb_vardef::INSTANCE_PLAN_CACHE_MAX_MEM_SIZE.load(Acquire);
    let reserved =
        f64::from_bits(tidb_vardef::INSTANCE_PLAN_CACHE_RESERVED_PERCENTAGE.load(Acquire));
    ((hard as f64 * (1.0 - reserved)) as i64, hard)
}

impl PlanCacheInvalidation {
    /// Activate the Domain-owned 15s limits/metrics and 30s eviction lifecycle.
    /// The stop guard joins before owner retirement; no worker retains its Domain.
    pub fn start_maintenance(&self) {
        self.maintenance.get_or_init(|| {
            let stop = Arc::new((Mutex::new(false), Condvar::new()));
            let signal = stop.clone();
            let cache = self.instance.clone();
            let worker = std::thread::Builder::new()
                .name("instance-plan-cache".to_owned())
                .spawn(move || {
                    let mut eviction_tick = false;
                    let (lock, wake) = &*signal;
                    let mut stopped = lock.lock().expect("plan cache stop poisoned");
                    loop {
                        let (guard, timeout) = wake
                            .wait_timeout_while(
                                stopped,
                                std::time::Duration::from_secs(15),
                                |stop| !*stop,
                            )
                            .expect("plan cache stop poisoned");
                        stopped = guard;
                        if *stopped {
                            break;
                        }
                        if !timeout.timed_out() {
                            continue;
                        }
                        let (soft, hard) = instance_limits();
                        cache.set_limits(soft, hard);
                        tidb_planner_core_metrics::get_plan_cache_instance_num_counter(true)
                            .set(cache.size() as f64);
                        tidb_planner_core_metrics::plan_cache_instance_memory_usage(true)
                            .set(cache.memory_usage() as f64);
                        eviction_tick = !eviction_tick;
                        if !eviction_tick {
                            let disabled = !tidb_vardef::ENABLE_INSTANCE_PLAN_CACHE
                                .load(std::sync::atomic::Ordering::Acquire);
                            let removed = cache.evict(disabled);
                            tidb_planner_core_metrics::get_plan_cache_instance_evict()
                                .set(removed as f64);
                        }
                    }
                })
                .expect("start instance plan cache maintenance");
            CacheMaintenance {
                stop,
                worker: Mutex::new(Some(worker)),
            }
        });
    }

    /// Join maintenance when the hosting Domain closes, even if a session
    /// still retains its invalidation handle.
    pub fn stop_maintenance(&self) {
        if let Some(maintenance) = self.maintenance.get() {
            maintenance.stop();
        }
    }
    /// The expiry generation sessions last observed before using their cache.
    pub fn epoch(&self) -> u64 {
        self.epoch.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Expire existing physical entries in every session sharing this owner.
    pub fn expire(&self) {
        self.epoch.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
    }
}

/// One session-scoped LRU, corresponding to Go GetSessionPlanCache.
/// The mutex supports immutable session planning APIs; a plan's own mutex
/// separately guards the execute-time in-place range rebuild.
#[derive(Default)]
pub struct SessionPlanCache {
    state: Mutex<Option<CacheState>>,
    has_instance: std::sync::atomic::AtomicBool,
    instance: Mutex<Option<Arc<InstancePlanCache<PhysicalPlanCacheKey, CachedPlanValue>>>>,
    instance_schema_version: Mutex<Option<u64>>,
    /// The session's `tidb_session_plan_cache_size` and the variable-table
    /// generation it was parsed at, plus one (zero: never parsed).
    capacity_generation: std::sync::atomic::AtomicU64,
    capacity: std::sync::atomic::AtomicUsize,
}

impl std::fmt::Debug for SessionPlanCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionPlanCache")
            .field("size", &self.size())
            .finish()
    }
}

impl SessionPlanCache {
    /// The capacity parsed at variable-table `generation`, if that is the
    /// generation it was last parsed at.
    pub fn capacity_at(&self, generation: u64) -> Option<usize> {
        (self.capacity_generation.load(std::sync::atomic::Ordering::Relaxed) == generation.wrapping_add(1))
            .then(|| self.capacity.load(std::sync::atomic::Ordering::Relaxed))
    }

    /// Remembers the capacity parsed at variable-table `generation`.
    pub fn remember_capacity(&self, generation: u64, capacity: usize) {
        self.capacity.store(capacity, std::sync::atomic::Ordering::Relaxed);
        self.capacity_generation
            .store(generation.wrapping_add(1), std::sync::atomic::Ordering::Relaxed);
    }

    /// Select the Domain cache for this statement; the session LRU remains separate.
    pub fn select_instance(&self, owner: &PlanCacheInvalidation, enabled: bool) {
        if enabled {
            owner.start_maintenance();
        }
        let mut instance = self
            .instance
            .lock()
            .expect("instance cache selection poisoned");
        *instance = enabled.then(|| owner.instance.clone());
        self.has_instance
            .store(enabled, std::sync::atomic::Ordering::Release);
    }
    /// Persisted InfoSchema version for cluster catalogs rebuilt separately
    /// per session. Embedded catalogs retain their native metadata identity.
    pub fn set_instance_schema_version(&self, version: u64) {
        *self
            .instance_schema_version
            .lock()
            .expect("plan cache schema version poisoned") = Some(version);
    }
    fn instance_key(&self, key: &PhysicalPlanCacheKey) -> PhysicalPlanCacheKey {
        let mut key = key.clone();
        if let Some(version) = *self
            .instance_schema_version
            .lock()
            .expect("plan cache schema version poisoned")
        {
            // A snapshot-versioned key (40c5806c3f6) carries no schema version.
            if key.snapshot_version.is_none() {
                key.schema_version = version;
            }
        }
        key
    }
    /// Metrics label for the selected physical cache owner.
    pub fn uses_instance(&self) -> bool {
        self.has_instance.load(std::sync::atomic::Ordering::Acquire)
    }

    /// Apply session capacity and memory monitoring and the domain's flush
    /// generation. Physical entries expire; prepared statement metadata stays.
    pub fn configure(&self, capacity: usize, monitor_memory: bool, epoch: u64, guard: f64) {
        let mut state = self.state.lock().expect("session plan cache poisoned");
        let state = state.get_or_insert_with(|| {
            let configured = tidb_config::config_tree::config::get_global_config()
                .performance
                .server_memory_quota;
            let total = tidb_memory::mem_total().unwrap_or(u64::MAX);
            let quota = if configured == 0 {
                total
            } else {
                configured.min(total)
            };
            let mut plans = LruPlanCache::new(capacity, quota, guard);
            plans.set_memory_used(Box::new(|| {
                tidb_memory::read_mem_stats().heap_alloc.max(0) as u64
            }));
            CacheState {
                plans,
                monitor_memory,
                epoch,
            }
        });
        let size = state.plans.size();
        let memory = state.plans.memory_usage();
        if state.epoch != epoch {
            state.plans.delete_all();
            state.epoch = epoch;
        }
        // Go captures capacity when GetSessionPlanCache first constructs the LRU.
        state.account(size, memory);
        if state.monitor_memory != monitor_memory {
            tidb_planner_core_metrics::plan_cache_instance_memory_usage(false)
                .add(state.plans.memory_usage() as f64 * if monitor_memory { 1.0 } else { -1.0 });
            state.monitor_memory = monitor_memory;
        }
    }

    /// Drop every cached physical entry, preserving prepared definitions.
    pub fn clear(&self) {
        let mut state = self.state.lock().expect("session plan cache poisoned");
        if let Some(state) = state.as_mut() {
            let size = state.plans.size();
            let memory = state.plans.memory_usage();
            state.plans.delete_all();
            state.account(size, memory);
        }
    }

    /// Number of retained physical entries (parameter variants count separately).
    pub fn size(&self) -> usize {
        self.state
            .lock()
            .expect("session plan cache poisoned")
            .as_ref()
            .map_or(0, |state| state.plans.size())
    }

    /// Accounted key/plan storage owned by this cache.
    pub fn memory_usage(&self) -> i64 {
        self.state
            .lock()
            .expect("session plan cache poisoned")
            .as_ref()
            .map_or(0, |state| state.plans.memory_usage())
    }

    fn mutate<R>(
        &self,
        action: impl FnOnce(&mut LruPlanCache<CachedPlanValue, PhysicalPlanCacheKey>) -> R,
    ) -> R {
        let mut state = self.state.lock().expect("session plan cache poisoned");
        // Direct executor callers get the same default session cache. SQL
        // sessions configure the owner before their first lookup.
        let state = state.get_or_insert_with(|| CacheState {
            plans: LruPlanCache::new(100, 0, 0.0),
            monitor_memory: false,
            epoch: 0,
        });
        let size = state.plans.size();
        let memory = state.plans.memory_usage();
        let result = action(&mut state.plans);
        state.account(size, memory);
        result
    }

    /// Go `lookupPlanCache`: the entry for `key` whose parameter types fit.
    pub fn get(
        &self,
        key: &PhysicalPlanCacheKey,
        parameter_types: &Arc<[PreparedParameterType]>,
    ) -> Option<CachedPhysicalPlan> {
        if self.has_instance.load(std::sync::atomic::Ordering::Acquire) {
            if let Some(instance) = self
                .instance
                .lock()
                .expect("instance cache selection poisoned")
                .clone()
            {
                let value = instance.get(&self.instance_key(key), parameter_types)?;
                let begin = std::time::Instant::now();
                let plan = Arc::new(Mutex::new(
                    value
                        .plan
                        .lock()
                        .expect("cached plan poisoned")
                        .clone_for_execution(),
                ));
                tidb_planner_core_metrics::get_plan_cache_clone_duration()
                    .observe(begin.elapsed().as_secs_f64());
                return Some(plan);
            }
        }
        self.mutate(|plans| plans.get(key, parameter_types).map(|entry| entry.plan))
    }

    /// Allocation-free variant of [`Self::get`] over a borrowed lookup key and
    /// parameter-type slice.
    pub fn get_borrowed(
        &self,
        key: &crate::plan_cache_utils::PhysicalPlanCacheKeyRef<'_>,
        parameter_types: &[PreparedParameterType],
    ) -> Option<CachedPhysicalPlan> {
        if self.has_instance.load(std::sync::atomic::Ordering::Acquire) {
            if let Some(instance) = self
                .instance
                .lock()
                .expect("instance cache selection poisoned")
                .clone()
            {
                let owned_key = key.to_owned_key();
                let owned_types: Arc<[PreparedParameterType]> = Arc::from(parameter_types);
                let value = instance.get(&self.instance_key(&owned_key), &owned_types)?;
                let begin = std::time::Instant::now();
                let plan = Arc::new(Mutex::new(
                    value
                        .plan
                        .lock()
                        .expect("cached plan poisoned")
                        .clone_for_execution(),
                ));
                tidb_planner_core_metrics::get_plan_cache_clone_duration()
                    .observe(begin.elapsed().as_secs_f64());
                return Some(plan);
            }
        }
        let view: &dyn crate::plan_cache_utils::PhysicalPlanCacheKeyView = key;
        self.mutate(|plans| {
            plans
                .get_matching(view, |cached| {
                    crate::plan_cache_utils::prepared_parameter_types_compatible(
                        cached,
                        parameter_types,
                    )
                })
                .map(|entry| entry.plan)
        })
    }

    /// Go `LRUPlanCache.Delete`.
    pub fn delete(&self, key: &PhysicalPlanCacheKey) {
        self.mutate(|plans| plans.delete(key));
    }

    /// Go `LRUPlanCache.Put` (or the instance cache's).
    pub fn put(
        &self,
        key: PhysicalPlanCacheKey,
        parameter_types: Arc<[PreparedParameterType]>,
        plan: CachedPhysicalPlan,
    ) {
        let memory = plan.lock().expect("cached plan poisoned").memory_usage()
            + (std::mem::size_of::<CachedPlanValue>()
                + parameter_types.len() * std::mem::size_of::<PreparedParameterType>())
                as i64;
        if self.has_instance.load(std::sync::atomic::Ordering::Acquire) {
            if let Some(instance) = self
                .instance
                .lock()
                .expect("instance cache selection poisoned")
                .clone()
            {
                instance.put(
                    self.instance_key(&key),
                    CachedPlanValue {
                        parameter_types,
                        plan: Arc::new(Mutex::new(
                            plan.lock()
                                .expect("cached plan poisoned")
                                .clone_for_execution(),
                        )),
                        memory,
                    },
                );
                return;
            }
        }
        self.mutate(|plans| {
            plans.put(
                key,
                Arc::clone(&parameter_types),
                CachedPlanValue {
                    parameter_types,
                    plan,
                    memory,
                },
            )
        });
    }
}

/// The statement half of Go `NewPlanCacheKey`: the database and SQL.
#[must_use]
pub fn statement_key(database: &str, sql: &str) -> String {
    // Length-prefixing prevents database/SQL boundary collisions.
    format!("{}:{database}{sql}", database.len())
}

// Go cacheable_checker.checkTable: both cache tiers refuse temporary tables.
/// The statement's tables this transaction has written, sorted, as the logical
/// table ids Go's `NewPlanCacheKey` appends (`TblInfo2UnionScan`).
pub fn dirty_statement_tables(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    keys: &[tidb_infoschema::CatalogTableKey],
    dirty: &[i64],
) -> Vec<i64> {
    if dirty.is_empty() {
        return Vec::new();
    }
    let mut ids = Vec::new();
    for key in keys {
        let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.get_by_key(key) else {
            continue;
        };
        // Go `tableHasDirtyContent`: a partitioned table is dirty when any
        // partition is; its own id is not consulted.
        let is_dirty = match table.meta().read().get_partition_info() {
            Some(pi) => pi
                .read()
                .definitions
                .map_visible(|definition| definition.id)
                .iter()
                .any(|id| dirty.contains(id)),
            None => dirty.contains(&table.table_id()),
        };
        if is_dirty {
            ids.push(table.table_id());
        }
    }
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// Go `PlanCacheStmt.RelateVersion` of the statement's tables in `catalog`:
/// table id to `TableInfo.Revision`, sorted by id.
pub fn relate_versions(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    keys: &[tidb_infoschema::CatalogTableKey],
) -> Vec<(i64, u64)> {
    let mut versions = keys
        .iter()
        .filter_map(|key| match catalog.get_by_key(key) {
            Some(tidb_infoschema::TableEntry::Kv(table)) => {
                let info = table.meta();
                let info = info.read();
                Some((info.id, info.revision))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    versions.sort_unstable();
    versions.dedup();
    versions
}

/// Go `planCacheSnapshotVersions` (40c5806c3f6): each table's revision when
/// every one of them is an ordinary stored table, else none.
#[must_use]
pub fn plan_cache_snapshot_versions(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    keys: &[tidb_infoschema::CatalogTableKey],
) -> Option<Vec<(i64, u64)>> {
    if keys.is_empty() {
        return None;
    }
    let mut versions = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(tidb_infoschema::TableEntry::Kv(table)) = catalog.get_by_key(key) else {
            return None;
        };
        let info = table.meta();
        let info = info.read();
        if info.is_view() || info.temp_table_type != tidb_model::TempTableType::NONE {
            return None;
        }
        versions.push((info.id, info.revision));
    }
    versions.sort_unstable();
    versions.dedup();
    Some(versions)
}

/// Go `planCachePreprocess`'s temporary-table refusal: no table is temporary.
#[must_use]
pub fn tables_cacheable(
    catalog: &tidb_infoschema::SessionExtendedInfoSchema,
    keys: &[tidb_infoschema::CatalogTableKey],
) -> bool {
    keys.iter().all(|key| !matches!(catalog.get_by_key(key), Some(tidb_infoschema::TableEntry::Kv(table)) if table.temp_table_type() != tidb_model::TempTableType::NONE))
}

/// Go `PlanCacheStmt`: what PREPARE (or a non-prepared cache entry) keeps of
/// a statement for the plan cache, whatever the statement is.
#[derive(Debug)]
pub struct PlanCacheStmt {
    /// Go `PlanCacheStmt.StmtDB`: the database the statement's names were
    /// pinned to.
    pub current_database: String,
    /// The tables the statement reads, folded.
    pub table_keys: Vec<tidb_infoschema::CatalogTableKey>,
    /// The tables whose statistics versions key a cache entry (Go
    /// `PlanCacheStmt.tables`), when `tidb_plan_cache_invalidation_on_fresh_stats`
    /// is on.
    pub stats_table_keys: Vec<tidb_infoschema::CatalogTableKey>,
    /// Go `len(PlanCacheStmt.Params)`.
    pub parameter_count: usize,
    /// The parameters a `LIMIT` reads (Go `PlanCacheStmt.limits`).
    pub limit_parameter_orders: Vec<usize>,
    /// What `planCacheStmtProcessor` recorded.
    pub stmt_info: crate::plan_cache_utils::PlanCacheStmtInfo,
    /// Go `PlanCacheStmt.PreparedAst`.
    pub statement: Stmt,
    /// The statement half of the entry's key (Go `StmtText` under `StmtDB`).
    pub cache_key: String,
    /// The `LIMIT` values of the last execution, which `DEALLOCATE` deletes
    /// the entry under.
    pub last_limit_values: tidb_goruntime::sync::Mutex<Vec<u64>>,
    /// The qualified tables the statement reads, for transaction MDL.
    pub table_names: Vec<(String, String)>,
    /// Whether the statement calls a sequence builtin.
    pub contains_sequence_functions: bool,
    /// Go `IsReadOnly(stmt.PreparedAst.Stmt, vars)`.
    pub read_only: bool,
    /// Go `PlanCacheStmt.exactDecimalParamOffsets`: the parameters whose
    /// DECIMAL precision and scale a cached plan requires exactly.
    pub exact_decimal_param_offsets: Vec<usize>,
}

/// What [`PlanCacheStmt::get_plan_from_plan_cache`] hands an execution: the
/// entry it rebuilt or the plan `generateNewPlan` made.
#[derive(Debug)]
pub struct PlanFromCache {
    /// This execution's parameter values.
    pub parameters: std::sync::Arc<[Datum]>,
    /// The plan, shared with the cache when it was admitted.
    pub cached_plan: std::sync::Arc<tidb_goruntime::sync::Mutex<CachedPlan>>,
    /// The rebuild generation the execution may run.
    pub generation: u64,
    /// Go `SessionVars.FoundInPlanCache`.
    pub cache_hit: bool,
    /// The schema version the entry is keyed by.
    pub schema_version: u64,
    /// The warnings a cache miss's planning raised.
    pub planning_warnings: Vec<tidb_context::SqlWarn>,
    /// Go `StmtCtx.ReadsMaskedColumn` as the lookup's planning or
    /// `checkCachedMaskingPolicyAccess` left it, for the statement context
    /// the execution resets (Go plans and runs under one `StmtCtx`).
    pub reads_masked_column: bool,
}

impl PlanCacheStmt {
    /// Retains Go's original or parameterized SQL identity.
    pub fn set_sql(&mut self, sql: &str) {
        self.cache_key = statement_key(&self.current_database, sql);
    }

    /// The statistics version hash an entry of this statement is keyed by.
    #[must_use]
    pub fn stats_version_hash(
        &self,
        catalog: &SessionExtendedInfoSchema,
        environment: &crate::plan_cache_utils::PreparedPlanCacheEnvironment,
    ) -> u64 {
        environment.stats_version_hash(catalog, &self.stats_table_keys)
    }

    /// Go `planCachePreprocess`'s `stmt.snapshotVersion` (40c5806c3f6):
    /// set at repeatable read for a read-only statement.
    fn snapshot_version(
        &self,
        catalog: &SessionExtendedInfoSchema,
        environment: &crate::plan_cache_utils::PreparedPlanCacheEnvironment,
    ) -> Option<Vec<(i64, u64)>> {
        if !environment.repeatable_read() || !self.read_only {
            return None;
        }
        plan_cache_snapshot_versions(catalog, &self.table_keys)
    }

    /// Go `DEALLOCATE` / `COM_STMT_CLOSE`: the current environment's entry,
    /// every parameter-type variant of it, is deleted.
    pub fn discard_cached_plan(
        &self,
        cache: &SessionPlanCache,
        catalog: &SessionExtendedInfoSchema,
        environment: &crate::plan_cache_utils::PreparedPlanCacheEnvironment,
    ) {
        let snapshot_version = self.snapshot_version(catalog, environment);
        cache.delete(&PhysicalPlanCacheKey {
            statement: self.cache_key.clone(),
            schema_version: if snapshot_version.is_some() { 0 } else { catalog.schema_version() },
            stats_version_hash: self.stats_version_hash(catalog, environment),
            environment: environment.clone(),
            limit_values: self
                .last_limit_values
                .lock()
                .expect("prepared limits poisoned")
                .clone(),
            dirty_tables: Vec::new(),
            relate_version: relate_versions(catalog, &self.table_keys),
            snapshot_version,
        });
    }

    /// Go `GetPlanFromPlanCache` over `statement` (this one, or the one a
    /// matched binding rewrote) with `values`: the cached entry rebuilt in
    /// place (`RebuildPlan4CachedPlan`), else, given a statement context,
    /// `generate_new_plan`'s plan over the bound statement, admitted to the
    /// cache when it is cacheable. `None` when the statement cannot be served
    /// from the cache (or, without a context, on a miss).
    ///
    /// # Errors
    ///
    /// `generate_new_plan`'s (Go `generateNewPlan`'s optimizer error).
    #[allow(clippy::too_many_arguments)]
    pub fn get_plan_from_plan_cache(
        &self,
        cache: &SessionPlanCache,
        values: &[Datum],
        catalog: &SessionExtendedInfoSchema,
        ctx: Option<&StmtContext>,
        dirty_ids: &[i64],
        environment: &crate::plan_cache_utils::PreparedPlanCacheEnvironment,
        statement: &Stmt,
        generate_new_plan: impl FnOnce(
            Stmt,
            &StmtContext,
        ) -> Result<Option<(CachedPlan, bool)>, DriverError>,
    ) -> Result<Option<PlanFromCache>, DriverError> {
        use std::sync::Arc;
        use tidb_goruntime::sync::Mutex;
        // Single-pass live catalog resolution over `self.table_keys`: checks
        // temporary-table refusal, collects `(table_id, revision)` for both
        // `relate_version` and RR `snapshot_version`, collects dirty tables
        // when the transaction has staged writes, and avoids 5 redundant
        // InfoSchema lookups per EXECUTE.
        let mut relate_stack = [(0i64, 0u64); 4];
        let mut relate_len = 0usize;
        let mut relate_heap: Vec<(i64, u64)> = Vec::new();
        let mut dirty_stack = [0i64; 4];
        let mut dirty_len = 0usize;
        let mut dirty_heap: Vec<i64> = Vec::new();
        let mut stats_ids_stack = [0i64; 4];
        let mut stats_ids_len = 0usize;
        let mut stats_ids_heap: Vec<i64> = Vec::new();
        let want_stats_ids =
            environment.hashes_fresh_statistics() && self.stats_table_keys == self.table_keys;
        let mut all_kv_tables = !self.table_keys.is_empty();

        for key in &self.table_keys {
            match catalog.get_by_key(key) {
                Some(tidb_infoschema::TableEntry::Kv(table)) => {
                    if table.temp_table_type() != tidb_model::TempTableType::NONE {
                        return Ok(None);
                    }
                    let info = table.meta();
                    let info = info.read();
                    if info.is_view() {
                        all_kv_tables = false;
                    }
                    let table_id = table.table_id();
                    let pair = (info.id, info.revision);
                    if relate_heap.is_empty() && relate_len < relate_stack.len() {
                        relate_stack[relate_len] = pair;
                        relate_len += 1;
                    } else {
                        if relate_heap.is_empty() {
                            relate_heap.extend_from_slice(&relate_stack[..relate_len]);
                        }
                        relate_heap.push(pair);
                    }
                    if want_stats_ids {
                        if stats_ids_heap.is_empty() && stats_ids_len < stats_ids_stack.len() {
                            stats_ids_stack[stats_ids_len] = table_id;
                            stats_ids_len += 1;
                        } else {
                            if stats_ids_heap.is_empty() {
                                stats_ids_heap.extend_from_slice(&stats_ids_stack[..stats_ids_len]);
                            }
                            stats_ids_heap.push(table_id);
                        }
                    }
                    if !dirty_ids.is_empty() {
                        let is_dirty = match info.get_partition_info() {
                            Some(pi) => pi
                                .read()
                                .definitions
                                .map_visible(|definition| definition.id)
                                .iter()
                                .any(|id| dirty_ids.contains(id)),
                            None => dirty_ids.contains(&table_id),
                        };
                        if is_dirty {
                            if dirty_heap.is_empty() && dirty_len < dirty_stack.len() {
                                dirty_stack[dirty_len] = table_id;
                                dirty_len += 1;
                            } else {
                                if dirty_heap.is_empty() {
                                    dirty_heap.extend_from_slice(&dirty_stack[..dirty_len]);
                                }
                                dirty_heap.push(table_id);
                            }
                        }
                    }
                }
                _ => {
                    all_kv_tables = false;
                }
            }
        }

        let relate_version: &[(i64, u64)] = if relate_heap.is_empty() {
            let slice = &mut relate_stack[..relate_len];
            if slice.len() > 1 {
                slice.sort_unstable();
                let mut write = 1usize;
                for read in 1..slice.len() {
                    if slice[read] != slice[write - 1] {
                        slice[write] = slice[read];
                        write += 1;
                    }
                }
                relate_len = write;
            }
            &relate_stack[..relate_len]
        } else {
            relate_heap.sort_unstable();
            relate_heap.dedup();
            &relate_heap
        };

        let dirty_tables: &[i64] = if dirty_heap.is_empty() {
            let slice = &mut dirty_stack[..dirty_len];
            if slice.len() > 1 {
                slice.sort_unstable();
                let mut write = 1usize;
                for read in 1..slice.len() {
                    if slice[read] != slice[write - 1] {
                        slice[write] = slice[read];
                        write += 1;
                    }
                }
                dirty_len = write;
            }
            &dirty_stack[..dirty_len]
        } else {
            dirty_heap.sort_unstable();
            dirty_heap.dedup();
            &dirty_heap
        };

        // Stack-backed parameter type slice on the common <=16 parameter path
        // avoids allocating `Arc<[PreparedParameterType]>` on plan-cache hits.
        // Go `matchesParamTypes`: an exact-decimal offset compares by its
        // exact type on both lookup and insertion.
        let type_of = |(order, value): (usize, &Datum)| {
            let parameter_type = PreparedParameterType::of(value);
            if self.exact_decimal_param_offsets.contains(&order) {
                parameter_type.exact()
            } else {
                parameter_type
            }
        };
        let mut param_types_stack = [PreparedParameterType::of(&Datum::Null); 16];
        let mut param_types_heap: Vec<PreparedParameterType> = Vec::new();
        let parameter_types_slice: &[PreparedParameterType] =
            if values.len() <= param_types_stack.len() {
                for (slot, typed) in param_types_stack.iter_mut().zip(values.iter().enumerate()) {
                    *slot = type_of(typed);
                }
                &param_types_stack[..values.len()]
            } else {
                param_types_heap.extend(values.iter().enumerate().map(type_of));
                &param_types_heap
            };

        let mut limit_values_heap: Vec<u64> = Vec::new();
        if !self.limit_parameter_orders.is_empty() {
            limit_values_heap.reserve(self.limit_parameter_orders.len());
            for order in &self.limit_parameter_orders {
                match values.get(*order) {
                    Some(Datum::Int(value)) if (0..=10_000).contains(value) => {
                        limit_values_heap.push(*value as u64);
                    }
                    Some(Datum::UInt(value)) if *value <= 10_000 => {
                        limit_values_heap.push(*value);
                    }
                    _ => return Ok(None),
                }
            }
            let Ok(mut last_limit_values) = self.last_limit_values.lock() else {
                return Ok(None);
            };
            last_limit_values.clone_from(&limit_values_heap);
        }

        // Go `planCachePreprocess` (40c5806c3f6): a read-only statement at
        // repeatable read keys its entry by its tables' revisions.
        let snapshot_version: Option<&[(i64, u64)]> =
            (environment.repeatable_read() && self.read_only && all_kv_tables)
                .then_some(relate_version);
        // The execution checks the catalog it planned against; only the key
        // drops the schema version.
        let schema_version = catalog.schema_version();
        let stats_version_hash = if !environment.hashes_fresh_statistics() {
            0
        } else if want_stats_ids {
            let ids: &[i64] = if stats_ids_heap.is_empty() {
                &stats_ids_stack[..stats_ids_len]
            } else {
                &stats_ids_heap
            };
            environment.stats_version_hash_for_table_ids(catalog, ids)
        } else {
            self.stats_version_hash(catalog, environment)
        };
        let cache_key_ref = crate::plan_cache_utils::PhysicalPlanCacheKeyRef {
            statement: &self.cache_key,
            schema_version: if snapshot_version.is_some() { 0 } else { schema_version },
            stats_version_hash,
            environment,
            limit_values: &limit_values_heap,
            dirty_tables,
            relate_version,
            snapshot_version,
        };
        // Go: with the schema unchanged, `revalidateSQLCalcFoundRows`
        // re-applies `tidb_enable_noop_functions`; a statement that falls
        // back to the noop neither uses nor populates the cache, so mode
        // changes and view-triggered fallbacks are always rechecked.
        if let Some(ctx) = ctx {
            crate::calc_found_rows::revalidate_sql_calc_found_rows(statement, ctx)
                .map_err(crate::optimize::planner_error_to_driver)?;
        }
        let refusal = environment.refusal(self.stmt_info);
        let admitted = refusal.is_none() && !ctx.is_some_and(StmtContext::ignore_calc_found_rows);
        let cached = admitted
            .then(|| cache.get_borrowed(&cache_key_ref, parameter_types_slice))
            .flatten();
        // Go `GetPlanFromPlanCache` refuses with `SetSkipPlanCache`, which
        // warns why.
        if let (Some(reason), Some(ctx)) = (refusal, ctx) {
            ctx.start_prepared_range_tracking();
            ctx.set_skip_plan_cache(reason);
        }
        if cached.is_none() && ctx.is_none() {
            return Ok(None);
        }
        let parameters: Arc<[Datum]> = Arc::from(values);
        let rebound = match cached {
            Some(plan) => {
                let Ok(mut guard) = plan.lock() else {
                    return Ok(None);
                };
                // An INSERT's expressions are the statement's, not the entry's.
                if let PhysicalPlan::Dml(root) = guard.physical_mut() {
                    root.insert_expressions = None;
                }
                // Go `adjustCachedPlan`: `checkCachedMaskingPolicyAccess`.
                let checks = std::sync::Arc::clone(&guard.masking_policy_checks);
                if !checks.is_empty() {
                    let Some(ctx) = ctx else {
                        return Ok(None);
                    };
                    crate::masking_policy_restrict::check_cached_masking_policy_access(catalog, ctx, &checks)
                        .map_err(crate::optimize::planner_error_to_driver)?;
                }
                let generation = guard.bind(values, ctx);
                drop(guard);
                match generation {
                    Ok(generation) => Some((plan, generation)),
                    // Every hit rebuilds each range from its access
                    // conditions, so a partially rebuilt entry is safe to
                    // keep, as Go keeps it.
                    Err(failure) if failure.replan(ctx) => None,
                    // A context-free lookup leaves the entry for the bind
                    // that carries the statement.
                    Err(_) => return Ok(None),
                }
            }
            None => None,
        };
        let (cached_plan, generation, cache_hit) = match rebound {
            Some((plan, generation)) => (plan, generation, true),
            None => {
                let Some(ctx) = ctx else {
                    return Ok(None);
                };
                let ctx = ctx.clone().with_prepared_params(Arc::clone(&parameters));
                let Ok(bound) = bind_prepared_statement(statement, values) else {
                    return Ok(None);
                };
                let Some((plan, cacheable)) = generate_new_plan(bound, &ctx)? else {
                    return Ok(None);
                };
                let mut plan = plan.with_masking_policy_checks(ctx.masking_policy_checks());
                // A rejected cache candidate still executes its plan once;
                // a view expanded while planning can fall back to the noop.
                let cacheable = cacheable && admitted && !ctx.ignore_calc_found_rows();
                // Go `generateNewPlan` caches the tree it just optimized
                // without rebuilding it; a rebuild this tree cannot pass
                // (a prefix column keeps its filter) fails on the next hit
                // instead, which then replans.
                let generation = if cacheable {
                    plan.bind(values, Some(&ctx)).unwrap_or(0)
                } else {
                    0
                };
                let plan = Arc::new(Mutex::new(plan));
                if cacheable {
                    cache.put(
                        cache_key_ref.to_owned_key(),
                        Arc::from(parameter_types_slice),
                        Arc::clone(&plan),
                    );
                }
                (plan, generation, false)
            }
        };
        Ok(Some(PlanFromCache {
            parameters,
            cached_plan,
            generation,
            cache_hit,
            schema_version,
            planning_warnings: if cache_hit {
                Vec::new()
            } else {
                ctx.map_or_else(Vec::new, StmtContext::take_warnings)
            },
            reads_masked_column: ctx.is_some_and(StmtContext::reads_masked_column),
        }))
    }
}

/// Go `generateNewPlan` for an INSERT, UPDATE or DELETE: its plan built
/// with the plan cache on, and whether the cache may keep it.
///
/// # Errors
///
/// The optimizer's error.
pub fn cached_dml_physical_plan(
    hooks: &dyn crate::optimize::PlanningHooks,
    statement: &Stmt,
    catalog: &SessionExtendedInfoSchema,
    current_database: &str,
    ctx: &StmtContext,
    cacheability: crate::plan_cache_rebuild::PlanCacheabilityContext,
) -> Result<Option<(tidb_planner_core_operator_physicalop::PhysicalPlan, bool)>, DriverError> {
    let Stmt::Dml(dml) = statement else {
        return Ok(None);
    };
    if let tidb_ast::DmlStmt::Insert(insert) = dml.as_ref() {
        ctx.start_prepared_range_tracking();
        // Go `generateNewPlan` -> `Optimize`'s warm-up: an INSERT has no fast
        // plan (`optimize.go:361`).
        ctx.advise_txn_warmup();
        let (built, _, _, table_mode_check_tables) =
            crate::statement_plan::insert_plan(hooks, insert, catalog, current_database, ctx, true)
                .map_err(crate::optimize::planner_error_to_driver)?;
        // Go `generateNewPlan` -> `Optimize` -> `CheckTableMode`'s view tables.
        crate::privilege_check::check_table_mode_check_tables(&table_mode_check_tables)?;
        let mut root = built;
        hooks.prepare_plan(&mut root, ctx)?;
        if ctx.skip_plan_cache() {
            return Ok(Some((root, false)));
        }
        if crate::plan_cache_rebuild::is_plan_cacheable(&root, cacheability).is_err() {
            return Ok(None);
        }
        return Ok(Some((root, true)));
    }
    let (operator, source, write) = match dml.as_ref() {
        tidb_ast::DmlStmt::Update(update) => (
            "Update",
            crate::dml_optimize::update_source_query(update),
            crate::dml_optimize::MultiDmlRef::Update(update.as_ref()),
        ),
        tidb_ast::DmlStmt::Delete(delete) => (
            "Delete",
            crate::dml_optimize::delete_source_query(delete),
            crate::dml_optimize::MultiDmlRef::Delete(delete.as_ref()),
        ),
        _ => return Ok(None),
    };
    let Some(source) = source else {
        // A multi-table UPDATE or DELETE: Go caches its plan as it does a
        // single table's.
        ctx.start_prepared_range_tracking();
        let (root, _) = crate::dml_optimize::multi_dml_physical_plan(
            hooks,
            write,
            catalog,
            current_database,
            ctx,
            crate::optimize::BuildVisits::Cached,
        )?;
        if ctx.skip_plan_cache() {
            return Ok(Some((root, false)));
        }
        if crate::plan_cache_rebuild::is_plan_cacheable(&root, cacheability).is_err() {
            return Ok(None);
        }
        return Ok(Some((root, true)));
    };
    let source = Some(source);
    let write = Some(write);
    let fk_spec = match dml.as_ref() {
        tidb_ast::DmlStmt::Update(update) => {
            crate::dml_optimize::build_tbl_2_update_columns(update, current_database)
        }
        tidb_ast::DmlStmt::Delete(delete) => {
            crate::dml_optimize::fk_spec_for_delete(delete, current_database)
        }
        _ => return Ok(None),
    };
    let Ok(fk_spec) = fk_spec else {
        return Ok(None);
    };
    ctx.start_prepared_range_tracking();
    let root = crate::dml_optimize::physical_dml_plan_with_cache_mode(
        hooks,
        operator,
        source.as_ref(),
        write,
        catalog,
        current_database,
        ctx,
        true,
        std::slice::from_ref(&fk_spec),
        crate::dml_optimize::DmlKeep::Auto,
        crate::optimize::BuildVisits::Cached,
        None,
    )?;
    if ctx.skip_plan_cache() {
        return Ok(Some((root, false)));
    }
    if crate::plan_cache_rebuild::is_plan_cacheable(&root, cacheability).is_err() {
        return Ok(None);
    }
    Ok(Some((root, true)))
}

/// Key and schema metadata saved from a context-free plan-cache miss so
/// [`PlanCacheStmt::complete_miss_for_statement`] can generate and insert the
/// new plan without re-scanning the catalog or re-probing the cache.
#[derive(Debug)]
pub struct PlanCacheMiss {
    cache_key: crate::plan_cache_utils::PhysicalPlanCacheKey,
    parameter_types: Arc<[PreparedParameterType]>,
    schema_version: u64,
    refusal: Option<&'static str>,
}

/// Outcome of [`PlanCacheStmt::probe_for_statement`].
#[derive(Debug)]
pub enum PlanCacheProbe {
    /// Cached plan matched and rebound cleanly.
    Hit(PlanCacheExecution),
    /// Cache miss with precomputed key ready for plan generation.
    Miss(PlanCacheMiss),
    /// Cached entry exists but rebinding requires a [`StmtContext`].
    NeedsContext,
    /// Statement/parameters are not eligible for plan cache.
    Ineligible,
}

/// One execution lease on a cache-owned, recursively rebuilt physical tree
/// (the plan Go's executor runs from `PlanCacheValue.Plan`). The generation
/// prevents another bind from silently changing the retained parameter
/// values between admission and executor construction.
#[derive(Debug)]
pub struct PlanCacheExecution {
    parameters: Arc<[Datum]>,
    plan: Arc<PlanCacheStmt>,
    schema_version: u64,
    cache_hit: bool,
    cached_plan: Arc<tidb_goruntime::sync::Mutex<CachedPlan>>,
    generation: u64,
    planning_warnings: tidb_goruntime::sync::Mutex<Vec<tidb_context::SqlWarn>>,
    /// See [`PlanFromCache::reads_masked_column`].
    reads_masked_column: bool,
}

impl PlanCacheStmt {
    /// Go `GeneratePlanCacheStmtWithAST`'s `exactDecimalParamOffsets` of a
    /// non-prepared statement.
    #[must_use]
    pub fn with_exact_decimal_param_offsets(mut self, offsets: &[usize]) -> Self {
        self.exact_decimal_param_offsets = offsets.to_vec();
        self
    }

    /// Go's non-prepared plan cache collects its statistics tables from the
    /// parameterized statement, where an unqualified table name has no
    /// schema and resolves to no table (`planCacheStmtProcessor`): only a
    /// name written with its database invalidates the entry on fresh
    /// statistics.
    #[must_use]
    pub fn with_non_prepared_stats_tables(mut self) -> Self {
        let names = match &self.statement {
            Stmt::Query(query) => {
                let mut names = Vec::new();
                collect_prepared_table_names(query, "", &mut names);
                names
            }
            Stmt::Dml(_) => prepared_dml_table_names(&self.statement, ""),
            _ => Vec::new(),
        };
        self.stats_table_keys = names
            .iter()
            .map(|(database, table)| tidb_infoschema::CatalogTableKey::new(database, table))
            .collect();
        self
    }

    /// Retain Go's original/parameterized SQL identity alongside PREPARE input.
    #[must_use]
    pub fn with_sql(mut self, sql: &str) -> Self {
        self.set_sql(sql);
        self
    }

    /// The immutable statement retained at PREPARE time.
    #[must_use]
    pub const fn statement(&self) -> &Stmt {
        &self.statement
    }

    /// Go `PlanCacheStmt.StmtDB`.
    #[must_use]
    pub fn current_database(&self) -> &str {
        &self.current_database
    }

    /// Qualified table names read by this plan, for transaction MDL tracking.
    #[must_use]
    pub fn table_names(&self) -> &[(String, String)] {
        &self.table_names
    }

    /// Whether the prepared statement contains a sequence builtin whose name
    /// must be validated again when the physical executor is opened.
    #[must_use]
    pub const fn contains_sequence_functions(&self) -> bool {
        self.contains_sequence_functions
    }

    /// Outcome of probing the plan cache without a planner [`StmtContext`].
    #[allow(clippy::too_many_arguments)]
    pub fn probe_for_statement(
        self: &Arc<Self>,
        cache: &SessionPlanCache,
        values: &[Datum],
        catalog: &SessionExtendedInfoSchema,
        dirty_ids: &[i64],
        environment: &PreparedPlanCacheEnvironment,
        statement: &Stmt,
    ) -> PlanCacheProbe {
        let query = matches!(self.statement, Stmt::Query(_));
        if query && !matches!(statement, Stmt::Query(_)) {
            return PlanCacheProbe::Ineligible;
        }
        let mut relate_stack = [(0i64, 0u64); 4];
        let mut relate_len = 0usize;
        let mut relate_heap: Vec<(i64, u64)> = Vec::new();
        let mut dirty_stack = [0i64; 4];
        let mut dirty_len = 0usize;
        let mut dirty_heap: Vec<i64> = Vec::new();
        let mut stats_ids_stack = [0i64; 4];
        let mut stats_ids_len = 0usize;
        let mut stats_ids_heap: Vec<i64> = Vec::new();
        let want_stats_ids =
            environment.hashes_fresh_statistics() && self.stats_table_keys == self.table_keys;
        let mut all_kv_tables = !self.table_keys.is_empty();

        for key in &self.table_keys {
            match catalog.get_by_key(key) {
                Some(tidb_infoschema::TableEntry::Kv(table)) => {
                    if table.temp_table_type() != tidb_model::TempTableType::NONE {
                        return PlanCacheProbe::Ineligible;
                    }
                    let info = table.meta();
                    let info = info.read();
                    if info.is_view() {
                        all_kv_tables = false;
                    }
                    let table_id = table.table_id();
                    let pair = (info.id, info.revision);
                    if relate_heap.is_empty() && relate_len < relate_stack.len() {
                        relate_stack[relate_len] = pair;
                        relate_len += 1;
                    } else {
                        if relate_heap.is_empty() {
                            relate_heap.extend_from_slice(&relate_stack[..relate_len]);
                        }
                        relate_heap.push(pair);
                    }
                    if want_stats_ids {
                        if stats_ids_heap.is_empty() && stats_ids_len < stats_ids_stack.len() {
                            stats_ids_stack[stats_ids_len] = table_id;
                            stats_ids_len += 1;
                        } else {
                            if stats_ids_heap.is_empty() {
                                stats_ids_heap.extend_from_slice(&stats_ids_stack[..stats_ids_len]);
                            }
                            stats_ids_heap.push(table_id);
                        }
                    }
                    if !dirty_ids.is_empty() {
                        let is_dirty = match info.get_partition_info() {
                            Some(pi) => pi
                                .read()
                                .definitions
                                .map_visible(|definition| definition.id)
                                .iter()
                                .any(|id| dirty_ids.contains(id)),
                            None => dirty_ids.contains(&table_id),
                        };
                        if is_dirty {
                            if dirty_heap.is_empty() && dirty_len < dirty_stack.len() {
                                dirty_stack[dirty_len] = table_id;
                                dirty_len += 1;
                            } else {
                                if dirty_heap.is_empty() {
                                    dirty_heap.extend_from_slice(&dirty_stack[..dirty_len]);
                                }
                                dirty_heap.push(table_id);
                            }
                        }
                    }
                }
                _ => {
                    all_kv_tables = false;
                }
            }
        }

        let relate_version: &[(i64, u64)] = if relate_heap.is_empty() {
            let slice = &mut relate_stack[..relate_len];
            if slice.len() > 1 {
                slice.sort_unstable();
                let mut write = 1usize;
                for read in 1..slice.len() {
                    if slice[read] != slice[write - 1] {
                        slice[write] = slice[read];
                        write += 1;
                    }
                }
                relate_len = write;
            }
            &relate_stack[..relate_len]
        } else {
            relate_heap.sort_unstable();
            relate_heap.dedup();
            &relate_heap
        };

        let dirty_tables: &[i64] = if dirty_heap.is_empty() {
            let slice = &mut dirty_stack[..dirty_len];
            if slice.len() > 1 {
                slice.sort_unstable();
                let mut write = 1usize;
                for read in 1..slice.len() {
                    if slice[read] != slice[write - 1] {
                        slice[write] = slice[read];
                        write += 1;
                    }
                }
                dirty_len = write;
            }
            &dirty_stack[..dirty_len]
        } else {
            dirty_heap.sort_unstable();
            dirty_heap.dedup();
            &dirty_heap
        };

        let type_of = |(order, value): (usize, &Datum)| {
            let parameter_type = PreparedParameterType::of(value);
            if self.exact_decimal_param_offsets.contains(&order) {
                parameter_type.exact()
            } else {
                parameter_type
            }
        };
        let mut param_types_stack = [PreparedParameterType::of(&Datum::Null); 16];
        let mut param_types_heap: Vec<PreparedParameterType> = Vec::new();
        let parameter_types_slice: &[PreparedParameterType] =
            if values.len() <= param_types_stack.len() {
                for (slot, typed) in param_types_stack.iter_mut().zip(values.iter().enumerate()) {
                    *slot = type_of(typed);
                }
                &param_types_stack[..values.len()]
            } else {
                param_types_heap.extend(values.iter().enumerate().map(type_of));
                &param_types_heap
            };

        let mut limit_values_heap: Vec<u64> = Vec::new();
        if !self.limit_parameter_orders.is_empty() {
            limit_values_heap.reserve(self.limit_parameter_orders.len());
            for order in &self.limit_parameter_orders {
                match values.get(*order) {
                    Some(Datum::Int(value)) if (0..=10_000).contains(value) => {
                        limit_values_heap.push(*value as u64);
                    }
                    Some(Datum::UInt(value)) if *value <= 10_000 => {
                        limit_values_heap.push(*value);
                    }
                    _ => return PlanCacheProbe::Ineligible,
                }
            }
            let Ok(mut last_limit_values) = self.last_limit_values.lock() else {
                return PlanCacheProbe::Ineligible;
            };
            last_limit_values.clone_from(&limit_values_heap);
        }

        let snapshot_version: Option<&[(i64, u64)]> =
            (environment.repeatable_read() && self.read_only && all_kv_tables)
                .then_some(relate_version);
        let schema_version = catalog.schema_version();
        let stats_version_hash = if !environment.hashes_fresh_statistics() {
            0
        } else if want_stats_ids {
            let ids: &[i64] = if stats_ids_heap.is_empty() {
                &stats_ids_stack[..stats_ids_len]
            } else {
                &stats_ids_heap
            };
            environment.stats_version_hash_for_table_ids(catalog, ids)
        } else {
            self.stats_version_hash(catalog, environment)
        };
        let cache_key_ref = crate::plan_cache_utils::PhysicalPlanCacheKeyRef {
            statement: &self.cache_key,
            schema_version: if snapshot_version.is_some() { 0 } else { schema_version },
            stats_version_hash,
            environment,
            limit_values: &limit_values_heap,
            dirty_tables,
            relate_version,
            snapshot_version,
        };
        let refusal = environment.refusal(self.stmt_info);
        let admitted = refusal.is_none();
        let cached = admitted
            .then(|| cache.get_borrowed(&cache_key_ref, parameter_types_slice))
            .flatten();
        if let Some(plan) = cached {
            let Ok(mut guard) = plan.lock() else {
                return PlanCacheProbe::Ineligible;
            };
            if let PhysicalPlan::Dml(root) = guard.physical_mut() {
                root.insert_expressions = None;
            }
            // Go `adjustCachedPlan`: `checkCachedMaskingPolicyAccess` requires
            // the caller's `StmtContext` to verify masking privileges and mark
            // `reads_masked_column`, so fall back to the context-bearing path.
            if !guard.masking_policy_checks.is_empty() {
                return PlanCacheProbe::NeedsContext;
            }
            let generation = guard.bind(values, None);
            drop(guard);
            match generation {
                Ok(generation) => {
                    return PlanCacheProbe::Hit(PlanCacheExecution {
                        parameters: Arc::from(values),
                        plan: Arc::clone(self),
                        schema_version,
                        cache_hit: true,
                        cached_plan: plan,
                        generation,
                        planning_warnings: tidb_goruntime::sync::Mutex::new(Vec::new()),
                        reads_masked_column: false,
                    });
                }
                Err(failure) if failure.replan(None) => {}
                Err(_) => return PlanCacheProbe::NeedsContext,
            }
        }
        PlanCacheProbe::Miss(PlanCacheMiss {
            cache_key: cache_key_ref.to_owned_key(),
            parameter_types: Arc::from(parameter_types_slice),
            schema_version,
            refusal,
        })
    }

    /// Completes a [`PlanCacheProbe::Miss`] using the caller's planner
    /// [`StmtContext`] without re-scanning the catalog or re-probing the cache.
    ///
    /// # Errors
    /// The optimizer's error on a miss (Go `generateNewPlan`).
    #[allow(clippy::too_many_arguments)]
    pub fn complete_miss_for_statement(
        self: &Arc<Self>,
        miss: PlanCacheMiss,
        hooks: &dyn crate::optimize::PlanningHooks,
        cache: &SessionPlanCache,
        values: &[Datum],
        catalog: &SessionExtendedInfoSchema,
        current_database: &str,
        ctx: &StmtContext,
        environment: &PreparedPlanCacheEnvironment,
        statement: &Stmt,
    ) -> Result<Option<PlanCacheExecution>, DriverError> {
        use tidb_goruntime::sync::Mutex;
        crate::calc_found_rows::revalidate_sql_calc_found_rows(statement, ctx)
            .map_err(crate::optimize::planner_error_to_driver)?;
        let admitted = miss.refusal.is_none() && !ctx.ignore_calc_found_rows();
        if let Some(reason) = miss.refusal {
            ctx.start_prepared_range_tracking();
            ctx.set_skip_plan_cache(reason);
        }
        let parameters: Arc<[Datum]> = Arc::from(values);
        let plan_ctx = ctx.clone().with_prepared_params(Arc::clone(&parameters));
        let Ok(bound) = bind_prepared_statement(statement, values) else {
            return Ok(None);
        };
        let query = matches!(self.statement, Stmt::Query(_));
        let parameter_count = self.parameter_count;
        let generated = if query {
            plan_ctx.start_prepared_range_tracking();
            let Stmt::Query(query) = bound else {
                return Ok(None);
            };
            cached_query_plan(
                hooks,
                &query.into_inner(),
                catalog,
                current_database,
                &plan_ctx,
                environment.plan_cacheability(parameter_count),
            )?
        } else {
            cached_dml_physical_plan(
                hooks,
                &bound,
                catalog,
                current_database,
                &plan_ctx,
                environment.plan_cacheability(parameter_count),
            )?
            .map(|(physical, cacheable)| (CachedPlan::new(bound, physical), cacheable))
        };
        let Some((plan, cacheable)) = generated else {
            return Ok(None);
        };
        let mut plan = plan.with_masking_policy_checks(plan_ctx.masking_policy_checks());
        let cacheable = cacheable && admitted && !plan_ctx.ignore_calc_found_rows();
        let generation = if cacheable {
            plan.bind(values, Some(&plan_ctx)).unwrap_or(0)
        } else {
            0
        };
        let plan = Arc::new(Mutex::new(plan));
        if cacheable {
            cache.put(miss.cache_key, miss.parameter_types, Arc::clone(&plan));
        }
        Ok(Some(PlanCacheExecution {
            parameters,
            plan: Arc::clone(self),
            schema_version: miss.schema_version,
            cache_hit: false,
            cached_plan: plan,
            generation,
            planning_warnings: Mutex::new(ctx.take_warnings()),
            reads_masked_column: plan_ctx.reads_masked_column(),
        }))
    }

    /// Go `GetPlanFromPlanCache` for this EXECUTE's `values` over
    /// `statement` (the prepared one, or the one a matched SQL binding
    /// rewrote; the binding SQL itself belongs to `environment`, as in Go's
    /// key): the rebuilt entry, else a new plan, retained when cacheable.
    ///
    /// # Errors
    /// The optimizer's error on a miss (Go `generateNewPlan`).
    #[allow(clippy::too_many_arguments)]
    pub fn bind_for_statement(
        self: &Arc<Self>,
        hooks: &dyn crate::optimize::PlanningHooks,
        cache: &SessionPlanCache,
        values: &[Datum],
        catalog: &SessionExtendedInfoSchema,
        current_database: &str,
        ctx: &StmtContext,
        dirty_ids: &[i64],
        environment: &PreparedPlanCacheEnvironment,
        statement: &Stmt,
    ) -> Result<Option<PlanCacheExecution>, DriverError> {
        self.bind_inner(
            hooks,
            cache,
            values,
            catalog,
            current_database,
            Some(ctx),
            dirty_ids,
            environment,
            statement,
        )
    }

    /// Rebuilds an existing entry for `statement` without a planner
    /// statement context: a miss returns `None`, and the caller builds the
    /// context and calls [`Self::bind_for_statement`].
    #[must_use]
    #[allow(clippy::too_many_arguments)]
    pub fn bind_cached_for_statement(
        self: &Arc<Self>,
        hooks: &dyn crate::optimize::PlanningHooks,
        cache: &SessionPlanCache,
        values: &[Datum],
        catalog: &SessionExtendedInfoSchema,
        current_database: &str,
        dirty_ids: &[i64],
        environment: &PreparedPlanCacheEnvironment,
        statement: &Stmt,
    ) -> Option<PlanCacheExecution> {
        self.bind_inner(
            hooks,
            cache,
            values,
            catalog,
            current_database,
            None,
            dirty_ids,
            environment,
            statement,
        )
        .ok()
        .flatten()
    }

    #[allow(clippy::too_many_arguments)]
    fn bind_inner(
        self: &Arc<Self>,
        hooks: &dyn crate::optimize::PlanningHooks,
        cache: &SessionPlanCache,
        values: &[Datum],
        catalog: &SessionExtendedInfoSchema,
        current_database: &str,
        ctx: Option<&StmtContext>,
        dirty_ids: &[i64],
        environment: &PreparedPlanCacheEnvironment,
        statement: &Stmt,
    ) -> Result<Option<PlanCacheExecution>, DriverError> {
        let query = matches!(self.statement, Stmt::Query(_));
        // A query's entry is keyed by `PlanCacheStmt.StmtDB`, the
        // PREPARE-time database its table names were pinned to, so a `USE`
        // between EXECUTEs keeps it; a non-prepared key names the current
        // database itself.
        if query && !matches!(statement, Stmt::Query(_)) {
            return Ok(None);
        }
        let parameter_count = self.parameter_count;
        let Some(found) = self.get_plan_from_plan_cache(
            cache,
            values,
            catalog,
            ctx,
            dirty_ids,
            environment,
            statement,
            |bound, ctx| {
                if query {
                    // Go `GetPlanFromPlanCache` enables the cache before
                    // `generateNewPlan` optimizes, so the LIKE fallback's
                    // `SetSkipPlanCache` over a parameter warns on this
                    // statement.
                    ctx.start_prepared_range_tracking();
                    let Stmt::Query(query) = bound else {
                        return Ok(None);
                    };
                    return cached_query_plan(
                        hooks,
                        &query.into_inner(),
                        catalog,
                        current_database,
                        ctx,
                        environment.plan_cacheability(parameter_count),
                    );
                }
                let planned = cached_dml_physical_plan(
                    hooks,
                    &bound,
                    catalog,
                    current_database,
                    ctx,
                    environment.plan_cacheability(parameter_count),
                )?;
                // Keep the marker-bearing statement beside the root just as
                // Go keeps PreparedAst and PlanCacheValue.Plan.
                Ok(planned
                    .map(|(physical, cacheable)| (CachedPlan::new(bound, physical), cacheable)))
            },
        )?
        else {
            return Ok(None);
        };
        Ok(Some(PlanCacheExecution {
            parameters: found.parameters,
            plan: Arc::clone(self),
            schema_version: found.schema_version,
            cache_hit: found.cache_hit,
            cached_plan: found.cached_plan,
            generation: found.generation,
            planning_warnings: tidb_goruntime::sync::Mutex::new(found.planning_warnings),
            reads_masked_column: found.reads_masked_column,
        }))
    }
}

impl PlanCacheExecution {
    /// Values owned by this execution, independent of later cache rebuilds.
    #[must_use]
    pub fn parameters(&self) -> Arc<[Datum]> {
        Arc::clone(&self.parameters)
    }

    /// Takes warnings produced by this execution's cache-miss planning once.
    /// See [`PlanFromCache::reads_masked_column`].
    #[must_use]
    pub fn reads_masked_column(&self) -> bool {
        self.reads_masked_column
    }

    pub fn take_planning_warnings(&self) -> Vec<tidb_context::SqlWarn> {
        std::mem::take(
            &mut *self
                .planning_warnings
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
    }

    /// The preprocessed statement's slot of this execution's entry.
    #[must_use]
    pub fn preprocessed(&self) -> Option<std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>> {
        self.cached_plan.lock().ok().map(|cached| cached.preprocessed())
    }

    /// Go `PlanCacheStmt.PointGet.ColumnInfos`' slot of this execution's
    /// entry.
    #[must_use]
    pub fn column_infos(&self) -> Option<std::sync::Arc<tidb_planner_core_operator_physicalop::ExecMemo>> {
        self.cached_plan.lock().ok().map(|cached| cached.column_infos())
    }

    /// The immutable statement whose schema identity gates this execution.
    #[must_use]
    pub fn plan(&self) -> &PlanCacheStmt {
        &self.plan
    }

    /// Whether this execute rebuilt an existing physical plan rather than
    /// generating the first plan for its schema and parameter-type key.
    #[must_use]
    pub const fn cache_hit(&self) -> bool {
        self.cache_hit
    }

    /// The schema identity used when the retained physical tree was built.
    /// The ordinary statement executor compares it with the catalog while
    /// holding the catalog guard and plans normally if a DDL moved it.
    #[must_use]
    pub const fn schema_version(&self) -> u64 {
        self.schema_version
    }

    /// Go `PlanCacheStmt.NormalizedPlan` / `PlanDigest` of the cached plan.
    #[must_use]
    pub fn plan_digest_cell(&self) -> Arc<std::sync::OnceLock<(String, String)>> {
        self.cached_plan
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .digest()
    }

    /// Runs a callback while the cache-owned root is pinned to the
    /// generation rebuilt for this execution. The callback is the ordinary
    /// session statement funnel; this type does not own another executor.
    pub fn with_plan<R>(
        &self,
        callback: impl FnOnce(&Stmt, &mut std::sync::Arc<tidb_planner_core_operator_physicalop::PhysicalPlan>) -> R,
    ) -> Option<R> {
        let mut cached = self.cached_plan.lock().ok()?;
        let (statement, physical) = cached.execution_mut(self.generation)?;
        Some(callback(statement, physical))
    }
}

/// Go `GeneratePlanCacheStmtWithAST` for a prepared query.
#[must_use]
pub fn build_prepared_select_plan(
    stmt: &Stmt,
    parameter_count: usize,
    _catalog: &SessionExtendedInfoSchema,
    current_database: &str,
    _ctx: &StmtContext,
) -> Option<PlanCacheStmt> {
    let Stmt::Query(query) = stmt else {
        return None;
    };
    if parsed_parameter_count(stmt) != parameter_count {
        return None;
    }
    let mut table_names = Vec::new();
    collect_prepared_table_names(query, current_database, &mut table_names);
    Some(crate::plan_cache_utils::generate_plan_cache_stmt_with_ast(
        stmt,
        parameter_count,
        current_database,
        table_names,
    ))
}

/// Go `GeneratePlanCacheStmtWithAST` for a prepared INSERT, UPDATE or
/// DELETE: the session cacheability checker owns admission before this.
///
/// # Errors
///
/// None today; kept for the statement builders that may refuse.
pub fn build_prepared_dml_plan(
    statement: &Stmt,
    parameter_count: usize,
    _catalog: &SessionExtendedInfoSchema,
    current_db: &str,
) -> Result<Option<PlanCacheStmt>, DriverError> {
    if parsed_parameter_count(statement) != parameter_count
        || !matches!(statement, Stmt::Dml(dml) if prepared_dml_kind(dml))
    {
        return Ok(None);
    }
    let table_names = prepared_dml_table_names(statement, current_db);
    Ok(Some(
        crate::plan_cache_utils::generate_plan_cache_stmt_with_ast(
            statement,
            parameter_count,
            current_db,
            table_names,
        ),
    ))
}

/// A plan-cache miss whose plan the optimizer refused: Go `generateNewPlan`'s
/// error, with the warnings the optimizer left on the statement before it.
#[derive(Debug, Clone)]
pub struct GenerateNewPlanError {
    /// The optimizer's error.
    pub error: DriverError,
    /// The warnings it left before failing.
    pub warnings: Vec<tidb_context::SqlWarn>,
}
