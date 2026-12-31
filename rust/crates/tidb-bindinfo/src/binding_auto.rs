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

//! Go `pkg/bindinfo/binding_auto.go`: `EXPLAIN EXPLORE <SQL>`'s historical
//! and generated plan candidates, scored and recommended.

use tidb_ast::Stmt;
use tidb_datatype::Datum;
use tidb_driver_error::DriverError;
use tidb_log::{Field, Value};
use tidb_sqlescape::SqlArg;

use crate::binding::Binding;
use crate::binding_handle::{BindingHandle, BindingSessionContext, BindingSessionPool};
use crate::binding_plan_evolution::{LlmBasedPlanPerfPredictor, PlanPerfPredictor, RuleBasedPlanPerfPredictor};
use crate::binding_utils::{binding_logger, call_with_sctx, exec_rows, with_current_db, without_plan_baselines};

/// Go `BindingPlanInfo`: a binding with the execution info of its plan,
/// one row of `EXPLAIN EXPLORE`.
#[derive(Clone, Debug, Default)]
pub struct BindingPlanInfo {
    /// Go's embedded `*Binding`.
    pub binding: Binding,
    /// Go `Plan`, from the statement stats.
    pub plan: String,
    /// Go `AvgLatency`.
    pub avg_latency: f64,
    /// Go `ExecTimes`.
    pub exec_times: i64,
    /// Go `AvgScanRows`.
    pub avg_scan_rows: f64,
    /// Go `AvgReturnedRows`.
    pub avg_returned_rows: f64,
    /// Go `LatencyPerReturnRow`.
    pub latency_per_return_row: f64,
    /// Go `ScanRowsPerReturnRow`.
    pub scan_rows_per_return_row: f64,
    /// Go `Recommend`.
    pub recommend: String,
    /// Go `Reason`.
    pub reason: String,
}

/// Go `ExplorePrivilegeChecker`: checks a target statement, whose
/// unqualified names are of the given database, in the caller's session.
pub type ExplorePrivilegeChecker<'a> = &'a mut dyn FnMut(&Stmt, &str) -> Result<(), DriverError>;

impl BindingHandle {
    /// Go `bindingAuto.ExplorePlansForSQL`: the historical plan candidates,
    /// the generated ones (run when `analyze`), all scored and the best
    /// recommended. `redact_log` is the caller's `tidb_redact_log`.
    ///
    /// # Errors
    ///
    /// The SQL does not normalize, `check` refuses it, or a candidate's plan
    /// or run fails.
    pub fn explore_plans_for_sql(
        &self,
        current_db: &str,
        charset: &str,
        collation: &str,
        sql_or_digest: &str,
        analyze: bool,
        redact_log: &str,
        check: ExplorePrivilegeChecker<'_>,
    ) -> Result<Vec<BindingPlanInfo>, DriverError> {
        let s_pool = &**self.s_pool();
        // A 64-byte string without spaces is a digest.
        let sql_or_digest = sql_or_digest.trim();
        let by_digest = sql_or_digest.len() == 64 && !sql_or_digest.contains(' ');
        let mut plan_candidates =
            get_binding_plan_info(s_pool, current_db, sql_or_digest, by_digest, charset, collation, check)?;
        if !by_digest {
            let mut generated_plans = crate::binding_plan_generation::generate(
                s_pool,
                current_db,
                sql_or_digest,
                charset,
                collation,
                redact_log,
            )?;
            if analyze {
                run_to_get_exec_info(s_pool, &mut generated_plans)?;
            }
            plan_candidates.extend(generated_plans);
        }
        if !fill_recommendation(&mut plan_candidates, &RuleBasedPlanPerfPredictor, "rule-based")? {
            fill_recommendation(&mut plan_candidates, &LlmBasedPlanPerfPredictor, "LLM")?;
        }
        Ok(plan_candidates)
    }
}

/// Go `runToGetExecInfo`: runs the plans without execution info.
fn run_to_get_exec_info(s_pool: &BindingSessionPool, plans: &mut [BindingPlanInfo]) -> Result<(), DriverError> {
    for plan in plans {
        if plan.exec_times > 0 {
            continue; // execution info already present
        }
        call_with_sctx(s_pool, false, |sctx| {
            // Go `GetTotalCostDuration`: the statement's time since it started.
            let start = std::time::Instant::now();
            let rows = with_current_db(sctx, &plan.binding.db, || {
                without_plan_baselines(sctx, || exec_rows(sctx, &plan.binding.bind_sql, &[]))
            })?;
            plan.exec_times = 1;
            plan.avg_latency = start.elapsed().as_nanos() as f64;
            plan.avg_scan_rows = sctx.processed_keys() as f64;
            plan.avg_returned_rows = rows.len() as f64;
            if plan.avg_returned_rows > 0.0 {
                plan.latency_per_return_row = plan.avg_latency / plan.avg_returned_rows;
                plan.scan_rows_per_return_row = plan.avg_scan_rows / plan.avg_returned_rows;
            }
            Ok(())
        })?;
    }
    Ok(())
}

/// Go `getBindingPlanInfo`: the bindings of the SQL (or its digest) with the
/// execution info of their plans.
fn get_binding_plan_info(
    s_pool: &BindingSessionPool,
    current_db: &str,
    sql_or_digest: &str,
    by_digest: bool,
    charset: &str,
    collation: &str,
    check: ExplorePrivilegeChecker<'_>,
) -> Result<Vec<BindingPlanInfo>, DriverError> {
    let parse = |sql: &str, charset: &str, collation: &str| {
        tidb_parser::parse_with_sql_mode_and_connection(sql, tidb_mysql::ModeNone, charset, collation)
    };
    let (where_cond, value) = if by_digest {
        ("where sql_digest = %?", sql_or_digest.to_owned())
    } else {
        let stmt = parse(sql_or_digest, charset, collation).map_err(|error| {
            DriverError::Mysql(tidb_terror::MysqlError::unknown(format!(
                "failed to normalize the SQL: {}",
                error.compatibility_message(sql_or_digest)
            )))
        })?;
        // Go `NormalizeStmtForBinding` skips the EXPLAIN and answers no text
        // for any other kind of statement.
        let target = match &stmt {
            Stmt::Admin(admin) => match admin.as_ref() {
                tidb_ast::AdminStmt::Explain(explain) => explain.statement(),
                _ => None,
            },
            stmt => Some(stmt),
        }
        .filter(|target| match target {
            Stmt::Query(_) => true,
            Stmt::Dml(dml) => matches!(
                dml.as_ref(),
                tidb_ast::DmlStmt::Insert(_) | tidb_ast::DmlStmt::Update(_) | tidb_ast::DmlStmt::Delete(_)
            ),
            _ => false,
        })
        .ok_or_else(|| {
            DriverError::Mysql(tidb_terror::MysqlError::unknown("unsupported EXPLAIN EXPLORE target".to_owned()))
        })?;
        let db = crate::binding::get_default_db(target, current_db);
        let (normalized, _) = crate::binding::normalize_stmt_for_binding(target, &db);
        // Check once before reading history or exploring any hints in the pool.
        check(target, current_db)?;
        ("where original_sql = %?", normalized)
    };
    // Only the stored binding identifies the target of a digest lookup.
    let mut check_binding = |binding: &Binding| {
        let stmt = parse(&binding.bind_sql, &binding.charset, &binding.collation).map_err(|error| {
            DriverError::Mysql(tidb_terror::MysqlError::unknown(error.compatibility_message(&binding.bind_sql)))
        })?;
        check(&stmt, &binding.db)
    };
    let bindings = crate::binding_utils::read_bindings_from_storage(
        s_pool,
        if by_digest { Some(&mut check_binding) } else { None },
        where_cond,
        &[SqlArg::from(value.as_str())],
    )?;

    // Plan info from information_schema.tidb_statements_stats.
    let mut binding_plans = Vec::with_capacity(bindings.len());
    for mut binding in bindings {
        if binding.status == crate::binding::STATUS_DELETED {
            continue;
        }
        if binding.plan_digest.is_empty() {
            let plan_digest = call_with_sctx(s_pool, false, |sctx| {
                Ok(get_binding_plan_digest(sctx, &binding.db, &binding.bind_sql))
            });
            match plan_digest {
                Ok(plan_digest) => binding.plan_digest = plan_digest,
                Err(error) => {
                    binding_logger().error(
                        "get plan digest failed",
                        &[Field::new("bind_sql", Value::Str(binding.bind_sql)), tidb_logutil::zap_error(error)],
                    );
                    continue;
                }
            }
        }
        let p_info = match get_plan_exec_info(s_pool, &binding.plan_digest) {
            Ok(p_info) => p_info,
            Err(error) => {
                binding_logger().error(
                    "get plan execution info failed",
                    &[Field::new("plan_digest", Value::Str(binding.plan_digest)), tidb_logutil::zap_error(error)],
                );
                continue;
            }
        };
        let mut auto_binding = BindingPlanInfo {
            binding,
            ..BindingPlanInfo::default()
        };
        // The info can be missing when the statement stats are incomplete.
        if let Some(p_info) = p_info.filter(|info| info.exec_count > 0) {
            auto_binding.plan = p_info.plan;
            auto_binding.exec_times = p_info.exec_count;
            auto_binding.avg_latency = p_info.total_time as f64 / p_info.exec_count as f64;
            auto_binding.avg_scan_rows = p_info.processed_keys as f64 / p_info.exec_count as f64;
            auto_binding.avg_returned_rows = p_info.result_rows as f64 / p_info.exec_count as f64;
            if auto_binding.avg_returned_rows > 0.0 {
                auto_binding.latency_per_return_row = auto_binding.avg_latency / auto_binding.avg_returned_rows;
                auto_binding.scan_rows_per_return_row = auto_binding.avg_scan_rows / auto_binding.avg_returned_rows;
            }
        }
        binding_plans.push(auto_binding);
    }
    Ok(binding_plans)
}

/// Go `getBindingPlanDigest` (`utils.go`): the best effort at a binding's
/// plan digest, empty when its SQL does not parse or plan.
fn get_binding_plan_digest(sctx: &dyn BindingSessionContext, schema: &str, binding_sql: &str) -> String {
    let calculate = || match tidb_parser::parse(binding_sql) {
        // A '?' (`create binding using select a from t where a=?`) could
        // make the plan digest wrong.
        Ok(stmt) if !crate::binding_plan_generation::has_param(&stmt) => {
            sctx.calculate_plan_digest(&stmt).unwrap_or_default()
        }
        _ => String::new(),
    };
    with_current_db(sctx, schema, || {
        without_plan_baselines(sctx, || {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(calculate)).unwrap_or_else(|panic| {
                binding_logger().error(
                    "panic when filling plan digest for binding",
                    &[
                        Field::new("binding_sql", Value::Str(binding_sql.to_owned())),
                        tidb_logutil::panic_field("panic", &*panic),
                    ],
                );
                String::new()
            })
        })
    })
}

/// Go `fillRecommendation`: marks the first best-scoring plan; true when one
/// was recommended.
fn fill_recommendation(
    plans: &mut [BindingPlanInfo],
    predictor: &dyn PlanPerfPredictor,
    name: &str,
) -> Result<bool, DriverError> {
    if plans.is_empty() {
        return Ok(false);
    }
    let (scores, explanations) = predictor.perf_predicate(plans)?;
    let max_score = scores.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    if max_score == 0.0 {
        return Ok(false);
    }
    let mut recommended = false;
    for (i, plan) in plans.iter_mut().enumerate() {
        if scores[i] == max_score && !recommended {
            plan.recommend = format!("YES (from {name})");
            plan.reason = explanations[i].clone();
            recommended = true;
        } else {
            plan.recommend = "NO".to_owned();
        }
    }
    Ok(recommended)
}

/// Go `planExecInfo`.
struct PlanExecInfo {
    plan: String,
    result_rows: i64,
    exec_count: i64,
    processed_keys: i64,
    total_time: i64,
}

/// Go `getPlanExecInfo`: the plan's summed execution info from the
/// statement stats.
fn get_plan_exec_info(s_pool: &BindingSessionPool, plan_digest: &str) -> Result<Option<PlanExecInfo>, DriverError> {
    if plan_digest.is_empty() {
        return Ok(None);
    }
    // Tests need not read the cluster table.
    let stmt_stats_table = if tidb_intest::in_test() {
        "information_schema.tidb_statements_stats"
    } else {
        "information_schema.cluster_tidb_statements_stats"
    };
    let stmt_query = format!(
        "select cast(sum(result_rows) as signed), cast(sum(exec_count) as signed),\n       \
         cast(sum(processed_keys) as signed), cast(sum(total_time) as signed), any_value(plan)\n       \
         from {stmt_stats_table} where plan_digest = '{plan_digest}'"
    );
    let rows = call_with_sctx(s_pool, false, |sctx| exec_rows(sctx, &stmt_query, &[]))?;
    let Some(row) = rows.first().filter(|row| !row.first().is_none_or(Datum::is_null)) else {
        return Ok(None);
    };
    let int = |index: usize| row.get(index).map_or(0, Datum::get_int64);
    Ok(Some(PlanExecInfo {
        result_rows: int(0),
        exec_count: int(1),
        processed_keys: int(2),
        total_time: int(3),
        plan: row
            .get(4)
            .and_then(Datum::text)
            .unwrap_or_default(),
    }))
}

/// Go `IsSimplePointPlan`: whether the plan has only Point_Get,
/// Batch_Point_Get, Selection and Projection operators.
#[must_use]
pub fn is_simple_point_plan(plan: &str) -> bool {
    let mut empty = true;
    for line in plan.split('\n') {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        empty = false;
        let operator_name = line.split(' ').next().unwrap_or_default();
        if operator_name == "id" // the first line with column names
            || operator_name.contains("Point_Get")
            || operator_name.contains("Batch_Point_Get")
            || operator_name.contains("Selection")
            || operator_name.contains("Projection")
        {
            continue;
        }
        return false;
    }
    !empty
}

/// Go `binding_auto_test.go`'s `TestIsSimplePointPlan`.
#[cfg(test)]
mod tests {
    use super::is_simple_point_plan;

    #[test]
    fn test_is_simple_point_plan() {
        assert!(is_simple_point_plan("       id  task    estRows operator info  actRows execution info  memory          disk
        Projection_4    root    1       plus(test.t.a, 1)->Column#3     0       time:173µs, open:24.9µs, close:8.92µs, loops:1, Concurrency:OFF                         380 Bytes       N/A
        └─Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A"));
        assert!(is_simple_point_plan("       id  task    estRows operator info  actRows execution info  memory          disk
        Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A"));
        assert!(is_simple_point_plan("Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A"));
        assert!(is_simple_point_plan("id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        Projection_4            root    3.00    plus(test.t.a, 1)->Column#3                             0       time:218.3µs, open:14.5µs, close:9.79µs, loops:1, Concurrency:OFF                                                                 145 Bytes       N/A
        └─Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   "));
        assert!(is_simple_point_plan("id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   "));
        assert!(is_simple_point_plan("id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        Selection ....
        └─Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   "));

        assert!(!is_simple_point_plan("       id                      task            estRows operator info                           actRows execution info memory          disk
        TableReader_5           root            10000   data:TableFullScan_4                    0       time:456.3µs, open:141µs, close:6.79µs, loops:1, cop_task: {num: 1, max: 241.3µs, proc_keys: 0, copr_cache_hit_ratio: 0.00, build_task_duration: 91.5µs, max_distsql_concurrency: 1}, rpc_info:{Cop:{num_rpc:1, total_time:203.9µs}}      182 Bytes       N/A
        └─TableFullScan_4       cop[tikv]       10000   table:t, keep order:false, stats:pseudo 0       tikv_task:{time:155.2µs, loops:0}                                                                                                                                                                                                         N/A             N/A "));
        assert!(!is_simple_point_plan("id                      task    estRows operator info                                           actRows execution info                                                                                                                    memory          disk
        HashAgg            root    3.00    plus(test.t.a, 1)->Column#3                             0       time:218.3µs, open:14.5µs, close:9.79µs, loops:1, Concurrency:OFF                                                                 145 Bytes       N/A
        └─Batch_Point_Get_5     root    3.00    table:t, handle:[1 2 3], keep order:false, desc:false   0       time:201.1µs, open:3.83µs, close:6.46µs, loops:1, BatchGet:{num_rpc:2, total_time:65.7µs}, rpc_errors:{epoch_not_match:1} N/A             N/A   "));
        assert!(!is_simple_point_plan("       id  task    estRows operator info  actRows execution info  memory          disk
        HashJoin    root    1       plus(test.t.a, 1)->Column#3     0       time:173µs, open:24.9µs, close:8.92µs, loops:1, Concurrency:OFF                         380 Bytes       N/A
        └─Point_Get_5   root    1       table:t, handle:2               0       time:143.2µs, open:1.71µs, close:5.92µs, loops:1, Get:{num_rpc:1, total_time:40µs}      N/A             N/A"));
        assert!(!is_simple_point_plan(""));
        assert!(!is_simple_point_plan("  \\n   "));
    }
}
