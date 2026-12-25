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

//! Go `statement_ru_reporting_test.go`'s `TestStatementRUFullReportFreeze`
//! and `statement_ru_calculator_test.go`'s
//! `TestStatementRUUsesInitializedFormula`.

use super::*;
use crate::statement_ru_calculator::set_statement_ru_formula_calculator;
use crate::statement_ru_result::{
    new_statement_ru_calculator, publish_statement_ru_finalized_snapshot, StatementRuCalculationSetup,
};
use std::sync::Arc;
use tidb_metrics::ru_v2 as labels;

/// Go `useStatementRUFormula`: the formula until the guard drops.
pub(crate) struct FormulaGuard(Option<Arc<tidb_resourcegroup_ruv2::CompiledFormula>>);

pub(crate) fn use_statement_ru_formula(tidb: &str, tikv: &str, tiflash: &str) -> FormulaGuard {
    let compiled =
        tidb_resourcegroup_ruv2::compile_formula(tidb, tikv, tiflash, "tidbRU + tikvRU + tiflashRU").unwrap();
    FormulaGuard(set_statement_ru_formula_calculator(Some(Arc::new(compiled))))
}

impl Drop for FormulaGuard {
    fn drop(&mut self) {
        set_statement_ru_formula_calculator(self.0.take());
    }
}

/// Go `recordOperatorUnits`.
fn record_operator_units(calculator: &mut StatementRuCalculator, engine: StatementRuEngine, units: StmtUnits) {
    let compute = &mut calculator.compute[engine as usize];
    compute.expr = compute.expr.add(units.expr);
    compute.cpu_work += units.cpu_work;
    compute.hash_state_rows += units.hash_state_rows;
    compute.operator_num += units.operator_num;
}

// Go TestStatementRUFullReportFreeze: the published counters by engine,
// operator class and unit, and the "expression formula by engine" case.
#[test]
fn test_statement_ru_full_report_freeze() {
    let setup = StatementRuCalculationSetup { full_report: true, frontend_compile_bytes: 11.0 };
    let mut calculator = new_statement_ru_calculator(setup);
    let local = StmtUnits {
        cpu_work: 2.0,
        hash_state_rows: 3.0,
        join_output_rows: 5.0,
        operator_num: 7.0,
        expr: ExprUnits { like: 1.0, hash: 1.0, ..ExprUnits::default() },
        ..StmtUnits::default()
    };
    let remote = StmtUnits {
        cpu_work: 13.0,
        hash_state_rows: 17.0,
        operator_num: 19.0,
        scan_bytes: 23.0,
        net_bytes: 29.0,
        expr: ExprUnits { json: 2.0, regexp: 3.0, ..ExprUnits::default() },
        ..StmtUnits::default()
    };
    for (engine, units) in [(StatementRuEngine::TiDb, local), (StatementRuEngine::TiKv, remote)] {
        calculator.units = calculator.units.add(units);
        record_operator_units(&mut calculator, engine, units);
        calculator.report.as_mut().unwrap().add_operator(engine, StatementRuOperator::HashAgg, units);
    }
    calculator.units.write_statement = 1.0;
    calculator.units.write_keys = 31.0;
    calculator.units.write_bytes = 37.0;
    let (first, ok) = calculator.clone().finalize();
    assert!(ok);
    // Go `requireStatementRUReportConservation`: the report's units add up to
    // the statement's.
    let reported = first.report.as_ref().unwrap().entries().iter().fold(StmtUnits::default(), |sum, e| sum.add(e.units));
    assert_eq!(reported, first.units);

    let checks = [
        ("tidb", "hash_agg", labels::LBL_RUV2_UNIT_CPU_WORK, 2.0),
        ("tidb", "hash_agg", labels::LBL_RUV2_UNIT_EXPR_LIKE, 1.0),
        ("tidb", "hash_agg", labels::LBL_RUV2_UNIT_EXPR_HASH, 1.0),
        ("tikv", "hash_agg", labels::LBL_RUV2_UNIT_EXPR_JSON, 2.0),
        ("tikv", "hash_agg", labels::LBL_RUV2_UNIT_EXPR_REGEXP, 3.0),
        ("tikv", "hash_agg", labels::LBL_RUV2_UNIT_SCAN_BYTES, 23.0),
        ("tikv", "hash_agg", labels::LBL_RUV2_UNIT_NET_BYTES, 29.0),
        ("tidb", "sql_frontend", labels::LBL_RUV2_UNIT_FRONTEND_COMPILE_BYTES, 11.0),
        ("tidb", "hash_agg", labels::LBL_RUV2_UNIT_HASH_STATE_ROWS, 3.0),
        ("tidb", "hash_agg", labels::LBL_RUV2_UNIT_JOIN_OUTPUT_ROWS, 5.0),
        ("tidb", "write", labels::LBL_RUV2_UNIT_WRITE_STATEMENT, 1.0),
        ("tidb", "hash_agg", labels::LBL_RUV2_UNIT_OPERATOR_NUM, 7.0),
        ("tikv", "kv_write", labels::LBL_RUV2_UNIT_WRITE_KEYS, 31.0),
        ("tikv", "kv_write", labels::LBL_RUV2_UNIT_WRITE_BYTES, 37.0),
    ];
    let read = || checks.map(|(engine, op, unit, _)| labels::RUV2_UNIT.with_label_values(&[engine, op, unit]).get());
    let before = read();
    publish_statement_ru_finalized_snapshot(None, 1, &first);
    for ((after, before), (engine, op, unit, want)) in read().into_iter().zip(before).zip(checks) {
        assert!((after - before - want).abs() < 1e-9, "{engine} {op} {unit}: {before} -> {after}");
    }

    // The same input has exactly the same result without the full report.
    calculator.report = None;
    let (result_only, ok) = calculator.clone().finalize();
    assert!(ok && result_only.report.is_none());
    assert_eq!((result_only.result, result_only.engine_ru), (first.result, first.engine_ru));

    let engine = "2 * expr_like + 3 * expr_json + 5 * expr_regexp + 7 * expr_hash";
    let _formula = use_statement_ru_formula(engine, engine, engine);
    let (priced, ok) = calculator.finalize();
    assert!(ok);
    assert_eq!(priced.engine_ru, StatementRuEngineResult { tidb: 9.0, tikv: 21.0, tiflash: 0.0 });
    assert_eq!(priced.result.total_ru, 30.0);
}

// Go TestStatementRUUsesInitializedFormula.
#[test]
fn test_statement_ru_uses_initialized_formula() {
    let mut calculator = StatementRuCalculator {
        units: StmtUnits { cpu_work: 5.0, scan_bytes: 9.0, ..StmtUnits::default() },
        ..StatementRuCalculator::default()
    };
    calculator.compute[StatementRuEngine::TiDb as usize].cpu_work = 2.0;
    calculator.compute[StatementRuEngine::TiFlash as usize].cpu_work = 3.0;
    calculator.compute[StatementRuEngine::TiFlash as usize].scan_bytes = 5.0;
    let _formula = use_statement_ru_formula("cpuwork * 2", "scanbyte * 3", "(cpuwork + scanbyte) * 10");
    let (finalized, ok) = calculator.clone().finalize();
    assert!(ok);
    assert_eq!(finalized.engine_ru, StatementRuEngineResult { tidb: 4.0, tikv: 12.0, tiflash: 80.0 });
    assert_eq!(finalized.result.total_ru, 96.0);

    let _formula = use_statement_ru_formula("frontendcompilebyte", "operatornum * 3", "operatornum * 7");
    let plan = crate::statement_ru_result::tests::table_reader(1, 2);
    let flat = tidb_planner::flat_plan::flatten_physical_plan(&plan, false, &[]);
    let coll = tidb_execdetails::runtime_stats::RuntimeStatsColl::new(None);
    let walk = || {
        crate::statement_ru_plan_walk::calculate_statement_ru_with_operators(
            &flat,
            Default::default(),
            Some(&coll),
            None,
            Default::default(),
            StatementRuCalculationSetup { frontend_compile_bytes: 2.0, full_report: false },
            true,
        )
    };
    let (result, operators, ok) = walk();
    assert!(ok);
    assert_eq!(result.engine_ru, StatementRuEngineResult { tidb: 2.0, tikv: 3.0, tiflash: 0.0 });
    assert_eq!(result.result.total_ru, 5.0);
    let operators = operators.unwrap();
    assert_eq!((operators.main[0].self_ru, operators.main[0].cum_ru), (2.0, 5.0));

    set_statement_ru_formula_calculator(None);
    assert!(!calculator.finalize().1);
    assert!(!walk().2);
}
