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

//! Go `pkg/executor/statement_ru_calculator.go`: the statement RU formulas
//! the server compiled at startup.

use std::sync::Arc;

use arc_swap::ArcSwapOption;
use tidb_resourcegroup_ruv2::CompiledFormula;

/// Go `StatementRUFormulaCalculator`. It must be set during startup, before
/// statement execution begins; without one no statement RU is calculated.
#[cfg(not(test))]
static STATEMENT_RU_FORMULA_CALCULATOR: ArcSwapOption<CompiledFormula> = ArcSwapOption::const_empty();

/// Go `statement_ru_calculator_test.go`'s `init`: tests stand in for the
/// startup initialization with the default statement weights, TiFlash
/// counting ten times.
#[cfg(test)]
static STATEMENT_RU_FORMULA_CALCULATOR: std::sync::LazyLock<ArcSwapOption<CompiledFormula>> =
    std::sync::LazyLock::new(|| ArcSwapOption::from(Some(Arc::new(weights_formula_for_test()))));

/// Replaces Go's `StatementRUFormulaCalculator`, answering the previous one.
pub fn set_statement_ru_formula_calculator(calculator: Option<Arc<CompiledFormula>>) -> Option<Arc<CompiledFormula>> {
    STATEMENT_RU_FORMULA_CALCULATOR.swap(calculator)
}

/// Go `StatementRUFormulaCalculator`, for one calculation.
pub(crate) fn statement_ru_formula_calculator() -> arc_swap::Guard<Option<Arc<CompiledFormula>>> {
    STATEMENT_RU_FORMULA_CALCULATOR.load()
}

#[cfg(test)]
fn weights_formula_for_test() -> CompiledFormula {
    const UNITS: &str = "(cpuwork + scanbyte + netbyte + frontendcompilebyte + hashstaterow + joinoutputrow \
                         + writestatement + operatornum + writekey + writebyte)";
    tidb_resourcegroup_ruv2::compile_formula(
        UNITS,
        UNITS,
        &format!("{UNITS} * 10"),
        "tidbRU + tikvRU + tiflashRU",
    )
    .expect("the test formula compiles")
}
