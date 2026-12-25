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

//! Go `pkg/resourcegroup/ruv2/formula.go`: the statement RU formulas,
//! compiled once at startup and evaluated without allocating.

use crate::formula_parser::{parse_expr, BinaryOp, Expr, ParseError, UnaryOp};
use crate::StmtUnits;

/// Go `StatementUnits`: the raw work attributed to each execution engine.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StatementUnits {
    /// Go `TiDB`.
    pub tidb: StmtUnits,
    /// Go `TiKV`.
    pub tikv: StmtUnits,
    /// Go `TiFlash`.
    pub tiflash: StmtUnits,
}

impl StatementUnits {
    /// Go `StatementUnits.Add`: the engine-by-engine sum.
    #[must_use]
    pub fn add(self, other: StatementUnits) -> StatementUnits {
        StatementUnits {
            tidb: self.tidb.add(other.tidb),
            tikv: self.tikv.add(other.tikv),
            tiflash: self.tiflash.add(other.tiflash),
        }
    }

    /// Go `StatementUnits.Sub`: the engine-by-engine difference.
    #[must_use]
    pub fn sub(self, other: StatementUnits) -> StatementUnits {
        StatementUnits {
            tidb: self.tidb.sub(other.tidb),
            tikv: self.tikv.sub(other.tikv),
            tiflash: self.tiflash.sub(other.tiflash),
        }
    }
}

/// Go `MaxRUFormulaBytes`: the size limit of a formula configuration.
pub const MAX_RU_FORMULA_BYTES: usize = 16 * 1024;
/// Go `MaxRUFormulaDepth`: the limit of expression nesting.
pub const MAX_RU_FORMULA_DEPTH: usize = 128;

/// The statement's RU by engine, and its total (Go `Calculate`'s results).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct StatementRu {
    /// Go `tidbRU`.
    pub tidb: f64,
    /// Go `tikvRU`.
    pub tikv: f64,
    /// Go `tiflashRU`.
    pub tiflash: f64,
    /// Go `totalRU`.
    pub total: f64,
}

/// Go `CompiledFormula`: an immutable statement RU calculator.
#[derive(Clone, Debug)]
pub struct CompiledFormula {
    tidb: RuFormulaExpr,
    tikv: RuFormulaExpr,
    tiflash: RuFormulaExpr,
    total: RuFormulaExpr,
}

/// Go `CompileFormula`: compiles the TiDB, TiKV, TiFlash and total
/// expressions. Engine formulas use raw unit names; the total can use the
/// summed raw units and the three engine results. Expressions support `+`,
/// `-`, `*` and parentheses.
///
/// # Errors
/// The first formula that is not such an expression, in Go's message.
pub fn compile_formula(tidb: &str, tikv: &str, tiflash: &str, total: &str) -> Result<CompiledFormula, String> {
    if tidb.len() + tikv.len() + tiflash.len() + total.len() > MAX_RU_FORMULA_BYTES {
        return Err(format!("RU formula exceeds {MAX_RU_FORMULA_BYTES} bytes"));
    }
    let compile = |name: &str, expression: &str, total: bool| {
        if expression.contains("//") || expression.contains("/*") {
            return Err(format!("invalid {name} expression: comments are not supported"));
        }
        match parse_expr(expression) {
            Ok(parsed) => compile_ru_formula_expr(&parsed, total, 0),
            Err(ParseError::Syntax) => return Err(format!("invalid {name} expression")),
            Err(ParseError::TooDeep) => Err(TOO_DEEP),
        }
        .map_err(|error| format!("invalid {name} expression: {error}"))
    };
    Ok(CompiledFormula {
        tidb: compile("tidbRU", tidb, false)?,
        tikv: compile("tikvRU", tikv, false)?,
        tiflash: compile("tiflashRU", tiflash, false)?,
        total: compile("totalRU", total, true)?,
    })
}

/// Go `ruFormulaExpr`: an immutable tree of validated operations.
#[derive(Clone, Debug)]
enum RuFormulaExpr {
    Value(f64),
    Variable(usize),
    Plus(Box<RuFormulaExpr>),
    Minus(Box<RuFormulaExpr>),
    Binary(FormulaOp, Box<(RuFormulaExpr, RuFormulaExpr)>),
}

#[derive(Clone, Copy, Debug)]
enum FormulaOp {
    Add,
    Sub,
    Mul,
}

const TOO_DEEP: &str = "expression exceeds maximum depth";

/// Go `compileRUFormulaExpr`.
fn compile_ru_formula_expr(expression: &Expr<'_>, total: bool, depth: usize) -> Result<RuFormulaExpr, &'static str> {
    if depth >= MAX_RU_FORMULA_DEPTH {
        return Err(TOO_DEEP);
    }
    match expression {
        Expr::Paren(inner) => compile_ru_formula_expr(inner, total, depth + 1),
        Expr::Number(literal) => match tidb_goruntime::go_strconv::parse_float64(literal) {
            Ok(value) if value.is_finite() => Ok(RuFormulaExpr::Value(value)),
            _ => Err("invalid numeric literal"),
        },
        Expr::OtherLiteral => Err("unsupported literal"),
        Expr::Ident(name) => ru_formula_variable(name, total).map(RuFormulaExpr::Variable).ok_or("unknown variable"),
        Expr::Unary(op, operand) => {
            let build = match op {
                UnaryOp::Add => RuFormulaExpr::Plus,
                UnaryOp::Sub => RuFormulaExpr::Minus,
                UnaryOp::Other => return Err("unsupported unary operator"),
            };
            Ok(build(Box::new(compile_ru_formula_expr(operand, total, depth + 1)?)))
        }
        Expr::Binary(op, operands) => {
            let op = match op {
                BinaryOp::Add => FormulaOp::Add,
                BinaryOp::Sub => FormulaOp::Sub,
                BinaryOp::Mul => FormulaOp::Mul,
                BinaryOp::Other => return Err("unsupported binary operator"),
            };
            let left = compile_ru_formula_expr(&operands.0, total, depth + 1)?;
            let right = compile_ru_formula_expr(&operands.1, total, depth + 1)?;
            Ok(RuFormulaExpr::Binary(op, Box::new((left, right))))
        }
        Expr::Other => Err("unsupported expression"),
    }
}

/// Go `ruFormulaVariable`: a formula's name for a [`StmtUnits`] field, or
/// for an engine's result in the total formula, as its value's index.
fn ru_formula_variable(name: &str, total: bool) -> Option<usize> {
    if total {
        return match name {
            "tidbRU" => Some(0),
            "tikvRU" => Some(1),
            "tiflashRU" => Some(2),
            _ => ru_formula_variable(name, false).map(|index| index + ENGINE_RESULT_COUNT),
        };
    }
    Some(match name {
        "cpu_work" | "cpuwork" => 0,
        "scan_bytes" | "scanbyte" => 1,
        "net_bytes" | "netbyte" => 2,
        "cross_az_net_bytes" | "crossaznetbyte" => 3,
        "frontend_compile_bytes" | "frontendcompilebyte" => 4,
        "hash_state_rows" | "hashstaterow" => 5,
        "join_output_rows" | "joinoutputrow" => 6,
        "write_statement" | "writestatement" => 7,
        "operator_num" | "operatornum" => 8,
        "write_keys" | "writekey" => 9,
        "write_bytes" | "writebyte" => 10,
        "expr_like" | "exprlike" => 11,
        "expr_json" | "exprjson" => 12,
        "expr_regexp" | "exprregexp" => 13,
        "expr_hash" | "exprhash" => 14,
        _ => return None,
    })
}

/// `tidbRU`, `tikvRU` and `tiflashRU`, ahead of the raw units in the total
/// formula's values.
const ENGINE_RESULT_COUNT: usize = 3;
/// Go `ruFormulaUnitCount`.
const RU_FORMULA_UNIT_COUNT: usize = 15;

/// Go `ruFormulaValues`, in [`ru_formula_variable`]'s order.
fn ru_formula_values(units: &StmtUnits) -> [f64; RU_FORMULA_UNIT_COUNT] {
    [
        units.cpu_work,
        units.scan_bytes,
        units.net_bytes,
        units.cross_az_net_bytes,
        units.frontend_compile_bytes,
        units.hash_state_rows,
        units.join_output_rows,
        units.write_statement,
        units.operator_num,
        units.write_keys,
        units.write_bytes,
        units.expr.like,
        units.expr.json,
        units.expr.regexp,
        units.expr.hash,
    ]
}

impl RuFormulaExpr {
    /// Go `ruFormulaExpr.eval`.
    fn eval(&self, values: &[f64]) -> Result<f64, &'static str> {
        let result = match self {
            Self::Value(value) => return Ok(*value),
            Self::Variable(index) => {
                let value = values[*index];
                return if value.is_finite() { Ok(value) } else { Err("non-finite formula variable") };
            }
            Self::Plus(operand) => return operand.eval(values),
            Self::Minus(operand) => return Ok(-operand.eval(values)?),
            Self::Binary(op, operands) => {
                let left = operands.0.eval(values)?;
                let right = operands.1.eval(values)?;
                match op {
                    FormulaOp::Add => left + right,
                    FormulaOp::Sub => left - right,
                    FormulaOp::Mul => left * right,
                }
            }
        };
        if result.is_finite() {
            Ok(result)
        } else {
            Err("non-finite expression result")
        }
    }
}

impl CompiledFormula {
    /// Go `CompiledFormula.Calculate`: evaluates each engine formula and then
    /// the total formula.
    ///
    /// # Errors
    /// Invalid units, or a formula whose result is negative or not finite.
    pub fn calculate(&self, units: &StatementUnits) -> Result<StatementRu, String> {
        let mut total_values = [0.0; ENGINE_RESULT_COUNT + RU_FORMULA_UNIT_COUNT];
        for (value, (name, units, formula)) in total_values.iter_mut().zip([
            ("tidbRU", &units.tidb, &self.tidb),
            ("tikvRU", &units.tikv, &self.tikv),
            ("tiflashRU", &units.tiflash, &self.tiflash),
        ]) {
            if !units.valid() {
                return Err(format!("invalid {name} units"));
            }
            let engine_ru =
                formula.eval(&ru_formula_values(units)).map_err(|error| format!("calculate {name}: {error}"))?;
            if engine_ru < 0.0 {
                return Err(format!("invalid {name} result"));
            }
            *value = engine_ru;
        }
        let total_units = units.tidb.add(units.tikv).add(units.tiflash);
        total_values[ENGINE_RESULT_COUNT..].copy_from_slice(&ru_formula_values(&total_units));
        let total = self.total.eval(&total_values).map_err(|error| format!("calculate totalRU: {error}"))?;
        if total < 0.0 {
            return Err("invalid totalRU result".to_owned());
        }
        Ok(StatementRu { tidb: total_values[0], tikv: total_values[1], tiflash: total_values[2], total })
    }
}

#[cfg(test)]
#[path = "formula_tests.rs"]
mod tests;
