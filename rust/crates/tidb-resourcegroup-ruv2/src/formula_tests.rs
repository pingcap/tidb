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

//! Go `pkg/executor/statement_ru_calculator_test.go`'s formula tests, and
//! the answers of Go's `CompileFormula` over a list of expressions.

use super::*;
use crate::ExprUnits;

fn units(cpu_work: f64, scan_bytes: f64) -> StmtUnits {
    StmtUnits { cpu_work, scan_bytes, ..StmtUnits::default() }
}

fn calculate(formulas: [&str; 4], units: StatementUnits) -> StatementRu {
    let [tidb, tikv, tiflash, total] = formulas;
    compile_formula(tidb, tikv, tiflash, total).unwrap().calculate(&units).unwrap()
}

/// Every line is an expression (`\n` for a line break) and what Go answers
/// for it as the TiDB formula: an error, or its value over CPUWork 3,
/// ScanBytes 5 and NetBytes 7.
#[test]
fn formulas_compile_as_in_go() {
    let units = StatementUnits { tidb: StmtUnits { net_bytes: 7.0, ..units(3.0, 5.0) }, ..StatementUnits::default() };
    let mut different = Vec::new();
    for line in include_str!("../testdata/formulas_go.txt").lines() {
        let (text, want) = line.split_once('\t').unwrap();
        let formula = if text.starts_with('\'') { text.to_owned() } else { text.replace("\\n", "\n") };
        let got = compile_formula(&formula, "0", "0", "tidbRU")
            .and_then(|compiled| compiled.calculate(&units))
            .map_or_else(|error| error, |ru| {
                format!("={}", tidb_goruntime::go_strconv::format_float(ru.tidb, b'g', -1, 64))
            });
        if got != want {
            different.push(format!("{text}\n  go   {want}\n  rust {got}"));
        }
    }
    assert!(different.is_empty(), "{}", different.join("\n"));
}

// Go `TestFormulaCalculator`.
#[test]
fn test_formula_calculator() {
    let example = StatementUnits { tidb: units(8.0, 100.0), tikv: units(100.0, 40.0), tiflash: units(2.0, 3.0) };
    let sum = "tidbRU + tikvRU + tiflashRU";
    let close = |got: StatementRu, want: [f64; 4], name: &str| {
        for (got, want) in [got.tidb, got.tikv, got.tiflash, got.total].into_iter().zip(want) {
            assert!((got - want).abs() < 1e-9, "{name}: {got} != {want}");
        }
    };
    close(
        calculate(["cpuwork * 1.5", "scanbyte * 0.15", "(cpuwork + scanbyte) * 10", sum], example),
        [12.0, 6.0, 50.0, 68.0],
        "example",
    );
    close(
        calculate(
            [
                "cpuwork * (scanbyte + 1) - 2",
                "-(-scanbyte) + 2 * cpuwork",
                "cpuwork * scanbyte",
                "tidbRU + 2 * tikvRU + tiflashRU",
            ],
            StatementUnits { tidb: units(3.0, 4.0), tikv: units(2.0, 7.0), tiflash: units(2.0, 3.0) },
        ),
        [13.0, 11.0, 6.0, 41.0],
        "precedence and nonlinear formulas",
    );
    close(
        calculate(
            ["cpuwork", "scanbyte", "(cpuwork + scanbyte) * 10", "cpuwork * 1.5 + scanbyte * 0.15 + tidbRU"],
            example,
        ),
        [8.0, 40.0, 50.0, 194.45],
        "total formula uses summed raw units",
    );
    let all = "cpuwork + 2 * scanbyte + 3 * netbyte + 4 * crossaznetbyte + 5 * frontendcompilebyte + \
               6 * hashstaterow + 7 * joinoutputrow + 8 * writestatement + 9 * operatornum + 10 * writekey + \
               11 * writebyte";
    close(
        calculate(
            [all, all, all, &format!("{all} + tidbRU + 2 * tikvRU + 3 * tiflashRU")],
            StatementUnits {
                tidb: StmtUnits {
                    cpu_work: 4.0,
                    frontend_compile_bytes: 5.0,
                    hash_state_rows: 6.0,
                    write_statement: 1.0,
                    operator_num: 4.0,
                    ..StmtUnits::default()
                },
                tikv: StmtUnits {
                    cpu_work: 1.0,
                    scan_bytes: 2.0,
                    net_bytes: 1.0,
                    operator_num: 2.0,
                    write_keys: 10.0,
                    write_bytes: 11.0,
                    ..StmtUnits::default()
                },
                tiflash: StmtUnits {
                    cpu_work: 3.0,
                    net_bytes: 3.0,
                    cross_az_net_bytes: 3.0,
                    join_output_rows: 7.0,
                    operator_num: 3.0,
                    ..StmtUnits::default()
                },
            },
        ),
        [109.0, 247.0, 100.0, 1359.0],
        "all raw units",
    );
    close(
        calculate(
            ["cpuwork", "scanbyte", "(cpuwork + scanbyte) * 5", sum],
            StatementUnits { tidb: units(8.0, 0.0), tikv: units(0.0, 40.0), tiflash: units(2.0, 3.0) },
        ),
        [8.0, 40.0, 25.0, 73.0],
        "TiFlash formula multiplied by five",
    );
}

// Go `TestFormulaCalculatorUnitNames`.
#[test]
fn test_formula_calculator_unit_names() {
    let units = StatementUnits {
        tidb: StmtUnits {
            expr: ExprUnits { like: 12.0, json: 13.0, regexp: 14.0, hash: 15.0 },
            cpu_work: 1.0,
            scan_bytes: 2.0,
            net_bytes: 4.0,
            cross_az_net_bytes: 3.0,
            frontend_compile_bytes: 5.0,
            hash_state_rows: 6.0,
            join_output_rows: 7.0,
            write_statement: 8.0,
            operator_num: 9.0,
            write_keys: 10.0,
            write_bytes: 11.0,
        },
        ..StatementUnits::default()
    };
    for (name, alias, want) in [
        ("cpu_work", "cpuwork", 1.0),
        ("scan_bytes", "scanbyte", 2.0),
        ("net_bytes", "netbyte", 4.0),
        ("cross_az_net_bytes", "crossaznetbyte", 3.0),
        ("frontend_compile_bytes", "frontendcompilebyte", 5.0),
        ("hash_state_rows", "hashstaterow", 6.0),
        ("join_output_rows", "joinoutputrow", 7.0),
        ("write_statement", "writestatement", 8.0),
        ("operator_num", "operatornum", 9.0),
        ("write_keys", "writekey", 10.0),
        ("write_bytes", "writebyte", 11.0),
        ("expr_like", "exprlike", 12.0),
        ("expr_json", "exprjson", 13.0),
        ("expr_regexp", "exprregexp", 14.0),
        ("expr_hash", "exprhash", 15.0),
    ] {
        for name in [name, alias] {
            let ru = calculate([name, "0", "0", &format!("tidbRU + {name}")], units);
            assert_eq!((ru.tidb, ru.total), (want, 2.0 * want), "{name}");
        }
    }
}

// Go `TestFormulaCompilerRejectsInvalidFormulas`: the cases the list of
// expressions does not hold.
#[test]
fn test_formula_compiler_rejects_invalid_formulas() {
    let nested = |depth: usize| format!("{}1{}", "(".repeat(depth), ")".repeat(depth));
    let tidb = |formula: &str| compile_formula(formula, "1", "1", "1").err();
    let too_deep = Some("invalid tidbRU expression: expression exceeds maximum depth".to_owned());
    assert_eq!(tidb(&nested(MAX_RU_FORMULA_DEPTH - 1)), None);
    assert_eq!(tidb(&nested(MAX_RU_FORMULA_DEPTH)), too_deep);
    assert_eq!(tidb(&nested(8000)), too_deep);
    assert_eq!(tidb(&"+ ".repeat(8000)), too_deep);
    assert_eq!(tidb(&format!("1{}", "+1".repeat(8000))), too_deep);
    let too_long = Some("RU formula exceeds 16384 bytes".to_owned());
    assert_eq!(tidb(&" ".repeat(MAX_RU_FORMULA_BYTES + 1)), too_long);
    assert_eq!(
        compile_formula("1", "1", "1", "unknown").err(),
        Some("invalid totalRU expression: unknown variable".to_owned())
    );
}

// Go `TestFormulaCalculatorRejectsInvalidResults`.
#[test]
fn test_formula_calculator_rejects_invalid_results() {
    let tidb = |units: StmtUnits| StatementUnits { tidb: units, ..StatementUnits::default() };
    let most = units(f64::MAX, 0.0);
    for (name, formula, total, units, want) in [
        ("negative input", "cpuwork", "tidbRU", tidb(units(-1.0, 0.0)), "invalid tidbRU units"),
        ("NaN input", "cpuwork", "tidbRU", tidb(units(f64::NAN, 0.0)), "invalid tidbRU units"),
        (
            "invalid cross-AZ input",
            "cpuwork",
            "tidbRU",
            tidb(StmtUnits { net_bytes: 1.0, cross_az_net_bytes: 2.0, ..StmtUnits::default() }),
            "invalid tidbRU units",
        ),
        ("negative engine result", "cpuwork - 2", "tidbRU", tidb(units(1.0, 0.0)), "invalid tidbRU result"),
        ("negative total result", "cpuwork", "tidbRU - 2", tidb(units(1.0, 0.0)), "invalid totalRU result"),
        ("engine overflow", "cpuwork * 2", "tidbRU", tidb(most), "calculate tidbRU: non-finite expression result"),
        ("total overflow", "cpuwork", "tidbRU * 2", tidb(most), "calculate totalRU: non-finite expression result"),
        (
            "summed raw unit overflow",
            "0",
            "cpuwork",
            StatementUnits { tidb: most, tikv: most, ..StatementUnits::default() },
            "calculate totalRU: non-finite formula variable",
        ),
    ] {
        let compiled = compile_formula(formula, "0", "0", total).unwrap();
        assert_eq!(compiled.calculate(&units), Err(want.to_owned()), "{name}");
    }
}
