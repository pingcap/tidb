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

package ruv2

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"math"
	"strconv"
	"strings"
)

// StatementUnits contains the raw work attributed to each execution engine.
type StatementUnits struct {
	TiDB    StmtUnits
	TiKV    StmtUnits
	TiFlash StmtUnits
}

// Add returns the engine-by-engine sum of units and other.
func (units StatementUnits) Add(other StatementUnits) StatementUnits {
	return StatementUnits{TiDB: units.TiDB.Add(other.TiDB), TiKV: units.TiKV.Add(other.TiKV), TiFlash: units.TiFlash.Add(other.TiFlash)}
}

// Sub subtracts other from units engine by engine.
func (units StatementUnits) Sub(other StatementUnits) StatementUnits {
	return StatementUnits{TiDB: units.TiDB.Sub(other.TiDB), TiKV: units.TiKV.Sub(other.TiKV), TiFlash: units.TiFlash.Sub(other.TiFlash)}
}

const (
	// MaxRUFormulaBytes limits the size of a formula configuration.
	MaxRUFormulaBytes = 16 * 1024
	// MaxRUFormulaDepth limits expression nesting.
	MaxRUFormulaDepth = 128
)

// CompiledFormula is an immutable statement RU calculator safe for concurrent use.
type CompiledFormula struct {
	tidb    *ruFormulaExpr
	tikv    *ruFormulaExpr
	tiflash *ruFormulaExpr
	total   *ruFormulaExpr
}

// CompileFormula compiles the TiDB, TiKV, TiFlash and total expressions into an
// immutable calculator. Engine formulas use raw unit names; total can use the
// summed raw units and the three engine result names. Expressions support +,
// -, * and parentheses.
func CompileFormula(tidb, tikv, tiflash, total string) (*CompiledFormula, error) {
	if len(tidb)+len(tikv)+len(tiflash)+len(total) > MaxRUFormulaBytes {
		return nil, fmt.Errorf("RU formula exceeds %d bytes", MaxRUFormulaBytes)
	}

	calculator := &CompiledFormula{}
	for _, item := range []struct {
		name       string
		expression string
		target     **ruFormulaExpr
		total      bool
	}{
		{"tidbRU", tidb, &calculator.tidb, false},
		{"tikvRU", tikv, &calculator.tikv, false},
		{"tiflashRU", tiflash, &calculator.tiflash, false},
		{"totalRU", total, &calculator.total, true},
	} {
		expression := item.expression
		if strings.Contains(expression, "//") || strings.Contains(expression, "/*") {
			return nil, fmt.Errorf("invalid %s expression: comments are not supported", item.name)
		}
		parsed, err := parser.ParseExpr(expression)
		if err != nil {
			return nil, fmt.Errorf("invalid %s expression", item.name)
		}
		*item.target, err = compileRUFormulaExpr(parsed, item.total, 0)
		if err != nil {
			return nil, fmt.Errorf("invalid %s expression: %w", item.name, err)
		}
	}
	return calculator, nil
}

// ruFormulaExpr is an immutable expression tree containing only validated operations.
type ruFormulaExpr struct {
	op          byte
	value       float64
	variable    int
	left, right *ruFormulaExpr
}

func compileRUFormulaExpr(expression ast.Expr, total bool, depth int) (*ruFormulaExpr, error) {
	if depth >= MaxRUFormulaDepth {
		return nil, fmt.Errorf("expression exceeds maximum depth")
	}
	switch expr := expression.(type) {
	case *ast.ParenExpr:
		return compileRUFormulaExpr(expr.X, total, depth+1)
	case *ast.BasicLit:
		if expr.Kind != token.INT && expr.Kind != token.FLOAT {
			return nil, fmt.Errorf("unsupported literal")
		}
		value, err := strconv.ParseFloat(expr.Value, 64)
		if err != nil || math.IsNaN(value) || math.IsInf(value, 0) {
			return nil, fmt.Errorf("invalid numeric literal")
		}
		return &ruFormulaExpr{op: '#', value: value}, nil
	case *ast.Ident:
		index, ok := ruFormulaVariable(expr.Name, total)
		if !ok {
			return nil, fmt.Errorf("unknown variable")
		}
		return &ruFormulaExpr{op: '$', variable: index}, nil
	case *ast.UnaryExpr:
		if expr.Op != token.ADD && expr.Op != token.SUB {
			return nil, fmt.Errorf("unsupported unary operator")
		}
		child, err := compileRUFormulaExpr(expr.X, total, depth+1)
		if err != nil {
			return nil, err
		}
		return &ruFormulaExpr{op: expr.Op.String()[0], left: child}, nil
	case *ast.BinaryExpr:
		if expr.Op != token.ADD && expr.Op != token.SUB && expr.Op != token.MUL {
			return nil, fmt.Errorf("unsupported binary operator")
		}
		left, err := compileRUFormulaExpr(expr.X, total, depth+1)
		if err != nil {
			return nil, err
		}
		right, err := compileRUFormulaExpr(expr.Y, total, depth+1)
		if err != nil {
			return nil, err
		}
		return &ruFormulaExpr{op: expr.Op.String()[0], left: left, right: right}, nil
	default:
		return nil, fmt.Errorf("unsupported expression")
	}
}

// Engine formulas use these names for the corresponding StmtUnits fields.
// The compact aliases match the formula example in the RU V2 design.
func ruFormulaVariable(name string, total bool) (int, bool) {
	if total {
		switch name {
		case "tidbRU":
			return 0, true
		case "tikvRU":
			return 1, true
		case "tiflashRU":
			return 2, true
		default:
			index, ok := ruFormulaVariable(name, false)
			return index + 3, ok
		}
	}
	switch name {
	case "cpu_work", "cpuwork":
		return 0, true
	case "scan_bytes", "scanbyte":
		return 1, true
	case "net_bytes", "netbyte":
		return 2, true
	case "cross_az_net_bytes", "crossaznetbyte":
		return 3, true
	case "frontend_compile_bytes", "frontendcompilebyte":
		return 4, true
	case "hash_state_rows", "hashstaterow":
		return 5, true
	case "join_output_rows", "joinoutputrow":
		return 6, true
	case "write_statement", "writestatement":
		return 7, true
	case "operator_num", "operatornum":
		return 8, true
	case "write_keys", "writekey":
		return 9, true
	case "write_bytes", "writebyte":
		return 10, true
	case "expr_like", "exprlike":
		return 11, true
	case "expr_json", "exprjson":
		return 12, true
	case "expr_regexp", "exprregexp":
		return 13, true
	case "expr_hash", "exprhash":
		return 14, true
	default:
		return 0, false
	}
}

const ruFormulaUnitCount = 15

func ruFormulaValues(units StmtUnits) [ruFormulaUnitCount]float64 {
	return [ruFormulaUnitCount]float64{
		units.CPUWork, units.ScanBytes, units.NetBytes, units.CrossAZNetBytes,
		units.FrontendCompileBytes, units.HashStateRows, units.JoinOutputRows,
		units.WriteStatement, units.OperatorNum, units.WriteKeys, units.WriteBytes,
		units.ExprLike, units.ExprJSON, units.ExprRegexp, units.ExprHash,
	}
}

func (expr *ruFormulaExpr) eval(values []float64) (float64, error) {
	switch expr.op {
	case '#':
		return expr.value, nil
	case '$':
		value := values[expr.variable]
		if math.IsNaN(value) || math.IsInf(value, 0) {
			return 0, fmt.Errorf("non-finite formula variable")
		}
		return value, nil
	}
	left, err := expr.left.eval(values)
	if err != nil {
		return 0, err
	}
	if expr.right == nil {
		if expr.op == '-' {
			return -left, nil
		}
		return left, nil
	}
	right, err := expr.right.eval(values)
	if err != nil {
		return 0, err
	}
	var result float64
	switch expr.op {
	case '+':
		result = left + right
	case '-':
		result = left - right
	case '*':
		result = left * right
	}
	if math.IsNaN(result) || math.IsInf(result, 0) {
		return 0, fmt.Errorf("non-finite expression result")
	}
	return result, nil
}

// Calculate evaluates each engine formula and then the total formula.
func (calculator *CompiledFormula) Calculate(units StatementUnits) (tidbRU, tikvRU, tiflashRU, totalRU float64, err error) {
	var totalValues [3 + ruFormulaUnitCount]float64
	for engineIndex, item := range []struct {
		name    string
		units   StmtUnits
		formula *ruFormulaExpr
	}{
		{"tidbRU", units.TiDB, calculator.tidb},
		{"tikvRU", units.TiKV, calculator.tikv},
		{"tiflashRU", units.TiFlash, calculator.tiflash},
	} {
		if !item.units.Valid() {
			return 0, 0, 0, 0, fmt.Errorf("invalid %s units", item.name)
		}
		values := ruFormulaValues(item.units)
		engineRU, err := item.formula.eval(values[:])
		if err != nil {
			return 0, 0, 0, 0, fmt.Errorf("calculate %s: %w", item.name, err)
		}
		if engineRU < 0 {
			return 0, 0, 0, 0, fmt.Errorf("invalid %s result", item.name)
		}
		totalValues[engineIndex] = engineRU
	}
	totalUnits := units.TiDB.Add(units.TiKV).Add(units.TiFlash)
	rawValues := ruFormulaValues(totalUnits)
	copy(totalValues[3:], rawValues[:])
	totalRU, err = calculator.total.eval(totalValues[:])
	if err != nil {
		return 0, 0, 0, 0, fmt.Errorf("calculate totalRU: %w", err)
	}
	if totalRU < 0 {
		return 0, 0, 0, 0, fmt.Errorf("invalid totalRU result")
	}
	return totalValues[0], totalValues[1], totalValues[2], totalRU, nil
}
