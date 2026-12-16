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

package executor

import (
	"fmt"
	"math"
	"strings"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/stretchr/testify/require"
)

// Tests stand in for the startup initialization of the formula calculator.
func init() {
	StatementRUFormulaCalculator = statementRUWeightsCalculatorForTest{}
}

const statementRUTiFlashMultiplier = 10

type statementRUWeightsCalculatorForTest struct{}

func currentStatementRUWeights() ruv2.StmtWeights {
	return config.GetGlobalConfig().RUV2.StmtWeights
}

func (statementRUWeightsCalculatorForTest) Calculate(units StatementUnits) (float64, float64, float64, float64, error) {
	weights := currentStatementRUWeights()
	tidb, ok := ruv2.Calculate(units.TiDB, weights)
	if !ok {
		return 0, 0, 0, 0, fmt.Errorf("invalid TiDB units")
	}
	tikv, ok := ruv2.Calculate(units.TiKV, weights)
	if !ok {
		return 0, 0, 0, 0, fmt.Errorf("invalid TiKV units")
	}
	tiflash, ok := ruv2.Calculate(units.TiFlash, weights)
	if !ok {
		return 0, 0, 0, 0, fmt.Errorf("invalid TiFlash units")
	}
	tiflashRU := tiflash.TotalRU * statementRUTiFlashMultiplier
	return tidb.TotalRU, tikv.TotalRU, tiflashRU, tidb.TotalRU + tikv.TotalRU + tiflashRU, nil
}

func statementRUFormulaForTest(tidb, tikv, tiflash, total string) [4]string {
	return [4]string{tidb, tikv, tiflash, total}
}

func TestFormulaCalculator(t *testing.T) {
	t.Run("example", func(t *testing.T) {
		calculator, err := CompileFormula("cpuwork * 1.5", "scanbyte * 0.15",
			"(cpuwork + scanbyte) * 10", "tidbRU + tikvRU + tiflashRU")
		require.NoError(t, err)

		units := StatementUnits{
			TiDB:    ruv2.StmtUnits{CPUWork: 8, ScanBytes: 100},
			TiKV:    ruv2.StmtUnits{CPUWork: 100, ScanBytes: 40},
			TiFlash: ruv2.StmtUnits{CPUWork: 2, ScanBytes: 3},
		}
		tidb, tikv, tiflash, total, err := calculator.Calculate(units)
		require.NoError(t, err)
		require.InDelta(t, 12, tidb, 1e-9)
		require.InDelta(t, 6, tikv, 1e-9)
		require.InDelta(t, 50, tiflash, 1e-9)
		require.InDelta(t, 68, total, 1e-9)
	})

	t.Run("precedence and nonlinear formulas", func(t *testing.T) {
		calculator, err := CompileFormula(
			"cpuwork * (scanbyte + 1) - 2",
			"-(-scanbyte) + 2 * cpuwork",
			"cpuwork * scanbyte",
			"tidbRU + 2 * tikvRU + tiflashRU",
		)
		require.NoError(t, err)
		units := StatementUnits{
			TiDB:    ruv2.StmtUnits{CPUWork: 3, ScanBytes: 4},
			TiKV:    ruv2.StmtUnits{CPUWork: 2, ScanBytes: 7},
			TiFlash: ruv2.StmtUnits{CPUWork: 2, ScanBytes: 3},
		}
		tidb, tikv, tiflash, total, err := calculator.Calculate(units)
		require.NoError(t, err)
		require.Equal(t, float64(13), tidb)
		require.Equal(t, float64(11), tikv)
		require.Equal(t, float64(6), tiflash)
		require.Equal(t, float64(41), total)
	})

	t.Run("total formula uses summed raw units", func(t *testing.T) {
		calculator, err := CompileFormula("cpuwork", "scanbyte", "(cpuwork + scanbyte) * 10",
			"cpuwork * 1.5 + scanbyte * 0.15 + tidbRU")
		require.NoError(t, err)
		units := StatementUnits{
			TiDB:    ruv2.StmtUnits{CPUWork: 8, ScanBytes: 100},
			TiKV:    ruv2.StmtUnits{CPUWork: 100, ScanBytes: 40},
			TiFlash: ruv2.StmtUnits{CPUWork: 2, ScanBytes: 3},
		}
		tidb, tikv, tiflash, total, err := calculator.Calculate(units)
		require.NoError(t, err)
		require.Equal(t, float64(8), tidb)
		require.Equal(t, float64(40), tikv)
		require.Equal(t, float64(50), tiflash)
		require.InDelta(t, 194.45, total, 1e-9) // 110*1.5 + 143*0.15 + 8
	})

	t.Run("all raw units", func(t *testing.T) {
		const unitFormula = "cpuwork + 2 * scanbyte + 3 * netbyte + 4 * crossaznetbyte + " +
			"5 * frontendcompilebyte + 6 * hashstaterow + 7 * joinoutputrow + " +
			"8 * writestatement + 9 * operatornum + 10 * writekey + 11 * writebyte"
		calculator, err := CompileFormula(unitFormula, unitFormula, unitFormula,
			unitFormula+" + tidbRU + 2 * tikvRU + 3 * tiflashRU")
		require.NoError(t, err)

		units := StatementUnits{
			TiDB:    ruv2.StmtUnits{CPUWork: 4, FrontendCompileBytes: 5, HashStateRows: 6, WriteStatement: 1, OperatorNum: 4},
			TiKV:    ruv2.StmtUnits{CPUWork: 1, ScanBytes: 2, NetBytes: 1, OperatorNum: 2, WriteKeys: 10, WriteBytes: 11},
			TiFlash: ruv2.StmtUnits{CPUWork: 3, NetBytes: 3, CrossAZNetBytes: 3, JoinOutputRows: 7, OperatorNum: 3},
		}
		tidb, tikv, tiflash, total, err := calculator.Calculate(units)
		require.NoError(t, err)
		require.Equal(t, float64(109), tidb)
		require.Equal(t, float64(247), tikv)
		require.Equal(t, float64(100), tiflash)
		require.Equal(t, float64(1359), total) // 456 from raw units + 109 + 2*247 + 3*100
	})

	t.Run("TiFlash formula multiplied by five", func(t *testing.T) {
		calculator, err := CompileFormula("cpuwork", "scanbyte", "(cpuwork + scanbyte) * 5",
			"tidbRU + tikvRU + tiflashRU")
		require.NoError(t, err)

		units := StatementUnits{
			TiDB:    ruv2.StmtUnits{CPUWork: 8},
			TiKV:    ruv2.StmtUnits{ScanBytes: 40},
			TiFlash: ruv2.StmtUnits{CPUWork: 2, ScanBytes: 3},
		}
		tidb, tikv, tiflash, total, err := calculator.Calculate(units)
		require.NoError(t, err)
		require.Equal(t, float64(8), tidb)
		require.Equal(t, float64(40), tikv)
		require.Equal(t, float64(25), tiflash)
		require.Equal(t, float64(73), total)
	})
}

func TestFormulaCalculatorUnitNames(t *testing.T) {
	units := StatementUnits{TiDB: ruv2.StmtUnits{
		ExprUnits: ruv2.ExprUnits{ExprLike: 12, ExprJSON: 13, ExprRegexp: 14, ExprHash: 15},
		CPUWork:   1, ScanBytes: 2, NetBytes: 4, CrossAZNetBytes: 3,
		FrontendCompileBytes: 5, HashStateRows: 6, JoinOutputRows: 7,
		WriteStatement: 8, OperatorNum: 9, WriteKeys: 10, WriteBytes: 11,
	}}
	for _, tc := range []struct {
		name  string
		alias string
		want  float64
	}{
		{"cpu_work", "cpuwork", 1},
		{"scan_bytes", "scanbyte", 2},
		{"net_bytes", "netbyte", 4},
		{"cross_az_net_bytes", "crossaznetbyte", 3},
		{"frontend_compile_bytes", "frontendcompilebyte", 5},
		{"hash_state_rows", "hashstaterow", 6},
		{"join_output_rows", "joinoutputrow", 7},
		{"write_statement", "writestatement", 8},
		{"operator_num", "operatornum", 9},
		{"write_keys", "writekey", 10},
		{"write_bytes", "writebyte", 11},
		{"expr_like", "exprlike", 12},
		{"expr_json", "exprjson", 13},
		{"expr_regexp", "exprregexp", 14},
		{"expr_hash", "exprhash", 15},
	} {
		for _, name := range []string{tc.name, tc.alias} {
			t.Run(name, func(t *testing.T) {
				calculator, err := CompileFormula(name, "0", "0", "tidbRU + "+name)
				require.NoError(t, err)
				tidb, _, _, total, err := calculator.Calculate(units)
				require.NoError(t, err)
				require.Equal(t, tc.want, tidb)
				require.Equal(t, 2*tc.want, total)
			})
		}
	}
}

func TestFormulaCompilerRejectsInvalidFormulas(t *testing.T) {
	for _, tc := range []struct {
		name    string
		formula [4]string
	}{
		{"missing expression", statementRUFormulaForTest("", "1", "1", "1")},
		{"invalid syntax", statementRUFormulaForTest("cpuwork *", "1", "1", "1")},
		{"unknown variable", statementRUFormulaForTest("unknown", "1", "1", "1")},
		{"engine result in engine formula", statementRUFormulaForTest("tikvRU", "1", "1", "1")},
		{"unknown variable in total formula", statementRUFormulaForTest("1", "1", "1", "unknown")},
		{"function call", statementRUFormulaForTest("sqrt(cpuwork)", "1", "1", "1")},
		{"division", statementRUFormulaForTest("cpuwork / 2", "1", "1", "1")},
		{"line comment", statementRUFormulaForTest("cpuwork // 1000", "1", "1", "1")},
		{"block comment", statementRUFormulaForTest("cpuwork /* comment */ * 2", "1", "1", "1")},
		{"string literal", statementRUFormulaForTest(`"1"`, "1", "1", "1")},
		{"overflowing literal", statementRUFormulaForTest("1e999", "1", "1", "1")},
		{"too deep", statementRUFormulaForTest(strings.Repeat("(", maxRUFormulaDepth)+"1"+strings.Repeat(")", maxRUFormulaDepth), "1", "1", "1")},
		{"too long", statementRUFormulaForTest(strings.Repeat(" ", maxRUFormulaBytes+1), "1", "1", "1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calculator, err := CompileFormula(tc.formula[0], tc.formula[1], tc.formula[2], tc.formula[3])
			require.Error(t, err)
			require.Nil(t, calculator)
		})
	}
}

func TestFormulaCalculatorRejectsInvalidResults(t *testing.T) {
	for _, tc := range []struct {
		name  string
		tidb  string
		total string
		units StatementUnits
	}{
		{"negative input", "cpuwork", "tidbRU", StatementUnits{TiDB: ruv2.StmtUnits{CPUWork: -1}}},
		{"NaN input", "cpuwork", "tidbRU", StatementUnits{TiDB: ruv2.StmtUnits{CPUWork: math.NaN()}}},
		{"invalid cross-AZ input", "cpuwork", "tidbRU", StatementUnits{TiDB: ruv2.StmtUnits{NetBytes: 1, CrossAZNetBytes: 2}}},
		{"negative engine result", "cpuwork - 2", "tidbRU", StatementUnits{TiDB: ruv2.StmtUnits{CPUWork: 1}}},
		{"negative total result", "cpuwork", "tidbRU - 2", StatementUnits{TiDB: ruv2.StmtUnits{CPUWork: 1}}},
		{"engine overflow", "cpuwork * 2", "tidbRU", StatementUnits{TiDB: ruv2.StmtUnits{CPUWork: math.MaxFloat64}}},
		{"total overflow", "cpuwork", "tidbRU * 2", StatementUnits{TiDB: ruv2.StmtUnits{CPUWork: math.MaxFloat64}}},
		{"summed raw unit overflow", "0", "cpuwork", StatementUnits{
			TiDB: ruv2.StmtUnits{CPUWork: math.MaxFloat64}, TiKV: ruv2.StmtUnits{CPUWork: math.MaxFloat64},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calculator, err := CompileFormula(tc.tidb, "0", "0", tc.total)
			require.NoError(t, err)
			_, _, _, _, err = calculator.Calculate(tc.units)
			require.Error(t, err)
		})
	}
}

func TestFormulaCalculatorConcurrentUse(t *testing.T) {
	calculator, err := CompileFormula("cpuwork * 2", "scanbyte", "cpuwork * 10", "tidbRU + tikvRU + tiflashRU")
	require.NoError(t, err)
	const workers = 16
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			units := StatementUnits{
				TiDB:    ruv2.StmtUnits{CPUWork: float64(i)},
				TiKV:    ruv2.StmtUnits{ScanBytes: 3},
				TiFlash: ruv2.StmtUnits{CPUWork: 1},
			}
			for range 25 {
				tidb, tikv, tiflash, total, err := calculator.Calculate(units)
				if err != nil {
					errs <- err
					return
				}
				if tidb != float64(i)*2 || tikv != 3 || tiflash != 10 || total != float64(i)*2+13 {
					errs <- fmt.Errorf("unexpected result for worker %d: %v, %v, %v, %v", i, tidb, tikv, tiflash, total)
					return
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		require.NoError(t, err)
	}
}

func TestStatementRUUsesInitializedFormula(t *testing.T) {
	compiled, err := CompileFormula(
		"cpuwork * 2", "scanbyte * 3", "(cpuwork + scanbyte) * 10", "tidbRU + tikvRU + tiflashRU",
	)
	require.NoError(t, err)
	previous := StatementRUFormulaCalculator
	StatementRUFormulaCalculator = compiled
	t.Cleanup(func() { StatementRUFormulaCalculator = previous })

	calculator := statementRUCalculator{
		units: ruv2.StmtUnits{CPUWork: 5, ScanBytes: 9},
		compute: [statementRUEngineCount]statementRUComputeUnits{
			statementRUTiDB:    {cpuWork: 2},
			statementRUTiFlash: {cpuWork: 3, scanBytes: 5},
		},
	}
	finalized, ok := calculator.finalize()
	require.True(t, ok)
	require.Equal(t, statementRUEngineResult{TiDB: 4, TiKV: 12, TiFlash: 80}, finalized.engineRU)
	require.Equal(t, float64(96), finalized.result.TotalRU)

	compiled, err = CompileFormula(
		"frontendcompilebyte", "operatornum * 3", "operatornum * 7", "tidbRU + tikvRU + tiflashRU",
	)
	require.NoError(t, err)
	StatementRUFormulaCalculator = compiled
	fixture := newStatementRUSimpleSelectFixture(t)
	fixture.owner.calculationSetup.frontendCompileBytes = 2
	flat := plannercore.FlattenPhysicalPlan(fixture.stmt.Plan, false)
	vars := fixture.stmt.Ctx.GetSessionVars()
	result, operators, ok := calculateStatementRUWithOperators(
		flat, vars.StmtCtx.RuntimeStatsColl, vars.RUV2Metrics, statementRUWriteSnapshot{},
		fixture.owner.calculationSetup, true,
	)
	require.True(t, ok)
	require.Equal(t, statementRUEngineResult{TiDB: 2, TiKV: 3}, result.engineRU)
	require.Equal(t, float64(5), result.result.TotalRU)
	require.NotEmpty(t, operators.Main)
	require.Equal(t, float64(2), operators.Main[0].SelfRU)
	require.Equal(t, float64(5), operators.Main[0].CumRU)

	StatementRUFormulaCalculator = nil
	_, ok = calculator.finalize()
	require.False(t, ok)
}
