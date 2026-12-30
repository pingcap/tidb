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
	"errors"
	"sync"
	"testing"

	"github.com/pingcap/tidb/pkg/config"
	distsqlctx "github.com/pingcap/tidb/pkg/distsql/context"
	"github.com/pingcap/tidb/pkg/metrics"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/resourcegroup"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func (report *statementRUFullReport) matrix() (units [statementRUEngineCount][statementRUOperatorCount]ruv2.StmtUnits) {
	for i := range report.count {
		entry := report.at(i)
		units[entry.engine][entry.operator] = entry.units
	}
	return units
}

func newStatementRUUnitVectorForTest() *prometheus.CounterVec {
	return prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tidb_ruv2_unit_total", Help: "RUv2 units under test.",
	}, []string{"engine", "opclass", "unit"})
}

func useStatementRUFormula(t *testing.T, tidb, tikv, tiflash string) {
	t.Helper()
	compiled, err := CompileFormula(tidb, tikv, tiflash, "tidbRU + tikvRU + tiflashRU")
	require.NoError(t, err)
	previous := StatementRUFormulaCalculator
	StatementRUFormulaCalculator = compiled
	t.Cleanup(func() { StatementRUFormulaCalculator = previous })
}

func requireStatementRUReportConservation(t *testing.T, finalized statementRUFinalizedSnapshot) {
	t.Helper()
	require.NotNil(t, finalized.report)
	var total ruv2.StmtUnits
	var engineRU [statementRUEngineCount]float64
	for engine, operators := range finalized.report.matrix() {
		for _, units := range operators {
			total = total.Add(units)
			result, ok := ruv2.Calculate(units, currentStatementRUWeights())
			require.True(t, ok)
			engineRU[engine] += result.TotalRU
		}
	}
	engineRU[statementRUTiFlash] *= statementRUTiFlashMultiplier
	require.Equal(t, finalized.units, total)
	require.InDelta(t, finalized.engineRU.TiDB, engineRU[statementRUTiDB], 1e-9)
	require.InDelta(t, finalized.engineRU.TiKV, engineRU[statementRUTiKV], 1e-9)
	require.InDelta(t, finalized.engineRU.TiFlash, engineRU[statementRUTiFlash], 1e-9)
	require.InDelta(t, finalized.result.TotalRU, finalized.engineRU.TiDB+finalized.engineRU.TiKV+finalized.engineRU.TiFlash, 1e-9)
}

func TestStatementRUReportingModes(t *testing.T) {
	defer config.RestoreFunc()()
	for _, mode := range []string{config.RUReportModeResult, config.RUReportModeFull} {
		t.Run(mode, func(t *testing.T) {
			config.UpdateGlobal(func(c *config.Config) { c.RUV2.ReportMode = mode })
			fixture := newStatementRUSimpleSelectFixture(t)
			sc := fixture.stmt.Ctx.GetSessionVars().StmtCtx
			flat := sc.GetFlatPlan().(*plannercore.FlatPhysicalPlan)
			sc.SetFlatPlan(nil)
			installStatementRUOwner(fixture.stmt)
			fixture.owner = fixture.stmt.statementRUOwner
			sc.SetFlatPlan(flat)
			require.Equal(t, mode == config.RUReportModeFull, fixture.owner.calculationSetup.fullReport)
			// Changing the global mode cannot split the installed owner's lifecycle.
			config.UpdateGlobal(func(c *config.Config) {
				if mode == config.RUReportModeFull {
					c.RUV2.ReportMode = config.RUReportModeResult
				} else {
					c.RUV2.ReportMode = config.RUReportModeFull
				}
			})
			finalized, ok := calculateStatementRU(flat, sc.RuntimeStatsColl, fixture.stmt.Ctx.GetSessionVars().RUV2Metrics,
				statementRUWriteSnapshot{}, fixture.owner.calculationSetup, true)
			require.True(t, ok)
			require.Equal(t, statementRUEngineResult{TiDB: float64(len(statementRUSimpleSelectSQLForTest)), TiKV: 31}, finalized.engineRU)
			if mode == config.RUReportModeFull {
				requireStatementRUReportConservation(t, finalized)
				require.Equal(t, float64(1), finalized.report.matrix()[statementRUTiKV][statementRURangeScan].OperatorNum)
				require.Equal(t, float64(10), finalized.report.matrix()[statementRUTiKV][statementRUReader].ScanBytes)
			} else {
				require.Nil(t, finalized.report)
			}

			diagnostics := prometheus.NewRegistry()
			diagnostics.MustRegister(metrics.RUV2Unit, metrics.RUV2Statements)
			totalBefore := testutil.ToFloat64(metrics.RUV2Total)
			sqlTypeBefore := testutil.ToFloat64(metrics.RUV2BySQLType.WithLabelValues("select"))
			tidbBefore := testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tidb"))
			tikvBefore := testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tikv"))
			success := metrics.RUV2Statements.WithLabelValues("success", "incomplete")
			successBefore := testutil.ToFloat64(success)
			before, err := diagnostics.Gather()
			require.NoError(t, err)
			reporter := &statementRUReporterForTest{}
			fixture.stmt.Ctx = &statementRUReportingContextForTest{Context: fixture.stmt.Ctx.(*mock.Context), reporter: reporter}
			sc.ResourceGroupName = "ru-test"
			observed := 0
			observeStatementRUCalibrationForTest(t, func(statementRUCalibrationSnapshot) { observed++ })
			fixture.stmt.recordStatementRURootEOF()
			fixture.stmt.RecordStatementRUFinalOutcome(true)
			fixture.stmt.finishStatementRU(nil)
			fixture.stmt.finishStatementRU(nil)
			require.InDelta(t, finalized.engineRU.TiDB, testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tidb"))-tidbBefore, 1e-9)
			require.InDelta(t, finalized.engineRU.TiKV, testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tikv"))-tikvBefore, 1e-9)
			require.InDelta(t, finalized.result.TotalRU, testutil.ToFloat64(metrics.RUV2Total)-totalBefore, 1e-9)
			require.InDelta(t, finalized.result.TotalRU, testutil.ToFloat64(metrics.RUV2BySQLType.WithLabelValues("select"))-sqlTypeBefore, 1e-9)
			require.Equal(t, "ru-test", reporter.group)
			require.Equal(t, [3]float64{finalized.engineRU.TiKV, finalized.engineRU.TiDB, 0}, reporter.ru)
			require.Equal(t, 1, reporter.calls)
			if mode == config.RUReportModeFull {
				require.Equal(t, 1, observed)
				require.Equal(t, successBefore+1, testutil.ToFloat64(success))
			} else {
				require.Zero(t, observed)
				after, err := diagnostics.Gather()
				require.NoError(t, err)
				require.Equal(t, before, after)
			}
		})
	}
}

func TestStatementRUFullReportFreeze(t *testing.T) {
	t.Run("short snapshot drops spare overflow capacity", func(t *testing.T) {
		var work statementRUFullReport
		fill := func(n int, base float64) {
			for i := range n {
				work.add(statementRUTiDB, statementRUOperator(i), ruv2.StmtUnits{CPUWork: base + float64(i)})
			}
		}
		fill(7, 1)
		work.reset()
		require.Positive(t, cap(work.overflow))
		fill(3, 1)
		short := work.freeze(ruv2.StmtUnits{FrontendCompileBytes: 19})
		require.Equal(t, uint8(4), short.count)

		// Appending to the four-entry snapshot must not overwrite the next
		// statement's first overflow entry, even if the work buffer had room.
		work.reset()
		fill(7, 10)
		short.add(statementRUTiDB, statementRUWindow, ruv2.StmtUnits{CPUWork: 999})
		require.Equal(t, 14.0, work.at(4).units.CPUWork)
	})
	t.Run("skip zero-valued series", func(t *testing.T) {
		original := metrics.RUV2Unit
		metrics.RUV2Unit = newStatementRUUnitVectorForTest()
		t.Cleanup(func() { metrics.RUV2Unit = original })
		registry := prometheus.NewRegistry()
		registry.MustRegister(metrics.RUV2Unit)
		report := &statementRUFullReport{}
		report.add(statementRUTiDB, statementRUProjection, ruv2.StmtUnits{CPUWork: 3})
		report.add(statementRUTiKV, statementRUReader, ruv2.StmtUnits{})
		finalized := statementRUFinalizedSnapshot{report: report, calibrationState: statementRUCalibrationIncomplete}
		publishStatementRUFullMetrics(finalized)
		families, err := registry.Gather()
		require.NoError(t, err)
		require.Len(t, families, 1)
		require.Len(t, families[0].Metric, 1)
		metric := families[0].Metric[0]
		require.Equal(t, float64(3), metric.GetCounter().GetValue())
		labels := make(map[string]string)
		for _, label := range metric.Label {
			labels[label.GetName()] = label.GetValue()
		}
		require.Equal(t, map[string]string{"engine": "tidb", "opclass": "projection", "unit": "cpu_work"}, labels)
		// Publishing an all-zero report must preserve the existing series.
		zero := &statementRUFullReport{}
		zero.add(statementRUTiDB, statementRUProjection, ruv2.StmtUnits{})
		publishStatementRUFullMetrics(statementRUFinalizedSnapshot{report: zero, calibrationState: statementRUCalibrationIncomplete})
		after, err := registry.Gather()
		require.NoError(t, err)
		require.Equal(t, families, after)

		// The same labels must now update the restored collector.
		metrics.RUV2Unit = original
		counter := original.WithLabelValues("tidb", "projection", metrics.LblRUV2UnitCPUWork)
		before := testutil.ToFloat64(counter)
		finalized.calibrationState = statementRUCalibrationComplete
		complete := metrics.RUV2Statements.WithLabelValues("success", "complete")
		completedBefore := testutil.ToFloat64(complete)
		publishStatementRUFullMetrics(finalized)
		require.Equal(t, before+3, testutil.ToFloat64(counter))
		require.Equal(t, completedBefore+1, testutil.ToFloat64(complete))
		after, err = registry.Gather()
		require.NoError(t, err)
		require.Equal(t, families, after)
	})
	t.Run("freeze adds three statement pairs at inline limit", func(t *testing.T) {
		calculator := newStatementRUCalculator(statementRUCalculationSetup{fullReport: true, frontendCompileBytes: 11})
		for _, op := range []statementRUOperator{statementRUProjection, statementRUSelection, statementRULimit, statementRUSort} {
			calculator.report.add(statementRUTiDB, op, ruv2.StmtUnits{})
		}
		calculator.units.WriteStatement, calculator.units.WriteKeys = 1, 7
		var frozen statementRUFinalizedSnapshot
		allocs := testing.AllocsPerRun(100, func() {
			frozen, _ = calculator.finalize()
		})
		// One allocation for the report and one for all three overflow entries.
		require.LessOrEqual(t, allocs, 2.0)
		require.Len(t, frozen.report.overflow, 3)
		require.Empty(t, calculator.report.overflow)
		requireStatementRUReportConservation(t, frozen)
	})
	t.Run("freeze overflow entries", func(t *testing.T) {
		calculator := newStatementRUCalculator(statementRUCalculationSetup{fullReport: true})
		// Pre-register frontend so finalize updates an existing entry: appending
		// a new one could reallocate the overflow slice and hide an alias.
		calculator.report.add(statementRUTiDB, statementRUFrontend, ruv2.StmtUnits{})
		work := ruv2.StmtUnits{CPUWork: 1}
		for _, op := range []statementRUOperator{statementRUProjection, statementRUSelection, statementRULimit, statementRUSort} {
			calculator.units = calculator.units.Add(work)
			calculator.recordOperatorUnits(statementRUTiDB, work)
			calculator.report.add(statementRUTiDB, op, work)
		}
		require.Len(t, calculator.report.overflow, 1)
		frozen, ok := calculator.finalize()
		require.True(t, ok)
		calculator.report.add(statementRUTiDB, statementRUSort, work)
		require.Equal(t, 2.0, calculator.report.matrix()[statementRUTiDB][statementRUSort].CPUWork)
		require.Equal(t, 1.0, frozen.report.matrix()[statementRUTiDB][statementRUSort].CPUWork)
	})
	work := &statementRUFullReport{}
	calculator := newStatementRUCalculatorWithReport(statementRUCalculationSetup{fullReport: true, frontendCompileBytes: 11}, work)
	local := ruv2.StmtUnits{CPUWork: 2, HashStateRows: 3, JoinOutputRows: 5, OperatorNum: 7, ExprUnits: ruv2.ExprUnits{ExprLike: 1, ExprHash: 1}}
	remote := ruv2.StmtUnits{CPUWork: 13, HashStateRows: 17, OperatorNum: 19, ScanBytes: 23, NetBytes: 29, ExprUnits: ruv2.ExprUnits{ExprJSON: 2, ExprRegexp: 3}}
	for engine, units := range []ruv2.StmtUnits{local, remote} {
		calculator.units = calculator.units.Add(units)
		calculator.recordOperatorUnits(statementRUEngine(engine), units)
		calculator.report.addOperator(statementRUEngine(engine), statementRUHashAgg, units)
	}
	calculator.units.WriteStatement, calculator.units.WriteKeys, calculator.units.WriteBytes = 1, 31, 37
	first, ok := calculator.finalize()
	require.True(t, ok)
	second, ok := calculator.finalize()
	require.True(t, ok)
	require.NotSame(t, first.report, second.report)
	require.NotSame(t, first.report, work)
	require.Equal(t, first, second)
	requireStatementRUReportConservation(t, first)
	require.Equal(t, float64(1), first.report.matrix()[statementRUTiDB][statementRUWrite].WriteStatement)
	require.Equal(t, float64(31), first.report.matrix()[statementRUTiKV][statementRUKVWrite].WriteKeys)
	require.Equal(t, float64(37), first.report.matrix()[statementRUTiKV][statementRUKVWrite].WriteBytes)
	terminal, ok := calculator.finalizeWithTerminalReport(work)
	require.True(t, ok)
	require.Same(t, work, terminal.report)
	require.Equal(t, first, terminal)
	work.reset()
	work.add(statementRUTiDB, statementRUHashAgg, local)
	require.Equal(t, first, second)
	requireStatementRUReportConservation(t, first)
	checks := []struct {
		engine, operator, unit string
		want, before           float64
	}{
		{"tidb", "hash_agg", metrics.LblRUV2UnitCPUWork, 2, 0},
		{"tidb", "hash_agg", metrics.LblRUV2UnitExprLike, 1, 0},
		{"tidb", "hash_agg", metrics.LblRUV2UnitExprHash, 1, 0},
		{"tikv", "hash_agg", metrics.LblRUV2UnitExprJSON, 2, 0},
		{"tikv", "hash_agg", metrics.LblRUV2UnitExprRegexp, 3, 0},
		{"tikv", "hash_agg", metrics.LblRUV2UnitScanBytes, 23, 0},
		{"tikv", "hash_agg", metrics.LblRUV2UnitNetBytes, 29, 0},
		{"tidb", "sql_frontend", metrics.LblRUV2UnitFrontendCompileBytes, 11, 0},
		{"tidb", "hash_agg", metrics.LblRUV2UnitHashStateRows, 3, 0},
		{"tidb", "hash_agg", metrics.LblRUV2UnitJoinOutputRows, 5, 0},
		{"tidb", "write", metrics.LblRUV2UnitWriteStatement, 1, 0},
		{"tidb", "hash_agg", metrics.LblRUV2UnitOperatorNum, 7, 0},
		{"tikv", "kv_write", metrics.LblRUV2UnitWriteKeys, 31, 0},
		{"tikv", "kv_write", metrics.LblRUV2UnitWriteBytes, 37, 0},
	}
	for i := range checks {
		c := &checks[i]
		c.before = testutil.ToFloat64(metrics.RUV2Unit.WithLabelValues(c.engine, c.operator, c.unit))
	}
	publishStatementRUMetricsSafely(first)
	for _, c := range checks {
		require.InDelta(t, c.want, testutil.ToFloat64(metrics.RUV2Unit.WithLabelValues(c.engine, c.operator, c.unit))-c.before, 1e-9, c.unit)
	}
	// The same input has exactly the same result without the full report.
	calculator.report = nil
	resultOnly, ok := calculator.finalize()
	require.True(t, ok)
	require.Equal(t, first.result, resultOnly.result)
	require.Equal(t, first.engineRU, resultOnly.engineRU)
	require.Nil(t, resultOnly.report)

	t.Run("expression formula by engine", func(t *testing.T) {
		const engine = "2 * expr_like + 3 * expr_json + 5 * expr_regexp + 7 * expr_hash"
		useStatementRUFormula(t, engine, engine, engine)
		priced, ok := calculator.finalize()
		require.True(t, ok)
		require.Equal(t, statementRUEngineResult{TiDB: 9, TiKV: 21}, priced.engineRU)
		require.Equal(t, 30.0, priced.result.TotalRU)
	})
}

type failingStatementRUFormula struct {
	panics bool
}

func (f failingStatementRUFormula) Calculate(StatementUnits) (float64, float64, float64, float64, error) {
	if f.panics {
		panic("test formula panic")
	}
	return 0, 0, 0, 0, errors.New("test formula error")
}

func TestStatementRUFullReportReuse(t *testing.T) {
	// Pin one buffer across sequential statements even if the pool drops
	// its contents between calls (in particular under the race detector).
	work := &statementRUFullReport{}
	pool, formula := statementRUReportPool, StatementRUFormulaCalculator
	statementRUReportPool = &sync.Pool{New: func() any { return work }}
	t.Cleanup(func() { statementRUReportPool, StatementRUFormulaCalculator = pool, formula })

	original := metrics.RUV2Unit
	metrics.RUV2Unit = newStatementRUUnitVectorForTest()
	t.Cleanup(func() { metrics.RUV2Unit = original })
	totalBefore := testutil.ToFloat64(metrics.RUV2Total)
	for _, reason := range []statementRUFailureReason{statementRUInvalid, statementRUPanic} {
		// Fail after walking enough operators to populate overflow.
		f := newStatementRUSimpleSelectFixture(t)
		flat, stats := newStatementRUForestBenchmark(t, 2, 2)
		f.stmt.Plan = flat.Main[0].Origin
		sc := f.stmt.Ctx.GetSessionVars().StmtCtx
		sc.SetPlan(f.stmt.Plan)
		sc.SetFlatPlan(flat)
		sc.RuntimeStatsColl = stats
		failure := metrics.RUV2Statements.WithLabelValues("failed", string(reason))
		failedBefore := testutil.ToFloat64(failure)
		StatementRUFormulaCalculator = failingStatementRUFormula{panics: reason == statementRUPanic}
		f.stmt.RecordStatementRUFinalOutcome(true)
		require.Zero(t, f.stmt.finishStatementRU(nil))
		require.Zero(t, f.stmt.finishStatementRU(nil))
		require.Equal(t, failedBefore+1, testutil.ToFloat64(failure))
		require.Zero(t, work.count)
		require.Zero(t, work.slots)
		require.Empty(t, work.overflow)
		require.Positive(t, cap(work.overflow))
	}
	StatementRUFormulaCalculator = formula
	require.Equal(t, totalBefore, testutil.ToFloat64(metrics.RUV2Total))
	require.Zero(t, testutil.CollectAndCount(metrics.RUV2Unit))

	// The next statement must publish only its own entries. Calibration is
	// the last synchronous consumer and must still see the populated buffer.
	f := newStatementRUSimpleSelectFixture(t)
	vars := f.stmt.Ctx.GetSessionVars()
	sc := vars.StmtCtx
	want, ok := calculateStatementRU(sc.GetFlatPlan().(*plannercore.FlatPhysicalPlan), sc.RuntimeStatsColl,
		vars.RUV2Metrics, statementRUWriteSnapshot{}, f.owner.calculationSetup, true)
	require.True(t, ok)
	var observed [statementRUEngineCount][statementRUOperatorCount]ruv2.StmtUnits
	observeStatementRUCalibrationForTest(t, func(statementRUCalibrationSnapshot) { observed = work.matrix() })
	f.stmt.RecordStatementRUFinalOutcome(true)
	require.Equal(t, want.result.TotalRU, f.stmt.finishStatementRU(nil))
	require.Equal(t, want.report.matrix(), observed)
	series := 0
	for i := range want.report.count {
		entry := want.report.at(i)
		for _, unit := range statementRUUnitValues(&entry.units) {
			if unit.value != 0 {
				series++
				counter := metrics.RUV2Unit.WithLabelValues(statementRUEngineNames[entry.engine], statementRUOperatorNames[entry.operator], unit.name)
				require.Equal(t, unit.value, testutil.ToFloat64(counter), unit.name)
			}
		}
	}
	require.Equal(t, series, testutil.CollectAndCount(metrics.RUV2Unit))
	require.Zero(t, work.count)
	require.Zero(t, work.slots)
	require.Empty(t, work.overflow)
}

func TestStatementRUReportingFailures(t *testing.T) {
	for _, full := range []bool{false, true} {
		for _, tc := range []struct {
			name    string
			status  string
			reason  statementRUFailureReason
			prepare func(statementRUSimpleSelectFixture)
			abort   bool
			err     error
		}{
			{name: "statement error", status: "failed", reason: statementRUStatementError, err: errors.New("statement failed")},
			{name: "abort", status: "failed", reason: statementRUStatementError, abort: true},
			{name: "early close", status: "failed", reason: statementRUNotFinished, prepare: func(f statementRUSimpleSelectFixture) { f.owner.rootEOF.Store(false) }},
			{name: "invalid plan", status: "failed", reason: statementRUInvalid, prepare: func(f statementRUSimpleSelectFixture) { f.stmt.Plan = nil }},
			{name: "unsupported plan", status: "skipped", reason: statementRUUnsupported, prepare: func(f statementRUSimpleSelectFixture) {
				flat := f.stmt.Ctx.GetSessionVars().StmtCtx.GetFlatPlan().(*plannercore.FlatPhysicalPlan)
				flat.Main[0].Origin = &plannercore.Simple{}
				f.stmt.Plan = flat.Main[0].Origin
			}},
			{name: "ineligible", status: "skipped", reason: statementRUIneligible, prepare: func(f statementRUSimpleSelectFixture) { f.stmt.Ctx.GetSessionVars().InRestrictedSQL = true }},
		} {
			t.Run(tc.name+map[bool]string{false: "/result", true: "/full"}[full], func(t *testing.T) {
				fixture := newStatementRUSimpleSelectFixture(t)
				fixture.owner.calculationSetup.fullReport = full
				if tc.prepare != nil {
					tc.prepare(fixture)
				}
				counter := metrics.RUV2Statements.WithLabelValues(tc.status, string(tc.reason))
				before := testutil.ToFloat64(counter)
				billable := prometheus.NewRegistry()
				billable.MustRegister(metrics.RUV2ByEngine, metrics.RUV2Total, metrics.RUV2Unit)
				beforeUnits, err := billable.Gather()
				require.NoError(t, err)
				fixture.stmt.RecordStatementRUFinalOutcome(true)
				if tc.abort {
					fixture.stmt.abortStatementRU()
				}
				fixture.stmt.finishStatementRU(tc.err)
				fixture.stmt.finishStatementRU(nil)
				want := before
				if full {
					want++
				}
				require.Equal(t, want, testutil.ToFloat64(counter))
				afterUnits, err := billable.Gather()
				require.NoError(t, err)
				require.Equal(t, beforeUnits, afterUnits)
			})
		}
	}
}

type statementRUReporterForTest struct {
	resourcegroup.ConsumptionReporter
	group string
	ru    [3]float64
	calls int
}

func (r *statementRUReporterForTest) ReportRUV2Consumption(group string, tikv, tidb, tiflash float64) {
	r.group, r.ru = group, [3]float64{tikv, tidb, tiflash}
	r.calls++
}

type statementRUReportingContextForTest struct {
	*mock.Context
	reporter *statementRUReporterForTest
}

func (c *statementRUReportingContextForTest) GetDistSQLCtx() *distsqlctx.DistSQLContext {
	ctx := c.Context.GetDistSQLCtx()
	ctx.RUConsumptionReporter = c.reporter
	ctx.ResourceGroupName = c.GetSessionVars().StmtCtx.ResourceGroupName
	return ctx
}

type statementRUConsumptionContextForTest struct {
	*mock.Context
	reporter resourcegroup.ConsumptionReporter
	group    string
	distSQL  int
}

func (c *statementRUConsumptionContextForTest) GetRUV2ConsumptionReporter() (resourcegroup.ConsumptionReporter, string) {
	return c.reporter, c.group
}

func (c *statementRUConsumptionContextForTest) GetDistSQLCtx() *distsqlctx.DistSQLContext {
	c.distSQL++
	return c.Context.GetDistSQLCtx()
}

func TestStatementRUConsumptionWithoutDistSQL(t *testing.T) {
	reporter := &statementRUReporterForTest{}
	ctx := &statementRUConsumptionContextForTest{Context: mock.NewContext(), reporter: reporter, group: "point"}
	stmt := &ExecStmt{Ctx: ctx}
	result := statementRUEngineResult{TiKV: 2, TiDB: 3, TiFlash: 5}
	reportStatementRUV2ConsumptionSafely(stmt, result)
	require.Zero(t, ctx.distSQL)
	require.Equal(t, "point", reporter.group)
	require.Equal(t, [3]float64{2, 3, 5}, reporter.ru)

	// No reporter or no group is authoritative. Neither warrants a DistSQL lookup.
	ctx.group = ""
	reportStatementRUV2ConsumptionSafely(stmt, result)
	ctx.reporter, ctx.group = nil, "point"
	reportStatementRUV2ConsumptionSafely(stmt, result)
	require.Equal(t, 1, reporter.calls)
	require.Zero(t, ctx.distSQL)
}

func (calculator *statementRUCalculator) recordOperatorUnits(engine statementRUEngine, units ruv2.StmtUnits) {
	compute := &calculator.compute[engine]
	compute.cpuWork += units.CPUWork
	compute.ExprLike += units.ExprLike
	compute.ExprJSON += units.ExprJSON
	compute.ExprRegexp += units.ExprRegexp
	compute.ExprHash += units.ExprHash
	compute.hashStateRows += units.HashStateRows
	compute.operatorNum += units.OperatorNum
}
