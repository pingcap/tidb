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

package executor_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/tidb/pkg/config"
	"github.com/pingcap/tidb/pkg/config/kerneltype"
	"github.com/pingcap/tidb/pkg/executor"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/metrics"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/resourcegroup/ruv2"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/sessionstates"
	"github.com/pingcap/tidb/pkg/sessiontxn"
	"github.com/pingcap/tidb/pkg/store/mockstore/unistore"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/util/plancodec"
	"github.com/pingcap/tidb/pkg/util/sqlexec"
	"github.com/pingcap/tidb/pkg/util/sqlkiller"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/tikvrpc"
)

const (
	statementRUOwnerInstallFailpoint     = "github.com/pingcap/tidb/pkg/executor/observeStatementRUOwnerInstallForTest"
	statementRUCalibrationUnitsFailpoint = "github.com/pingcap/tidb/pkg/executor/observeStatementRUCalibrationUnitsForTest"
)

type statementRUObservation struct {
	stmt  *executor.ExecStmt
	owner *executor.StatementRUOwnerObservationForTest
}

func observeInstalledStatementRUOwner(stmt *executor.ExecStmt) *statementRUObservation {
	return &statementRUObservation{
		stmt:  stmt,
		owner: executor.ObserveStatementRUOwnerForTest(stmt),
	}
}

func requireStatementRUTerminalFlatPlan(t *testing.T, stmt *executor.ExecStmt) *plannercore.FlatPhysicalPlan {
	t.Helper()
	require.NotNil(t, stmt)
	require.NotNil(t, stmt.Ctx)
	flat, ok := stmt.Ctx.GetSessionVars().StmtCtx.GetFlatPlan().(*plannercore.FlatPhysicalPlan)
	require.True(t, ok)
	require.NotNil(t, flat)
	return flat
}

func countStatementRUFlatOccurrences(flat *plannercore.FlatPhysicalPlan) (total, scalar int) {
	if flat == nil {
		return 0, 0
	}
	countTree := func(tree plannercore.FlatPlanTree) int {
		count := 0
		for _, operator := range tree {
			if operator != nil && operator.Origin != nil {
				count++
			}
		}
		return count
	}
	total += countTree(flat.Main)
	for _, tree := range flat.CTEs {
		total += countTree(tree)
	}
	for _, tree := range flat.ScalarSubQueries {
		count := countTree(tree)
		total += count
		scalar += count
	}
	return total, scalar
}

func isStatementRUPlanType[T base.Plan](plan base.Plan) bool {
	_, ok := plan.(T)
	return ok
}

func drainStatementRURecordSet(t *testing.T, rs sqlexec.RecordSet) error {
	t.Helper()
	chk := rs.NewChunk(nil)
	for {
		chk.Reset()
		if err := rs.Next(context.Background(), chk); err != nil {
			return err
		}
		if chk.NumRows() == 0 {
			return nil
		}
	}
}

func enableStatementRUExecutionInfo(t *testing.T) {
	t.Helper()
	if !kerneltype.IsNextGen() {
		t.Skip("statement RU collection requires NextGen")
	}
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) { cfg.RUV2.ReportMode = config.RUReportModeFull })
	original := config.GetGlobalConfig().Instance.EnableCollectExecutionInfo.Load()
	config.GetGlobalConfig().Instance.EnableCollectExecutionInfo.Store(true)
	t.Cleanup(func() {
		config.GetGlobalConfig().Instance.EnableCollectExecutionInfo.Store(original)
	})
}

func TestStatementRUAnalyzeNoDelayLifecycle(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(a int primary key, b int, index idx_b(b))")
	tk.MustExec("insert into t values (1, 10), (2, 20), (3, 30)")

	var observation *statementRUObservation
	testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
		if stmt.Ctx == tk.Session() {
			observation = observeInstalledStatementRUOwner(stmt)
		}
	})
	type calibrationObservation struct {
		count     int
		state     string
		scanBytes float64
	}
	connectionID := tk.Session().GetSessionVars().ConnectionID
	var calibration calibrationObservation
	testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
		if observedConnectionID != connectionID {
			return
		}
		calibration.count++
		calibration.state = state
		calibration.scanBytes = units.ScanBytes
	})

	tk.MustExec("analyze table t")
	require.NotNil(t, observation)
	require.NotNil(t, observation.owner)
	require.True(t, observation.owner.ConsumedForTest())
	require.True(t, observation.owner.RecordedSuccessForTest())
	analyzePlan, ok := observation.stmt.Plan.(*plannercore.Analyze)
	require.True(t, ok)
	require.Positive(t, analyzePlan.ID())
	flat := requireStatementRUTerminalFlatPlan(t, observation.stmt)
	require.Len(t, flat.Main, 1)
	require.Same(t, analyzePlan, flat.Main[0].Origin)

	runtimeStats := observation.stmt.Ctx.GetSessionVars().StmtCtx.RuntimeStatsColl
	detail, found := runtimeStats.GetCopScanDetail(analyzePlan.ID())
	require.True(t, found)
	require.NotNil(t, detail)
	scanBytes, found := runtimeStats.GetAnalyzeScanBytes(analyzePlan.ID())
	require.True(t, found)
	require.Positive(t, scanBytes)
	require.Equal(t, float64(detail.TotalKeysSize), scanBytes)
	execDetail := observation.stmt.Ctx.GetSessionVars().StmtCtx.GetExecDetails()
	require.NotNil(t, execDetail.ScanDetail)
	require.Equal(t, detail.ProcessedKeys, execDetail.ScanDetail.ProcessedKeys)
	require.Equal(t, detail.ProcessedKeysSize, execDetail.ScanDetail.ProcessedKeysSize)

	binaryPlan := observation.stmt.GetBinaryPlan()
	require.NotEmpty(t, binaryPlan)
	decoded, err := plancodec.DecodeBinaryPlan(binaryPlan)
	require.NoError(t, err)
	require.Contains(t, decoded, "Analyze")
	require.Contains(t, decoded, "cop_task:")

	require.Equal(t, 1, calibration.count)
	require.Equal(t, "incomplete", calibration.state)
	require.InDelta(t, scanBytes, calibration.scanBytes, 1e-9)

	rows := tk.MustQuery("select tidb_decode_binary_plan(?)", binaryPlan).Rows()
	require.Len(t, rows, 1)
	require.Len(t, rows[0], 1)
	decodedBySQL, ok := rows[0][0].(string)
	require.True(t, ok)
	require.Contains(t, decodedBySQL, "Analyze")
	require.Contains(t, decodedBySQL, "cop_task:")
}

func TestStatementRUWrappedStatements(t *testing.T) {
	enableStatementRUExecutionInfo(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ru_wrapped(id int primary key, v int)")
	tk.MustExec("insert into ru_wrapped values (1, 10), (2, 20)")

	// UniStore Get responses need explicit scan details for point RU accounting.
	responseHook := func(_ *tikvrpc.Request, resp *tikvrpc.Response) {
		if get, ok := resp.Resp.(*kvrpcpb.GetResponse); ok {
			get.ExecDetailsV2 = &kvrpcpb.ExecDetailsV2{ScanDetailV2: &kvrpcpb.ScanDetailV2{
				TotalVersions: 2, ProcessedVersions: 1, ProcessedVersionsSize: 37,
			}}
		}
	}
	unistore.UnistoreRPCClientResponseHook.Store(&responseHook)
	t.Cleanup(func() { unistore.UnistoreRPCClientResponseHook.Store(nil) })
	testfailpoint.Enable(t,
		"github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCClientResponseHook", "return(true)")

	var observation *statementRUObservation
	testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
		if stmt.Ctx == tk.Session() {
			observation = observeInstalledStatementRUOwner(stmt)
		}
	})
	var count int
	var writeStatement, writeKeys, writeBytes, scanBytes, operatorNum float64
	connectionID := tk.Session().GetSessionVars().ConnectionID
	testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedID uint64, _ string, units ruv2.StmtUnits) {
		if observedID == connectionID {
			count++
			writeStatement, writeKeys, writeBytes, scanBytes, operatorNum = units.WriteStatement, units.WriteKeys, units.WriteBytes, units.ScanBytes, units.OperatorNum
		}
	})

	for _, binary := range []bool{false, true} {
		t.Run(fmt.Sprintf("prepared analyze binary=%v", binary), func(t *testing.T) {
			var run func()
			if binary {
				id, _, _, err := tk.Session().PrepareStmt("analyze table ru_wrapped")
				require.NoError(t, err)
				run = func() {
					rs, err := tk.Session().ExecutePreparedStmt(context.Background(), id, nil)
					require.NoError(t, err)
					require.Nil(t, rs)
				}
				defer func() { require.NoError(t, tk.Session().DropPreparedStmt(id)) }()
			} else {
				tk.MustExec("prepare ru_analyze from 'analyze table ru_wrapped'")
				defer tk.MustExec("deallocate prepare ru_analyze")
				run = func() { tk.MustExec("execute ru_analyze") }
			}
			for range 2 {
				before := count
				run()
				require.NotNil(t, observation.owner)
				require.True(t, observation.owner.ConsumedForTest())
				require.Equal(t, before+1, count)
				require.Positive(t, operatorNum)
				require.Zero(t, writeStatement)
			}
		})
	}

	for _, format := range []string{"", "format='brief' ", "format='ru' "} {
		for _, explicitTxn := range []bool{false, true} {
			for _, tc := range []struct {
				sql   string
				write bool
			}{
				{"select sum(v) from ru_wrapped", false},
				{"select v from ru_wrapped where id=1", false},
				{"insert into ru_wrapped values (3, 30)", true},
				{"replace into ru_wrapped values (1, 11)", true},
				{"update ru_wrapped set v=v+1 where id=1", true},
				{"delete from ru_wrapped where id=2", true},
			} {
				t.Run(fmt.Sprintf("%s%s explicitTxn=%v", format, tc.sql, explicitTxn), func(t *testing.T) {
					tk.MustExec("delete from ru_wrapped")
					tk.MustExec("insert into ru_wrapped values (1, 10), (2, 20)")
					if explicitTxn {
						tk.MustExec("begin")
						defer tk.MustExec("rollback")
					}
					before := count
					tk.MustQuery("explain analyze " + format + tc.sql)
					require.NotNil(t, observation.owner)
					require.True(t, observation.owner.ConsumedForTest())
					require.Equal(t, before+1, count)
					require.Positive(t, operatorNum)
					if tc.write {
						require.Equal(t, float64(1), writeStatement)
					} else {
						require.Zero(t, writeStatement)
						require.Positive(t, scanBytes)
					}
					if tc.write && !explicitTxn {
						require.Positive(t, writeKeys)
						require.Positive(t, writeBytes)
					} else {
						require.Zero(t, writeKeys)
						require.Zero(t, writeBytes)
					}
					if tc.write && explicitTxn {
						tk.MustExec("commit")
						require.Equal(t, before+2, count)
						require.Zero(t, writeStatement)
						require.Positive(t, writeKeys)
						require.Positive(t, writeBytes)
					}
				})
			}
		}
	}

	for _, binary := range []bool{false, true} {
		for _, sql := range []string{
			"explain analyze select sum(v) from ru_wrapped",
			"explain analyze update ru_wrapped set v=v+1 where id=1",
		} {
			t.Run(fmt.Sprintf("prepared %s binary=%v", sql, binary), func(t *testing.T) {
				var run func()
				if binary {
					id, _, _, err := tk.Session().PrepareStmt(sql)
					require.NoError(t, err)
					defer func() { require.NoError(t, tk.Session().DropPreparedStmt(id)) }()
					run = func() {
						rs, err := tk.Session().ExecutePreparedStmt(context.Background(), id, nil)
						require.NoError(t, err)
						require.NoError(t, drainStatementRURecordSet(t, rs))
						require.NoError(t, rs.Close())
					}
				} else {
					tk.MustExec("prepare ru_explain from '" + sql + "'")
					defer tk.MustExec("deallocate prepare ru_explain")
					run = func() { tk.MustQuery("execute ru_explain") }
				}
				for range 2 {
					before := count
					run()
					require.NotNil(t, observation.owner)
					require.True(t, observation.owner.ConsumedForTest())
					require.Equal(t, before+1, count)
					require.Positive(t, operatorNum)
				}
			})
		}
	}

	t.Run("failed explain analyze does not publish", func(t *testing.T) {
		before := count
		require.Error(t, tk.ExecToErr("explain analyze insert into ru_wrapped values (1, 99)"))
		require.Equal(t, before, count)
	})

	t.Run("unexecuted explain analyze does not publish", func(t *testing.T) {
		before := count
		rs, err := tk.Exec("explain analyze select sum(v) from ru_wrapped")
		require.NoError(t, err)
		require.NoError(t, rs.Close())
		require.Equal(t, before, count)
	})

	t.Run("plain explain does not bill its target", func(t *testing.T) {
		before := count
		tk.MustQuery("explain insert into ru_wrapped values (99, 99)")
		require.Equal(t, before, count)
		tk.MustQuery("select count(*) from ru_wrapped where id=99").Check(testkit.Rows("0"))
	})
}

func TestStatementRUResultSetTerminalOutcomes(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	t.Run("normal early termination", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table empty_outer(a int primary key, b int)")
		tk.MustExec("create table populated_inner(a int primary key, b int, key(b))")
		tk.MustExec("insert into populated_inner values (1,1),(2,2)")
		tk.MustExec("create table unsigned_inner(a bigint unsigned primary key, b int)")
		tk.MustExec("insert into unsigned_inner values(1,1)")
		tk.MustExec("create table range_outer(a int)")
		tk.MustExec("insert into range_outer values(-1)")
		tk.MustExec("create table repeat_outer(a int,b int)")
		tk.MustExec("insert into repeat_outer values(1,1),(2,1),(3,2)")
		var count atomic.Int64
		var hashRows atomic.Int64
		var scanBytes atomic.Int64
		connectionID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(id uint64, state string, units ruv2.StmtUnits) {
			if id == connectionID {
				require.Equal(t, "incomplete", state)
				hashRows.Store(int64(units.HashStateRows))
				scanBytes.Store(int64(units.ScanBytes))
				count.Add(1)
			}
		})
		tk.MustExec("set cte_max_recursion_depth=3000")
		tk.MustExec("create table many_groups(a int primary key, b int)")
		tk.MustExec("insert into many_groups with recursive c as (select 1 as n union all select n+1 from c where n<2000) select n,n from c")
		for _, tc := range []struct{ hint, operator string }{
			{"INL_JOIN(i)", "IndexJoin"},
			{"INL_HASH_JOIN(i)", "IndexHashJoin"},
		} {
			t.Run(tc.hint, func(t *testing.T) {
				query := "select /*+ " + tc.hint + " */ o.a from empty_outer o join populated_inner i on o.a=i.a"
				require.Contains(t, fmt.Sprint(tk.MustQuery("explain "+query).Rows()), tc.operator)
				count.Store(0)
				tk.MustQuery(query).Check(testkit.Rows())
				require.Equal(t, int64(1), count.Load(), "normal empty result must publish RU")
			})
		}
		for _, tc := range []struct{ name, operator, query string }{
			{"hash join limit", "HashJoin", "select /*+ HASH_JOIN(o,i) */ o.a from many_groups o join many_groups i on o.a=i.a limit 1"},
			{"lookup filtered outer", "IndexJoin", "select /*+ INL_JOIN(i) */ o.a,i.b from populated_inner o left join populated_inner i on o.a=i.a and o.b>100"},
			{"apply empty request", "Apply", "select o.a,(select /*+ NO_DECORRELATE() */ sum(i.b) from unsigned_inner i where i.a<o.a) from range_outer o"},
			{"apply synthetic outer row", "Apply", "select count(*),(select /*+ NO_DECORRELATE() */ sum(i.b) from populated_inner i where i.a>o.a) from empty_outer o where o.b=1"},
			{"cte empty seed", "CTE", "with recursive c as (select a from empty_outer union all select c.a+1 from c join populated_inner i on c.a=i.a where c.a<10) select * from c"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				require.Contains(t, fmt.Sprint(tk.MustQuery("explain "+tc.query).Rows()), tc.operator)
				count.Store(0)
				tk.MustQuery(tc.query)
				require.Equal(t, int64(1), count.Load(), "normal completion must publish RU")
			})
		}

		t.Run("Readers with empty scan results", func(t *testing.T) {
			tk.MustExec("create table reader_data(a int primary key, b int, c int, d int, key idx_b(b), key idx_c(c))")
			tk.MustExec("insert into reader_data values(1,1,1,1),(2,2,2,2)")
			var stmt *executor.ExecStmt
			testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(current *executor.ExecStmt) {
				if current.Ctx == tk.Session() {
					stmt = current
				}
			})
			for _, tc := range []struct {
				name, query string
				matches     func(base.Plan) bool
			}{
				{"TableReader", "select d from reader_data ignore index(idx_b,idx_c) where a>10", isStatementRUPlanType[*physicalop.PhysicalTableReader]},
				{"IndexReader", "select b from reader_data use index(idx_b) where b>10", isStatementRUPlanType[*physicalop.PhysicalIndexReader]},
				{"IndexLookUpReader", "select d from reader_data use index(idx_b) where b>10", isStatementRUPlanType[*physicalop.PhysicalIndexLookUpReader]},
				{"IndexMergeReader", "select /*+ USE_INDEX_MERGE(reader_data,idx_b,idx_c) */ d from reader_data where b>10 or c>10", isStatementRUPlanType[*physicalop.PhysicalIndexMergeReader]},
			} {
				t.Run(tc.name, func(t *testing.T) {
					count.Store(0)
					tk.MustQuery(tc.query).Check(testkit.Rows())
					require.Equal(t, int64(1), count.Load(), "empty scan results must publish RU")
					flat := requireStatementRUTerminalFlatPlan(t, stmt)
					var reader base.Plan
					for _, op := range flat.Main {
						if op.IsRoot && tc.matches(op.Origin) {
							reader = op.Origin
						}
					}
					require.NotNil(t, reader, "query must use %s", tc.name)
					coll := tk.Session().GetSessionVars().StmtCtx.RuntimeStatsColl
					require.Zero(t, coll.GetRootRowsSnapshot(reader.ID()).Rows)
					var scans []base.PhysicalPlan
					var skippedTable base.PhysicalPlan
					switch reader := reader.(type) {
					case *physicalop.PhysicalTableReader:
						scans = append(scans, reader.TablePlan)
					case *physicalop.PhysicalIndexReader:
						scans = append(scans, reader.IndexPlan)
					case *physicalop.PhysicalIndexLookUpReader:
						scans = append(scans, reader.IndexPlan)
						skippedTable = reader.TablePlan
						require.NotNil(t, skippedTable)
					case *physicalop.PhysicalIndexMergeReader:
						require.Len(t, reader.PartialPlansRaw, 2)
						scans = append(scans, reader.PartialPlansRaw...)
						skippedTable = reader.TablePlan
						require.NotNil(t, skippedTable)
					}
					for _, scan := range scans {
						rows := coll.GetCopRowsSnapshot(scan.ID())
						require.True(t, rows.Observed(), "the scan must execute and report an empty result")
						require.Zero(t, rows.Rows)
					}
					if skippedTable != nil {
						for _, op := range physicalop.FlattenListPushDownPlan(skippedTable) {
							require.False(t, coll.GetCopRowsSnapshot(op.ID()).Observed(), "empty index results must not execute the table side")
							_, found := coll.GetCopScanDetail(op.ID())
							require.False(t, found, "the skipped table side must have no scan details")
						}
					}
				})
			}
		})

		for _, version := range []string{"legacy", "optimized"} {
			t.Run("empty hash build "+version, func(t *testing.T) {
				tk.MustExec("set tidb_hash_join_version='" + version + "'")
				count.Store(0)
				tk.MustQuery("select /*+ HASH_JOIN(o,i) HASH_JOIN_BUILD(i) */ o.a from many_groups o join empty_outer i on o.a=i.a").Check(testkit.Rows())
				require.Equal(t, int64(1), count.Load())
				require.Zero(t, hashRows.Load())
				require.Positive(t, scanBytes.Load(), "the first probe fetch must remain chargeable")
			})
		}

		t.Run("union limit with deferred aggregation", func(t *testing.T) {
			tk.MustExec("set tidb_executor_concurrency=1")
			count.Store(0)
			rows := tk.MustQuery("select a from many_groups union all select sum(b) from populated_inner limit 1").Rows()
			require.Len(t, rows, 1)
			require.Equal(t, int64(1), count.Load())
			require.Positive(t, scanBytes.Load())
		})

		t.Run("shared CTE with skipped consumers", func(t *testing.T) {
			var stmt *executor.ExecStmt
			testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(current *executor.ExecStmt) {
				if current.Ctx == tk.Session() {
					stmt = current
				}
			})
			cte := "with c as (select /*+ HASH_AGG() */ b,sum(a) total from populated_inner group by b) "
			count.Store(0)
			tk.MustQuery(cte + "select o.a,(select /*+ NO_DECORRELATE() */ sum(total) from c where c.b<o.b),(select /*+ NO_DECORRELATE() */ sum(total) from c where c.b>o.b) from empty_outer o").Check(testkit.Rows())
			require.Equal(t, int64(1), count.Load())
			require.Len(t, plannercore.FlattenPhysicalPlan(stmt.Plan, false).CTEs, 1)
			require.Zero(t, hashRows.Load(), "an unopened producer constructs no groups")

			tk.MustQuery(cte + "select total from c union all select total from c").Sort().Check(testkit.Rows("1", "1", "2", "2"))
			wantHashRows, wantScanBytes := hashRows.Load(), scanBytes.Load()
			require.Positive(t, wantHashRows)
			count.Store(0)
			tk.MustQuery(cte + "select total from c union all select (select /*+ NO_DECORRELATE() */ sum(total) from c where c.b<o.b) from empty_outer o").Sort().Check(testkit.Rows("1", "2"))
			require.Equal(t, int64(1), count.Load())
			require.Len(t, plannercore.FlattenPhysicalPlan(stmt.Plan, false).CTEs, 1)
			require.Equal(t, wantHashRows, hashRows.Load())
			require.Equal(t, wantScanBytes, scanBytes.Load(), "a skipped consumer must not erase or duplicate producer scans")
		})

		for _, concurrency := range []string{"1", "4"} {
			t.Run("hash agg partial output concurrency "+concurrency, func(t *testing.T) {
				tk.MustExec("set tidb_hashagg_partial_concurrency=" + concurrency)
				tk.MustExec("set tidb_hashagg_final_concurrency=" + concurrency)
				count.Store(0)
				rows := tk.MustQuery("select /*+ HASH_AGG() */ b,count(*) from many_groups group by b limit 1").Rows()
				require.Len(t, rows, 1)
				require.Equal(t, "1", rows[0][1])
				require.Equal(t, int64(1), count.Load())
				if concurrency == "1" {
					// Both the TiKV partial aggregate and root aggregate build 2000 groups.
					require.Equal(t, int64(4000), hashRows.Load(), "all serial groups were built before the first output")
				} else {
					require.Greater(t, hashRows.Load(), int64(2000))
					require.LessOrEqual(t, hashRows.Load(), int64(4000))
				}
			})
		}

		for _, parallel := range []string{"off", "on"} {
			t.Run("deferred apply parallel "+parallel, func(t *testing.T) {
				tk.MustExec("set tidb_enable_parallel_apply=" + parallel)
				tk.MustExec("set tidb_executor_concurrency=4")
				count.Store(0)
				tk.MustQuery("select o.a,(select /*+ NO_DECORRELATE() */ sum(i.b) from populated_inner i where i.b<o.b) from empty_outer o").Check(testkit.Rows())
				require.Equal(t, int64(1), count.Load(), "an unopened inner must publish known zero")
				if parallel == "on" {
					checkApplyPlan(t, tk, "select o.a,(select /*+ NO_DECORRELATE() */ sum(i.b) from populated_inner i where i.b<o.b) from empty_outer o", 4)
				}
				count.Store(0)
				tk.MustQuery("select o.a,(select /*+ NO_DECORRELATE() */ sum(i.b) from populated_inner i where i.b<o.b) from repeat_outer o").Sort().Check(testkit.Rows("1 <nil>", "2 <nil>", "3 1"))
				require.Equal(t, int64(1), count.Load(), "repeated keys and inner opens must retain actual work")
			})
		}

		t.Run("explain freezes after producer close", func(t *testing.T) {
			rows := tk.MustQuery("explain analyze format='ru' select /*+ HASH_AGG() */ b,count(*) from many_groups group by b limit 1").Rows()
			for _, row := range rows {
				require.NotEmpty(t, row[3], "missing RU after normal stop: %v", rows)
			}
		})
	})

	t.Run("producer plans publish only supported operator trees", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(a int primary key, b int, c int, index idx_b(b), index idx_c(c))")
		tk.MustExec("insert into t values (1, 10, 100), (2, 20, 200), (3, 30, 300)")
		tk.MustExec("create table ru_join(a int, b int, index(a))")
		tk.MustExec("insert into ru_join values (1,1), (1,2), (1,3), (2,null), (null,1)")
		tk.MustExec("create table nullable_join(a int)")
		tk.MustExec("insert into nullable_join values (1), (null), (2)")
		tk.MustExec("create table naaj_a(a int, b int, c int)")
		tk.MustExec("create table naaj_b(a int, b int, c int)")
		tk.MustExec("insert into naaj_a values (1, 1, 1)")
		tk.MustExec("insert into naaj_b values (1, 2, 2), (1, null, 3)")
		tk.MustExec("set @@tidb_enable_non_prepared_plan_cache = off")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx == tk.Session() {
				observation = observeInstalledStatementRUOwner(stmt)
			}
		})
		type calibrationObservation struct {
			count          int
			state          string
			cpuWork        float64
			scanBytes      float64
			netBytes       float64
			frontendBytes  float64
			hashStateRows  float64
			joinOutputRows float64
		}
		connectionID := tk.Session().GetSessionVars().ConnectionID
		var calibrationMu sync.Mutex
		var calibration calibrationObservation
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
			if observedConnectionID != connectionID {
				return
			}
			calibrationMu.Lock()
			defer calibrationMu.Unlock()
			calibration.count++
			calibration.state = state
			calibration.cpuWork = units.CPUWork
			calibration.scanBytes = units.ScanBytes
			calibration.netBytes = units.NetBytes
			calibration.frontendBytes = units.FrontendCompileBytes
			calibration.hashStateRows = units.HashStateRows
			calibration.joinOutputRows = units.JoinOutputRows
		})
		type operatorExpectation func(base.Plan) bool
		type operatorTestCase struct {
			name           string
			before         []string
			after          []string
			query          string
			rows           [][]any
			expectOperator operatorExpectation
			sortRows       bool
			wantPublish    bool
			wantCPUWork    bool
			wantExactCPU   float64
			wantHashState  bool
			wantHashRows   float64
			wantJoinOutput bool
			wantJoinedRows float64
			wantRootAndCop bool
			wantBuildSide  string
		}
		testCases := []operatorTestCase{
			{name: "MemTable", query: "select concat(table_name, '') from information_schema.tables where table_schema = 'test' and table_name = 't'", rows: testkit.Rows("t"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalMemTable], wantPublish: true, wantCPUWork: true},
			{name: "Selection", query: "select * from t ignore index (idx_b) where b > 10", rows: testkit.Rows("2 20 200", "3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalSelection], sortRows: true, wantPublish: true, wantCPUWork: true},
			{name: "Sort", query: "select * from t ignore index (idx_b) order by b desc", rows: testkit.Rows("3 30 300", "2 20 200", "1 10 100"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalSort], wantPublish: true, wantCPUWork: true},
			{name: "TopN", query: "select * from t ignore index (idx_b) order by b desc limit 2", rows: testkit.Rows("3 30 300", "2 20 200"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalTopN], wantPublish: true, wantCPUWork: true},
			{name: "Limit", query: "select * from t ignore index (idx_b) limit 2", rows: testkit.Rows("1 10 100", "2 20 200"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalLimit], wantPublish: true, wantCPUWork: true},
			{name: "IndexReader", query: "select b from t use index (idx_b) where b >= 20", rows: testkit.Rows("20", "30"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexReader], sortRows: true, wantPublish: true},
			{name: "IndexLookup", query: "select * from t use index (idx_b) where b >= 20", rows: testkit.Rows("2 20 200", "3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexLookUpReader], sortRows: true, wantPublish: true},
			{name: "IndexMergeReader", query: "select /*+ USE_INDEX_MERGE(t, idx_b, idx_c) */ * from t where b = 10 or c = 200", rows: testkit.Rows("1 10 100", "2 20 200"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexMergeReader], sortRows: true, wantPublish: true},
			{name: "UnionScan", before: []string{"begin", "insert into t values (4, 40, 400)"}, after: []string{"rollback"}, query: "select * from t ignore index (idx_b, idx_c) where a >= 3", rows: testkit.Rows("3 30 300", "4 40 400"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalUnionScan], sortRows: true, wantPublish: true, wantCPUWork: true},
			{name: "HashJoin optimized", before: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ HASH_JOIN(t1, t2) */ * from t t1 join t t2 on t1.a = t2.a", rows: testkit.Rows("1 10 100 1 10 100", "2 20 200 2 20 200", "3 30 300 3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], sortRows: true, wantPublish: true, wantCPUWork: true, wantHashState: true, wantJoinOutput: true},
			{name: "HashJoin legacy", before: []string{"set tidb_hash_join_version = 'legacy'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ HASH_JOIN(t1, t2) */ * from t t1 join t t2 on t1.a = t2.a", rows: testkit.Rows("1 10 100 1 10 100", "2 20 200 2 20 200", "3 30 300 3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], sortRows: true, wantPublish: true, wantCPUWork: true, wantHashState: true, wantJoinOutput: true},
			{name: "HashJoin legacy excludes ordinary null keys", before: []string{"set tidb_hash_join_version = 'legacy'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ HASH_JOIN(n1, n2) */ * from nullable_join n1 join nullable_join n2 on n1.a = n2.a", rows: testkit.Rows("1 1", "2 2"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], sortRows: true, wantPublish: true, wantCPUWork: true, wantHashState: true, wantHashRows: 2, wantJoinOutput: true},
			{name: "HashJoin legacy NAAJ includes null bucket", before: []string{"set tidb_hash_join_version = 'legacy'", "set tidb_enable_null_aware_anti_join = on"}, after: []string{"set tidb_enable_null_aware_anti_join = default", "set tidb_hash_join_version = 'optimized'"}, query: "select * from naaj_a where (a, b) not in (select a, b from naaj_b)", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], wantPublish: true, wantCPUWork: true, wantHashState: true, wantHashRows: 2},
			{name: "MergeJoin", query: "select /*+ MERGE_JOIN(t1, t2) */ * from t t1 join t t2 on t1.a = t2.a", rows: testkit.Rows("1 10 100 1 10 100", "2 20 200 2 20 200", "3 30 300 3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalMergeJoin], sortRows: true, wantPublish: true, wantCPUWork: true, wantJoinOutput: true},
			{name: "IndexJoin", query: "select /*+ INL_JOIN(t1, t2) */ * from t t1 join t t2 on t1.a = t2.a", rows: testkit.Rows("1 10 100 1 10 100", "2 20 200 2 20 200", "3 30 300 3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexJoin], sortRows: true, wantPublish: true, wantCPUWork: true, wantJoinOutput: true},
			{name: "IndexHashJoin", query: "select /*+ INL_HASH_JOIN(t1, t2) */ * from t t1 join t t2 on t1.a = t2.a", rows: testkit.Rows("1 10 100 1 10 100", "2 20 200 2 20 200", "3 30 300 3 30 300"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexHashJoin], sortRows: true, wantPublish: true, wantCPUWork: true, wantJoinOutput: true},
			{name: "HashJoin optimized other condition", before: []string{"set tidb_hash_join_version = 'optimized'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ HASH_JOIN(t1, t2) */ * from ru_join t1 join ru_join t2 on t1.a = t2.a and t1.b + t2.b < 0", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], wantPublish: true, wantCPUWork: true, wantJoinedRows: 10},
			{name: "HashJoin legacy other condition", before: []string{"set tidb_hash_join_version = 'legacy'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ HASH_JOIN(t1, t2) */ * from ru_join t1 join ru_join t2 on t1.a = t2.a and t1.b + t2.b < 0", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], wantPublish: true, wantCPUWork: true, wantJoinedRows: 10},
			{name: "MergeJoin other condition", before: []string{"set tidb_hash_join_version = 'optimized'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ MERGE_JOIN(t1, t2) */ * from ru_join t1 join ru_join t2 on t1.a = t2.a and t1.b + t2.b < 0", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalMergeJoin], wantPublish: true, wantCPUWork: true, wantJoinedRows: 10},
			{name: "IndexJoin other condition", before: []string{"set tidb_hash_join_version = 'optimized'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ INL_JOIN(t1, t2) */ * from ru_join t1 join ru_join t2 on t1.a = t2.a and t1.b + t2.b < 0", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexJoin], wantPublish: true, wantCPUWork: true, wantJoinedRows: 10},
			{name: "IndexHashJoin other condition", before: []string{"set tidb_hash_join_version = 'optimized'"}, after: []string{"set tidb_hash_join_version = 'optimized'"}, query: "select /*+ INL_HASH_JOIN(t1, t2) */ * from ru_join t1 join ru_join t2 on t1.a = t2.a and t1.b + t2.b < 0", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalIndexHashJoin], wantPublish: true, wantCPUWork: true, wantJoinedRows: 10},
			{name: "HashJoin Cartesian other condition", query: "select /*+ HASH_JOIN(t1,t2) */ * from t t1 join t t2 on t1.b+t2.b<0", rows: testkit.Rows(), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin], wantPublish: true, wantJoinedRows: 9, wantExactCPU: 18},
			{name: "HashAgg parallel", query: "select /*+ HASH_AGG() */ count(*) from t group by b", rows: testkit.Rows("1", "1", "1"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashAgg], sortRows: true, wantPublish: true, wantCPUWork: true, wantHashState: true, wantHashRows: 6, wantRootAndCop: true},
			{name: "HashAgg serial", before: []string{"set tidb_hashagg_partial_concurrency = 1", "set tidb_hashagg_final_concurrency = 1"}, after: []string{"set tidb_hashagg_partial_concurrency = default", "set tidb_hashagg_final_concurrency = default"}, query: "select /*+ HASH_AGG() */ count(*) from t group by b", rows: testkit.Rows("1", "1", "1"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashAgg], sortRows: true, wantPublish: true, wantCPUWork: true, wantHashState: true, wantHashRows: 6, wantRootAndCop: true},
			{name: "StreamAgg", query: "select /*+ STREAM_AGG() */ count(*) from t group by b", rows: testkit.Rows("1", "1", "1"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalStreamAgg], sortRows: true, wantPublish: true, wantCPUWork: true, wantRootAndCop: true},
			{name: "Projection", query: "select b + 1 from t ignore index (idx_b)", rows: testkit.Rows("11", "21", "31"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalProjection], sortRows: true, wantPublish: true, wantCPUWork: true},
			{name: "Window", query: "select row_number() over () from t ignore index (idx_b, idx_c)", rows: testkit.Rows("1", "2", "3"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalWindow], sortRows: true, wantPublish: true, wantCPUWork: true},
			{name: "Shuffle Window", query: "select sum(a) over(partition by a order by b) from t ignore index (idx_b, idx_c)", rows: testkit.Rows("1", "2", "3"), expectOperator: isStatementRUPlanType[*physicalop.PhysicalShuffle], sortRows: true, wantPublish: true, wantCPUWork: true},
		}
		for _, version := range []string{"legacy", "optimized"} {
			for _, buildSide := range []string{"t1", "t2"} {
				for _, tc := range []struct {
					name       string
					query      string
					rows       [][]any
					joinedRows float64
				}{
					{"outer other condition", "select %s t1.a,t1.b,t2.a from ru_join t1 left join ru_join t2 on t1.a=t2.a and t1.b+t2.b<0", testkit.Rows("1 1 <nil>", "1 2 <nil>", "1 3 <nil>", "2 <nil> <nil>", "<nil> 1 <nil>"), 10},
					{"semi short circuit", "select %s t1.a,t1.b from ru_join t1 where exists(select 1 from ru_join t2 where t1.a=t2.a)", testkit.Rows("1 1", "1 2", "1 3", "2 <nil>"), 4},
					{"anti semi short circuit", "select %s t1.a,t1.b from ru_join t1 where not exists(select 1 from ru_join t2 where t1.a=t2.a)", testkit.Rows("<nil> 1"), 4},
					{"left outer semi other condition", "select %s t1.a,t1.b,exists(select 1 from ru_join t2 where t1.a=t2.a and t1.b+t2.b<0) from ru_join t1", testkit.Rows("1 1 0", "1 2 0", "1 3 0", "2 <nil> 0", "<nil> 1 0"), 10},
					{"left outer semi short circuit", "select %s t1.a,t1.b,exists(select 1 from ru_join t2 where t1.a=t2.a) from ru_join t1", testkit.Rows("1 1 1", "1 2 1", "1 3 1", "2 <nil> 1", "<nil> 1 0"), 4},
					{"semi other condition", "select %s t1.a,t1.b from ru_join t1 where exists(select 1 from ru_join t2 where t1.a=t2.a and t1.b+t2.b<0)", testkit.Rows(), 10},
					{"anti semi other condition", "select %s t1.a,t1.b from ru_join t1 where not exists(select 1 from ru_join t2 where t1.a=t2.a and t1.b+t2.b<0)", testkit.Rows("1 1", "1 2", "1 3", "2 <nil>", "<nil> 1"), 10},
				} {
					if version == "legacy" && buildSide == "t1" && tc.name != "outer other condition" {
						// The legacy planner only builds the inner side for semi joins.
						continue
					}
					if buildSide == "t1" && (tc.name == "left outer semi other condition" || tc.name == "left outer semi short circuit") {
						continue // Left outer semi joins only support building the right side.
					}
					buildHint := buildSide
					if buildSide == "t2" && tc.name != "outer other condition" {
						buildHint += "@sel_2"
					}
					testCases = append(testCases, operatorTestCase{
						name:   "HashJoin " + version + " build " + buildSide + " " + tc.name,
						before: []string{"set tidb_hash_join_version='" + version + "'"},
						after:  []string{"set tidb_hash_join_version='optimized'"},
						query:  fmt.Sprintf(tc.query, "/*+ HASH_JOIN_BUILD("+buildHint+") */"),
						rows:   tc.rows, sortRows: true, wantPublish: true,
						expectOperator: isStatementRUPlanType[*physicalop.PhysicalHashJoin],
						wantJoinedRows: tc.joinedRows, wantBuildSide: buildSide,
					})
				}
			}
		}
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				for _, sql := range tc.before {
					tk.MustExec(sql)
				}
				defer func() {
					for _, sql := range tc.after {
						tk.MustExec(sql)
					}
				}()
				observation = nil
				calibrationMu.Lock()
				calibration = calibrationObservation{}
				calibrationMu.Unlock()
				// Execute once: MustQuery replays information_schema queries to test extractors.
				result := tk.MustQueryWithContext(context.Background(), tc.query)
				if tc.sortRows {
					result = result.Sort()
				}
				result.Check(tc.rows)

				require.NotNil(t, observation)
				require.True(t, observation.owner.ConsumedForTest())
				require.True(t, observation.owner.RecordedSuccessForTest())
				flat := requireStatementRUTerminalFlatPlan(t, observation.stmt)
				runtimeStats := observation.stmt.Ctx.GetSessionVars().StmtCtx.RuntimeStatsColl
				planSummary := make([]string, 0, len(flat.Main))
				for index, operator := range flat.Main {
					if operator == nil || operator.Origin == nil {
						planSummary = append(planSummary, fmt.Sprintf("%d:<nil>", index))
						continue
					}
					if hashJoin, ok := operator.Origin.(*physicalop.PhysicalHashJoin); ok && tc.wantBuildSide != "" {
						require.Equal(t, tc.wantBuildSide == "t2", hashJoin.RightIsBuildSide())
					}
					rootRows := runtimeStats.GetPlanActRows(operator.Origin.ID())
					_, copRows := runtimeStats.GetCopCountAndRows(operator.Origin.ID())
					detail, detailFound := runtimeStats.GetCopScanDetail(operator.Origin.ID())
					planSummary = append(planSummary, fmt.Sprintf(
						"%d:%T(root=%v,store=%v,req=%v,label=%v,probe=%v,children=%v,rootRows=%d,copRows=%d,scanFound=%v,scan=[%d,%d,%d])",
						index,
						operator.Origin,
						operator.IsRoot,
						operator.StoreType,
						operator.ReqType,
						operator.Label,
						operator.IsINLProbeChild,
						operator.ChildrenIdx,
						rootRows,
						copRows,
						detailFound,
						detail.TotalKeys,
						detail.ProcessedKeys,
						detail.ProcessedKeysSize,
					))
				}
				require.True(t, slices.ContainsFunc(flat.Main, func(operator *plannercore.FlatOperator) bool {
					return operator != nil && operator.Origin != nil && tc.expectOperator(operator.Origin)
				}), "query plan does not contain expected operator: %s; flat plan: %v", tc.query, planSummary)
				if tc.wantRootAndCop {
					require.True(t, slices.ContainsFunc(flat.Main, func(operator *plannercore.FlatOperator) bool {
						return operator != nil && operator.IsRoot && tc.expectOperator(operator.Origin)
					}), "query plan does not contain expected root operator: %s; flat plan: %v", tc.query, planSummary)
					require.True(t, slices.ContainsFunc(flat.Main, func(operator *plannercore.FlatOperator) bool {
						return operator != nil && !operator.IsRoot && tc.expectOperator(operator.Origin)
					}), "query plan does not contain expected cop operator: %s; flat plan: %v", tc.query, planSummary)
				}

				calibrationMu.Lock()
				published := calibration
				calibrationMu.Unlock()
				if !tc.wantPublish {
					require.Zero(t, published.count)
					return
				}
				require.Equal(t, 1, published.count, "flat plan: %v", planSummary)
				require.Equal(t, "incomplete", published.state)
				normalizedSQL, _ := observation.stmt.Ctx.GetSessionVars().StmtCtx.SQLDigest()
				require.NotEmpty(t, normalizedSQL)
				require.Equal(t, float64(len(normalizedSQL)), published.frontendBytes)
				require.GreaterOrEqual(t, published.scanBytes, float64(0))
				require.GreaterOrEqual(t, published.netBytes, float64(0))
				if tc.wantExactCPU > 0 {
					require.Equal(t, tc.wantExactCPU, published.cpuWork)
				}
				if tc.wantCPUWork {
					require.Positive(t, published.cpuWork)
				}
				if tc.wantHashState {
					require.Positive(t, published.hashStateRows)
				}
				if tc.wantHashRows > 0 {
					require.Equal(t, tc.wantHashRows, published.hashStateRows)
				}
				if tc.wantJoinedRows > 0 {
					require.Equal(t, tc.wantJoinedRows, published.joinOutputRows)
				}
				if tc.wantJoinOutput {
					require.Positive(t, published.joinOutputRows)
				}
			})
		}
	})

	t.Run("Lock supports RU explain without changing statement eligibility", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table lock_ru(a int primary key, b int)")
		tk.MustExec("insert into lock_ru values (1, 10), (2, 20)")
		for _, mode := range []string{"optimistic", "pessimistic"} {
			t.Run(mode, func(t *testing.T) {
				tk.MustExec("begin " + mode)
				defer tk.MustExec("rollback")
				rows := tk.MustQuery("explain analyze format='ru' select * from lock_ru where a >= 1 for update").Rows()
				require.NotEmpty(t, rows)
				require.Contains(t, rows[0][0], "SelectLock")
				for _, row := range rows {
					require.NotEmpty(t, row[3], "missing RU for Lock tree: %v", rows)
				}
			})
		}
	})

	t.Run("explain analyze commit failure closes record set", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table commit_failure(a int primary key, b int)")
		tk.MustExec("insert into commit_failure values (1, 10)")
		tk.MustExec("set tidb_retry_limit = 0")
		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx == tk.Session() {
				observation = observeInstalledStatementRUOwner(stmt)
			}
		})
		var closeCount int
		var terminalErr error
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/observeCloseRecordSetForTest", func(stmt *executor.ExecStmt, err *error) {
			if stmt.Ctx == tk.Session() {
				closeCount++
				terminalErr = *err
			}
		})
		t.Run("injected commit error", func(t *testing.T) {
			testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/mockCommitError8942", "return(true)")
			before := testutil.ToFloat64(metrics.RUV2BySQLType.WithLabelValues("update"))
			rs, err := tk.Exec("explain analyze update commit_failure set b = b + 1 where a = 1")
			require.Error(t, err)
			require.Nil(t, rs)
			require.Equal(t, 1, closeCount)
			require.EqualError(t, terminalErr, err.Error())
			require.NotNil(t, observation)
			require.NotNil(t, observation.owner)
			require.True(t, observation.owner.ConsumedForTest())
			require.False(t, observation.owner.RecordedSuccessForTest())
			require.Equal(t, before, testutil.ToFloat64(metrics.RUV2BySQLType.WithLabelValues("update")))
			vars := tk.Session().GetSessionVars()
			require.Nil(t, vars.StmtCtx.CTEStorageMap)
			require.Nil(t, vars.MemTracker.SearchTrackerWithoutLock(vars.StmtCtx.MemTracker.Label()))
			require.Nil(t, vars.DiskTracker.SearchTrackerWithoutLock(vars.StmtCtx.DiskTracker.Label()))
		})
		tk.MustQuery("select b from commit_failure where a = 1").Check(testkit.Rows("10"))
	})

	t.Run("post-compile panic consumes owner", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})
		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(
			t,
			"github.com/pingcap/tidb/pkg/session/statementRUPostCompilePanicForTest",
			fmt.Sprintf("return(%d)", connID),
		)

		require.PanicsWithValue(t, "statement RU post-compile test panic", func() {
			_, _ = tk.Exec("select 1")
		})
		require.NotNil(t, observation)
		require.True(t, observation.owner.ConsumedForTest())

		observation.stmt.RecordStatementRUFinalOutcome(true)
		observation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the post-compile panic must consume the owner")
	})

	t.Run("aborted transaction early return consumes owner", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int)")

		var observation *statementRUObservation
		var lockExpire *uint32
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
			lockExpire = &tk.Session().GetSessionVars().TxnCtx.LockExpire
			atomic.StoreUint32(lockExpire, 1)
		})
		t.Cleanup(func() {
			if lockExpire != nil {
				atomic.StoreUint32(lockExpire, 0)
			}
		})

		rs, err := tk.Exec("select * from t")
		require.Error(t, err)
		require.True(t, terror.ErrorEqual(err, kv.ErrLockExpire), "unexpected error: %v", err)
		require.Nil(t, rs)
		require.NotNil(t, observation)
		require.True(t, observation.owner.ConsumedForTest())

		observation.stmt.RecordStatementRUFinalOutcome(true)
		observation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the aborted-transaction return must consume the owner")
	})

	t.Run("finishStmt error", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int primary key, v int)")
		tk.MustExec("insert into t values (1, 1)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})

		rs, err := tk.Exec("select v from t where id = 1")
		require.NoError(t, err)
		require.NotNil(t, observation)
		require.NoError(t, drainStatementRURecordSet(t, rs))

		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/finishStmtError", fmt.Sprintf("return(%d)", connID))
		require.Error(t, rs.Close())
		require.True(t, observation.owner.ConsumedForTest())

		observation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the failed first terminal must consume the owner")
	})

	t.Run("SQLKiller error reaches terminal", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int primary key, v int)")
		tk.MustExec("insert into t values (1, 1)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})

		rs, err := tk.Exec("select v from t where id = 1")
		require.NoError(t, err)
		tk.Session().GetSessionVars().SQLKiller.SendKillSignal(sqlkiller.QueryInterrupted)
		t.Cleanup(func() { tk.Session().GetSessionVars().SQLKiller.Reset() })

		require.Error(t, drainStatementRURecordSet(t, rs))
		require.NoError(t, rs.Close())
		require.NotNil(t, observation)
		require.True(t, observation.owner.ConsumedForTest())
	})

	t.Run("execution error closes result set", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int primary key, v int)")
		tk.MustExec("insert into t values (1, 1)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})
		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(
			t,
			"github.com/pingcap/tidb/pkg/session/statementRUResultSetErrorForTest",
			fmt.Sprintf("return(%d)", connID),
		)

		rs, err := tk.Exec("select v from t")
		require.Error(t, err)
		require.True(t, rs == nil, "expected a nil RecordSet interface")
		require.NotNil(t, observation)
		require.True(t, observation.owner.ConsumedForTest())

		observation.stmt.RecordStatementRUFinalOutcome(true)
		observation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the first execution failure must consume the owner")
	})

	t.Run("successful close and repeated terminal", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int primary key, v int)")
		tk.MustExec("insert into t values (1, 1)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})

		rs, err := tk.Exec("select v from t where id = 1")
		require.NoError(t, err)
		require.NoError(t, drainStatementRURecordSet(t, rs))
		finisher, ok := rs.(interface{ Finish() error })
		require.True(t, ok)
		require.NoError(t, finisher.Finish())
		require.NoError(t, finisher.Finish())
		require.True(t, observation.owner.RecordedSuccessForTest())
		require.False(t, observation.owner.ConsumedForTest(), "session Finish records outcome but does not run the executor terminal")
		require.NoError(t, rs.Close())
		require.True(t, observation.owner.ConsumedForTest())

		observation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest())
	})
}

func TestExecuteClosesFailedResults(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, v int)")
	tk.MustExec("insert into t values (1, 1)")
	se := tk.Session()
	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
	executions := []struct {
		name string
		exec func(string) (sqlexec.RecordSet, error)
	}{
		{"ExecuteInternal", func(sql string) (sqlexec.RecordSet, error) {
			return se.GetSQLExecutor().ExecuteInternal(ctx, sql)
		}},
		{"ExecuteStmt", func(sql string) (sqlexec.RecordSet, error) {
			stmts, err := se.Parse(ctx, sql)
			if err != nil {
				return nil, err
			}
			return se.GetSQLExecutor().ExecuteStmt(ctx, stmts[0])
		}},
	}
	for _, sql := range []string{
		"select v from t",
		"explain analyze update t set v = 2 where id = 1",
	} {
		for _, execution := range executions {
			t.Run(execution.name+"/"+sql, func(t *testing.T) {
				var closeErrors []error
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/observeCloseRecordSetForTest", func(stmt *executor.ExecStmt, err *error) {
					if stmt.Ctx == se {
						closeErrors = append(closeErrors, *err)
					}
				})
				testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/statementRUResultSetErrorForTest",
					fmt.Sprintf("return(%d)", se.GetSessionVars().ConnectionID))

				rs, err := execution.exec(sql)
				require.ErrorContains(t, err, "statement RU result-set test error")
				require.True(t, rs == nil, "expected a nil RecordSet interface")
				require.Len(t, closeErrors, 1)
				require.ErrorIs(t, closeErrors[0], err)
			})
			tk.MustQuery("select v from t").Check(testkit.Rows("1"))
		}
	}

	t.Run("PointGet failure returns a nil result", func(t *testing.T) {
		tk.MustExec("prepare point_read from 'select v from t where id = ?'")
		tk.MustExec("set @id = 1")
		tk.MustQuery("execute point_read using @id").Check(testkit.Rows("1"))
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/executor/statementRUPointGetErrorForTest",
			fmt.Sprintf("return(%d)", se.GetSessionVars().ConnectionID))

		for _, execution := range executions {
			t.Run(execution.name, func(t *testing.T) {
				rs, err := execution.exec("execute point_read using @id")
				require.ErrorContains(t, err, "statement RU PointGet test error")
				require.True(t, rs == nil, "expected a nil RecordSet interface")
			})
		}
	})

	t.Run("canceled result set reports the kill error", func(t *testing.T) {
		killer := &se.GetSessionVars().SQLKiller
		t.Cleanup(killer.Reset)
		testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/session/afterRunStmtExec",
			func(stmtKiller *sqlkiller.SQLKiller, hasResultSet bool, err *error) {
				if stmtKiller == killer && hasResultSet {
					stmtKiller.SendKillSignal(sqlkiller.QueryInterrupted)
					*err = context.Canceled
				}
			})

		for _, execution := range executions {
			t.Run(execution.name, func(t *testing.T) {
				var closeErrors []error
				testfailpoint.EnableCall(t, "github.com/pingcap/tidb/pkg/executor/observeCloseRecordSetForTest", func(stmt *executor.ExecStmt, err *error) {
					if stmt.Ctx == se {
						closeErrors = append(closeErrors, *err)
					}
				})

				rs, err := execution.exec("select v from t")
				require.ErrorContains(t, err, "Query execution was interrupted")
				require.True(t, rs == nil, "expected a nil RecordSet interface")
				require.Len(t, closeErrors, 1)
				require.ErrorIs(t, closeErrors[0], err)
			})
		}
	})
}

func TestStatementRUFileTransferOutcomeHandoff(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	t.Run("successful session outcome is consumed by delayed terminal", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})
		tk.Session().SetValue(executor.LoadStatsVarKey, struct{}{})
		t.Cleanup(func() {
			tk.Session().SetValue(executor.LoadStatsVarKey, nil)
			tk.Session().SetValue(session.ExecStmtVarKey, nil)
		})

		rs, err := tk.Exec("do 1")
		require.NoError(t, err)
		require.Nil(t, rs)
		require.True(t, observation.owner.RecordedSuccessForTest())
		require.False(t, observation.owner.ConsumedForTest())

		delayed, ok := tk.Session().Value(session.ExecStmtVarKey).(*executor.ExecStmt)
		require.True(t, ok)
		require.Same(t, observation.stmt, delayed)
		delayed.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest())
	})

	t.Run("post-run panic consumes owner before delayed terminal", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})
		tk.Session().SetValue(executor.LoadStatsVarKey, struct{}{})
		t.Cleanup(func() {
			tk.Session().SetValue(executor.LoadStatsVarKey, nil)
			tk.Session().SetValue(session.ExecStmtVarKey, nil)
		})
		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(
			t,
			"github.com/pingcap/tidb/pkg/session/statementRUFileTransferPostRunPanicForTest",
			fmt.Sprintf("return(%d)", connID),
		)

		require.PanicsWithValue(t, "statement RU file-transfer post-run test panic", func() {
			_, _ = tk.Exec("do 1")
		})
		require.NotNil(t, observation)
		require.True(t, observation.owner.ConsumedForTest())

		delayed, ok := tk.Session().Value(session.ExecStmtVarKey).(*executor.ExecStmt)
		require.True(t, ok)
		require.Same(t, observation.stmt, delayed)
		delayed.RecordStatementRUFinalOutcome(true)
		delayed.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the file-transfer post-run panic must consume the owner")
	})

	t.Run("finishStmt failure is RU-consumed without a legacy terminal", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})
		tk.Session().SetValue(executor.LoadStatsVarKey, struct{}{})
		t.Cleanup(func() {
			tk.Session().SetValue(executor.LoadStatsVarKey, nil)
			tk.Session().SetValue(session.ExecStmtVarKey, nil)
		})
		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/finishStmtError", fmt.Sprintf("return(%d)", connID))

		rs, err := tk.Exec("do 1")
		require.Error(t, err)
		require.Nil(t, rs)
		require.True(t, observation.owner.ConsumedForTest())

		delayed, ok := tk.Session().Value(session.ExecStmtVarKey).(*executor.ExecStmt)
		require.True(t, ok, "preserve the pre-existing file-transfer handoff on finishStmt error")
		require.Same(t, observation.stmt, delayed)
		delayed.RecordStatementRUFinalOutcome(true)
		delayed.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the failed outcome must consume the owner")
	})

	t.Run("stale handler does not publish result-set success", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int)")

		var observations []*statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observations = append(observations, observeInstalledStatementRUOwner(stmt))
		})
		tk.Session().SetValue(executor.LoadStatsVarKey, struct{}{})
		t.Cleanup(func() {
			tk.Session().SetValue(executor.LoadStatsVarKey, nil)
			tk.Session().SetValue(session.ExecStmtVarKey, nil)
		})
		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/session/finishStmtError", fmt.Sprintf("return(%d)", connID))

		rs, err := tk.Exec("do 1")
		require.Error(t, err)
		require.Nil(t, rs)
		require.Len(t, observations, 1)
		require.True(t, observations[0].owner.ConsumedForTest())
		require.NotNil(t, tk.Session().Value(executor.LoadStatsVarKey), "the failed file transfer leaves its handler for the server path")

		rs, err = tk.Exec("select id from t")
		require.NoError(t, err)
		require.NotNil(t, rs)
		require.Len(t, observations, 2)
		resultSetObservation := observations[1]
		require.NoError(t, drainStatementRURecordSet(t, rs))
		require.Error(t, rs.Close())
		require.True(t, resultSetObservation.owner.ConsumedForTest(), "stale file-transfer state must not publish result-set success")

		resultSetObservation.stmt.RecordStatementRUFinalOutcome(true)
		resultSetObservation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, resultSetObservation.owner.ConsumedForTest(), "the result-set failure must consume the owner")
	})
}

func TestStatementRUPointGetTerminalPlanHandoff(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_prepared_plan_cache = 1")
	tk.MustExec("create table t(id int primary key, v int)")
	tk.MustExec("insert into t values (1, 1), (2, 2)")

	// Override UniStore's details with deterministic legacy counters so this test
	// exercises client-go's response accounting and TiDB's terminal retrieval.
	responseHook := func(req *tikvrpc.Request, resp *tikvrpc.Response) {
		if req == nil || resp == nil {
			return
		}
		newExecDetails := func(totalKeys, processedKeys, processedKeysSize uint64) *kvrpcpb.ExecDetailsV2 {
			return &kvrpcpb.ExecDetailsV2{ScanDetailV2: &kvrpcpb.ScanDetailV2{
				TotalVersions:         totalKeys,
				ProcessedVersions:     processedKeys,
				ProcessedVersionsSize: processedKeysSize,
			}}
		}
		switch typedResp := resp.Resp.(type) {
		case *kvrpcpb.GetResponse:
			typedResp.ExecDetailsV2 = newExecDetails(2, 1, 37)
		case *kvrpcpb.BatchGetResponse:
			typedResp.ExecDetailsV2 = newExecDetails(5, 2, 74)
		}
	}
	unistore.UnistoreRPCClientResponseHook.Store(&responseHook)
	t.Cleanup(func() {
		unistore.UnistoreRPCClientResponseHook.Store(nil)
	})
	testfailpoint.Enable(t,
		"github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCClientResponseHook",
		"return(true)",
	)

	var observation *statementRUObservation
	testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
		if stmt.Ctx != tk.Session() {
			return
		}
		observation = observeInstalledStatementRUOwner(stmt)
	})
	type calibrationObservation struct {
		state     string
		scanBytes float64
		netBytes  float64
	}
	connectionID := tk.Session().GetSessionVars().ConnectionID
	calibrations := make([]calibrationObservation, 0, 2)
	testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
		if observedConnectionID != connectionID {
			return
		}
		calibrations = append(calibrations, calibrationObservation{
			state:     state,
			scanBytes: units.ScanBytes,
			netBytes:  units.NetBytes,
		})
	})

	rs, err := tk.Exec("select v from t where id = ?", 1)
	require.NoError(t, err)
	require.NotNil(t, observation)
	require.IsType(t, &physicalop.PointGetPlan{}, observation.stmt.Plan)
	require.NoError(t, drainStatementRURecordSet(t, rs))
	stmtCtx := observation.stmt.Ctx.GetSessionVars().StmtCtx
	// Make lookup order observable: a terminal before FinishExecuteStmt's SetPlan
	// would leave neither a plan nor a flat cache for statement RU.
	stmtCtx.SetPlan(nil)
	stmtCtx.SetFlatPlan(nil)
	require.NoError(t, rs.Close())
	require.True(t, observation.owner.ConsumedForTest())
	// FinishExecuteStmt publishes the effective plan before the RU terminal, but
	// concrete point plans no longer populate or traverse the flat-plan cache.
	require.Same(t, observation.stmt.Plan, stmtCtx.GetPlan())
	require.Nil(t, stmtCtx.GetFlatPlan())
	require.Len(t, calibrations, 1)
	require.Equal(t, "incomplete", calibrations[0].state)
	require.Equal(t, float64(74), calibrations[0].scanBytes)
	require.Positive(t, calibrations[0].netBytes)

	observation = nil
	rs, err = tk.Exec("select v from t where id in (1, 2)")
	require.NoError(t, err)
	require.NotNil(t, observation)
	require.IsType(t, &physicalop.BatchPointGetPlan{}, observation.stmt.Plan)
	require.NoError(t, drainStatementRURecordSet(t, rs))
	require.NoError(t, rs.Close())
	require.True(t, observation.owner.ConsumedForTest())
	require.Len(t, calibrations, 2)
	require.Equal(t, "incomplete", calibrations[1].state)
	require.Equal(t, float64(185), calibrations[1].scanBytes)
	require.Positive(t, calibrations[1].netBytes)

	t.Run("locking point reads", func(t *testing.T) {
		tk.MustExec("prepare ru_lock from 'select v from t where id = ? for update'")
		defer tk.MustExec("deallocate prepare ru_lock")
		tk.MustExec("set @ru_id = 1")
		for _, sql := range []string{
			"select v from t where id = 1 for update",
			"execute ru_lock using @ru_id",
		} {
			for _, begin := range []string{"begin optimistic", "begin pessimistic"} {
				t.Run(begin+" "+sql, func(t *testing.T) {
					tk.MustExec(begin)
					defer tk.MustExec("rollback")
					before := len(calibrations)
					tk.MustQuery(sql).Check(testkit.Rows("1"))
					require.False(t, tk.Session().GetSessionVars().StmtCtx.IsReadOnly)
					require.Len(t, calibrations, before+1)
					if begin == "begin optimistic" {
						require.Equal(t, float64(74), calibrations[before].scanBytes)
						require.Positive(t, calibrations[before].netBytes)
					} else {
						// Pessimistic locking returns the value in the lock response,
						// so this case sends no Get RPC and has no point-read evidence.
						require.Zero(t, calibrations[before].scanBytes)
						require.Zero(t, calibrations[before].netBytes)
					}
				})
			}
		}
	})

	t.Run("post-execution panic consumes owner", func(t *testing.T) {
		observation = nil
		connID := tk.Session().GetSessionVars().ConnectionID
		testfailpoint.Enable(
			t,
			"github.com/pingcap/tidb/pkg/session/statementRUPointGetPostExecPanicForTest",
			fmt.Sprintf("return(%d)", connID),
		)

		require.PanicsWithValue(t, "statement RU PointGet post-exec test panic", func() {
			_, _ = tk.Exec("select v from t where id = ?", 1)
		})
		require.NotNil(t, observation)
		require.True(t, observation.owner.ConsumedForTest())

		observation.stmt.RecordStatementRUFinalOutcome(true)
		observation.stmt.FinishExecuteStmt(0, nil, false)
		require.True(t, observation.owner.ConsumedForTest(), "the PointGet post-exec panic must consume the owner")
	})

	observation = nil
	connID := tk.Session().GetSessionVars().ConnectionID
	testfailpoint.Enable(
		t,
		"github.com/pingcap/tidb/pkg/executor/statementRUPointGetErrorForTest",
		fmt.Sprintf("return(%d)", connID),
	)
	rs, err = tk.Exec("select v from t where id = ?", 1)
	require.Error(t, err)
	require.Nil(t, rs)
	require.NotNil(t, observation)
	require.True(t, observation.owner.ConsumedForTest())

	observation.stmt.RecordStatementRUFinalOutcome(true)
	observation.stmt.FinishExecuteStmt(0, nil, false)
	require.True(t, observation.owner.ConsumedForTest(), "the PointGet failure must consume only the RU owner")
}

func TestStatementRUScalarSubqueryTerminalLifecycle(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	t.Run("real scalar SQL", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_opt_enable_non_eval_scalar_subquery = 1")
		tk.MustExec("create table t2(a int)")
		tk.MustExec("insert into t2 values (1)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})
		connectionID := tk.Session().GetSessionVars().ConnectionID
		var calibrationCount atomic.Int64
		var scanBytes float64
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
			if observedConnectionID != connectionID {
				return
			}
			require.Equal(t, "incomplete", state)
			calibrationCount.Add(1)
			scanBytes = units.ScanBytes
		})

		// The main tree is a TableDual, so every scan byte belongs to the
		// independently executed scalar-subquery tree.
		rs, err := tk.Exec("select (select a from t2 limit 1)")
		require.NoError(t, err)
		require.NoError(t, drainStatementRURecordSet(t, rs))
		require.NoError(t, rs.Close())
		expectedTotal, expectedScalar := countStatementRUFlatOccurrences(
			requireStatementRUTerminalFlatPlan(t, observation.stmt),
		)
		require.Positive(t, expectedTotal)
		require.Positive(t, expectedScalar)
		require.True(t, observation.owner.ConsumedForTest())
		require.Equal(t, int64(1), calibrationCount.Load())
		require.Positive(t, scanBytes)
	})

	t.Run("shared CTE producer is one statement tree", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(a int)")
		tk.MustExec("insert into t values (1), (2), (3)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx == tk.Session() {
				observation = observeInstalledStatementRUOwner(stmt)
			}
		})
		connectionID := tk.Session().GetSessionVars().ConnectionID
		var calibrationCount atomic.Int64
		var scanBytes []float64
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
			if observedConnectionID != connectionID {
				return
			}
			require.Equal(t, "incomplete", state)
			calibrationCount.Add(1)
			scanBytes = append(scanBytes, units.ScanBytes)
		})

		run := func(query string) *plannercore.FlatPhysicalPlan {
			observation = nil
			rs, err := tk.Exec(query)
			require.NoError(t, err)
			require.NoError(t, drainStatementRURecordSet(t, rs))
			require.NoError(t, rs.Close())
			require.NotNil(t, observation)
			return requireStatementRUTerminalFlatPlan(t, observation.stmt)
		}
		doubleConsumer := run("with cte as (select a from t where a > 0) select a from cte where a = 1 union all select a from cte where a > 1")
		tripleConsumer := run("with cte as (select a from t where a > 0) select a from cte where a = 1 union all select a from cte where a > 1 union all select a from cte where a = 999")
		require.NotNil(t, observation)
		require.Len(t, doubleConsumer.CTEs, 1, "one IDForStorage producer must remain one forest tree despite two consumers")
		require.Len(t, tripleConsumer.CTEs, 1, "one IDForStorage producer must remain one forest tree despite three consumers")
		require.True(t, observation.owner.ConsumedForTest())
		require.Equal(t, int64(2), calibrationCount.Load())
		require.Len(t, scanBytes, 2)
		require.Positive(t, scanBytes[0], "the main tree has only CTE consumers; scan evidence must come from the producer tree")
		require.Equal(t, scanBytes[0], scanBytes[1], "adding a consumer must not charge the shared producer again")
	})

	t.Run("dependent CTE producers are distinct statement trees", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(a int)")
		tk.MustExec("insert into t values (1), (2), (3)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx == tk.Session() {
				observation = observeInstalledStatementRUOwner(stmt)
			}
		})
		connectionID := tk.Session().GetSessionVars().ConnectionID
		var calibrationCount atomic.Int64
		var scanBytes float64
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
			if observedConnectionID != connectionID {
				return
			}
			require.Equal(t, "incomplete", state)
			calibrationCount.Add(1)
			scanBytes = units.ScanBytes
		})

		query := "with c1 as (select a from t where a > 0), c2 as (select a from c1 where a > 1) select a from c2 union all select a from c2 union all select a from c1 where a = 1"
		rs, err := tk.Exec(query)
		require.NoError(t, err)
		require.NoError(t, drainStatementRURecordSet(t, rs))
		require.NoError(t, rs.Close())
		require.NotNil(t, observation)
		flat := requireStatementRUTerminalFlatPlan(t, observation.stmt)
		require.Len(t, flat.CTEs, 2, "c1 and c2 must each own one deduplicated producer tree")
		require.True(t, observation.owner.ConsumedForTest())
		require.Equal(t, int64(1), calibrationCount.Load())
		require.Positive(t, scanBytes, "the physical scan owned by c1 must contribute to the statement")
	})

	t.Run("recursive CTE consumes accumulated rounds once", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")

		connectionID := tk.Session().GetSessionVars().ConnectionID
		var cpuWork []float64
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, state string, units ruv2.StmtUnits) {
			if observedConnectionID != connectionID {
				return
			}
			require.Equal(t, "incomplete", state)
			cpuWork = append(cpuWork, units.CPUWork)
		})

		tk.MustQuery("with recursive cte(n) as (select 1 union all select n + 1 from cte where n < 3) select * from cte").Check(testkit.Rows("1", "2", "3"))
		tk.MustQuery("with recursive cte(n) as (select 1 union all select n + 1 from cte where n < 6) select * from cte").Check(testkit.Rows("1", "2", "3", "4", "5", "6"))
		tk.MustQuery("with recursive cte(n) as (select 1 where false union all select n + 1 from cte where n < 3) select * from cte").Check(testkit.Rows())

		require.Len(t, cpuWork, 3)
		require.Greater(t, cpuWork[1], cpuWork[0], "more recursive rounds must contribute more accumulated linear work")
		require.GreaterOrEqual(t, cpuWork[2], float64(0), "an empty seed is a legal best-effort zero, not invalid evidence")
	})

	t.Run("scalar cardinality semantics stay unchanged", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_opt_enable_non_eval_scalar_subquery = 1")
		tk.MustExec("create table t(a int)")
		tk.MustExec("insert into t values (1), (2)")

		tk.MustQuery("select (select a from t where a = 3)").Check(testkit.Rows("<nil>"))
		tk.MustQuery("select (select a from t where a = 1)").Check(testkit.Rows("1"))
		_, err := tk.Exec("select (select a from t)")
		require.ErrorContains(t, err, "Subquery returns more than 1 row")
	})

	t.Run("prepared execute and rebuild use terminal-returned trees", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set @@tidb_opt_enable_non_eval_scalar_subquery = 1")
		tk.MustExec("set @@tidb_enable_prepared_plan_cache = 1")
		tk.MustExec("create table t(a int)")
		tk.MustExec("insert into t values (1)")

		query := "select a from t where a = (select a from t where a = ?)"
		stmtID, _, _, err := tk.Session().PrepareStmt(query)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, tk.Session().DropPreparedStmt(stmtID)) })

		var observationsMu sync.Mutex
		observations := make([]*statementRUObservation, 0, 3)
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation := observeInstalledStatementRUOwner(stmt)
			observationsMu.Lock()
			observations = append(observations, observation)
			observationsMu.Unlock()
		})

		getObservation := func(index int) *statementRUObservation {
			observationsMu.Lock()
			defer observationsMu.Unlock()
			require.Greater(t, len(observations), index)
			return observations[index]
		}
		ctx := context.Background()
		for execution := range 2 {
			rs, err := tk.Session().ExecutePreparedStmt(ctx, stmtID, expression.Args2Expressions4Test(1))
			require.NoError(t, err)
			fromCache := tk.Session().GetSessionVars().FoundInPlanCache
			observation := getObservation(execution)
			require.NoError(t, drainStatementRURecordSet(t, rs))
			require.NoError(t, rs.Close())
			expectedTotal, expectedScalar := countStatementRUFlatOccurrences(
				requireStatementRUTerminalFlatPlan(t, observation.stmt),
			)
			require.Positive(t, expectedTotal)
			require.True(t, observation.owner.ConsumedForTest())
			t.Logf(
				"prepared execution %d (plan cache hit: %t) returned %d scalar occurrences",
				execution+1,
				fromCache,
				expectedScalar,
			)
		}

		prepStmt, err := tk.Session().GetSessionVars().GetPreparedStmtByID(stmtID)
		require.NoError(t, err)
		executeAST := &ast.ExecuteStmt{
			PrepStmt:   prepStmt,
			BinaryArgs: expression.Args2Expressions4Test(1),
		}
		require.NoError(t, tk.Session().PrepareTxnCtx(ctx, nil))
		compiler := executor.Compiler{Ctx: tk.Session()}
		stmt, err := compiler.Compile(ctx, executeAST)
		require.NoError(t, err)
		observation := getObservation(2)
		require.Same(t, stmt, observation.stmt)
		require.Nil(t, observation.owner, "a pre-existing flat cache keeps the production owner disabled")
		require.NoError(t, tk.Session().PrepareTxnCtx(ctx, nil))
		_, err = stmt.RebuildPlan(ctx)
		require.NoError(t, err)
		rs, err := stmt.Exec(ctx)
		require.NoError(t, err)
		stmt.RecordStatementRUFinalOutcome(true)
		require.NoError(t, drainStatementRURecordSet(t, rs))
		require.NoError(t, rs.Close())
		expectedTotal, expectedScalar := countStatementRUFlatOccurrences(
			requireStatementRUTerminalFlatPlan(t, stmt),
		)
		require.Positive(t, expectedTotal)
		t.Logf("prepared RebuildPlan returned %d scalar occurrences", expectedScalar)
	})
}

func TestStatementRUCursorExclusion(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	t.Run("current-session restricted result set", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int)")
		tk.MustExec("insert into t values (1)")

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})

		restricted := tk.Session().GetRestrictedSQLExecutor()
		rows, _, err := restricted.ExecRestrictedSQL(
			kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers),
			[]sqlexec.OptionFuncAlias{sqlexec.ExecOptionUseCurSession},
			"select * from t",
		)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		require.NotNil(t, observation)
		require.Nil(t, observation.owner, "restricted SQL must not install the production owner")
	})

	t.Run("eager cursor terminal consumes skip", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int)")
		tk.MustExec("insert into t values (1)")
		tk.Session().GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, true)
		t.Cleanup(func() {
			tk.Session().GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, false)
		})

		var observation *statementRUObservation
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			observation = observeInstalledStatementRUOwner(stmt)
		})

		rs, err := tk.Exec("select * from t")
		require.NoError(t, err)
		require.NoError(t, drainStatementRURecordSet(t, rs))
		require.NoError(t, rs.Close())
		require.NotNil(t, observation)
		require.Nil(t, observation.owner, "cursor execution must not install the production owner")
	})

	t.Run("lazy cursor test installer rejects owner", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("create table t(id int)")
		tk.MustExec("insert into t values (1)")
		tk.Session().GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, true)
		t.Cleanup(func() {
			tk.Session().GetSessionVars().SetStatusFlag(mysql.ServerStatusCursorExists, false)
		})

		var rejected atomic.Int64
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.Ctx != tk.Session() {
				return
			}
			if stmt.Ctx.GetSessionVars().HasStatusFlag(mysql.ServerStatusCursorExists) {
				rejected.Add(1)
				return
			}
			observeInstalledStatementRUOwner(stmt)
		})

		rs, err := tk.Exec("select * from t")
		require.NoError(t, err)
		detachable, ok := rs.(sqlexec.DetachableRecordSet)
		require.True(t, ok)
		detached, ok, err := detachable.TryDetach()
		require.NoError(t, err)
		require.True(t, ok)
		require.NoError(t, detached.Close())
		require.Equal(t, int64(1), rejected.Load())
	})
}

func TestStatementRURetryAndReplay(t *testing.T) {
	enableStatementRUExecutionInfo(t)

	t.Run("pessimistic retry publishes once", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		writer := testkit.NewTestKit(t, store)
		writer.MustExec("use test")
		writer.MustExec("create table t(id int primary key, v int)")
		writer.MustExec("insert into t values (1, 10)")
		writer.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")

		retrying := testkit.NewSteppedTestKit(t, store)
		retrying.MustExec("use test")
		retrying.MustExec("set @@tidb_txn_mode = 'pessimistic'")
		retrying.MustExec("set @@tidb_pessimistic_txn_fair_locking = 0")
		retryingConnectionID := retrying.MustQuery("select connection_id()").Rows()[0][0].(string)
		retrying.MustExec("set autocommit = 0")
		t.Cleanup(func() { retrying.MustExec("rollback") })

		query := "select * from t where id = 1 for update"
		var observedStmt atomic.Pointer[executor.ExecStmt]
		var observedOwner atomic.Pointer[executor.StatementRUOwnerObservationForTest]
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.OriginText() != query ||
				fmt.Sprint(stmt.Ctx.GetSessionVars().ConnectionID) != retryingConnectionID {
				return
			}
			observedStmt.Store(stmt)
			observedOwner.Store(executor.ObserveStatementRUOwnerForTest(stmt))
		})

		// UniStore does not supply scan details for point responses.
		responseHook := func(_ *tikvrpc.Request, resp *tikvrpc.Response) {
			if get, ok := resp.Resp.(*kvrpcpb.GetResponse); ok {
				get.ExecDetailsV2 = &kvrpcpb.ExecDetailsV2{}
			}
		}
		unistore.UnistoreRPCClientResponseHook.Store(&responseHook)
		t.Cleanup(func() { unistore.UnistoreRPCClientResponseHook.Store(nil) })
		testfailpoint.Enable(t,
			"github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCClientResponseHook", "return(true)")

		var publications atomic.Int64
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(connectionID uint64, _ string, _ ruv2.StmtUnits) {
			if fmt.Sprint(connectionID) == retryingConnectionID {
				publications.Add(1)
			}
		})

		retrying.SetBreakPoints(
			sessiontxn.BreakPointBeforeExecutorFirstRun,
			sessiontxn.BreakPointOnStmtRetryAfterLockError,
		)
		retrying.SteppedMustQuery(query).
			ExpectStopOnBreakPoint(sessiontxn.BreakPointBeforeExecutorFirstRun)
		writer.MustExec("update t set v = v + 1 where id = 1")
		retrying.Continue().ExpectStopOnBreakPoint(sessiontxn.BreakPointOnStmtRetryAfterLockError)
		retrying.Continue().ExpectIdle()

		stmt := observedStmt.Load()
		require.NotNil(t, stmt)
		require.NotEmpty(t, requireStatementRUTerminalFlatPlan(t, stmt).Main)
		require.NotNil(t, observedOwner.Load())
		require.True(t, observedOwner.Load().ConsumedForTest())
		require.Equal(t, int64(1), publications.Load())
	})

	t.Run("optimistic replay is not a second terminal", func(t *testing.T) {
		store := testkit.CreateMockStore(t)
		tk1 := testkit.NewTestKit(t, store)
		tk2 := testkit.NewTestKit(t, store)
		tk1.MustExec("use test")
		tk2.MustExec("use test")
		tk1.MustExec("create table t(id int primary key, v int)")
		tk1.MustExec("insert into t values (1, 0)")
		tk1.MustExec("set @@tidb_txn_mode = 'optimistic'")
		tk1.MustExec("set @@tidb_retry_limit = 2")
		// The deprecated tidb_disable_txn_auto_retry sysvar now validates every
		// attempted OFF value back to ON. Force only this transaction's source
		// eligibility so the test exercises the real history replay loop.
		testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/sessiontxn/isolation/injectOptimisticTxnRetryable", "return(true)")

		query := "update t set v = v + 1 where id = 1"
		var observedStmt atomic.Pointer[executor.ExecStmt]
		var observedOwner atomic.Pointer[executor.StatementRUOwnerObservationForTest]
		var installs atomic.Int64
		testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
			if stmt.OriginText() != query || stmt.Ctx != tk1.Session() {
				return
			}
			observedStmt.Store(stmt)
			observedOwner.Store(executor.ObserveStatementRUOwnerForTest(stmt))
			installs.Add(1)
		})

		var chargedWrites atomic.Int64
		connectionID := tk1.Session().GetSessionVars().ConnectionID
		testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, _ string, units ruv2.StmtUnits) {
			if observedConnectionID == connectionID {
				chargedWrites.Add(int64(units.WriteStatement))
			}
		})

		tk1.MustExec("begin optimistic")
		tk1.MustExec(query)
		stmt := observedStmt.Load()
		require.NotNil(t, stmt)
		require.NotEmpty(t, requireStatementRUTerminalFlatPlan(t, stmt).Main)
		require.NotNil(t, observedOwner.Load())
		require.True(t, observedOwner.Load().ConsumedForTest())
		installsAfterOriginalTerminal := installs.Load()

		tk2.MustExec(query)
		tk1.MustExec("commit")
		require.Equal(t, installsAfterOriginalTerminal, installs.Load())
		require.True(t, observedOwner.Load().ConsumedForTest())
		require.Equal(t, int64(1), chargedWrites.Load(), "history replay must not bill the DML again")
		tk2.MustQuery("select v from t where id = 1").Check(testkit.Rows("2"))
	})
}

func TestStatementRUWriteLifecycle(t *testing.T) {
	enableStatementRUExecutionInfo(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ru_write(id int primary key, v int)")
	var count int
	var writeStatement, operatorNum, writeKeys, writeBytes, cpuWork float64
	connectionID := tk.Session().GetSessionVars().ConnectionID
	testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, _ string, units ruv2.StmtUnits) {
		if observedConnectionID != connectionID {
			return
		}
		count++
		cpuWork = units.CPUWork
		writeStatement, operatorNum, writeKeys, writeBytes = units.WriteStatement, units.OperatorNum, units.WriteKeys, units.WriteBytes
	})
	check := func(sql string, wantStatement float64, committed bool) {
		t.Helper()
		before := count
		tk.MustExecWithContext(context.Background(), sql)
		require.Equal(t, before+1, count, sql)
		require.Equal(t, wantStatement, writeStatement, sql)
		if sql == "commit" || sql == "execute ru_commit" {
			require.Zero(t, operatorNum, sql)
		} else {
			require.Positive(t, operatorNum, sql)
		}
		if committed {
			require.Positive(t, writeKeys, sql)
			require.Positive(t, writeBytes, sql)
		} else {
			require.Zero(t, writeKeys, sql)
			require.Zero(t, writeBytes, sql)
		}
	}
	check("insert into ru_write values (1, 10)", 1, true)
	require.Equal(t, float64(1), cpuWork)
	require.Equal(t, float64(1), operatorNum)
	check("replace into ru_write values (1, 20)", 1, true)
	require.Equal(t, float64(1), cpuWork)
	// Pessimistic autocommit commits lock mutations even when no row changes.
	pessimisticAutoCommit := config.GetGlobalConfig().PessimisticTxn.PessimisticAutoCommit.Load()
	check("insert ignore into ru_write values (1, 99)", 1, pessimisticAutoCommit)
	require.Equal(t, float64(1), cpuWork)
	check("insert into ru_write values (1, 25) on duplicate key update v = values(v)", 1, true)
	require.Equal(t, float64(1), cpuWork)
	check("update ru_write set v = 30 where id = 1", 1, true)
	require.Equal(t, float64(1), cpuWork)
	check("delete from ru_write where id = 1", 1, true)
	require.Equal(t, float64(1), cpuWork)
	check("update ru_write set v = 40 where id = 99", 1, pessimisticAutoCommit)
	require.Equal(t, float64(0), cpuWork)
	tk.MustExec("prepare ru_insert from 'insert into ru_write values (?, ?)'")
	tk.MustExec("set @id = 5, @v = 50")
	check("execute ru_insert using @id, @v", 1, true)
	tk.MustExec("set @id = 6")
	check("execute ru_insert using @id, @v", 1, true)
	check("delete from ru_write where id = 6", 1, true)
	check("delete from ru_write where id = 5", 1, true)
	tk.MustExec("deallocate prepare ru_insert")

	tk.MustExec("begin")
	check("insert into ru_write values (2, 20)", 1, false)
	check("insert into ru_write values (3, 30)", 1, false)
	check("commit", 0, true)
	require.Equal(t, float64(2), writeKeys)
	require.Zero(t, cpuWork)
	tk.MustExec("prepare ru_commit from 'commit'")
	tk.MustExec("begin")
	check("update ru_write set v = v + 1 where id in (2, 3)", 1, false)
	check("execute ru_commit", 0, true)
	require.Equal(t, float64(2), writeKeys)
	require.Zero(t, cpuWork)
	tk.MustQuery("select * from ru_write order by id").Check(testkit.Rows("2 21", "3 31"))
	check("update ru_write set v = v - 1 where id in (2, 3)", 1, true)
	tk.MustExec("deallocate prepare ru_commit")
	tk.MustExec("begin")
	check("insert into ru_write values (4, 40)", 1, false)
	before := count
	tk.MustExec("rollback")
	require.Equal(t, before, count)
	require.Error(t, tk.ExecToErr("insert into ru_write values (2, 99)"))
	require.Equal(t, before, count)
	tk.MustQuery("select * from ru_write where v > 0").Check(testkit.Rows("2 20", "3 30"))
	require.Equal(t, before+1, count)
	require.Zero(t, writeStatement)
	require.Zero(t, writeKeys)
	require.Zero(t, writeBytes)
	t.Run("processed rows and target indexes", func(t *testing.T) {
		tk.MustExec("create table ru_idx(id int primary key, v int, w int, unique key(v), key(w))")
		tk.MustExec("create table ru_common(id varchar(10), v int, primary key(id) clustered, key(v))")
		tk.MustExec("create table ru_noncluster(id int primary key nonclustered, v int)")
		checkWork := func(sql string, want float64) {
			t.Helper()
			tk.MustExecWithContext(context.Background(), sql)
			sc := tk.Session().GetSessionVars().StmtCtx
			plan, ok := sc.GetPlan().(base.Plan)
			require.True(t, ok, sql)
			work, found := sc.RuntimeStatsColl.GetRootWriteCPUWork(plan.ID())
			require.True(t, found, sql)
			require.Equal(t, want, work, sql)
		}
		checkWork("insert into ru_idx values (1, 10, 20), (2, 11, 21)", 6)
		checkWork("insert ignore into ru_idx values (1, 10, 20), (3, 12, 22)", 6)
		checkWork("update ru_idx set v=v where id=1", 3)
		checkWork("update ignore ru_idx set v=10 where id=2", 3)
		checkWork("insert into ru_idx values (1, 10, 20) on duplicate key update v=v", 3)
		checkWork("replace into ru_idx values (1, 11, 23)", 3)
		checkWork("insert into ru_common values ('1', 1), ('2', 2)", 4)
		checkWork("insert into ru_noncluster values (1, 1)", 2)
		checkWork("update ru_idx a join ru_common b on a.id=b.id set a.w=a.w, b.v=b.v", 5)
		checkWork("delete a,b from ru_idx a join ru_common b on a.id=b.id", 5)
		checkWork("delete from ru_idx where id=3", 3)
		checkWork("insert into ru_idx select 4, 14, 24 where false", 0)
		checkWork("delete from ru_idx where id=99", 0)
		for id := 2; id <= 65; id++ {
			tk.MustExec(fmt.Sprintf("insert into ru_noncluster values (%d, %d)", id, id))
		}
		tk.MustExec("set tidb_init_chunk_size=2, tidb_max_chunk_size=32")
		checkWork("update ru_noncluster set v=v", 130)
		checkWork("delete from ru_noncluster", 130)
	})
}

func TestLastQueryInfoRUV2(t *testing.T) {
	enableStatementRUExecutionInfo(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ru_last_query_info (id int primary key, v int)")
	tk.MustExec("insert into ru_last_query_info values (1, 2), (2, 3), (3, 4)")
	const sql = "select * from ru_last_query_info where id > 0 order by id"
	for _, mode := range []string{config.RUReportModeResult, config.RUReportModeFull} {
		t.Run(mode, func(t *testing.T) {
			config.UpdateGlobal(func(c *config.Config) { c.RUV2.ReportMode = mode })
			explainRows := tk.MustQuery("explain analyze format='ru' " + sql).Rows()
			require.NotEmpty(t, explainRows)
			require.Len(t, explainRows[0], 7)
			require.Equal(t, "100.00%", explainRows[0][5])
			explainRU := explainRows[0][4].(string)

			tk.MustQuery(sql).Check(testkit.Rows("1 2", "2 3", "3 4"))
			rows := tk.MustQuery("select @@tidb_last_query_info").Rows()
			var info sessionstates.QueryInfo
			require.NoError(t, json.Unmarshal([]byte(rows[0][0].(string)), &info))
			require.Positive(t, info.RUV2Consumption)
			// EXPLAIN displays RU with two decimal places.
			require.Equal(t, explainRU, fmt.Sprintf("%.2f", info.RUV2Consumption))
		})
	}
}

func TestStatementRUReportModesSQL(t *testing.T) {
	enableStatementRUExecutionInfo(t)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ru_report_modes (id int primary key, v int)")
	tk.MustExec("insert into ru_report_modes values (1, 2)")
	for _, mode := range []string{config.RUReportModeResult, config.RUReportModeFull} {
		t.Run(mode, func(t *testing.T) {
			config.UpdateGlobal(func(c *config.Config) { c.RUV2.ReportMode = mode })
			var observed atomic.Int64
			var frontendBytes float64
			testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(_ uint64, _ string, units ruv2.StmtUnits) {
				observed.Add(1)
				frontendBytes = units.FrontendCompileBytes
			})
			totalBefore := testutil.ToFloat64(metrics.RUV2Total)
			tidbBefore := testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tidb"))
			tikvBefore := testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tikv"))
			tk.MustQuery("select * from ru_report_modes where id > 0").Check(testkit.Rows("1 2"))
			tk.MustExec("begin")
			tk.MustExec("update ru_report_modes set v = v + 1 where id = 1")
			tk.MustExec("commit")
			tidbDelta := testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tidb")) - tidbBefore
			tikvDelta := testutil.ToFloat64(metrics.RUV2ByEngine.WithLabelValues("tikv")) - tikvBefore
			totalDelta := testutil.ToFloat64(metrics.RUV2Total) - totalBefore
			require.Positive(t, tidbDelta)
			require.Positive(t, tikvDelta)
			require.InDelta(t, tidbDelta+tikvDelta, totalDelta, 1e-9)
			if mode == config.RUReportModeResult {
				require.Zero(t, observed.Load())
			} else {
				require.Equal(t, int64(3), observed.Load())
			}
			checkType := func(sql, stmtType string) {
				t.Helper()
				labels := []string{"select", "insert", "replace", "update", "delete", "commit", "analyze", "other"}
				before := make([]float64, len(labels))
				for i, label := range labels {
					before[i] = testutil.ToFloat64(metrics.RUV2BySQLType.WithLabelValues(label))
				}
				totalBefore := testutil.ToFloat64(metrics.RUV2Total)
				if stmtType == "select" {
					tk.MustQuery(sql)
				} else {
					tk.MustExec(sql)
				}
				total := testutil.ToFloat64(metrics.RUV2Total) - totalBefore
				require.Positive(t, total, sql)
				for i, label := range labels {
					delta := testutil.ToFloat64(metrics.RUV2BySQLType.WithLabelValues(label)) - before[i]
					if label == stmtType {
						require.InDelta(t, total, delta, 1e-9, sql)
					} else {
						require.Zero(t, delta, sql)
					}
				}
			}
			checkType("select * from ru_report_modes where id > 0", "select")
			require.True(t, tk.Session().GetSessionVars().StmtCtx.HasCachedDistSQLCtx())
			checkType("select * from ru_report_modes where id = 1", "select")
			require.False(t, tk.Session().GetSessionVars().StmtCtx.HasCachedDistSQLCtx(), "point lookup reporting should not initialize DistSQL")
			checkType("insert into ru_report_modes values (2, 3)", "insert")
			checkType("replace into ru_report_modes values (2, 4)", "replace")
			checkType("update ru_report_modes set v = 5 where id = 99", "update")
			checkType("delete from ru_report_modes where id = 99", "delete")
			tk.MustExec("begin")
			checkType("insert into ru_report_modes values (3, 4)", "insert")
			checkType("commit", "commit")
			tk.MustExec("begin")
			checkType("commit", "commit")
			checkType("analyze table ru_report_modes", "analyze")
			tk.MustExec("set @@tidb_enable_prepared_plan_cache = on")
			checkCache := func(sql, stmtType string, hit bool) float64 {
				t.Helper()
				before := testutil.ToFloat64(metrics.RUV2Total)
				observedBefore := observed.Load()
				checkType(sql, stmtType)
				require.Equal(t, hit, tk.Session().GetSessionVars().FoundInPlanCache, sql)
				if mode == config.RUReportModeFull {
					require.Equal(t, observedBefore+1, observed.Load())
					if hit {
						require.Zero(t, frontendBytes, sql)
					} else {
						require.Positive(t, frontendBytes, sql)
					}
				}
				return testutil.ToFloat64(metrics.RUV2Total) - before
			}
			tk.MustExec("prepare ru_report_insert from 'insert into ru_report_modes values (?, ?)'")
			tk.MustExec("set @ru_id = 4, @ru_v = 5")
			checkCache("execute ru_report_insert using @ru_id, @ru_v", "insert", false)
			tk.MustExec("set @ru_id = 5")
			checkCache("execute ru_report_insert using @ru_id, @ru_v", "insert", true)
			tk.MustExec("deallocate prepare ru_report_insert")
			tk.MustExec("prepare ru_report_select from 'select * from ru_report_modes where id > ?'")
			tk.MustExec("set @ru_id = 0")
			missRU := checkCache("execute ru_report_select using @ru_id", "select", false)
			hitRU := checkCache("execute ru_report_select using @ru_id", "select", true)
			require.Greater(t, missRU, hitRU)
			tk.MustExec("set @@tidb_enable_prepared_plan_cache = off")
			disabledRU := checkCache("execute ru_report_select using @ru_id", "select", false)
			require.InDelta(t, missRU, disabledRU, 1e-9)
			tk.MustExec("deallocate prepare ru_report_select")
			tk.MustExec("set @@tidb_enable_non_prepared_plan_cache = on")
			missRU = checkCache("select v from ru_report_modes where id > 0", "select", false)
			hitRU = checkCache("select v from ru_report_modes where id > 0", "select", true)
			require.Greater(t, missRU, hitRU)
			tk.MustExec("set @@tidb_enable_non_prepared_plan_cache = off")
			disabledRU = checkCache("select v from ru_report_modes where id > 0", "select", false)
			require.InDelta(t, missRU, disabledRU, 1e-9)
			checkType("delete from ru_report_modes where id > 1", "delete")
			tk.MustExec("update ru_report_modes set v = 2 where id = 1")
		})
	}
	t.Run("replica read hint in a local transaction", func(t *testing.T) {
		testfailpoint.Enable(t, "tikvclient/injectTxnScope", `return("bj")`)
		tk.MustExec("set global tidb_enable_local_txn=1")
		defer tk.MustExec("set global tidb_enable_local_txn=0")
		for _, mode := range []string{config.RUReportModeResult, config.RUReportModeFull} {
			t.Run(mode, func(t *testing.T) {
				config.UpdateGlobal(func(c *config.Config) { c.RUV2.ReportMode = mode })
				local := testkit.NewTestKit(t, store)
				local.MustExec("begin optimistic")
				defer local.MustExec("rollback")
				// Once a local transaction is active, only RU reporting may consult
				// the replica read setting for this INSERT.
				local.MustExec("insert into test.ru_report_modes values (101, 1)")
				require.Equal(t, "bj", local.Session().GetSessionVars().TxnCtx.TxnScope)
				local.MustExec("insert /*+ READ_CONSISTENT_REPLICA() */ into test.ru_report_modes values (102, 2)")
				local.MustQuery("show warnings").Check(testkit.RowsWithSep("|", "Warning|1105|Ignore replica read hint for non-read-only statement"))
			})
		}
	})
	t.Run("index join range hash without candidates", func(t *testing.T) {
		config.UpdateGlobal(func(c *config.Config) { c.RUV2.ReportMode = config.RUReportModeFull })
		tk.MustExec("create table ru_outer(k int not null, s varchar(32) not null)")
		tk.MustExec("insert into ru_outer values (1, 'a'), (2, 'b')")
		const sql = "select /*+ INL_JOIN(i) */ o.k from ru_outer o join ru_inner i on i.k = o.k and i.s > md5(o.s)"
		counter := metrics.RUV2Unit.WithLabelValues("tidb", "lookup_join", metrics.LblRUV2UnitExprHash)
		tk.MustExec("set @@tidb_partition_prune_mode = 'dynamic'")
		for _, tc := range []struct {
			indexAndPartition string
			hashes            float64
		}{
			{"key(k, s))", 2},
			{"primary key(k, s) clustered) partition by hash(k) partitions 4", 2},
			// The equality key cannot locate the partition, so each partition builds its own ranges.
			{"primary key(k, s) clustered) partition by key(s) partitions 4", 8},
		} {
			tk.MustExec("create table ru_inner(k int not null, s varchar(32) not null, " + tc.indexAndPartition)
			tk.MustExec("insert into ru_inner values (3, 'c')")
			tk.MustExec("analyze table ru_inner")
			before := testutil.ToFloat64(counter)
			tk.MustQuery(sql).Check(testkit.Rows())
			require.Equal(t, tc.hashes, testutil.ToFloat64(counter)-before, tc.indexAndPartition)
			tk.MustExec("drop table ru_inner")
		}
	})
	t.Run("prepared deferred hash", func(t *testing.T) {
		config.UpdateGlobal(func(c *config.Config) { c.RUV2.ReportMode = config.RUReportModeFull })
		tk.MustExec("create table ru_deferred(a varchar(10))")
		tk.MustExec("insert into ru_deferred values ('a'), ('b')")
		tk.MustExec("set @@tidb_enable_prepared_plan_cache = on")
		tk.MustExec("prepare d from 'select concat(a, md5(?)) from ru_deferred'")
		tk.MustExec("set @v = 'xyz'")
		counter := metrics.RUV2Unit.WithLabelValues("tidb", "projection", metrics.LblRUV2UnitExprHash)
		baseWork := metrics.RUV2Unit.WithLabelValues("tidb", "projection", metrics.LblRUV2UnitCPUWork)
		for _, hit := range []bool{false, true} {
			beforeWork := testutil.ToFloat64(baseWork)
			before := testutil.ToFloat64(counter)
			tk.MustQuery("execute d using @v")
			require.Equal(t, hit, tk.Session().GetSessionVars().FoundInPlanCache)
			require.Equal(t, 2.0, testutil.ToFloat64(counter)-before)
			require.Equal(t, 4.0, testutil.ToFloat64(baseWork)-beforeWork)
		}
	})
}

func TestStatementRUBackendScanBytesSQL(t *testing.T) {
	t.Cleanup(config.RestoreFunc())
	config.UpdateGlobal(func(cfg *config.Config) {
		cfg.RUV2.ReportMode = config.RUReportModeFull
		cfg.Instance.EnableCollectExecutionInfo.Store(true)
	})
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table ru_scan_bytes (id int primary key, v varchar(30), payload int, key idx_v(v))")
	tk.MustExec("insert into ru_scan_bytes (id,v) values (1, 'abc'), (2, 'longer value')")

	var owner *executor.StatementRUOwnerObservationForTest
	testfailpoint.EnableCall(t, statementRUOwnerInstallFailpoint, func(stmt *executor.ExecStmt) {
		if stmt.Ctx == tk.Session() {
			owner = executor.ObserveStatementRUOwnerForTest(stmt)
		}
	})
	connectionID := tk.Session().GetSessionVars().ConnectionID
	var observedBytes, observedOperators float64
	var published int
	testfailpoint.EnableCall(t, statementRUCalibrationUnitsFailpoint, func(observedConnectionID uint64, _ string, units ruv2.StmtUnits) {
		if observedConnectionID != connectionID {
			return
		}
		observedBytes, observedOperators = units.ScanBytes, units.OperatorNum
		published++
	})
	var responseBytes atomic.Uint64
	responseHook := func(req *tikvrpc.Request, resp *tikvrpc.Response) {
		if req == nil || resp == nil {
			return
		}
		var details *kvrpcpb.ExecDetailsV2
		switch r := resp.Resp.(type) {
		case *coprocessor.Response:
			details = r.ExecDetailsV2
		case *kvrpcpb.GetResponse:
			details = r.ExecDetailsV2
		case *kvrpcpb.BatchGetResponse:
			details = r.ExecDetailsV2
		}
		if details != nil {
			responseBytes.Add(details.GetScanDetailV2().GetTotalVersionsSize())
		}
	}
	unistore.UnistoreRPCClientResponseHook.Store(&responseHook)
	t.Cleanup(func() { unistore.UnistoreRPCClientResponseHook.Store(nil) })
	testfailpoint.Enable(t, "github.com/pingcap/tidb/pkg/store/mockstore/unistore/unistoreRPCClientResponseHook", "return(true)")
	for _, tc := range []struct {
		sql        string
		readsBytes bool
		operators  float64
	}{
		{"select * from ru_scan_bytes where id=1", true, 1},
		{"select * from ru_scan_bytes where id in (1,2)", true, 1},
		{"select * from ru_scan_bytes where id=999", false, 1},
		{"select * from ru_scan_bytes force index(primary) where id>0", true, 1},
		{"select v from ru_scan_bytes force index(idx_v) where v > 'a'", true, 1},
		{"select * from ru_scan_bytes force index(idx_v) where v > 'a'", true, 2},
		{"select * from ru_scan_bytes force index(idx_v) where v > 'z'", false, 1},
		{"select * from ru_scan_bytes force index(idx_v) where v > 'a' and payload = 10", true, 3},
		{"select * from ru_scan_bytes force index(idx_v) where v > 'z' and payload = 10", false, 1},
	} {
		owner, observedBytes, published = nil, 0, 0
		responseBytes.Store(0)
		tk.MustQuery(tc.sql)
		if !kerneltype.IsNextGen() {
			require.Nil(t, owner)
			require.Zero(t, published)
			continue
		}
		require.NotNil(t, owner)
		require.Equal(t, 1, published)
		require.Equal(t, tc.operators, observedOperators, tc.sql)
		require.Equal(t, float64(responseBytes.Load()), observedBytes)
		if tc.readsBytes {
			require.Positive(t, observedBytes)
		} else {
			require.Zero(t, observedBytes)
		}
	}

	if !kerneltype.IsNextGen() {
		return
	}
	tk.MustExec("create table ru_inner (id int primary key, a int, b int, key ia(a), key ib(b), key iab(a,b))")
	tk.MustExec("insert into ru_inner values (1,1,1)")
	tk.MustExec("create table ru_outer (id int primary key, a int)")
	tk.MustExec("insert into ru_outer values (1,1)")
	for _, tc := range []struct {
		name      string
		sql       string
		rows      int
		operators float64
	}{
		{"table reader with pushed selection", "select * from ru_inner ignore index(ia,ib,iab) where b=1", 1, 2},
		{"index reader with pushed selection", "select a,b from ru_inner force index(iab) where b=1", 1, 2},
		{"merge skips table", "select /*+ use_index_merge(ru_inner, ia, ib) */ * from ru_inner where a=8 or b=9", 0, 3},
		{"merge reads table", "select /*+ use_index_merge(ru_inner, ia, ib) */ * from ru_inner where a=1 or b=9", 1, 4},
		{"join skips inner", "select /*+ inl_join(ru_inner) */ ru_outer.id,ru_inner.b from ru_outer straight_join ru_inner force index(ia) on ru_inner.a=ru_outer.a where ru_outer.id>9", 0, 3},
		{"join reads inner", "select /*+ inl_join(ru_inner) */ ru_outer.id,ru_inner.b from ru_outer straight_join ru_inner force index(ia) on ru_inner.a=ru_outer.a where ru_outer.id>0", 1, 6},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := published
			require.Len(t, tk.MustQuery(tc.sql).Rows(), tc.rows)
			require.Equal(t, before+1, published)
			require.Equal(t, tc.operators, observedOperators)
		})
	}
}
