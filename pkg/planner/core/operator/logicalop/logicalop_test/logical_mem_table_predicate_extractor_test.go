// Copyright 2019 PingCAP, Inc.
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

package logicalop_test

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/domain"
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/base"
	"github.com/pingcap/tidb/pkg/planner/core/operator/logicalop"
	"github.com/pingcap/tidb/pkg/planner/core/operator/physicalop"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/util"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessionapi"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/pingcap/tidb/pkg/util/set"
	"github.com/stretchr/testify/require"
)

func getLogicalMemTable(t *testing.T, dom *domain.Domain, se sessionapi.Session, parser *parser.Parser, sql string) (*logicalop.LogicalMemTable, bool) {
	memTable, ok, _ := getLogicalMemTableWithRemained(t, dom, se, parser, sql)
	return memTable, ok
}

func getLogicalMemTableWithRemained(t *testing.T, dom *domain.Domain, se sessionapi.Session, parser *parser.Parser, sql string) (*logicalop.LogicalMemTable, bool, []expression.Expression) {
	se.GetSessionVars().PlanColumnID.Store(0)
	stmt, err := parser.ParseOneStmt(sql, "", "")
	require.NoError(t, err)

	ctx := context.Background()
	builder, _ := plannercore.NewPlanBuilder().Init(se.GetPlanCtx(), dom.InfoSchema(), hint.NewQBHintHandler(nil))
	nodeW := resolve.NewNodeW(stmt)
	plan, err := builder.Build(ctx, nodeW)
	require.NoError(t, err)

	logicalPlan, err := plannercore.LogicalOptimizeTest(ctx, builder.GetOptFlag(), plan.(base.LogicalPlan))
	require.NoError(t, err)

	// Obtain the leaf plan
	leafPlan := logicalPlan
	var remained []expression.Expression
	for len(leafPlan.Children()) > 0 {
		if selection, ok := leafPlan.(*logicalop.LogicalSelection); ok {
			remained = append(remained, selection.Conditions...)
		}
		leafPlan = leafPlan.Children()[0]
	}
	switch lg := leafPlan.(type) {
	case *logicalop.LogicalMemTable:
		return lg, true, remained
	case *logicalop.LogicalTableDual:
		return nil, false, remained
	}
	panic("unreachable")
}

func TestInfoSchemaDDLJobIDExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	defer se.Close()
	p := parser.New()
	for _, ca := range []struct {
		condition string
		minJobID  int64
	}{
		{"job_id >= 42", 42},
		{"job_id >= 42 and job_id >= 100", 100},
		{"job_id >= 9223372036854775807", 9223372036854775807},
		{"job_id >= -1", 0},
		{"job_id > 42", 0},
		{"job_id <= 42", 0},
		{"abs(job_id) >= 42", 0},
		{"job_id >= 42 or table_name = 't'", 0},
		{"table_name = 't'", 0},
	} {
		memTable, ok, remained := getLogicalMemTableWithRemained(t, dom, se, p,
			"select * from information_schema.ddl_jobs where "+ca.condition)
		require.True(t, ok, ca.condition)
		extractor := memTable.Extractor.(*plannercore.InfoSchemaDDLExtractor)
		require.Equal(t, ca.minJobID, extractor.MinJobID, ca.condition)
		require.NotEmpty(t, remained, ca.condition)
		if ca.minJobID > 0 {
			require.Contains(t, extractor.ExplainInfo(nil), fmt.Sprintf("min_job_id:%d", ca.minJobID))
		}
		// Re-extraction must not retain a bound from a previous predicate set.
		extractor.Extract(se.GetPlanCtx(), memTable.Schema(), memTable.OutputNames(), nil)
		require.Zero(t, extractor.MinJobID)
	}
}

func TestClusterConfigTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	parser := parser.New()
	var cases = []struct {
		sql         string
		nodeTypes   set.StringSet
		instances   set.StringSet
		skipRequest bool
		dual        bool
	}{
		{
			sql:       "select * from information_schema.cluster_config",
			nodeTypes: nil,
			instances: nil,
		},
		{
			sql:       "select * from information_schema.cluster_config where type='tikv'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where 'tikv'=type",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where 'TiKV'=type",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where 'tikv'=type",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where 'TiKV'=type or type='tidb'",
			nodeTypes: set.NewStringSet("tikv", "tidb"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where 'TiKV'=type or type='tidb' or type='pd'",
			nodeTypes: set.NewStringSet("tikv", "tidb", "pd"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where (type='tidb' or type='pd') and (instance='123.1.1.2:1234' or instance='123.1.1.4:1234')",
			nodeTypes: set.NewStringSet("tidb", "pd"),
			instances: set.NewStringSet("123.1.1.2:1234", "123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type in ('tikv', 'pd')",
			nodeTypes: set.NewStringSet("tikv", "pd"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_config where type in ('tikv', 'pd') and instance='123.1.1.2:1234'",
			nodeTypes: set.NewStringSet("tikv", "pd"),
			instances: set.NewStringSet("123.1.1.2:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type in ('tikv', 'pd') and instance in ('123.1.1.2:1234', '123.1.1.4:1234')",
			nodeTypes: set.NewStringSet("tikv", "pd"),
			instances: set.NewStringSet("123.1.1.2:1234", "123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type='tikv' and instance in ('123.1.1.2:1234', '123.1.1.4:1234')",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("123.1.1.2:1234", "123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type='tikv' and instance='123.1.1.4:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type='tikv' and instance='123.1.1.4:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type='tikv' and instance='cNs2dm.tikv.pingcap.com:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("cNs2dm.tikv.pingcap.com:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_config where type='TIKV' and instance='cNs2dm.tikv.pingcap.com:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("cNs2dm.tikv.pingcap.com:1234"),
		},
		{
			sql:         "select * from information_schema.cluster_config where type='tikv' and type='pd'",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
			dual:        true,
		},
		{
			sql:       "select * from information_schema.cluster_config where type='tikv' and type in ('pd', 'tikv')",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:         "select * from information_schema.cluster_config where type='tikv' and type in ('pd', 'tidb')",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
			dual:        true,
		},
		{
			sql:       "select * from information_schema.cluster_config where type in ('tikv', 'tidb') and type in ('pd', 'tidb')",
			nodeTypes: set.NewStringSet("tidb"),
			instances: set.NewStringSet(),
		},
		{
			sql:         "select * from information_schema.cluster_config where instance='123.1.1.4:1234' and instance='123.1.1.5:1234'",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
			dual:        true,
		},
		{
			sql:       "select * from information_schema.cluster_config where instance='123.1.1.4:1234' and instance in ('123.1.1.5:1234', '123.1.1.4:1234')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:         "select * from information_schema.cluster_config where instance='123.1.1.4:1234' and instance in ('123.1.1.5:1234', '123.1.1.6:1234')",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
			dual:        true,
		},
		{
			sql:       "select * from information_schema.cluster_config where instance in ('123.1.1.5:1234', '123.1.1.4:1234') and instance in ('123.1.1.5:1234', '123.1.1.6:1234')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet("123.1.1.5:1234"),
		},
		{
			sql: `select * from information_schema.cluster_config
				where instance in ('123.1.1.5:1234', '123.1.1.4:1234')
				  and instance in ('123.1.1.5:1234', '123.1.1.6:1234')
				  and type in ('tikv', 'tidb')
				  and type in ('pd', 'tidb')`,
			nodeTypes: set.NewStringSet("tidb"),
			instances: set.NewStringSet("123.1.1.5:1234"),
		},
		{
			sql: `select * from information_schema.cluster_config
				where instance in ('123.1.1.5:1234', '123.1.1.4:1234')
				  and instance in ('123.1.1.5:1234', '123.1.1.6:1234')
				  and instance in ('123.1.1.6:1234', '123.1.1.7:1234')
				  and instance in ('123.1.1.7:1234', '123.1.1.8:1234')`,
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
		},
	}
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ca.dual {
			require.False(t, ok, ca.sql)
		} else {
			require.True(t, ok, ca.sql)
			require.NotNil(t, logicalMemTable.Extractor)
			clusterConfigExtractor := logicalMemTable.Extractor.(*plannercore.ClusterTableExtractor)
			require.EqualValues(t, ca.nodeTypes, clusterConfigExtractor.NodeTypes, "SQL: %v", ca.sql)
			require.EqualValues(t, ca.instances, clusterConfigExtractor.Instances, "SQL: %v", ca.sql)
			require.EqualValues(t, ca.skipRequest, clusterConfigExtractor.SkipRequest, "SQL: %v", ca.sql)
		}
	}
}

func timestamp(t *testing.T, s string) int64 {
	tt, err := time.ParseInLocation("2006-01-02 15:04:05.999", s, time.Local)
	require.NoError(t, err)
	return tt.UnixMilli()
}

func TestStatementsSummaryExtractorOpenEndedTimeRange(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	se.GetSessionVars().TimeZone = time.Local
	se.GetSessionVars().StmtCtx.SetTimeZone(time.Local)

	minTime, err := types.MinDatetime.GoTime(time.UTC)
	require.NoError(t, err)
	maxTime, err := types.MaxDatetime.GoTime(time.UTC)
	require.NoError(t, err)
	startTime := time.Date(2020, 1, 1, 0, 0, 0, 0, time.Local)
	endTime := time.Date(2020, 1, 2, 0, 0, 0, 0, time.Local)
	cases := []struct {
		sql   string
		start time.Time
		end   time.Time
	}{
		{
			sql:   "select * from information_schema.statements_summary where summary_end_time >= '2020-01-01 00:00:00'",
			start: startTime,
			end:   maxTime,
		},
		{
			sql:   "select * from information_schema.statements_summary where summary_begin_time <= '2020-01-02 00:00:00'",
			start: minTime,
			end:   endTime,
		},
	}

	p := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, p, ca.sql)
		require.True(t, ok, ca.sql)
		extractor, ok := logicalMemTable.Extractor.(*plannercore.StatementsSummaryExtractor)
		require.True(t, ok, ca.sql)
		require.NotNil(t, extractor.CoarseTimeRange, ca.sql)
		require.Equal(t, ca.start, extractor.CoarseTimeRange.StartTime, ca.sql)
		require.Equal(t, ca.end, extractor.CoarseTimeRange.EndTime, ca.sql)
	}

	tk := testkit.NewTestKitWithSession(t, store, se)
	tk.MustExec("set time_zone = '+08:00'")
	tk.MustQuery("explain select * from information_schema.statements_summary where summary_end_time >= '2020-01-01 00:00:00'").MultiCheckContain([]string{
		"end_time: 9999-12-31 23:59:59.999999",
	})
}

func TestStatementsSummaryExtractorPreparedTimeRange(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set time_zone = '+00:00'")
	tk.MustExec("set tidb_enable_prepared_plan_cache = 1")
	tk.MustExec("prepare stmt from 'select digest, sum(exec_count) from information_schema.statements_summary_history where summary_begin_time <= from_unixtime(?) and summary_end_time >= from_unixtime(?) group by digest'")
	tk.MustExec("set @end = 1577923200, @begin = 1577836800")
	tk.MustQuery("execute stmt using @end, @begin")
	preparedPlan := tk.Session().ShowProcess().Plan
	if execute, ok := preparedPlan.(*plannercore.Execute); ok {
		preparedPlan = execute.Plan
	}
	plan, ok := preparedPlan.(base.PhysicalPlan)
	require.True(t, ok, "%T", preparedPlan)
	for len(plan.Children()) > 0 {
		plan = plan.Children()[0]
	}
	memTable, ok := plan.(*physicalop.PhysicalMemTable)
	require.True(t, ok)
	extractor := memTable.Extractor.(*plannercore.StatementsSummaryExtractor)
	require.NotNil(t, extractor.CoarseTimeRange)
	require.Equal(t, time.Unix(1577836800, 0).UTC(), extractor.CoarseTimeRange.StartTime.UTC())
	require.Equal(t, time.Unix(1577923200, 0).UTC(), extractor.CoarseTimeRange.EndTime.UTC())
}

func TestStatementsSummaryExtractorPreparedTimeRangeDST(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	for _, ca := range []struct {
		name      string
		timezone  string
		bound     string
		skipRange bool
	}{
		{"NewYorkFold", "America/New_York", "2024-11-03 01:30:00", true},
		{"NewYorkGap", "America/New_York", "2024-03-10 02:30:00", true},
		{"LordHoweFold", "Australia/Lord_Howe", "2024-04-07 01:45:00", true},
		{"LordHoweGap", "Australia/Lord_Howe", "2024-10-06 02:15:00", true},
		{"NewYorkAfterFold", "America/New_York", "2024-11-03 03:30:00", false},
		{"UTC", "+00:00", "2024-11-03 01:30:00", false},
	} {
		t.Run(ca.name, func(t *testing.T) {
			tk.MustExec("set time_zone = '" + ca.timezone + "'")
			tk.MustExec("prepare dst_stmt from 'select digest from information_schema.statements_summary_history where summary_begin_time <= cast(? as datetime) and summary_end_time >= cast(? as datetime)'")
			tk.MustExec("set @bound = '" + ca.bound + "'")
			tk.MustQuery("execute dst_stmt using @bound, @bound")
			plan := tk.Session().ShowProcess().Plan
			if execute, ok := plan.(*plannercore.Execute); ok {
				plan = execute.Plan
			}
			physical, ok := plan.(base.PhysicalPlan)
			require.True(t, ok, "%T", plan)
			for len(physical.Children()) > 0 {
				physical = physical.Children()[0]
			}
			memTable, ok := physical.(*physicalop.PhysicalMemTable)
			require.True(t, ok, "%T", physical)
			extractor := memTable.Extractor.(*plannercore.StatementsSummaryExtractor)
			require.False(t, extractor.SkipRequest)
			if ca.skipRange {
				require.Nil(t, extractor.CoarseTimeRange)
				return
			}
			require.NotNil(t, extractor.CoarseTimeRange)
		})
	}
}

func TestStatementsSummaryExtractorConservativeTimeRange(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	se.GetSessionVars().TimeZone = time.UTC
	se.GetSessionVars().StmtCtx.SetTimeZone(time.UTC)
	p := parser.New()
	for _, ca := range []struct {
		name      string
		predicate string
		start     string
		end       string
	}{
		{
			name:      "CrossedEndpoints",
			predicate: "summary_begin_time <= '2022-12-27 02:01:00' and summary_end_time >= '2022-12-27 02:02:00'",
		},
		{
			name:      "StrictPoint",
			predicate: "summary_begin_time < '2022-12-27 02:05:00' and summary_end_time > '2022-12-27 02:05:00'",
			start:     "2022-12-27T02:05:00Z",
			end:       "2022-12-27T02:05:00Z",
		},
		{
			name:      "FractionalPoint",
			predicate: "summary_begin_time < '2022-12-27 02:00:00.000500' and summary_end_time >= '2022-12-27 02:00:00'",
			start:     "2022-12-27T02:00:00Z",
			end:       "2022-12-27T02:00:00.000500Z",
		},
		{
			name:      "FutureOverflow",
			predicate: "summary_begin_time <= '3001-01-18 23:59:59'",
		},
		{
			name:      "PastOverflow",
			predicate: "summary_end_time >= '1000-01-01 00:00:00'",
		},
		{
			name:      "SafeBoundSurvives",
			predicate: "summary_begin_time <= '3001-01-18 23:59:59' and summary_end_time >= '2022-12-27 02:00:00'",
			start:     "2022-12-27T02:00:00Z",
			end:       "9999-12-31T23:59:59.999999Z",
		},
		{
			name:      "StrictUnixNanoMaximum",
			predicate: "summary_end_time > '2262-04-11 23:47:16.854775'",
			start:     "2262-04-11T23:47:16.854775Z",
			end:       "9999-12-31T23:59:59.999999Z",
		},
		{
			name:      "AboveUnixNanoMaximum",
			predicate: "summary_begin_time <= '2262-04-11 23:47:16.854776'",
		},
		{
			name:      "StrictUnixNanoMinimum",
			predicate: "summary_begin_time < '1677-09-21 00:12:43.145225'",
			start:     "0001-01-01T00:00:00Z",
			end:       "1677-09-21T00:12:43.145225Z",
		},
		{
			name:      "BelowUnixNanoMinimum",
			predicate: "summary_end_time >= '1677-09-21 00:12:43.145224'",
		},
	} {
		t.Run(ca.name, func(t *testing.T) {
			memTable, ok, remained := getLogicalMemTableWithRemained(t, dom, se, p,
				"select digest from information_schema.statements_summary_history where "+ca.predicate)
			require.True(t, ok)
			extractor := memTable.Extractor.(*plannercore.StatementsSummaryExtractor)
			require.False(t, extractor.SkipRequest)
			require.NotEmpty(t, remained)
			if ca.start == "" {
				require.Nil(t, extractor.CoarseTimeRange)
				return
			}
			require.NotNil(t, extractor.CoarseTimeRange)
			start, err := time.Parse(time.RFC3339Nano, ca.start)
			require.NoError(t, err)
			end, err := time.Parse(time.RFC3339Nano, ca.end)
			require.NoError(t, err)
			require.True(t, start.Equal(extractor.CoarseTimeRange.StartTime))
			require.True(t, end.Equal(extractor.CoarseTimeRange.EndTime))
		})
	}
}

func TestClusterLogTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	parser := parser.New()
	var cases = []struct {
		sql                string
		nodeTypes          set.StringSet
		instances          set.StringSet
		skipRequest        bool
		startTime, endTime int64
		patterns           []string
		level              set.StringSet
	}{
		{
			sql:       "select * from information_schema.cluster_log",
			nodeTypes: nil,
			instances: nil,
		},
		{
			// Test for invalid time.
			sql:       "select * from information_schema.cluster_log where time='2019-10-10 10::10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where type='tikv'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where 'tikv'=type",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where 'TiKV'=type",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where 'TiKV'=type or type='tidb'",
			nodeTypes: set.NewStringSet("tikv", "tidb"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where 'TiKV'=type or type='tidb' or type='pd'",
			nodeTypes: set.NewStringSet("tikv", "tidb", "pd"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where (type='tidb' or type='pd') and (instance='123.1.1.2:1234' or instance='123.1.1.4:1234')",
			nodeTypes: set.NewStringSet("tidb", "pd"),
			instances: set.NewStringSet("123.1.1.2:1234", "123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type in ('tikv', 'pd')",
			nodeTypes: set.NewStringSet("tikv", "pd"),
			instances: set.NewStringSet(),
		},
		{
			sql:       "select * from information_schema.cluster_log where type in ('tikv', 'pd') and instance='123.1.1.2:1234'",
			nodeTypes: set.NewStringSet("tikv", "pd"),
			instances: set.NewStringSet("123.1.1.2:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type in ('tikv', 'pd') and instance in ('123.1.1.2:1234', '123.1.1.4:1234')",
			nodeTypes: set.NewStringSet("tikv", "pd"),
			instances: set.NewStringSet("123.1.1.2:1234", "123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type='tikv' and instance in ('123.1.1.2:1234', '123.1.1.4:1234')",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("123.1.1.2:1234", "123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type='tikv' and instance='123.1.1.4:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type='tikv' and instance='123.1.1.4:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type='tikv' and instance='cNs2dm.tikv.pingcap.com:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("cNs2dm.tikv.pingcap.com:1234"),
		},
		{
			sql:       "select * from information_schema.cluster_log where type='TIKV' and instance='cNs2dm.tikv.pingcap.com:1234'",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet("cNs2dm.tikv.pingcap.com:1234"),
		},
		{
			sql:         "select * from information_schema.cluster_log where type='tikv' and type='pd'",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where type='tikv' and type in ('pd', 'tikv')",
			nodeTypes: set.NewStringSet("tikv"),
			instances: set.NewStringSet(),
		},
		{
			sql:         "select * from information_schema.cluster_log where type='tikv' and type in ('pd', 'tidb')",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where type in ('tikv', 'tidb') and type in ('pd', 'tidb')",
			nodeTypes: set.NewStringSet("tidb"),
			instances: set.NewStringSet(),
		},
		{
			sql:         "select * from information_schema.cluster_log where instance='123.1.1.4:1234' and instance='123.1.1.5:1234'",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where instance='123.1.1.4:1234' and instance in ('123.1.1.5:1234', '123.1.1.4:1234')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:         "select * from information_schema.cluster_log where instance='123.1.1.4:1234' and instance in ('123.1.1.5:1234', '123.1.1.6:1234')",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where instance in ('123.1.1.5:1234', '123.1.1.4:1234') and instance in ('123.1.1.5:1234', '123.1.1.6:1234')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet("123.1.1.5:1234"),
		},
		{
			sql: `select * from information_schema.cluster_log
				where instance in ('123.1.1.5:1234', '123.1.1.4:1234')
				  and instance in ('123.1.1.5:1234', '123.1.1.6:1234')
				  and type in ('tikv', 'tidb')
				  and type in ('pd', 'tidb')`,
			nodeTypes: set.NewStringSet("tidb"),
			instances: set.NewStringSet("123.1.1.5:1234"),
		},
		{
			sql: `select * from information_schema.cluster_log
				where instance in ('123.1.1.5:1234', '123.1.1.4:1234')
				  and instance in ('123.1.1.5:1234', '123.1.1.6:1234')
				  and instance in ('123.1.1.6:1234', '123.1.1.7:1234')
				  and instance in ('123.1.1.7:1234', '123.1.1.8:1234')`,
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where time='2019-10-10 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10"),
			endTime:   timestamp(t, "2019-10-10 10:10:10"),
		},
		{
			sql:       "select * from information_schema.cluster_log where time>='2019-10-10 10:10:10' and time<='2019-10-11 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10"),
			endTime:   timestamp(t, "2019-10-11 10:10:10"),
		},
		{
			sql:       "select * from information_schema.cluster_log where time>'2019-10-10 10:10:10' and time<'2019-10-11 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10") + 1,
			endTime:   timestamp(t, "2019-10-11 10:10:10") - 1,
		},
		{
			sql:       "select * from information_schema.cluster_log where time>='2019-10-10 10:10:10' and time<'2019-10-11 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10"),
			endTime:   timestamp(t, "2019-10-11 10:10:10") - 1,
		},
		{
			sql:       "select * from information_schema.cluster_log where '2019-10-10 10:10:10' < time and '2019-10-11 10:10:10' > time",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10") + 1,
			endTime:   timestamp(t, "2019-10-11 10:10:10") - 1,
		},
		{
			sql:         "select * from information_schema.cluster_log where time>='2019-10-12 10:10:10' and time<'2019-10-11 10:10:10'",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			startTime:   timestamp(t, "2019-10-12 10:10:10"),
			endTime:     timestamp(t, "2019-10-11 10:10:10") - 1,
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where time>='2019-10-10 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10"),
		},
		{
			sql:       "select * from information_schema.cluster_log where time>='2019-10-10 10:10:10' and  time>='2019-10-11 10:10:10' and  time>='2019-10-12 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-12 10:10:10"),
		},
		{
			sql:       "select * from information_schema.cluster_log where time>='2019-10-10 10:10:10' and  time>='2019-10-11 10:10:10' and  time>='2019-10-12 10:10:10' and time='2019-10-13 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-13 10:10:10"),
			endTime:   timestamp(t, "2019-10-13 10:10:10"),
		},
		{
			sql:         "select * from information_schema.cluster_log where time<='2019-10-10 10:10:10' and time='2019-10-13 10:10:10'",
			nodeTypes:   set.NewStringSet(),
			instances:   set.NewStringSet(),
			startTime:   timestamp(t, "2019-10-13 10:10:10"),
			endTime:     timestamp(t, "2019-10-10 10:10:10"),
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.cluster_log where time='2019-10-10 10:10:10' and time<='2019-10-13 10:10:10'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10"),
			endTime:   timestamp(t, "2019-10-10 10:10:10"),
		},
		{
			sql:       "select * from information_schema.cluster_log where time>='2019-10-10 10:10:10' and message like '%a%'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			startTime: timestamp(t, "2019-10-10 10:10:10"),
			patterns:  []string{"^.*a.*$"},
		},
		{
			sql:       "select * from information_schema.cluster_log where message like '%a%' and message regexp '^b'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"^.*a.*$", "^b"},
		},
		{
			sql:       "select * from information_schema.cluster_log where message='gc'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"^gc$"},
		},
		{
			sql:       "select * from information_schema.cluster_log where message='.*txn.*'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"^" + regexp.QuoteMeta(".*txn.*") + "$"},
		},
		{
			sql: `select * from information_schema.cluster_log
				where instance in ('123.1.1.5:1234', '123.1.1.4:1234')
				  and (type='tidb' or type='pd')
				  and message like '%coprocessor%'
				  and message regexp '.*txn=123.*'
				  and level in ('debug', 'info', 'ERROR')`,
			nodeTypes: set.NewStringSet("tidb", "pd"),
			instances: set.NewStringSet("123.1.1.5:1234", "123.1.1.4:1234"),
			level:     set.NewStringSet("debug", "info", "error"),
			patterns:  []string{"^.*coprocessor.*$", ".*txn=123.*"},
		},
		{
			sql:       "select * from information_schema.cluster_log where (message regexp '.*pd.*' or message regexp '.*tidb.*' or message like '%tikv%')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{".*pd.*|.*tidb.*|^.*tikv.*$"},
		},
		{
			sql:       "select * from information_schema.cluster_log where (level = 'debug' or level = 'ERROR')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			level:     set.NewStringSet("debug", "error"),
		},
		{
			// ILIKE is case-insensitive while the pattern is matched
			// case-sensitively by the remote log search, so it is pushed down as a
			// case-insensitive group -- an "ERROR" line still matches '%error%'.
			// The predicate stays for a scalar recheck (see the executor test in
			// TestClusterLogTableIlike), and a pattern is still produced so the
			// retriever does not reject the scan as a full-log scan.
			sql:       "select * from information_schema.cluster_log where message ilike '%error%'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"(?i:^.*error.*$)"},
		},
		{
			// Same for an ILIKE carrying a non-default ESCAPE ('#%' is a literal '%').
			sql:       "select * from information_schema.cluster_log where message ilike '%error#%%' escape '#'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"(?i:^.*error%.*$)"},
		},
		{
			// In a DNF the scoped (?i:...) keeps the case-insensitive branch from
			// leaking case folding onto the case-sensitive one across the '|'.
			sql:       "select * from information_schema.cluster_log where (message ilike '%pd%' or message like '%tikv%')",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"(?i:^.*pd.*$)|^.*tikv.*$"},
		},
		{
			// A case-sensitive LIKE still pushes down, honouring a custom ESCAPE
			// so the pattern matches the predicate ('#%' is a literal '%').
			sql:       "select * from information_schema.cluster_log where message like '%a#%b%' escape '#'",
			nodeTypes: set.NewStringSet(),
			instances: set.NewStringSet(),
			patterns:  []string{"^.*a%b.*$"},
		},
	}
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor, ca.sql)

			clusterConfigExtractor := logicalMemTable.Extractor.(*plannercore.ClusterLogTableExtractor)
			require.EqualValues(t, ca.nodeTypes, clusterConfigExtractor.NodeTypes, "SQL: %v", ca.sql)
			require.EqualValues(t, ca.instances, clusterConfigExtractor.Instances, "SQL: %v", ca.sql)
			require.EqualValues(t, ca.skipRequest, clusterConfigExtractor.SkipRequest, "SQL: %v", ca.sql)
			if ca.startTime > 0 {
				require.Equal(t, ca.startTime, clusterConfigExtractor.StartTime, "SQL: %v", ca.sql)
			}
			if ca.endTime > 0 {
				require.Equal(t, ca.endTime, clusterConfigExtractor.EndTime, "SQL: %v", ca.sql)
			}
			require.EqualValues(t, ca.patterns, clusterConfigExtractor.Patterns, "SQL: %v", ca.sql)
			if len(ca.level) > 0 {
				require.EqualValues(t, ca.level, clusterConfigExtractor.LogLevels, "SQL: %v", ca.sql)
			}
		} else {
			require.True(t, ca.skipRequest, ca.sql)
		}
	}
}

func TestMetricTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	parseTime := func(t *testing.T, s string) time.Time {
		tt, err := time.ParseInLocation(util.MetricTableTimeFormat, s, time.Local)
		require.NoError(t, err)
		return tt
	}

	parser := parser.New()
	var cases = []struct {
		sql                string
		skipRequest        bool
		startTime, endTime time.Time
		labelConditions    map[string]set.StringSet
		quantiles          []float64
		promQL             string
	}{
		{
			sql:    "select * from metrics_schema.tidb_query_duration",
			promQL: "histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))",
		},
		{
			sql:    "select * from metrics_schema.tidb_query_duration where instance='127.0.0.1:10080'",
			promQL: `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{instance="127.0.0.1:10080"}[60s])) by (le,sql_type,instance))`,
			labelConditions: map[string]set.StringSet{
				"instance": set.NewStringSet("127.0.0.1:10080"),
			},
		},
		{
			sql:    "select * from metrics_schema.tidb_query_duration where instance='127.0.0.1:10080' or instance='127.0.0.1:10081'",
			promQL: `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{instance=~"127.0.0.1:10080|127.0.0.1:10081"}[60s])) by (le,sql_type,instance))`,
			labelConditions: map[string]set.StringSet{
				"instance": set.NewStringSet("127.0.0.1:10080", "127.0.0.1:10081"),
			},
		},
		{
			sql:    "select * from metrics_schema.tidb_query_duration where instance='127.0.0.1:10080' and sql_type='general'",
			promQL: `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{instance="127.0.0.1:10080",sql_type="general"}[60s])) by (le,sql_type,instance))`,
			labelConditions: map[string]set.StringSet{
				"instance": set.NewStringSet("127.0.0.1:10080"),
				"sql_type": set.NewStringSet("general"),
			},
		},
		{
			sql:    "select * from metrics_schema.tidb_query_duration where instance='127.0.0.1:10080' or sql_type='general'",
			promQL: `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))`,
		},
		{
			sql:    "select * from metrics_schema.tidb_query_duration where instance='127.0.0.1:10080' and sql_type='Update' and time='2019-10-10 10:10:10'",
			promQL: `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{instance="127.0.0.1:10080",sql_type="Update"}[60s])) by (le,sql_type,instance))`,
			labelConditions: map[string]set.StringSet{
				"instance": set.NewStringSet("127.0.0.1:10080"),
				"sql_type": set.NewStringSet("Update"),
			},
			startTime: parseTime(t, "2019-10-10 10:10:10"),
			endTime:   parseTime(t, "2019-10-10 10:10:10"),
		},
		{
			sql:       "select * from metrics_schema.tidb_query_duration where time>'2019-10-10 10:10:10' and time<'2019-10-11 10:10:10'",
			promQL:    `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))`,
			startTime: parseTime(t, "2019-10-10 10:10:10.001"),
			endTime:   parseTime(t, "2019-10-11 10:10:09.999"),
		},
		{
			sql:       "select * from metrics_schema.tidb_query_duration where time>='2019-10-10 10:10:10'",
			promQL:    `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))`,
			startTime: parseTime(t, "2019-10-10 10:10:10"),
			endTime:   parseTime(t, "2019-10-10 10:20:10"),
		},
		{
			sql:       "select * from metrics_schema.tidb_query_duration where '2019-10-10 10:10:10' < time and '2019-10-11 10:10:10' > time",
			promQL:    `histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))`,
			startTime: parseTime(t, "2019-10-10 10:10:10.001"),
			endTime:   parseTime(t, "2019-10-11 10:10:09.999"),
		},
		{
			sql:         "select * from metrics_schema.tidb_query_duration where time>='2019-10-10 10:10:10' and time<='2019-10-09 10:10:10'",
			promQL:      "",
			startTime:   parseTime(t, "2019-10-10 10:10:10"),
			endTime:     parseTime(t, "2019-10-09 10:10:10"),
			skipRequest: true,
		},
		{
			sql:       "select * from metrics_schema.tidb_query_duration where time<='2019-10-09 10:10:10'",
			promQL:    "histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))",
			startTime: parseTime(t, "2019-10-09 10:00:10"),
			endTime:   parseTime(t, "2019-10-09 10:10:10"),
		},
		{
			sql: "select * from metrics_schema.tidb_query_duration where quantile=0.9 or quantile=0.8",
			promQL: "histogram_quantile(0.8, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))," +
				"histogram_quantile(0.9, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))",
			quantiles: []float64{0.8, 0.9},
		},
		{
			sql:       "select * from metrics_schema.tidb_query_duration where quantile=0",
			promQL:    "histogram_quantile(0, sum(rate(tidb_server_handle_query_duration_seconds_bucket{}[60s])) by (le,sql_type,instance))",
			quantiles: []float64{0},
		},
	}
	se.GetSessionVars().TimeZone = time.Local
	se.GetSessionVars().StmtCtx.SetTimeZone(time.Local)
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor)
			metricTableExtractor := logicalMemTable.Extractor.(*plannercore.MetricTableExtractor)
			if len(ca.labelConditions) > 0 {
				require.EqualValues(t, ca.labelConditions, metricTableExtractor.LabelConditions, "SQL: %v", ca.sql)
			}
			require.EqualValues(t, ca.skipRequest, metricTableExtractor.SkipRequest, "SQL: %v", ca.sql)
			if len(metricTableExtractor.Quantiles) > 0 {
				require.EqualValues(t, ca.quantiles, metricTableExtractor.Quantiles)
			}
			if !ca.skipRequest {
				promQL := metricTableExtractor.GetMetricTablePromQL(se.GetPlanCtx(), "tidb_query_duration")
				require.EqualValues(t, promQL, ca.promQL, "SQL: %v", ca.sql)
				start, end := metricTableExtractor.StartTime, metricTableExtractor.EndTime
				require.GreaterOrEqual(t, end.UnixNano(), start.UnixNano())
				if ca.startTime.Unix() > 0 {
					require.EqualValues(t, ca.startTime, metricTableExtractor.StartTime, "SQL: %v, start_time: %v", ca.sql, metricTableExtractor.StartTime)
				}
				if ca.endTime.Unix() > 0 {
					require.EqualValues(t, ca.endTime, metricTableExtractor.EndTime, "SQL: %v, end_time: %v", ca.sql, metricTableExtractor.EndTime)
				}
			}
		} else {
			require.True(t, ca.skipRequest, ca.sql)
		}
	}
}

func TestMetricsSummaryTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql         string
		names       set.StringSet
		quantiles   []float64
		skipRequest bool
	}{
		{
			sql: "select * from information_schema.metrics_summary",
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile='0.999'",
			quantiles: []float64{0.999},
		},
		{
			sql:       "select * from information_schema.metrics_summary where '0.999'=quantile or quantile='0.95'",
			quantiles: []float64{0.999, 0.95},
		},
		{
			sql:       "select * from information_schema.metrics_summary where '0.999'=quantile or quantile='0.95' or quantile='0.99'",
			quantiles: []float64{0.999, 0.95, 0.99},
		},
		{
			sql:       "select * from information_schema.metrics_summary where (quantile='0.95' or quantile='0.99') and (metrics_name='metric_name3' or metrics_name='metric_name1')",
			quantiles: []float64{0.95, 0.99},
			names:     set.NewStringSet("metric_name3", "metric_name1"),
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile in ('0.999', '0.99')",
			quantiles: []float64{0.999, 0.99},
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile in ('0.999', '0.99') and metrics_name='metric_name1'",
			quantiles: []float64{0.999, 0.99},
			names:     set.NewStringSet("metric_name1"),
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile in ('0.999', '0.99') and metrics_name in ('metric_name1', 'metric_name2')",
			quantiles: []float64{0.999, 0.99},
			names:     set.NewStringSet("metric_name1", "metric_name2"),
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile='0.999' and metrics_name in ('metric_name1', 'metric_name2')",
			quantiles: []float64{0.999},
			names:     set.NewStringSet("metric_name1", "metric_name2"),
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile='0.999' and metrics_name='metric_NAME3'",
			quantiles: []float64{0.999},
			names:     set.NewStringSet("metric_name3"),
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile='0.999' and quantile in ('0.99', '0.999')",
			quantiles: []float64{0.999},
		},
		{
			sql:       "select * from information_schema.metrics_summary where quantile in ('0.999', '0.95') and quantile in ('0.99', '0.95')",
			quantiles: []float64{0.95},
		},
		{
			sql: `select * from information_schema.metrics_summary
				where metrics_name in ('metric_name1', 'metric_name4')
				  and metrics_name in ('metric_name5', 'metric_name4')
				  and quantile in ('0.999', '0.95')
				  and quantile in ('0.99', '0.95')
				  and quantile in (0.80, 0.90)`,
			skipRequest: true,
		},
		{
			sql: `select * from information_schema.metrics_summary
				where metrics_name in ('metric_name1', 'metric_name4')
				  and metrics_name in ('metric_name5', 'metric_name4')
				  and metrics_name in ('metric_name5', 'metric_name1')
				  and metrics_name in ('metric_name1', 'metric_name3')`,
			skipRequest: true,
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		sort.Float64s(ca.quantiles)

		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor)

			extractor := logicalMemTable.Extractor.(*plannercore.MetricSummaryTableExtractor)
			if len(ca.quantiles) > 0 {
				require.EqualValues(t, ca.quantiles, extractor.Quantiles, "SQL: %v", ca.sql)
			}
			if len(ca.names) > 0 {
				require.EqualValues(t, ca.names, extractor.MetricsNames, "SQL: %v", ca.sql)
			}
			require.Equal(t, ca.skipRequest, extractor.SkipRequest, "SQL: %v", ca.sql)
		} else {
			require.True(t, ca.skipRequest, "SQL: %v", ca.sql)
		}
	}
}

func TestInspectionResultTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql            string
		rules          set.StringSet
		items          set.StringSet
		skipInspection bool
	}{
		{
			sql: "select * from information_schema.inspection_result",
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl'",
			rules: set.NewStringSet("ddl"),
		},
		{
			sql:   "select * from information_schema.inspection_result where 'ddl'=rule",
			rules: set.NewStringSet("ddl"),
		},
		{
			sql:   "select * from information_schema.inspection_result where 'ddl'=rule",
			rules: set.NewStringSet("ddl"),
		},
		{
			sql:   "select * from information_schema.inspection_result where 'ddl'=rule or rule='config'",
			rules: set.NewStringSet("ddl", "config"),
		},
		{
			sql:   "select * from information_schema.inspection_result where 'ddl'=rule or rule='config' or rule='slow_query'",
			rules: set.NewStringSet("ddl", "config", "slow_query"),
		},
		{
			sql:   "select * from information_schema.inspection_result where (rule='config' or rule='slow_query') and (item='ddl.owner' or item='ddl.lease')",
			rules: set.NewStringSet("config", "slow_query"),
			items: set.NewStringSet("ddl.owner", "ddl.lease"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule in ('ddl', 'slow_query')",
			rules: set.NewStringSet("ddl", "slow_query"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule in ('ddl', 'slow_query') and item='ddl.lease'",
			rules: set.NewStringSet("ddl", "slow_query"),
			items: set.NewStringSet("ddl.lease"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule in ('ddl', 'slow_query') and item in ('ddl.lease', '123.1.1.4:1234')",
			rules: set.NewStringSet("ddl", "slow_query"),
			items: set.NewStringSet("ddl.lease", "123.1.1.4:1234"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl' and item in ('ddl.lease', '123.1.1.4:1234')",
			rules: set.NewStringSet("ddl"),
			items: set.NewStringSet("ddl.lease", "123.1.1.4:1234"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl' and item='123.1.1.4:1234'",
			rules: set.NewStringSet("ddl"),
			items: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl' and item='123.1.1.4:1234'",
			rules: set.NewStringSet("ddl"),
			items: set.NewStringSet("123.1.1.4:1234"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl' and item='DDL.lease'",
			rules: set.NewStringSet("ddl"),
			items: set.NewStringSet("ddl.lease"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl' and item='ddl.OWNER'",
			rules: set.NewStringSet("ddl"),
			items: set.NewStringSet("ddl.owner"),
		},
		{
			sql:            "select * from information_schema.inspection_result where rule='ddl' and rule='slow_query'",
			skipInspection: true,
		},
		{
			sql:   "select * from information_schema.inspection_result where rule='ddl' and rule in ('slow_query', 'ddl')",
			rules: set.NewStringSet("ddl"),
		},
		{
			sql:   "select * from information_schema.inspection_result where rule in ('ddl', 'config') and rule in ('slow_query', 'config')",
			rules: set.NewStringSet("config"),
		},
		{
			sql:            "select * from information_schema.inspection_result where item='ddl.lease' and item='raftstore.threadpool'",
			skipInspection: true,
		},
		{
			sql:   "select * from information_schema.inspection_result where item='raftstore.threadpool' and item in ('raftstore.threadpool', 'ddl.lease')",
			items: set.NewStringSet("raftstore.threadpool"),
		},
		{
			sql:            "select * from information_schema.inspection_result where item='raftstore.threadpool' and item in ('ddl.lease', 'scheduler.limit')",
			skipInspection: true,
		},
		{
			sql:   "select * from information_schema.inspection_result where item in ('ddl.lease', 'scheduler.limit') and item in ('raftstore.threadpool', 'scheduler.limit')",
			items: set.NewStringSet("scheduler.limit"),
		},
		{
			sql: `select * from information_schema.inspection_result
				where item in ('ddl.lease', 'scheduler.limit')
				  and item in ('raftstore.threadpool', 'scheduler.limit')
				  and rule in ('ddl', 'config')
				  and rule in ('slow_query', 'config')`,
			rules: set.NewStringSet("config"),
			items: set.NewStringSet("scheduler.limit"),
		},
		{
			sql: `select * from information_schema.inspection_result
				where item in ('ddl.lease', 'scheduler.limit')
				  and item in ('raftstore.threadpool', 'scheduler.limit')
				  and item in ('raftstore.threadpool', 'ddl.lease')
				  and item in ('ddl.lease', 'ddl.owner')`,
			skipInspection: true,
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor)

			clusterConfigExtractor := logicalMemTable.Extractor.(*plannercore.InspectionResultTableExtractor)
			if len(ca.rules) > 0 {
				require.EqualValues(t, ca.rules, clusterConfigExtractor.Rules, "SQL: %v", ca.sql)
			}
			if len(ca.items) > 0 {
				require.EqualValues(t, ca.items, clusterConfigExtractor.Items, "SQL: %v", ca.sql)
			}
			require.Equal(t, ca.skipInspection, clusterConfigExtractor.SkipInspection, "SQL: %v", ca.sql)
		} else {
			require.True(t, ca.skipInspection, "SQL: %v", ca.sql)
		}
	}
}

func TestInspectionSummaryTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql            string
		rules          set.StringSet
		names          set.StringSet
		quantiles      set.Float64Set
		skipInspection bool
	}{
		{
			sql: "select * from information_schema.inspection_summary",
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule='ddl'",
			rules: set.NewStringSet("ddl"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where 'ddl'=rule or rule='config'",
			rules: set.NewStringSet("ddl", "config"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where 'ddl'=rule or rule='config' or rule='slow_query'",
			rules: set.NewStringSet("ddl", "config", "slow_query"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where (rule='config' or rule='slow_query') and (metrics_name='metric_name3' or metrics_name='metric_name1')",
			rules: set.NewStringSet("config", "slow_query"),
			names: set.NewStringSet("metric_name3", "metric_name1"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule in ('ddl', 'slow_query')",
			rules: set.NewStringSet("ddl", "slow_query"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule in ('ddl', 'slow_query') and metrics_name='metric_name1'",
			rules: set.NewStringSet("ddl", "slow_query"),
			names: set.NewStringSet("metric_name1"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule in ('ddl', 'slow_query') and metrics_name in ('metric_name1', 'metric_name2')",
			rules: set.NewStringSet("ddl", "slow_query"),
			names: set.NewStringSet("metric_name1", "metric_name2"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule='ddl' and metrics_name in ('metric_name1', 'metric_name2')",
			rules: set.NewStringSet("ddl"),
			names: set.NewStringSet("metric_name1", "metric_name2"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule='ddl' and metrics_name='metric_NAME3'",
			rules: set.NewStringSet("ddl"),
			names: set.NewStringSet("metric_name3"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule='ddl' and rule in ('slow_query', 'ddl')",
			rules: set.NewStringSet("ddl"),
		},
		{
			sql:   "select * from information_schema.inspection_summary where rule in ('ddl', 'config') and rule in ('slow_query', 'config')",
			rules: set.NewStringSet("config"),
		},
		{
			sql: `select * from information_schema.inspection_summary
				where metrics_name in ('metric_name1', 'metric_name4')
				  and metrics_name in ('metric_name5', 'metric_name4')
				  and rule in ('ddl', 'config')
				  and rule in ('slow_query', 'config')
				  and quantile in (0.80, 0.90)`,
			rules:     set.NewStringSet("config"),
			names:     set.NewStringSet("metric_name4"),
			quantiles: set.NewFloat64Set(0.80, 0.90),
		},
		{
			sql: `select * from information_schema.inspection_summary
				where metrics_name in ('metric_name1', 'metric_name4')
				  and metrics_name in ('metric_name5', 'metric_name4')
				  and metrics_name in ('metric_name5', 'metric_name1')
				  and metrics_name in ('metric_name1', 'metric_name3')`,
			skipInspection: true,
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor)

			clusterConfigExtractor := logicalMemTable.Extractor.(*plannercore.InspectionSummaryTableExtractor)
			if len(ca.rules) > 0 {
				require.EqualValues(t, ca.rules, clusterConfigExtractor.Rules, "SQL: %v", ca.sql)
			}
			if len(ca.names) > 0 {
				require.EqualValues(t, ca.names, clusterConfigExtractor.MetricNames, "SQL: %v", ca.sql)
			}
			require.Equal(t, ca.skipInspection, clusterConfigExtractor.SkipInspection, "SQL: %v", ca.sql)
		} else {
			require.True(t, ca.skipInspection, "SQL: %v", ca.sql)
		}
	}
}

func TestInspectionRuleTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql  string
		tps  set.StringSet
		skip bool
	}{
		{
			sql: "select * from information_schema.inspection_rules",
		},
		{
			sql: "select * from information_schema.inspection_rules where type='inspection'",
			tps: set.NewStringSet("inspection"),
		},
		{
			sql: "select * from information_schema.inspection_rules where type='inspection' or type='summary'",
			tps: set.NewStringSet("inspection", "summary"),
		},
		{
			sql:  "select * from information_schema.inspection_rules where type='inspection' and type='summary'",
			skip: true,
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor, ca.sql)
			clusterConfigExtractor := logicalMemTable.Extractor.(*plannercore.InspectionRuleTableExtractor)
			if len(ca.tps) > 0 {
				require.EqualValues(t, ca.tps, clusterConfigExtractor.Types, "SQL: %v", ca.sql)
			}
			require.Equal(t, ca.skip, clusterConfigExtractor.SkipRequest, "SQL: %v", ca.sql)
		} else {
			require.True(t, ca.skip, ca.sql)
		}
	}
}

func TestTiDBHotRegionsHistoryTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	se.GetSessionVars().TimeZone = time.Local
	se.GetSessionVars().StmtCtx.SetTimeZone(time.Local)

	var cases = []struct {
		sql                          string
		skipRequest                  bool
		startTime, endTime           int64
		regionIDs, storeIDs, peerIDs []uint64
		isLearners, isLeaders        []bool
		hotRegionTypes               set.StringSet
	}{
		// Test full data, it will not call Extract() and executor(retriver) will panic and remind user to add conditions to save network IO.
		{
			sql: "select * from information_schema.tidb_hot_regions_history",
		},
		// Test startTime and endTime.
		{
			// Test for invalid update_time.
			sql: "select * from information_schema.tidb_hot_regions_history where update_time='2019-10-10 10::10'",
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time='2019-10-10 10:10:10'",
			startTime:      timestamp(t, "2019-10-10 10:10:10"),
			endTime:        timestamp(t, "2019-10-10 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and update_time<='2019-10-11 10:10:10'",
			startTime:      timestamp(t, "2019-10-10 10:10:10"),
			endTime:        timestamp(t, "2019-10-11 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>'2019-10-10 10:10:10' and update_time<'2019-10-11 10:10:10'",
			startTime:      timestamp(t, "2019-10-10 10:10:10") + 1,
			endTime:        timestamp(t, "2019-10-11 10:10:10") - 1,
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and update_time<'2019-10-11 10:10:10'",
			startTime:      timestamp(t, "2019-10-10 10:10:10"),
			endTime:        timestamp(t, "2019-10-11 10:10:10") - 1,
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where '2019-10-10 10:10:10' < update_time and '2019-10-11 10:10:10' > update_time",
			startTime:      timestamp(t, "2019-10-10 10:10:10") + 1,
			endTime:        timestamp(t, "2019-10-11 10:10:10") - 1,
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-12 10:10:10' and update_time<'2019-10-11 10:10:10'",
			startTime:      timestamp(t, "2019-10-12 10:10:10"),
			endTime:        timestamp(t, "2019-10-11 10:10:10") - 1,
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
			skipRequest:    true,
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10'",
			startTime:      timestamp(t, "2019-10-10 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and  update_time>='2019-10-11 10:10:10' and  update_time>='2019-10-12 10:10:10'",
			startTime:      timestamp(t, "2019-10-12 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time>='2019-10-10 10:10:10' and  update_time>='2019-10-11 10:10:10' and  update_time>='2019-10-12 10:10:10' and update_time='2019-10-13 10:10:10'",
			startTime:      timestamp(t, "2019-10-13 10:10:10"),
			endTime:        timestamp(t, "2019-10-13 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time<='2019-10-10 10:10:10' and update_time='2019-10-13 10:10:10'",
			startTime:      timestamp(t, "2019-10-13 10:10:10"),
			endTime:        timestamp(t, "2019-10-10 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
			skipRequest:    true,
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where update_time='2019-10-10 10:10:10' and update_time<='2019-10-13 10:10:10'",
			startTime:      timestamp(t, "2019-10-10 10:10:10"),
			endTime:        timestamp(t, "2019-10-10 10:10:10"),
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},

		// Test `region_id`, `store_id`, `peer_id` columns.
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id=100",
			regionIDs:      []uint64{100},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where 100=region_id",
			regionIDs:      []uint64{100},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where 100=region_id or region_id=101",
			regionIDs:      []uint64{100, 101},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where 100=region_id or region_id=101 or region_id=102 or 103 = region_id",
			regionIDs:      []uint64{100, 101, 102, 103},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where (region_id=100 or region_id=101) and (store_id=200 or store_id=201)",
			regionIDs:      []uint64{100, 101},
			storeIDs:       []uint64{200, 201},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id in (100, 101)",
			regionIDs:      []uint64{100, 101},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id in (100, 101) and store_id=200",
			regionIDs:      []uint64{100, 101},
			storeIDs:       []uint64{200},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id in (100, 101) and store_id in (200, 201)",
			regionIDs:      []uint64{100, 101},
			storeIDs:       []uint64{200, 201},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id=100 and store_id in (200, 201)",
			regionIDs:      []uint64{100},
			storeIDs:       []uint64{200, 201},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id=100 and store_id=200",
			regionIDs:      []uint64{100},
			storeIDs:       []uint64{200},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id=101",
			skipRequest: true,
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (100,101)",
			regionIDs:      []uint64{100},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (100,101) and store_id=200 and store_id in (200,201)",
			regionIDs:      []uint64{100},
			storeIDs:       []uint64{200},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (101,102)",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (101,102) and store_id=200 and store_id in (200,201)",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where region_id=100 and region_id in (100,101) and store_id=200 and store_id in (201,202)",
			skipRequest: true,
		},
		{
			sql: `select * from information_schema.tidb_hot_regions_history
								where region_id=100 and region_id in (100,101)
								and store_id=200 and store_id in (201,202)`,
			skipRequest: true,
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where region_id in (100,101) and region_id in (101,102)",
			regionIDs:      []uint64{101},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql: `select * from information_schema.tidb_hot_regions_history
							where region_id in (100,101)
							and region_id in (101,102)
							and store_id in (200,201)
							and store_id in (201,202)`,
			regionIDs:      []uint64{101},
			storeIDs:       []uint64{201},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql: `select * from information_schema.tidb_hot_regions_history
							where region_id in (100,101)
							and region_id in (101,102)
							and store_id in (200,201)
							and store_id in (201,202)
							and peer_id in (3000,3001)
							and peer_id in (3001,3002)`,
			regionIDs:      []uint64{101},
			storeIDs:       []uint64{201},
			peerIDs:        []uint64{3001},
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql: `select * from information_schema.tidb_hot_regions_history
							where region_id in (100,101)
							and region_id in (100,102)
							and region_id in (102,103)
							and region_id in (103,104)`,
			skipRequest: true,
		},
		// Test `type` column.
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where type='read'",
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where type in('read')",
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead),
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where type='read' and type='write'",
			skipRequest: true,
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where type in ('read', 'write')",
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where type='read' and type in ('read', 'write')",
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead),
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where type in ('read') and type in ('write')",
			skipRequest: true,
		},
		// Test `is_learner`, `is_leaeder` columns.
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where is_learner=1",
			isLearners:     []bool{true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where is_leader=0",
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where is_learner=true",
			isLearners:     []bool{true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:        "select * from information_schema.tidb_hot_regions_history where is_learner in(0,1)",
			isLearners: []bool{false, true},
			isLeaders:  []bool{false, true},
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where is_learner in(true,false)",
			isLearners:     []bool{false, true},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where is_learner in(3,4)",
			isLearners:     []bool{false},
			isLeaders:      []bool{false, true},
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
		},
		{
			sql:            "select * from information_schema.tidb_hot_regions_history where is_learner in(3,4) and is_leader in(0,1,true,false,3,4)",
			hotRegionTypes: set.NewStringSet(plannercore.HotRegionTypeRead, plannercore.HotRegionTypeWrite),
			isLearners:     []bool{false},
			isLeaders:      []bool{false, true},
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where is_learner=1 and is_learner=0",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where is_learner=3 and is_learner=false",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tidb_hot_regions_history where is_learner=3 and is_learner=4",
			skipRequest: true,
		},
	}

	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor, "SQL: %v", ca.sql)

			hotRegionsHistoryExtractor := logicalMemTable.Extractor.(*plannercore.HotRegionsHistoryTableExtractor)
			if ca.startTime > 0 {
				require.Equal(t, ca.startTime, hotRegionsHistoryExtractor.StartTime, "SQL: %v", ca.sql)
			}
			if ca.endTime > 0 {
				require.Equal(t, ca.endTime, hotRegionsHistoryExtractor.EndTime, "SQL: %v", ca.sql)
			}
			require.EqualValues(t, ca.skipRequest, hotRegionsHistoryExtractor.SkipRequest, "SQL: %v", ca.sql)
			if len(ca.isLearners) > 0 {
				require.EqualValues(t, ca.isLearners, hotRegionsHistoryExtractor.IsLearners, "SQL: %v", ca.sql)
			}
			if len(ca.isLeaders) > 0 {
				require.EqualValues(t, ca.isLeaders, hotRegionsHistoryExtractor.IsLeaders, "SQL: %v", ca.sql)
			}
			if ca.hotRegionTypes.Count() > 0 {
				require.EqualValues(t, ca.hotRegionTypes, hotRegionsHistoryExtractor.HotRegionTypes, "SQL: %v", ca.sql)
			}
			if len(ca.regionIDs) > 0 {
				require.EqualValues(t, ca.regionIDs, hotRegionsHistoryExtractor.RegionIDs, "SQL: %v", ca.sql)
			}
			if len(ca.storeIDs) > 0 {
				require.EqualValues(t, ca.storeIDs, hotRegionsHistoryExtractor.StoreIDs, "SQL: %v", ca.sql)
			}
			if len(ca.peerIDs) > 0 {
				require.EqualValues(t, ca.peerIDs, hotRegionsHistoryExtractor.PeerIDs, "SQL: %v", ca.sql)
			}
		} else {
			require.True(t, ca.skipRequest, ca.sql)
		}
	}
}

func TestTikvRegionPeersExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql                 string
		regionIDs, storeIDs []uint64
		skipRequest         bool
	}{
		// Test `region_id`, `store_id` columns.
		{sql: "select * from information_schema.tikv_region_peers where region_id=-1", skipRequest: true},
		{sql: "select * from information_schema.tikv_region_peers where store_id=-1", skipRequest: true},
		{sql: "select * from information_schema.tikv_region_peers where region_id=0", skipRequest: true},
		{sql: "select * from information_schema.tikv_region_peers where store_id=0", skipRequest: true},
		{sql: "select * from information_schema.tikv_region_peers where region_id in (-1, 0)", skipRequest: true},
		{sql: "select * from information_schema.tikv_region_peers where region_id in (-1, 0, 100)", regionIDs: []uint64{100}},
		{sql: "select * from information_schema.tikv_region_peers where store_id in (-1, 0, 200)", storeIDs: []uint64{200}},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id=100",
			regionIDs: []uint64{100},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where 100=region_id",
			regionIDs: []uint64{100},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where 100=region_id or region_id=101",
			regionIDs: []uint64{100, 101},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where 100=region_id or region_id=101 or region_id=102 or 103 = region_id",
			regionIDs: []uint64{100, 101, 102, 103},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where (region_id=100 or region_id=101) and (store_id=200 or store_id=201)",
			regionIDs: []uint64{100, 101},
			storeIDs:  []uint64{200, 201},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id in (100, 101)",
			regionIDs: []uint64{100, 101},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id in (100, 101) and store_id=200",
			regionIDs: []uint64{100, 101},
			storeIDs:  []uint64{200},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id in (100, 101) and store_id in (200, 201)",
			regionIDs: []uint64{100, 101},
			storeIDs:  []uint64{200, 201},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id=100 and store_id in (200, 201)",
			regionIDs: []uint64{100},
			storeIDs:  []uint64{200, 201},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id=100 and store_id=200",
			regionIDs: []uint64{100},
			storeIDs:  []uint64{200},
		},
		{
			sql:         "select * from information_schema.tikv_region_peers where region_id=100 and region_id=101",
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id=100 and region_id in (100,101)",
			regionIDs: []uint64{100},
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id=100 and region_id in (100,101) and store_id=200 and store_id in (200,201)",
			regionIDs: []uint64{100},
			storeIDs:  []uint64{200},
		},
		{
			sql:         "select * from information_schema.tikv_region_peers where region_id=100 and region_id in (101,102)",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tikv_region_peers where region_id=100 and region_id in (101,102) and store_id=200 and store_id in (200,201)",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tikv_region_peers where region_id=100 and region_id in (100,101) and store_id=200 and store_id in (201,202)",
			skipRequest: true,
		},
		{
			sql: `select * from information_schema.tikv_region_peers
								where region_id=100 and region_id in (100,101)
								and store_id=200 and store_id in (201,202)`,
			skipRequest: true,
		},
		{
			sql:       "select * from information_schema.tikv_region_peers where region_id in (100,101) and region_id in (101,102)",
			regionIDs: []uint64{101},
		},
		{
			sql: `select * from information_schema.tikv_region_peers
							where region_id in (100,101)
							and region_id in (101,102)
							and store_id in (200,201)
							and store_id in (201,202)`,
			regionIDs: []uint64{101},
			storeIDs:  []uint64{201},
		},
		{
			sql: `select * from information_schema.tikv_region_peers
							where region_id in (100,101)
							and region_id in (100,102)
							and region_id in (102,103)
							and region_id in (103,104)`,
			skipRequest: true,
		},
		// Test columns that is not extracted by TikvRegionPeersExtractor
		{
			sql: `select * from information_schema.tikv_region_peers
							where peer_id=100
							and is_learner=0
							and is_leader=1
							and status='NORMAL'
							and down_seconds=1000`,
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if ok {
			require.NotNil(t, logicalMemTable.Extractor)

			tikvRegionPeersExtractor := logicalMemTable.Extractor.(*plannercore.TikvRegionPeersExtractor)
			if len(ca.regionIDs) > 0 {
				require.EqualValues(t, ca.regionIDs, tikvRegionPeersExtractor.RegionIDs, "SQL: %v", ca.sql)
			}
			if len(ca.storeIDs) > 0 {
				require.EqualValues(t, ca.storeIDs, tikvRegionPeersExtractor.StoreIDs, "SQL: %v", ca.sql)
			}
		} else {
			require.True(t, ca.skipRequest)
		}
	}
}

func TestTiFlashSystemTableExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	cases := []struct {
		sql              string
		tableIDs         []int64
		indexIDs         []int64
		tiflashInstances set.StringSet
		tidbDatabases    string
		tidbTables       string
		skipRequest      bool
	}{
		// Equality on table_id / index_id for tiflash_indexes.
		{
			sql:      "select * from information_schema.tiflash_indexes where table_id = 12345",
			tableIDs: []int64{12345},
		},
		{
			sql:      "select * from information_schema.tiflash_indexes where index_id = 7",
			indexIDs: []int64{7},
		},
		{
			sql:      "select * from information_schema.tiflash_indexes where table_id = 1 and index_id = 2",
			tableIDs: []int64{1},
			indexIDs: []int64{2},
		},
		// IN predicates and disjunctions on table_id / index_id.
		{
			sql:      "select * from information_schema.tiflash_indexes where table_id in (1, 2, 3)",
			tableIDs: []int64{1, 2, 3},
		},
		{
			sql:      "select * from information_schema.tiflash_indexes where index_id in (10, 20)",
			indexIDs: []int64{10, 20},
		},
		{
			sql:      "select * from information_schema.tiflash_indexes where table_id = 1 or table_id = 2",
			tableIDs: []int64{1, 2},
		},
		// Mixed with the existing string predicates.
		{
			sql:           "select * from information_schema.tiflash_indexes where table_id = 1 and tidb_database = 'test'",
			tableIDs:      []int64{1},
			tidbDatabases: "\"test\"",
		},
		{
			sql:        "select * from information_schema.tiflash_indexes where table_id in (1, 2) and tidb_table = 't'",
			tableIDs:   []int64{1, 2},
			tidbTables: "\"t\"",
		},
		// table_id is also exposed by tiflash_tables / tiflash_segments;
		// extraction should work there too. index_id is unique to tiflash_indexes
		// and on the other tables it is silently ignored (no-op via extractCol's
		// missing-column fast path).
		{
			sql:      "select * from information_schema.tiflash_tables where table_id = 99",
			tableIDs: []int64{99},
		},
		{
			sql:      "select * from information_schema.tiflash_segments where table_id in (5, 6)",
			tableIDs: []int64{5, 6},
		},
		// Queries without table_id / index_id should not be affected.
		{
			sql:           "select * from information_schema.tiflash_indexes where tidb_database = 'test'",
			tidbDatabases: "\"test\"",
		},
		{
			sql: "select * from information_schema.tiflash_indexes",
		},
		// Contradictory predicates short-circuit via SkipRequest, mirroring the
		// behavior of the existing string-column extraction.
		{
			sql:         "select * from information_schema.tiflash_indexes where table_id = 1 and table_id = 2",
			skipRequest: true,
		},
		{
			sql:         "select * from information_schema.tiflash_indexes where index_id = 1 and index_id = 2",
			skipRequest: true,
		},
		{
			sql:      "select * from information_schema.tiflash_indexes where table_id in (1, 2) and table_id in (2, 3)",
			tableIDs: []int64{2},
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if !ok {
			// Contradictory predicates may be pruned away above the LogicalMemTable
			// (the planner produces a TableDual). That is a valid form of
			// `SkipRequest` for this extractor, mirroring TestTikvRegionPeersExtractor.
			require.True(t, ca.skipRequest, "SQL: %v", ca.sql)
			continue
		}
		require.NotNil(t, logicalMemTable.Extractor, "SQL: %v", ca.sql)

		extractor := logicalMemTable.Extractor.(*plannercore.TiFlashSystemTableExtractor)
		require.Equal(t, ca.skipRequest, extractor.SkipRequest, "SQL: %v", ca.sql)
		if ca.skipRequest {
			continue
		}
		require.EqualValues(t, ca.tableIDs, extractor.TableIDs, "SQL: %v", ca.sql)
		require.EqualValues(t, ca.indexIDs, extractor.IndexIDs, "SQL: %v", ca.sql)
		require.Equal(t, ca.tidbDatabases, extractor.TiDBDatabases, "SQL: %v", ca.sql)
		require.Equal(t, ca.tidbTables, extractor.TiDBTables, "SQL: %v", ca.sql)
	}
}

func TestColumns(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql                string
		columnName         set.StringSet
		tableSchema        set.StringSet
		tableName          set.StringSet
		columnNamePattern  []string
		tableSchemaPattern []string
		tableNamePattern   []string
		skipRequest        bool
		remained           string
	}{
		{
			sql:        `select * from INFORMATION_SCHEMA.COLUMNS where lower(column_name)=lower('T');`,
			columnName: set.NewStringSet("t"),
			remained:   "[eq(lower(Column#4), t)]",
		},
		{
			sql:        `select * from INFORMATION_SCHEMA.COLUMNS where column_name=lower('T');`,
			columnName: set.NewStringSet("t"),
			remained:   "[eq(Column#4, t)]",
		},
		{
			sql:        `select * from INFORMATION_SCHEMA.COLUMNS where column_name='T';`,
			columnName: set.NewStringSet("t"),
			remained:   "[eq(Column#4, T)]",
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.COLUMNS where table_schema='TEST';`,
			tableSchema: set.NewStringSet("test"),
			remained:    "[eq(Column#2, TEST)]",
		},
		{
			sql:       `select * from INFORMATION_SCHEMA.COLUMNS where table_name='TEST';`,
			tableName: set.NewStringSet("test"),
			remained:  "[eq(Column#3, TEST)]",
		},
		{
			sql:        "select * from information_schema.COLUMNS where table_name in ('TEST','t') and column_name in ('A','b')",
			columnName: set.NewStringSet("a", "b"),
			tableName:  set.NewStringSet("test", "t"),
			remained:   "[in(Column#3, TEST, t) in(Column#4, A, b)]",
		},
		{
			sql:       `select * from information_schema.COLUMNS where table_name='a' and table_name in ('a', 'B');`,
			tableName: set.NewStringSet("a"),
			remained:  "[eq(Column#3, a)]",
		},
		{
			sql:         `select * from information_schema.COLUMNS where table_name='a' and table_name='B';`,
			skipRequest: true,
		},
		{
			sql:              `select * from information_schema.COLUMNS where table_name like 'T%';`,
			tableNamePattern: []string{"t%"},
			remained:         "[like(Column#3, T%, 92)]",
		},
		{
			sql:               `select * from information_schema.COLUMNS where column_name like 'T%';`,
			columnNamePattern: []string{"t%"},
			remained:          "[like(Column#4, T%, 92)]",
		},
		{
			sql:               `select * from information_schema.COLUMNS where column_name like 'i%';`,
			columnNamePattern: []string{"i%"},
			remained:          "[like(Column#4, i%, 92)]",
		},
		{
			sql:               `select * from information_schema.COLUMNS where column_name like 'abc%' or column_name like "def%";`,
			columnNamePattern: []string{},
			remained:          "[or(like(Column#4, abc%, 92), like(Column#4, def%, 92))]",
		},
		{
			sql:               `select * from information_schema.COLUMNS where column_name like 'abc%' and column_name like "%def";`,
			columnNamePattern: []string{"abc%", "%def"},
			remained:          "[like(Column#4, abc%, 92) like(Column#4, %def, 92)]",
		},
		{
			sql:               `select * from information_schema.COLUMNS where column_name ilike 'T%';`,
			columnNamePattern: []string{"t%"},
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok, remained := getLogicalMemTableWithRemained(t, dom, se, parser, ca.sql)
		if ca.remained == "" {
			require.Empty(t, remained, ca.sql)
		} else {
			require.Equal(t, ca.remained, expression.StringifyExpressionsWithCtx(se.GetExprCtx().GetEvalCtx(), remained), ca.sql)
		}
		if ok {
			require.NotNil(t, logicalMemTable.Extractor)

			columnsTableExtractor := logicalMemTable.Extractor.(*plannercore.InfoSchemaColumnsExtractor)
			require.Equal(t, ca.skipRequest, columnsTableExtractor.SkipRequest, "SQL: %v", ca.sql)

			require.Equal(t, ca.columnName.Count(), columnsTableExtractor.ColPredicates["column_name"].Count())
			if ca.columnName.Count() > 0 && columnsTableExtractor.ColPredicates["column_name"].Count() > 0 {
				require.EqualValues(t, ca.columnName, columnsTableExtractor.ColPredicates["column_name"], "SQL: %v", ca.sql)
			}

			require.Equal(t, ca.tableSchema.Count(), columnsTableExtractor.ColPredicates["table_schema"].Count())
			if ca.tableSchema.Count() > 0 && columnsTableExtractor.ColPredicates["table_schema"].Count() > 0 {
				require.EqualValues(t, ca.tableSchema, columnsTableExtractor.ColPredicates["table_schema"], "SQL: %v", ca.sql)
			}
			require.Equal(t, ca.tableName.Count(), columnsTableExtractor.ColPredicates["table_name"].Count())
			if ca.tableName.Count() > 0 && columnsTableExtractor.ColPredicates["table_name"].Count() > 0 {
				require.EqualValues(t, ca.tableName, columnsTableExtractor.ColPredicates["table_name"], "SQL: %v", ca.sql)
			}
			require.Equal(t, len(ca.tableNamePattern), len(columnsTableExtractor.LikePatterns["table_name"]))
			if len(ca.tableNamePattern) > 0 && len(columnsTableExtractor.LikePatterns["table_name"]) > 0 {
				require.EqualValues(t, ca.tableNamePattern, columnsTableExtractor.LikePatterns["table_name"], "SQL: %v", ca.sql)
			}
			require.Equal(t, len(ca.columnNamePattern), len(columnsTableExtractor.LikePatterns["column_name"]))
			if len(ca.columnNamePattern) > 0 && len(columnsTableExtractor.LikePatterns["column_name"]) > 0 {
				require.EqualValues(t, ca.columnNamePattern, columnsTableExtractor.LikePatterns["column_name"], "SQL: %v", ca.sql)
			}
			require.Equal(t, len(ca.tableSchemaPattern), len(columnsTableExtractor.LikePatterns["table_schema"]))
			if len(ca.tableSchemaPattern) > 0 && len(columnsTableExtractor.LikePatterns["table_schema"]) > 0 {
				require.EqualValues(t, ca.tableSchemaPattern, columnsTableExtractor.LikePatterns["table_schema"], "SQL: %v", ca.sql)
			}
		} else {
			require.True(t, ca.skipRequest, "SQL: %v", ca.sql)
		}
	}
}

func TestTikvRegionStatusExtractor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`CREATE TABLE p (id int(11), unique index(id))
PARTITION BY RANGE COLUMNS ( id ) (
		PARTITION p0 VALUES LESS THAN (6),
		PARTITION p1 VALUES LESS THAN (11),
		PARTITION p3 VALUES LESS THAN (21)
)`)
	res := tk.MustQuery("select * from information_schema.tables where table_name = 'p'")
	idStr := res.Rows()[0][21]
	id, err := strconv.Atoi(idStr.(string))
	require.NoError(t, err)
	sSQL := fmt.Sprintf("select * from information_schema.TIKV_REGION_STATUS where table_id = %v", id)

	var cases = []struct {
		sql      string
		tableIDs []int64
	}{
		{
			sql:      "select * from information_schema.TIKV_REGION_STATUS where table_id = 1",
			tableIDs: []int64{1},
		},
		{
			sql:      "select * from information_schema.TIKV_REGION_STATUS where table_id = 1 or table_id = 2",
			tableIDs: []int64{1, 2},
		},
		{
			sql:      "select * from information_schema.TIKV_REGION_STATUS where table_id in (1,2,3)",
			tableIDs: []int64{1, 2, 3},
		},
		{
			sql:      sSQL,
			tableIDs: []int64{int64(id)},
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, _ := getLogicalMemTable(t, dom, se, parser, ca.sql)
		require.NotNil(t, logicalMemTable.Extractor)
		rse := logicalMemTable.Extractor.(*plannercore.TiKVRegionStatusExtractor)
		tableids := rse.GetTablesID()
		slices.Sort(tableids)
		require.Equal(t, ca.tableIDs, tableids)
	}
}

func TestExtractorInPreparedStmt(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)

	var cases = []struct {
		prepared string
		userVars []any
		params   []any
		filter   bool
		checker  func(extractor base.MemTablePredicateExtractor)
	}{
		{
			prepared: "select * from information_schema.TIKV_REGION_STATUS where table_id = ?",
			userVars: []any{1},
			params:   []any{1},
			checker: func(extractor base.MemTablePredicateExtractor) {
				rse := extractor.(*plannercore.TiKVRegionStatusExtractor)
				tableids := rse.GetTablesID()
				slices.Sort(tableids)
				require.Equal(t, []int64{1}, tableids)
			},
		},
		{
			prepared: "select * from information_schema.TIKV_REGION_STATUS where table_id = ? or table_id = ?",
			userVars: []any{1, 2},
			params:   []any{1, 2},
			checker: func(extractor base.MemTablePredicateExtractor) {
				rse := extractor.(*plannercore.TiKVRegionStatusExtractor)
				tableids := rse.GetTablesID()
				slices.Sort(tableids)
				require.Equal(t, []int64{1, 2}, tableids)
			},
		},
		{
			prepared: "select * from information_schema.TIKV_REGION_STATUS where table_id in (?,?)",
			userVars: []any{1, 2},
			params:   []any{1, 2},
			checker: func(extractor base.MemTablePredicateExtractor) {
				rse := extractor.(*plannercore.TiKVRegionStatusExtractor)
				tableids := rse.GetTablesID()
				slices.Sort(tableids)
				require.Equal(t, []int64{1, 2}, tableids)
			},
		},
		{
			prepared: "select * from information_schema.COLUMNS where table_name like ?",
			userVars: []any{`"a%"`},
			params:   []any{"a%"},
			filter:   true,
			checker: func(extractor base.MemTablePredicateExtractor) {
				rse := extractor.(*plannercore.InfoSchemaColumnsExtractor)
				require.EqualValues(t, []string{"a%"}, rse.LikePatterns["table_name"])
			},
		},
		{
			prepared: "select * from information_schema.tidb_hot_regions_history where update_time>=?",
			userVars: []any{"cast('2019-10-10 10:10:10' as datetime)"},
			params: []any{func() types.Time {
				tt, err := types.ParseTimestamp(tk.Session().GetSessionVars().StmtCtx.TypeCtx(), "2019-10-10 10:10:10")
				require.NoError(t, err)
				return tt
			}()},
			checker: func(extractor base.MemTablePredicateExtractor) {
				rse := extractor.(*plannercore.HotRegionsHistoryTableExtractor)
				require.Equal(t, timestamp(t, "2019-10-10 10:10:10"), rse.StartTime)
			},
		},
	}

	// text protocol
	parser := parser.New()
	for _, ca := range cases {
		tk.MustExec(fmt.Sprintf("prepare stmt from '%s'", ca.prepared))
		setStmt := "set "
		exec := "execute stmt using "
		for i, uv := range ca.userVars {
			name := fmt.Sprintf("@a%d", i)
			setStmt += fmt.Sprintf("%s=%v", name, uv)
			exec += name
			if i != len(ca.userVars)-1 {
				setStmt += ","
				exec += ","
			}
		}
		tk.MustExec(setStmt)
		stmt, err := parser.ParseOneStmt(exec, "", "")
		require.NoError(t, err)
		nodeW := resolve.NewNodeW(stmt)
		plan, _, err := planner.OptimizeExecStmt(context.Background(), tk.Session(), nodeW, dom.InfoSchema())
		require.NoError(t, err)
		inner := plan.(*plannercore.Execute).Plan
		if ca.filter {
			selection := inner.(*physicalop.PhysicalSelection)
			require.Len(t, selection.Conditions, 1)
			inner = selection.Children()[0]
		}
		extractor := inner.(*physicalop.PhysicalMemTable).Extractor
		ca.checker(extractor)
	}

	// binary protocol
	for _, ca := range cases {
		id, _, _, err := tk.Session().PrepareStmt(ca.prepared)
		require.NoError(t, err)
		prepStmt, err := tk.Session().GetSessionVars().GetPreparedStmtByID(id)
		require.NoError(t, err)
		params := expression.Args2Expressions4Test(ca.params...)
		execStmt := &ast.ExecuteStmt{
			BinaryArgs: params,
			PrepStmt:   prepStmt,
		}
		nodeW := resolve.NewNodeW(execStmt)
		plan, _, err := planner.OptimizeExecStmt(context.Background(), tk.Session(), nodeW, dom.InfoSchema())
		require.NoError(t, err)
		inner := plan.(*plannercore.Execute).Plan
		if ca.filter {
			selection := inner.(*physicalop.PhysicalSelection)
			require.Len(t, selection.Conditions, 1)
			inner = selection.Children()[0]
		}
		extractor := inner.(*physicalop.PhysicalMemTable).Extractor
		ca.checker(extractor)
	}
}

func TestInfoSchemaTableExtract(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)
	var cases = []struct {
		sql           string
		skipRequest   bool
		colPredicates map[string]set.StringSet
		dual          bool
		likePatterns  []string
		remained      string
	}{
		{
			sql:           `select * from information_schema.tables where table_name like 'T%';`,
			colPredicates: map[string]set.StringSet{},
			likePatterns:  []string{"t%"},
			remained:      "[like(Column#3, T%, 92)]",
		},
		{
			sql:           `select * from information_schema.tables where table_name like 't%';`,
			colPredicates: map[string]set.StringSet{},
			likePatterns:  []string{"t%"},
			remained:      "[like(Column#3, t%, 92)]",
		},
		{
			sql:           `select * from information_schema.tables where table_name collate utf8mb4_bin like 'T%';`,
			colPredicates: map[string]set.StringSet{},
			remained:      "[like(cast(Column#3, varchar(64) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin), T%, 92)]",
		},
		{
			sql:           `select * from information_schema.tables where table_name ilike 'T%';`,
			colPredicates: map[string]set.StringSet{},
			likePatterns:  []string{"t%"},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where table_schema='test';`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema": set.NewStringSet("test"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where table_name='t';`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where tidb_table_id=111;`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"tidb_table_id": set.NewStringSet("111"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where lower(table_name)='T';`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where table_name=lower('T');`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where lower(table_name)=lower('T');`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where upper(table_name)=upper('T');`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t"),
			},
		},
		{
			sql:         `select * from INFORMATION_SCHEMA.TABLES where table_schema='TS';`,
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema": set.NewStringSet("ts"),
			},
		},
		{
			sql:         "select * from information_schema.TABLES where table_name in ('TEST','t') and table_schema in ('A','b')",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name":   set.NewStringSet("test", "t"),
				"table_schema": set.NewStringSet("a", "b"),
			},
		},
		{
			sql:         "select * from information_schema.TABLES where table_name ='t' or table_name ='A'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t", "a"),
			},
		},
		{
			sql:         "select * from information_schema.REFERENTIAL_CONSTRAINTS where table_name ='t' or table_name ='A'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t", "a"),
			},
		},
		{
			sql:         "select * from information_schema.REFERENTIAL_CONSTRAINTS where constraint_schema ='t'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"constraint_schema": set.NewStringSet("t"),
			},
		},
		{
			sql:         "select * from information_schema.REFERENTIAL_CONSTRAINTS where constraint_schema ='t' and constraint_name = 'cc'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"constraint_schema": set.NewStringSet("t"),
				"constraint_name":   set.NewStringSet("cc"),
			},
		},
		{
			sql:         "select * from information_schema.CHECK_CONSTRAINTS where constraint_schema ='t' and constraint_name = 'cc'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"constraint_schema": set.NewStringSet("t"),
				"constraint_name":   set.NewStringSet("cc"),
			},
		},
		{
			sql:         "select * from information_schema.TIDB_CHECK_CONSTRAINTS where constraint_schema ='t' and constraint_name = 'cc'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"constraint_schema": set.NewStringSet("t"),
				"constraint_name":   set.NewStringSet("cc"),
			},
		},
		{
			sql:         "select * from information_schema.TABLE_CONSTRAINTS where constraint_schema ='t' and table_name = 'cc'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"constraint_schema": set.NewStringSet("t"),
				"table_name":        set.NewStringSet("cc"),
			},
		},
		{
			sql:         "select * from information_schema.KEY_COLUMN_USAGE where table_name ='t' or table_name ='A'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t", "a"),
			},
		},
		{
			sql:         "select * from information_schema.STATISTICS where table_name ='t' or table_name ='A'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t", "a"),
			},
		},
		{
			sql:           "select * from information_schema.STATISTICS where table_name ='t' and table_name ='A'",
			skipRequest:   true,
			colPredicates: map[string]set.StringSet{},
			dual:          true,
		},
		{
			sql:           "select * from information_schema.STATISTICS where table_name ='t' and table_schema ='A' and table_schema = 'b'",
			skipRequest:   true,
			colPredicates: map[string]set.StringSet{},
			dual:          true,
		},
		{
			sql:           "select * from information_schema.STATISTICS where table_schema ='A' or lower(table_schema) = 'a'",
			skipRequest:   false,
			colPredicates: map[string]set.StringSet{},
		},
		{
			sql:         "select * from information_schema.STATISTICS where (table_schema ='A' or lower(table_schema) = 'a') and table_name='t'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_name": set.NewStringSet("t"),
			},
		},
		{
			sql:           "select * from information_schema.STATISTICS where table_schema ='A' or lower(table_schema) = 'b'",
			skipRequest:   false,
			colPredicates: map[string]set.StringSet{},
		},
		{
			sql:           "select * from information_schema.STATISTICS where table_schema ='A' or lower(table_schema) = 'b'",
			skipRequest:   false,
			colPredicates: map[string]set.StringSet{},
		},
		{
			sql:         "select * from information_schema.SEQUENCES where sequence_schema ='a' and sequence_name='b'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"sequence_schema": set.NewStringSet("a"),
				"sequence_name":   set.NewStringSet("b"),
			},
		},
		{
			sql:         "select * from information_schema.TIDB_INDEX_USAGE where table_schema ='a' and table_name='b' and index_name='c'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema": set.NewStringSet("a"),
				"table_name":   set.NewStringSet("b"),
				"index_name":   set.NewStringSet("c"),
			},
		},
		{
			sql:         "select * from information_schema.PARTITIONS where table_schema ='a' and table_name='b' and partition_name='c'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema":   set.NewStringSet("a"),
				"table_name":     set.NewStringSet("b"),
				"partition_name": set.NewStringSet("c"),
			},
		},
		{
			sql:         "select * from information_schema.TIDB_INDEXES where table_schema ='a' and table_name='b'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema": set.NewStringSet("a"),
				"table_name":   set.NewStringSet("b"),
			},
		},
		{
			sql:         "select * from information_schema.VIEWS where table_schema ='a' and table_name='b'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema": set.NewStringSet("a"),
				"table_name":   set.NewStringSet("b"),
			},
		},
		{
			sql:         "select * from information_schema.TABLE_CONSTRAINTS where table_schema ='a' and table_name='b'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"table_schema": set.NewStringSet("a"),
				"table_name":   set.NewStringSet("b"),
			},
		},
		{
			sql:         "select * from information_schema.SCHEMATA where schema_name ='a'",
			skipRequest: false,
			colPredicates: map[string]set.StringSet{
				"schema_name": set.NewStringSet("a"),
			},
		},
	}
	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok, remained := getLogicalMemTableWithRemained(t, dom, se, parser, ca.sql)
		if ca.remained != "" {
			require.Equal(t, ca.remained, expression.StringifyExpressionsWithCtx(se.GetExprCtx().GetEvalCtx(), remained), ca.sql)
		} else if ca.likePatterns != nil {
			require.Empty(t, remained, ca.sql)
		}
		if ca.dual {
			require.False(t, ok, ca.sql)
		} else {
			require.True(t, ok, ca.sql)
			require.NotNil(t, logicalMemTable.Extractor)
			ex, ok := logicalMemTable.Extractor.(interface {
				GetBase() *plannercore.InfoSchemaBaseExtractor
			})
			require.True(t, ok)
			require.Equal(t, ca.skipRequest, ex.GetBase().SkipRequest, "SQL: %v", ca.sql)
			require.Equal(t, ca.colPredicates, ex.GetBase().ColPredicates, "SQL: %v", ca.sql)
			require.Equal(t, ca.likePatterns, ex.GetBase().LikePatterns["table_name"], ca.sql)
		}
	}
}

func TestTiDBMViews(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql                string
		tableSchema        set.StringSet
		mviewName          set.StringSet
		mviewID            set.StringSet
		tableSchemaPattern []string
		mviewNamePattern   []string
		skipRequest        bool
	}{
		{
			sql:         `select * from information_schema.tidb_mviews where table_schema='TEST';`,
			tableSchema: set.NewStringSet("test"),
		},
		{
			sql:       `select * from information_schema.tidb_mviews where mview_name='MV_TEST';`,
			mviewName: set.NewStringSet("mv_test"),
		},
		{
			sql:     `select * from information_schema.tidb_mviews where mview_id in (1, 2, 3);`,
			mviewID: set.NewStringSet("1", "2", "3"),
		},
		{
			sql:              `select * from information_schema.tidb_mviews where mview_name like 'MV%';`,
			mviewNamePattern: []string{"mv%"},
		},
		{
			sql:                `select * from information_schema.tidb_mviews where table_schema like 'TE%';`,
			tableSchemaPattern: []string{"te%"},
		},
		{
			sql:         `select * from information_schema.tidb_mviews where mview_id=1 and mview_id=2;`,
			skipRequest: true,
		},
	}

	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if !ok {
			require.True(t, ca.skipRequest, "SQL: %s", ca.sql)
			continue
		}
		require.NotNil(t, logicalMemTable.Extractor)

		mviewExtractor := logicalMemTable.Extractor.(*plannercore.InfoSchemaTiDBMViewsExtractor)
		require.Equal(t, ca.skipRequest, mviewExtractor.SkipRequest, "SQL: %v", ca.sql)

		require.Equal(t, ca.tableSchema.Count(), mviewExtractor.ColPredicates["table_schema"].Count())
		if ca.tableSchema.Count() > 0 && mviewExtractor.ColPredicates["table_schema"].Count() > 0 {
			require.EqualValues(t, ca.tableSchema, mviewExtractor.ColPredicates["table_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mviewName.Count(), mviewExtractor.ColPredicates["mview_name"].Count())
		if ca.mviewName.Count() > 0 && mviewExtractor.ColPredicates["mview_name"].Count() > 0 {
			require.EqualValues(t, ca.mviewName, mviewExtractor.ColPredicates["mview_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mviewID.Count(), mviewExtractor.ColPredicates["mview_id"].Count())
		if ca.mviewID.Count() > 0 && mviewExtractor.ColPredicates["mview_id"].Count() > 0 {
			require.EqualValues(t, ca.mviewID, mviewExtractor.ColPredicates["mview_id"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.tableSchemaPattern), len(mviewExtractor.LikePatterns["table_schema"]))
		if len(ca.tableSchemaPattern) > 0 && len(mviewExtractor.LikePatterns["table_schema"]) > 0 {
			require.EqualValues(t, ca.tableSchemaPattern, mviewExtractor.LikePatterns["table_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.mviewNamePattern), len(mviewExtractor.LikePatterns["mview_name"]))
		if len(ca.mviewNamePattern) > 0 && len(mviewExtractor.LikePatterns["mview_name"]) > 0 {
			require.EqualValues(t, ca.mviewNamePattern, mviewExtractor.LikePatterns["mview_name"], "SQL: %v", ca.sql)
		}
	}
}

func TestTiDBMLogs(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql                  string
		tableSchema          set.StringSet
		mlogName             set.StringSet
		mlogID               set.StringSet
		baseTableSchema      set.StringSet
		baseTableName        set.StringSet
		baseTableID          set.StringSet
		tableSchemaPattern   []string
		mlogNamePattern      []string
		baseTableNamePattern []string
		skipRequest          bool
	}{
		{
			sql:         `select * from information_schema.tidb_mlogs where table_schema='TEST';`,
			tableSchema: set.NewStringSet("test"),
		},
		{
			sql:      `select * from information_schema.tidb_mlogs where mlog_name='$MLOG$T';`,
			mlogName: set.NewStringSet("$mlog$t"),
		},
		{
			sql:    `select * from information_schema.tidb_mlogs where mlog_id in (1, 2, 3);`,
			mlogID: set.NewStringSet("1", "2", "3"),
		},
		{
			sql:             `select * from information_schema.tidb_mlogs where base_table_schema='TEST';`,
			baseTableSchema: set.NewStringSet("test"),
		},
		{
			sql:           `select * from information_schema.tidb_mlogs where base_table_name='T';`,
			baseTableName: set.NewStringSet("t"),
		},
		{
			sql:         `select * from information_schema.tidb_mlogs where base_table_id in ('10', '11');`,
			baseTableID: set.NewStringSet("10", "11"),
		},
		{
			sql:             `select * from information_schema.tidb_mlogs where mlog_name like '$MLOG$%';`,
			mlogNamePattern: []string{"$mlog$%"},
		},
		{
			sql:                  `select * from information_schema.tidb_mlogs where base_table_name like 'T%';`,
			baseTableNamePattern: []string{"t%"},
		},
		{
			sql:         `select * from information_schema.tidb_mlogs where base_table_id='1' and base_table_id='2';`,
			skipRequest: true,
		},
	}

	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if !ok {
			require.True(t, ca.skipRequest, "SQL: %s", ca.sql)
			continue
		}
		require.NotNil(t, logicalMemTable.Extractor)

		mlogExtractor := logicalMemTable.Extractor.(*plannercore.InfoSchemaTiDBMLogsExtractor)
		require.Equal(t, ca.skipRequest, mlogExtractor.SkipRequest, "SQL: %v", ca.sql)

		require.Equal(t, ca.tableSchema.Count(), mlogExtractor.ColPredicates["table_schema"].Count())
		if ca.tableSchema.Count() > 0 && mlogExtractor.ColPredicates["table_schema"].Count() > 0 {
			require.EqualValues(t, ca.tableSchema, mlogExtractor.ColPredicates["table_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mlogName.Count(), mlogExtractor.ColPredicates["mlog_name"].Count())
		if ca.mlogName.Count() > 0 && mlogExtractor.ColPredicates["mlog_name"].Count() > 0 {
			require.EqualValues(t, ca.mlogName, mlogExtractor.ColPredicates["mlog_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mlogID.Count(), mlogExtractor.ColPredicates["mlog_id"].Count())
		if ca.mlogID.Count() > 0 && mlogExtractor.ColPredicates["mlog_id"].Count() > 0 {
			require.EqualValues(t, ca.mlogID, mlogExtractor.ColPredicates["mlog_id"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.baseTableSchema.Count(), mlogExtractor.ColPredicates["base_table_schema"].Count())
		if ca.baseTableSchema.Count() > 0 && mlogExtractor.ColPredicates["base_table_schema"].Count() > 0 {
			require.EqualValues(t, ca.baseTableSchema, mlogExtractor.ColPredicates["base_table_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.baseTableName.Count(), mlogExtractor.ColPredicates["base_table_name"].Count())
		if ca.baseTableName.Count() > 0 && mlogExtractor.ColPredicates["base_table_name"].Count() > 0 {
			require.EqualValues(t, ca.baseTableName, mlogExtractor.ColPredicates["base_table_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.baseTableID.Count(), mlogExtractor.ColPredicates["base_table_id"].Count())
		if ca.baseTableID.Count() > 0 && mlogExtractor.ColPredicates["base_table_id"].Count() > 0 {
			require.EqualValues(t, ca.baseTableID, mlogExtractor.ColPredicates["base_table_id"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.tableSchemaPattern), len(mlogExtractor.LikePatterns["table_schema"]))
		if len(ca.tableSchemaPattern) > 0 && len(mlogExtractor.LikePatterns["table_schema"]) > 0 {
			require.EqualValues(t, ca.tableSchemaPattern, mlogExtractor.LikePatterns["table_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.mlogNamePattern), len(mlogExtractor.LikePatterns["mlog_name"]))
		if len(ca.mlogNamePattern) > 0 && len(mlogExtractor.LikePatterns["mlog_name"]) > 0 {
			require.EqualValues(t, ca.mlogNamePattern, mlogExtractor.LikePatterns["mlog_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.baseTableNamePattern), len(mlogExtractor.LikePatterns["base_table_name"]))
		if len(ca.baseTableNamePattern) > 0 && len(mlogExtractor.LikePatterns["base_table_name"]) > 0 {
			require.EqualValues(t, ca.baseTableNamePattern, mlogExtractor.LikePatterns["base_table_name"], "SQL: %v", ca.sql)
		}
	}
}

func TestTiDBTableMViewDependencies(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)

	se, err := session.CreateSession4Test(store)
	require.NoError(t, err)

	var cases = []struct {
		sql              string
		tableSchema      set.StringSet
		tableName        set.StringSet
		tableID          set.StringSet
		mlogName         set.StringSet
		mlogID           set.StringSet
		mviewSchema      set.StringSet
		mviewName        set.StringSet
		mviewID          set.StringSet
		tableNamePattern []string
		mlogNamePattern  []string
		mviewNamePattern []string
		skipRequest      bool
	}{
		{
			sql:         `select * from information_schema.tidb_table_mview_dependencies where table_schema='TEST';`,
			tableSchema: set.NewStringSet("test"),
		},
		{
			sql:       `select * from information_schema.tidb_table_mview_dependencies where table_name='BASE_T';`,
			tableName: set.NewStringSet("base_t"),
		},
		{
			sql:     `select * from information_schema.tidb_table_mview_dependencies where table_id in (1, 2, 3);`,
			tableID: set.NewStringSet("1", "2", "3"),
		},
		{
			sql:      `select * from information_schema.tidb_table_mview_dependencies where mlog_name='$MLOG$T';`,
			mlogName: set.NewStringSet("$mlog$t"),
		},
		{
			sql:    `select * from information_schema.tidb_table_mview_dependencies where mlog_id in (10, 11);`,
			mlogID: set.NewStringSet("10", "11"),
		},
		{
			sql:         `select * from information_schema.tidb_table_mview_dependencies where mview_schema='TEST';`,
			mviewSchema: set.NewStringSet("test"),
		},
		{
			sql:       `select * from information_schema.tidb_table_mview_dependencies where mview_name='MV';`,
			mviewName: set.NewStringSet("mv"),
		},
		{
			sql:     `select * from information_schema.tidb_table_mview_dependencies where mview_id in ('10', '11');`,
			mviewID: set.NewStringSet("10", "11"),
		},
		{
			sql:              `select * from information_schema.tidb_table_mview_dependencies where table_name like 'BASE%';`,
			tableNamePattern: []string{"base%"},
		},
		{
			sql:             `select * from information_schema.tidb_table_mview_dependencies where mlog_name like '$MLOG$%';`,
			mlogNamePattern: []string{"$mlog$%"},
		},
		{
			sql:              `select * from information_schema.tidb_table_mview_dependencies where mview_name like 'MV%';`,
			mviewNamePattern: []string{"mv%"},
		},
		{
			sql:         `select * from information_schema.tidb_table_mview_dependencies where mview_id='1' and mview_id='2';`,
			skipRequest: true,
		},
	}

	parser := parser.New()
	for _, ca := range cases {
		logicalMemTable, ok := getLogicalMemTable(t, dom, se, parser, ca.sql)
		if !ok {
			require.True(t, ca.skipRequest, "SQL: %s", ca.sql)
			continue
		}
		require.NotNil(t, logicalMemTable.Extractor)

		depExtractor := logicalMemTable.Extractor.(*plannercore.InfoSchemaTiDBTableMViewDependenciesExtractor)
		require.Equal(t, ca.skipRequest, depExtractor.SkipRequest, "SQL: %v", ca.sql)

		require.Equal(t, ca.tableSchema.Count(), depExtractor.ColPredicates["table_schema"].Count())
		if ca.tableSchema.Count() > 0 && depExtractor.ColPredicates["table_schema"].Count() > 0 {
			require.EqualValues(t, ca.tableSchema, depExtractor.ColPredicates["table_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.tableName.Count(), depExtractor.ColPredicates["table_name"].Count())
		if ca.tableName.Count() > 0 && depExtractor.ColPredicates["table_name"].Count() > 0 {
			require.EqualValues(t, ca.tableName, depExtractor.ColPredicates["table_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.tableID.Count(), depExtractor.ColPredicates["table_id"].Count())
		if ca.tableID.Count() > 0 && depExtractor.ColPredicates["table_id"].Count() > 0 {
			require.EqualValues(t, ca.tableID, depExtractor.ColPredicates["table_id"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mlogName.Count(), depExtractor.ColPredicates["mlog_name"].Count())
		if ca.mlogName.Count() > 0 && depExtractor.ColPredicates["mlog_name"].Count() > 0 {
			require.EqualValues(t, ca.mlogName, depExtractor.ColPredicates["mlog_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mlogID.Count(), depExtractor.ColPredicates["mlog_id"].Count())
		if ca.mlogID.Count() > 0 && depExtractor.ColPredicates["mlog_id"].Count() > 0 {
			require.EqualValues(t, ca.mlogID, depExtractor.ColPredicates["mlog_id"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mviewSchema.Count(), depExtractor.ColPredicates["mview_schema"].Count())
		if ca.mviewSchema.Count() > 0 && depExtractor.ColPredicates["mview_schema"].Count() > 0 {
			require.EqualValues(t, ca.mviewSchema, depExtractor.ColPredicates["mview_schema"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mviewName.Count(), depExtractor.ColPredicates["mview_name"].Count())
		if ca.mviewName.Count() > 0 && depExtractor.ColPredicates["mview_name"].Count() > 0 {
			require.EqualValues(t, ca.mviewName, depExtractor.ColPredicates["mview_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, ca.mviewID.Count(), depExtractor.ColPredicates["mview_id"].Count())
		if ca.mviewID.Count() > 0 && depExtractor.ColPredicates["mview_id"].Count() > 0 {
			require.EqualValues(t, ca.mviewID, depExtractor.ColPredicates["mview_id"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.tableNamePattern), len(depExtractor.LikePatterns["table_name"]))
		if len(ca.tableNamePattern) > 0 && len(depExtractor.LikePatterns["table_name"]) > 0 {
			require.EqualValues(t, ca.tableNamePattern, depExtractor.LikePatterns["table_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.mlogNamePattern), len(depExtractor.LikePatterns["mlog_name"]))
		if len(ca.mlogNamePattern) > 0 && len(depExtractor.LikePatterns["mlog_name"]) > 0 {
			require.EqualValues(t, ca.mlogNamePattern, depExtractor.LikePatterns["mlog_name"], "SQL: %v", ca.sql)
		}

		require.Equal(t, len(ca.mviewNamePattern), len(depExtractor.LikePatterns["mview_name"]))
		if len(ca.mviewNamePattern) > 0 && len(depExtractor.LikePatterns["mview_name"]) > 0 {
			require.EqualValues(t, ca.mviewNamePattern, depExtractor.LikePatterns["mview_name"], "SQL: %v", ca.sql)
		}
	}
}
