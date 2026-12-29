// Copyright 2022 PingCAP, Inc.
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

package plancache

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/infoschema"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/planner"
	plannercore "github.com/pingcap/tidb/pkg/planner/core"
	"github.com/pingcap/tidb/pkg/planner/core/resolve"
	"github.com/pingcap/tidb/pkg/planner/util/coretestsdk"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/session/sessmgr"
	"github.com/pingcap/tidb/pkg/sessionctx"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/testkit/testdata"
	"github.com/pingcap/tidb/pkg/types"
	driver "github.com/pingcap/tidb/pkg/types/parser_driver"
	"github.com/stretchr/testify/require"
)

func TestInitLRUWithSystemVar(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("set @@session.tidb_prepared_plan_cache_size = 0") // MinValue: 1
	tk.MustQuery("select @@session.tidb_prepared_plan_cache_size").Check(testkit.Rows("1"))
	sessionVar := tk.Session().GetSessionVars()

	lru := plannercore.NewLRUPlanCache(uint(sessionVar.PreparedPlanCacheSize), 0, 0, tk.Session(), false)
	require.NotNil(t, lru)
}

func TestNonPreparedPlanCachePlanString(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t (a int, b int, key(a))`)
	tk.MustExec(`set @@tidb_enable_non_prepared_plan_cache=1`)

	ctx := tk.Session()
	planString := func(sql string) string {
		stmts, err := session.Parse(ctx, sql)
		require.NoError(t, err)
		stmt := stmts[0]
		ret := &plannercore.PreprocessorReturn{}
		nodeW := resolve.NewNodeW(stmt)
		err = plannercore.Preprocess(context.Background(), ctx, nodeW, plannercore.WithPreprocessorReturn(ret))
		require.NoError(t, err)
		p, _, err := planner.Optimize(context.TODO(), ctx, nodeW, ret.InfoSchema)
		require.NoError(t, err)
		return plannercore.ToString(p)
	}
	defer func() {
		tk.MustExec("set global tidb_redact_log=MARKER")
	}()
	require.Equal(t, planString("select a from t where a < 1"), "IndexReader(Index(t.a)[[-inf,1)])")
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	require.Equal(t, planString("select a from t where a < 10"), "IndexReader(Index(t.a)[[-inf,10)])") // range 1 -> 10
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	tk.MustExec("set global tidb_redact_log=MARKER")
	require.Equal(t, planString("select a from t where a < 10"), "IndexReader(Index(t.a)[[-inf,10)])") // range 1 -> 10
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	tk.MustExec("set global tidb_redact_log=ON")
	require.Equal(t, planString("select a from t where a < 10"), "IndexReader(Index(t.a)[[-inf,10)])") // range 1 -> 10
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))

	require.Equal(t, planString("select * from t where b < 1"), "TableReader(Table(t)->Sel([lt(test.t.b, 1)]))")
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	require.Equal(t, planString("select * from t where b < 10"), "TableReader(Table(t)->Sel([lt(test.t.b, 10)]))") // filter 1 -> 10
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	tk.MustExec("set global tidb_redact_log=MARKER")
	require.Equal(t, planString("select * from t where b < 10"), "TableReader(Table(t)->Sel([lt(test.t.b, 10)]))") // filter 1 -> 10
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	tk.MustExec("set global tidb_redact_log=ON")
	require.Equal(t, planString("select * from t where b < 10"), "TableReader(Table(t)->Sel([lt(test.t.b, 10)]))") // filter 1 -> 10
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
}

func TestJSONExtractPlanCache(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t_json_extract_plan_cache (id int primary key, doc varchar(255))")
	tk.MustExec(`insert into t_json_extract_plan_cache values (1, '{"a": 1, "b": 2}')`)

	tk.MustExec("set @@tidb_enable_prepared_plan_cache=1")
	tk.MustExec(`prepare stmt from 'select id from t_json_extract_plan_cache where json_unquote(json_extract(doc, ?)) = ?'`)
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustExec(`set @path = '$.a', @val = '1'`)
	tk.MustQuery("execute stmt using @path, @val").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`set @path = '$.b', @val = '2'`)
	tk.MustQuery("execute stmt using @path, @val").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec(`set @path = '$.missing', @val = '1'`)
	tk.MustQuery("execute stmt using @path, @val").Check(testkit.Rows())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	tk.MustExec("set @@tidb_enable_non_prepared_plan_cache=1")
	tk.MustQuery(`select id from t_json_extract_plan_cache where json_unquote(json_extract(doc, '$.a')) = '1'`).Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery(`select id from t_json_extract_plan_cache where json_unquote(json_extract(doc, '$.b')) = '2'`).Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustQuery(`select id from t_json_extract_plan_cache where json_unquote(json_extract(doc, '$.missing')) = '1'`).Check(testkit.Rows())
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	tk.MustExec("create table t_json_extract_plan_cache_json (id int primary key, doc json)")
	tk.MustExec(`insert into t_json_extract_plan_cache_json values (1, '{"a": 1}')`)
	tk.MustQuery(`select id from t_json_extract_plan_cache_json where json_extract(doc, '$.a') is not null`).Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery(`select id from t_json_extract_plan_cache_json where json_extract(doc, '$.a') is not null`).Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
}

func TestJSONExtractPlanCacheWithExpressionIndex(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`create table t_json_extract_expr_idx (
		id int primary key,
		doc varchar(255),
		key idx_a ((cast(json_unquote(json_extract(doc, '$.a')) as char(20))))
	)`)
	tk.MustExec(`insert into t_json_extract_expr_idx values
		(1, '{"a": "match", "b": "no"}'),
		(2, '{"a": "no", "b": "match"}')`)

	tk.MustExec("set @@tidb_enable_prepared_plan_cache=1")
	tk.MustExec(`prepare stmt from 'select id from t_json_extract_expr_idx where cast(json_unquote(json_extract(doc, ?)) as char(20)) = ?'`)
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustExec(`set @path = '$.a', @val = 'match'`)
	tk.MustQuery("execute stmt using @path, @val").Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`set @path = '$.b', @val = 'match'`)
	tk.MustQuery("execute stmt using @path, @val").Check(testkit.Rows("2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))

	tk.MustExec("set @@tidb_enable_non_prepared_plan_cache=1")
	tk.MustQuery(`select id from t_json_extract_expr_idx where cast(json_unquote(json_extract(doc, '$.a')) as char(20)) = 'match'`).Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery(`select id from t_json_extract_expr_idx where cast(json_unquote(json_extract(doc, '$.a')) as char(20)) = 'match'`).Check(testkit.Rows("1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustQuery(`select id from t_json_extract_expr_idx where cast(json_unquote(json_extract(doc, '$.b')) as char(20)) = 'match'`).Check(testkit.Rows("2"))

	tk.MustExec(`create table t_json_extract_expr_idx_group (
		id int primary key,
		doc varchar(255),
		key idx_a ((cast(json_unquote(json_extract(doc, '$.a')) as char(20))))
	)`)
	tk.MustExec(`insert into t_json_extract_expr_idx_group values
		(1, '{"a": "one", "b": "same"}'),
		(2, '{"a": "two", "b": "same"}')`)
	tk.MustExec(`prepare stmt_group from 'select count(*) from t_json_extract_expr_idx_group group by cast(json_unquote(json_extract(doc, ?)) as char(20)) order by 1'`)
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustExec(`set @path = '$.a'`)
	tk.MustQuery("execute stmt_group using @path").Check(testkit.Rows("1", "1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`set @path = '$.b'`)
	tk.MustQuery("execute stmt_group using @path").Check(testkit.Rows("2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))

	tk.MustExec(`prepare stmt_agg from 'select max(cast(json_unquote(json_extract(doc, ?)) as char(20))) from t_json_extract_expr_idx_group'`)
	tk.MustQuery("show warnings").Check(testkit.Rows())
	tk.MustExec(`set @path = '$.a'`)
	tk.MustQuery("execute stmt_agg using @path").Check(testkit.Rows("two"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`set @path = '$.b'`)
	tk.MustQuery("execute stmt_agg using @path").Check(testkit.Rows("same"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
}

func TestNonPreparedPlanCacheInformationSchema(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set @@tidb_enable_non_prepared_plan_cache=1")
	p := parser.New()
	is := infoschema.MockInfoSchema([]*model.TableInfo{coretestsdk.MockSignedTable(), coretestsdk.MockUnsignedTable()})

	stmt, err := p.ParseOneStmt("select avg(a),avg(b),avg(c) from t", "", "")
	require.NoError(t, err)
	nodeW := resolve.NewNodeW(stmt)
	err = plannercore.Preprocess(context.Background(), tk.Session(), nodeW, plannercore.WithPreprocessorReturn(&plannercore.PreprocessorReturn{InfoSchema: is}))
	require.NoError(t, err) // no error
	_, _, err = planner.Optimize(context.TODO(), tk.Session(), nodeW, is)
	require.NoError(t, err) // no error
	_, _, err = planner.Optimize(context.TODO(), tk.Session(), nodeW, is)
	require.NoError(t, err) // no error
	require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
}

func TestNonPreparedPlanTypeRandomly(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t1 (a int, b int, key(a))`)
	tk.MustExec(`create table t2 (a varchar(8), b varchar(8), key(a))`)
	tk.MustExec(`create table t3 (a double, b double, key(a))`)
	tk.MustExec(`create table t4 (a decimal(4, 2), b decimal(4, 2), key(a))`)
	tk.MustExec(`create table t5 (a year, b year, key(a))`)
	tk.MustExec(`create table t6 (a date, b date, key(a))`)
	tk.MustExec(`create table t7 (a datetime, b datetime, key(a))`)

	n := 30
	for range n {
		tk.MustExec(fmt.Sprintf(`insert into t1 values (%v, %v)`, randNonPrepTypeVal(t, n, "int"), randNonPrepTypeVal(t, n, "int")))
		tk.MustExec(fmt.Sprintf(`insert into t2 values (%v, %v)`, randNonPrepTypeVal(t, n, "varchar"), randNonPrepTypeVal(t, n, "varchar")))
		tk.MustExec(fmt.Sprintf(`insert into t3 values (%v, %v)`, randNonPrepTypeVal(t, n, "double"), randNonPrepTypeVal(t, n, "double")))
		tk.MustExec(fmt.Sprintf(`insert into t4 values (%v, %v)`, randNonPrepTypeVal(t, n, "decimal"), randNonPrepTypeVal(t, n, "decimal")))
		// TODO: fix it later
		//tk.MustExec(fmt.Sprintf(`insert into t5 values (%v, %v)`, randNonPrepTypeVal(t, n, "year"), randNonPrepTypeVal(t, n, "year")))
		tk.MustExec(fmt.Sprintf(`insert into t6 values (%v, %v)`, randNonPrepTypeVal(t, n, "date"), randNonPrepTypeVal(t, n, "date")))
		tk.MustExec(fmt.Sprintf(`insert into t7 values (%v, %v)`, randNonPrepTypeVal(t, n, "datetime"), randNonPrepTypeVal(t, n, "datetime")))
	}

	for range 200 {
		q := fmt.Sprintf(`select * from t%v where %v`, rand.Intn(7)+1, randNonPrepFilter(t, n))
		tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
		r0 := tk.MustQuery(q).Sort()            // the first execution
		tk.MustQuery(q).Sort().Check(r0.Rows()) // may hit the cache
		tk.MustExec(`set tidb_enable_non_prepared_plan_cache=0`)
		tk.MustQuery(q).Sort().Check(r0.Rows()) // disable the non-prep cache
	}
}

func randNonPrepFilter(t *testing.T, scale int) string {
	switch rand.Intn(4) {
	case 0: // >=
		return fmt.Sprintf(`a >= %v`, randNonPrepVal(t, scale))
	case 1: // <
		return fmt.Sprintf(`a < %v`, randNonPrepVal(t, scale))
	case 2: // =
		return fmt.Sprintf(`a = %v`, randNonPrepVal(t, scale))
	case 3: // in
		return fmt.Sprintf(`a in (%v, %v)`, randNonPrepVal(t, scale), randNonPrepVal(t, scale))
	}
	require.Error(t, errors.New(""))
	return ""
}

func randNonPrepVal(t *testing.T, scale int) string {
	return randNonPrepTypeVal(t, scale, [7]string{"int", "varchar", "double",
		"decimal", "year", "datetime", "date"}[rand.Intn(7)])
}

func randNonPrepTypeVal(t *testing.T, scale int, typ string) string {
	switch typ {
	case "int":
		return fmt.Sprintf("%v", rand.Intn(scale)-(scale/2))
	case "varchar":
		return fmt.Sprintf("'%v'", rand.Intn(scale)-(scale/2))
	case "double", "decimal":
		return fmt.Sprintf("%v", float64(rand.Intn(scale)-(scale/2))/float64(10))
	case "year":
		return fmt.Sprintf("%v", 2000+rand.Intn(scale))
	case "date":
		return fmt.Sprintf("'2023-01-%02d'", rand.Intn(scale)+1)
	case "timestamp", "datetime":
		return fmt.Sprintf("'2023-01-01 00:00:%02d'", rand.Intn(scale))
	default:
		require.Error(t, errors.New(typ))
		return ""
	}
}

func TestNonPreparedPlanCacheBasically(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t (a int, b int, c int, d int, key(b), key(c, d))`)
	for i := range 20 {
		tk.MustExec(fmt.Sprintf("insert into t values (%v, %v, %v, %v)", i, rand.Intn(20), rand.Intn(20), rand.Intn(20)))
	}

	queries := []string{
		"select * from t where a<10",
		"select * from t where a<13 and b<15",
		"select * from t where b=13",
		"select * from t where c<8",
		"select * from t where d>8",
		"select * from t where c=8 and d>10",
		"select * from t where a<12 and b<13 and c<12 and d>2",
		"select * from t where a in (1, 2, 3)",
		"select * from t where a<13 or b<15",
		"select * from t where a<13 or b<15 and c=13",
		"select * from t where a in (1, 2)",
		"select * from t where a in (1, 2) and b in (1, 2, 3)",
		"select * from t where a in (1, 2) and b < 15",
		"select * from t where a between 1 and 10",
		"select * from t where a between 1 and 10 and b < 15",
		"select * from t where a is null",
		"select * from t where a is not null",
	}

	for _, query := range queries {
		tk.MustExec(`set tidb_enable_non_prepared_plan_cache=0`)
		resultNormal := tk.MustQuery(query).Sort()
		tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))

		tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
		tk.MustQuery(query)                                                    // first process
		tk.MustQuery(query).Sort().Check(resultNormal.Rows())                  // equal to the result without plan-cache
		tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1")) // this plan is from plan-cache
	}
}

func TestNonPreparedPlanCacheInternalSQL(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec("create table t(a int, index(a))")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")

	tk.MustExec("select * from t where a=1")
	tk.MustExec("select * from t where a=1")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	ctx := kv.WithInternalSourceType(context.Background(), kv.InternalTxnOthers)
	tk.Session().GetSessionVars().InRestrictedSQL = true
	tk.MustExecWithContext(ctx, "select * from t where a=1")
	tk.MustQueryWithContext(ctx, "select @@last_plan_from_cache").Check(testkit.Rows("0"))

	tk.Session().GetSessionVars().InRestrictedSQL = false
	tk.MustExec("select * from t where a=1")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
}

func TestPreparedPlanCachePlanSelectionRegressions(t *testing.T) {
	t.Run("defer optimization until EXPLAIN parameters are bound", runParameterizedExplainOptimization)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	runPreparedPlanCacheGroupByParamProjection(t, tk)
	runPreparedPlanCacheRedactExplain(t, tk)
	runPreparedPlanCacheIndexHintRangeScan(t, tk)
	runPreparedPlanCacheInvalidRange(t, tk)
	runPreparedPlanCacheLeftJoinRangeScan(t, tk)
	runPreparedPlanCacheInlJoinRangeScan(t, tk)
	runPreparedPlanCachePointGetSafety(t, tk)
	runPreparedPlanCacheCNFSubsetRange(t, tk)

	t.Run("OnDuplicateUpdateExpressionReuseKey", testPlanCacheKeyIncludesOnDuplicateUpdateExpressionReuse)
}

func TestPreparedPlanCacheWarningRegressions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	runPreparedPlanCacheDisableEnable(t, tk)
	runPreparedPlanCacheLimitWarning(t, tk)
	runPreparedPlanCacheTypeConversionWarning(t, tk)
	runPreparedPlanCacheIndexRangeTypeWarning(t, tk)
	runPreparedPlanCacheConvFunction(t, tk)
	runPreparedPlanCacheForUpdateInTxn(t, tk)
}

func TestPreparedPlanCacheBatchPointGetEqAndInFixControl(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	fixControl := tk.MustQuery("select @@session.tidb_opt_fix_control").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.tidb_opt_fix_control='%v'", fixControl))
	}()

	tk.MustExec("set @@tidb_opt_fix_control = '44830:ON'")

	checkBatchPointGetExplain := func() {
		t.Helper()
		tkProcess := tk.Session().ShowProcess()
		ps := []*sessmgr.ProcessInfo{tkProcess}
		tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
		rows := tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
		require.NotEmpty(t, rows)
		require.Contains(t, fmt.Sprint(rows[0][0]), "Batch_Point_Get")
	}

	tk.MustExec("drop table if exists t_eq_in_batch_point_get")
	tk.MustExec("create table t_eq_in_batch_point_get (id int, coin varchar(32), primary key (id, coin))")
	tk.MustExec("insert into t_eq_in_batch_point_get values (1, '1'), (1, '2'), (2, '1'), (2, '2')")

	// issue:67852
	tk.MustExec("prepare st from 'select * from t_eq_in_batch_point_get where id=? and coin in (?, ?)'")
	tk.MustExec("set @a=1, @b='1', @c='2'")
	tk.MustQuery("execute st using @a, @b, @c").Sort().Check(testkit.Rows("1 1", "1 2"))
	checkBatchPointGetExplain()

	tk.MustQuery("execute st using @a, @b, @c").Sort().Check(testkit.Rows("1 1", "1 2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	// Verify cache hit with changed EQ param
	tk.MustExec("set @a=2, @b='1', @c='2'")
	tk.MustQuery("execute st using @a, @b, @c").Sort().Check(testkit.Rows("2 1", "2 2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	// Verify cache recovers after the duplicate-IN miss
	tk.MustExec("set @a=1, @b='1', @c='2'")
	tk.MustQuery("execute st using @a, @b, @c").Sort().Check(testkit.Rows("1 1", "1 2"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

	tk.MustExec("set @a=1, @b='1', @c='1'")
	tk.MustQuery("execute st using @a, @b, @c").Check(testkit.Rows("1 1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))

	tk.MustExec("deallocate prepare st")

	tk.MustExec("drop table if exists t_eq_in_batch_point_get_abc")
	tk.MustExec("create table t_eq_in_batch_point_get_abc (a int, b int, c int, primary key (a, b, c))")
	tk.MustExec("insert into t_eq_in_batch_point_get_abc values (1, 1, 1), (2, 1, 1), (1, 2, 1), (1, 3, 1)")

	// `IN` at the beginning of the key.
	tk.MustExec("prepare st_begin from 'select * from t_eq_in_batch_point_get_abc where a in (?, ?) and b=? and c=?'")
	tk.MustExec("set @a1=1, @a2=2, @b1=1, @c1=1")
	tk.MustQuery("execute st_begin using @a1, @a2, @b1, @c1").Sort().Check(testkit.Rows("1 1 1", "2 1 1"))
	checkBatchPointGetExplain()
	tk.MustQuery("execute st_begin using @a1, @a2, @b1, @c1").Sort().Check(testkit.Rows("1 1 1", "2 1 1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @a1=1, @a2=1, @b1=1, @c1=1")
	tk.MustQuery("execute st_begin using @a1, @a2, @b1, @c1").Check(testkit.Rows("1 1 1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare st_begin")

	// `IN` in the middle of the key.
	tk.MustExec("prepare st_middle from 'select * from t_eq_in_batch_point_get_abc where a=? and b in (?, ?) and c=?'")
	tk.MustExec("set @a3=1, @b2=2, @b3=3, @c2=1")
	tk.MustQuery("execute st_middle using @a3, @b2, @b3, @c2").Sort().Check(testkit.Rows("1 2 1", "1 3 1"))
	checkBatchPointGetExplain()
	tk.MustQuery("execute st_middle using @a3, @b2, @b3, @c2").Sort().Check(testkit.Rows("1 2 1", "1 3 1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("set @a3=1, @b2=2, @b3=2, @c2=1")
	tk.MustQuery("execute st_middle using @a3, @b2, @b3, @c2").Check(testkit.Rows("1 2 1"))
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare st_middle")
}

func runPreparedPlanCacheGroupByParamProjection(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_group_by_param"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s(id int, col int)", tableName))
	tk.MustExec(fmt.Sprintf(`prepare stmt from "select id, ? as col1 from %s where col=? group by id,col1"`, tableName))
	tk.MustExec(`set @a=100, @b=100`)
	tk.MustQuery(`execute stmt using @a,@b`).Check(testkit.Rows()) // no error
	tk.MustQuery(`execute stmt using @a,@b`).Check(testkit.Rows())
	tk.MustExec(`deallocate prepare stmt`)
}

func runPreparedPlanCacheRedactExplain(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	preparedCache := tk.MustQuery("select @@session.tidb_enable_prepared_plan_cache").Rows()[0][0]
	execInfo := tk.MustQuery("select @@global.tidb_enable_collect_execution_info").Rows()[0][0]
	advancedJoinHint := tk.MustQuery("select @@session.tidb_opt_advanced_join_hint").Rows()[0][0]
	redactLog := tk.MustQuery("select @@global.tidb_redact_log").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.tidb_enable_prepared_plan_cache=%v", preparedCache))
		tk.MustExec(fmt.Sprintf("set @@global.tidb_enable_collect_execution_info=%v", execInfo))
		tk.MustExec(fmt.Sprintf("set @@session.tidb_opt_advanced_join_hint=%v", advancedJoinHint))
		tk.MustExec(fmt.Sprintf("set global tidb_redact_log='%v'", redactLog))
	}()
	tk.MustExec(`set @@tidb_enable_prepared_plan_cache=1`)
	tk.MustExec("set @@global.tidb_enable_collect_execution_info=0")
	tk.MustExec(`set @@tidb_opt_advanced_join_hint=0`)
	tk.MustExec("drop table if exists t1")
	tk.MustExec("drop table if exists t2")
	tk.MustExec("create table t1(a int)")
	tk.MustExec("create table t2(a int, b int, c int, index idx(a, b))")
	tk.MustExec("prepare stmt1 from 'select /*+ inl_join(t2) */ * from t1 join t2 on t1.a = t2.a where t2.b in (?, ?, ?)'")
	tk.MustExec("set @a = 10, @b = 20, @c = 30, @d = 40, @e = 50, @f = 60")
	tk.MustExec("execute stmt1 using @a, @b, @c")
	tk.MustQuery("select @@last_plan_from_cache;").Check(testkit.Rows("0"))
	tk.MustExec("set global tidb_redact_log=MARKER")
	tk.MustExec("execute stmt1 using @d, @e, @f")
	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	tk.MustQuery("select @@last_plan_from_cache;").Check(testkit.Rows("1"))
	tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Check(testkit.Rows(
		"IndexJoin_11 37.46 root  inner join, inner:IndexLookUp_28, outer key:test.t1.a, inner key:test.t2.a, equal cond:eq(test.t1.a, test.t2.a)",
		"├─TableReader_24(Build) 9990.00 root  data:Selection_23",
		"│ └─Selection_23 9990.00 cop[tikv]  not(isnull(test.t1.a))",
		"│   └─TableFullScan_22 10000.00 cop[tikv] table:t1 keep order:false, stats:pseudo",
		"└─IndexLookUp_28(Probe) 37.46 root  ",
		"  ├─Selection_27(Build) 37.46 cop[tikv]  not(isnull(test.t2.a))",
		"  │ └─IndexRangeScan_25 37.50 cop[tikv] table:t2, index:idx(a, b) range: decided by [eq(test.t2.a, test.t1.a) in(test.t2.b, ‹40›, ‹50›, ‹60›)], keep order:false, stats:pseudo",
		"  └─TableRowIDScan_26(Probe) 37.46 cop[tikv] table:t2 keep order:false, stats:pseudo"))
	tk.MustExec(`deallocate prepare stmt1`)
}

func runPreparedPlanCacheIndexHintRangeScan(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_index_hint_range"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (a int, key (a))", tableName))
	tk.MustExec(fmt.Sprintf(`prepare st from "select /*+ use_index(%s, a) */ a from %s where a=? and a=?"`, tableName, tableName))
	tk.MustExec(`set @a=1`)
	tk.MustExec(`execute st using @a, @a`)
	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	plan := tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
	require.True(t, strings.Contains(plan[1][0].(string), "RangeScan")) // range-scan instead of full-scan

	tk.MustExec(`execute st using @a, @a`)
	tk.MustExec(`execute st using @a, @a`)
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec(`deallocate prepare st`)
}

func runPreparedPlanCacheInvalidRange(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_invalid_range"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (a int, key(a))", tableName))
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s where a>? and a<?'", tableName))
	tk.MustExec("set @l=100, @r=10")
	tk.MustExec("execute st using @l, @r")

	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})

	tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).CheckAt([]int{0},
		[][]any{{"TableDual_5"}}) // use TableDual directly instead of TableFullScan

	tk.MustExec("execute st using @l, @r")
	tk.MustExec("execute st using @l, @r")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	tk.MustExec("deallocate prepare st")
}

func runPreparedPlanCacheCNFSubsetRange(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	const two = "((a = ? and b > 3) or (a = ? and b > 5))"
	cases := []struct {
		where      string
		warm, next []int
		rows       []string
	}{
		{"a > ? and " + two, []int{1, 2, 4}, []int{3, 2, 4}, []string{"2"}},
		{"a >= ? and " + two, []int{1, 2, 4}, []int{3, 2, 4}, []string{"2"}},
		{"a between ? and ? and " + two, []int{1, 5, 2, 4}, []int{3, 5, 2, 4}, []string{"2"}},
		{"a >= 2 and " + two, []int{2, 4}, []int{1, 4}, []string{"2"}},
		{two + " and ((a = ? and b < 7) or (a = ? and b < 8))", []int{2, 4, 2, 4}, []int{1, 4, 1, 4}, []string{"2", "3"}},
	}
	for _, typ := range []string{"int", "varchar(10)"} {
		tk.MustExec("drop table if exists t_cnf_subset_range")
		tk.MustExec(fmt.Sprintf("create table t_cnf_subset_range (id int primary key, a %s, b int, key idx_ab(a, b))", typ))
		tk.MustExec("insert into t_cnf_subset_range values (1, '2', 4), (2, '4', 6), (3, '1', 4)")
		for _, c := range cases {
			tk.MustExec(fmt.Sprintf(`prepare st from "select id from t_cnf_subset_range use index(idx_ab) where %s order by id"`, c.where))
			execute := func(vals []int) *testkit.Result {
				params := make([]string, 0, len(vals))
				for i, v := range vals {
					value := fmt.Sprintf("'%d'", v)
					if typ == "int" {
						value = fmt.Sprint(v)
					}
					tk.MustExec(fmt.Sprintf("set @p%d = %s", i, value))
					params = append(params, fmt.Sprintf("@p%d", i))
				}
				return tk.MustQuery("execute st using " + strings.Join(params, ","))
			}
			execute(c.warm)
			execute(c.next).Check(testkit.Rows(c.rows...))
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
			tk.MustExec("deallocate prepare st")
		}
	}
}

func runPreparedPlanCacheDisableEnable(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	origVal := tk.MustQuery("select @@session.tidb_enable_prepared_plan_cache").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.tidb_enable_prepared_plan_cache=%v", origVal))
	}()
	tableName := "t_prepared_toggle"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf(`create table %s(a int)`, tableName))
	tk.MustExec(`set @@tidb_enable_prepared_plan_cache=1`)
	tk.MustExec(fmt.Sprintf(`prepare s from "select * from %s"`, tableName))
	tk.MustExec(`set @@tidb_enable_prepared_plan_cache=0`)
	tk.MustExec(`execute s`) // no error
	tk.MustExec(`deallocate prepare s`)
}

func runPreparedPlanCacheLeftJoinRangeScan(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	t1Name := "t_left_join_outer"
	t2Name := "t_left_join_inner"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", t1Name))
	tk.MustExec(fmt.Sprintf("drop table if exists %s", t2Name))
	tk.MustExec(fmt.Sprintf("create table %s (a int, b int)", t1Name))
	tk.MustExec(fmt.Sprintf("create table %s (a int, b int, key(b, a))", t2Name))
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s left join %s on %s.a=%s.a where %s.b in (?)'",
		t1Name, t2Name, t1Name, t2Name, t2Name))
	tk.MustExec("set @b=1")
	tk.MustExec("execute st using @b")

	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})

	tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).CheckAt([]int{0},
		[][]any{
			{"Projection_10"},
			{"└─HashJoin_12"},
			{"  ├─IndexReader_26(Build)"},
			{"  │ └─IndexRangeScan_25"}, // RangeScan instead of FullScan
			{"  └─TableReader_32(Probe)"},
			{"    └─Selection_31"},
			{"      └─TableFullScan_30"},
		})

	tk.MustExec("execute st using @b")
	tk.MustExec("execute st using @b")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("deallocate prepare st")
}

func runPreparedPlanCacheInlJoinRangeScan(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	advancedJoinHint := tk.MustQuery("select @@session.tidb_opt_advanced_join_hint").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.tidb_opt_advanced_join_hint=%v", advancedJoinHint))
	}()
	tk.MustExec(`set @@tidb_opt_advanced_join_hint=0`)
	itemName := "t_inlj_item"
	lvName := "t_inlj_lv"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", itemName))
	tk.MustExec(fmt.Sprintf("drop table if exists %s", lvName))
	tk.MustExec(fmt.Sprintf("CREATE TABLE %s (`id` int, `vid` varbinary(16), `sid` int)", itemName))
	tk.MustExec(fmt.Sprintf("CREATE TABLE %s (`item_id` int, `sid` int, KEY (`sid`,`item_id`))", lvName))

	tk.MustExec(fmt.Sprintf("prepare stmt from 'SELECT /*+ TIDB_INLJ(%s, %s) */ * FROM %s LEFT JOIN %s ON %s.sid = %s.sid AND %s.item_id = %s.id WHERE %s.sid = ? AND %s.vid IN (?, ?)'",
		lvName, itemName, lvName, itemName, lvName, itemName, lvName, itemName, itemName, itemName))
	tk.MustExec("set @a=1, @b='1', @c='3'")
	tk.MustExec("execute stmt using @a, @b, @c")

	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})

	tk.MustQuery(fmt.Sprintf("explain format='brief' for connection %d", tkProcess.ID)).CheckAt([]int{0},
		[][]any{
			{"IndexJoin"},
			{"├─TableReader(Build)"},
			{"│ └─Selection"},
			{"│   └─TableFullScan"}, // RangeScan instead of FullScan
			{"└─IndexReader(Probe)"},
			{"  └─Selection"},
			{"    └─IndexRangeScan"},
		})

	tk.MustExec("execute stmt using @a, @b, @c")
	tk.MustExec("execute stmt using @a, @b, @c")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
	tk.MustExec("deallocate prepare stmt")
}

func runPreparedPlanCacheLimitWarning(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	fixControl := tk.MustQuery("select @@session.tidb_opt_fix_control").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.tidb_opt_fix_control='%v'", fixControl))
	}()
	tableName := "t_limit_warning"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (a int, key(a))", tableName))
	tk.MustExec(fmt.Sprintf(`prepare st from 'select * from %s limit ?'`, tableName))
	tk.MustExec(`set @a=100000`)
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows(`Warning 1105 skip prepared plan-cache: limit count is too large`))
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))

	tk.MustExec(`set @@tidb_opt_fix_control = "49736:ON"`)
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`show warnings`).Check(testkit.Rows(`Warning 1105 force plan-cache: may use risky cached plan: limit count is too large`))
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	tk.MustExec(`deallocate prepare st`)
}

func runPreparedPlanCacheTypeConversionWarning(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_type_convert"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (a int, key(a))", tableName))
	tk.MustExec(fmt.Sprintf("prepare st from 'select a from %s where a in (?, ?)'", tableName))
	tk.MustExec("set @a=1.0, @b=2.0")
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: '1.0' may be converted to INT"))
	tk.MustExec("execute st using @a, @b")
	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	tk.MustQuery(fmt.Sprintf("explain format='brief' for connection %d", tkProcess.ID)).CheckAt([]int{0},
		[][]any{
			{"IndexReader"},
			{"└─IndexRangeScan"}, // range scan not full scan
		})

	tk.MustExec("set @a=1, @b=2")
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery("show warnings").Check(testkit.Rows()) // no warning for INT values
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1")) // cacheable for INT
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery(fmt.Sprintf("explain format='brief' for connection %d", tkProcess.ID)).CheckAt([]int{0},
		[][]any{
			{"IndexReader"},
			{"└─IndexRangeScan"}, // range scan not full scan
		})
	tk.MustExec("deallocate prepare st")
}

func runPreparedPlanCacheIndexRangeTypeWarning(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_range_type"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (a int, key(a))", tableName))
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s use index(a) where a < ?'", tableName))
	tk.MustExec("set @a1=1.1")
	tk.MustExec("execute st using @a1")

	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	rows := tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
	require.True(t, strings.Contains(rows[1][0].(string), "RangeScan")) // RangeScan not FullScan

	tk.MustExec("execute st using @a1")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: '1.1' may be converted to INT"))
	tk.MustExec("deallocate prepare st")
}

func TestPlanCacheWithLimit(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int primary key, b int)")

	testCases := []struct {
		sql    string
		params []int
	}{
		{"prepare stmt from 'select * from t limit ?'", []int{1}},
		{"prepare stmt from 'select * from t limit 1, ?'", []int{1}},
		{"prepare stmt from 'select * from t limit ?, 1'", []int{1}},
		{"prepare stmt from 'select * from t limit ?, ?'", []int{1, 2}},
		{"prepare stmt from 'delete from t order by a limit ?'", []int{1}},
		{"prepare stmt from 'insert into t select * from t order by a desc limit ?'", []int{1}},
		{"prepare stmt from 'insert into t select * from t order by a desc limit ?, ?'", []int{1, 2}},
		{"prepare stmt from 'update t set a = 1 limit ?'", []int{1}},
		{"prepare stmt from '(select * from t order by a limit ?) union (select * from t order by a desc limit ?)'", []int{1, 2}},
	}

	for idx, testCase := range testCases {
		tk.MustExec(testCase.sql)
		var using []string
		for i, p := range testCase.params {
			tk.MustExec(fmt.Sprintf("set @a%d = %d", i, p))
			using = append(using, fmt.Sprintf("@a%d", i))
		}

		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

		if idx < 9 {
			// none point get plan
			tk.MustExec("set @a0 = 6")
			tk.MustExec("execute stmt using " + strings.Join(using, ", "))
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
		}
	}

	tk.MustExec("prepare stmt from 'select * from t limit ?'")
	tk.MustExec("set @a = 10001")
	tk.MustExec("execute stmt using @a")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: limit count is too large"))
}

func TestPlanCacheWithSubquery(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int)")

	testCases := []struct {
		sql            string
		params         []int
		cacheAble      string
		isDecorrelated bool
	}{
		{"select * from t t1 where exists (select 1 from t t2 where t2.b < t1.b and t2.b < ?)", []int{1}, "1", false},      // exist
		{"select * from t t1 where t1.a in (select a from t t2 where t2.b < ?)", []int{1}, "1", false},                     // in
		{"select * from t t1 where t1.a > (select max(a) from t t2 where t2.b < t1.b and t2.b < ?)", []int{1}, "0", false}, // scala
		{"select * from t t1 where t1.a > (select 1 from t t2 where t2.b<?)", []int{1}, "0", true},                         // uncorrelated
		{"select * from t t1 where exists (select b from t t2 where t1.a = t2.a and t2.b<? limit 1)", []int{1}, "1", false},
		{"select * from t t1 where exists (select b from t t2 where t1.a = t2.a and t2.b<? limit ?)", []int{1, 1}, "1", false},
	}

	// switch on
	for _, testCase := range testCases {
		tk.MustExec(fmt.Sprintf("prepare stmt from '%s'", testCase.sql))
		var using []string
		for i, p := range testCase.params {
			tk.MustExec(fmt.Sprintf("set @a%d = %d", i, p))
			using = append(using, fmt.Sprintf("@a%d", i))
		}

		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows(testCase.cacheAble))
		if testCase.cacheAble == "0" {
			tk.MustExec("execute stmt using " + strings.Join(using, ", "))
			if testCase.isDecorrelated {
				tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: query has uncorrelated sub-queries is un-cacheable"))
			} else {
				tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: PhysicalApply plan is un-cacheable"))
			}
		}
	}
	// switch off
	tk.MustExec("set @@session.tidb_enable_plan_cache_for_subquery = 0")
	for _, testCase := range testCases {
		tk.MustExec(fmt.Sprintf("prepare stmt from '%s'", testCase.sql))
		tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: query has sub-queries is un-cacheable"))
		var using []string
		for i, p := range testCase.params {
			tk.MustExec(fmt.Sprintf("set @a%d = %d", i, p))
			using = append(using, fmt.Sprintf("@a%d", i))
		}

		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
		tk.MustQuery("show warnings").Check(testkit.Rows())
	}
}

func convertQueryToPrepExecStmt(q string) (normalQuery, prepStmt string, parameters []string) {
	// select ... from t where a = #?1# and b = #?2#
	normalQuery = strings.ReplaceAll(q, "#", "")
	normalQuery = strings.ReplaceAll(normalQuery, "?", "")
	vs := strings.Split(q, "#")
	for i := range vs {
		if len(vs[i]) == 0 {
			continue
		}
		if vs[i][0] == '?' {
			parameters = append(parameters, vs[i][1:])
			vs[i] = "?"
		}
	}
	return normalQuery, fmt.Sprintf(`prepare st from '%v'`, strings.Join(vs, "")), parameters
}

func planCachePointGetPrepareData(tk *testkit.TestKit) {
	tk.MustExec(`use test`)
	tk.MustExec(`drop table if exists t1`)
	tk.MustExec(`drop table if exists t2`)
	t := func() string {
		types := []string{"int", "varchar(10)", "decimal(10, 2)", "double"}
		return types[rand.Intn(len(types))]
	}
	tk.MustExec(fmt.Sprintf(`create table t1 (a %v, b %v, c %v, d %v, primary key(a), unique key(b), unique key(c), unique key(c))`, t(), t(), t(), t()))
	tk.MustExec(fmt.Sprintf(`create table t2 (a %v, b %v, c %v, d %v, primary key(a, b), unique key(c, d))`, t(), t(), t(), t()))

	vals := make([]string, 0, 50)
	for i := range 50 {
		vals = append(vals, fmt.Sprintf("('%v.%v', '%v.%v', '%v.%v', '%v.%v')",
			i-20, rand.Intn(5),
			i-20, rand.Intn(5),
			i-20, rand.Intn(5),
			i-20, rand.Intn(5)))
	}
	tk.MustExec(fmt.Sprintf(`insert into t1 values %v`, strings.Join(vals, ",")))
	tk.MustExec(`insert into t1 values ('31', '31', null, null), ('32', null, 32, null)`)
	tk.MustExec(fmt.Sprintf(`insert into t2 values %v`, strings.Join(vals, ",")))
}

func planCachePointGetQueries(isNonPrep bool, rounds int) []string {
	v := func() string {
		var vStr string
		switch rand.Intn(3) {
		case 0: // int
			vStr = fmt.Sprintf("%v", rand.Intn(50)-20)
		case 1: // double
			vStr = fmt.Sprintf("%v.%v", rand.Intn(50)-20, rand.Intn(100))
		default: // string
			vStr = fmt.Sprintf("'%v.%v'", rand.Intn(50)-20, rand.Intn(100))
		}
		if !isNonPrep {
			vStr = fmt.Sprintf("#?%v#", vStr)
		}
		return vStr
	}
	f := func() string {
		cols := []string{"a", "b", "c", "d"}
		col := cols[rand.Intn(len(cols))]
		ops := []string{"=", ">", "<", ">=", "<=", "in", "is null"}
		op := ops[rand.Intn(len(ops))]
		if op == "in" {
			return fmt.Sprintf("%v %v (%v, %v, %v)", col, op, v(), v(), v())
		} else if op == "is null" {
			return fmt.Sprintf("%v %v", col, op)
		}
		return fmt.Sprintf("%v %v %v", col, op, v())
	}
	queries := make([]string, 0, rounds*12)
	for range rounds {
		queries = append(queries, fmt.Sprintf("select * from t1 where %v", f()))
		queries = append(queries, fmt.Sprintf("select * from t1 where %v and %v", f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t1 where %v and %v and %v", f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t1 where %v and %v and %v and %v", f(), f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t1 where %v and %v or %v", f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t1 where %v and %v or %v and %v", f(), f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t2 where %v", f()))
		queries = append(queries, fmt.Sprintf("select * from t2 where %v and %v", f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t2 where %v and %v and %v", f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t2 where %v and %v and %v and %v", f(), f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t2 where %v and %v or %v", f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select * from t2 where %v and %v or %v and %v", f(), f(), f(), f()))
	}
	return queries
}

func planCacheIntConvertQueries(isNonPrep bool, rounds int) []string {
	cols := []string{"a", "b", "c", "d"}
	ops := []string{"=", ">", "<", ">=", "<=", "in", "is null"}
	v := func() string {
		var val string
		switch rand.Intn(3) {
		case 0:
			val = fmt.Sprintf("%v", 2000+rand.Intn(20)-10)
		case 1:
			val = fmt.Sprintf("%v.0", 2000+rand.Intn(20)-10)
		default:
			val = fmt.Sprintf("'%v'", 2000+rand.Intn(20)-10)
		}
		if !isNonPrep {
			val = fmt.Sprintf("#?%v#", val)
		}
		return val
	}
	f := func() string {
		col := cols[rand.Intn(len(cols))]
		op := ops[rand.Intn(len(ops))]
		if op == "is null" {
			return fmt.Sprintf("%v is null", col)
		} else if op == "in" {
			if rand.Intn(2) == 0 {
				return fmt.Sprintf("%v in (%v)", col, v())
			}
			return fmt.Sprintf("%v in (%v, %v, %v)", col, v(), v(), v())
		}
		return fmt.Sprintf("%v %v %v", col, op, v())
	}
	fields := func() string {
		var fs []string
		for _, f := range []string{"a", "b", "c", "d"} {
			if rand.Intn(4) == 0 {
				continue
			}
			fs = append(fs, f)
		}
		if len(fs) == 0 {
			return "*"
		}
		return strings.Join(fs, ", ")
	}
	queries := make([]string, 0, rounds*6)
	for range rounds {
		queries = append(queries, fmt.Sprintf("select %v from t where %v", fields(), f()))
		queries = append(queries, fmt.Sprintf("select %v from t where %v and %v", fields(), f(), f()))
		queries = append(queries, fmt.Sprintf("select %v from t where %v and %v and %v", fields(), f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select %v from t where %v or %v", fields(), f(), f()))
		queries = append(queries, fmt.Sprintf("select %v from t where %v or %v or %v", fields(), f(), f(), f()))
		queries = append(queries, fmt.Sprintf("select %v from t where %v and %v or %v", fields(), f(), f(), f()))
	}
	return queries
}

func planCacheIntConvertPrepareData(tk *testkit.TestKit) {
	tk.MustExec(`use test`)
	tk.MustExec(`drop table if exists t`)
	tk.MustExec(`create table t(a int, b year, c double, d varchar(16), key(a), key(b), key(c))`)
	vals := make([]string, 0, 50)
	for range 50 {
		a := fmt.Sprintf("%v", 2000+rand.Intn(20)-10)
		if rand.Intn(10) == 0 {
			a = "null"
		}
		b := fmt.Sprintf("%v", 2000+rand.Intn(20)-10)
		if rand.Intn(10) == 0 {
			b = "null"
		}
		c := fmt.Sprintf("%v.0", 2000+rand.Intn(20)-10)
		if rand.Intn(10) == 0 {
			c = "null"
		}
		d := fmt.Sprintf("'%v'", 2000+rand.Intn(20)-10)
		if rand.Intn(10) == 0 {
			d = "null"
		}
		vals = append(vals, fmt.Sprintf("(%s, %s, %s, %s)", a, b, c, d))
	}
	tk.MustExec("insert into t values " + strings.Join(vals, ","))
}

func planCacheIndexMergeQueries(isNonPrep bool, rounds int) []string {
	ops := []string{"=", ">", "<", ">=", "<=", "in", "mod", "is null"}
	f := func(col string) string {
		n := rand.Intn(20) - 10
		nStr := fmt.Sprintf("%v", n)
		if !isNonPrep {
			nStr = fmt.Sprintf("#?%v#", n)
		}

		op := ops[rand.Intn(len(ops))]
		if op == "in" {
			switch rand.Intn(3) {
			case 0: // 1 element
				return fmt.Sprintf("%s %s (%s)", col, op, nStr)
			case 1: // multiple same elements
				return fmt.Sprintf("%s %s (%s, %s, %s)", col, op, nStr, nStr, nStr)
			default: // multiple different elements
				if isNonPrep {
					return fmt.Sprintf("%s %s (%d, %d)", col, op, n, n+1)
				}
				return fmt.Sprintf("%s %s (#?%d#, #?%d#)", col, op, n, n+1)
			}
		} else if op == "mod" { // this filter cannot be used to build range
			return fmt.Sprintf("mod(%s, %s)=0", col, nStr)
		} else if op == "is null" {
			return fmt.Sprintf("%s %s", col, op)
		} else {
			return fmt.Sprintf("%s %s %s", col, op, nStr)
		}
	}
	fields := func() string {
		switch rand.Intn(5) {
		case 0:
			return "a"
		case 1:
			return "a, b"
		case 2:
			return "a, c"
		case 3:
			return "d"
		default:
			return "*"
		}
	}
	queries := make([]string, 0, rounds*12)
	for range rounds {
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b) */ %s from t where %s and %s", fields(), f("a"), f("b")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, c) */ %s from t where %s and %s", fields(), f("a"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b, c) */ %s from t where %s and %s and %s", fields(), f("a"), f("b"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b) */ %s from t where %s or %s", fields(), f("a"), f("b")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, c) */ %s from t where %s or %s", fields(), f("a"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b, c) */ %s from t where %s or %s or %s", fields(), f("a"), f("b"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b) */ %s from t where %s and %s and %s", fields(), f("a"), f("a"), f("b")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, c) */ %s from t where %s and %s and %s", fields(), f("a"), f("c"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b, c) */ %s from t where %s and %s and %s and %s", fields(), f("a"), f("b"), f("b"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b) */ %s from t where (%s and %s) or %s", fields(), f("a"), f("a"), f("b")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, c) */ %s from t where %s or (%s and %s)", fields(), f("a"), f("c"), f("c")))
		queries = append(queries, fmt.Sprintf("select /*+ use_index_merge(t, a, b, c) */ %s from t where %s or (%s and %s) or %s", fields(), f("a"), f("b"), f("b"), f("c")))
	}
	return queries
}

func planCacheIndexMergePrepareData(tk *testkit.TestKit) {
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int, c int, d int, key(a), key(b), key(c))")
	vals := make([]string, 0, 50)
	v := func() string {
		if rand.Intn(10) == 0 {
			return "null"
		}
		return fmt.Sprintf("%d", rand.Intn(20)-10)
	}
	for range 50 {
		vals = append(vals, fmt.Sprintf("(%s, %s, %s, %s)", v(), v(), v(), v()))
	}
	tk.MustExec("insert into t values " + strings.Join(vals, ","))
}

func TestPlanCacheRandomCases(t *testing.T) {
	rounds := 20
	if testing.Short() {
		rounds = 10
	}
	store := testkit.CreateMockStore(t)
	t.Run("1", func(t *testing.T) {
		testRandomPlanCacheCases(t, store, planCacheIndexMergePrepareData, planCacheIndexMergeQueries, rounds)
	})
	t.Run("2", func(t *testing.T) {
		testRandomPlanCacheCases(t, store, planCacheIntConvertPrepareData, planCacheIntConvertQueries, rounds)
	})
	t.Run("3", func(t *testing.T) {
		testRandomPlanCacheCases(t, store, planCachePointGetPrepareData, planCachePointGetQueries, rounds)
	})
}

func testRandomPlanCacheCases(t *testing.T,
	store kv.Storage,
	prepFunc func(tk *testkit.TestKit),
	queryFunc func(isNonPrep bool, rounds int) []string,
	rounds int) {
	tk := testkit.NewTestKit(t, store)
	prepFunc(tk)

	tkNonPrepCache := testkit.NewTestKit(t, store)
	tkNonPrepCache.MustExec("use test")

	tk.MustExec("set tidb_enable_non_prepared_plan_cache=0")
	tkNonPrepCache.MustExec("set tidb_enable_non_prepared_plan_cache=1")

	// nonprepared plan cache
	for _, q := range queryFunc(true, rounds) {
		result1 := tk.MustQuery(q).Sort()
		result2 := tkNonPrepCache.MustQuery(q).Sort()
		require.True(t, result1.Equal(result2.Rows()))

		result2 = tkNonPrepCache.MustQuery(q).Sort()
		require.True(t, result1.Equal(result2.Rows()))
	}

	// prepared plan cache
	for _, q := range queryFunc(false, rounds) {
		q, prepStmt, parameters := convertQueryToPrepExecStmt(q)
		result1 := tk.MustQuery(q).Sort()
		tk.MustExec(prepStmt)
		var xs []string
		for i, p := range parameters {
			tk.MustExec(fmt.Sprintf("set @x%d = %s", i, p))
			xs = append(xs, fmt.Sprintf("@x%d", i))
		}
		var execStmt string
		if len(xs) == 0 {
			execStmt = "execute st"
		} else {
			execStmt = fmt.Sprintf("execute st using %s", strings.Join(xs, ", "))
		}

		// first execution caches plan
		result2 := tk.MustQuery(execStmt).Sort()
		require.True(t, result1.Equal(result2.Rows()))

		// second execution uses cache
		result2 = tk.MustQuery(execStmt).Sort()
		require.True(t, result1.Equal(result2.Rows()))
	}
}

func TestPlanCacheSubquerySPMEffective(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("drop table if exists t")
	tk.MustExec("create table t(a int, b int)")

	testCases := []struct {
		sql    string
		params []int
	}{
		{"select * from t t1 where exists (select /*/ 1 from t t2 where t2.b < t1.b and t2.b < ?)", []int{1}}, // exist
		{"select * from t t1 where exists (select /*/ b from t t2 where t1.a = t2.a and t2.b < ? limit ?)", []int{1, 1}},
		{"select * from t t1 where t1.a in (select /*/ a from t t2 where t2.a > ? and t1.a = t2.a)", []int{1}},
		{"select * from t t1 where t1.a < (select /*/ sum(t2.a) from t t2 where t2.b = t1.b and t2.a > ?)", []int{1}},
	}

	// hint
	for _, testCase := range testCases {
		sql := strings.Replace(testCase.sql, "/*/", "/*+ NO_DECORRELATE() */", 1)
		tk.MustExec(fmt.Sprintf("prepare stmt from '%s'", sql))
		var using []string
		for i, p := range testCase.params {
			tk.MustExec(fmt.Sprintf("set @a%d = %d", i, p))
			using = append(using, fmt.Sprintf("@a%d", i))
		}
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}
	tk.MustExec("deallocate prepare stmt")

	// binding before prepare
	for _, testCase := range testCases {
		sql := strings.Replace(testCase.sql, "/*/", "", 1)
		bindSQL := strings.Replace(testCase.sql, "/*/", "/*+ NO_DECORRELATE() */", 1)
		tk.MustExec("create binding for " + sql + " using " + bindSQL)
		tk.MustExec(fmt.Sprintf("prepare stmt from '%s'", sql))
		var using []string
		for i, p := range testCase.params {
			tk.MustExec(fmt.Sprintf("set @a%d = %d", i, p))
			using = append(using, fmt.Sprintf("@a%d", i))
		}
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}

	// binding after prepare
	for _, testCase := range testCases {
		sql := strings.Replace(testCase.sql, "/*/", "", 1)
		bindSQL := strings.Replace(testCase.sql, "/*/", "/*+ NO_DECORRELATE() */", 1)
		tk.MustExec(fmt.Sprintf("prepare stmt from '%s'", sql))
		var using []string
		for i, p := range testCase.params {
			tk.MustExec(fmt.Sprintf("set @a%d = %d", i, p))
			using = append(using, fmt.Sprintf("@a%d", i))
		}
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustExec("create binding for " + sql + " using " + bindSQL)
		tk.MustExec("execute stmt using " + strings.Join(using, ", "))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}
}

func runPreparedPlanCachePointGetSafety(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_point_get_safety"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (a int, b int, c int, unique key(a, b))", tableName))

	// should use BatchPointGet
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s where a=1 and b in (?, ?)'", tableName))
	tk.MustExec("set @a=1, @b=2")
	tk.MustExec("execute st using @a, @b")
	tkProcess := tk.Session().ShowProcess()
	ps := []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	rows := tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
	require.Equal(t, rows[0][0], "Batch_Point_Get_5") // use BatchPointGet
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery("show warnings").Check(testkit.Rows("Warning 1105 skip prepared plan-cache: Batch/PointGet plans may be over-optimized"))

	// should use PointGet: unsafe PointGet
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s where a=1 and b>=? and b<=?'", tableName))
	tk.MustExec("set @a=1, @b=1")
	tk.MustExec("execute st using @a, @b")
	tkProcess = tk.Session().ShowProcess()
	ps = []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	rows = tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
	require.Equal(t, rows[0][0], "Point_Get_5") // use Point_Get_5
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0")) // cannot hit

	// safe PointGet
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s where a=1 and b=? and c<?'", tableName))
	tk.MustExec("set @a=1, @b=1")
	tk.MustExec("execute st using @a, @b")
	tkProcess = tk.Session().ShowProcess()
	ps = []*sessmgr.ProcessInfo{tkProcess}
	tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
	rows = tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
	require.Contains(t, rows[0][0], "Selection") // PointGet -> Selection
	require.Contains(t, rows[1][0], "Point_Get")
	tk.MustExec("execute st using @a, @b")
	tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1")) // can hit
	tk.MustExec("deallocate prepare st")
}

func TestNonPreparedPlanExplainWarning(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk := testkit.NewTestKit(t, store)

	tk.MustExec("use test")
	tk.MustExec(`create table t (a int, b int, c int, d int, e enum('1', '2', '3'), s set('1', '2', '3'), j json, bt bit(8), key(b), key(c, d))`)
	tk.MustExec("create table t1(a int, b int, index idx_b(b)) partition by range(a) ( partition p0 values less than (6), partition p1 values less than (11) )")
	tk.MustExec("create table t2(a int, b int) partition by hash(a) partitions 11")
	tk.MustExec("create table t3(a int, first_name varchar(50), last_name varchar(50), full_name varchar(101) generated always as (concat(first_name,' ',last_name)))")
	tk.MustExec("create or replace SQL SECURITY INVOKER view v as select a from t")
	tk.MustExec("analyze table t, t1, t2") // eliminate stats warnings
	tk.MustExec("set @@session.tidb_enable_non_prepared_plan_cache = 1")

	supported := []string{
		"select * from t where a<10",
		"select * from t where a<13 and b<15",
		"select * from t where b=13",
		"select * from t where c<8",
		"select * from t where d>8",
		"select * from t where c=8 and d>10",
		"select * from t where a<12 and b<13 and c<12 and d>2",
		"select * from t where a in (1, 2, 3)",
		"select * from t where a<13 or b<15",
		"select * from t where a<13 or b<15 and c=13",
		"select * from t where a in (1, 2)",
		"select * from t where a in (1, 2) and b in (1, 2, 3)",
		"select * from t where a in (1, 2) and b < 15",
		"select * from t where a between 1 and 10",
		"select * from t where a between 1 and 10 and b < 15",
		"select * from t where a+b=13",
		"select * from t where mod(a, 3)=1",
		"select * from t where d>now()",
		"select distinct a from t1 where a > 1 and b < 2",          // distinct
		"select count(*) from t1 where a > 1 and b < 2 group by a", // group by
		"select * from t1 order by a",                              // order by
		"select * from t3 where full_name = 'a b'",                 // generated column
		"select * from t3 where a > 1 and full_name = 'a b'",
		"select * from t1 where a in (1, 2)",                                 // Partitioned
		"select * from t2 where a in (1, 2) and b in (1, 2, 3)",              // Partitioned
		"select * from t1 where a in (1, 2) and b < 15",                      // Partitioned
		"select /*+ use_index(t1, idx_b) */ * from t1 where a > 1 and b < 2", // hint
	}

	unsupported := []string{
		"select a, sum(b) as c from t1 where a > 1 and b < 2 group by a having sum(b) > 1", // having
		"select * from (select * from t1) t",                                               // sub-query
		"select * from t1 where a in (select a from t)",                                    // uncorrelated sub-query
		"select * from t1 where a in (select a from t where a > t1.a)",                     // correlated sub-query
		"select * from t where j is null",                                                  // json
		"select * from t where j is not null",                                              // json
		"select * from t where j < 1",                                                      // json
		"select * from t where json_extract(j, '$.a') is not null",                         // json
		"select * from t where a > 1 and j < 1",
		"select * from t where e is null",     // enum
		"select * from t where e is not null", // enum
		"select * from t where e < '1'",       // enum
		"select * from t where a > 1 and e < '1'",
		"select * from t where s is null",     // set
		"select * from t where s is not null", // set
		"select * from t where s < '1'",       // set
		"select * from t where a > 1 and s < '1'",
		"select * from t where bt is null",     // bit
		"select * from t where bt is not null", // bit
		"select * from t where bt > 0",         // bit
		"select * from t where a > 1 and bt > 0",
		"select data_type from INFORMATION_SCHEMA.columns where table_name = 'v'", // memTable
		"select * from v",                                                         // view
		"select * from t where a = null",                                          // null
		"select * from t where false",                                             // table dual
	}

	reasons := []string{
		"skip non-prepared plan-cache: queries with HAVING clauses are not supported",
		"skip non-prepared plan-cache: queries that have sub-queries are not supported",
		"skip non-prepared plan-cache: query has some unsupported Node",
		"skip non-prepared plan-cache: query has some unsupported Node",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: query has some filters with JSON, Enum, Set or Bit columns",
		"skip non-prepared plan-cache: access tables in system schema",
		"skip non-prepared plan-cache: queries that access views are not supported",
		"skip non-prepared plan-cache: query has null constants",
		"skip non-prepared plan-cache: some parameters may be overwritten when constant propagation",
	}

	all := append(supported, unsupported...)

	explainFormats := []string{
		types.ExplainFormatBrief,
		types.ExplainFormatDOT,
		types.ExplainFormatHint,
		types.ExplainFormatROW,
		types.ExplainFormatVerbose,
		types.ExplainFormatTraditional,
		types.ExplainFormatBinary,
		types.ExplainFormatTiDBJSON,
		types.ExplainFormatCostTrace,
	}
	// all cases no warnings use other format
	for _, q := range all {
		tk.MustExec("explain " + q)
		// tk.MustQuery("show warnings").Check(testkit.Rows())
		tk.MustExec("explain " + q)
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
	}
	for _, format := range explainFormats {
		for _, q := range all {
			tk.MustExec(fmt.Sprintf("explain format = '%v' %v", format, q))
			//tk.MustQuery("show warnings").Check(testkit.Rows())
			tk.MustQuery("show warnings").CheckNotContain("plan cache")
			tk.MustExec(fmt.Sprintf("explain format = '%v' %v", format, q))
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
		}
	}

	// unsupported case with warning use 'plan_cache' format
	for idx, q := range unsupported {
		tk.MustExec("explain format = 'plan_cache'" + q)
		warn := tk.MustQuery("show warnings").Rows()[0]
		require.Equal(t, reasons[idx], warn[2], "idx: %d", idx)
	}
}

func TestNonPreparedPlanCachePanic(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)

	tk.MustExec("create table t (a varchar(255), b int, c char(10), primary key (c, a));")
	ctx := tk.Session().(sessionctx.Context)

	s := parser.New()
	for _, sql := range []string{
		"select 1 from t where a='x'",
		"select * from t where c='x'",
		"select * from t where a='x' and c='x'",
		"select * from t where a='x' and c='x' and b=1",
	} {
		stmtNode, err := s.ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		preprocessorReturn := &plannercore.PreprocessorReturn{}
		nodeW := resolve.NewNodeW(stmtNode)
		err = plannercore.Preprocess(context.Background(), ctx, nodeW, plannercore.WithPreprocessorReturn(preprocessorReturn))
		require.NoError(t, err)
		_, _, err = planner.Optimize(context.TODO(), ctx, nodeW, preprocessorReturn.InfoSchema)
		require.NoError(t, err) // not panic
	}
}

func TestNonPreparedPlanCacheAutoStmtRetry(t *testing.T) {
	store := testkit.CreateMockStore(t)

	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec("use test")
	tk1.MustExec("create table t(id int primary key, k int, UNIQUE KEY(k))")
	tk1.MustExec("insert into t values(1, 1)")

	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
	tk2.MustExec("use test")
	tk1.MustExec("begin")
	tk1.MustExec("update t set k=3 where id=1")

	var wg sync.WaitGroup
	var tk2Err error
	wg.Add(1)
	go func() {
		// trigger statement auto-retry on tk2
		_, tk2Err = tk2.Exec("insert into t values(3, 3)")
		wg.Done()
	}()
	time.Sleep(100 * time.Millisecond)
	_, err := tk1.Exec("commit")
	require.NoError(t, err)
	wg.Wait()
	require.ErrorContains(t, tk2Err, "Duplicate entry")
}

func TestNonPreparedPlanCacheRegressions(t *testing.T) {
	runNonPreparedPlanCacheConcurrency(t)
	runNonPreparedPlanCacheASTMutation(t)
	runNonPreparedPlanCacheFieldNameMapping(t)
}

func runNonPreparedPlanCacheConcurrency(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table cycle (pk int key, val int)")
	var wg sync.WaitGroup
	concurrency := 30
	for i := range concurrency {
		tk.MustExec(fmt.Sprintf("insert into cycle values (%v,%v)", i, i))
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec("set @@tidb_enable_non_prepared_plan_cache=1")
			query := fmt.Sprintf("select (val) from cycle where pk = %v", id)
			for range 5000 {
				tk.MustQuery(query).Check(testkit.Rows(fmt.Sprintf("%v", id)))
			}
		}(i)
	}
	wg.Wait()
}

func runNonPreparedPlanCacheASTMutation(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
	tk.MustExec(`create table cycle (pk int not null primary key, sk int not null, val int)`)
	tk.MustExec(`insert into cycle values (4, 4, 4)`)
	tk.MustExec(`insert into cycle values (7, 7, 7)`)

	tk.MustQuery(`select (val) from cycle where pk = 4`).Check(testkit.Rows("4"))
	tk.MustQuery(`select (val) from cycle where pk = 7`).Check(testkit.Rows("7"))
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))

	updateAST := func(stmt ast.StmtNode) {
		v := stmt.(*ast.SelectStmt).Where.(*ast.BinaryOperationExpr).R.(*driver.ValueExpr)
		v.Datum.SetInt64(7)
	}

	tctx := context.WithValue(context.Background(), plannercore.PlanCacheKeyTestIssue43667{}, updateAST)
	tk.MustQueryWithContext(tctx, `select (val) from cycle where pk = 4`).Check(testkit.Rows("4"))
}

func runNonPreparedPlanCacheFieldNameMapping(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
	tk.MustExec(`CREATE TABLE t (id int NOT NULL, personId int NOT NULL,
      name varchar(255) NOT NULL, PRIMARY KEY (id, personId))`)
	tk.MustExec(`insert into t values (1, 1, '')`)

	cnt := 0
	checkFieldNames := func(names []*types.FieldName) {
		require.Equal(t, len(names), 2)
		require.Equal(t, names[0].String(), "test.t.user_id")
		require.Equal(t, names[1].String(), "test.t.user_personid")
		cnt += 1
	}
	tctx := context.WithValue(context.Background(), plannercore.PlanCacheKeyTestIssue47133{}, checkFieldNames)
	tk.MustQueryWithContext(tctx, `SELECT id AS User_id, personId AS User_personId FROM t WHERE (id = 1 AND personId = 1)`).Check(
		testkit.Rows("1 1"))
	tk.MustQueryWithContext(tctx, `SELECT id AS User_id, personId AS User_personId FROM t WHERE (id = 1 AND personId = 1)`).Check(
		testkit.Rows("1 1"))
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	require.Equal(t, cnt, 2)
}

func TestPlanCacheBindingIgnore(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create database test1`)
	tk.MustExec(`use test1`)
	tk.MustExec(`create table t (a int)`)
	tk.MustExec(`create database test2`)
	tk.MustExec(`use test2`)
	tk.MustExec(`create table t (a int)`)

	tk.MustExec(`prepare st1 from 'select * from test1.t'`)
	tk.MustExec(`execute st1`)
	tk.MustExec(`execute st1`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	tk.MustExec(`prepare st2 from 'select * from test2.t'`)
	tk.MustExec(`execute st2`)
	tk.MustExec(`execute st2`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))

	tk.MustExec(`create global binding using select /*+ ignore_plan_cache() */ * from test1.t`)
	tk.MustExec(`execute st1`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	tk.MustExec(`execute st1`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	tk.MustExec(`create global binding using select /*+ ignore_plan_cache() */ * from test2.t`)
	tk.MustExec(`execute st2`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	tk.MustExec(`execute st2`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
}

func runPreparedPlanCacheConvFunction(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	tableName := "t_conv_fn"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf(`create table %s (v varchar(16))`, tableName))
	tk.MustExec(fmt.Sprintf(`insert into %s values ('156')`, tableName))
	tk.MustExec(fmt.Sprintf(`prepare stmt7 from 'select * from %s where v = conv(?, 16, 8)'`, tableName))
	tk.MustExec(`set @arg=0x6E`)
	tk.MustQuery(`execute stmt7 using @arg`).Check(testkit.Rows("156"))
	tk.MustQuery(`execute stmt7 using @arg`).Check(testkit.Rows("156"))
	tk.MustExec(`set @arg=0x70`)
	tk.MustQuery(`execute stmt7 using @arg`).Check(testkit.Rows()) // empty
	tk.MustExec(`deallocate prepare stmt7`)
}

func TestBuiltinFuncFlen(t *testing.T) {
	// same as TestIssue45378 and TestIssue45253
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`CREATE TABLE t1(c1 INT)`)
	tk.MustExec(`INSERT INTO t1 VALUES (1)`)

	funcs := []string{ast.Abs, ast.Acos, ast.Asin, ast.Atan, ast.Ceil, ast.Ceiling, ast.Cos,
		ast.CRC32, ast.Degrees, ast.Floor, ast.Ln, ast.Log, ast.Log2, ast.Log10, ast.Unhex,
		ast.Radians, ast.Rand, ast.Round, ast.Sign, ast.Sin, ast.Sqrt, ast.Tan, ast.SM3,
		ast.Quote, ast.RTrim, ast.ToBase64, ast.Trim, ast.Upper, ast.Ucase, ast.Hex,
		ast.BitLength, ast.CharLength, ast.Compress, ast.MD5, ast.SHA1, ast.SHA}
	args := []string{"2038330881", "'2038330881'", "'牵'", "-1", "''", "0"}

	for _, f := range funcs {
		for _, a := range args {
			q := fmt.Sprintf("SELECT c1 from t1 where %s(%s)", f, a)
			tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
			r1 := tk.MustQuery(q)
			tk.MustExec(`set tidb_enable_non_prepared_plan_cache=0`)
			r2 := tk.MustQuery(q)
			r1.Sort().Check(r2.Sort().Rows())
		}
	}
}

func TestWarningWithDisablePlanCacheStmt(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int) partition by hash(a) partitions 4;")
	tk.MustExec("analyze table t;")
	tk.MustExec("prepare st from 'select * from t';")
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
	tk.MustExec("execute st;")
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
	tk.MustExec("execute st;")
	require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
	tk.MustQuery(`show warnings`).Check(testkit.Rows())
}

func randValueForMVIndex(colType string) string {
	randSize := 50
	colType = strings.ToLower(colType)
	switch colType {
	case "int":
		return fmt.Sprintf("%v", randSize-rand.Intn(randSize))
	case "string":
		return fmt.Sprintf("\"%v\"", rand.Intn(randSize))
	case "json-string":
		var array []string
		arraySize := 1 + rand.Intn(5)
		for range arraySize {
			array = append(array, randValueForMVIndex("string"))
		}
		return "'[" + strings.Join(array, ", ") + "]'"
	case "json-signed":
		var array []string
		arraySize := 1 + rand.Intn(5)
		for range arraySize {
			array = append(array, randValueForMVIndex("int"))
		}
		return "'[" + strings.Join(array, ", ") + "]'"
	default:
		return "unknown type " + colType
	}
}

func insertValuesForMVIndex(nRows int, colTypes ...string) string {
	stmtVals := make([]string, 0, nRows)
	for range nRows {
		var vals []string
		for _, colType := range colTypes {
			vals = append(vals, randValueForMVIndex(colType))
		}
		stmtVals = append(stmtVals, "("+strings.Join(vals, ", ")+")")
	}
	return strings.Join(stmtVals, ", ")
}

func verifyPlanCacheForMVIndex(t *testing.T, tk *testkit.TestKit, isIndexMerge, hitCache bool, queryTemplate string, colTypes ...string) {
	for range 5 {
		var vals []string
		for _, colType := range colTypes {
			vals = append(vals, randValueForMVIndex(colType))
		}

		query := queryTemplate
		var setStmt, usingStmt string
		for i, p := range vals {
			query = strings.Replace(query, "?", p, 1)
			if i > 0 {
				setStmt += ", "
				usingStmt += ", "
			}
			setStmt += fmt.Sprintf("@a%v=%v", i, p)
			usingStmt += fmt.Sprintf("@a%v", i)
		}
		result := tk.MustQuery(query).Sort()
		if isIndexMerge {
			tk.MustQuery(`show warnings`).Check(testkit.Rows()) // no warning
		}
		tk.MustExec(fmt.Sprintf("set %v", setStmt))
		tk.MustExec(fmt.Sprintf("prepare stmt from '%v'", queryTemplate))
		if isIndexMerge {
			tk.MustQuery(`show warnings`).Check(testkit.Rows()) // no warning
		}
		result1 := tk.MustQuery(fmt.Sprintf("execute stmt using %v", usingStmt)).Sort()
		result.Check(result1.Rows())
		if isIndexMerge && hitCache {
			tk.MustQuery(`show warnings`).Check(testkit.Rows()) // no warning
		}
		result2 := tk.MustQuery(fmt.Sprintf("execute stmt using %v", usingStmt)).Sort()
		result.Check(result2.Rows())
		if isIndexMerge && hitCache {
			tk.MustQuery(`show warnings`).Check(testkit.Rows()) // no warning
		}
		result3 := tk.MustQuery(fmt.Sprintf("execute stmt using %v", usingStmt)).Sort()
		result.Check(result3.Rows())
		if isIndexMerge && hitCache {
			tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1")) // hit the cache
		}

		if isIndexMerge && hitCache { // check the plan
			result4 := tk.MustQuery(fmt.Sprintf("execute stmt using %v", usingStmt)).Sort()
			result.Check(result4.Rows())
			tkProcess := tk.Session().ShowProcess()
			ps := []*sessmgr.ProcessInfo{tkProcess}
			tk.Session().SetSessionManager(&testkit.MockSessionManager{PS: ps})
			rows := tk.MustQuery(fmt.Sprintf("explain for connection %d", tkProcess.ID)).Rows()
			haveIndexMerge := false
			for _, r := range rows {
				if strings.Contains(r[0].(string), "IndexMerge") {
					haveIndexMerge = true
				}
			}
			require.True(t, haveIndexMerge) // IndexMerge has to be used.
		}
	}
}

func TestPlanCacheMVIndexRandomly(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set @@tidb_opt_fix_control = "45798:on"`)

	// cases from TestIndexMergeFromComposedDNFCondition
	tk.MustExec(`drop table if exists t2`)
	tk.MustExec(`create table t2(a json, b json, c int, d int, e int, index idx(c, (cast(a as signed array))), index idx2((cast(b as signed array)), c), index idx3(c, d), index idx4(d))`)
	tk.MustExec(fmt.Sprintf("insert into t2 values %v", insertValuesForMVIndex(100, "json-signed", "json-signed", "int", "int", "int")))
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx2, idx) */ * from t2 where (? member of (a) and c=?) or (? member of (b) and c=?)`,
		`int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx2, idx) */ * from t2 where (? member of (a) and c=? and d=?) or (? member of (b) and c=? and d=?)`,
		`int`, `int`, `int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, false, false,
		`select /*+ use_index_merge(t2, idx2, idx) */ * from t2 where ( json_contains(a, ?) and c=? and d=?) or (? member of (b) and c=? and d=?)`,
		`json-signed`, `int`, `int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, false,
		`select /*+ use_index_merge(t2, idx2, idx) */ * from t2 where ( json_overlaps(a, ?) and c=? and d=?) or (? member of (b) and c=? and d=?)`,
		`json-signed`, `int`, `int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx2, idx, idx4) */ * from t2 where ( json_contains(a, ?) and d=?) or (? member of (b) and c=? and d=?)`,
		`json-signed`, `int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx2, idx) */ * from t2 where (? member of (a) and ? member of (b) and c=?) or (? member of (b) and c=?)`,
		`int`, `int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, false, true,
		`select * from t2 where (? member of (a) and ? member of (b) and c=?) or (? member of (b) and c=?) or e=?`,
		`int`, `int`, `int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx2, idx, idx4) */ * from t2 where (? member of (a) and ? member of (b) and c=?) or (? member of (b) and c=?) or d=?`,
		`int`, `int`, `int`, `int`, `int`, `int`)

	// cases from TestIndexMergeFromComposedCNFCondition
	tk.MustExec(`drop table if exists t1, t2`)
	tk.MustExec(`create table t1(a json, b json, c int, d int, index idx((cast(a as signed array))), index idx2((cast(b as signed array))))`)
	tk.MustExec(fmt.Sprintf("insert into t1 values %v", insertValuesForMVIndex(100, "json-signed", "json-signed", "int", "int")))
	tk.MustExec(`create table t2(a json, b json, c int, d int, index idx(c, (cast(a as signed array))), index idx2((cast(b as signed array)), c), index idx3(c, d), index idx4(d))`)
	tk.MustExec(fmt.Sprintf("insert into t2 values %v", insertValuesForMVIndex(100, "json-signed", "json-signed", "int", "int")))
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t1, idx, idx2) */ * from t1 where ? member of (a) and ? member of (b)`,
		`int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx, idx2) */ * from t2 where ? member of (a) and ? member of (b) and c=?`,
		`int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, true,
		`select /*+ use_index_merge(t2, idx, idx2, idx4) */ * from t2 where ? member of (a) and ? member of (b) and c=? and d=?`,
		`int`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, false,
		`select /*+ use_index_merge(t2, idx2, idx, idx3) */ * from t2 where json_contains(a, ?) and c=? and ? member of (b) and d=?`,
		`json-signed`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, true, false,
		`select /*+ use_index_merge(t2, idx2, idx, idx3) */ * from t2 where json_overlaps(a, ?) and c=? and ? member of (b) and d=?`,
		`json-signed`, `int`, `int`, `int`)
	verifyPlanCacheForMVIndex(t, tk, false, true,
		`select /*+ use_index_merge(t2, idx2, idx) */ * from t2 where ? member of (a) and c=? and c=?`,
		`int`, `int`, `int`)

	// case from TestIndexMergeIssue50265
	tk.MustExec(`drop table if exists t`)
	tk.MustExec("create table t(pk varbinary(255) NOT NULL, domains json null, image_signatures json null, canonical_links json null, fpi json null,  KEY `domains` ((cast(`domains` as char(253) array))), KEY `image_signatures` ((cast(`image_signatures` as char(32) array))),KEY `canonical_links` ((cast(`canonical_links` as char(1000) array))), KEY `fpi` ((cast(`fpi` as signed array))))")
	tk.MustExec(fmt.Sprintf("insert into t values %v", insertValuesForMVIndex(100, "string", "json-string", "json-string", "json-string", "json-signed")))
	verifyPlanCacheForMVIndex(t, tk, false, false,
		`SELECT /*+ use_index_merge(t, domains, image_signatures, canonical_links, fpi) */ pk FROM t WHERE ? member of (domains) OR ? member of (image_signatures) OR ? member of (canonical_links) OR json_contains(fpi, "[69236881]") LIMIT 100`,
		`string`, `string`, `string`)

	// case from TestIndexMergeEliminateRedundantAndPaths
	tk.MustExec(`DROP table if exists t`)
	tk.MustExec("CREATE TABLE `t` (`pk` varbinary(255) NOT NULL,`nslc` json DEFAULT NULL,`fpi` json DEFAULT NULL,`point_of_sale_country` varchar(2) DEFAULT NULL,KEY `fpi` ((cast(`fpi` as signed array))),KEY `nslc` ((cast(`nslc` as char(1000) array)),`point_of_sale_country`),KEY `nslc_old` ((cast(`nslc` as char(1000) array))))")
	tk.MustExec(fmt.Sprintf("insert into t values %v", insertValuesForMVIndex(100, "string", "json-string", "json-signed", "string")))
	verifyPlanCacheForMVIndex(t, tk, true, true,
		"SELECT /*+ use_index_merge(t, fpi, nslc_old, nslc) */ * FROM   t WHERE   ? member of (fpi)   AND ? member of (nslc) LIMIT   100",
		"int", "string")

	// case from TestIndexMergeSingleCaseCouldFeelIndexMergeHint
	tk.MustExec(`DROP table if exists t`)
	tk.MustExec("CREATE TABLE t (nslc json DEFAULT NULL,fpi json DEFAULT NULL,point_of_sale_country int,KEY nslc ((cast(nslc as char(1000) array)),point_of_sale_country),KEY fpi ((cast(fpi as signed array))))")
	tk.MustExec(fmt.Sprintf("insert into t values %v", insertValuesForMVIndex(100, "json-string", "json-signed", "int")))
	verifyPlanCacheForMVIndex(t, tk, true, true,
		"SELECT  /*+ use_index_merge(t, nslc) */ *  FROM t WHERE  ? member of (fpi)  AND ? member of (nslc)  LIMIT  1",
		"int", "string")
	verifyPlanCacheForMVIndex(t, tk, true, true,
		"SELECT  /*+ use_index_merge(t, fpi) */ *  FROM t WHERE  ? member of (fpi)  AND ? member of (nslc)  LIMIT  1",
		"int", "string")
}

func TestPlanCacheMVIndexManually(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec(`set @@tidb_opt_fix_control = "45798:on"`)

	var (
		input  []string
		output []struct {
			SQL    string
			Result []string
		}
	)
	planSuiteData := GetPlanCacheSuiteData()
	planSuiteData.LoadTestCases(t, &input, &output)

	for i := range input {
		testdata.OnRecord(func() {
			output[i].SQL = input[i]
		})
		if strings.HasPrefix(strings.ToLower(input[i]), "select") ||
			strings.HasPrefix(strings.ToLower(input[i]), "execute") ||
			strings.HasPrefix(strings.ToLower(input[i]), "show") {
			result := tk.MustQuery(input[i])
			testdata.OnRecord(func() {
				output[i].Result = testdata.ConvertRowsToStrings(result.Rows())
			})
			result.Check(testkit.Rows(output[i].Result...))
		} else {
			tk.MustExec(input[i])
		}
	}
}

func BenchmarkPlanCacheBindingMatch(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int, key(a))")
	tk.MustExec(`create global binding using select * from t where a=1`)

	tk.MustExec(`prepare st from 'select * from t where a=?'`)
	tk.MustExec(`set @a=1`)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tk.MustExec("execute st using @a")
	}
}

func BenchmarkPlanCacheInsert(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")

	tk.MustExec("prepare st from 'insert into t values (1)'")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tk.MustExec("execute st")
	}
}

func BenchmarkNonPreparedPlanCacheDML(b *testing.B) {
	store := testkit.CreateMockStore(b)
	tk := testkit.NewTestKit(b, store)
	tk.MustExec("use test")
	tk.MustExec("create table t (a int)")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tk.MustExec("insert into t values (1)")
		tk.MustExec("update t set a = 2 where a = 1")
		tk.MustExec("delete from t where a = 2")
	}
}

func TestIndexRange(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)

	tk.MustExec(`CREATE TABLE t0 (id bigint NOT NULL AUTO_INCREMENT PRIMARY KEY)`)
	tk.MustExec(`CREATE TABLE t1(c0 FLOAT ZEROFILL, PRIMARY KEY(c0));`)
	tk.MustExec(`INSERT INTO t0 (id) VALUES (1),(2),(3),(4),(5),(6),(7),(8),(9),(10),(11);`)
	tk.MustExec("INSERT INTO t1(c0) VALUES (1);")
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1;`)
	tk.MustQuery(`SELECT t0.* FROM t0 WHERE (id = 1 or id = 9223372036854775808);`).Check(testkit.Rows("1"))
	tk.MustQuery("SELECT t1.c0 FROM t1 WHERE t1.c0!=BIN(-1);").Check(testkit.Rows("1"))
}

func TestPlanCacheDirtyTables(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)

	for _, t1Dirty := range []bool{true, false} {
		for _, t2Dirty := range []bool{true, false} {
			tk.MustExec(`create table t1 (a int);`)
			tk.MustExec(`create table t2 (a int);`)
			tk.MustExec(`begin`)
			tk.MustExec(`prepare st from 'select 1 from t1, t2'`)
			if t1Dirty {
				tk.MustExec(`insert into t1 values (1)`)
			}
			if t2Dirty {
				tk.MustExec(`insert into t2 values (1)`)
			}
			tk.MustExec(`execute st`) // generate a cached plan with t1Dirty & t2Dirty
			tk.MustExec(`commit`)

			// test cases
			for _, testT1Dirty := range []bool{true, false} {
				for _, testT2Dirty := range []bool{true, false} {
					tk.MustExec(`begin`)
					if testT1Dirty {
						tk.MustExec(`insert into t1 values (1)`)
					}
					if testT2Dirty {
						tk.MustExec(`insert into t2 values (1)`)
					}
					tk.MustExec(`execute st`)

					if testT1Dirty == t1Dirty && testT2Dirty == t2Dirty {
						tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
					} else {
						tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
					}

					tk.MustExec(`commit`)
				}
			}
			tk.MustExec(`drop table t1, t2`)
		}
	}

	t.Run("rename_table", func(t *testing.T) {
		tk := testkit.NewTestKit(t, store)
		tk.MustExec("use test")
		tk.MustExec("set session transaction_isolation = 'REPEATABLE-READ'")
		tk.MustExec("set session tidb_enable_prepared_plan_cache = 1")
		tk.MustExec("create table t (a int)")
		tk.MustExec("create table t_new (a int)")
		tk.MustExec("insert into t values (1)")
		tk.MustExec("insert into t_new values (2)")
		tk.MustExec("prepare s from 'select a from t where a < ? order by a'")
		tk.MustExec("set @a = 10")
		tk.MustQuery("execute s using @a").Check(testkit.Rows("1"))
		tk.MustQuery("execute s using @a").Check(testkit.Rows("1"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))

		tkDDL := testkit.NewTestKit(t, store)
		tkDDL.MustExec("use test")
		tkDDL.MustExec("rename table t to t_old")
		tkDDL.MustExec("rename table t_new to t")

		tk.MustExec("begin")
		tk.MustQuery("execute s using @a").Check(testkit.Rows("2"))
		tk.MustQuery("execute s using @a").Check(testkit.Rows("2"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("insert into t values (3)")
		tk.MustQuery("execute s using @a").Check(testkit.Rows("2", "3"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("0"))
		tk.MustQuery("execute s using @a").Check(testkit.Rows("2", "3"))
		tk.MustQuery("select @@last_plan_from_cache").Check(testkit.Rows("1"))
		tk.MustExec("rollback")
	})
}

func TestInstancePlanCacheAcrossSession(t *testing.T) {
	ctx := context.WithValue(context.Background(), plannercore.PlanCacheKeyEnableInstancePlanCache{}, true)
	store := testkit.CreateMockStore(t)
	tk1 := testkit.NewTestKit(t, store)
	tk1.MustExec(`use test`)
	tk1.MustExec(`create table t (a int)`)
	tk1.MustExec(`insert into t values (1), (2), (3), (4), (5)`)
	tk1.MustExecWithContext(ctx, `prepare st from 'select a from t where a < ?'`)
	tk1.MustExecWithContext(ctx, `set @a=2`)
	tk1.MustQueryWithContext(ctx, `execute st using @a`).Sort().Check(testkit.Rows(`1`))
	tk1.MustExecWithContext(ctx, `set @a=3`)
	tk1.MustQueryWithContext(ctx, `execute st using @a`).Sort().Check(testkit.Rows(`1`, `2`))
	tk1.MustQueryWithContext(ctx, `select @@last_plan_from_cache`).Check(testkit.Rows("1"))

	// session2 can share session1's cached plan
	tk2 := testkit.NewTestKit(t, store)
	tk2.MustExecWithContext(ctx, `use test`)
	tk2.MustExecWithContext(ctx, `prepare st from 'select a from t where a < ?'`)
	tk2.MustExecWithContext(ctx, `set @a=4`)
	tk2.MustQueryWithContext(ctx, `execute st using @a`).Sort().Check(testkit.Rows(`1`, `2`, `3`))
	tk2.MustQueryWithContext(ctx, `select @@last_plan_from_cache`).Check(testkit.Rows("1"))
	t.Run("sql-calc-found-rows", testSQLCalcFoundRowsConcurrentInstanceCache)
}

func testSQLCalcFoundRowsConcurrentInstanceCache(t *testing.T) {
	ctx := context.WithValue(context.Background(), plannercore.PlanCacheKeyEnableInstancePlanCache{}, true)
	store := testkit.CreateMockStore(t)
	setup := testkit.NewTestKit(t, store)
	setup.MustExec("use test")
	setup.MustExec("create table cache_found_rows(id int primary key)")
	setup.MustExec("insert into cache_found_rows values(1),(2),(3),(4),(5)")
	for _, tc := range []struct{ name, sql string }{
		{"ordinary", "select SQL_CALC_FOUND_ROWS id from cache_found_rows where id>=? order by id limit 1"},
		{"inline-cte", "with c as (select id from cache_found_rows where id>=?) select SQL_CALC_FOUND_ROWS id from c order by id limit 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sessions := []*testkit.TestKit{testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)}
			for i, tk := range sessions {
				tk.MustExecWithContext(ctx, "use test")
				tk.MustExecWithContext(ctx, "set tidb_enable_prepared_plan_cache=ON")
				tk.MustExecWithContext(ctx, "set tidb_enable_plan_cache_for_subquery=ON")
				tk.MustExecWithContext(ctx, "prepare st from '"+tc.sql+"'")
				tk.MustExecWithContext(ctx, "set @cut=1")
				tk.MustQueryWithContext(ctx, "execute st using @cut").Check(testkit.Rows("1"))
				// The second session must reuse the first session's cached plan.
				tk.MustQueryWithContext(ctx, "select found_rows(),@@last_plan_from_cache").Check(testkit.Rows(fmt.Sprintf("5 %d", i)))
			}
			start := make(chan struct{})
			results := make(chan error, len(sessions))
			for i, tk := range sessions {
				go func() {
					<-start
					run := func(sql string) ([][]string, error) {
						rs, err := tk.ExecWithContext(ctx, sql)
						if err != nil || rs == nil {
							return nil, err
						}
						return session.ResultSetToStringSlice(ctx, tk.Session(), rs)
					}
					for step := range 30 {
						cut := 1 + i*2 + step%2
						if _, err := run(fmt.Sprintf("set @cut=%d", cut)); err != nil {
							results <- err
							return
						}
						rows, err := run("execute st using @cut")
						if err != nil || fmt.Sprint(rows) != fmt.Sprint(testkit.Rows(fmt.Sprint(cut))) {
							results <- fmt.Errorf("session %d cut=%d data=%v error=%v", i, cut, rows, err)
							return
						}
						actual, err := run("select found_rows(),@@last_plan_from_cache")
						want := testkit.Rows(fmt.Sprintf("%d 1", 6-cut))
						if err != nil || fmt.Sprint(actual) != fmt.Sprint(want) {
							results <- fmt.Errorf("session %d cut=%d total/cache=%v want=%v error=%v", i, cut, actual, want, err)
							return
						}
					}
					results <- nil
				}()
			}
			close(start)
			var runErr error
			for range sessions {
				runErr = errors.Join(runErr, <-results)
			}
			require.NoError(t, runErr)
		})
	}
}

func runPreparedPlanCacheForUpdateInTxn(t *testing.T, tk *testkit.TestKit) {
	tk.MustExec("use test")
	autocommit := tk.MustQuery("select @@session.autocommit").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.autocommit=%v", autocommit))
	}()
	tableName := "t_for_update"
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf(`create table %s (pk int, a int, primary key(pk))`, tableName))
	tk.MustExec(`set autocommit=on`)
	tk.MustQuery(`select @@autocommit`).Check(testkit.Rows("1"))
	tk.MustExec(`set @pk=1`)

	tk.MustExec(fmt.Sprintf(`prepare st from 'select * from %s where pk=? for update'`, tableName))
	tk.MustExec(`execute st using @pk`)
	tk.MustExec(`execute st using @pk`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))

	tk.MustExec(`begin`)
	tk.MustExec(`execute st using @pk`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0")) // can't reuse since it's in txn now.
	tk.MustExec(`commit`)
	tk.MustExec(`deallocate prepare st`)
}

func TestNonPreparedPlanCacheSupportsFeatures(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	nonPreparedCache := tk.MustQuery("select @@session.tidb_enable_non_prepared_plan_cache").Rows()[0][0]
	defer func() {
		tk.MustExec(fmt.Sprintf("set @@session.tidb_enable_non_prepared_plan_cache=%v", nonPreparedCache))
	}()
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)

	runNonPreparedPlanCacheHints(t, tk, "t_support_hints")
	runNonPreparedPlanCacheBindings(t, tk, "t_support_bindings")
	runNonPreparedPlanCacheSetVar(t, tk, "t_support_setvar")
	runNonPreparedPlanCacheIgnoreHint(t, tk, "t_support_ignore")
}

func runNonPreparedPlanCacheHints(t *testing.T, tk *testkit.TestKit, tableName string) {
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (pk int, a int, primary key(pk))", tableName))

	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))

	tk.MustExec(fmt.Sprintf("select  /*+ max_execution_time(2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))
	tk.MustExec(fmt.Sprintf("select  /*+ max_execution_time(2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1"))
}

func runNonPreparedPlanCacheBindings(t *testing.T, tk *testkit.TestKit, tableName string) {
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (pk int, a int, primary key(pk))", tableName))
	tk.MustExec(fmt.Sprintf("CREATE BINDING FOR select * from %s where pk >= ? USING select * from %s where pk >= ?", tableName, tableName))

	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	tk.MustExec(fmt.Sprintf("select  /*+ max_execution_time(2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select  /*+ max_execution_time(2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))
}

func runNonPreparedPlanCacheSetVar(t *testing.T, tk *testkit.TestKit, tableName string) {
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (pk int, a int, primary key(pk))", tableName))

	tk.MustExec(fmt.Sprintf("CREATE BINDING FOR select * from %s where pk >= ? USING select * from %s where pk >= ?", tableName, tableName))

	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	tk.MustExec(fmt.Sprintf("select /*+ set_var(max_execution_time=2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select /*+ set_var(max_execution_time=2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	tk.MustExec(fmt.Sprintf("DROP BINDING FOR select * from %s where pk >= ?", tableName))
	tk.MustExec(fmt.Sprintf("CREATE BINDING FOR select * from %s where pk >= ? USING select /*+ set_var(max_execution_time=2000) */ * from %s where pk >= ?", tableName, tableName))

	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	tk.MustExec(fmt.Sprintf("select /*+ set_var(max_execution_time=2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select /*+ set_var(max_execution_time=2000) */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))
}

func runNonPreparedPlanCacheIgnoreHint(t *testing.T, tk *testkit.TestKit, tableName string) {
	tk.MustExec(fmt.Sprintf("drop table if exists %s", tableName))
	tk.MustExec(fmt.Sprintf("create table %s (pk int, a int, primary key(pk))", tableName))

	tk.MustExec(fmt.Sprintf("select /*+ ignore_plan_cache() */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))
	tk.MustExec(fmt.Sprintf("select /*+ ignore_plan_cache() */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))

	tk.MustExec(fmt.Sprintf("CREATE BINDING FOR select * from %s where pk >= ? USING select * from %s where pk >= ?", tableName, tableName))
	tk.MustExec(fmt.Sprintf("select  /*+ ignore_plan_cache() */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select  /*+ ignore_plan_cache() */ * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))

	tk.MustExec(fmt.Sprintf("DROP BINDING FOR select * from %s where pk >= ?", tableName))
	tk.MustExec(fmt.Sprintf("CREATE BINDING FOR select * from %s where pk >= ? USING select /*+ ignore_plan_cache() */ * from %s where pk >= ?", tableName, tableName))
	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(fmt.Sprintf("select * from %s where pk >= 1", tableName))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))

	tk.MustExec(fmt.Sprintf("DROP BINDING FOR select * from %s where pk >= ?", tableName))

	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s where pk >= ?'", tableName))
	tk.MustExec(`set @a=4`)
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 1"))

	tk.MustExec(fmt.Sprintf("prepare st from 'select /*+ ignore_plan_cache() */ * from %s where pk >= ?'", tableName))
	tk.MustExec(`set @a=4`)
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))

	tk.MustExec(fmt.Sprintf("CREATE BINDING FOR select * from %s where pk >= ? USING select /*+ ignore_plan_cache() */ * from %s where pk >= ?", tableName, tableName))
	tk.MustExec(fmt.Sprintf("prepare st from 'select * from %s where pk >= ?'", tableName))
	tk.MustExec(`set @a=4`)
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(`execute st using @a`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
}

func TestNonPreparedPlanCacheResourceGroup(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec(`use test`)
	tk.MustExec(`create table t (pk int, a int, primary key(pk))`)
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1;`)

	// Check that the hint sets the resource group.
	tk.MustExec(`select  /*+ RESOURCE_GROUP(rg1) */ * from t where pk >= 1`)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.StmtHints.HasResourceGroup)
	require.Equal(t, "rg1", tk.Session().GetSessionVars().StmtCtx.StmtHints.ResourceGroup)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))

	tk.MustExec(`select  /*+ RESOURCE_GROUP(rg10) */ * from t where pk >= 1`)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.StmtHints.HasResourceGroup)
	require.Equal(t, "rg10", tk.Session().GetSessionVars().StmtCtx.StmtHints.ResourceGroup)

	tk.MustExec(`select  /*+ RESOURCE_GROUP(rg1) */ * from t where pk >= 1`)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.StmtHints.HasResourceGroup)
	require.Equal(t, "rg1", tk.Session().GetSessionVars().StmtCtx.StmtHints.ResourceGroup)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 1"))

	tk.MustExec(`CREATE BINDING FOR select * from t where pk >= ? USING select /*+ RESOURCE_GROUP(rg2) */ * from t where pk >= ?`)

	// Test that the resource group comes from the binding.
	tk.MustExec(`select * from t where pk >= 1`)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.StmtHints.HasResourceGroup)
	require.Equal(t, "rg2", tk.Session().GetSessionVars().StmtCtx.StmtHints.ResourceGroup)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))

	tk.MustExec(`select * from t where pk >= 1`)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.StmtHints.HasResourceGroup)
	require.Equal(t, "rg2", tk.Session().GetSessionVars().StmtCtx.StmtHints.ResourceGroup)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	// Test that the resource group comes from the binding and the value in query is ignored.
	tk.MustExec(`select  /*+ RESOURCE_GROUP(rg1) */ * from t where pk >= 1`)
	require.True(t, tk.Session().GetSessionVars().StmtCtx.StmtHints.HasResourceGroup)
	require.Equal(t, "rg2", tk.Session().GetSessionVars().StmtCtx.StmtHints.ResourceGroup)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
}

func TestPreparedPlanCacheWorkWithoutMetadataLock(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)

	tk.MustExec(`use test`)
	tk.MustExec(`create table t(a int)`)
	tk.MustExec(`set tidb_enable_non_prepared_plan_cache=1`)
	tk.Exec(`set @@global.tidb_enable_metadata_lock=off`)

	tk.MustExec(`prepare stmt from 'select * from t where a = ?'`)
	tk.MustExec(`set @a=1`)

	// check that cache works without metadata lock
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows())
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows())
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 1"))
	tk.MustExec(`begin`)
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows())
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows())
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 1"))
	tk.MustExec(`insert into t values (1)`)
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows("1"))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 0"))
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows("1"))
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 1"))
	tk.MustExec(`rollback`)
	tk.MustQuery(`execute stmt using @a`).Check(testkit.Rows())
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("0 1"))
}

// TestPlanCacheSkipStatsOnBinding verifies that tidb_plan_cache_skip_stats_on_binding
// suppresses stats-version-based plan cache invalidation when a SQL binding is active.
//
// With the variable ON, ANALYZE does not invalidate the cache entry for a bound query
// because the binding pins the plan and stats changes cannot alter the chosen plan.
// Without a binding, or with the variable OFF, ANALYZE continues to invalidate as usual.
func TestPlanCacheSkipStatsOnBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec(`use test`)
	tk.MustExec(`create table t (a int, b int, key idx_b(b))`)
	tk.MustExec(`insert into t values (1,1),(2,2),(3,3)`)

	// Enable stats-version-based invalidation so that ANALYZE normally busts the cache.
	tk.MustExec(`set @@tidb_plan_cache_invalidation_on_fresh_stats = ON`)
	tk.MustExec(`set @@tidb_plan_cache_skip_stats_on_binding = ON`)

	// -- Part 1: No binding. ANALYZE must bust the cache. --
	tk.MustExec(`prepare st from 'select * from t where b=?'`)
	tk.MustExec(`set @v=1`)
	tk.MustExec(`execute st using @v`)
	tk.MustExec(`execute st using @v`)
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("1")) // cached

	tk.MustExec(`analyze table t`)
	tk.MustExec(`execute st using @v`)
	// Stats version changed, no binding → cache miss.
	tk.MustQuery(`select @@last_plan_from_cache`).Check(testkit.Rows("0"))

	// -- Part 2: With binding + skip=ON. ANALYZE must NOT bust the cache. --
	tk.MustExec(`create binding using select /*+ use_index(t, idx_b) */ * from t where b=1`)
	tk.MustExec(`execute st using @v`) // first exec under binding → new key, cache miss
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(`execute st using @v`) // second exec → cache hit
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	tk.MustExec(`analyze table t`)
	tk.MustExec(`execute st using @v`)
	// Binding active + skip=ON → stats version excluded from key → cache hit.
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	// -- Part 3: skip=OFF restores the old behaviour: ANALYZE busts the cache even with a binding. --
	tk.MustExec(`set @@tidb_plan_cache_skip_stats_on_binding = OFF`)
	// Key now includes stats version; previous entry (without stats ver) is a different key → miss.
	tk.MustExec(`execute st using @v`)
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))
	tk.MustExec(`execute st using @v`) // warm the cache under the new key
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 1"))

	tk.MustExec(`analyze table t`)
	tk.MustExec(`execute st using @v`)
	// skip=OFF → stats version back in key → ANALYZE causes cache miss.
	tk.MustQuery(`select @@last_plan_from_binding, @@last_plan_from_cache`).Check(testkit.Rows("1 0"))

	tk.MustExec(`drop binding for select * from t where b=1`)
}

func TestCoalescePlanCacheUpdate(t *testing.T) {
	t.Run("Precision", testNonPreparedCoalescePrecision)
	t.Run("Scope", testNonPreparedCoalesceScope)
	for _, instance := range []bool{false, true} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("instance=%v/prepared=%v", instance, prepared), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				tk := testkit.NewTestKit(t, store)
				tk.MustExec("use test")
				tk.MustExec(fmt.Sprintf("set global tidb_enable_instance_plan_cache=%v", instance))
				tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")
				tk.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
				// Exercise mixed numeric assignments on a partitioned table.
				tk.MustExec(`CREATE TABLE coalesce_update (
  id bigint unsigned NOT NULL,
  tenant_id bigint unsigned NOT NULL,
  state tinyint unsigned NOT NULL DEFAULT 0,
  reason smallint DEFAULT 0,
  source tinyint unsigned DEFAULT 0,
  amount decimal(36,18) DEFAULT 0,
  updated_at bigint unsigned NOT NULL DEFAULT 0,
  revision bigint NOT NULL DEFAULT 0,
  PRIMARY KEY (id, tenant_id),
  KEY tenant_state (tenant_id, state)
) PARTITION BY HASH(tenant_id) PARTITIONS 8`)
				tk.MustExec("insert into coalesce_update (id,tenant_id,state,reason,source,amount,updated_at,revision) values (1001,101,1,2,3,4,100,10)")
				sql := `UPDATE coalesce_update SET state=COALESCE(?,state),
     reason=COALESCE(?,reason), source=COALESCE(?,source),
     amount=COALESCE(?,amount), updated_at=COALESCE(?,updated_at),
     revision=GREATEST(?,revision) WHERE id=? AND tenant_id=? AND revision<=?`
				if prepared {
					tk.MustExec("prepare upd from '" + sql + "'")
				}
				rows := []struct {
					values []string
					want   string
				}{
					{[]string{"7", "0", "0", "1", "1000", "11", "1001", "101", "11"}, "7 0 0 1.000000000000000000 1000 11"},
					{[]string{"8", "2", "3", "2.5", "2000", "12", "1001", "101", "12"}, "8 2 3 2.500000000000000000 2000 12"},
					{[]string{"NULL", "NULL", "NULL", "NULL", "NULL", "13", "1001", "101", "13"}, "8 2 3 2.500000000000000000 2000 13"},
					{[]string{"9", "9", "9", "9", "999", "12", "1001", "101", "12"}, "8 2 3 2.500000000000000000 2000 13"},
					{[]string{"9", "9", "9", "9", "999", "14", "1001", "999", "14"}, "8 2 3 2.500000000000000000 2000 13"},
					{[]string{"8", "2", "3", "0.123456789012345678", "2000", "14", "1001", "101", "14"}, "8 2 3 0.123456789012345678 2000 14"},
					{[]string{"8", "2", "3", "0.123456789012345679", "2000", "15", "1001", "101", "15"}, "8 2 3 0.123456789012345679 2000 15"},
					{[]string{"8", "2", "3", "0.1", "2000", "16", "1001", "101", "16"}, "8 2 3 0.100000000000000000 2000 16"},
				}
				hits := 0
				tk.MustExec("begin pessimistic")
				for _, r := range rows {
					query := sql
					if prepared {
						var names []string
						for i, v := range r.values {
							n := fmt.Sprintf("@p%d", i)
							names = append(names, n)
							tk.MustExec("set " + n + "=" + v)
						}
						query = "execute upd using " + strings.Join(names, ",")
					} else {
						for _, v := range r.values {
							query = strings.Replace(query, "?", v, 1)
						}
					}
					for range 2 {
						tk.MustExec(query)
						if tk.Session().GetSessionVars().FoundInPlanCache {
							hits++
						}
						tk.MustQuery("select state,reason,source,amount,updated_at,revision from coalesce_update").Check(testkit.Rows(r.want))
					}
				}
				if prepared {
					require.Zero(t, hits)
				} else {
					require.Positive(t, hits)
				}
				tk.MustExec("rollback")
				tk.MustQuery("select state,revision from coalesce_update").Check(testkit.Rows("1 10"))
			})
		}
	}
}

func testNonPreparedCoalescePrecision(t *testing.T) {
	for _, instance := range []bool{false, true} {
		t.Run(fmt.Sprint(instance), func(t *testing.T) {
			store := testkit.CreateMockStore(t)
			tk := testkit.NewTestKit(t, store)
			tk.MustExec("use test")
			tk.MustExec(fmt.Sprintf("set global tidb_enable_instance_plan_cache=%v", instance))
			tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")
			tk.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
			tk.MustExec("create table coalesce_precision (id int primary key, d decimal(20,8))")
			tk.MustExec("insert into coalesce_precision values(1,0)")
			// The numeric target column determines the stored scale. Parameter precision
			// changes must still select a separate cached plan.
			for _, tc := range []struct {
				v, want string
				hit     bool
			}{
				{"1.23456789", "1.23456789", false},
				{"2.34567891", "2.34567891", true},
				{"3.14159", "3.14159000", false},
				{"4.14159", "4.14159000", true},
				{"1.2", "1.20000000", false},
				{"2.3", "2.30000000", true},
				{"123.4", "123.40000000", false},
				{"1.23456789", "1.23456789", true},
			} {
				tk.MustExec("update coalesce_precision set d=coalesce(" + tc.v + ",d) where id=1")
				require.Equal(t, tc.hit, tk.Session().GetSessionVars().FoundInPlanCache, tc.v)
				tk.MustQuery("select d from coalesce_precision").Check(testkit.Rows(tc.want))
			}
			// The same precision isolation must apply when another session shares a plan.
			if instance {
				other := testkit.NewTestKit(t, store)
				other.MustExec("use test")
				other.MustExec("set tidb_enable_non_prepared_plan_cache=1")
				other.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
				other.MustExec("update coalesce_precision set d=coalesce(5.14159,d) where id=1")
				require.True(t, other.Session().GetSessionVars().FoundInPlanCache)
				other.MustQuery("select d from coalesce_precision").Check(testkit.Rows("5.14159000"))
			}
			// Wider integer literal text must not fragment the cache.
			tk.MustExec("update coalesce_precision set d=coalesce(1,d) where id=1")
			tk.MustExec("update coalesce_precision set d=coalesce(12345,d) where id=1")
			require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
			tk.MustQuery("select d from coalesce_precision").Check(testkit.Rows("12345.00000000"))
			// Only COALESCE arguments require exact DECIMAL precision. Other SET
			// and WHERE parameters retain the existing compatibility rules.
			tk.MustExec("create table coalesce_other_params(id int primary key, d decimal(20,8), v decimal(20,8))")
			tk.MustExec("insert into coalesce_other_params values(1,0,0)")
			fresh := testkit.NewTestKit(t, store)
			fresh.MustExec("use test")
			fresh.MustExec("set tidb_enable_non_prepared_plan_cache=0")
			fresh.MustExec("create table coalesce_other_params_ref like coalesce_other_params")
			fresh.MustExec("insert into coalesce_other_params_ref values(1,0,0)")
			for _, tc := range []struct {
				coalesceArg, value, bound string
				hit                       bool
			}{
				{"1", "1.23456789", "1000.00", false},
				{"2", "2.34567891", "2000.00", true},
				{"3", "3.14159", "2000.00", true}, // Other SET parameter changes scale.
				{"4", "4.14159", "2000.00", true},
				{"5", "4.14159", "2000.0", true}, // WHERE parameter changes scale.
				{"6", "5.14159", "3000.0", true},
				{"7", "6.12345678", "2000.00", true},           // Reuse the original signature.
				{"1.23456789", "1.23456789", "1000.00", false}, // New DECIMAL COALESCE argument.
				{"2.34567891", "3.14159", "1000.0", true},      // Only outside parameters shrink.
				{"3.14159", "3.14159", "1000.0", false},        // COALESCE scale shrinks.
				{"4.14159", "4.14159", "1000.0", true},
				{"5.12345678", "5.14159", "1000.0", true}, // Reuse the wider COALESCE signature.
			} {
				query := " set d=coalesce(" + tc.coalesceArg + ",d),v=" + tc.value + " where id=1 and v<" + tc.bound
				tk.MustExec("update coalesce_other_params" + query)
				require.Equal(t, tc.hit, tk.Session().GetSessionVars().FoundInPlanCache, query)
				gotWarnings := tk.MustQuery("show warnings").Rows()
				fresh.MustExec("update coalesce_other_params_ref" + query)
				require.Equal(t, fresh.MustQuery("show warnings").Rows(), gotWarnings, query)
				tk.MustQuery("select d,v from coalesce_other_params").Check(fresh.MustQuery("select d,v from coalesce_other_params_ref").Rows())
			}
		})
	}
}

func testNonPreparedCoalesceScope(t *testing.T) {
	t.Run("CrossColumnTypes", testNonPreparedCoalesceCrossColumnTypes)
	t.Run("Nested", testNonPreparedCoalesceNested)
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")
	tk.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
	tk.MustExec("create table coalesce_scope(id int primary key, d decimal(12,2), s varchar(100))")
	tk.MustExec("insert into coalesce_scope values(1,1,'x')")
	for _, sql := range []string{
		"select coalesce(1,d) from coalesce_scope",
		"update coalesce_scope set s=coalesce(3.14159,0.1) where id=1",
		"update coalesce_scope set s=coalesce(1.2,d) where id=1",
		"update coalesce_scope set s=coalesce('abc',s) where id=1",
		"update coalesce_scope set s=concat(coalesce(1,d),'x') where id=1",
		"update coalesce_scope set d=2 where id=coalesce(1,id)",
		"update coalesce_scope set d=coalesce(null,d) where id=1",
		"update coalesce_scope set d=coalesce(1,coalesce(2,s)) where id=1",
		"update coalesce_scope set d=coalesce(1,coalesce(null,d)) where id=1",
		"update coalesce_scope set d=coalesce(1,coalesce(2,d)+1) where id=1",
		"update coalesce_scope set d=coalesce(coalesce(1,d),s) where id=1",
		"update coalesce_scope set d=coalesce(1,d) where id=coalesce(1,coalesce(2,id))",
	} {
		for range 2 {
			tk.MustExec(sql)
			require.False(t, tk.Session().GetSessionVars().FoundInPlanCache, sql)
		}
	}
	// A different target column must keep the cache-disabled conversion semantics,
	// even when the first parameter has a smaller scale than the fallback column.
	tk.MustExec("set tidb_enable_non_prepared_plan_cache=0")
	tk.MustExec("update coalesce_scope set s=coalesce(1.2,d) where id=1")
	want := tk.MustQuery("select s from coalesce_scope").Rows()
	tk.MustExec("set tidb_enable_non_prepared_plan_cache=1")
	for range 2 {
		tk.MustExec("update coalesce_scope set s=coalesce(1.2,d) where id=1")
		require.False(t, tk.Session().GetSessionVars().FoundInPlanCache)
		tk.MustQuery("select s from coalesce_scope").Check(want)
	}
	tk.MustExec("prepare st from 'update coalesce_scope set d=coalesce(?,d) where id=1'")
	tk.MustExec("set @p=3")
	for range 2 {
		tk.MustExec("execute st using @p")
		require.False(t, tk.Session().GetSessionVars().FoundInPlanCache)
	}
	// Existing functions retain their previous eligibility.
	tk.MustExec("update coalesce_scope set d=greatest(4,d) where id=1")
	tk.MustExec("update coalesce_scope set d=greatest(5,d) where id=1")
	require.True(t, tk.Session().GetSessionVars().FoundInPlanCache)
}

func testNonPreparedCoalesceCrossColumnTypes(t *testing.T) {
	for _, instance := range []bool{false, true} {
		for _, tc := range []struct {
			name, target, fallback string
			cacheable              bool
		}{
			{"decimal", "decimal(20,8)", "decimal(20,8)", true},
			{"integer", "bigint", "bigint", true},
			{"unsigned", "bigint unsigned", "bigint unsigned", true},
			{"precision", "decimal(20,8)", "decimal(19,8)", false},
			{"scale", "decimal(20,8)", "decimal(20,7)", false},
			{"signedness", "bigint unsigned", "bigint", false},
			{"integer_width", "bigint", "int", false},
			{"nullability", "bigint not null", "bigint", false},
			{"string", "varchar(50)", "decimal(20,8)", false},
		} {
			t.Run(fmt.Sprintf("instance=%v/%s", instance, tc.name), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				cached, fresh := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
				cached.MustExec(fmt.Sprintf("set global tidb_enable_instance_plan_cache=%v", instance))
				for i, tk := range []*testkit.TestKit{cached, fresh} {
					tk.MustExec("use test")
					tk.MustExec(fmt.Sprintf("set tidb_enable_non_prepared_plan_cache=%v", i == 0))
					tk.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
				}
				cached.MustExec("create table cached_cross(id int primary key, dst " + tc.target + ", src " + tc.fallback + ")")
				fresh.MustExec("create table fresh_cross like cached_cross")
				cached.MustExec("insert into cached_cross values(1,0,7)")
				fresh.MustExec("insert into fresh_cross values(1,0,7)")
				// Include rounding into integer targets, precision changes, and
				// NULL fallback. Compare evaluation warnings as well as rows.
				for _, shape := range []string{"coalesce(%s,x.src)", "coalesce(%s,coalesce(0,x.src))"} {
					for _, literal := range []string{"1.23456789", "2.34567891", "3.14159", "1", "NULL"} {
						for run := range 2 {
							results := make([][][]any, 2)
							warnings := make([][][]any, 2)
							for i, tk := range []*testkit.TestKit{cached, fresh} {
								table := "cached_cross"
								if i == 1 {
									table = "fresh_cross"
								}
								tk.MustExec("update " + table + " as x set x.dst=" + fmt.Sprintf(shape, literal) + " where x.id=1")
								if i == 0 && run == 1 {
									require.Equal(t, tc.cacheable && literal != "NULL", tk.Session().GetSessionVars().FoundInPlanCache, literal)
								}
								warnings[i] = tk.MustQuery("show warnings").Rows()
								results[i] = tk.MustQuery("select dst,src from " + table).Rows()
							}
							require.Equal(t, results[1], results[0], literal)
							require.Equal(t, warnings[1], warnings[0], literal)
						}
					}
				}
			})
		}
	}
}

func testNonPreparedCoalesceNested(t *testing.T) {
	for _, instance := range []bool{false, true} {
		for _, columnType := range []string{"decimal(20,8)", "decimal(36,18)", "bigint", "bigint unsigned"} {
			t.Run(fmt.Sprintf("instance=%v/%s", instance, columnType), func(t *testing.T) {
				store := testkit.CreateMockStore(t)
				cached, fresh := testkit.NewTestKit(t, store), testkit.NewTestKit(t, store)
				cached.MustExec(fmt.Sprintf("set global tidb_enable_instance_plan_cache=%v", instance))
				for i, tk := range []*testkit.TestKit{cached, fresh} {
					tk.MustExec("use test")
					tk.MustExec(fmt.Sprintf("set tidb_enable_non_prepared_plan_cache=%v", i == 0))
					tk.MustExec("set tidb_enable_non_prepared_plan_cache_for_dml=1")
				}
				cached.MustExec("create table nested_cached(id int primary key, a " + columnType + ", b " + columnType + ", c " + columnType + ", v decimal(20,8))")
				fresh.MustExec("create table nested_fresh like nested_cached")
				cached.MustExec("insert into nested_cached values(1,0,null,7,0)")
				fresh.MustExec("insert into nested_fresh values(1,0,null,7,0)")
				for _, shape := range []string{
					"coalesce(%s,coalesce(%s,b))",
					"coalesce(coalesce(%s,b),coalesce(%s,c))",
					"coalesce(%s,coalesce(%s,coalesce(0,b)))",
				} {
					for _, tc := range []struct {
						outer, inner, outside string
						hit                   bool
					}{
						{"1.23456789", "2.34567891", "1.23456789", false},
						{"2.34567891", "3.45678912", "2.34567", true}, // Outside precision shrinks.
						{"3.45678912", "4.14159", "3.34567", false},   // Inner precision shrinks.
						{"4.56789123", "5.14159", "4.34567", true},
						{"5.14159", "6.14159", "5.34567", false}, // Outer precision shrinks.
						{"6.14159", "7.14159", "6.34567", true},
						{"7.12345678", "8.12345678", "7.34567", true}, // Revisit both wide precisions.
						{"1", "2", "1.34567", false},
						{"12345", "23456", "2.34567", true}, // Integer widths retain compatibility.
						{"1.123456789012345678", "2.123456789012345678", "1.34567", false},
						{"2.123456789012345678", "3.123456789012345678", "2.34567", true},
					} {
						query := " set v=" + tc.outside + ",a=" + fmt.Sprintf(shape, tc.outer, tc.inner) + " where id=1"
						cached.MustExec("update nested_cached" + query)
						require.Equal(t, tc.hit, cached.Session().GetSessionVars().FoundInPlanCache, query)
						warnings := cached.MustQuery("show warnings").Rows()
						fresh.MustExec("update nested_fresh" + query)
						require.Equal(t, fresh.MustQuery("show warnings").Rows(), warnings, query)
						cached.MustQuery("select a,b,c,v from nested_cached").Check(fresh.MustQuery("select a,b,c,v from nested_fresh").Rows())
					}
				}
			})
		}
	}
}

func testPlanCacheKeyIncludesOnDuplicateUpdateExpressionReuse(t *testing.T) {
	ctx := coretestsdk.MockContext()
	sql := `insert into t values (?, ?, ?) on duplicate key update
		c2 = if(values(c2) > c2 and values(c3) > 0, values(c2), c2),
		c3 = if(values(c2) > c2 and values(c3) > 0, values(c3), c3)`
	stmtNode, err := parser.New().ParseOneStmt(sql, "", "")
	require.NoError(t, err)
	stmt := &plannercore.PlanCacheStmt{
		PreparedAst:   &ast.Prepared{Stmt: stmtNode},
		StmtDB:        "test",
		StmtText:      sql,
		SchemaVersion: 1,
		RelateVersion: map[int64]uint64{},
		StmtCacheable: true,
	}

	buildKey := func(enableOnDuplicateExpressionReuse bool) string {
		ctx.GetSessionVars().EnableOnDuplicateExprReuse = enableOnDuplicateExpressionReuse
		key, _, cacheable, reason, err := plannercore.NewPlanCacheKey(ctx, stmt)
		require.NoError(t, err)
		require.True(t, cacheable)
		require.Empty(t, reason)
		return key
	}

	keyWithReuse := buildKey(true)
	keyWithoutReuse := buildKey(false)
	require.NotEqual(t, keyWithReuse, keyWithoutReuse)
	require.Equal(t, keyWithReuse, buildKey(true))

	for _, sql := range []string{
		"select * from t where c1 = ?",
		"update t set c2 = ? where c1 = ?",
		"delete from t where c1 = ?",
		"insert into t values (?, ?, ?)",
		"insert into t select * from s where c1 = ?",
		"replace into t values (?, ?, ?)",
	} {
		stmtNode, err := parser.New().ParseOneStmt(sql, "", "")
		require.NoError(t, err)
		stmt.PreparedAst.Stmt = stmtNode
		stmt.StmtText = sql
		require.Equal(t, buildKey(true), buildKey(false), sql)
	}
}
