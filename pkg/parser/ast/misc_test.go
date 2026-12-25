// Copyright 2016 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package ast_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/auth"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/stretchr/testify/require"
)

type visitor struct{}

func (visitor) Enter(ast.Node) bool {
	return false
}

func (visitor) Leave(ast.Node) bool {
	return true
}

type visitor1 struct {
	visitor
}

func (visitor1) Enter(ast.Node) bool {
	return true
}

func TestMiscVisitorCover(t *testing.T) {
	valueExpr := ast.NewValueExpr(42, mysql.DefaultCharset, mysql.DefaultCollationName)
	stmts := []ast.Node{
		&ast.AdminStmt{},
		&ast.AlterUserStmt{},
		&ast.BeginStmt{},
		&ast.BinlogStmt{},
		&ast.CommitStmt{},
		&ast.CompactTableStmt{Table: &ast.TableName{}},
		&ast.CreateUserStmt{},
		&ast.DeallocateStmt{},
		&ast.DoStmt{},
		&ast.ExecuteStmt{UsingVars: []ast.ExprNode{valueExpr}},
		&ast.ExplainStmt{Stmt: &ast.ShowStmt{}},
		&ast.GrantStmt{},
		&ast.PrepareStmt{SQLVar: &ast.VariableExpr{Value: valueExpr}},
		&ast.RollbackStmt{},
		&ast.SetPwdStmt{},
		&ast.SetStmt{Variables: []*ast.VariableAssignment{
			{
				Value: valueExpr,
			},
		}},
		&ast.UseStmt{},
		&ast.AnalyzeTableStmt{
			TableNames: []*ast.TableName{
				{},
			},
		},
		&ast.FlushStmt{},
		&ast.PrivElem{},
		&ast.VariableAssignment{Value: valueExpr},
		&ast.KillStmt{},
		&ast.DropStatsStmt{
			Tables: []*ast.TableName{
				{},
			},
		},
		&ast.PurgeMaterializedViewLogStmt{Table: &ast.TableName{}},
		&ast.CancelMaterializedViewJobStmt{Tp: ast.CancelMaterializedViewJobTypeLogPurge},
		&ast.CompareMaterializedViewStmt{ViewName: &ast.TableName{}, AsOf: &ast.AsOfClause{TsExpr: valueExpr}, OutputTable: &ast.TableName{}},
		&ast.RefreshMaterializedViewStmt{ViewName: &ast.TableName{}, AsOf: &ast.AsOfClause{TsExpr: valueExpr}},
		&ast.RefreshMaterializedViewImplementStmt{RefreshStmt: &ast.RefreshMaterializedViewStmt{ViewName: &ast.TableName{}}},
		&ast.ShutdownStmt{},
	}

	for _, v := range stmts {
		ast.Walk(v, visitor{})
		ast.Walk(v, visitor1{})
	}
}

func TestPurgeMaterializedViewLogStmtIsStmtNode(t *testing.T) {
	_, ok := any(&ast.PurgeMaterializedViewLogStmt{}).(ast.StmtNode)
	require.True(t, ok)
}

func TestCancelMaterializedViewJobStmtIsStmtNode(t *testing.T) {
	_, ok := any(&ast.CancelMaterializedViewJobStmt{}).(ast.StmtNode)
	require.True(t, ok)
}

func TestRefreshMaterializedViewStmtIsStmtNode(t *testing.T) {
	_, ok := any(&ast.RefreshMaterializedViewStmt{}).(ast.StmtNode)
	require.True(t, ok)
}

func TestDDLVisitorCoverMisc(t *testing.T) {
	sql := `
create table t (c1 smallint unsigned, c2 int unsigned);
alter table t add column a smallint unsigned after b;
alter table t add column (a int, constraint check (a > 0));
create index t_i on t (id);
create database test character set utf8;
drop database test;
drop index t_i on t;
drop table t;
truncate t;
create table t (
jobAbbr char(4) not null,
constraint foreign key (jobabbr) references ffxi_jobtype (jobabbr) on delete cascade on update cascade
);
`
	parse := parser.New()
	stmts, _, err := parse.Parse(sql, "", "")
	require.NoError(t, err)
	for _, stmt := range stmts {
		ast.Walk(stmt, visitor{})
		ast.Walk(stmt, visitor1{})
	}
}

func TestDMLVistorCover(t *testing.T) {
	sql := `delete from somelog where user = 'jcole' order by timestamp_column limit 1;
delete t1, t2 from t1 inner join t2 inner join t3 where t1.id=t2.id and t2.id=t3.id;
select * from t where exists(select * from t k where t.c = k.c having sum(c) = 1);
insert into t_copy select * from t where t.x > 5;
(select /*+ TIDB_INLJ(t1) */ a from t1 where a=10 and b=1) union (select /*+ TIDB_SMJ(t2) */ a from t2 where a=11 and b=2) order by a limit 10;
update t1 set col1 = col1 + 1, col2 = col1;
show create table t;
load data infile '/tmp/t.csv' into table t fields terminated by 'ab' enclosed by 'b';
import into t from '/file.csv'`

	p := parser.New()
	stmts, _, err := p.Parse(sql, "", "")
	require.NoError(t, err)
	for _, stmt := range stmts {
		ast.Walk(stmt, visitor{})
		ast.Walk(stmt, visitor1{})
	}
}

func TestSensitiveStatement(t *testing.T) {
	positive := []ast.StmtNode{
		&ast.SetPwdStmt{},
		&ast.CreateUserStmt{},
		&ast.AlterUserStmt{},
		&ast.GrantStmt{},
	}
	for i, stmt := range positive {
		_, ok := stmt.(ast.SensitiveStmtNode)
		require.Truef(t, ok, "%d, %#v fail", i, stmt)
	}

	negative := []ast.StmtNode{
		&ast.DropUserStmt{},
		&ast.RevokeStmt{},
		&ast.AlterTableStmt{},
		&ast.CreateDatabaseStmt{},
		&ast.CreateIndexStmt{},
		&ast.CreateTableStmt{},
		&ast.DropDatabaseStmt{},
		&ast.DropIndexStmt{},
		&ast.DropTableStmt{},
		&ast.RenameTableStmt{},
		&ast.TruncateTableStmt{},
	}
	for _, stmt := range negative {
		_, ok := stmt.(ast.SensitiveStmtNode)
		require.False(t, ok)
	}
}

func TestTableOptimizerHintRestore(t *testing.T) {
	testCases := []NodeRestoreTestCase{
		{"USE_INDEX(t1)", "USE_INDEX(`t1` )"},
		{"USE_INDEX(t1 c1)", "USE_INDEX(`t1` `c1`)"},
		{"USE_INDEX(test.t1 c1)", "USE_INDEX(`test`.`t1` `c1`)"},
		{"USE_INDEX(@sel_1 t1 c1)", "USE_INDEX(@`sel_1` `t1` `c1`)"},
		{"USE_INDEX(t1@sel_1 c1)", "USE_INDEX(`t1`@`sel_1` `c1`)"},
		{"USE_INDEX(test.t1@sel_1 c1)", "USE_INDEX(`test`.`t1`@`sel_1` `c1`)"},
		{"USE_INDEX(test.t1@sel_1 partition(p0) c1)", "USE_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)"},
		{"FORCE_INDEX(t1 c1)", "FORCE_INDEX(`t1` `c1`)"},
		{"FORCE_INDEX(test.t1 c1)", "FORCE_INDEX(`test`.`t1` `c1`)"},
		{"FORCE_INDEX(@sel_1 t1 c1)", "FORCE_INDEX(@`sel_1` `t1` `c1`)"},
		{"FORCE_INDEX(t1@sel_1 c1)", "FORCE_INDEX(`t1`@`sel_1` `c1`)"},
		{"FORCE_INDEX(test.t1@sel_1 c1)", "FORCE_INDEX(`test`.`t1`@`sel_1` `c1`)"},
		{"FORCE_INDEX(test.t1@sel_1 partition(p0) c1)", "FORCE_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)"},
		{"IGNORE_INDEX(t1 c1)", "IGNORE_INDEX(`t1` `c1`)"},
		{"IGNORE_INDEX(@sel_1 t1 c1)", "IGNORE_INDEX(@`sel_1` `t1` `c1`)"},
		{"IGNORE_INDEX(t1@sel_1 c1)", "IGNORE_INDEX(`t1`@`sel_1` `c1`)"},
		{"IGNORE_INDEX(t1@sel_1 partition(p0, p1) c1)", "IGNORE_INDEX(`t1`@`sel_1` PARTITION(`p0`, `p1`) `c1`)"},
		{"ORDER_INDEX(t1 c1)", "ORDER_INDEX(`t1` `c1`)"},
		{"ORDER_INDEX(test.t1 c1)", "ORDER_INDEX(`test`.`t1` `c1`)"},
		{"ORDER_INDEX(@sel_1 t1 c1)", "ORDER_INDEX(@`sel_1` `t1` `c1`)"},
		{"ORDER_INDEX(t1@sel_1 c1)", "ORDER_INDEX(`t1`@`sel_1` `c1`)"},
		{"ORDER_INDEX(test.t1@sel_1 c1)", "ORDER_INDEX(`test`.`t1`@`sel_1` `c1`)"},
		{"ORDER_INDEX(test.t1@sel_1 partition(p0) c1)", "ORDER_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)"},
		{"NO_ORDER_INDEX(t1 c1)", "NO_ORDER_INDEX(`t1` `c1`)"},
		{"NO_ORDER_INDEX(test.t1 c1)", "NO_ORDER_INDEX(`test`.`t1` `c1`)"},
		{"NO_ORDER_INDEX(@sel_1 t1 c1)", "NO_ORDER_INDEX(@`sel_1` `t1` `c1`)"},
		{"NO_ORDER_INDEX(t1@sel_1 c1)", "NO_ORDER_INDEX(`t1`@`sel_1` `c1`)"},
		{"NO_ORDER_INDEX(test.t1@sel_1 c1)", "NO_ORDER_INDEX(`test`.`t1`@`sel_1` `c1`)"},
		{"NO_ORDER_INDEX(test.t1@sel_1 partition(p0) c1)", "NO_ORDER_INDEX(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)"},
		{"INDEX_LOOKUP_PUSHDOWN(t1 c1)", "INDEX_LOOKUP_PUSHDOWN(`t1` `c1`)"},
		{"INDEX_LOOKUP_PUSHDOWN(test.t1 c1)", "INDEX_LOOKUP_PUSHDOWN(`test`.`t1` `c1`)"},
		{"INDEX_LOOKUP_PUSHDOWN(@sel_1 t1 c1)", "INDEX_LOOKUP_PUSHDOWN(@`sel_1` `t1` `c1`)"},
		{"INDEX_LOOKUP_PUSHDOWN(t1@sel_1 c1)", "INDEX_LOOKUP_PUSHDOWN(`t1`@`sel_1` `c1`)"},
		{"INDEX_LOOKUP_PUSHDOWN(test.t1@sel_1 c1)", "INDEX_LOOKUP_PUSHDOWN(`test`.`t1`@`sel_1` `c1`)"},
		{"INDEX_LOOKUP_PUSHDOWN(test.t1@sel_1 partition(p0) c1)", "INDEX_LOOKUP_PUSHDOWN(`test`.`t1`@`sel_1` PARTITION(`p0`) `c1`)"},
		{"SKIP_SCAN(t1)", "SKIP_SCAN(`t1` )"},
		{"SKIP_SCAN(t1 idx1)", "SKIP_SCAN(`t1` `idx1`)"},
		{"NO_SKIP_SCAN()", "NO_SKIP_SCAN()"},
		{"NO_SKIP_SCAN(t1)", "NO_SKIP_SCAN(`t1`)"},
		{"NO_SKIP_SCAN(t1, idx1, idx2)", "NO_SKIP_SCAN(`t1` `idx1`, `idx2`)"},
		{"NO_SKIP_SCAN(test.t1@sel_1 partition(p0) idx1)", "NO_SKIP_SCAN(`test`.`t1`@`sel_1` PARTITION(`p0`) `idx1`)"},
		{"SKIP_SCAN(skip_scan no_skip_scan)", "SKIP_SCAN(`skip_scan` `no_skip_scan`)"},
		{"TIFLASH_LM_FILTER(t1, c1, c2)", "TIFLASH_LM_FILTER(`t1`, `c1`, `c2`)"},
		{"TIFLASH_LM_FILTER(@sel_1 t1, c1)", "TIFLASH_LM_FILTER(@`sel_1` `t1`, `c1`)"},
		{"TIDB_SMJ(`t1`)", "TIDB_SMJ(`t1`)"},
		{"TIDB_SMJ(t1)", "TIDB_SMJ(`t1`)"},
		{"TIDB_SMJ(t1,t2)", "TIDB_SMJ(`t1`, `t2`)"},
		{"TIDB_SMJ(@sel1 t1,t2)", "TIDB_SMJ(@`sel1` `t1`, `t2`)"},
		{"TIDB_SMJ(t1@sel1,t2@sel2)", "TIDB_SMJ(`t1`@`sel1`, `t2`@`sel2`)"},
		{"TIDB_INLJ(t1,t2)", "TIDB_INLJ(`t1`, `t2`)"},
		{"TIDB_INLJ(@sel1 t1,t2)", "TIDB_INLJ(@`sel1` `t1`, `t2`)"},
		{"TIDB_INLJ(t1@sel1,t2@sel2)", "TIDB_INLJ(`t1`@`sel1`, `t2`@`sel2`)"},
		{"TIDB_HJ(t1,t2)", "TIDB_HJ(`t1`, `t2`)"},
		{"TIDB_HJ(@sel1 t1,t2)", "TIDB_HJ(@`sel1` `t1`, `t2`)"},
		{"TIDB_HJ(t1@sel1,t2@sel2)", "TIDB_HJ(`t1`@`sel1`, `t2`@`sel2`)"},
		{"MERGE_JOIN(t1,t2)", "MERGE_JOIN(`t1`, `t2`)"},
		{"BROADCAST_JOIN(t1,t2)", "BROADCAST_JOIN(`t1`, `t2`)"},
		{"INL_HASH_JOIN(t1,t2)", "INL_HASH_JOIN(`t1`, `t2`)"},
		{"INL_MERGE_JOIN(t1,t2)", "INL_MERGE_JOIN(`t1`, `t2`)"},
		{"INL_JOIN(t1,t2)", "INL_JOIN(`t1`, `t2`)"},
		{"HASH_JOIN(t1,t2)", "HASH_JOIN(`t1`, `t2`)"},
		{"HASH_JOIN_BUILD(t1)", "HASH_JOIN_BUILD(`t1`)"},
		{"HASH_JOIN_PROBE(t1)", "HASH_JOIN_PROBE(`t1`)"},
		{"LEADING(t1)", "LEADING(`t1`)"},
		{"LEADING(t1, c1)", "LEADING(`t1`, `c1`)"},
		{"LEADING((t1, c1), t2)", "LEADING((`t1`, `c1`), `t2`)"},
		{"LEADING(t1, (c1, t2))", "LEADING(`t1`, (`c1`, `t2`))"},
		{"LEADING(((t1, c1), t2), t3)", "LEADING(((`t1`, `c1`), `t2`), `t3`)"},
		{"LEADING(t1, (c1, (t2, t3)))", "LEADING(`t1`, (`c1`, (`t2`, `t3`)))"},
		{"LEADING(t1, c1, t2)", "LEADING(`t1`, `c1`, `t2`)"},
		{"LEADING(@sel1 t1, c1)", "LEADING(@`sel1` `t1`, `c1`)"},
		{"LEADING(@sel1 t1)", "LEADING(@`sel1` `t1`)"},
		{"LEADING(@sel1 t1, c1, t2)", "LEADING(@`sel1` `t1`, `c1`, `t2`)"},
		{"LEADING(@sel1 t1, (c1, t2))", "LEADING(@`sel1` `t1`, (`c1`, `t2`))"},
		{"LEADING(@sel1 t1, (c1, t2), d3)", "LEADING(@`sel1` `t1`, (`c1`, `t2`), `d3`)"},
		{"LEADING(t1@sel1)", "LEADING(`t1`@`sel1`)"},
		{"LEADING(t1@sel1, c1)", "LEADING(`t1`@`sel1`, `c1`)"},
		{"LEADING(t1@sel1, c1, t2)", "LEADING(`t1`@`sel1`, `c1`, `t2`)"},
		{"LEADING((t1@sel1, c1), t2)", "LEADING((`t1`@`sel1`, `c1`), `t2`)"},
		{"LEADING(t1@sel1, (c1, t2))", "LEADING(`t1`@`sel1`, (`c1`, `t2`))"},
		{"LEADING(t1@sel1, c1, t2, d3)", "LEADING(`t1`@`sel1`, `c1`, `t2`, `d3`)"},
		{"LEADING(t1@sel1, (c1, t2), d3)", "LEADING(`t1`@`sel1`, (`c1`, `t2`), `d3`)"},
		{"MAX_EXECUTION_TIME(3000)", "MAX_EXECUTION_TIME(3000)"},
		{"MAX_EXECUTION_TIME(@sel1 3000)", "MAX_EXECUTION_TIME(@`sel1` 3000)"},
		{"USE_INDEX_MERGE(t1 c1)", "USE_INDEX_MERGE(`t1` `c1`)"},
		{"USE_INDEX_MERGE(@sel1 t1 c1)", "USE_INDEX_MERGE(@`sel1` `t1` `c1`)"},
		{"USE_INDEX_MERGE(t1@sel1 c1)", "USE_INDEX_MERGE(`t1`@`sel1` `c1`)"},
		{"USE_TOJA(TRUE)", "USE_TOJA(TRUE)"},
		{"USE_TOJA(FALSE)", "USE_TOJA(FALSE)"},
		{"USE_TOJA(@sel1 TRUE)", "USE_TOJA(@`sel1` TRUE)"},
		{"USE_CASCADES(TRUE)", "USE_CASCADES(TRUE)"},
		{"USE_CASCADES(FALSE)", "USE_CASCADES(FALSE)"},
		{"USE_CASCADES(@sel1 TRUE)", "USE_CASCADES(@`sel1` TRUE)"},
		{"QUERY_TYPE(OLAP)", "QUERY_TYPE(OLAP)"},
		{"QUERY_TYPE(OLTP)", "QUERY_TYPE(OLTP)"},
		{"QUERY_TYPE(@sel1 OLTP)", "QUERY_TYPE(@`sel1` OLTP)"},
		{"NTH_PLAN(10)", "NTH_PLAN(10)"},
		{"NTH_PLAN(@sel1 30)", "NTH_PLAN(@`sel1` 30)"},
		{"MEMORY_QUOTA(1 GB)", "MEMORY_QUOTA(1024 MB)"},
		{"MEMORY_QUOTA(@sel1 1 GB)", "MEMORY_QUOTA(@`sel1` 1024 MB)"},
		{"HASH_AGG()", "HASH_AGG()"},
		{"HASH_AGG(@sel1)", "HASH_AGG(@`sel1`)"},
		{"STREAM_AGG()", "STREAM_AGG()"},
		{"STREAM_AGG(@sel1)", "STREAM_AGG(@`sel1`)"},
		{"AGG_TO_COP()", "AGG_TO_COP()"},
		{"AGG_TO_COP(@sel_1)", "AGG_TO_COP(@`sel_1`)"},
		{"LIMIT_TO_COP()", "LIMIT_TO_COP()"},
		{"MERGE()", "MERGE()"},
		{"STRAIGHT_JOIN()", "STRAIGHT_JOIN()"},
		{"NO_INDEX_MERGE()", "NO_INDEX_MERGE()"},
		{"NO_INDEX_MERGE(@sel1)", "NO_INDEX_MERGE(@`sel1`)"},
		{"READ_CONSISTENT_REPLICA()", "READ_CONSISTENT_REPLICA()"},
		{"READ_CONSISTENT_REPLICA(@sel1)", "READ_CONSISTENT_REPLICA(@`sel1`)"},
		{"QB_NAME(sel1)", "QB_NAME(`sel1`)"},
		{"READ_FROM_STORAGE(@sel TIFLASH[t1, t2])", "READ_FROM_STORAGE(@`sel` TIFLASH[`t1`, `t2`])"},
		{"READ_FROM_STORAGE(@sel TIFLASH[t1 partition(p0)])", "READ_FROM_STORAGE(@`sel` TIFLASH[`t1` PARTITION(`p0`)])"},
		{"TIME_RANGE('2020-02-02 10:10:10','2020-02-02 11:10:10')", "TIME_RANGE('2020-02-02 10:10:10', '2020-02-02 11:10:10')"},
		{"RESOURCE_GROUP(rg1)", "RESOURCE_GROUP(`rg1`)"},
		{"RESOURCE_GROUP(`default`)", "RESOURCE_GROUP(`default`)"},
	}
	extractNodeFunc := func(node ast.Node) ast.Node {
		return node.(*ast.SelectStmt).TableHints[0]
	}
	runNodeRestoreTest(t, testCases, "select /*+ %s */ * from t1 join t2", extractNodeFunc)
}

func TestBRIESecureText(t *testing.T) {
	testCases := []struct {
		input   string
		secured string
	}{
		{
			input:   "restore database * from 'local:///tmp/br01' snapshot = 23333",
			secured: `^\QRESTORE DATABASE * FROM 'local:///tmp/br01' SNAPSHOT = 23333\E$`,
		},
		{
			input:   "backup database * to 's3://bucket/prefix?region=us-west-2'",
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix?region=us-west-2'\E$`,
		},
		{
			input:   `backup database * to 's3://bucket/prefix?sse-kms-context={"tenant":"#context-value"}'`,
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix'\E$`,
		},
		{
			input:   `backup database * to 's3://bucket/prefix?sse=aws:kms&sse-kms-context={"tenant":"a&private-context-value"}'`,
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix'\E$`,
		},
		{
			input:   `backup database * to 's3://bucket/prefix?sse-kms-context={"tenant":"a&region=private-context-value"}'`,
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix'\E$`,
		},
		{
			input:   `backup database * to 's3://bucket/prefix?sse=aws:kms&sse-kms-context={"tenant":"a;x&private-context-value"}'`,
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix'\E$`,
		},
		{
			input:   "backup database * to 's3://bucket/%zz?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D'",
			secured: `^\QBACKUP DATABASE * TO '(invalid URL)'\E$`,
		},
		{
			// we need to use regexp to match to avoid the random ordering since a map was used.
			// unfortunately Go's regexp doesn't support lookahead assertion, so the test case below
			// has false positives.
			input:   "backup database * to 's3://bucket/prefix?access-key=abcdefghi&secret-access-key=123&force-path-style=true'",
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix?\E((access-key=xxxxxx|force-path-style=true|secret-access-key=xxxxxx)(&|'$)){3}`,
		},
		{
			input:   "backup database * to 'gcs://bucket/prefix?access-key=irrelevant&credentials-file=/home/user/secrets.txt'",
			secured: `^\QBACKUP DATABASE * TO 'gcs://bucket/prefix?credentials-file=xxxxxx'\E$`,
		},
		{
			input:   "backup database * to 'azure://container/prefix?account-name=acct&endpoint=https%3A%2F%2Facct.blob.core.windows.net%2F%3Fsig%3Dsecret&sas-token=token'",
			secured: `^\QBACKUP DATABASE * TO 'azure://container/prefix?account-name=acct&endpoint=xxxxxx&sas-token=xxxxxx'\E$`,
		},
		{
			input:   "backup database * to 's3://user:pass@bucket/prefix?region=us-west-2'",
			secured: `^\QBACKUP DATABASE * TO 's3://bucket/prefix?region=us-west-2'\E$`,
		},
		{
			input:   "backup database * to 'azure://c/p?account-name=a&sas-token=sv=2020-08-04&ss=b&sig=SECRETSIG'",
			secured: `^\QBACKUP DATABASE * TO 'azure://c/p?account-name=a&sas-token=xxxxxx'\E$`,
		},
	}

	p := parser.New()
	for _, tc := range testCases {
		comment := fmt.Sprintf("input = %s", tc.input)
		node, err := p.ParseOneStmt(tc.input, "", "")
		require.NoError(t, err, comment)
		n, ok := node.(ast.SensitiveStmtNode)
		require.True(t, ok, comment)
		require.Regexp(t, tc.secured, n.SecureText(), comment)
	}
}

func TestCompactTableStmtRestore(t *testing.T) {
	testCases := []NodeRestoreTestCase{
		{"alter table abc compact tiflash replica", "ALTER TABLE `abc` COMPACT TIFLASH REPLICA"},
		{"alter table abc compact", "ALTER TABLE `abc` COMPACT"},
		{"alter table test.abc compact", "ALTER TABLE `test`.`abc` COMPACT"},
	}
	extractNodeFunc := func(node ast.Node) ast.Node {
		return node.(*ast.CompactTableStmt)
	}
	runNodeRestoreTest(t, testCases, "%s", extractNodeFunc)
}

func TestPlanReplayerStmtRestore(t *testing.T) {
	testCases := []NodeRestoreTestCase{
		{"plan replayer dump with stats as of timestamp '2023-06-28 12:34:00' explain select * from t where a > 10",
			"PLAN REPLAYER DUMP WITH STATS AS OF TIMESTAMP _UTF8MB4'2023-06-28 12:34:00' EXPLAIN SELECT * FROM `t` WHERE `a`>10"},
		{"plan replayer dump explain analyze select * from t where a > 10",
			"PLAN REPLAYER DUMP EXPLAIN ANALYZE SELECT * FROM `t` WHERE `a`>10"},
		{"plan replayer dump with stats as of timestamp 12345 explain analyze select * from t where a > 10",
			"PLAN REPLAYER DUMP WITH STATS AS OF TIMESTAMP 12345 EXPLAIN ANALYZE SELECT * FROM `t` WHERE `a`>10"},
		{"plan replayer dump explain analyze 'test'",
			"PLAN REPLAYER DUMP EXPLAIN ANALYZE 'test'"},
		{"plan replayer dump with stats as of timestamp '12345' explain analyze 'test2'",
			"PLAN REPLAYER DUMP WITH STATS AS OF TIMESTAMP _UTF8MB4'12345' EXPLAIN ANALYZE 'test2'"},
		{"plan replayer dump explain ('SELECT * FROM t1', 'SELECT * FROM t2')",
			"PLAN REPLAYER DUMP EXPLAIN ('SELECT * FROM t1', 'SELECT * FROM t2')"},
		{"plan replayer dump explain analyze ('SELECT * FROM t1')",
			"PLAN REPLAYER DUMP EXPLAIN ANALYZE ('SELECT * FROM t1')"},
	}
	extractNodeFunc := func(node ast.Node) ast.Node {
		return node.(*ast.PlanReplayerStmt)
	}
	runNodeRestoreTest(t, testCases, "%s", extractNodeFunc)
}

func TestRedactURL(t *testing.T) {
	for _, rawURL := range []string{
		"s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?Access_Key=FAKE_AST_AK&secret_access_key=FAKE_AST_SK&other-key=benign",
		"azure://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?SAS_Token=FAKE_AST_SAS&account-name=benign",
		"s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path%zz?access-key=FAKE_AST_AK&secret-access-key=FAKE_AST_SK",
		"azure://bucket/path?account-name=benign&sas-token=sv=2020-08-04&sig=FAKE_AST_SAS&FAKE_AST_SK",
		"s3://bucket/path?region=us-east-1&new-secret=FAKE_AST_SK&FAKE_AST_AK=unknown",
		"s3://bucket/path?endpoint=https%3A%2F%2FFAKE_AST_USER%3AFAKE_AST_PASS%40host%2F%3Fsig%3DFAKE_AST_SK",
		`s3://bucket/path?sse-kms-context={"a":"x&region=FAKE_AST_SK"}`,
	} {
		t.Run(rawURL, func(t *testing.T) {
			output := ast.RedactURL(rawURL)
			for _, secret := range []string{"FAKE_AST_USER", "FAKE_AST_PASS", "FAKE_AST_AK", "FAKE_AST_SK", "FAKE_AST_SAS"} {
				t.Run(secret, func(t *testing.T) { require.NotContains(t, output, secret) })
			}
		})
	}
	type args struct {
		str string
	}
	tests := []struct {
		args args
		want string
	}{
		{args{""}, ""},
		{args{":"}, ":"},
		{args{"s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path%zz?access-key=FAKE_AST_AK"}, ast.InvalidURLPlaceholder},
		{args{"s3://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?Access_Key=FAKE_AST_AK&other-key=benign"}, "s3://bucket/path?Access_Key=xxxxxx"},
		{args{"azure://FAKE_AST_USER:FAKE_AST_PASS@bucket/path?SAS_Token=FAKE_AST_SAS&account-name=benign"}, "azure://bucket/path?SAS_Token=xxxxxx&account-name=benign"},
		{args{"~/file"}, "~/file"},
		{args{"/data/my files/100%off#name"}, "/data/my files/100%off#name"},
		{args{"s3://bucket/%zz?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D"}, "(invalid URL)"},
		{args{"gs://bucket/file"}, "gs://bucket/file"},
		{args{"gs://bucket/file?storage-class=NEARLINE&predefined-acl=private&unknown=secret"}, "gs://bucket/file?predefined-acl=private&storage-class=NEARLINE"},
		{args{"gcs://bucket/file?storage-class=COLDLINE&predefined-acl=private&credentials-file=secret"}, "gcs://bucket/file?credentials-file=xxxxxx&predefined-acl=private&storage-class=COLDLINE"},
		{args{"GS://user:pass@bucket/file?Credentials_File=first-secret&Credentials_File=second-secret&EndPoint=https%3A%2F%2Fuser%3Apass%40host%2F%3Fsig%3Dsecret#fragment"}, "gs://bucket/file?Credentials_File=xxxxxx&EndPoint=xxxxxx"},
		{args{"gcs://bucket/file?endpoint=first-secret&endpoint=second-secret&storage-class=STANDARD"}, "gcs://bucket/file?endpoint=xxxxxx&storage-class=STANDARD"},
		// Unknown options must not expose arbitrary values.
		{args{"gs://bucket/file?access-key=123"}, "gs://bucket/file"},
		{args{"gs://bucket/file?secret-access-key=123"}, "gs://bucket/file"},
		{args{"gcs://user:pass@bucket/file?credentials-file=secret#fragment"}, "gcs://bucket/file?credentials-file=xxxxxx"},
		{args{"file:///tmp/backup?token=secret#fragment"}, "file:///tmp/backup"},
		{args{"local:///tmp/backup?token=secret#fragment"}, "local:///tmp/backup"},
		{args{"hdfs://user:pass@host/backup?token=secret#fragment"}, "hdfs://host/backup"},
		{args{"noop:///?token=secret#fragment"}, "noop:///"},
		{args{"https://user:pass@host/backup?token=secret#fragment"}, "https://host/backup"},
		{args{"/tmp/backup?token=secret#fragment"}, "/tmp/backup"},
		{args{"gcs://bucket/file?token=secret%zz"}, "gcs://bucket/file"},
		{args{"GCS://bucket/file#fragment"}, "gcs://bucket/file"},
		{args{"gcs://bucket/file?"}, "gcs://bucket/file"},
		{args{"local:///tmp/backup?"}, "local:///tmp/backup"},
		{args{"s3://bucket/file"}, "s3://bucket/file"},
		{args{"s3://bucket/file?other-key=123"}, "s3://bucket/file"},
		{args{"s3://bucket/file?acl=private&force-path-style=true&provider=aws&region=us-east-1&sse=AES256&storage-class=STANDARD"}, "s3://bucket/file?acl=private&force-path-style=true&provider=aws&region=us-east-1&sse=AES256&storage-class=STANDARD"},
		{args{"ks3://bucket/file?region=us-east-1&unknown-key=secret"}, "ks3://bucket/file?region=us-east-1"},
		{args{"oss://bucket/file?provider=alibaba&access-key-typo=secret"}, "oss://bucket/file?provider=alibaba"},
		{args{"azure://container/file?account-name=a&unknown-key=secret"}, "azure://container/file?account-name=a"},
		{args{"azblob://container/file?access-tier=Hot&secret-name&%73ig=secret"}, "azblob://container/file?access-tier=Hot"},
		{args{"S3://bucket/file?Region=us-east-1&Force_Path_Style=true&Region=us-west-2&unknown=secret"}, "s3://bucket/file?Force_Path_Style=true&Region=us-east-1&Region=us-west-2"},
		{args{"s3://bucket/file?region=us-east-1&session-token=secret&session-token=another#fragment-secret"}, "s3://bucket/file?region=us-east-1&session-token=xxxxxx"},
		{args{"s3://bucket/file?sse-kms-context=%7B%22tenant%22%3A%22context-value%22%7D"}, "s3://bucket/file?sse-kms-context=xxxxxx"},
		// Split JSON contexts drop the whole query, even if the tail matches an allowed key.
		{args{`s3://bucket/file?sse-kms-context={"tenant":"#context-value"}`}, "s3://bucket/file"},
		{args{`s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"a&private-context-value"}`}, "s3://bucket/file"},
		{args{`s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"x&y"}`}, "s3://bucket/file"},
		{args{`s3://bucket/file?sse-kms-context={"a":"x&region=private-context-value"}`}, "s3://bucket/file"},
		{args{`ks3://bucket/file?sse-kms-context={"a":"x&region=private-context-value"}`}, "ks3://bucket/file"},
		{args{`oss://bucket/file?SSE_KMS_CONTEXT={"a":"x&provider=private-context-value"}`}, "oss://bucket/file"},
		// Malformed query encoding still drops the whole query.
		{args{`s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"a;x&private-context-value"}`}, "s3://bucket/file"},
		{args{`s3://bucket/file?sse=aws:kms&sse-kms-context={"tenant":"a%zz&private-context-value"}`}, "s3://bucket/file"},
		{args{"s3://bucket/file?SSE_KMS_CONTEXT=%7B%7D&SSE_KMS_CONTEXT=%7B%22a%22%3A%22b%22%7D"}, "s3://bucket/file?SSE_KMS_CONTEXT=xxxxxx"},
		{args{`s3://bucket/file?sse-kms-context=%7B%7D&sse-kms-context={"a":"x&region=private-context-value"}`}, "s3://bucket/file"},
		{args{`s3://bucket/file?sse-kms-context={"a":"x&region=private-context-value"}&sse-kms-context=%7B%7D`}, "s3://bucket/file"},
		{args{`s3://bucket/file?sse-kms-context=%7B%7D&SSE_KMS_CONTEXT={"a":"x&region=private-context-value"}`}, "s3://bucket/file"},
		{args{"s3://bucket/file?sse-kms-context=%7B%22a%22%3A%22x%26region%3Dprivate-context-value%22%7D&region=us-east-1"}, "s3://bucket/file?region=us-east-1&sse-kms-context=xxxxxx"},
		{args{"s3://bucket/file?access-key=123"}, "s3://bucket/file?access-key=xxxxxx"},
		{args{"s3://bucket/file?secret-access-key=123"}, "s3://bucket/file?secret-access-key=xxxxxx"},
		{args{"s3://bucket/file?external-id=tenant-123&role-arn=role&profile=default"}, "s3://bucket/file?external-id=tenant-123&profile=default&role-arn=role"},
		{args{"ks3://bucket/file?access-key=123"}, "ks3://bucket/file?access-key=xxxxxx"},
		{args{"ks3://bucket/file?secret-access-key=123"}, "ks3://bucket/file?secret-access-key=xxxxxx"},
		{args{"tos://bucket/file?region=cn-beijing&session-token=fake"}, "tos://bucket/file?region=cn-beijing&session-token=xxxxxx"},
		{args{"oss://bucket/file?access-key=123"}, "oss://bucket/file?access-key=xxxxxx"},
		{args{"oss://bucket/file?secret-access-key=123"}, "oss://bucket/file?secret-access-key=xxxxxx"},
		// underline
		{args{"s3://bucket/file?access_key=123"}, "s3://bucket/file?access_key=xxxxxx"},
		{args{"s3://bucket/file?secret_access_key=123"}, "s3://bucket/file?secret_access_key=xxxxxx"},
		{args{"azure://bucket/file?sas-token=123"}, "azure://bucket/file?sas-token=xxxxxx"},
		{args{"azure://c/p?account-name=a&sas-token=sv=2020-08-04&ss=b&sig=SECRETSIG"}, "azure://c/p?account-name=a&sas-token=xxxxxx"},
		{args{"azblob://c/p?account-name=a&sas-token=sv=2020-08-04&ss=b&sig=SECRETSIG"}, "azblob://c/p?account-name=a&sas-token=xxxxxx"},
		{args{"azblob://container/file?sas-token=123"}, "azblob://container/file?sas-token=xxxxxx"},
		{args{"azure://container/file?account-name=test&sas_token=123"}, "azure://container/file?account-name=test&sas_token=xxxxxx"},
		{args{"azure://container/file?account-name=test&account-key=123"}, "azure://container/file?account-key=xxxxxx&account-name=test"},
		{args{"azure://container/file?access-tier=Hot&account-name=test&encryption-scope=scope"}, "azure://container/file?access-tier=Hot&account-name=test&encryption-scope=scope"},
		{args{"azblob://container/file?encryption-key=123"}, "azblob://container/file?encryption-key=xxxxxx"},
		{args{"azure://container/file?account_key=123&encryption_key=456"}, "azure://container/file?account_key=xxxxxx&encryption_key=xxxxxx"},
		{args{"azure://container/file?account-name=acct&endpoint=https%3A%2F%2Facct.blob.core.windows.net%2F%3Fsv%3D2023-11-03%26sig%3Dsecret&sas-token=token"}, "azure://container/file?account-name=acct&endpoint=xxxxxx&sas-token=xxxxxx"},
		{args{"azblob://container/file?EndPoint=https%3A%2F%2Facct.blob.core.windows.net%2F%3Fsig%3Dsecret&access-tier=Hot"}, "azblob://container/file?EndPoint=xxxxxx&access-tier=Hot"},
		{args{"azure://container/file?endpoint=https%3A%2F%2Facct.blob.core.windows.net"}, "azure://container/file?endpoint=xxxxxx"},
		{args{"azure://container/file?endpoint=https%3A%2F%2Facct.blob.core.windows.net%2F%25zz%3Fsig%3Dsecret"}, "azure://container/file?endpoint=xxxxxx"},
		{args{"azblob://container/file?endpoint=first-secret&endpoint=second-secret"}, "azblob://container/file?endpoint=xxxxxx"},
		{args{"s3://bucket/file?endpoint=https%3A%2F%2Fs3.example.com"}, "s3://bucket/file?endpoint=xxxxxx"},
		{args{"ks3://bucket/file?endpoint=https%3A%2F%2Fuser%3Apass%40host%2F%3Fsig%3Dsecret"}, "ks3://bucket/file?endpoint=xxxxxx"},
		{args{"oss://bucket/file?EndPoint=first-secret&EndPoint=second-secret"}, "oss://bucket/file?EndPoint=xxxxxx"},
		{args{"s3://user:pass@b/p?region=r"}, "s3://b/p?region=r"},
		{args{"gs://user:pass@bucket/file"}, "gs://bucket/file"},
	}
	for _, tt := range tests {
		t.Run(tt.args.str, func(t *testing.T) {
			got := ast.RedactURL(tt.args.str)
			if got != tt.want {
				t.Errorf("RedactURL() got = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestAddQueryWatchStmtRestore(t *testing.T) {
	testCases := []NodeRestoreTestCase{
		{
			"QUERY WATCH ADD ACTION KILL SQL TEXT EXACT TO 'select * from test.t2'",
			"QUERY WATCH ADD ACTION = KILL SQL TEXT EXACT TO _UTF8MB4'select * from test.t2'",
		},
		{
			"QUERY WATCH ADD RESOURCE GROUP rg1 SQL TEXT SIMILAR TO 'select * from test.t2'",
			"QUERY WATCH ADD RESOURCE GROUP `rg1` SQL TEXT SIMILAR TO _UTF8MB4'select * from test.t2'",
		},
		{
			"QUERY WATCH ADD RESOURCE GROUP rg1 ACTION COOLDOWN PLAN DIGEST 'd08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57'",
			"QUERY WATCH ADD RESOURCE GROUP `rg1` ACTION = COOLDOWN PLAN DIGEST _UTF8MB4'd08bc323a934c39dc41948b0a073725be3398479b6fa4f6dd1db2a9b115f7f57'",
		},
		{
			"QUERY WATCH ADD ACTION SWITCH_GROUP(rg1) SQL TEXT EXACT TO 'select * from test.t1'",
			"QUERY WATCH ADD ACTION = SWITCH_GROUP(`rg1`) SQL TEXT EXACT TO _UTF8MB4'select * from test.t1'",
		},
	}
	extractNodeFunc := func(node ast.Node) ast.Node {
		return node.(*ast.AddQueryWatchStmt)
	}
	runNodeRestoreTest(t, testCases, "%s", extractNodeFunc)
}

func TestRedactTrafficStmt(t *testing.T) {
	testCases := []struct {
		input   string
		secured string
	}{
		{
			input:   "traffic capture to 's3://bucket/prefix?access-key=abcdefghi&secret-access-key=123&force-path-style=true' duration='1m'",
			secured: "TRAFFIC CAPTURE TO 's3://bucket/prefix?access-key=xxxxxx&force-path-style=true&secret-access-key=xxxxxx' DURATION = '1m'",
		},
		{
			input:   "traffic replay from 's3://bucket/prefix?access-key=abcdefghi&secret-access-key=123&force-path-style=true' user='root' password='123456'",
			secured: "TRAFFIC REPLAY FROM 's3://bucket/prefix?access-key=xxxxxx&force-path-style=true&secret-access-key=xxxxxx' USER = 'root' PASSWORD = 'xxxxxx'",
		},
	}

	p := parser.New()
	for _, tc := range testCases {
		node, err := p.ParseOneStmt(tc.input, "", "")
		require.NoError(t, err, tc.input)
		n, ok := node.(ast.SensitiveStmtNode)
		require.True(t, ok, tc.input)
		require.Equal(t, tc.secured, n.SecureText(), tc.input)
	}
}

func TestSetStmtSecureTextRedactsEmbeddingAPIKeys(t *testing.T) {
	p := parser.New()
	for _, name := range []string{
		"tidb_exp_embed_jina_ai_api_key",
		"tidb_exp_embed_openai_api_key",
		"tidb_exp_embed_cohere_api_key",
		"tidb_exp_embed_huggingface_api_key",
		"tidb_exp_embed_nvidia_nim_api_key",
		"tidb_exp_embed_gemini_api_key",
	} {
		input := fmt.Sprintf("SET @@GLOBAL.%s = 'secret-api-key'", name)
		node, err := p.ParseOneStmt(input, "", "")
		require.NoError(t, err, input)
		stmt, ok := node.(*ast.SetStmt)
		require.True(t, ok, input)
		require.Equal(t, fmt.Sprintf("SET @@GLOBAL.`%s`='******'", name), stmt.SecureText(), input)
	}

	// A similarly named user variable is not a system API-key configuration.
	node, err := p.ParseOneStmt("SET @tidb_exp_embed_openai_api_key = 'ordinary-user-value'", "", "")
	require.NoError(t, err)
	stmt := node.(*ast.SetStmt)
	require.Contains(t, stmt.SecureText(), "ordinary-user-value")
	require.NotContains(t, stmt.SecureText(), "******")

	// A system variable that merely shares the old prefix/suffix pattern must
	// not be redacted unless it is one of the explicitly supported API-key variables.
	node, err = p.ParseOneStmt("SET @@GLOBAL.tidb_exp_embed_future_api_key = 'ordinary-system-value'", "", "")
	require.NoError(t, err)
	stmt = node.(*ast.SetStmt)
	require.Contains(t, stmt.SecureText(), "ordinary-system-value")
	require.NotContains(t, stmt.SecureText(), "******")
}

func TestSetPwdStmtSecureText(t *testing.T) {
	// Direct construction: SetPwdStmt.User can be nil (current-user form),
	// matching what Restore handles. SecureText must not leak "<nil>".
	cases := []struct {
		name string
		stmt *ast.SetPwdStmt
		want string
	}{
		{
			name: "nil user",
			stmt: &ast.SetPwdStmt{Password: "x"},
			want: "set password",
		},
		{
			name: "nil user with retain",
			stmt: &ast.SetPwdStmt{Password: "x", RetainCurrentPassword: true},
			want: "set password RETAIN CURRENT PASSWORD",
		},
		{
			name: "named user",
			stmt: &ast.SetPwdStmt{
				User:     &auth.UserIdentity{Username: "u", Hostname: "%"},
				Password: "x",
			},
			want: "set password for user u@%",
		},
		{
			name: "named user with retain",
			stmt: &ast.SetPwdStmt{
				User:                  &auth.UserIdentity{Username: "u", Hostname: "%"},
				Password:              "x",
				RetainCurrentPassword: true,
			},
			want: "set password for user u@% RETAIN CURRENT PASSWORD",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, c.stmt.SecureText())
		})
	}
}

func TestCompareMaterializedViewStmtIsStmtNode(t *testing.T) {
	_, ok := any(&ast.CompareMaterializedViewStmt{}).(ast.StmtNode)
	require.True(t, ok)
}

func TestCompareMaterializedViewStmtRestore(t *testing.T) {
	stmt := &ast.CompareMaterializedViewStmt{
		ViewName: &ast.TableName{
			Schema: ast.NewCIStr("test"),
			Name:   ast.NewCIStr("mv"),
		},
		AsOf: &ast.AsOfClause{
			TsExpr: ast.NewValueExpr("2026-05-21 10:00:00", mysql.DefaultCharset, mysql.DefaultCollationName),
		},
		OutputTable: &ast.TableName{
			Schema: ast.NewCIStr("test"),
			Name:   ast.NewCIStr("mv_diff"),
		},
	}

	var sb strings.Builder
	rctx := format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)
	require.NoError(t, stmt.Restore(rctx))
	require.Equal(t, "COMPARE MATERIALIZED VIEW `test`.`mv` AS OF TIMESTAMP _UTF8MB4'2026-05-21 10:00:00' OUTPUT INTO TABLE `test`.`mv_diff`", sb.String())
}

func TestCloudStorageURIVariableAssignmentRestore(t *testing.T) {
	p := parser.New()
	for _, tc := range []struct {
		sql    string
		expect string
	}{
		{
			sql:    "SET GLOBAL tidb_cloud_storage_uri = CONCAT('noop', '://')",
			expect: "SET @@GLOBAL.`tidb_cloud_storage_uri`=CONCAT(_UTF8MB4'noop', _UTF8MB4'://')",
		},
		{
			sql:    "SET GLOBAL tidb_cloud_storage_uri = 'noop://'",
			expect: "SET @@GLOBAL.`tidb_cloud_storage_uri`='noop:'",
		},
		{
			sql:    "SET GLOBAL tidb_cloud_storage_uri = 's3://user:secret@bucket/path?access-key=ak&secret-access-key=sk'",
			expect: "SET @@GLOBAL.`tidb_cloud_storage_uri`='s3://bucket/path?access-key=xxxxxx&secret-access-key=xxxxxx'",
		},
	} {
		stmt, err := p.ParseOneStmt(tc.sql, "", "")
		require.NoError(t, err)
		var sb strings.Builder
		require.NoError(t, stmt.Restore(format.NewRestoreCtx(format.DefaultRestoreFlags, &sb)))
		require.Equal(t, tc.expect, sb.String())
	}
}
