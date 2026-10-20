//go:build fusion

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

package core_test

import (
	"testing"

	"github.com/pingcap/tidb/pkg/bindinfo"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/util/hint"
	"github.com/stretchr/testify/require"
)

func TestUltraRejectBulkDML(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table bulk_src (id int primary key, a int)")
	tk.MustExec("insert into bulk_src values (1,10),(2,20),(3,20)")
	tk.MustExec("create table bulk_dst like bulk_src")
	tk.MustExec("set tidb_dml_type=standard")
	checkUnchanged := func() {
		tk.MustQuery("select @@tidb_dml_type").Check(testkit.Rows("standard"))
		require.False(t, tk.Session().GetSessionVars().BulkDMLEnabled)
		tk.MustQuery("select count(*) from bulk_dst").Check(testkit.Rows("0"))
		tk.MustQuery("select count(*),sum(a) from bulk_src").Check(testkit.Rows("3 50"))
	}
	tk.MustGetErrMsg("set session tidb_dml_type='bulk'", "[variable:8047]variable 'tidb_dml_type' does not yet support value: bulk")
	checkUnchanged()
	for _, sql := range []string{
		"set @@tidb_dml_type='BuLk'",
		"insert /*+ SET_VAR(tidb_dml_type=bulk) */ into bulk_dst select * from bulk_src",
		"update /*+ SET_VAR(tidb_dml_type=bulk) */ bulk_src set a=a+1",
		"delete /*+ SET_VAR(tidb_dml_type=bulk) */ from bulk_src",
		"select /*+ SET_VAR(tidb_dml_type=bulk) */ * from bulk_src",
		"explain insert /*+ SET_VAR(tidb_dml_type=bulk) */ into bulk_dst select * from bulk_src",
	} {
		tk.MustGetErrCode(sql, errno.ErrUnsupportedValueForVar)
		checkUnchanged()
	}
	// Repeated prepared executions must not bypass the rejection through a cached plan.
	tk.MustExec("prepare bulk_stmt from 'insert /*+ SET_VAR(tidb_dml_type=bulk) */ into bulk_dst select * from bulk_src'")
	for range 2 {
		tk.MustGetErrCode("execute bulk_stmt", errno.ErrUnsupportedValueForVar)
		checkUnchanged()
	}
	tk.MustExec("deallocate prepare bulk_stmt")

	// Other variables applied before the failing hint must be restored as well.
	tk.MustExec("set max_execution_time=1234")
	tk.MustGetErrCode("insert /*+ SET_VAR(max_execution_time=2000) SET_VAR(tidb_dml_type=bulk) */ into bulk_dst select * from bulk_src", errno.ErrUnsupportedValueForVar)
	tk.MustQuery("select @@max_execution_time").Check(testkit.Rows("1234"))
	checkUnchanged()

	tk.MustExec("insert /*+ SET_VAR(tidb_dml_type=standard) */ into bulk_dst select * from bulk_src")
	tk.MustQuery("select count(*),sum(a) from bulk_dst").Check(testkit.Rows("3 50"))
	tk.MustExec("update bulk_dst set a=a+1 where id=1")
	tk.MustQuery("select a from bulk_dst where id=1").Check(testkit.Rows("11"))

	// A rejected setting must not change an already active standard transaction.
	tk.MustExec("begin")
	tk.MustGetErrCode("set tidb_dml_type=bulk", errno.ErrUnsupportedValueForVar)
	require.False(t, tk.Session().GetSessionVars().BulkDMLEnabled)
	tk.MustExec("update bulk_dst set a=12 where id=1")
	tk.MustExec("rollback")
	tk.MustQuery("select a from bulk_dst where id=1").Check(testkit.Rows("11"))
}

func TestUltraRejectBulkDMLBinding(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	// Use a scan: point plans bypass SQL bindings in the existing optimizer.
	tk.MustExec("create table bulk_binding (id int, a int)")
	tk.MustExec("insert into bulk_binding values (1,10)")
	tk.MustExec("set tidb_dml_type=standard")
	tk.MustGetErrCode("create session binding for update bulk_binding set a=20 where id=1 using update /*+ SET_VAR(tidb_dml_type=bulk) */ bulk_binding set a=20 where id=1", errno.ErrUnsupportedValueForVar)

	// A binding loaded from an earlier release must not bypass the SQL gate.
	originalSQL, sqlDigest := parser.NormalizeDigestForBinding("update test.bulk_binding set a=20 where id=1")
	handle := tk.Session().Value(bindinfo.SessionBindInfoKeyType).(bindinfo.SessionBindingHandle)
	bindSQL := "update /*+ SET_VAR(tidb_dml_type=bulk) */ test.bulk_binding set a=20 where id=1"
	hints, stmt, _, err := hint.ParseHintsSet(parser.New(), bindSQL, "utf8mb4", "utf8mb4_bin", "test")
	require.NoError(t, err)
	hintID, err := hints.Restore()
	require.NoError(t, err)
	require.NoError(t, handle.CreateSessionBinding(tk.Session(), []*bindinfo.Binding{{
		OriginalSQL: originalSQL,
		SQLDigest:   sqlDigest.String(),
		BindSQL:     bindSQL,
		Hint:        hints,
		ID:          hintID,
		TableNames:  bindinfo.CollectTableNames(stmt),
		Db:          "test",
		Status:      bindinfo.Enabled,
		Charset:     "utf8mb4",
		Collation:   "utf8mb4_bin",
	}}))
	_, matched, _ := bindinfo.MatchSQLBinding(tk.Session(), stmt)
	require.True(t, matched)
	tk.MustGetErrCode("update bulk_binding set a=20 where id=1", errno.ErrUnsupportedValueForVar)
	tk.MustExec("prepare bound_stmt from 'update bulk_binding set a=20 where id=1'")
	for range 2 {
		tk.MustGetErrCode("execute bound_stmt", errno.ErrUnsupportedValueForVar)
	}
	tk.MustQuery("select a from bulk_binding").Check(testkit.Rows("10"))
	tk.MustQuery("select @@tidb_dml_type").Check(testkit.Rows("standard"))
	require.False(t, tk.Session().GetSessionVars().BulkDMLEnabled)

	// Failing to apply the binding must not leave its hints in a prepared AST.
	tk.MustExec("drop session binding for update bulk_binding set a=20 where id=1")
	tk.MustExec("execute bound_stmt")
	tk.MustQuery("select a from bulk_binding").Check(testkit.Rows("20"))
	tk.MustExec("deallocate prepare bound_stmt")
}
