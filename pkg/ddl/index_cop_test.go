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

package ddl_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/ddl/copr"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func TestAddIndexFetchRowsFromCoprocessor(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	testFetchRows := func(db, tb, idx string) ([]kv.Handle, [][]types.Datum) {
		tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr(db), ast.NewCIStr(tb))
		require.NoError(t, err)
		tblInfo := tbl.Meta()
		idxInfo := tblInfo.FindIndexByName(idx)

		sctx := tk.Session()
		copCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(sctx), tblInfo, []*model.IndexInfo{idxInfo}, "")
		require.NoError(t, err)
		require.IsType(t, copCtx, &copr.CopContextSingleIndex{})
		startKey := tbl.RecordPrefix()
		endKey := startKey.PrefixNext()
		txn, err := store.Begin()
		require.NoError(t, err)
		copChunk, err := FetchChunk4Test(copCtx, tbl.(table.PhysicalTable), startKey, endKey, store, 10)
		require.NoError(t, err)
		require.NoError(t, txn.Rollback())

		iter := chunk.NewIterator4Chunk(copChunk)
		handles := make([]kv.Handle, 0, copChunk.NumRows())
		values := make([][]types.Datum, 0, copChunk.NumRows())
		handleDataBuf := make([]types.Datum, len(copCtx.GetBase().HandleOutputOffsets))
		idxDataBuf := make([]types.Datum, len(idxInfo.Columns))

		for row := iter.Begin(); row != iter.End(); row = iter.Next() {
			handle, idxDatum, err := ConvertRowToHandleAndIndexDatum(tk.Session().GetExprCtx().GetEvalCtx(), handleDataBuf, idxDataBuf, row, copCtx, idxInfo.ID)
			require.NoError(t, err)
			handles = append(handles, handle)
			copiedIdxDatum := make([]types.Datum, len(idxDatum))
			copy(copiedIdxDatum, idxDatum)
			values = append(values, copiedIdxDatum)
		}
		return handles, values
	}

	// Test nonclustered primary key table.
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a bigint, b int, index idx (b));")
	for i := range 8 {
		tk.MustExec("insert into t values (?, ?)", i, i)
	}
	hds, vals := testFetchRows("test", "t", "idx")
	require.Len(t, hds, 8)
	for i := range 8 {
		require.Equal(t, hds[i].IntValue(), int64(i+1))
		require.Len(t, vals[i], 1)
		require.Equal(t, vals[i][0].GetInt64(), int64(i))
	}

	// Test clustered primary key table(pk_is_handle).
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a bigint primary key, b int, index idx (b));")
	for i := range 8 {
		tk.MustExec("insert into t values (?, ?)", i, i)
	}
	hds, vals = testFetchRows("test", "t", "idx")
	require.Len(t, hds, 8)
	for i := range 8 {
		require.Equal(t, hds[i].IntValue(), int64(i))
		require.Len(t, vals[i], 1)
		require.Equal(t, vals[i][0].GetInt64(), int64(i))
	}

	// Test clustered primary key table(common_handle).
	tk.MustExec("drop table if exists t;")
	tk.MustExec("create table t (a varchar(10), b int, c char(10), primary key (a, c) clustered, index idx (b));")
	for i := range 8 {
		tk.MustExec("insert into t values (?, ?, ?)", strconv.Itoa(i), i, strconv.Itoa(i))
	}
	hds, vals = testFetchRows("test", "t", "idx")
	require.Len(t, hds, 8)
	for i := range 8 {
		require.Equal(t, hds[i].String(), fmt.Sprintf("{%d, %d}", i, i))
		require.Len(t, vals[i], 1)
		require.Equal(t, vals[i][0].GetInt64(), int64(i))
	}
}

func TestAddIndexJSONExtractProjectionPushdown(t *testing.T) {
	store, dom := testkit.CreateMockStoreAndDomain(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustExec("create table t (id bigint primary key, j json)")
	tk.MustExec(`insert into t values
		(1, '{"tags": [10, 20, 20], "name": "alice", "payload": "very-large-unused-payload-1"}'),
		(2, '{"tags": [], "name": "bob", "payload": "very-large-unused-payload-2"}'),
		(3, '{"name": "carol", "payload": "very-large-unused-payload-3"}'),
		(4, null)`)

	// Add an MV index and a JSON expression index, then verify ADMIN CHECK TABLE.
	tk.MustExec("alter table t add index idx_mv ((cast(j->'$.tags' as signed array)))")
	tk.MustExec("alter table t add index idx_name ((cast(j->>'$.name' as char(32))))")
	tk.MustExec("admin check table t")

	// Verify the coprocessor scan pushed JSON_EXTRACT in Projection and pruned
	// raw column `j` so the returned chunk contains [id, _V$_0, json_extract(j, '$.tags')].
	tbl, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	tblInfo := tbl.Meta()
	mvIdx := tblInfo.FindIndexByName("idx_mv")
	require.NotNil(t, mvIdx)

	copCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tblInfo, []*model.IndexInfo{mvIdx}, "")
	require.NoError(t, err)
	require.Len(t, copCtx.GetBase().ScanColumnInfos, 3)
	require.Len(t, copCtx.GetBase().ProjectionPBExprs, 3)

	startKey := tbl.RecordPrefix()
	endKey := startKey.PrefixNext()
	copChunk, err := FetchChunk4Test(copCtx, tbl.(table.PhysicalTable), startKey, endKey, store, 10)
	require.NoError(t, err)
	require.Equal(t, 4, copChunk.NumRows())

	// Column 1 is the virtual generated column filled by FillVirtualColumnValue.
	require.Equal(t, "[10, 20, 20]", copChunk.GetRow(0).GetJSON(1).String())
	require.Equal(t, "[]", copChunk.GetRow(1).GetJSON(1).String())
	require.True(t, copChunk.GetRow(2).IsNull(1))
	require.True(t, copChunk.GetRow(3).IsNull(1))

	// Column 2 is the projected JSON_EXTRACT(j, '$.tags'), NOT the full doc.
	require.Equal(t, "[10, 20, 20]", copChunk.GetRow(0).GetJSON(2).String())
	require.Equal(t, "[]", copChunk.GetRow(1).GetJSON(2).String())
	require.True(t, copChunk.GetRow(2).IsNull(2))
	require.True(t, copChunk.GetRow(3).IsNull(2))

	// Distinct extractions use the same table scan as a backfill without projection.
	nameIdx := tblInfo.FindIndexByName("idx_name")
	require.NotNil(t, nameIdx)
	multiCopCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tblInfo, []*model.IndexInfo{mvIdx, nameIdx}, "")
	require.NoError(t, err)
	require.Len(t, multiCopCtx.GetBase().ScanColumnInfos, 4) // id, j, _v_mv, _v_name
	require.Empty(t, multiCopCtx.GetBase().ProjectionPBExprs)

	// Verify JSON_LENGTH(j) also pushes down via ProjectionBenefitsFromPushedDown.
	tk.MustExec("alter table t add index idx_len ((json_length(j)))")
	tk.MustExec("admin check table t")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	lenIdx := tbl.Meta().FindIndexByName("idx_len")
	require.NotNil(t, lenIdx)
	lenCopCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{lenIdx}, "")
	require.NoError(t, err)
	require.NotEmpty(t, lenCopCtx.GetBase().ProjectionPBExprs)

	// Verify partial index condition referencing raw JSON cannot prune `j` and skips pushdown.
	tk.MustExec("create table t_partial (id bigint primary key, j json, index idx_partial ((cast(j->'$.tags' as signed array))) where j is not null)")
	tblPartial, err := dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_partial"))
	require.NoError(t, err)
	partialIdx := tblPartial.Meta().FindIndexByName("idx_partial")
	require.NotNil(t, partialIdx)
	partialCopCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tblPartial.Meta(), []*model.IndexInfo{partialIdx}, "")
	require.NoError(t, err)
	require.Nil(t, partialCopCtx.GetBase().ProjectionPBExprs)

	// Verify invalid JSON path inside an unselected CASE branch skips pushdown
	// instead of raising a path-parse error during backfill.
	tk.MustExec("alter table t add index idx_case_invalid ((cast(case when id < 0 then json_extract(j, '$[') else null end as char(32))))")
	tk.MustExec("admin check table t")
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	invalidPathIdx := tbl.Meta().FindIndexByName("idx_case_invalid")
	require.NotNil(t, invalidPathIdx)
	invalidPathCopCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{invalidPathIdx}, "")
	require.NoError(t, err)
	require.Nil(t, invalidPathCopCtx.GetBase().ProjectionPBExprs)

	tk.MustExec("alter table t drop index idx_mv, drop index idx_name, drop index idx_len, drop index idx_case_invalid")
	tk.MustExec("alter table t add index idx_mv ((cast(j->'$.tags' as signed array))), add index idx_name ((cast(j->>'$.name' as char(32))))")
	tk.MustExec("admin check table t")

	tk.MustExec(`create table t_proj (id int primary key, j json, patch json, fallback_path varchar(32),
		g_patched mediumtext as (json_extract(json_merge_patch(j, patch), '$.payload')),
		g_parent mediumtext as (json_extract(j, '$.payload')),
		g_child mediumtext as (json_unquote(json_extract(j, '$."payload".payload'))),
		g_same mediumtext as (json_extract(j, '$.payload')),
		g_recursive mediumtext as (json_extract(j, '$**.payload')),
		g_nested mediumtext as (json_extract(json_extract(j, '$**.payload'), '$')),
		g_if int as (json_length(if(id < 0, json_extract(j, '$['), j))),
		g_case int as (json_length(case when id < 0 then json_extract(j, '$[') else j end)),
		g_ifnull int as (json_length(ifnull(j, json_extract(j, fallback_path)))),
		g_coalesce int as (json_length(coalesce(j, json_extract(j, fallback_path)))),
		g_quoted mediumtext as (json_extract(j, '$."a**b"')),
		g_multi mediumtext as (json_extract(j, '$', '$.payload')),
		g_unquote mediumtext as (json_unquote(json_extract(j, '$', '$.payload'))),
		g_len int as (json_length(json_extract(j, '$', '$.payload'))))`)
	tk.MustExec("insert into t_proj (id, fallback_path, patch, j) values (1, '$[', json_object('updated', 1), json_object('payload', json_object('payload', repeat('x', 65536)), 'a**b', 'small'))")
	tk.MustExec(`alter table t_proj add index idx_recursive(g_recursive(20)), add index idx_quoted(g_quoted(20)),
		add index idx_patched(g_patched(20)), add index idx_parent(g_parent(20)), add index idx_child(g_child(20)), add index idx_same(g_same(10)),
		add index idx_nested(g_nested(20)), add index idx_if(g_if), add index idx_case(g_case),
		add index idx_ifnull(g_ifnull), add index idx_coalesce(g_coalesce),
		add index idx_multi(g_multi(20)), add index idx_unquote(g_unquote(20)), add index idx_len(g_len)`)
	tbl, err = dom.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t_proj"))
	require.NoError(t, err)
	for _, name := range []string{"idx_recursive", "idx_nested", "idx_if", "idx_case", "idx_ifnull", "idx_coalesce", "idx_quoted", "idx_multi", "idx_unquote", "idx_len"} {
		t.Run(name, func(t *testing.T) {
			idx := tbl.Meta().FindIndexByName(name)
			require.NotNil(t, idx, name)
			copCtx, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{idx}, "")
			require.NoError(t, err, name)
			require.Equal(t, name == "idx_len" || name == "idx_quoted", len(copCtx.GetBase().ProjectionPBExprs) > 0, name)
		})
	}
	parent := tbl.Meta().FindIndexByName("idx_parent")
	child := tbl.Meta().FindIndexByName("idx_child")
	pair, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{parent, child}, "")
	require.NoError(t, err)
	require.Empty(t, pair.GetBase().ProjectionPBExprs)

	same := tbl.Meta().FindIndexByName("idx_same")
	shared, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{parent, same}, "")
	require.NoError(t, err)
	require.Len(t, shared.GetBase().ProjectionPBExprs, 4) // id, g_parent, g_same, shared extraction
	patched := tbl.Meta().FindIndexByName("idx_patched")
	patchOnly, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{patched}, "")
	require.NoError(t, err)
	require.NotEmpty(t, patchOnly.GetBase().ProjectionPBExprs)

	// idx_case needs j on TiDB, so projecting g_patched would transfer its payload twice.
	local := tbl.Meta().FindIndexByName("idx_case")
	withLocal, err := ddl.NewReorgCopContext(ddl.NewDDLReorgMeta(tk.Session()), tbl.Meta(), []*model.IndexInfo{patched, local}, "")
	require.NoError(t, err)
	require.Empty(t, withLocal.GetBase().ProjectionPBExprs)
	tk.MustExec("admin check table t_proj")
}
