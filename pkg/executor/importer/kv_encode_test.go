// Copyright 2025 PingCAP, Inc.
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

package importer_test

import (
	"context"
	"testing"

	"github.com/pingcap/tidb/pkg/ddl"
	"github.com/pingcap/tidb/pkg/executor/importer"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	lightningkv "github.com/pingcap/tidb/pkg/lightning/backend/kv"
	"github.com/pingcap/tidb/pkg/lightning/common"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/autoid"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/sessionctx/vardef"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	utilmock "github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestKVEncoderForDupResolve(t *testing.T) {
	table := newKVEncoderTestTable(t, "create table t(a bigint primary key nonclustered) SHARD_ROW_ID_BITS = 6")

	doTestFn := func(t *testing.T, useIdentityAutoRowID bool, checkerFn func(handleVal int64)) {
		encodeCfg := &encode.EncodingConfig{
			Table:                table,
			UseIdentityAutoRowID: useIdentityAutoRowID,
		}
		controller := &importer.LoadDataController{
			ASTArgs: &importer.ASTArgs{},
			Plan:    &importer.Plan{},
			Table:   table,
		}
		encoder, err := importer.NewTableKVEncoderForDupResolve(encodeCfg, controller)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, encoder.Close()) })
		for range 10 {
			pairs, err := encoder.Encode([]types.Datum{types.NewDatum(1)}, 1)
			require.NoError(t, err)
			require.Len(t, pairs.Pairs, 2)
			var metRecordKey bool
			for _, pair := range pairs.Pairs {
				if !tablecodec.IsRecordKey(pair.Key) {
					continue
				}
				metRecordKey = true
				handle, err := tablecodec.DecodeRowKey(pair.Key)
				require.NoError(t, err)
				checkerFn(handle.IntValue())
			}
			require.True(t, metRecordKey)
		}
	}

	t.Run("identity auto row id", func(t *testing.T) {
		doTestFn(t, true, func(handleVal int64) {
			require.EqualValues(t, 1, handleVal)
		})
	})

	t.Run("without identity auto row id", func(t *testing.T) {
		// we loop 10 times, at least one should have shard bit larger than 1
		var handleLargerThanOneCount int
		doTestFn(t, false, func(handleVal int64) {
			if handleVal > 1 {
				handleLargerThanOneCount++
			}
		})
		require.Greater(t, handleLargerThanOneCount, 1)
	})
}

func newKVEncoderTestTable(t testing.TB, createSQL string) table.Table {
	t.Helper()

	stmt, err := parser.New().ParseOneStmt(createSQL, "", "")
	require.NoError(t, err)
	sctx := utilmock.NewContext()
	tblInfo, err := ddl.BuildTableInfoFromAST(ddl.NewMetaBuildContextWithSctx(sctx), stmt.(*ast.CreateTableStmt))
	require.NoError(t, err)
	tblInfo.ID = 1
	tblInfo.State = model.StatePublic
	if tblInfo.Partition != nil {
		tblInfo.Partition.DDLState = model.StatePublic
		for i := range tblInfo.Partition.Definitions {
			tblInfo.Partition.Definitions[i].ID = 2 + int64(i)
		}
	}
	tbl, err := tables.TableFromMeta(lightningkv.NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)
	return tbl
}

func TestKVEncoderCastErrorMessage(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(c1 tinyint)")

	do, err := session.GetDomain(store)
	require.NoError(t, err)
	table, err := do.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)

	encodeCfg := &encode.EncodingConfig{
		Table:  table,
		Logger: log.L(),
		SessionOptions: encode.SessionOptions{
			SQLMode:   mysql.ModeStrictAllTables,
			Timestamp: 1234567890,
		},
	}
	controller := &importer.LoadDataController{
		ASTArgs: &importer.ASTArgs{},
		Plan:    &importer.Plan{},
		Table:   table,
	}
	encoder, err := importer.NewTableKVEncoderForDupResolve(encodeCfg, controller)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, encoder.Close()) })

	_, err = encoder.Encode([]types.Datum{types.NewIntDatum(10000000)}, 1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "[Import:ErrCastValue]Value conversion failed for column 'c1'. Expected type: tinyint(4), received value: 10000000. Reason: [types:1690]constant 10000000 overflows tinyint")
}

func TestKVEncoderCastEnumErrorMessage(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(c1 enum('a','b'))")

	do, err := session.GetDomain(store)
	require.NoError(t, err)
	table, err := do.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)

	encodeCfg := &encode.EncodingConfig{
		Table:  table,
		Logger: log.L(),
		SessionOptions: encode.SessionOptions{
			SQLMode:   mysql.ModeStrictAllTables,
			Timestamp: 1234567890,
		},
	}
	controller := &importer.LoadDataController{
		ASTArgs: &importer.ASTArgs{},
		Plan:    &importer.Plan{},
		Table:   table,
	}
	encoder, err := importer.NewTableKVEncoderForDupResolve(encodeCfg, controller)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, encoder.Close()) })

	_, err = encoder.Encode([]types.Datum{types.NewStringDatum("c")}, 1)
	require.Error(t, err)
	require.Contains(t, err.Error(), "[Import:ErrCastValue]Value conversion failed for column 'c1'. Expected type: enum('a','b'), received value: \"c\". Reason:")
	require.Contains(t, err.Error(), "Data truncated")
}

func newTestKVEncoder(
	t testing.TB, tbl table.Table, mode mysql.SQLMode, configure ...func(*importer.LoadDataController),
) (*importer.TableKVEncoder, autoid.Allocators) {
	t.Helper()
	// TableImporter builds the worker table from the controller's TableInfo.
	allocs := lightningkv.NewPanickingAllocators(false)
	worker, err := tables.TableFromMetaWithCollate(tbl.UseNewCollate(), allocs, tbl.Meta())
	require.NoError(t, err)
	sysVars := map[string]string{"tidb_row_format_version": "2"}
	ctrl := &importer.LoadDataController{
		Plan:    &importer.Plan{InImportInto: true, Format: importer.DataFormatCSV, DataSourceType: importer.DataSourceTypeFile, ImportantSysVars: sysVars},
		ASTArgs: &importer.ASTArgs{}, Table: tbl, InsertColumns: tbl.VisibleCols(),
	}
	for _, col := range ctrl.InsertColumns {
		ctrl.FieldMappings = append(ctrl.FieldMappings, &importer.FieldMapping{Column: col})
	}
	for _, setup := range configure {
		setup(ctrl)
	}
	cfg := &encode.EncodingConfig{
		Table: worker, Logger: log.L(),
		SessionOptions: encode.SessionOptions{
			Timestamp: 1234567890, SQLMode: mode,
			SysVars: sysVars,
		},
	}
	en, err := importer.NewTableKVEncoder(cfg, ctrl)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, en.Close()) })
	return en, allocs
}

func TestDirectKVEncoderRowPreparation(t *testing.T) {
	tests := []struct {
		name, schema string
		rows         [][]types.Datum
		counts       []int
	}{
		{"record only, implicit row ID", "a int",
			[][]types.Datum{types.MakeDatums("42"), types.MakeDatums(nil)}, []int{1, 1}},
		{"record only, integer primary key", "id bigint primary key clustered",
			[][]types.Datum{types.MakeDatums("-42"), types.MakeDatums("1")}, []int{1, 1}},
		{"record only, common handle", "s varchar(32), id bigint, a int, primary key(s(2),id) clustered",
			[][]types.Datum{types.MakeDatums("杭州É", "-1", nil), types.MakeDatums("Ab  ", "42", "7")}, []int{1, 1}},
		{"unsigned clustered", "id bigint unsigned primary key clustered, s varchar(32), key(s)",
			[][]types.Datum{types.MakeDatums("18446744073709551615", "a"), types.MakeDatums("9223372036854775808", "b")}, []int{2, 2}},
		{"string clustered", "id varchar(32) primary key clustered, n int, key(n,id)",
			[][]types.Datum{types.MakeDatums("杭州É  ", nil), types.MakeDatums("B", "7")}, []int{2, 2}},
		{"implicit row handle", "v double, e enum('a','b'), j json, key(v,e),key(e)",
			[][]types.Datum{types.MakeDatums("1.5", "a", `{"a":1}`), types.MakeDatums("-1.25", "b", "[]")}, []int{3, 3}},
		{"nonclustered primary", "id varchar(32) primary key nonclustered, v float, key(v)",
			[][]types.Datum{types.MakeDatums("abc", "3.5"), types.MakeDatums("xyz", "0")}, []int{3, 3}},
		{"auto increment", "id bigint primary key clustered auto_increment, v int, key(v)",
			[][]types.Datum{types.MakeDatums(nil, "7"), types.MakeDatums("9000000", "8"), types.MakeDatums(nil, "9")}, []int{2, 2, 2}},
		{"auto random", "id bigint primary key clustered auto_random(5), v int, key(v)",
			[][]types.Datum{types.MakeDatums(nil, "7"), types.MakeDatums("1152921504615846976", "8"), types.MakeDatums(nil, "9")}, []int{2, 2, 2}},
		{"generated columns", "id bigint primary key clustered, x int default 5, v int as (x+1), s int as (x+2) stored, key(v),key(s)",
			[][]types.Datum{types.MakeDatums("42"), types.MakeDatums("7", "10")}, []int{3, 3}},
		{"mixed indexes", "id bigint primary key clustered, s varchar(32), n int, key(s,n),unique key(s(2)),key(n) where n is not null",
			[][]types.Datum{types.MakeDatums("1", "杭州abc", "2"), types.MakeDatums("2", "杭州xyz", nil), types.MakeDatums("3", nil, "4")}, []int{4, 3, 4}},
		{"multi-valued", "id bigint primary key clustered, j json, n int, index((cast(j as signed array))),key(n)",
			[][]types.Datum{
				types.MakeDatums("1", "[1,2,2,3]", "1"),
				types.MakeDatums("2", "[1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49,50,51,52,53,54,55,56,57,58,59,60,61,62,63,64,65,66,67,68,69,70]", "2"),
				types.MakeDatums("3", "[]", "3"),
				types.MakeDatums("4", "[4]", "4"),
			}, []int{5, 72, 2, 3}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			tbl := newKVEncoderTestTable(t, "create table t("+tc.schema+") charset=utf8mb4 collate=utf8mb4_general_ci")
			en, allocs := newTestKVEncoder(t, tbl, mysql.ModeStrictAllTables)
			for i, row := range tc.rows {
				rowID := int64(100 + i)
				got, err := en.Encode(row, rowID)
				require.NoError(t, err)
				require.Len(t, got.Pairs, tc.counts[i])
			}
			if tc.name == "auto increment" {
				require.EqualValues(t, 9000000, allocs.Get(autoid.AutoIncrementType).Base())
			}
			if tc.name == "auto random" {
				require.EqualValues(t, 9000000, allocs.Get(autoid.AutoRandomType).Base())
			}
		})
	}
}

// The post-import allocator uses the worker's maximum ID for later SQL inserts.
func TestDirectKVEncoderAutoIncrementAfterRebase(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id bigint primary key clustered auto_increment, a double, index(a))")
	dom, err := session.GetDomain(store)
	require.NoError(t, err)
	ctx := context.Background()
	db, ok := dom.InfoSchema().SchemaByName(ast.NewCIStr("test"))
	require.True(t, ok)
	tbl, err := dom.InfoSchema().TableByName(ctx, db.Name, ast.NewCIStr("t"))
	require.NoError(t, err)
	mode := mysql.ModeStrictAllTables | mysql.ModeNoAutoValueOnZero
	en, alloc := newTestKVEncoder(t, tbl, mode)
	for i, id := range []any{nil, "0", "9000000"} {
		row := types.MakeDatums(id, "1.5")
		got, err := en.Encode(row, int64(i+1))
		require.NoError(t, err)
		require.Len(t, got.Pairs, 2)
	}
	bases := map[autoid.AllocatorType]int64{
		autoid.AutoIncrementType: alloc.Get(autoid.AutoIncrementType).Base(),
		autoid.RowIDAllocType:    alloc.Get(autoid.RowIDAllocType).Base(),
	}
	require.NoError(t, common.RebaseTableAllocators(ctx, bases, dom, db.ID, tbl.Meta()))
	tk.MustExec("insert into t(a) values (2.5)")
	tk.MustQuery("select id from t").Check(testkit.Rows("9000001"))
}

func TestDirectKVEncoderMappedFields(t *testing.T) {
	tbl := newKVEncoderTestTable(t, "create table t(id bigint primary key clustered, n int default 17, s varchar(32), key(n,s))")
	stmt, err := parser.New().ParseOneStmt("import into t(s,@v) set id=@v+1 from 'file.csv'", "", "")
	require.NoError(t, err)
	imp := stmt.(*ast.ImportIntoStmt)
	configure := func(c *importer.LoadDataController) {
		cols := tbl.VisibleCols()
		c.FieldMappings = []*importer.FieldMapping{{Column: cols[2]}, {UserVar: imp.ColumnsAndUserVars[1].UserVar}}
		c.ColumnAssignments = imp.ColumnAssignments
		c.InsertColumns = []*table.Column{cols[2], cols[0]}
	}
	en, _ := newTestKVEncoder(t, tbl, mysql.ModeStrictAllTables, configure)
	for _, row := range [][]types.Datum{types.MakeDatums("xyz", "41"), types.MakeDatums(nil, "12")} {
		got, err := en.Encode(row, 1)
		require.NoError(t, err)
		require.Len(t, got.Pairs, 2)
	}
}

func TestDirectKVEncoderConstraintsAndPartitions(t *testing.T) {
	oldCheckConstraint := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheckConstraint) })

	t.Run("enforced check constraint", func(t *testing.T) {
		tbl := newKVEncoderTestTable(t, "create table t(id bigint primary key clustered, a int, key(a), constraint positive check (a > 0))")
		en, _ := newTestKVEncoder(t, tbl, mysql.ModeStrictAllTables)
		got, err := en.Encode(types.MakeDatums("1", "5"), 1)
		require.NoError(t, err)
		require.Len(t, got.Pairs, 2)
		_, err = en.Encode(types.MakeDatums("2", "-1"), 2)
		require.ErrorContains(t, err, "positive")
	})

	t.Run("partitioned table", func(t *testing.T) {
		tbl := newKVEncoderTestTable(t, `create table t(id bigint primary key clustered, a varchar(32), key(a))
			partition by range (id) (
				partition p0 values less than (10),
				partition p1 values less than (100)
			)`)
		en, _ := newTestKVEncoder(t, tbl, mysql.ModeStrictAllTables)
		got, err := en.Encode(types.MakeDatums("5", "hello"), 1)
		require.NoError(t, err)
		require.Len(t, got.Pairs, 2)
		_, err = en.Encode(types.MakeDatums("500", "oops"), 2)
		require.Error(t, err)
	})
}

func TestDirectKVEncoderInputSource(t *testing.T) {
	tbl := newKVEncoderTestTable(t, "create table t(id bigint unsigned primary key clustered, a double, b varbinary(32), key(a,b))")
	for _, tc := range []struct {
		name      string
		configure func(*importer.LoadDataController)
	}{
		{"sql", func(c *importer.LoadDataController) { c.Format = importer.DataFormatSQL }},
		{"parquet", func(c *importer.LoadDataController) { c.Format = importer.DataFormatParquet }},
		{"auto", func(c *importer.LoadDataController) { c.Format = importer.DataFormatAuto }},
		{"mutation checker", func(c *importer.LoadDataController) { c.ImportantSysVars["tidb_enable_mutation_checker"] = "ON" }},
		{"row format v1", func(c *importer.LoadDataController) { c.ImportantSysVars["tidb_row_format_version"] = "1" }},
		{"query", func(c *importer.LoadDataController) { c.DataSourceType = importer.DataSourceTypeQuery }},
		{"load data controller", func(c *importer.LoadDataController) { c.InImportInto = false }},
		{"no plan", func(c *importer.LoadDataController) { c.Plan = nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			en, _ := newTestKVEncoder(t, tbl, mysql.ModeStrictAllTables, tc.configure)
			for i, row := range [][]types.Datum{
				types.MakeDatums(int64(1), 2.5, []byte{0, 255}),
				types.MakeDatums(^uint64(0), nil, []byte{}),
			} {
				got, err := en.Encode(row, int64(i+1))
				require.NoError(t, err)
				require.Len(t, got.Pairs, 2)
			}
		})
	}
}
