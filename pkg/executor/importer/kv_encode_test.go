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
