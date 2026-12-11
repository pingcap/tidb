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
	"fmt"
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
	tblInfo, err := ddl.MockTableInfo(utilmock.NewContext(), stmt.(*ast.CreateTableStmt), 1)
	require.NoError(t, err)
	tblInfo.State = model.StatePublic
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

func newTestKVEncoder[E importer.KVEncoder](
	t testing.TB, tbl table.Table, build func(*encode.EncodingConfig, *importer.LoadDataController) (E, error),
	mode mysql.SQLMode, configure ...func(*importer.LoadDataController),
) (E, autoid.Allocators) {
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
	en, err := build(cfg, ctrl)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, en.Close()) })
	return en, allocs
}

func TestDirectKVEncoder(t *testing.T) {
	tbl := newKVEncoderTestTable(t, `create table t (
  id bigint primary key clustered, a varchar(32) collate utf8mb4_general_ci,
  b decimal(12,3), d datetime, n int not null default 7,
  unique key(a,b), key(d,a), key(b,n)) charset=utf8mb4`)
	oldChecksum := vardef.EnableRowLevelChecksum.Load()
	t.Cleanup(func() { vardef.EnableRowLevelChecksum.Store(oldChecksum) })
	for _, checksum := range []bool{false, true} {
		vardef.EnableRowLevelChecksum.Store(checksum)
		for _, modeName := range []string{
			"", "STRICT_ALL_TABLES", "STRICT_TRANS_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE",
			"NO_ZERO_DATE,NO_ZERO_IN_DATE", "STRICT_TRANS_TABLES,ALLOW_INVALID_DATES",
		} {
			t.Run(fmt.Sprintf("checksum=%t/mode=%s", checksum, modeName), func(t *testing.T) {
				mode, err := mysql.GetSQLMode(modeName)
				require.NoError(t, err)
				fast, _ := newTestKVEncoder(t, tbl, importer.NewKVEncoder, mode)
				ref, _ := newTestKVEncoder(t, tbl, importer.NewTableKVEncoder, mode)
				require.IsNotType(t, (*importer.TableKVEncoder)(nil), fast)
				require.Equal(t, checksum, ref.SessionCtx.GetTableCtx().GetRowEncodingConfig().IsRowLevelChecksumEnabled)
				var first *lightningkv.Pairs
				var firstExpected *lightningkv.Pairs
				for i, row := range [][]types.Datum{
					types.MakeDatums("-2", "杭州É  ", "-123.450", "2024-02-29 20:13:54", "5"),
					types.MakeDatums("2", nil, "0.000", nil, "6"),
					types.MakeDatums("3", "", nil, nil, nil),
					types.MakeDatums("4", nil),
					types.MakeDatums("5", "abc", "1.234", "not-a-date", "2"),
					types.MakeDatums("6", "abc", "overflow", "2024-01-01", "2"),
					types.MakeDatums("9", "abc", "9999999999.999", "0000-00-00", "1"),
					types.MakeDatums("10", "abc", "1.23456", "2024-00-01", "1"),
					types.MakeDatums("11", "abc", "1.000", "2023-02-29", "1"),
					types.MakeDatums("12", "abc", "1.000", "0000-00-00", "1"),
					types.MakeDatums("7", "end", "1.000", "2024-01-01", "8", "extra"),
					types.MakeDatums("8", "end", "1.000", "2024-01-01", "8"),
				} {
					id := int64(-200 + i)
					want, werr := ref.Encode(row, id)
					got, gerr := fast.Encode(row, id)
					if werr != nil {
						require.EqualError(t, gerr, werr.Error())
						continue
					}
					require.NoError(t, gerr)
					require.Equal(t, want.Pairs, got.Pairs)
					if first == nil {
						first, firstExpected = got, want
					}
				}
				require.NotNil(t, first)
				require.Equal(t, firstExpected.Pairs, first.Pairs)
			})
		}
	}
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
			fast, fastAllocs := newTestKVEncoder(t, tbl, importer.NewKVEncoder, mysql.ModeStrictAllTables)
			ref, refAllocs := newTestKVEncoder(t, tbl, importer.NewTableKVEncoder, mysql.ModeStrictAllTables)
			require.IsNotType(t, (*importer.TableKVEncoder)(nil), fast)
			for i, row := range tc.rows {
				rowID := int64(100 + i)
				want, err := ref.Encode(row, rowID)
				require.NoError(t, err)
				got, err := fast.Encode(row, rowID)
				require.NoError(t, err)
				require.Len(t, got.Pairs, tc.counts[i])
				require.Equal(t, want.Pairs, got.Pairs)
				for _, ty := range []autoid.AllocatorType{autoid.RowIDAllocType, autoid.AutoIncrementType, autoid.AutoRandomType} {
					require.Equal(t, refAllocs.Get(ty).Base(), fastAllocs.Get(ty).Base())
				}
			}
			if tc.name == "auto increment" {
				require.EqualValues(t, 9000000, fastAllocs.Get(autoid.AutoIncrementType).Base())
			}
			if tc.name == "auto random" {
				require.EqualValues(t, 9000000, fastAllocs.Get(autoid.AutoRandomType).Base())
			}
		})
	}
}

func TestDirectKVEncoderCommonHandle(t *testing.T) {
	tbl := newKVEncoderTestTable(t, `create table t(
		seq bigint, code varchar(32), label varchar(32), n int, j json,
		primary key (code(3), seq, label) clustered,
		unique key(n), key(label,seq), key(code(2)), key(n,code) where n is not null,
		key((cast(j as signed array)))) charset=utf8mb4 collate=utf8mb4_general_ci`)
	require.True(t, tbl.Meta().IsCommonHandle)
	rows := [][]types.Datum{
		types.MakeDatums(-1, "杭州Élong", "AbC  ", 3, "[1,2,2]"),
		types.MakeDatums(2, "résumé", "É", nil, "[]"),
	}
	for _, version := range []uint16{0, 1} {
		for _, newCollation := range []bool{false, true} {
			t.Run(fmt.Sprintf("v%d/newCollation=%t", version, newCollation), func(t *testing.T) {
				meta := tbl.Meta().Clone()
				meta.CommonHandleVersion = version
				worker, err := tables.TableFromMetaWithCollate(newCollation, lightningkv.NewPanickingAllocators(false), meta)
				require.NoError(t, err)
				en, _ := newTestKVEncoder(t, worker, importer.NewKVEncoder, mysql.ModeStrictAllTables)
				ref, _ := newTestKVEncoder(t, worker, importer.NewTableKVEncoder, mysql.ModeStrictAllTables)
				require.IsNotType(t, (*importer.TableKVEncoder)(nil), en)
				for i, row := range rows {
					id := int64(i + 100)
					want, err := ref.Encode(row, id)
					require.NoError(t, err)
					got, err := en.Encode(row, id)
					require.NoError(t, err)
					require.Equal(t, want.Pairs, got.Pairs)
				}
			})
		}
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
	en, alloc := newTestKVEncoder(t, tbl, importer.NewKVEncoder, mode)
	ref, _ := newTestKVEncoder(t, tbl, importer.NewTableKVEncoder, mode)
	require.IsNotType(t, (*importer.TableKVEncoder)(nil), en)
	for i, id := range []any{nil, "0", "9000000"} {
		row := types.MakeDatums(id, "1.5")
		want, err := ref.Encode(row, int64(i+1))
		require.NoError(t, err)
		got, err := en.Encode(row, int64(i+1))
		require.NoError(t, err)
		require.Equal(t, want.Pairs, got.Pairs)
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
	fast, _ := newTestKVEncoder(t, tbl, importer.NewKVEncoder, mysql.ModeStrictAllTables, configure)
	ref, _ := newTestKVEncoder(t, tbl, importer.NewTableKVEncoder, mysql.ModeStrictAllTables, configure)
	require.IsNotType(t, (*importer.TableKVEncoder)(nil), fast)
	for _, row := range [][]types.Datum{types.MakeDatums("xyz", "41"), types.MakeDatums(nil, "12")} {
		want, err := ref.Encode(row, 1)
		require.NoError(t, err)
		got, err := fast.Encode(row, 1)
		require.NoError(t, err)
		require.Equal(t, want.Pairs, got.Pairs)
	}
}

func TestDirectKVEncoderFallback(t *testing.T) {
	oldCheckConstraint := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheckConstraint) })
	for _, tc := range []struct {
		name       string
		constraint string
		enforced   bool
	}{
		{"foreign key", "foreign key (a) references parent(id)", false},
		{"unenforced check", "constraint positive check (a > 0) not enforced", false},
		{"enforced check", "constraint positive check (a > 0)", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tbl := newKVEncoderTestTable(t, "create table t(id bigint primary key clustered, a int, key(a), "+tc.constraint+")")
			if tc.name == "foreign key" {
				require.NotEmpty(t, tbl.Meta().ForeignKeys)
			} else {
				require.NotEmpty(t, tbl.Meta().Constraints)
			}
			en, _ := newTestKVEncoder(t, tbl, importer.NewKVEncoder, mysql.ModeStrictAllTables)
			ref, _ := newTestKVEncoder(t, tbl, importer.NewTableKVEncoder, mysql.ModeStrictAllTables)
			row := types.MakeDatums(1, -1)
			want, refErr := ref.Encode(row, 1)
			got, err := en.Encode(row, 1)
			if tc.enforced {
				require.IsType(t, (*importer.TableKVEncoder)(nil), en)
				require.ErrorContains(t, refErr, "positive")
				require.EqualError(t, err, refErr.Error())
				return
			}
			require.IsNotType(t, (*importer.TableKVEncoder)(nil), en)
			require.NoError(t, refErr)
			require.NoError(t, err)
			require.Equal(t, want.Pairs, got.Pairs)
		})
	}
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
			en, _ := newTestKVEncoder(t, tbl, importer.NewKVEncoder, mysql.ModeStrictAllTables, tc.configure)
			ref, _ := newTestKVEncoder(t, tbl, importer.NewTableKVEncoder, mysql.ModeStrictAllTables, tc.configure)
			require.IsNotType(t, (*importer.TableKVEncoder)(nil), en)
			for i, row := range [][]types.Datum{
				types.MakeDatums(int64(1), 2.5, []byte{0, 255}),
				types.MakeDatums(^uint64(0), nil, []byte{}),
			} {
				rowID := int64(i + 1)
				want, err := ref.Encode(row, rowID)
				require.NoError(t, err)
				got, err := en.Encode(row, rowID)
				require.NoError(t, err)
				require.Equal(t, want.Pairs, got.Pairs)
			}
		})
	}
}

// BenchmarkDirectKVEncoder compares the same parsed fields and overlapping indexes through both encoders.
func BenchmarkDirectKVEncoder(b *testing.B) {
	tbl := newKVEncoderTestTable(b, `create table t(id bigint primary key clustered,
  a varchar(64), b varchar(64), c bigint, key(a,b),key(b,c),key(a,c)) charset=utf8mb4 collate=utf8mb4_general_ci`)
	row := types.MakeDatums("42", "杭州-region-001", "customer-004", "12345")
	run := func(b *testing.B, en importer.KVEncoder) {
		b.ReportAllocs()
		for b.Loop() {
			pairs, err := en.Encode(row, 42)
			if err != nil {
				b.Fatal(err)
			}
			pairs.Clear()
		}
	}
	b.Run("table", func(b *testing.B) {
		en, _ := newTestKVEncoder(b, tbl, importer.NewTableKVEncoder, mysql.ModeStrictAllTables)
		run(b, en)
	})
	b.Run("direct", func(b *testing.B) {
		en, _ := newTestKVEncoder(b, tbl, importer.NewKVEncoder, mysql.ModeStrictAllTables)
		run(b, en)
	})
}
