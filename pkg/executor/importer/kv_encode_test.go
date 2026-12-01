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
	"github.com/pingcap/tidb/pkg/lightning/log"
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

func newCSVTestEncoder(t testing.TB, tbl table.Table, format string, mode mysql.SQLMode) *importer.TableKVEncoder {
	t.Helper()
	// TableImporter builds the worker table from the controller's TableInfo.
	worker, err := tables.TableFromMetaWithCollate(tbl.UseNewCollate(), lightningkv.NewPanickingAllocators(false), tbl.Meta())
	require.NoError(t, err)
	ctrl := &importer.LoadDataController{
		Plan:    &importer.Plan{InImportInto: true, Format: format, DataSourceType: importer.DataSourceTypeFile},
		ASTArgs: &importer.ASTArgs{}, Table: tbl, InsertColumns: tbl.VisibleCols(),
	}
	for _, col := range ctrl.InsertColumns {
		ctrl.FieldMappings = append(ctrl.FieldMappings, &importer.FieldMapping{Column: col})
	}
	cfg := &encode.EncodingConfig{
		Table: worker, Logger: log.L(),
		SessionOptions: encode.SessionOptions{
			Timestamp: 1234567890, SQLMode: mode,
			SysVars: map[string]string{
				"tidb_row_format_version": "2",
			},
		},
	}
	en, err := importer.NewTableKVEncoder(cfg, ctrl)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, en.Close()) })
	return en
}

func TestCSVEncoder(t *testing.T) {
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
				fast := newCSVTestEncoder(t, tbl, importer.DataFormatCSV, mode)
				ref := newCSVTestEncoder(t, tbl, importer.DataFormatSQL, mode)
				require.True(t, fast.UsesCSVEncoder())
				require.False(t, ref.UsesCSVEncoder())
				require.Equal(t, checksum, fast.SessionCtx.GetTableCtx().GetRowEncodingConfig().IsRowLevelChecksumEnabled)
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

func TestCSVEncoderFallback(t *testing.T) {
	oldCheckConstraint := vardef.EnableCheckConstraint.Swap(true)
	t.Cleanup(func() { vardef.EnableCheckConstraint.Store(oldCheckConstraint) })
	for _, schema := range []string{
		"id bigint, a varchar(32), key(a)",
		"id varchar(32) primary key clustered, a int, key(a)",
		"id bigint primary key clustered auto_increment, a int, key(a)",
		"id bigint primary key clustered, a varchar(32), key(a(3))",
		"id bigint primary key clustered, a int, b int as (a+1), key(b)",
		"id bigint primary key clustered, a int, check (a>0), key(a)",
	} {
		tbl := newKVEncoderTestTable(t, "create table t("+schema+")")
		en := newCSVTestEncoder(t, tbl, importer.DataFormatCSV, mysql.ModeStrictAllTables)
		require.False(t, en.UsesCSVEncoder(), schema)
	}
}

// BenchmarkCSVEncoder compares the same parsed fields and overlapping indexes through both encoders.
func BenchmarkCSVEncoder(b *testing.B) {
	tbl := newKVEncoderTestTable(b, `create table t(id bigint primary key clustered,
  a varchar(64), b varchar(64), c bigint, key(a,b),key(b,c),key(a,c)) charset=utf8mb4 collate=utf8mb4_general_ci`)
	row := types.MakeDatums("42", "杭州-region-001", "customer-004", "12345")
	for _, format := range []string{importer.DataFormatSQL, importer.DataFormatCSV} {
		b.Run(format, func(b *testing.B) {
			en := newCSVTestEncoder(b, tbl, format, mysql.ModeStrictAllTables)
			b.ReportAllocs()
			for b.Loop() {
				pairs, err := en.Encode(row, 42)
				if err != nil {
					b.Fatal(err)
				}
				pairs.Clear()
			}
		})
	}
}
