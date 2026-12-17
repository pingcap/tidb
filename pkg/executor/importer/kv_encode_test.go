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
	"strings"
	"testing"
	"time"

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

func newKVEncoderTestTable(t *testing.T, createSQL string) table.Table {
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

func TestKVEncoderGeometry(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("create table t(id int primary key, g geometry, p point srid 4326)")

	do, err := session.GetDomain(store)
	require.NoError(t, err)
	tbl, err := do.InfoSchema().TableByName(context.Background(), ast.NewCIStr("test"), ast.NewCIStr("t"))
	require.NoError(t, err)
	astArgs, err := importer.ASTArgsFromStmt("IMPORT INTO t (id, g, @1) SET p = unhex(@1) FROM '/file.csv'")
	require.NoError(t, err)
	cols := tbl.VisibleCols()
	encodeCfg := &encode.EncodingConfig{
		Table:  tbl,
		Logger: log.L(),
		SessionOptions: encode.SessionOptions{
			SQLMode:   mysql.ModeStrictAllTables,
			Timestamp: 1234567890,
		},
	}
	encoder, err := importer.NewTableKVEncoder(encodeCfg, &importer.LoadDataController{
		ASTArgs:       astArgs,
		Plan:          &importer.Plan{},
		Table:         tbl,
		InsertColumns: cols,
		FieldMappings: []*importer.FieldMapping{{Column: cols[0]}, {Column: cols[1]}, {UserVar: &ast.VariableExpr{Name: "1"}}},
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, encoder.Close()) })

	// POINT(1 2) at SRID 0 and at 4326 as bare values, as a file holds them, a field and a
	// SET clause value, and the stored values they become.
	point0 := []byte("\x00\x00\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40")
	stored0 := append([]byte{1}, point0...)
	stored4326 := []byte("\x01\xe6\x10\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00\xf0\x3f")
	pairs, err := encoder.Encode([]types.Datum{
		types.NewIntDatum(1),
		types.NewBytesDatum(point0),
		types.NewStringDatum("E610000001010000000000000000000040000000000000F03F"),
	}, 1)
	require.NoError(t, err)
	decode := func(pairs *lightningkv.Pairs) (g, p types.Datum) {
		var row map[int64]types.Datum
		for _, pair := range pairs.Pairs {
			if tablecodec.IsRecordKey(pair.Key) {
				row, err = tablecodec.DecodeRowToDatumMap(pair.Val, map[int64]*types.FieldType{
					cols[1].ID: &cols[1].FieldType,
					cols[2].ID: &cols[2].FieldType,
				}, time.UTC)
				require.NoError(t, err)
			}
		}
		return row[cols[1].ID], row[cols[2].ID]
	}
	checkStored := func(pairs *lightningkv.Pairs) {
		g, p := decode(pairs)
		require.Equal(t, stored0, g.GetBytes())
		require.Equal(t, stored4326, p.GetBytes())
	}
	checkStored(pairs)
	// POINT Z (1 2 3), which MySQL cannot hold, as a dump of such a table has it.
	pointZ := []byte("\x00\x00\x00\x00\x01\x01\x00\x00\x80\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40\x00\x00\x00\x00\x00\x00\x08\x40")
	pairs, err = encoder.Encode([]types.Datum{types.NewIntDatum(1), types.NewBytesDatum(pointZ), types.NewDatum(nil)}, 1)
	require.NoError(t, err)
	g, _ := decode(pairs)
	require.Equal(t, append([]byte{1}, pointZ...), g.GetBytes())

	// Duplicate resolution encodes rows decoded from the table, which hold stored values.
	dupEncoder, err := importer.NewTableKVEncoderForDupResolve(encodeCfg, &importer.LoadDataController{
		ASTArgs: &importer.ASTArgs{},
		Plan:    &importer.Plan{},
		Table:   tbl,
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, dupEncoder.Close()) })
	pairs, err = dupEncoder.Encode([]types.Datum{types.NewIntDatum(1), types.NewBytesDatum(stored0), types.NewBytesDatum(stored4326)}, 1)
	require.NoError(t, err)
	checkStored(pairs)

	// A field that is no geometry, or one of another SRID than the column's, fails.
	_, err = encoder.Encode([]types.Datum{types.NewIntDatum(2), types.NewBytesDatum([]byte{0, 1}), types.NewDatum(nil)}, 2)
	require.ErrorContains(t, err, "Value conversion failed for column 'g'")
	require.ErrorContains(t, err, "[types:1416]Cannot get geometry object from data you send to the GEOMETRY field")
	_, err = encoder.Encode([]types.Datum{types.NewIntDatum(2), types.NewDatum(nil), types.NewStringDatum(fmt.Sprintf("%X", point0))}, 2)
	require.ErrorContains(t, err, "Value conversion failed for column 'p'")
	require.ErrorContains(t, err, "[types:3643]The SRID of the geometry does not match the SRID of the column 'p'")
	// The stored format is no bare value.
	_, err = encoder.Encode([]types.Datum{types.NewIntDatum(2), types.NewBytesDatum(stored0), types.NewDatum(nil)}, 2)
	require.ErrorContains(t, err, "[types:1416]Cannot get geometry object from data you send to the GEOMETRY field")
	// A linestring of one point, as MySQL 9.7.2 rejects it.
	_, err = encoder.Encode([]types.Datum{types.NewIntDatum(2), types.NewBytesDatum([]byte("\x00\x00\x00\x00\x01\x02\x00\x00\x00\x01\x00\x00\x00" + strings.Repeat("\x00", 16))), types.NewDatum(nil)}, 2)
	require.ErrorContains(t, err, "[types:1416]Cannot get geometry object from data you send to the GEOMETRY field")
}
