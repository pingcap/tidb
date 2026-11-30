// Copyright 2023 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kv

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/stretchr/testify/require"
)

func TestLogKVConvertFailed(t *testing.T) {
	tempPath := filepath.Join(t.TempDir(), "/temp.txt")
	logCfg := &log.Config{File: tempPath, FileMaxSize: 1}
	err := log.InitLogger(logCfg, "info")
	require.NoError(t, err)

	modelName := ast.NewCIStr("c1")
	modelState := model.StatePublic
	modelFieldType := *types.NewFieldType(mysql.TypeTiny)
	c1 := &model.ColumnInfo{ID: 1, Name: modelName, State: modelState, Offset: 0, FieldType: modelFieldType}
	cols := []*model.ColumnInfo{c1}
	tblInfo := &model.TableInfo{ID: 1, Columns: cols, PKIsHandle: false, State: model.StatePublic}
	var tbl table.Table
	tbl, err = tables.TableFromMetaWithCollate(false, NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)

	var baseKVEncoder *BaseKVEncoder
	baseKVEncoder, err = NewBaseKVEncoder(&encode.EncodingConfig{
		Table: tbl,
		SessionOptions: encode.SessionOptions{
			SQLMode:   mysql.ModeStrictAllTables,
			Timestamp: 1234567890,
		},
		Logger: log.L(),
	})
	require.NoError(t, err)
	require.False(t, baseKVEncoder.SessionCtx.GetExprCtx().NewCollationEnabled())
	tbl, err = tables.TableFromMetaWithCollate(true, NewPanickingAllocators(tblInfo.SepAutoInc()), tblInfo)
	require.NoError(t, err)
	newCollationEncoder, err := NewBaseKVEncoder(&encode.EncodingConfig{Table: tbl, Logger: log.L()})
	require.NoError(t, err)
	require.True(t, newCollationEncoder.SessionCtx.GetExprCtx().NewCollationEnabled())
	var newString strings.Builder
	for range 100000 {
		newString.WriteString("test_test_test_test_")
	}
	newDatum := types.NewStringDatum(newString.String())
	rows := []types.Datum{}
	for i := 0; i <= 10; i++ {
		rows = append(rows, newDatum)
	}
	err = baseKVEncoder.LogKVConvertFailed(rows, 6, c1, err)
	require.NoError(t, err)

	var content []byte
	content, err = os.ReadFile(tempPath)
	require.NoError(t, err)
	require.LessOrEqual(t, 500, len(string(content)))
	require.NotContains(t, content, "exceeds maximum file size")
}

func TestDatumToValueStringForCastError(t *testing.T) {
	require.Equal(t, "\"hello\"", datumToValueStringForCastError(types.NewStringDatum("hello")))
	require.Equal(t, "0x000102", datumToValueStringForCastError(types.NewBytesDatum([]byte{0x00, 0x01, 0x02})))
}

func TestRecord2KVRowIDCap(t *testing.T) {
	c1 := &model.ColumnInfo{ID: 1, Name: ast.NewCIStr("id"), State: model.StatePublic, Offset: 0, FieldType: *types.NewFieldType(mysql.TypeLonglong)}
	c1.AddFlag(mysql.PriKeyFlag | mysql.NotNullFlag)
	c2 := &model.ColumnInfo{ID: 2, Name: ast.NewCIStr("v"), State: model.StatePublic, Offset: 1, FieldType: *types.NewFieldType(mysql.TypeLonglong)}
	idx := &model.IndexInfo{
		ID:      1,
		Name:    ast.NewCIStr("idx_v"),
		State:   model.StatePublic,
		Columns: []*model.IndexColumn{{Name: ast.NewCIStr("v"), Offset: 1, Length: types.UnspecifiedLength}},
	}
	tblInfo := &model.TableInfo{
		ID:         10,
		Name:       ast.NewCIStr("t"),
		State:      model.StatePublic,
		PKIsHandle: true,
		Columns:    []*model.ColumnInfo{c1, c2},
		Indices:    []*model.IndexInfo{idx},
	}
	tbl, err := tables.TableFromMetaWithCollate(true, NewPanickingAllocators(false), tblInfo)
	require.NoError(t, err)
	enc, err := NewBaseKVEncoder(&encode.EncodingConfig{Table: tbl, Logger: log.L()})
	require.NoError(t, err)
	defer enc.SessionCtx.Close()

	row := types.MakeDatums(int64(7), int64(70))
	pairs, err := enc.Record2KV(row, row, 123456)
	require.NoError(t, err)
	defer pairs.Clear()
	require.Len(t, pairs.Pairs, 2)
	wantRowID := codec.EncodeComparableVarint(nil, 123456)
	for _, p := range pairs.Pairs {
		require.Equal(t, wantRowID, p.RowID)
		require.Equal(t, len(p.RowID), cap(p.RowID))
	}
}
