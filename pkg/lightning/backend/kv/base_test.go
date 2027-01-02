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

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/lightning/backend/encode"
	"github.com/pingcap/tidb/pkg/lightning/log"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/table/tables"
	"github.com/pingcap/tidb/pkg/types"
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

// HasDirectRowEncoderForTest reports whether the encoder uses directRowEncoder.
func HasDirectRowEncoderForTest(encoder encode.Encoder) bool {
	return encoder.(*tableKVEncoder).direct != nil
}

// DisableDirectRowEncoderForTest forces the encoder onto Table.AddRecord for parity tests.
func DisableDirectRowEncoderForTest(encoder encode.Encoder) {
	encoder.(*tableKVEncoder).direct = nil
}

// BaseHasDirectRowEncoderForTest reports whether a BaseKVEncoder uses directRowEncoder.
func (e *BaseKVEncoder) BaseHasDirectRowEncoderForTest() bool {
	return e.direct != nil
}

// DisableBaseDirectRowEncoderForTest forces a BaseKVEncoder onto Table.AddRecord for parity tests.
func DisableBaseDirectRowEncoderForTest(e *BaseKVEncoder) {
	e.direct = nil
}

func TestIndexEncoderReleaseOversizedIteratorScratch(t *testing.T) {
	small := indexEncoder{
		useIndexIterator: true,
		entries: []kv.Entry{
			{Key: make([]byte, 32), Value: make([]byte, 16)},
			{Key: make([]byte, 32), Value: make([]byte, 16)},
		},
	}
	small.releaseOversizedIteratorScratch()
	require.NotNil(t, small.entries)
	require.Equal(t, 2, cap(small.entries))

	manyEntries := indexEncoder{
		useIndexIterator: true,
		entries:          make([]kv.Entry, maxRetainedIteratorEntries+1),
	}
	manyEntries.releaseOversizedIteratorScratch()
	require.Nil(t, manyEntries.entries)

	wideEntry := indexEncoder{
		useIndexIterator: true,
		entries: []kv.Entry{
			{Key: make([]byte, maxRetainedIteratorBytes+1)},
		},
	}
	wideEntry.entries = wideEntry.entries[:0]
	wideEntry.releaseOversizedIteratorScratch()
	require.Nil(t, wideEntry.entries)
}
