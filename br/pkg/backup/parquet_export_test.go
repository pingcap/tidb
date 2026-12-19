// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backup

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/ingestor/simplesst"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/tablecodec"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/stretchr/testify/require"
)

func TestParseOutputFormat(t *testing.T) {
	for input, want := range map[string]OutputFormat{
		"":          FormatSST,
		"sst":       FormatSST,
		"PARQUET":   FormatParquet,
		" parquet ": FormatParquet,
	} {
		got, err := ParseOutputFormat(input)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
	_, err := ParseOutputFormat("csv")
	require.Error(t, err)
}

func TestColumnsFromTable(t *testing.T) {
	tbl := &model.TableInfo{
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), FieldType: *types.NewFieldType(mysql.TypeLonglong)},
			{ID: 2, Name: ast.NewCIStr("name"), FieldType: *types.NewFieldType(mysql.TypeVarchar)},
		},
	}
	cols := ColumnsFromTable(tbl)
	require.Len(t, cols, 2)
	require.Equal(t, "id", cols[0].Name)
	require.Equal(t, "BIGINT", cols[0].DatabaseTypeName)
	require.Equal(t, "name", cols[1].Name)
	require.Equal(t, "VARCHAR", cols[1].DatabaseTypeName)
}

func TestExportSSTToParquet(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStorage()

	tbl := &model.TableInfo{
		ID: 7,
		Columns: []*model.ColumnInfo{
			{ID: 1, Name: ast.NewCIStr("id"), FieldType: *types.NewFieldType(mysql.TypeLonglong)},
			{ID: 2, Name: ast.NewCIStr("name"), FieldType: *types.NewFieldType(mysql.TypeVarchar)},
		},
	}
	row, err := tablecodec.EncodeRow(
		time.UTC,
		[]types.Datum{types.NewIntDatum(42), types.NewStringDatum("hello")},
		[]int64{1, 2}, nil, nil, nil, &rowcodec.Encoder{},
	)
	require.NoError(t, err)
	key := tablecodec.EncodeRowKeyWithHandle(tbl.ID, kv.IntHandle(1))

	var sstName string
	writer := simplesst.NewWriterBuilder().
		SetOnCloseFunc(func(summary *simplesst.WriterSummary) {
			sstName = summary.MultipleFilesStats[0].Filenames[0][0]
		}).
		BuildOneFile(store, "/backup", "0")
	writer.InitPartSizeAndLogger(ctx, 5*1024*1024)
	require.NoError(t, writer.WriteRow(ctx, key, row))
	require.NoError(t, writer.Close(ctx))
	require.NotEmpty(t, sstName)

	var out bytes.Buffer
	require.NoError(t, ExportSSTToParquet(ctx, store, sstName, &out, tbl, time.UTC))
	require.True(t, bytes.HasPrefix(out.Bytes(), []byte("PAR1")))
	require.Contains(t, string(out.Bytes()), "id")
	require.Contains(t, string(out.Bytes()), "name")
}
