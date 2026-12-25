// Copyright 2026 PingCAP, Inc.
// SPDX-License-Identifier: Apache-2.0

package backup

import (
	"bytes"
	"context"
	"embed"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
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

//go:embed testdata/parquet-br/*.sst
var parquetBackupFixture embed.FS

func TestExportSSTToParquet(t *testing.T) {
	ctx := context.Background()
	store := objstore.NewMemStorage()
	for _, name := range []string{"ints-write.sst", "ints-default.sst", "ints-index-write.sst", "common-write.sst"} {
		data, err := parquetBackupFixture.ReadFile("testdata/parquet-br/" + name)
		require.NoError(t, err)
		require.NoError(t, store.WriteFile(ctx, name, data))
	}

	column := func(id int64, name string, tp byte, flags uint, cs string) *model.ColumnInfo {
		ft := types.NewFieldType(tp)
		ft.SetFlag(flags)
		ft.SetCharset(cs)
		return &model.ColumnInfo{ID: id, Name: ast.NewCIStr(name), FieldType: *ft}
	}
	ints := &model.TableInfo{
		ID: 112, PKIsHandle: true,
		Columns: []*model.ColumnInfo{
			column(1, "id", mysql.TypeLonglong, mysql.PriKeyFlag|mysql.NotNullFlag, ""),
			column(2, "b", mysql.TypeVarchar, 0, charset.CharsetBin),
			column(3, "payload", mysql.TypeBlob, 0, charset.CharsetBin),
		},
	}
	common := &model.TableInfo{
		ID: 114, IsCommonHandle: true,
		Columns: []*model.ColumnInfo{
			column(1, "a", mysql.TypeLong, mysql.PriKeyFlag|mysql.NotNullFlag, ""),
			column(2, "b", mysql.TypeLong, mysql.PriKeyFlag|mysql.NotNullFlag, ""),
			column(3, "v", mysql.TypeBlob, 0, charset.CharsetBin),
		},
		Indices: []*model.IndexInfo{{
			Primary: true, Columns: []*model.IndexColumn{{Offset: 0}, {Offset: 1}},
		}},
	}
	open := func(t *testing.T, tbl *model.TableInfo, write, defaults string) *file.Reader {
		t.Helper()
		var out bytes.Buffer
		require.NoError(t, ExportSSTToParquet(ctx, store, write, defaults, &out, tbl, time.UTC, true))
		reader, err := file.NewParquetReader(bytes.NewReader(out.Bytes()))
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, reader.Close()) })
		return reader
	}
	readBytes := func(t *testing.T, group *file.RowGroupReader, index, n int, expected []string, expectedLevels []int16) {
		t.Helper()
		col, err := group.Column(index)
		require.NoError(t, err)
		values := make([]parquet.ByteArray, n)
		levels := make([]int16, n)
		total, count, err := col.(*file.ByteArrayColumnChunkReader).ReadBatch(int64(n), values, levels, nil)
		require.NoError(t, err)
		require.EqualValues(t, n, total)
		require.Equal(t, len(expected), count)
		require.Equal(t, expectedLevels, levels)
		for i, value := range values[:count] {
			require.Equal(t, expected[i], string(value))
		}
	}

	t.Run("integer handle and binary data", func(t *testing.T) {
		reader := open(t, ints, "ints-write.sst", "ints-default.sst")
		require.EqualValues(t, 3, reader.NumRows())
		rows := reader.RowGroup(0)
		col, err := rows.Column(0)
		require.NoError(t, err)
		ids := make([]int64, 3)
		total, count, err := col.(*file.Int64ColumnChunkReader).ReadBatch(3, ids, nil, nil)
		require.NoError(t, err)
		require.EqualValues(t, 3, total)
		require.Equal(t, 3, count)
		require.Equal(t, []int64{7, 8, 9}, ids)
		readBytes(t, rows, 1, 3, []string{"\x00\xffA", "ABC", ""}, []int16{1, 1, 1})
		readBytes(t, rows, 2, 3, []string{"\x00\xffB", string(bytes.Repeat([]byte("x"), 400))}, []int16{1, 1, 0})
	})
	t.Run("composite handle", func(t *testing.T) {
		reader := open(t, common, "common-write.sst", "")
		require.EqualValues(t, 1, reader.NumRows())
		rows := reader.RowGroup(0)
		for index, want := range []int32{3, 4} {
			col, err := rows.Column(index)
			require.NoError(t, err)
			got := make([]int32, 1)
			total, count, err := col.(*file.Int32ColumnChunkReader).ReadBatch(1, got, nil, nil)
			require.NoError(t, err)
			require.EqualValues(t, 1, total)
			require.Equal(t, 1, count)
			require.Equal(t, want, got[0])
		}
		readBytes(t, rows, 2, 1, []string{"\x00\x80\xff"}, []int16{1})
	})
	t.Run("index entries", func(t *testing.T) {
		reader := open(t, ints, "ints-index-write.sst", "")
		require.Zero(t, reader.NumRows())
	})
	t.Run("missing default SST", func(t *testing.T) {
		out := &parquetExportOutput{}
		err := ExportSSTToParquet(ctx, store, "ints-write.sst", "", out, ints, time.UTC, true)
		require.ErrorContains(t, err, "default SST is missing")
		require.True(t, out.closed)
	})
}

type parquetExportOutput struct {
	bytes.Buffer
	closed bool
}

func (out *parquetExportOutput) Close() error {
	out.closed = true
	return nil
}
