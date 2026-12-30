// Copyright 2026 PingCAP, Inc.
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

package parquetfile

import (
	"bytes"
	"database/sql"
	"errors"
	"io"
	"testing"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/pingcap/tidb/pkg/objstore/compressedio"
	"github.com/stretchr/testify/require"
)

var errInjectedSinkWriteFailure = errors.New("forced sink write failure")

type writeFailingCloser struct {
	failWrites bool
	closeCalls int
}

func (w *writeFailingCloser) Write(p []byte) (int, error) {
	if w.failWrites {
		return 0, errInjectedSinkWriteFailure
	}
	return len(p), nil
}

func (w *writeFailingCloser) Close() error {
	w.closeCalls++
	return nil
}

func TestParquetWriterCopiesByteRowsBeforeClose(t *testing.T) {
	var buf bytes.Buffer
	pw, err := NewWriter(&buf, []*ColumnInfo{
		{Name: "name", DatabaseTypeName: "VARCHAR"},
	})
	require.NoError(t, err)

	value := sql.RawBytes("before")
	require.NoError(t, pw.Write([]sql.RawBytes{value}))
	copy(value, "after!")
	require.NoError(t, pw.Close())

	reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
	require.NoError(t, err)
	defer reader.Close()

	readByteArrayColumn(t, reader.RowGroup(0), 0, 1, []string{"before"}, []int16{0}, 1)

	t.Run("borrowed byte rows survive chunks and flushes", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewWriter(&buf, []*ColumnInfo{
			{Name: "text", DatabaseTypeName: "TEXT", Nullable: true},
			{Name: "binary", DatabaseTypeName: "BLOB", Nullable: true},
		}, WithRowGroupMemoryLimit(192<<10))
		require.NoError(t, err)
		rows := [][][]byte{
			{bytes.Repeat([]byte("a"), 32<<10), bytes.Repeat([]byte("d"), (32<<10)-2)},
			{{}, nil},
			{bytes.Repeat([]byte("b"), (128<<10)+1), []byte("middle")},
			{bytes.Repeat([]byte("c"), 128<<10), []byte("last")},
			{nil, {}},
		}
		expected := make([][][]byte, len(rows))
		for i, values := range rows {
			expected[i] = [][]byte{bytes.Clone(values[0]), bytes.Clone(values[1])}
			require.NoError(t, pw.Write([]sql.RawBytes{values[0], values[1]}))
			for _, value := range values {
				clear(value)
			}
		}
		require.NoError(t, pw.Close())
		reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		require.EqualValues(t, len(rows), reader.NumRows())
		require.Equal(t, 2, reader.NumRowGroups())
		rowOffset := 0
		for groupIndex := range reader.NumRowGroups() {
			group := reader.RowGroup(groupIndex)
			rowCount := int(group.NumRows())
			for columnIndex := range 2 {
				values := make([]string, 0)
				levels := make([]int16, rowCount)
				for rowIndex := range rowCount {
					value := expected[rowOffset+rowIndex][columnIndex]
					if value != nil {
						levels[rowIndex] = 1
						values = append(values, string(value))
					}
				}
				readByteArrayColumn(t, group, columnIndex, rowCount, values, levels, len(values))
			}
			rowOffset += rowCount
		}
	})

	t.Run("Close without buffered rows is safe", func(t *testing.T) {
		var closeBuf bytes.Buffer
		closePW, err := NewWriter(&closeBuf, []*ColumnInfo{
			{Name: "name", DatabaseTypeName: "VARCHAR"},
		})
		require.NoError(t, err)
		require.NoError(t, closePW.Close())
		require.NoError(t, closePW.Close())
		require.ErrorContains(t, closePW.Write([]sql.RawBytes{sql.RawBytes("x")}), "parquet writer is closed")
	})
}

func TestParquetWriterFlushesRowGroupByMemoryLimit(t *testing.T) {
	localOptions := newWriterOptions([]WriterOption{
		WithCompression(compress.Codecs.Uncompressed),
		WithDataPageSize(2048),
		WithRowGroupMemoryLimit(4),
	})
	props := parquet.NewWriterProperties(localOptions.writerProperties...)
	require.Equal(t, compress.Codecs.Uncompressed, props.Compression())
	require.EqualValues(t, 2048, props.DataPageSize())
	require.EqualValues(t, 4, localOptions.rowGroupMemoryLimitBytes)

	defaultOptions := defaultWriterOptions()
	defaultProps := parquet.NewWriterProperties(defaultOptions.writerProperties...)
	require.Equal(t, CompressionCodec(DefaultCompressionType), defaultProps.Compression())
	require.EqualValues(t, DefaultRowGroupMemoryLimitBytes, defaultOptions.rowGroupMemoryLimitBytes)

	t.Run("compression policy is centralized here", func(t *testing.T) {
		require.Equal(t, compress.Codecs.Uncompressed, CompressionCodec(compressedio.NoCompression))
		require.Equal(t, compress.Codecs.Gzip, CompressionCodec(compressedio.Gzip))
		require.Equal(t, compress.Codecs.Snappy, CompressionCodec(compressedio.Snappy))
		require.Equal(t, compress.Codecs.Zstd, CompressionCodec(compressedio.Zstd))
		require.Equal(t, CompressionCodec(DefaultCompressionType), CompressionCodec(compressedio.CompressType(255)))
	})

	t.Run("flushes row group by accounted memory bytes", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewWriter(&buf, []*ColumnInfo{
			{Name: "name", DatabaseTypeName: "VARCHAR"},
		}, WithRowGroupMemoryLimit(4))
		require.NoError(t, err)

		require.NoError(t, pw.Write([]sql.RawBytes{sql.RawBytes("abcd")}))
		require.NoError(t, pw.Write([]sql.RawBytes{sql.RawBytes("efgh")}))
		require.NoError(t, pw.Close())

		reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()

		require.EqualValues(t, 2, reader.NumRows())
		require.Equal(t, 2, reader.NumRowGroups())
	})

	t.Run("flush releases payloads across sparse row groups", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewWriter(&buf, []*ColumnInfo{
			{Name: "left", DatabaseTypeName: "TEXT", Nullable: true},
			{Name: "right", DatabaseTypeName: "TEXT", Nullable: true},
			{Name: "decimal", DatabaseTypeName: "DECIMAL", Nullable: true, Precision: 38, Scale: 2},
		})
		require.NoError(t, err)

		groups := [][][]sql.RawBytes{
			{
				{bytes.Repeat([]byte("a"), 64<<10), sql.RawBytes("first"), sql.RawBytes("1.23")},
				{sql.RawBytes("second"), sql.RawBytes("second"), sql.RawBytes("4.56")},
				{sql.RawBytes("third"), sql.RawBytes("third"), sql.RawBytes("7.89")},
			},
			{{nil, sql.RawBytes("next"), nil}},
			{{sql.RawBytes("last"), nil, sql.RawBytes("-1.23")}, {nil, nil, nil}},
		}
		for _, rows := range groups {
			for _, row := range rows {
				require.NoError(t, pw.Write(row))
			}
			require.NoError(t, pw.flushRows())
			require.Zero(t, pw.bufferedRows)
			require.Zero(t, pw.bufferedMemoryBytes)
			require.Nil(t, pw.byteArrayChunk)
			// Empty slices must not keep payloads alive through their backing
			// arrays, including tails left by a row group with fewer values.
			for _, buffer := range pw.buffers {
				for _, value := range buffer.byteArrayValues[:cap(buffer.byteArrayValues)] {
					require.True(t, value == nil, "flushed buffer retains %d payload bytes", len(value))
				}
				for _, value := range buffer.fixedLenByteArrayValues[:cap(buffer.fixedLenByteArrayValues)] {
					require.True(t, value == nil, "flushed buffer retains %d payload bytes", len(value))
				}
			}
		}
		require.NoError(t, pw.Close())

		reader, err := file.NewParquetReader(bytes.NewReader(buf.Bytes()))
		require.NoError(t, err)
		defer reader.Close()
		require.EqualValues(t, 6, reader.NumRows())
		require.Equal(t, len(groups), reader.NumRowGroups())
		for groupIndex, rows := range groups {
			rowGroup := reader.RowGroup(groupIndex)
			for columnIndex := range 2 {
				expected := make([]string, 0)
				levels := make([]int16, len(rows))
				for rowIndex, row := range rows {
					if row[columnIndex] != nil {
						levels[rowIndex] = 1
						expected = append(expected, string(row[columnIndex]))
					}
				}
				readByteArrayColumn(t, rowGroup, columnIndex, len(rows), expected, levels, len(expected))
			}
			chunk, err := rowGroup.Column(2)
			require.NoError(t, err)
			values := make([]parquet.FixedLenByteArray, len(rows))
			levels := make([]int16, len(rows))
			total, valuesRead, err := chunk.(*file.FixedLenByteArrayColumnChunkReader).ReadBatch(
				int64(len(rows)), values, levels, nil)
			require.NoError(t, err)
			require.EqualValues(t, len(rows), total)
			expected := make([]parquet.FixedLenByteArray, 0)
			expectedLevels := make([]int16, len(rows))
			for rowIndex, row := range rows {
				if row[2] == nil {
					continue
				}
				expectedLevels[rowIndex] = 1
				// Expected scaled integers are encoded as 16-byte two's complement.
				encoded := make([]byte, 16)
				switch string(row[2]) {
				case "1.23":
					encoded[15] = 123
				case "4.56":
					encoded[14], encoded[15] = 1, 200
				case "7.89":
					encoded[14], encoded[15] = 3, 21
				case "-1.23":
					for i := range encoded {
						encoded[i] = 0xff
					}
					encoded[15] = 0x85
				}
				expected = append(expected, parquet.FixedLenByteArray(encoded))
			}
			require.Equal(t, expectedLevels, levels)
			require.Equal(t, len(expected), valuesRead)
			require.Equal(t, expected, values[:valuesRead])
		}
	})

	t.Run("payload chunks respect small row group budgets", func(t *testing.T) {
		pw, err := NewWriter(io.Discard, []*ColumnInfo{{Name: "value", DatabaseTypeName: "VARCHAR"}},
			WithRowGroupMemoryLimit(128))
		require.NoError(t, err)
		require.NoError(t, pw.Write([]sql.RawBytes{sql.RawBytes("a")}))
		require.LessOrEqual(t, cap(pw.byteArrayChunk), 128)
		require.NoError(t, pw.Close())
		require.Nil(t, pw.byteArrayChunk)
	})

	t.Run("common values avoid per cell allocations", func(t *testing.T) {
		for _, tc := range []struct {
			name           string
			typeName       string
			value          sql.RawBytes
			maxAllocations float64
		}{
			{name: "integer", typeName: "BIGINT", value: sql.RawBytes("1234567890")},
			{name: "integer32", typeName: "INT", value: sql.RawBytes("1234567890")},
			{name: "double", typeName: "DOUBLE", value: sql.RawBytes("12345.6789")},
			{name: "bytes", typeName: "VARCHAR", value: bytes.Repeat([]byte("x"), 128), maxAllocations: 0.01},
		} {
			t.Run(tc.name, func(t *testing.T) {
				pw, err := NewWriter(io.Discard, []*ColumnInfo{{Name: "value", DatabaseTypeName: tc.typeName}})
				require.NoError(t, err)
				row := []sql.RawBytes{tc.value}
				appendAndReset := func() {
					if err := pw.parseAndAppendRow(row); err != nil {
						panic(err)
					}
					pw.buffers[0].reset()
					pw.bufferedRows = 0
					pw.bufferedMemoryBytes = 0
				}
				// Grow the typed slices before measuring per-value work.
				appendAndReset()
				allocations := testing.AllocsPerRun(1000, appendAndReset)
				require.LessOrEqual(t, allocations, tc.maxAllocations)
				require.NoError(t, pw.Close())
			})
		}
	})

	t.Run("accounts byte-array slice header memory", func(t *testing.T) {
		col := column{columnType: columnType{Physical: parquet.Types.ByteArray}}
		require.EqualValues(
			t,
			byteArraySliceHeaderBytes+4,
			accountColumnValueMemoryBytes(col, parquet.ByteArray([]byte("abcd"))),
		)
	})

	t.Run("accounts fixed-len byte-array slice header memory", func(t *testing.T) {
		col := column{columnType: columnType{Physical: parquet.Types.FixedLenByteArray}}
		require.EqualValues(
			t,
			fixedLenByteArraySliceHeaderBytes+6,
			accountColumnValueMemoryBytes(col, parquet.FixedLenByteArray([]byte("abcdef"))),
		)
	})

	t.Run("accounts primitive and unknown physical types", func(t *testing.T) {
		require.EqualValues(t, 1, accountColumnValueMemoryBytes(column{
			columnType: columnType{Physical: parquet.Types.Boolean},
		}, true))
		require.EqualValues(t, 4, accountColumnValueMemoryBytes(column{
			columnType: columnType{Physical: parquet.Types.Int32},
		}, int32(1)))
		require.EqualValues(t, 8, accountColumnValueMemoryBytes(column{
			columnType: columnType{Physical: parquet.Types.Int64},
		}, int64(1)))
		require.EqualValues(t, 0, accountColumnValueMemoryBytes(column{
			columnType: columnType{Physical: parquet.Types.Int96},
		}, nil))
	})

	t.Run("estimates written bytes plus buffered bytes", func(t *testing.T) {
		var buf bytes.Buffer
		pw, err := NewWriter(&buf, []*ColumnInfo{
			{Name: "name", DatabaseTypeName: "VARCHAR"},
		}, WithRowGroupMemoryLimit(DefaultRowGroupMemoryLimitBytes))
		require.NoError(t, err)

		require.Equal(t, uint64(pw.totalWrittenBytes()), pw.EstimateFileSize())

		require.NoError(t, pw.Write([]sql.RawBytes{sql.RawBytes("abcd")}))
		expected := pw.totalWrittenBytes() + pw.bufferedMemoryBytes
		require.Greater(t, pw.bufferedMemoryBytes, int64(0))
		require.Equal(t, uint64(expected), pw.EstimateFileSize())

		require.NoError(t, pw.flushRows())
		require.Equal(t, uint64(pw.totalWrittenBytes()), pw.EstimateFileSize())
		require.NoError(t, pw.Close())
	})

	t.Run("Close still closes sink when flush fails", func(t *testing.T) {
		sink := &writeFailingCloser{}
		pw, err := NewWriter(sink, []*ColumnInfo{
			{Name: "name", DatabaseTypeName: "VARCHAR"},
		})
		require.NoError(t, err)
		require.NoError(t, pw.Write([]sql.RawBytes{sql.RawBytes("alice")}))

		sink.failWrites = true
		err = pw.Close()
		require.ErrorContains(t, err, errInjectedSinkWriteFailure.Error())
		require.Equal(t, 1, sink.closeCalls)

		require.NoError(t, pw.Close())
		require.Equal(t, 1, sink.closeCalls)
	})
}

func BenchmarkParquetWriterParseAndAppendRow(b *testing.B) {
	for _, tc := range []struct {
		name    string
		columns []*ColumnInfo
		row     []sql.RawBytes
	}{
		{
			name:    "Int64",
			columns: []*ColumnInfo{{Name: "id", DatabaseTypeName: "BIGINT"}},
			row:     []sql.RawBytes{sql.RawBytes("1234567890")},
		},
		{
			name:    "Int32",
			columns: []*ColumnInfo{{Name: "id", DatabaseTypeName: "INT"}},
			row:     []sql.RawBytes{sql.RawBytes("1234567890")},
		},
		{
			name:    "Double",
			columns: []*ColumnInfo{{Name: "ratio", DatabaseTypeName: "DOUBLE"}},
			row:     []sql.RawBytes{sql.RawBytes("12345.6789")},
		},
		{
			name:    "ByteArray",
			columns: []*ColumnInfo{{Name: "value", DatabaseTypeName: "VARCHAR"}},
			row:     []sql.RawBytes{bytes.Repeat([]byte("x"), 128)},
		},
		{
			name:    "Decimal",
			columns: []*ColumnInfo{{Name: "price", DatabaseTypeName: "DECIMAL", Precision: 18, Scale: 2}},
			row:     []sql.RawBytes{sql.RawBytes("123.45")},
		},
		{
			name: "Mixed",
			columns: []*ColumnInfo{
				{Name: "id", DatabaseTypeName: "BIGINT"},
				{Name: "name", DatabaseTypeName: "VARCHAR"},
				{Name: "price", DatabaseTypeName: "DECIMAL", Precision: 18, Scale: 2},
				{Name: "created", DatabaseTypeName: "DATETIME"},
			},
			row: []sql.RawBytes{
				sql.RawBytes("1234567890"), sql.RawBytes("customer"), sql.RawBytes("123.45"),
				sql.RawBytes("2026-12-04 12:34:56.123456"),
			},
		},
	} {
		b.Run(tc.name, func(b *testing.B) {
			pw, err := NewWriter(io.Discard, tc.columns)
			if err != nil {
				b.Fatal(err)
			}
			var rowBytes int64
			for _, value := range tc.row {
				rowBytes += int64(len(value))
			}
			appendAndReset := func() {
				if err := pw.parseAndAppendRow(tc.row); err != nil {
					b.Fatal(err)
				}
				// Isolate conversion from row-group encoding and file I/O.
				for i := range pw.buffers {
					pw.buffers[i].reset()
				}
				pw.bufferedRows = 0
				pw.bufferedMemoryBytes = 0
			}
			appendAndReset()
			b.SetBytes(rowBytes)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				appendAndReset()
			}
			b.StopTimer()
			if err := pw.Close(); err != nil {
				b.Fatal(err)
			}
		})
	}
}

func TestParquetWriterRecoversAfterRowConversionError(t *testing.T) {
	var buf bytes.Buffer
	pw, err := NewWriter(&buf, []*ColumnInfo{
		{Name: "id", DatabaseTypeName: "INT"},
		{Name: "flag", DatabaseTypeName: "INT"},
	})
	require.NoError(t, err)

	require.NoError(t, pw.Write([]sql.RawBytes{
		sql.RawBytes("1"),
		sql.RawBytes("10"),
	}))
	err = pw.Write([]sql.RawBytes{
		sql.RawBytes("2"),
		sql.RawBytes("bad-int"),
	})
	require.Error(t, err)
	require.ErrorContains(t, err, "convert parquet column flag")
	require.Error(t, pw.Close())

	t.Run("Write validates row length and required NULL", func(t *testing.T) {
		var localBuf bytes.Buffer
		localPW, err := NewWriter(&localBuf, []*ColumnInfo{
			{Name: "id", DatabaseTypeName: "INT"},
			{Name: "name", DatabaseTypeName: "VARCHAR"},
		})
		require.NoError(t, err)

		err = localPW.Write([]sql.RawBytes{
			sql.RawBytes("1"),
		})
		require.ErrorContains(t, err, "parquet row has 1 values, expected 2")

		err = localPW.Write([]sql.RawBytes{
			nil,
			sql.RawBytes("alice"),
		})
		require.ErrorContains(t, err, "required column receives NULL")

		require.NoError(t, localPW.Close())
	})

	t.Run("plain numbers reject invalid and overflowing input", func(t *testing.T) {
		for _, tc := range []struct {
			typeName string
			invalid  []sql.RawBytes
		}{
			{
				typeName: "BIGINT",
				invalid: []sql.RawBytes{
					sql.RawBytes("9223372036854775808"), sql.RawBytes("-9223372036854775809"),
					sql.RawBytes("not-integer"), nil,
				},
			},
			{
				typeName: "INT",
				invalid: []sql.RawBytes{
					sql.RawBytes("2147483648"), sql.RawBytes("-2147483649"), sql.RawBytes("not-integer"), nil,
				},
			},
			{
				typeName: "DOUBLE",
				invalid: []sql.RawBytes{
					sql.RawBytes("1e10000"), sql.RawBytes("-1e10000"), sql.RawBytes("not-number"), nil,
				},
			},
		} {
			for _, raw := range tc.invalid {
				pw, err := NewWriter(io.Discard, []*ColumnInfo{{Name: "value", DatabaseTypeName: tc.typeName}})
				require.NoError(t, err)
				require.ErrorContains(t, pw.Write([]sql.RawBytes{raw}), "convert parquet column value")
				require.NoError(t, pw.Close())
			}
		}
	})

	t.Run("newColumnBuffer and appendColumnValue validate unsupported cases", func(t *testing.T) {
		_, err := newColumnBuffer(column{
			ColumnInfo: ColumnInfo{Name: "f"},
			columnType: columnType{
				Physical:   parquet.Types.FixedLenByteArray,
				TypeLength: 0,
			},
		}, 1)
		require.ErrorContains(t, err, "invalid fixed-size byte width")

		_, err = newColumnBuffer(column{
			ColumnInfo: ColumnInfo{Name: "u"},
			columnType: columnType{
				Physical: parquet.Types.Int96,
			},
		}, 1)
		require.ErrorContains(t, err, "unsupported parquet physical type")

		_, err = newColumnBuffers([]column{
			{
				ColumnInfo: ColumnInfo{Name: "bad"},
				columnType: columnType{
					Physical:   parquet.Types.FixedLenByteArray,
					TypeLength: 0,
				},
			},
		}, 1)
		require.ErrorContains(t, err, "init parquet buffer for column bad")

		err = appendColumnValue(&columnBuffer{}, column{
			columnType: columnType{Physical: parquet.Types.Int96},
		}, nil)
		require.ErrorContains(t, err, "unsupported parquet physical type")
	})

	t.Run("newColumnBuffer initializes supported float and double columns", func(t *testing.T) {
		floatBuffer, err := newColumnBuffer(column{
			ColumnInfo: ColumnInfo{Name: "f"},
			columnType: columnType{
				Physical: parquet.Types.Float,
			},
		}, 2)
		require.NoError(t, err)
		require.NotNil(t, floatBuffer.float32Values)

		doubleBuffer, err := newColumnBuffer(column{
			ColumnInfo: ColumnInfo{Name: "d"},
			columnType: columnType{
				Physical: parquet.Types.Double,
			},
		}, 2)
		require.NoError(t, err)
		require.NotNil(t, doubleBuffer.float64Values)
	})

	t.Run("writeColumnBatch handles float32 and float64 writers", func(t *testing.T) {
		newFloatSchema := func(physical parquet.Type, name string) *schema.GroupNode {
			field, err := schema.NewPrimitiveNode(name, parquet.Repetitions.Required, physical, -1, -1)
			require.NoError(t, err)
			root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, []schema.Node{field}, -1)
			require.NoError(t, err)
			return root
		}

		t.Run("float32 writer", func(t *testing.T) {
			var out bytes.Buffer
			writer := file.NewParquetWriter(&out, newFloatSchema(parquet.Types.Float, "f32"))
			rowGroupWriter := writer.AppendRowGroup()
			columnWriter, err := rowGroupWriter.NextColumn()
			require.NoError(t, err)

			err = writeColumnBatch(columnWriter, column{
				columnType: columnType{Physical: parquet.Types.Float},
			}, columnBuffer{
				float32Values: []float32{1.5},
			})
			require.NoError(t, err)
			require.NoError(t, columnWriter.Close())
			require.NoError(t, rowGroupWriter.Close())
			require.NoError(t, writer.Close())
		})

		t.Run("float64 writer", func(t *testing.T) {
			var out bytes.Buffer
			writer := file.NewParquetWriter(&out, newFloatSchema(parquet.Types.Double, "f64"))
			rowGroupWriter := writer.AppendRowGroup()
			columnWriter, err := rowGroupWriter.NextColumn()
			require.NoError(t, err)

			err = writeColumnBatch(columnWriter, column{
				columnType: columnType{Physical: parquet.Types.Double},
			}, columnBuffer{
				float64Values: []float64{2.5},
			})
			require.NoError(t, err)
			require.NoError(t, columnWriter.Close())
			require.NoError(t, rowGroupWriter.Close())
			require.NoError(t, writer.Close())
		})
	})

	t.Run("writeColumnBatch returns error for unsupported concrete writer type", func(t *testing.T) {
		var out bytes.Buffer
		pw, err := NewWriter(&out, []*ColumnInfo{
			{Name: "id", DatabaseTypeName: "INT"},
		})
		require.NoError(t, err)

		rowGroupWriter := pw.writer.AppendRowGroup()
		columnWriter, err := rowGroupWriter.NextColumn()
		require.NoError(t, err)

		err = writeColumnBatch(wrappedColumnChunkWriter{ColumnChunkWriter: columnWriter}, column{
			columnType: columnType{Physical: parquet.Types.Int32},
		}, columnBuffer{
			int32Values: []int32{1},
		})
		require.ErrorContains(t, err, "unsupported column chunk writer")

		require.NoError(t, columnWriter.Close())
		require.NoError(t, rowGroupWriter.Close())
		require.NoError(t, pw.writer.Close())
	})
}
