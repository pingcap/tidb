// Copyright 2023 PingCAP, Inc.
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
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"math/big"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	backuppb "github.com/pingcap/kvproto/pkg/brpb"
	"github.com/pingcap/tidb/pkg/dumpformat/parsedef"
	"github.com/pingcap/tidb/pkg/dumpformat/testutils"
	"github.com/pingcap/tidb/pkg/objstore"
	"github.com/pingcap/tidb/pkg/objstore/objectio"
	"github.com/pingcap/tidb/pkg/objstore/recording"
	"github.com/pingcap/tidb/pkg/objstore/s3store"
	"github.com/pingcap/tidb/pkg/objstore/storeapi"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/table"
	"github.com/pingcap/tidb/pkg/testkit/testfailpoint"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newParquetS3StoreForTest(
	t *testing.T,
	fileName string,
	data []byte,
) (storeapi.Storage, *recording.AccessStats) {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, fileName, time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(server.Close)

	accessStats := &recording.AccessStats{}
	store, err := s3store.NewS3Storage(context.Background(), &backuppb.S3{
		Endpoint:        server.URL,
		Region:          "us-east-1",
		Bucket:          "bucket",
		AccessKey:       "access-key",
		SecretAccessKey: "secret-access-key",
		ForcePathStyle:  true,
		Provider:        "minio",
	}, &storeapi.Options{AccessRecording: accessStats})
	require.NoError(t, err)
	t.Cleanup(store.Close)
	return store, accessStats
}

func newParquetParserForTest(
	ctx context.Context,
	t *testing.T,
	dir string,
	fileName string,
	fileSize int64,
	meta FileMeta,
) *Parser {
	t.Helper()

	store, err := objstore.NewLocalStorage(dir)
	require.NoError(t, err)

	parser, err := NewParser(ctx, store, func(ctx context.Context) (io.ReadSeekCloser, error) {
		return store.Open(ctx, fileName, nil)
	}, fileName, fileSize, meta)
	require.NoError(t, err)

	t.Cleanup(func() {
		require.NoError(t, parser.Close())
	})
	return parser
}

func newInt96FromUnixNanos(nanoseconds int64) parquet.Int96 {
	nanosPerDay := int64(24 * time.Hour)
	dayOffset := floorDivInt64(nanoseconds, nanosPerDay)
	nanosOfDay := floorModInt64(nanoseconds, nanosPerDay)
	day := uint32(dayOffset + julianDayOfUnixEpoch)
	var b [12]byte
	binary.LittleEndian.PutUint64(b[:8], uint64(nanosOfDay))
	binary.LittleEndian.PutUint32(b[8:], day)
	return parquet.Int96(b)
}

func TestParquetParser(t *testing.T) {
	pc := []testutils.ParquetColumn{
		{
			Name:      "sS",
			Type:      parquet.Types.ByteArray,
			Converted: schema.ConvertedTypes.UTF8,
			Gen: func(numRows int) (any, []int16) {
				defLevel := make([]int16, numRows)
				data := make([]parquet.ByteArray, numRows)
				for i := range numRows {
					s := strconv.Itoa(i)
					data[i] = parquet.ByteArray(s)
					defLevel[i] = 1
				}
				return data, defLevel
			},
		},
		{
			Name:      "a_A",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.Int64,
			Gen: func(numRows int) (any, []int16) {
				defLevel := make([]int16, numRows)
				data := make([]int64, numRows)
				for i := range numRows {
					data[i] = int64(i)
					defLevel[i] = 1
				}
				return data, defLevel
			},
		},
	}

	dir := t.TempDir()
	name := "test123.parquet"
	testutils.WriteParquetFile(dir, name, pc, 100)

	reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})

	require.Equal(t, []string{"ss", "a_a"}, reader.Columns())

	verifyRow := func(i int) {
		require.Equal(t, int64(i+1), reader.lastRow.RowID)
		require.Len(t, reader.lastRow.Row, 2)
		require.Equal(t, types.NewCollationStringDatum(strconv.Itoa(i), "utf8mb4_bin"), reader.lastRow.Row[0])
		require.Equal(t, types.NewIntDatum(int64(i)), reader.lastRow.Row[1])
	}

	// test read some rows
	for i := range 10 {
		require.NoError(t, reader.ReadRow())
		verifyRow(i)
	}

	require.NoError(t, reader.SetPos(15, 15))
	require.NoError(t, reader.ReadRow())
	verifyRow(15)

	require.NoError(t, reader.SetPos(80, 80))
	for i := 80; i < 100; i++ {
		require.NoError(t, reader.ReadRow())
		verifyRow(i)
	}

	require.ErrorIs(t, reader.ReadRow(), io.EOF)

	t.Run("unsupported_writer_option_is_rejected_before_create", func(t *testing.T) {
		dir := t.TempDir()
		fileName := "unsupported-option.parquet"
		err := testutils.WriteParquetFile(dir, fileName, pc, 1, struct{}{})
		require.ErrorContains(t, err, "unsupported parquet writer option type")

		_, statErr := os.Stat(filepath.Join(dir, fileName))
		require.True(t, os.IsNotExist(statErr), "unexpected file state: %v", statErr)
	})
}

func TestParquetParserLogicalTimeNanos(t *testing.T) {
	const nanosPerDay = int64(24 * time.Hour)
	values := []int64{
		nanosPerDay - 501,
		nanosPerDay - 500,
	}
	pc := []testutils.ParquetColumn{{
		Name:    "time_nanos",
		Type:    parquet.Types.Int64,
		Logical: schema.NewTimeLogicalType(false, schema.TimeUnitNanos),
		Gen: func(_ int) (any, []int16) {
			return values, []int16{1, 1}
		},
	}}

	dir := t.TempDir()
	name := "logical-time-nanos.parquet"
	require.NoError(t, testutils.WriteParquetFile(dir, name, pc, len(values)))

	reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})
	logicalType, ok := reader.colTypes[0].logicalType.(schema.TimeLogicalType)
	require.True(t, ok)
	require.Equal(t, schema.TimeUnitNanos, logicalType.TimeUnit())

	for _, expected := range []string{"23:59:59.999999", "24:00:00.000000"} {
		require.NoError(t, reader.ReadRow())
		datum := reader.lastRow.Row[0]
		require.Equal(t, types.KindMysqlDuration, datum.Kind())
		require.Equal(t, expected, datum.GetMysqlDuration().String())
	}
}

func TestParquetParserMultipleRowGroup(t *testing.T) {
	pc := []testutils.ParquetColumn{
		{
			Name:      "v",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.Int64,
			Gen: func(numRows int) (any, []int16) {
				defLevel := make([]int16, numRows)
				data := make([]int64, numRows)
				for i := range numRows {
					defLevel[i] = 1
					data[i] = int64(i)
				}
				return data, defLevel
			},
		},
		{
			Name:      "late_v",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.Int64,
			Gen: func(numRows int) (any, []int16) {
				defLevel := make([]int16, numRows)
				data := make([]int64, numRows)
				for i := range numRows {
					defLevel[i] = 1
					data[i] = int64(i * 2)
				}
				return data, defLevel
			},
		},
	}

	dir := t.TempDir()
	fileName := "multi-row-group.parquet"
	err := testutils.WriteParquetFile(
		dir,
		fileName,
		pc,
		50,
		parquet.WithMaxRowGroupLength(9),
	)
	require.NoError(t, err)

	info, err := os.Stat(filepath.Join(dir, fileName))
	require.NoError(t, err)
	for _, tc := range []struct {
		name                  string
		fileSize              int64
		stream                bool
		expectWholeFileLoaded bool
	}{
		{name: "row-group-preload"},
		{name: "whole-file-preload", fileSize: info.Size(), expectWholeFileLoaded: true},
		{name: "per-column-streaming", stream: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.stream {
				originalThreshold := rowGroupInMemoryThreshold
				rowGroupInMemoryThreshold = 1
				defer func() { rowGroupInMemoryThreshold = originalThreshold }()
			}

			parser := newParquetParserForTest(context.Background(), t, dir, fileName, tc.fileSize, FileMeta{})
			require.Greater(t, parser.fileMeta.NumRowGroups(), 1)
			if tc.expectWholeFileLoaded {
				require.NotNil(t, parser.preloadBase)
			}

			previousScannedPos, err := parser.ScannedPos()
			require.NoError(t, err)
			require.Zero(t, previousScannedPos)
			for i := range 50 {
				require.NoError(t, parser.ReadRow())
				require.Equal(t, int64(i), parser.LastRow().Row[0].GetInt64())
				require.Equal(t, int64(i*2), parser.LastRow().Row[1].GetInt64())

				scannedPos, err := parser.ScannedPos()
				require.NoError(t, err)
				require.Equal(t, info.Size()*int64(i+1)/50, scannedPos)
				require.GreaterOrEqual(t, scannedPos, previousScannedPos)
				require.LessOrEqual(t, scannedPos, info.Size())
				previousScannedPos = scannedPos

				last := parser.LastRow()
				parser.RecycleRow(last)
			}
			finalScannedPos, err := parser.ScannedPos()
			require.NoError(t, err)
			require.Equal(t, info.Size(), finalScannedPos)
			require.ErrorIs(t, parser.ReadRow(), io.EOF)
		})
	}
}

func writeParquetRowGroupsForTest(t *testing.T, path string, rowGroupSizes []int) {
	t.Helper()

	column, err := schema.NewPrimitiveNodeConverted(
		"v", parquet.Repetitions.Required, parquet.Types.Int64, schema.ConvertedTypes.Int64, -1, -1, -1, -1)
	require.NoError(t, err)
	root, err := schema.NewGroupNode("schema", parquet.Repetitions.Required, schema.FieldList{column}, -1)
	require.NoError(t, err)

	f, err := os.Create(path)
	require.NoError(t, err)
	writer := file.NewParquetWriter(f, root)
	nextValue := int64(0)
	for _, size := range rowGroupSizes {
		values := make([]int64, size)
		for i := range values {
			values[i] = nextValue
			nextValue++
		}
		rowGroupWriter := writer.AppendRowGroup()
		columnWriter, err := rowGroupWriter.NextColumn()
		require.NoError(t, err)
		int64Writer, ok := columnWriter.(*file.Int64ColumnChunkWriter)
		require.True(t, ok)
		_, err = int64Writer.WriteBatch(values, nil, nil)
		require.NoError(t, err)
		require.NoError(t, columnWriter.Close())
		require.NoError(t, rowGroupWriter.Close())
	}
	require.NoError(t, writer.Close())
}

func TestParquetParserEmptyRowGroups(t *testing.T) {
	const (
		fileName      = "empty-row-groups.parquet"
		denseFileName = "no-empty-row-groups.parquet"
	)
	ctx := context.Background()

	for _, layout := range []struct {
		name          string
		rowGroupSizes []int
	}{
		{name: "leading", rowGroupSizes: []int{0, 0, 5}},
		{name: "middle", rowGroupSizes: []int{5, 0, 5}},
		{name: "consecutive", rowGroupSizes: []int{5, 0, 0, 5, 0, 5}},
		{name: "trailing", rowGroupSizes: []int{5, 0, 0}},
		{name: "only-empty", rowGroupSizes: []int{0, 0}},
	} {
		dir := t.TempDir()
		writeParquetRowGroupsForTest(t, filepath.Join(dir, fileName), layout.rowGroupSizes)
		info, err := os.Stat(filepath.Join(dir, fileName))
		require.NoError(t, err)
		// The same rows without empty row groups give the expected statistics.
		denseRowGroupSizes := slices.DeleteFunc(slices.Clone(layout.rowGroupSizes), func(size int) bool { return size == 0 })
		writeParquetRowGroupsForTest(t, filepath.Join(dir, denseFileName), denseRowGroupSizes)
		totalRows := 5 * len(denseRowGroupSizes)

		store, err := objstore.NewLocalStorage(dir)
		require.NoError(t, err)

		for _, mode := range []struct {
			name     string
			fileSize int64
			stream   bool
		}{
			{name: "row-group-preload"},
			{name: "whole-file-preload", fileSize: info.Size()},
			{name: "per-column-streaming", stream: true},
		} {
			t.Run(layout.name+"/"+mode.name, func(t *testing.T) {
				if mode.stream {
					originalThreshold := rowGroupInMemoryThreshold
					rowGroupInMemoryThreshold = 1
					defer func() { rowGroupInMemoryThreshold = originalThreshold }()
				}

				// Read from every position, as an import resumed from a checkpoint does.
				for startRow := range totalRows + 1 {
					parser := newParquetParserForTest(ctx, t, dir, fileName, mode.fileSize, FileMeta{})
					require.Equal(t, mode.fileSize > 0, parser.preloadBase != nil)
					require.NoError(t, parser.SetPos(int64(startRow), int64(startRow)))
					for i := startRow; i < totalRows; i++ {
						require.NoError(t, parser.ReadRow())
						require.Equal(t, int64(i), parser.LastRow().Row[0].GetInt64())
						require.Equal(t, int64(i+1), parser.LastRow().RowID)
					}
					require.ErrorIs(t, parser.ReadRow(), io.EOF)
					require.ErrorIs(t, parser.ReadRow(), io.EOF)
					scannedPos, err := parser.ScannedPos()
					require.NoError(t, err)
					require.Equal(t, info.Size(), scannedPos)
				}

				rowCount, avgRowSize, err := SampleStatisticsFromParquet(ctx, fileName, store)
				require.NoError(t, err)
				denseRowCount, denseAvgRowSize, err := SampleStatisticsFromParquet(ctx, denseFileName, store)
				require.NoError(t, err)
				require.EqualValues(t, totalRows, rowCount)
				require.Equal(t, denseRowCount, rowCount)
				require.Equal(t, denseAvgRowSize, avgRowSize)

				peakMemory, err := EstimateParquetReaderMemory(ctx, store, fileName, 0)
				require.NoError(t, err)
				densePeakMemory, err := EstimateParquetReaderMemory(ctx, store, denseFileName, 0)
				require.NoError(t, err)
				require.Equal(t, densePeakMemory, peakMemory)
			})
		}
	}
}

func TestParquetScannedPosByReadRows(t *testing.T) {
	fileMeta := &metadata.FileMetaData{}
	parser := &Parser{fileMeta: fileMeta}
	for _, tc := range []struct {
		name      string
		fileSize  int64
		readRows  int64
		totalRows int64
		expected  int64
	}{
		{name: "no-rows-read", fileSize: 101, totalRows: 10, expected: 0},
		{name: "partial", fileSize: 101, readRows: 4, totalRows: 10, expected: 40},
		{name: "complete", fileSize: 101, readRows: 10, totalRows: 10, expected: 101},
		{name: "empty-file", fileSize: 101, totalRows: 0, expected: 101},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fileMeta.SetSourceFileSize(tc.fileSize)
			parser.totalReadRows = tc.readRows
			parser.totalRows = tc.totalRows

			pos, err := parser.ScannedPos()
			require.NoError(t, err)
			require.Equal(t, tc.expected, pos)
		})
	}

	const largeFileSize = int64(10 << 30)
	fileMeta.SetSourceFileSize(largeFileSize)
	parser.totalRows = 97
	previous := int64(0)
	for readRows := int64(0); readRows <= parser.totalRows; readRows++ {
		parser.totalReadRows = readRows
		pos, err := parser.ScannedPos()
		require.NoError(t, err)
		require.GreaterOrEqual(t, pos, previous)
		require.LessOrEqual(t, pos, largeFileSize)
		previous = pos
	}
}

func TestParquetVariousTypes(t *testing.T) {
	t.Run("logical_uuid_keeps_legacy_byte_conversion", func(t *testing.T) {
		const uuidLen = 16
		rawUUID := parquet.FixedLenByteArray("0123456789abcdef")
		pc := []testutils.ParquetColumn{{
			Name:    "uuid",
			Type:    parquet.Types.FixedLenByteArray,
			TypeLen: uuidLen,
			Logical: schema.UUIDLogicalType{},
			Gen: func(_ int) (any, []int16) {
				return []parquet.FixedLenByteArray{rawUUID}, []int16{1}
			},
		}}
		dir := t.TempDir()
		name := "logical-uuid.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})
		require.NoError(t, reader.ReadRow())
		require.Equal(t, string(rawUUID), reader.lastRow.Row[0].GetString())
	})

	t.Run("rejects_unsupported_logical_type_compatibility_bridge", func(t *testing.T) {
		convertedTypes := []schema.ConvertedType{
			schema.ConvertedTypes.Map,
			schema.ConvertedTypes.MapKeyValue,
			schema.ConvertedTypes.List,
			schema.ConvertedTypes.Interval,
			schema.ConvertedTypes.NA,
		}
		for _, convertedType := range convertedTypes {
			t.Run(convertedType.String(), func(t *testing.T) {
				logicalType := convertedType.ToLogicalType(schema.DecimalMetadata{})
				err := validateParquetLogicalType(logicalType, parquet.Types.ByteArray, -1)
				require.ErrorContains(t, err, "unsupported parquet logical type")
			})
		}

		for _, logicalType := range []schema.LogicalType{
			schema.Float16LogicalType{},
			schema.VariantLogicalType{},
		} {
			t.Run(logicalType.String(), func(t *testing.T) {
				err := validateParquetLogicalType(logicalType, parquet.Types.FixedLenByteArray, 2)
				require.ErrorContains(t, err, "unsupported parquet logical type")
			})
		}
	})

	t.Run("logical_null_all_values_are_null", func(t *testing.T) {
		pc := []testutils.ParquetColumn{{
			Name:    "always_null",
			Type:    parquet.Types.Int32,
			Logical: schema.NullLogicalType{},
			Gen: func(_ int) (any, []int16) {
				return []int32{0, 0}, []int16{0, 0}
			},
		}}
		dir := t.TempDir()
		name := "logical-null.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 2))

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})
		for range 2 {
			require.NoError(t, reader.ReadRow())
			require.True(t, reader.lastRow.Row[0].IsNull())
		}
	})

	t.Run("logical_null_non_null_value_is_rejected", func(t *testing.T) {
		testCases := []struct {
			name   string
			typeID parquet.Type
			values any
		}{
			{name: "boolean", typeID: parquet.Types.Boolean, values: []bool{true}},
			{name: "int32", typeID: parquet.Types.Int32, values: []int32{1}},
			{name: "int64", typeID: parquet.Types.Int64, values: []int64{1}},
			{name: "float", typeID: parquet.Types.Float, values: []float32{1}},
			{name: "double", typeID: parquet.Types.Double, values: []float64{1}},
			{name: "int96", typeID: parquet.Types.Int96, values: []parquet.Int96{{}}},
		}
		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				pc := []testutils.ParquetColumn{{
					Name:    "malformed_null",
					Type:    tc.typeID,
					Logical: schema.NullLogicalType{},
					Gen: func(_ int) (any, []int16) {
						return tc.values, []int16{1}
					},
				}}
				dir := t.TempDir()
				name := "logical-null-malformed.parquet"
				require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

				reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})
				require.ErrorContains(t, reader.ReadRow(), "unsupported parquet logical type Null")
			})
		}
	})

	t.Run("rejects_inapplicable_logical_type", func(t *testing.T) {
		err := validateParquetLogicalType(
			schema.NewTimeLogicalType(false, schema.TimeUnitNanos),
			parquet.Types.Int32,
			-1,
		)
		require.ErrorContains(t, err, "not applicable")
	})

	t.Run("rejects_nested_repeated_schema", func(t *testing.T) {
		element, err := schema.NewPrimitiveNodeConverted(
			"element", parquet.Repetitions.Required, parquet.Types.Int32,
			schema.ConvertedTypes.None, -1, 0, 0, -1)
		require.NoError(t, err)
		listGroup, err := schema.NewGroupNode(
			"list", parquet.Repetitions.Repeated, schema.FieldList{element}, -1)
		require.NoError(t, err)
		list, err := schema.NewGroupNodeLogical(
			"values", parquet.Repetitions.Optional, schema.FieldList{listGroup},
			schema.NewListLogicalType(), -1)
		require.NoError(t, err)
		root, err := schema.NewGroupNode(
			"schema", parquet.Repetitions.Required, schema.FieldList{list}, -1)
		require.NoError(t, err)

		dir := t.TempDir()
		name := "logical-list.parquet"
		out, err := os.Create(filepath.Join(dir, name))
		require.NoError(t, err)
		require.NoError(t, file.NewParquetWriter(out, root).Close())

		store, err := objstore.NewLocalStorage(dir)
		require.NoError(t, err)
		defer store.Close()
		_, err = NewParser(context.Background(), store, func(ctx context.Context) (io.ReadSeekCloser, error) {
			return store.Open(ctx, name, nil)
		}, name, 0, FileMeta{})
		require.ErrorContains(t, err, "nested or repeated Parquet fields are unsupported")
	})

	t.Run("logical_timestamp_nanos_ignores_spark_rebase_marker", func(t *testing.T) {
		meta := metadata.NewKeyValueMetadata()
		require.NoError(t, meta.Append(sparkLegacyDateTimeMetadataKey, ""))
		require.NoError(t, meta.Append(sparkTimeZoneMetadataKey, "UTC"))
		const nanos = int64(1603963672356956000)
		pc := []testutils.ParquetColumn{
			{
				Name:    "timestamp_nanos_adjusted",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(true, schema.TimeUnitNanos),
				Gen: func(_ int) (any, []int16) {
					return []int64{nanos}, []int16{1}
				},
			},
			{
				Name:    "timestamp_nanos_local",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitNanos),
				Gen: func(_ int) (any, []int16) {
					return []int64{nanos}, []int16{1}
				},
			},
		}
		dir := t.TempDir()
		name := "logical-timestamp-nanos-spark-rebase.parquet"
		require.NoError(t, testutils.WriteParquetFile(
			dir, name, pc, 1,
			parquet.WithCreatedBy("parquet-mr version 1.10.1"),
			file.WithWriteMetadata(meta),
		))

		store, err := objstore.NewLocalStorage(dir)
		require.NoError(t, err)
		defer store.Close()
		asiaShanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)
		reader, err := NewParser(context.Background(), store, func(ctx context.Context) (io.ReadSeekCloser, error) {
			return store.Open(ctx, name, nil)
		}, name, 0, FileMeta{Loc: asiaShanghai})
		require.NoError(t, err)
		for _, colType := range reader.colTypes {
			require.Empty(t, colType.sparkRebaseMicros.timeZoneID)
		}
		require.NoError(t, reader.ReadRow())

		expected := []time.Time{
			time.Date(2020, 10, 29, 17, 27, 52, 356956000, time.UTC),
			time.Date(2020, 10, 29, 9, 27, 52, 356956000, time.UTC),
		}
		for i, expectedTime := range expected {
			got, err := reader.lastRow.Row[i].GetMysqlTime().GoTime(time.UTC)
			require.NoError(t, err)
			require.Equal(t, expectedTime, got)
		}
	})

	t.Run("logical_uint32_preserves_high_bits", func(t *testing.T) {
		physicalValues := []int32{0, int32(1<<31 - 1), int32(-1 << 31), -1}
		pc := []testutils.ParquetColumn{{
			Name:    "u32",
			Type:    parquet.Types.Int32,
			Logical: schema.NewIntLogicalType(32, false),
			Gen: func(_ int) (any, []int16) {
				return physicalValues, []int16{1, 1, 1, 1}
			},
		}}

		dir := t.TempDir()
		name := "logical-uint32.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, len(physicalValues)))
		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})

		for _, expected := range []uint64{0, 2147483647, 2147483648, 4294967295} {
			require.NoError(t, reader.ReadRow())
			require.Equal(t, expected, reader.lastRow.Row[0].GetUint64())
		}
	})

	t.Run("timestamp_and_decimal", func(t *testing.T) {
		pc := []testutils.ParquetColumn{
			{
				Name:      "date",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.Date,
				Gen: func(_ int) (any, []int16) {
					return []int32{18564}, []int16{1} // 2020-10-29
				},
			},
			{
				Name:      "timemillis",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.TimeMillis,
				Gen: func(_ int) (any, []int16) {
					return []int32{62775123}, []int16{1} // 1970-01-01 17:26:15.123Z
				},
			},
			{
				Name:      "timemicros",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.TimeMicros,
				Gen: func(_ int) (any, []int16) {
					return []int64{62775123456}, []int16{1} // 1970-01-01 17:26:15.123456Z
				},
			},
			{
				Name:      "timestampmillis",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.TimestampMillis,
				Gen: func(_ int) (any, []int16) {
					return []int64{1603963672356}, []int16{1} // 2020-10-29T09:27:52.356Z
				},
			},
			{
				Name:      "timestampmicros",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.TimestampMicros,
				Gen: func(_ int) (any, []int16) {
					return []int64{1603963672356956}, []int16{1} // 2020-10-29T09:27:52.356956Z
				},
			},
			{
				Name:      "timestampmicros2",
				Type:      parquet.Types.Int96,
				Converted: schema.ConvertedTypes.None,
				Gen: func(_ int) (any, []int16) {
					// also 2020-10-29T09:27:52.356956Z, but stored in Int96
					return []parquet.Int96{newInt96(1603963672356956)}, []int16{1}
				},
			},
			{
				Name:      "decimal1",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 9,
				Scale:     2,
				Gen: func(_ int) (any, []int16) {
					return []int32{-12345678}, []int16{1} // -123456.78,
				},
			},
			{
				Name:      "decimal2",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 4,
				Scale:     4,
				Gen: func(_ int) (any, []int16) {
					return []int32{456}, []int16{1} // 0.0456
				},
			},
			{
				Name:      "decimal3",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 18,
				Scale:     2,
				Gen: func(_ int) (any, []int16) {
					return []int64{123456789012345678}, []int16{1} // 1234567890123456.78,
				},
			},
			{
				Name:      "decimal6",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 4,
				Scale:     4,
				Gen: func(_ int) (any, []int16) {
					return []int32{-1}, []int16{1} // -0.0001
				},
			},
		}

		dir := t.TempDir()
		name := "test123.parquet"
		testutils.WriteParquetFile(dir, name, pc, 1)

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: time.UTC})

		require.Len(t, reader.colNames, 10)
		require.NoError(t, reader.ReadRow())

		// TODO(joechenrh): for now we don't find a simple way to convert int directly
		// to decimal datum, so here we just check the string values.
		// Remember to also update the expected values below if the implementation changes.
		expectedStringValues := []string{
			"2020-10-29",
			"17:26:15.123000",
			"17:26:15.123456",
			"2020-10-29 09:27:52.356Z",
			"2020-10-29 09:27:52.356956Z",
			"2020-10-29 09:27:52.356956Z",
			"-123456.78", "0.0456", "1234567890123456.78", "-0.0001",
		}
		expectedTypes := []byte{
			mysql.TypeDate, mysql.TypeDuration, mysql.TypeDuration,
			mysql.TypeTimestamp, mysql.TypeTimestamp, mysql.TypeTimestamp,
			mysql.TypeNewDecimal, mysql.TypeNewDecimal, mysql.TypeNewDecimal, mysql.TypeNewDecimal,
		}

		row := reader.lastRow.Row
		require.Len(t, expectedStringValues, len(row))

		for i, s := range expectedStringValues {
			if expectedTypes[i] == mysql.TypeNewDecimal {
				require.Equal(t, s, row[i].GetMysqlDecimal().String())
				continue
			}
			tp := types.NewFieldType(expectedTypes[i])
			if expectedTypes[i] == mysql.TypeTimestamp || expectedTypes[i] == mysql.TypeDuration {
				tp.SetDecimal(6)
			}
			expectedDatum, err := table.CastColumnValueWithStrictMode(types.NewStringDatum(s), tp)
			require.NoError(t, err)
			require.Equal(t, expectedDatum, row[i])
		}
	})

	t.Run("logical_timestamp_adjustment", func(t *testing.T) {
		asiaShanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)

		const timestampMillis = int64(1603963672356)
		const timestampMicros = int64(1603963672356956)
		pc := []testutils.ParquetColumn{
			{
				Name:    "timestamp_millis_instant",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(true, schema.TimeUnitMillis),
				Gen: func(_ int) (any, []int16) {
					return []int64{timestampMillis}, []int16{1}
				},
			},
			{
				Name:    "timestamp_micros_instant",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(true, schema.TimeUnitMicros),
				Gen: func(_ int) (any, []int16) {
					return []int64{timestampMicros}, []int16{1}
				},
			},
			{
				Name:    "timestamp_millis_local",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitMillis),
				Gen: func(_ int) (any, []int16) {
					return []int64{timestampMillis}, []int16{1}
				},
			},
			{
				Name:    "timestamp_micros_local",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitMicros),
				Gen: func(_ int) (any, []int16) {
					return []int64{timestampMicros}, []int16{1}
				},
			},
		}

		dir := t.TempDir()
		name := "logical-timestamps.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: asiaShanghai})
		require.Equal(t, schema.TimeUnitMillis, reader.colTypes[0].logicalType.(schema.TimestampLogicalType).TimeUnit())
		require.Equal(t, schema.TimeUnitMicros, reader.colTypes[1].logicalType.(schema.TimestampLogicalType).TimeUnit())
		require.Equal(t, schema.TimeUnitMillis, reader.colTypes[2].logicalType.(schema.TimestampLogicalType).TimeUnit())
		require.Equal(t, schema.TimeUnitMicros, reader.colTypes[3].logicalType.(schema.TimestampLogicalType).TimeUnit())
		require.True(t, reader.colTypes[0].logicalType.(schema.TimestampLogicalType).IsAdjustedToUTC())
		require.True(t, reader.colTypes[1].logicalType.(schema.TimestampLogicalType).IsAdjustedToUTC())
		require.False(t, reader.colTypes[2].logicalType.(schema.TimestampLogicalType).IsAdjustedToUTC())
		require.False(t, reader.colTypes[3].logicalType.(schema.TimestampLogicalType).IsAdjustedToUTC())

		require.NoError(t, reader.ReadRow())
		row := reader.lastRow.Row
		require.Len(t, row, 4)
		expected := []time.Time{
			time.Date(2020, 10, 29, 17, 27, 52, 356000000, time.UTC),
			time.Date(2020, 10, 29, 17, 27, 52, 356956000, time.UTC),
			time.Date(2020, 10, 29, 9, 27, 52, 356000000, time.UTC),
			time.Date(2020, 10, 29, 9, 27, 52, 356956000, time.UTC),
		}
		for i, want := range expected {
			got, err := row[i].GetMysqlTime().GoTime(time.UTC)
			require.NoError(t, err)
			require.Equal(t, want, got)
		}
	})

	t.Run("logical_time_local_semantics", func(t *testing.T) {
		asiaShanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)

		const timeMillis = int32(123456)
		const timeMicros = int64(123456789)
		pc := []testutils.ParquetColumn{
			{
				Name:    "time_millis_local",
				Type:    parquet.Types.Int32,
				Logical: schema.NewTimeLogicalType(false, schema.TimeUnitMillis),
				Gen: func(_ int) (any, []int16) {
					return []int32{timeMillis}, []int16{1}
				},
			},
			{
				Name:    "time_micros_local",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimeLogicalType(false, schema.TimeUnitMicros),
				Gen: func(_ int) (any, []int16) {
					return []int64{timeMicros}, []int16{1}
				},
			},
		}

		dir := t.TempDir()
		name := "logical-time-local.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: asiaShanghai})
		require.Equal(t, schema.TimeUnitMillis, reader.colTypes[0].logicalType.(schema.TimeLogicalType).TimeUnit())
		require.Equal(t, schema.TimeUnitMicros, reader.colTypes[1].logicalType.(schema.TimeLogicalType).TimeUnit())
		require.False(t, reader.colTypes[0].logicalType.(schema.TimeLogicalType).IsAdjustedToUTC())
		require.False(t, reader.colTypes[1].logicalType.(schema.TimeLogicalType).IsAdjustedToUTC())

		require.NoError(t, reader.ReadRow())
		row := reader.lastRow.Row
		require.Len(t, row, 2)
		expected := []string{"00:02:03.456000", "00:02:03.456789"}
		for i, want := range expected {
			require.Equal(t, types.KindMysqlDuration, row[i].Kind())
			require.Equal(t, want, row[i].GetMysqlDuration().String())
		}
	})

	t.Run("logical_timestamp_nanos", func(t *testing.T) {
		pc := []testutils.ParquetColumn{
			{
				Name:    "timestamp_nanos",
				Type:    parquet.Types.Int64,
				Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitNanos),
				Gen: func(_ int) (any, []int16) {
					return []int64{1603963672356956000}, []int16{1}
				},
			},
		}

		dir := t.TempDir()
		name := "logical-timestamp-nanos.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

		parser := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: time.UTC})
		require.NoError(t, parser.ReadRow())
		got, err := parser.lastRow.Row[0].GetMysqlTime().GoTime(time.UTC)
		require.NoError(t, err)
		require.Equal(t, time.Unix(0, 1603963672356956000).UTC().Truncate(time.Microsecond), got)
	})

	t.Run("int96_rounds_sub_microsecond_precision", func(t *testing.T) {
		input := time.Date(2020, 10, 29, 9, 27, 52, 999999500, time.UTC)
		pc := []testutils.ParquetColumn{
			{
				Name:      "timestampint96",
				Type:      parquet.Types.Int96,
				Converted: schema.ConvertedTypes.None,
				Gen: func(_ int) (any, []int16) {
					return []parquet.Int96{newInt96FromUnixNanos(input.UnixNano())}, []int16{1}
				},
			},
		}

		dir := t.TempDir()
		name := "int96-rounds-sub-microsecond.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: time.UTC})
		require.Equal(t, "", reader.colTypes[0].sparkRebaseMicros.timeZoneID)
		require.NoError(t, reader.ReadRow())

		gotTime, err := reader.lastRow.Row[0].GetMysqlTime().GoTime(time.UTC)
		require.NoError(t, err)
		require.Equal(t, time.Date(2020, 10, 29, 9, 27, 53, 0, time.UTC), gotTime)
	})

	t.Run("spark_legacy_datetime_rebase", func(t *testing.T) {
		legacyMeta := metadata.NewKeyValueMetadata()
		require.NoError(t, legacyMeta.Append("org.apache.spark.version", "2.4.8-amzn-1"))
		require.NoError(t, legacyMeta.Append("org.apache.spark.timeZone", "UTC"))

		modernMeta := metadata.NewKeyValueMetadata()
		require.NoError(t, modernMeta.Append("org.apache.spark.version", "3.5.0-amzn-1"))
		require.NoError(t, modernMeta.Append("org.apache.spark.timeZone", "UTC"))

		spark30Meta := metadata.NewKeyValueMetadata()
		require.NoError(t, spark30Meta.Append("org.apache.spark.version", "3.0.3"))
		require.NoError(t, spark30Meta.Append("org.apache.spark.timeZone", "UTC"))

		testCases := []struct {
			name                      string
			meta                      metadata.KeyValueMetadata
			date                      string
			expected                  []time.Time
			expectedRebaseTimeZoneIDs []string
		}{
			{
				name: "legacy",
				meta: legacyMeta,
				date: "1582-10-04",
				expected: []time.Time{
					time.Date(1582, 10, 4, 12, 34, 56, 789000000, time.UTC),
					time.Date(1582, 10, 4, 12, 34, 56, 789123000, time.UTC),
					time.Date(1582, 10, 4, 12, 34, 56, 789123000, time.UTC),
				},
				expectedRebaseTimeZoneIDs: []string{"UTC", "UTC", "UTC", "UTC"},
			},
			{
				name: "spark_3_0_int96_legacy_datetime_proleptic",
				meta: spark30Meta,
				date: "1582-10-14",
				expected: []time.Time{
					time.Date(1582, 10, 14, 12, 34, 56, 789000000, time.UTC),
					time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC),
					time.Date(1582, 10, 4, 12, 34, 56, 789123000, time.UTC),
				},
				expectedRebaseTimeZoneIDs: []string{"", "", "", "UTC"},
			},
			{
				name: "modern",
				meta: modernMeta,
				date: "1582-10-14",
				expected: []time.Time{
					time.Date(1582, 10, 14, 12, 34, 56, 789000000, time.UTC),
					time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC),
					time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC),
				},
				expectedRebaseTimeZoneIDs: []string{"", "", "", ""},
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				pc := []testutils.ParquetColumn{
					{
						Name:      "date",
						Type:      parquet.Types.Int32,
						Converted: schema.ConvertedTypes.Date,
						Gen: func(_ int) (any, []int16) {
							return []int32{int32(time.Date(1582, 10, 14, 0, 0, 0, 0, time.UTC).Unix() / 86400)}, []int16{1}
						},
					},
					{
						Name:      "timestampmillis",
						Type:      parquet.Types.Int64,
						Converted: schema.ConvertedTypes.TimestampMillis,
						Gen: func(_ int) (any, []int16) {
							return []int64{time.Date(1582, 10, 14, 12, 34, 56, 789000000, time.UTC).UnixMilli()}, []int16{1}
						},
					},
					{
						Name:      "timestampmicros",
						Type:      parquet.Types.Int64,
						Converted: schema.ConvertedTypes.TimestampMicros,
						Gen: func(_ int) (any, []int16) {
							return []int64{time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC).UnixMicro()}, []int16{1}
						},
					},
					{
						Name:      "timestampint96",
						Type:      parquet.Types.Int96,
						Converted: schema.ConvertedTypes.None,
						Gen: func(_ int) (any, []int16) {
							return []parquet.Int96{newInt96(time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC).UnixMicro())}, []int16{1}
						},
					},
				}

				dir := t.TempDir()
				name := "legacy-timestamp.parquet"
				require.NoError(t,
					testutils.WriteParquetFile(
						dir, name, pc, 1,
						parquet.WithCreatedBy("parquet-mr version 1.10.1"),
						file.WithWriteMetadata(tc.meta),
					),
				)

				reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: time.UTC})
				require.NotNil(t, reader.fileMeta.KeyValueMetadata().FindValue("org.apache.spark.version"))
				if tc.name == "legacy" {
					version := sparkVersionFromMetadata(reader.fileMeta)
					require.NotNil(t, version)
					require.Equal(t, "spark", version.App)
					require.True(t, version.LessThan(sparkDatetimeRebaseCutoff))
				}
				for i, expectedID := range tc.expectedRebaseTimeZoneIDs {
					require.Equal(t, expectedID, reader.colTypes[i].sparkRebaseMicros.timeZoneID)
				}
				require.NoError(t, reader.ReadRow())
				row := reader.lastRow.Row
				require.Len(t, row, 4)

				require.Equal(t, tc.date, row[0].GetMysqlTime().String())

				for i, expected := range tc.expected {
					gotTime, err := row[i+1].GetMysqlTime().GoTime(time.UTC)
					require.NoError(t, err)
					require.Equal(t, expected, gotTime)
				}
			})
		}
	})

	t.Run("spark_legacy_date_switches", func(t *testing.T) {
		testCases := []struct {
			name     string
			days     int
			expected int
		}{
			{
				// Spark's first positive-year legacy DATE switch: hybrid 0100-03-01
				// rebases from -682945 to -682944.
				name:     "first_positive_year_switch",
				days:     -682945,
				expected: -682944,
			},
			{
				name:     "zero_delta_range",
				days:     -646420,
				expected: -646420,
			},
			{
				name:     "cutover_day",
				days:     int(time.Date(1582, 10, 15, 0, 0, 0, 0, time.UTC).Unix() / 86400),
				expected: int(time.Date(1582, 10, 15, 0, 0, 0, 0, time.UTC).Unix() / 86400),
			},
			{
				name:     "post_cutover_date",
				days:     int(time.Date(1700, 3, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400),
				expected: int(time.Date(1700, 3, 1, 0, 0, 0, 0, time.UTC).Unix() / 86400),
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				require.Equal(t, tc.expected, rebaseJulianToGregorianDays(tc.days))
			})
		}
	})

	t.Run("legacy_timestamp_rebase_utc", func(t *testing.T) {
		loadedUTC, err := time.LoadLocation(sparkRebaseDefaultTimeZoneID)
		require.NoError(t, err)

		legacyMicros := time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC).UnixMicro()
		expected := time.Date(1582, 10, 4, 12, 34, 56, 789123000, time.UTC).UnixMicro()

		for _, tc := range []struct {
			name       string
			timeZoneID string
		}{
			{name: "utc", timeZoneID: sparkRebaseDefaultTimeZoneID},
			{name: "loaded_utc", timeZoneID: loadedUTC.String()},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rebased, err := rebaseSparkJulianToGregorianMicros(tc.timeZoneID, legacyMicros)
				require.NoError(t, err)
				require.Equal(t, expected, rebased)
			})
		}

		modernMicros := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
		rebased, err := rebaseSparkJulianToGregorianMicros(sparkRebaseDefaultTimeZoneID, modernMicros)
		require.NoError(t, err)
		require.Equal(t, modernMicros, rebased)
	})

	t.Run("legacy_timestamp_rebase_non_utc", func(t *testing.T) {
		testCases := []struct {
			timeZoneID string
			micros     int64
			expected   int64
		}{
			{
				timeZoneID: "Africa/Abidjan",
				micros:     time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro(),
				expected:   time.Date(1400, 3, 1, 0, 16, 8, 0, time.UTC).UnixMicro(),
			},
			{
				timeZoneID: "SystemV/AST4",
				micros:     time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro(),
				expected:   time.Date(1400, 3, 2, 0, 0, 0, 0, time.UTC).UnixMicro(),
			},
		}

		for _, tc := range testCases {
			t.Run(tc.timeZoneID, func(t *testing.T) {
				rebased, err := rebaseSparkJulianToGregorianMicros(tc.timeZoneID, tc.micros)
				require.NoError(t, err)
				require.Equal(t, tc.expected, rebased)
			})
		}
	})

	t.Run("spark_legacy_timestamp_rebase_uses_spark_zone_tables", func(t *testing.T) {
		testCases := []struct {
			timeZoneID string
			expected   time.Time
		}{
			{
				timeZoneID: "Africa/Abidjan",
				expected:   time.Date(1400, 3, 1, 0, 16, 8, 0, time.UTC),
			},
			{
				timeZoneID: "SystemV/AST4",
				expected:   time.Date(1400, 3, 2, 0, 0, 0, 0, time.UTC),
			},
		}

		for _, tc := range testCases {
			t.Run(tc.timeZoneID, func(t *testing.T) {
				legacyMeta := metadata.NewKeyValueMetadata()
				require.NoError(t, legacyMeta.Append("org.apache.spark.version", "2.4.8"))
				require.NoError(t, legacyMeta.Append("org.apache.spark.timeZone", tc.timeZoneID))

				legacyMicros := time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro()
				pc := []testutils.ParquetColumn{
					{
						Name:      "timestampmillis",
						Type:      parquet.Types.Int64,
						Converted: schema.ConvertedTypes.TimestampMillis,
						Gen: func(_ int) (any, []int16) {
							return []int64{legacyMicros / 1000}, []int16{1}
						},
					},
					{
						Name:      "timestampmicros",
						Type:      parquet.Types.Int64,
						Converted: schema.ConvertedTypes.TimestampMicros,
						Gen: func(_ int) (any, []int16) {
							return []int64{legacyMicros}, []int16{1}
						},
					},
					{
						Name:      "timestampint96",
						Type:      parquet.Types.Int96,
						Converted: schema.ConvertedTypes.None,
						Gen: func(_ int) (any, []int16) {
							return []parquet.Int96{newInt96(legacyMicros)}, []int16{1}
						},
					},
				}

				dir := t.TempDir()
				name := "legacy-timestamp-zone-table.parquet"
				require.NoError(t,
					testutils.WriteParquetFile(
						dir, name, pc, 1,
						parquet.WithCreatedBy("parquet-mr version 1.10.1"),
						file.WithWriteMetadata(legacyMeta),
					),
				)

				reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: time.UTC})
				for _, colType := range reader.colTypes {
					require.Equal(t, tc.timeZoneID, colType.sparkRebaseMicros.timeZoneID)
				}
				require.NoError(t, reader.ReadRow())
				row := reader.lastRow.Row
				require.Len(t, row, 3)

				for _, datum := range row {
					gotTime, err := datum.GetMysqlTime().GoTime(time.UTC)
					require.NoError(t, err)
					require.Equal(t, tc.expected, gotTime)
				}
			})
		}
	})

	t.Run("spark_legacy_timestamp_default_zone_exists_in_table", func(t *testing.T) {
		_, ok := sparkJulianGregorianRebaseMicrosIndex(sparkRebaseDefaultTimeZoneID)
		require.True(t, ok)
	})

	t.Run("spark_legacy_timestamp_rebase_uses_utc_when_zone_table_is_missing", func(t *testing.T) {
		legacyMeta := metadata.NewKeyValueMetadata()
		require.NoError(t, legacyMeta.Append("org.apache.spark.version", "2.4.8"))
		require.NoError(t, legacyMeta.Append("org.apache.spark.timeZone", "Unknown/Zone"))

		legacyMicros := time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro()
		pc := []testutils.ParquetColumn{
			{
				Name:      "timestampmicros",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.TimestampMicros,
				Gen: func(_ int) (any, []int16) {
					return []int64{legacyMicros}, []int16{1}
				},
			},
		}

		dir := t.TempDir()
		name := "legacy-timestamp-unknown-zone.parquet"
		require.NoError(t,
			testutils.WriteParquetFile(
				dir, name, pc, 1,
				parquet.WithCreatedBy("parquet-mr version 1.10.1"),
				file.WithWriteMetadata(legacyMeta),
			),
		)

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{Loc: time.UTC})
		require.Equal(t, sparkRebaseDefaultTimeZoneID, reader.colTypes[0].sparkRebaseMicros.timeZoneID)
		require.NoError(t, reader.ReadRow())

		gotTime, err := reader.lastRow.Row[0].GetMysqlTime().GoTime(time.UTC)
		require.NoError(t, err)
		require.Equal(t, time.Date(1400, 3, 1, 0, 0, 0, 0, time.UTC), gotTime)
	})

	t.Run("spark_legacy_timestamp_rebase_uses_effective_parser_location_when_footer_zone_missing", func(t *testing.T) {
		asiaShanghai, err := time.LoadLocation("Asia/Shanghai")
		require.NoError(t, err)
		origLocal := time.Local
		time.Local = asiaShanghai
		t.Cleanup(func() {
			time.Local = origLocal
		})

		legacyMeta := metadata.NewKeyValueMetadata()
		require.NoError(t, legacyMeta.Append("org.apache.spark.version", "2.4.8"))

		pc := []testutils.ParquetColumn{
			{
				Name:      "timestampmicros",
				Type:      parquet.Types.Int64,
				Converted: schema.ConvertedTypes.TimestampMicros,
				Gen: func(_ int) (any, []int16) {
					return []int64{time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro()}, []int16{1}
				},
			},
		}

		dir := t.TempDir()
		name := "legacy-timestamp-system-zone.parquet"
		require.NoError(t,
			testutils.WriteParquetFile(
				dir, name, pc, 1,
				parquet.WithCreatedBy("parquet-mr version 1.10.1"),
				file.WithWriteMetadata(legacyMeta),
			),
		)

		reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})
		require.Equal(t, "Asia/Shanghai", reader.loc.String())
		require.Equal(t, "Asia/Shanghai", reader.colTypes[0].sparkRebaseMicros.timeZoneID)
	})

	t.Run("spark_legacy_timestamp_before_table_range_uses_hybrid_calendar_fallback", func(t *testing.T) {
		index, ok := sparkJulianGregorianRebaseMicrosIndex(sparkRebaseDefaultTimeZoneID)
		require.True(t, ok)
		switches, _ := sparkJulianGregorianRebaseMicrosSlices(index)
		require.NotEmpty(t, switches)

		testCases := []struct {
			name     string
			micros   int64
			expected int64
		}{
			{
				name:     "common_era_boundary",
				micros:   switches[0] - 1,
				expected: time.Date(0, 12, 31, 23, 59, 59, 999999000, time.UTC).UnixMicro(),
			},
			{
				name:     "julian_only_leap_day",
				micros:   -65317968000000001,
				expected: time.Date(-100, 3, 1, 23, 59, 59, 999999000, time.UTC).UnixMicro(),
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				rebased, err := rebaseSparkJulianToGregorianMicros(sparkRebaseDefaultTimeZoneID, tc.micros)
				require.NoError(t, err)
				require.Equal(t, tc.expected, rebased)
			})
		}
	})

	t.Run("decimal_with_nulls", func(t *testing.T) {
		pc := []testutils.ParquetColumn{
			{
				Name:      "decimal1",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 5,
				Scale:     3,
				Gen: func(_ int) (any, []int16) {
					return []int32{0, 1000, int32(-1000), 999, int32(-999), 1, int32(-1)}, []int16{1, 1, 1, 1, 1, 1, 1}
				},
			},
			{
				Name:      "decimal2",
				Type:      parquet.Types.Int32,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 5,
				Scale:     3,
				Gen: func(_ int) (any, []int16) {
					return []int32{0, int32(-1000), int32(-999), int32(-1), 0, 0, 0}, []int16{1, 0, 1, 0, 1, 0, 1}
				},
			},
		}

		expectedValues := []string{
			"0.000", "1.000", "-1.000", "0.999",
			"-0.999", "0.001", "-0.001",
		}

		dir := t.TempDir()
		fileName := "test.02.parquet"
		testutils.WriteParquetFile(dir, fileName, pc, 7)

		reader := newParquetParserForTest(context.Background(), t, dir, fileName, 0, FileMeta{})

		for i, expectValue := range expectedValues {
			assert.NoError(t, reader.ReadRow())
			require.Len(t, reader.lastRow.Row, 2)

			s, err := reader.lastRow.Row[0].ToString()
			require.NoError(t, err)
			assert.Equal(t, expectValue, s)
			if i%2 == 1 {
				require.True(t, reader.lastRow.Row[1].IsNull())
			} else {
				s, err = reader.lastRow.Row[1].ToString()
				require.NoError(t, err)
				assert.Equal(t, expectValue, s)
			}
		}
	})

	t.Run("dictionary_encoded_decimal", func(t *testing.T) {
		// Enough repeated rows that the writer keeps the dictionary page instead of
		// falling back to PLAIN, so every row decodes to the same shared buffer.
		const rows = 256
		repeatedByteArray := func(val []byte) func(int) (any, []int16) {
			return func(numRows int) (any, []int16) {
				values := make([]parquet.ByteArray, numRows)
				levels := make([]int16, numRows)
				for i := range numRows {
					values[i] = val
					levels[i] = 1
				}
				return values, levels
			}
		}
		repeatedFixedLenByteArray := func(val []byte) func(int) (any, []int16) {
			return func(numRows int) (any, []int16) {
				values := make([]parquet.FixedLenByteArray, numRows)
				levels := make([]int16, numRows)
				for i := range numRows {
					values[i] = val
					levels[i] = 1
				}
				return values, levels
			}
		}

		pc := []testutils.ParquetColumn{
			{
				Name:      "positive",
				Type:      parquet.Types.ByteArray,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 9,
				Scale:     2,
				Gen:       repeatedByteArray([]byte{0x30, 0x39}), // 12345
			},
			{
				Name:      "negative",
				Type:      parquet.Types.ByteArray,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 9,
				Scale:     2,
				Gen:       repeatedByteArray([]byte{0xcf, 0xc7}), // -12345
			},
			{
				Name:      "fixed_len",
				Type:      parquet.Types.FixedLenByteArray,
				Converted: schema.ConvertedTypes.Decimal,
				TypeLen:   4,
				Precision: 9,
				Scale:     2,
				Gen:       repeatedFixedLenByteArray([]byte{0x00, 0x00, 0x30, 0x39}), // 12345
			},
			{
				// maximumDecimalBytes or longer, so this one takes the string
				// fallback path, which consumes its input in place as well.
				Name:      "oversized",
				Type:      parquet.Types.ByteArray,
				Converted: schema.ConvertedTypes.Decimal,
				Precision: 75,
				Scale:     2,
				Gen:       repeatedByteArray(append([]byte{0x00, 0x01}, make([]byte, 31)...)), // 2^248
			},
		}

		dir := t.TempDir()
		fileName := "test.decimal.dictionary.parquet"
		require.NoError(t, testutils.WriteParquetFile(dir, fileName, pc, rows))

		rdr, err := file.OpenParquetFile(filepath.Join(dir, fileName), false)
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, rdr.Close())
		})
		for i := range pc {
			cc, err := rdr.MetaData().RowGroup(0).ColumnChunk(i)
			require.NoError(t, err)
			require.True(t, cc.HasDictionaryPage(), "column %s is not dictionary encoded", pc[i].Name)
		}

		reader := newParquetParserForTest(context.Background(), t, dir, fileName, 0, FileMeta{})

		expectedValues := []string{
			"123.45", "-123.45", "123.45",
			"4523128485832663883733241601901871400518358776001584532791311875309106626.56",
		}
		for range rows {
			require.NoError(t, reader.ReadRow())
			require.Len(t, reader.lastRow.Row, len(expectedValues))
			for i, expectValue := range expectedValues {
				s, err := reader.lastRow.Row[i].ToString()
				require.NoError(t, err)
				require.Equal(t, expectValue, s)
			}
		}
	})

	t.Run("boolean", func(t *testing.T) {
		pc := []testutils.ParquetColumn{
			{
				Name:      "bool_val",
				Type:      parquet.Types.Boolean,
				Converted: schema.ConvertedTypes.None,
				Gen: func(_ int) (any, []int16) {
					return []bool{false, true}, []int16{1, 1}
				},
			},
		}

		dir := t.TempDir()
		fileName := "test.bool.parquet"
		testutils.WriteParquetFile(dir, fileName, pc, 2)

		reader := newParquetParserForTest(context.Background(), t, dir, fileName, 0, FileMeta{})

		// because we always reuse the datums in reader.lastRow.Row, so we can't directly
		// compare will `DeepEqual` here
		assert.NoError(t, reader.ReadRow())
		assert.Equal(t, types.KindUint64, reader.lastRow.Row[0].Kind())
		assert.Equal(t, uint64(0), reader.lastRow.Row[0].GetValue())
		assert.NoError(t, reader.ReadRow())
		assert.Equal(t, types.KindUint64, reader.lastRow.Row[0].Kind())
		assert.Equal(t, uint64(1), reader.lastRow.Row[0].GetValue())
	})
}

// benchmarkRebasedSparkMicros keeps the rebased value observable so the
// compiler cannot discard the calculation while optimizing the benchmark.
var benchmarkRebasedSparkMicros int64

func BenchmarkRebaseSparkJulianToGregorianMicros(b *testing.B) {
	index, ok := sparkJulianGregorianRebaseMicrosIndex(sparkRebaseDefaultTimeZoneID)
	require.True(b, ok)
	switches, _ := sparkJulianGregorianRebaseMicrosSlices(index)
	require.NotEmpty(b, switches)
	lookup, err := newSparkRebaseMicrosLookup(sparkRebaseDefaultTimeZoneID)
	require.NoError(b, err)

	tableMicros := time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro()
	require.GreaterOrEqual(b, tableMicros, switches[0])
	require.Less(b, tableMicros, legacyTimestampRebaseCutoffMicros)

	for _, tc := range []struct {
		name   string
		micros int64
	}{
		{name: "Table", micros: tableMicros},
		{name: "BeforeSwitch", micros: switches[0] - 1},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			var rebased int64
			for b.Loop() {
				var err error
				rebased, err = lookup.rebase(tc.micros)
				if err != nil {
					b.Fatal(err)
				}
			}
			benchmarkRebasedSparkMicros = rebased
		})
	}
}

func TestParquetAurora(t *testing.T) {
	fileName := "aurora_snapshot.parquet"
	parser := newParquetParserForTest(context.TODO(), t, "testfiles", fileName, 0, FileMeta{})

	require.Equal(t, []string{"id", "val1", "val2", "d1", "d2", "d3", "d4", "d5", "d6"}, parser.Columns())

	expectedRes := [][]any{
		{int64(1), int64(1), "0", int64(123), "1.23", "0.00000001", "1234567890", "123", "1.23000000"},
		{
			int64(2), int64(123456), "0", int64(123456), "9999.99", "0.12345678", "99999999999999999999",
			"999999999999999999999999999999999999", "99999999999999999999.99999999",
		},
		{
			int64(3), int64(123456), "0", int64(-123456), "-9999.99", "-0.12340000", "-99999999999999999999",
			"-999999999999999999999999999999999999", "-99999999999999999999.99999999",
		},
		{
			int64(4), int64(1), "0", int64(123), "1.23", "0.00000001", "1234567890", "123", "1.23000000",
		},
		{
			int64(5), int64(123456), "0", int64(123456), "9999.99", "0.12345678", "12345678901234567890",
			"123456789012345678901234567890123456", "99999999999999999999.99999999",
		},
		{
			int64(6), int64(123456), "0", int64(-123456), "-9999.99", "-0.12340000",
			"-12345678901234567890", "-123456789012345678901234567890123456",
			"-99999999999999999999.99999999",
		},
	}

	for i := range expectedRes {
		err := parser.ReadRow()
		assert.NoError(t, err)
		expectedValues := expectedRes[i]
		row := parser.LastRow().Row
		assert.Len(t, expectedValues, len(row))
		for j := range row {
			switch v := expectedValues[j].(type) {
			case int64:
				s, err := row[j].ToString()
				require.NoError(t, err)
				require.Equal(t, strconv.Itoa(int(v)), s)
			case string:
				s, err := row[j].ToString()
				require.NoError(t, err)
				require.Equal(t, v, s)
			default:
				t.Fatal("unexpected value: ", expectedValues[j])
			}
		}
	}

	require.ErrorIs(t, parser.ReadRow(), io.EOF)
}

func TestHiveParquetParser(t *testing.T) {
	name := "hive_dump.parquet"
	dir := "./testfiles"
	reader := newParquetParserForTest(context.TODO(), t, dir, name, 0, FileMeta{Loc: time.UTC})
	// UTC+0:00
	results := []time.Time{
		time.Date(2022, 9, 10, 9, 9, 0, 0, time.UTC),
		time.Date(1997, 8, 11, 2, 1, 10, 0, time.UTC),
		time.Date(1995, 12, 31, 23, 0, 1, 0, time.UTC),
		time.Date(2020, 2, 29, 23, 0, 0, 0, time.UTC),
		time.Date(2038, 1, 19, 0, 0, 0, 0, time.UTC),
	}

	for i := range 5 {
		err := reader.ReadRow()
		require.NoError(t, err)
		lastRow := reader.LastRow()
		require.Equal(t, 2, len(lastRow.Row))
		require.Equal(t, types.KindMysqlTime, lastRow.Row[1].Kind())
		ts, err := lastRow.Row[1].GetMysqlTime().GoTime(time.UTC)
		require.NoError(t, err)
		require.Equal(t, results[i], ts)
	}
}

func TestNsecOutSideRange(t *testing.T) {
	a := time.Date(2022, 9, 10, 9, 9, 0, 0, time.Now().Local().Location())
	b := time.Unix(a.Unix(), 1000000000)
	// For nano sec out of 999999999, time will automatically execute a
	// carry operation. i.e. 1000000000 nsec => 1 sec
	require.Equal(t, a.Add(1*time.Second), b)
}

var randChars = []byte("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 ")

func randString() parquet.ByteArray {
	lens := rand.Intn(64)
	s := make([]byte, lens)
	for i := range lens {
		s[i] = randChars[rand.Intn(len(randChars))]
	}
	return s
}

func TestBasicReadFile(t *testing.T) {
	rowCnt := 111
	generated := make([]parquet.ByteArray, 0, rowCnt)

	pc := []testutils.ParquetColumn{
		{
			Name:      "s",
			Type:      parquet.Types.ByteArray,
			Converted: schema.ConvertedTypes.UTF8,
			Gen: func(rows int) (any, []int16) {
				data := make([]parquet.ByteArray, rows)
				defLevels := make([]int16, rows)
				for i := range rows {
					s := randString()
					data[i] = s
					defLevels[i] = 1
					generated = append(generated, s)
				}
				return data, defLevels
			},
		},
	}

	dir := t.TempDir()
	fileName := "test123.parquet"
	// Genearte small file with multiple pages.
	// The number of rows in each page is not multiple of batch size.
	testutils.WriteParquetFile(dir, fileName, pc, rowCnt,
		parquet.WithDataPageSize(512),
		parquet.WithBatchSize(20),
		parquet.WithCompressionFor("s", compress.Codecs.Uncompressed),
	)

	origBatchSize := readBatchSize
	readBatchSize = 32
	defer func() {
		readBatchSize = origBatchSize
	}()

	reader := newParquetParserForTest(context.TODO(), t, dir, fileName, 0, FileMeta{})
	for i := range rowCnt {
		require.NoError(t, reader.ReadRow())
		require.Equal(t, string(generated[i]), reader.lastRow.Row[0].GetString())
		require.NotNil(t, reader.rowGroup)
		require.Len(t, reader.rowGroup.readers, len(reader.lastRow.Row))
	}
}

func TestParquetParserWrapper(t *testing.T) {
	const (
		rowCnt   = 256
		groupCnt = 2
	)

	dir := t.TempDir()
	fileName := "fixed-len-byte-array.parquet"

	pc := []testutils.ParquetColumn{
		{
			Name:      "fixed",
			Type:      parquet.Types.FixedLenByteArray,
			Converted: schema.ConvertedTypes.None,
			TypeLen:   8,
			Gen: func(numRows int) (any, []int16) {
				vals := make([]parquet.FixedLenByteArray, numRows)
				defLevels := make([]int16, numRows)
				for i := range numRows {
					defLevels[i] = 1
					vals[i] = parquet.FixedLenByteArray(fmt.Sprintf("k%07d", i))
				}
				return vals, defLevels
			},
		},
		{
			Name:      "val",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.Int64,
			Gen: func(numRows int) (any, []int16) {
				vals := make([]int64, numRows)
				defLevels := make([]int16, numRows)
				for i := range numRows {
					defLevels[i] = 1
					vals[i] = int64(i)
				}
				return vals, defLevels
			},
		},
	}
	err := testutils.WriteParquetFile(
		dir,
		fileName,
		pc,
		rowCnt,
		parquet.WithDataPageSize(256),
		parquet.WithBatchSize(32),
		parquet.WithMaxRowGroupLength(int64(rowCnt/groupCnt)),
	)
	require.NoError(t, err)

	readRows := func(threshold int) ([]string, []int64) {
		origThreshold := rowGroupInMemoryThreshold
		rowGroupInMemoryThreshold = threshold
		defer func() {
			rowGroupInMemoryThreshold = origThreshold
		}()

		parser := newParquetParserForTest(context.Background(), t, dir, fileName, 0, FileMeta{})

		gotFixed := make([]string, 0, rowCnt)
		gotInt := make([]int64, 0, rowCnt)
		for range rowCnt {
			require.NoError(t, parser.ReadRow())
			last := parser.LastRow()
			gotFixed = append(gotFixed, last.Row[0].GetString())
			gotInt = append(gotInt, last.Row[1].GetInt64())
			parser.RecycleRow(last)
		}
		require.ErrorIs(t, parser.ReadRow(), io.EOF)
		return gotFixed, gotInt
	}

	gotFixedInMemory, gotIntInMemory := readRows(1 << 30)
	gotFixedOnDemand, gotIntOnDemand := readRows(1)
	require.Equal(t, gotFixedOnDemand, gotFixedInMemory)
	require.Equal(t, gotIntOnDemand, gotIntInMemory)

	for i := range rowCnt {
		require.Equal(t, fmt.Sprintf("k%07d", i), gotFixedInMemory[i])
		require.Equal(t, int64(i), gotIntInMemory[i])
	}
}

// ctxAwareReader returns the context error from Read/Seek when ctx is canceled.
type ctxAwareReader struct {
	objectio.Reader
	ctx context.Context
}

func (r *ctxAwareReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

func (r *ctxAwareReader) Seek(offset int64, whence int) (int64, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Seek(offset, whence)
}

func TestEstimateParquetReaderMemoryCtxLifetime(t *testing.T) {
	// Force the non-in-memory path; only that branch was affected.
	origThreshold := rowGroupInMemoryThreshold
	rowGroupInMemoryThreshold = 1
	t.Cleanup(func() { rowGroupInMemoryThreshold = origThreshold })

	testfailpoint.EnableCall(t,
		"github.com/pingcap/tidb/pkg/dumpformat/parquetfile/interceptParquetReader",
		func(r *objectio.Reader, ctx context.Context) {
			*r = &ctxAwareReader{Reader: *r, ctx: ctx}
		},
	)

	pc := []testutils.ParquetColumn{
		{
			Name:      "k",
			Type:      parquet.Types.FixedLenByteArray,
			Converted: schema.ConvertedTypes.None,
			TypeLen:   8,
			Gen: func(numRows int) (any, []int16) {
				vals := make([]parquet.FixedLenByteArray, numRows)
				defLevels := make([]int16, numRows)
				for i := range numRows {
					vals[i] = parquet.FixedLenByteArray(fmt.Sprintf("k%07d", i))
					defLevels[i] = 1
				}
				return vals, defLevels
			},
		},
		{
			Name:      "v",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.Int64,
			Gen: func(numRows int) (any, []int16) {
				vals := make([]int64, numRows)
				defLevels := make([]int16, numRows)
				for i := range numRows {
					vals[i] = int64(i)
					defLevels[i] = 1
				}
				return vals, defLevels
			},
		},
	}

	dir := t.TempDir()
	fileName := "ctx-lifetime.parquet"
	require.NoError(t, testutils.WriteParquetFile(dir, fileName, pc, 50,
		parquet.WithMaxRowGroupLength(10),
	))

	store, err := objstore.NewLocalStorage(dir)
	require.NoError(t, err)

	peak, err := EstimateParquetReaderMemory(context.Background(), store, fileName, 0)
	require.NoError(t, err)
	require.Greater(t, peak, int64(0))
}

func TestParquetParserLargePagePeakMemory(t *testing.T) {
	const (
		rows                      = 64
		valueSize                 = 512 << 10 // One plain page holds 32 MiB of values.
		maxStreamingAllocatorPeak = 4 << 20
	)

	origThreshold := rowGroupInMemoryThreshold
	rowGroupInMemoryThreshold = 1
	t.Cleanup(func() { rowGroupInMemoryThreshold = origThreshold })

	makeValue := func(row int) []byte {
		value := make([]byte, valueSize)
		for i := range value {
			value[i] = byte(row + i)
		}
		return value
	}

	dir := t.TempDir()
	const fileName = "large-page.parquet"
	columns := []testutils.ParquetColumn{{
		Name:      "data",
		Type:      parquet.Types.ByteArray,
		Converted: schema.ConvertedTypes.UTF8,
		Gen: func(numRows int) (any, []int16) {
			data := make([]parquet.ByteArray, numRows)
			definitionLevels := make([]int16, numRows)
			for i := range numRows {
				data[i] = makeValue(i)
				definitionLevels[i] = 1
			}
			return data, definitionLevels
		},
	}}
	require.NoError(t, testutils.WriteParquetFile(dir, fileName, columns, rows,
		parquet.WithDictionaryFor("data", false),
		parquet.WithCompressionFor("data", compress.Codecs.Uncompressed),
		parquet.WithDataPageSize(int64(rows)*valueSize*2),
	))

	allocator := &trackingAllocator{}
	reader := newParquetParserForTest(context.Background(), t, dir, fileName, 0, FileMeta{allocator: allocator})
	require.True(t, reader.prop.BufferedStreamEnabled)
	require.True(t, reader.prop.PageStreamingEnabled)
	require.Equal(t, int64(1024), reader.prop.BufferSize)

	columnChunk, err := reader.fileMeta.RowGroup(0).ColumnChunk(0)
	require.NoError(t, err)
	require.Greater(t, columnChunk.TotalUncompressedSize(), int64(20<<20))

	for i := range rows {
		require.NoError(t, reader.ReadRow())
		require.Equal(t, makeValue(i), reader.lastRow.Row[0].GetBytes())
	}
	require.ErrorIs(t, reader.ReadRow(), io.EOF)
	// Allow a few streaming chunks and decoder bookkeeping, while ensuring the
	// 32 MiB page is never materialized in the tracking allocator.
	require.Less(t, allocator.peakAllocation.Load(), int64(maxStreamingAllocatorPeak))
}

func TestParquetParserWholeFileInMemory(t *testing.T) {
	require.Equal(t, 32<<20, wholeFileInMemoryThreshold)
	require.Equal(t, 128<<20, rowGroupInMemoryThreshold)

	const rowCnt = 64
	dir := t.TempDir()
	fileName := "whole-file.parquet"

	pc := []testutils.ParquetColumn{
		{
			Name:      "v",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.Int64,
			Gen: func(numRows int) (any, []int16) {
				vals := make([]int64, numRows)
				defLevels := make([]int16, numRows)
				for i := range numRows {
					defLevels[i] = 1
					vals[i] = int64(i)
				}
				return vals, defLevels
			},
		},
	}
	require.NoError(t, testutils.WriteParquetFile(dir, fileName, pc, rowCnt))

	info, err := os.Stat(filepath.Join(dir, fileName))
	require.NoError(t, err)
	fileSize := info.Size()
	data, err := os.ReadFile(filepath.Join(dir, fileName))
	require.NoError(t, err)

	read := func(t *testing.T, fileSize int64) (*Parser, *recording.AccessStats) {
		store, accessStats := newParquetS3StoreForTest(t, fileName, data)
		parser, err := NewParser(context.Background(), store, func(ctx context.Context) (io.ReadSeekCloser, error) {
			return store.Open(ctx, fileName, nil)
		}, fileName, fileSize, FileMeta{})
		require.NoError(t, err)
		t.Cleanup(func() {
			require.NoError(t, parser.Close())
		})
		for i := range rowCnt {
			require.NoError(t, parser.ReadRow())
			require.Equal(t, int64(i), parser.LastRow().Row[0].GetInt64())
		}
		require.ErrorIs(t, parser.ReadRow(), io.EOF)
		return parser, accessStats
	}

	// FileSize at the threshold: whole-file path engages.
	t.Run("engages_when_file_fits_threshold", func(t *testing.T) {
		origThreshold := wholeFileInMemoryThreshold
		wholeFileInMemoryThreshold = int(fileSize)
		defer func() { wholeFileInMemoryThreshold = origThreshold }()

		parser, accessStats := read(t, fileSize)
		require.NotNil(t, parser.preloadBase, "expected whole-file in-memory path")
		require.EqualValues(t, 1, accessStats.Requests.Get.Load())
	})

	// FileSize unset: parser skips whole-file preload and uses the row-group strategy.
	t.Run("skipped_when_file_size_unknown", func(t *testing.T) {
		parser, accessStats := read(t, 0)
		require.Nil(t, parser.preloadBase)
		require.EqualValues(t, 4, accessStats.Requests.Get.Load())
	})

	// FileSize larger than threshold: use row-group preload even though we know the size.
	t.Run("skipped_when_file_exceeds_threshold", func(t *testing.T) {
		origThreshold := wholeFileInMemoryThreshold
		wholeFileInMemoryThreshold = int(fileSize) - 1
		defer func() { wholeFileInMemoryThreshold = origThreshold }()

		parser, accessStats := read(t, fileSize)
		require.Nil(t, parser.preloadBase)
		require.EqualValues(t, 4, accessStats.Requests.Get.Load())
	})

	t.Run("streams_when_row_group_exceeds_threshold", func(t *testing.T) {
		origWholeFileThreshold := wholeFileInMemoryThreshold
		wholeFileInMemoryThreshold = int(fileSize) - 1
		defer func() { wholeFileInMemoryThreshold = origWholeFileThreshold }()
		origRowGroupThreshold := rowGroupInMemoryThreshold
		rowGroupInMemoryThreshold = 1
		defer func() { rowGroupInMemoryThreshold = origRowGroupThreshold }()

		parser, accessStats := read(t, fileSize)
		require.Nil(t, parser.preloadBase)
		require.EqualValues(t, 4, accessStats.Requests.Get.Load())
	})
}

// getStringFromParquetByteOld is the previous implementation used to convert
// parquet byte to string. It's only used to generate expected results in tests.
func getStringFromParquetByteOld(rawBytes []byte, scale int) string {
	negative := rawBytes[0] > 127
	if negative {
		for i := range rawBytes {
			rawBytes[i] = ^rawBytes[i]
		}
		for i := len(rawBytes) - 1; i >= 0; i-- {
			rawBytes[i]++
			if rawBytes[i] != 0 {
				break
			}
		}
	}

	intValue := big.NewInt(0)
	intValue = intValue.SetBytes(rawBytes)
	val := fmt.Sprintf("%0*d", scale, intValue)
	dotIndex := len(val) - scale
	var res strings.Builder
	if negative {
		res.WriteByte('-')
	}
	if dotIndex == 0 {
		res.WriteByte('0')
	} else {
		res.WriteString(val[:dotIndex])
	}
	if scale > 0 {
		res.WriteByte('.')
		res.WriteString(val[dotIndex:])
	}
	return res.String()
}

func TestBinaryToDecimalStr(t *testing.T) {
	type testCase struct {
		rawBytes []byte
		scale    int
	}

	// Small basics.
	tcs := []testCase{
		{[]byte{0x01}, 3},
		{[]byte{0x05}, 0},
		{[]byte{0xff}, 0},
		{[]byte{0xff}, 3},
		{[]byte{0xff, 0xff}, 0},
		{[]byte{0x01}, 5},
		{[]byte{0x0a}, 1},
	}

	// Longer scales and longer inputs.
	pattern := []byte{0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef}
	makeFull := func(n int) []byte {
		b := make([]byte, n)
		for i := range b {
			b[i] = pattern[i%len(pattern)]
		}
		return b
	}
	zeroN := func(n int) []byte { return make([]byte, n) }
	oneN := func(n int) []byte { return append(make([]byte, n-1), 0x01) }
	negOneN := func(n int) []byte { return bytes.Repeat([]byte{0xff}, n) }
	negMinN := func(n int) []byte {
		b := make([]byte, n)
		b[0] = 0x80
		return b
	}

	// Bound total digits to avoid exceeding mysql.MaxDecimalWidth.
	appendCases := func(n int, scales []int) {
		for _, sc := range scales {
			tcs = append(tcs,
				testCase{zeroN(n), sc},
				testCase{oneN(n), sc},
				testCase{negOneN(n), sc},
				testCase{makeFull(n), sc},
			)
		}
	}

	// 16 bytes (~39 digits max) safe up to scale 32.
	appendCases(16, []int{8, 12, 16, 32})

	// Extra carry/edge patterns (kept to small scales).
	tcs = append(tcs,
		testCase{negMinN(16), 0},
		testCase{negMinN(16), 8},
	)
	for i, tc := range tcs {
		rawCopy := append([]byte(nil), tc.rawBytes...)
		rawCopy2 := append([]byte(nil), tc.rawBytes...)
		expected := getStringFromParquetByteOld(tc.rawBytes, tc.scale)

		// test string conversion
		strNew := getStringFromParquetByte(rawCopy, tc.scale)
		require.Equal(t, expected, string(strNew))

		// test MyDecimal conversion
		var dec types.MyDecimal
		err := dec.FromParquetArray(rawCopy2, tc.scale)
		require.NoError(t, err)
		require.Equal(t, expected, dec.String(),
			"raw=%x scale=%d idx=%d", tc.rawBytes, tc.scale, i)
	}
}

func TestParquetDecimalFromInt64(t *testing.T) {
	type testCase struct {
		value    int64
		scale    int32
		expected string
	}

	tcs := []testCase{
		{0, 0, "0"},
		{0, 3, "0.000"},
		{0, 6, "0.000000"},
		{123, 0, "123"},
		{123, 3, "0.123"},
		{-7, 0, "-7"},
		{-7, 2, "-0.07"},
		{1, 3, "0.001"},
		{10, 1, "1.0"},
		{-1, 4, "-0.0001"},
	}

	for _, tc := range tcs {
		// No decimal meta or scale=0: stored as int64.
		var dec types.MyDecimal
		err := setParquetDecimalFromInt64(tc.value, &dec, tc.scale)
		require.NoError(t, err)
		require.Equal(t, tc.expected, dec.String())
	}

	// Test overflow
	var dec types.MyDecimal
	raw := bytes.Repeat([]byte{0x7f}, 40)
	require.ErrorIs(t, types.ErrOverflow, dec.FromParquetArray(raw, 0))
}

func TestTrackingAllocatorReallocatePreservesPrefix(t *testing.T) {
	allocator := &trackingAllocator{}
	buf := allocator.Allocate(8)
	require.Equal(t, uintptr(0), addressOf(buf)%allocatorAlignment)
	require.Equal(t, int64(8+allocatorAlignment), allocator.currentAllocation.Load())
	for i := range len(buf) {
		buf[i] = byte(i + 1)
	}

	grown := allocator.Reallocate(16, buf)
	require.Equal(t, 16, len(grown))
	require.Equal(t, uintptr(0), addressOf(grown)%allocatorAlignment)
	require.Equal(t, []byte{1, 2, 3, 4, 5, 6, 7, 8}, grown[:8])
	require.Equal(t, int64(16+allocatorAlignment), allocator.currentAllocation.Load())
	require.Equal(t, int64(8+16+2*allocatorAlignment), allocator.peakAllocation.Load())

	shrunk := allocator.Reallocate(4, grown)
	require.Equal(t, 4, len(shrunk))
	require.Equal(t, []byte{1, 2, 3, 4}, shrunk)
	require.Equal(t, int64(16+allocatorAlignment), allocator.currentAllocation.Load())

	allocator.Free(shrunk)
	require.Equal(t, int64(0), allocator.currentAllocation.Load())
}

func TestTrackingAllocatorReallocateZeroLengthAndGrow(t *testing.T) {
	allocator := &trackingAllocator{}
	buf := allocator.Allocate(8)
	require.Equal(t, int64(8+allocatorAlignment), allocator.currentAllocation.Load())

	zero := allocator.Reallocate(0, buf)
	require.Len(t, zero, 0)
	// Reallocating to zero length doesn't free the backing allocation.
	require.Equal(t, int64(8+allocatorAlignment), allocator.currentAllocation.Load())

	grown := allocator.Reallocate(16, zero)
	require.Len(t, grown, 16)
	require.Equal(t, uintptr(0), addressOf(grown)%allocatorAlignment)
	require.Equal(t, int64(16+allocatorAlignment), allocator.currentAllocation.Load())
	require.Equal(t, int64(8+16+2*allocatorAlignment), allocator.peakAllocation.Load())

	allocator.Free(grown)
	require.Equal(t, int64(0), allocator.currentAllocation.Load())
}

func TestParquetParserTooLargeRow(t *testing.T) {
	bak := maxRowSize
	t.Cleanup(func() {
		maxRowSize = bak
	})
	maxRowSize = 1024

	pc := []testutils.ParquetColumn{
		{
			Name:      "s",
			Type:      parquet.Types.ByteArray,
			Converted: schema.ConvertedTypes.UTF8,
			Gen: func(numRows int) (any, []int16) {
				data := make([]parquet.ByteArray, numRows)
				defLevel := make([]int16, numRows)
				for i := range numRows {
					data[i] = parquet.ByteArray(strings.Repeat("d", maxRowSize*2))
					defLevel[i] = 1
				}
				return data, defLevel
			},
		},
	}

	dir := t.TempDir()
	name := "too-large-row.parquet"
	require.NoError(t, testutils.WriteParquetFile(dir, name, pc, 1))

	reader := newParquetParserForTest(context.Background(), t, dir, name, 0, FileMeta{})
	err := reader.ReadRow()
	require.ErrorIs(t, err, parsedef.ErrRowTooLarge)
}
