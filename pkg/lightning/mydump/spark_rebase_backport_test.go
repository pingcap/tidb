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

package mydump

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/metadata"
	"github.com/apache/arrow-go/v18/parquet/schema"
	"github.com/pingcap/tidb/br/pkg/storage"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

type closeTrackingReadSeekCloser struct {
	storage.ReadSeekCloser
	closed atomic.Bool
}

func (r *closeTrackingReadSeekCloser) Close() error {
	r.closed.Store(true)
	return r.ReadSeekCloser.Close()
}

func TestSparkLegacyDateAndTimestampRebase(t *testing.T) {
	// Scenario: a Spark 2.4 footer stores DATE/TIMESTAMP values on the hybrid
	// Julian/Gregorian calendar. The parser must rebase those values to TiDB's
	// proleptic Gregorian representation, including an INT96 timestamp.
	legacyMeta := metadata.NewKeyValueMetadata()
	require.NoError(t, legacyMeta.Append("org.apache.spark.version", "2.4.8"))
	require.NoError(t, legacyMeta.Append("org.apache.spark.timeZone", "UTC"))
	legacyMicros := time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC).UnixMicro()
	columns := []ParquetColumn{
		{
			Name:      "d",
			Type:      parquet.Types.Int32,
			Converted: schema.ConvertedTypes.Date,
			Gen: func(_ int) (any, []int16) {
				// The legacy Julian date 1582-10-14 is ten days ahead of the
				// corresponding proleptic Gregorian date.
				return []int32{int32(time.Date(1582, 10, 14, 0, 0, 0, 0, time.UTC).Unix() / unixSecondsPerDay)}, []int16{1}
			},
		},
		{
			Name:      "ts_micros",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.TimestampMicros,
			Gen: func(_ int) (any, []int16) {
				return []int64{legacyMicros}, []int16{1}
			},
		},
		{
			Name:      "ts_int96",
			Type:      parquet.Types.Int96,
			Converted: schema.ConvertedTypes.None,
			Gen: func(_ int) (any, []int16) {
				return []parquet.Int96{newInt96(legacyMicros)}, []int16{1}
			},
		},
	}

	dir := t.TempDir()
	name := "spark-legacy.parquet"
	require.NoError(t, WriteParquetFile(
		dir, name, columns, 1,
		parquet.WithCreatedBy("parquet-mr version 1.10.1"),
		file.WithWriteMetadata(legacyMeta),
	))

	store, err := storage.NewLocalStorage(dir)
	require.NoError(t, err)
	r, err := store.Open(context.Background(), name, nil)
	require.NoError(t, err)
	parser, err := NewParquetParser(context.Background(), store, r, name, ParquetFileMeta{Loc: time.UTC})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, parser.Close()) })

	// The action is reading one row after metadata-driven parser setup; the
	// expected result is the corrected Gregorian date/time values.
	require.NoError(t, parser.ReadRow())
	row := parser.LastRow().Row
	require.Len(t, row, 3)
	require.Equal(t, "1582-10-04", row[0].GetMysqlTime().String())
	for _, datum := range row[1:] {
		got, err := datum.GetMysqlTime().GoTime(time.UTC)
		require.NoError(t, err)
		require.Equal(t, time.Date(1582, 10, 4, 12, 34, 56, 789123000, time.UTC), got)
	}
}

func TestSparkLegacyRebaseBoundaries(t *testing.T) {
	// Scenario: exercise the first generated switch and the pre-table fallback.
	// The test calls the pure rebasing helpers and checks that modern timestamps
	// remain unchanged, covering the boundary branches without a live cluster.
	require.Equal(t, -682944, rebaseJulianToGregorianDays(-682945))
	require.Equal(t, -646420, rebaseJulianToGregorianDays(-646420))

	legacy := time.Date(1582, 10, 14, 12, 34, 56, 789123000, time.UTC).UnixMicro()
	expected := time.Date(1582, 10, 4, 12, 34, 56, 789123000, time.UTC).UnixMicro()
	got, err := rebaseSparkJulianToGregorianMicros(sparkRebaseDefaultTimeZoneID, legacy)
	require.NoError(t, err)
	require.Equal(t, expected, got)

	modern := time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC).UnixMicro()
	got, err = rebaseSparkJulianToGregorianMicros(sparkRebaseDefaultTimeZoneID, modern)
	require.NoError(t, err)
	require.Equal(t, modern, got)
}

func TestSparkLegacyRebaseDoesNotAlterNonSparkParquet(t *testing.T) {
	// Scenario: a non-Spark Parquet writer has no legacy marker. The action is
	// parsing its ancient timestamp, and the expected result is the original
	// proleptic-Gregorian value with no calendar correction.
	value := time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC).UnixMicro()
	columns := []ParquetColumn{
		{
			Name:      "ts",
			Type:      parquet.Types.Int64,
			Converted: schema.ConvertedTypes.TimestampMicros,
			Gen: func(_ int) (any, []int16) {
				return []int64{value}, []int16{1}
			},
		},
	}
	dir := t.TempDir()
	name := "non-spark.parquet"
	require.NoError(t, WriteParquetFile(dir, name, columns, 1))
	store, err := storage.NewLocalStorage(dir)
	require.NoError(t, err)
	r, err := store.Open(context.Background(), name, nil)
	require.NoError(t, err)
	parser, err := NewParquetParser(context.Background(), store, r, name, ParquetFileMeta{Loc: time.UTC})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, parser.Close()) })
	require.NoError(t, parser.ReadRow())
	got, err := parser.LastRow().Row[0].GetMysqlTime().GoTime(time.UTC)
	require.NoError(t, err)
	require.Equal(t, time.Date(1400, 3, 10, 0, 0, 0, 0, time.UTC), got)
	require.IsType(t, types.Datum{}, parser.LastRow().Row[0])
}

func TestParquetLogicalTimestampSemantics(t *testing.T) {
	// Scenario: Parquet logical timestamps can represent UTC instants or local
	// wall clocks. The action is parsing both forms in Asia/Shanghai; only the
	// instant form should be shifted by the parser location.
	const timestampMillis = int64(1603963672356)
	const timestampMicros = int64(1603963672356956)
	columns := []ParquetColumn{
		{
			Name:    "instant_millis",
			Type:    parquet.Types.Int64,
			Logical: schema.NewTimestampLogicalType(true, schema.TimeUnitMillis),
			Gen: func(_ int) (any, []int16) {
				return []int64{timestampMillis}, []int16{1}
			},
		},
		{
			Name:    "instant_micros",
			Type:    parquet.Types.Int64,
			Logical: schema.NewTimestampLogicalType(true, schema.TimeUnitMicros),
			Gen: func(_ int) (any, []int16) {
				return []int64{timestampMicros}, []int16{1}
			},
		},
		{
			Name:    "local_millis",
			Type:    parquet.Types.Int64,
			Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitMillis),
			Gen: func(_ int) (any, []int16) {
				return []int64{timestampMillis}, []int16{1}
			},
		},
		{
			Name:    "local_micros",
			Type:    parquet.Types.Int64,
			Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitMicros),
			Gen: func(_ int) (any, []int16) {
				return []int64{timestampMicros}, []int16{1}
			},
		},
	}
	dir := t.TempDir()
	name := "logical-timestamps.parquet"
	require.NoError(t, WriteParquetFile(dir, name, columns, 1))
	store, err := storage.NewLocalStorage(dir)
	require.NoError(t, err)
	r, err := store.Open(context.Background(), name, nil)
	require.NoError(t, err)
	loc, err := time.LoadLocation("Asia/Shanghai")
	require.NoError(t, err)
	parser, err := NewParquetParser(context.Background(), store, r, name, ParquetFileMeta{Loc: loc})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, parser.Close()) })
	require.Equal(t, []schema.ConvertedType{
		schema.ConvertedTypes.TimestampMillis,
		schema.ConvertedTypes.TimestampMicros,
		schema.ConvertedTypes.TimestampMillis,
		schema.ConvertedTypes.TimestampMicros,
	}, []schema.ConvertedType{
		parser.colTypes[0].converted,
		parser.colTypes[1].converted,
		parser.colTypes[2].converted,
		parser.colTypes[3].converted,
	})
	require.True(t, parser.colTypes[0].IsAdjustedToUTC)
	require.True(t, parser.colTypes[1].IsAdjustedToUTC)
	require.False(t, parser.colTypes[2].IsAdjustedToUTC)
	require.False(t, parser.colTypes[3].IsAdjustedToUTC)
	require.NoError(t, parser.ReadRow())
	expected := []time.Time{
		time.Date(2020, 10, 29, 17, 27, 52, 356000000, time.UTC),
		time.Date(2020, 10, 29, 17, 27, 52, 356956000, time.UTC),
		time.Date(2020, 10, 29, 9, 27, 52, 356000000, time.UTC),
		time.Date(2020, 10, 29, 9, 27, 52, 356956000, time.UTC),
	}
	for i, want := range expected {
		got, err := parser.LastRow().Row[i].GetMysqlTime().GoTime(time.UTC)
		require.NoError(t, err)
		require.Equal(t, want, got)
	}
}

func TestParquetLogicalTimestampRejectsNanoseconds(t *testing.T) {
	// Scenario: nanosecond logical timestamps are outside this importer’s
	// supported precision. Build a file with that type through a close-tracking
	// reader and expect both an explicit construction error and reader cleanup.
	dir := t.TempDir()
	name := "logical-timestamp-nanos.parquet"
	require.NoError(t, WriteParquetFile(dir, name, []ParquetColumn{{
		Name:    "ts",
		Type:    parquet.Types.Int64,
		Logical: schema.NewTimestampLogicalType(false, schema.TimeUnitNanos),
		Gen: func(_ int) (any, []int16) {
			return []int64{1603963672356956000}, []int16{1}
		},
	}}, 1))
	store, err := storage.NewLocalStorage(dir)
	require.NoError(t, err)
	r, err := store.Open(context.Background(), name, nil)
	require.NoError(t, err)
	trackingReader := &closeTrackingReadSeekCloser{ReadSeekCloser: r}
	parser, err := NewParquetParser(context.Background(), store, trackingReader, name, ParquetFileMeta{Loc: time.UTC})
	require.Nil(t, parser)
	require.ErrorContains(t, err, "unsupported timestamp time unit")
	require.True(t, trackingReader.closed.Load())
}
