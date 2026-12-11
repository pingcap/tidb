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

package server

import (
	"bytes"
	"math"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/format/textrow"
	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/server/internal/column"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/codec"
	"github.com/pingcap/tidb/pkg/util/rowcodec"
	"github.com/stretchr/testify/require"
)

func TestEncodeRowToBinaryPacketMatchesChunkDump(t *testing.T) {
	ftVarchar := types.NewFieldType(mysql.TypeVarchar)
	ftVarchar.SetCharset(charset.CharsetASCII)
	ftVarchar.SetCollate(charset.CollationASCII)

	// utf8mb4_0900_bin does not need restored data, so PK is decoded from CommonHandle.
	ftPKNoRestore := types.NewFieldType(mysql.TypeVarchar)
	ftPKNoRestore.SetCharset(charset.CharsetUTF8MB4)
	ftPKNoRestore.SetCollate("utf8mb4_0900_bin")

	ftTiny := types.NewFieldType(mysql.TypeTiny)
	ftShort := types.NewFieldType(mysql.TypeShort)
	ftLong := types.NewFieldType(mysql.TypeLong)
	ftLongUnsigned := types.NewFieldType(mysql.TypeLong)
	ftLongUnsigned.AddFlag(mysql.UnsignedFlag)
	ftLongLong := types.NewFieldType(mysql.TypeLonglong)
	ftLongLongUnsigned := types.NewFieldType(mysql.TypeLonglong)
	ftLongLongUnsigned.AddFlag(mysql.UnsignedFlag)
	ftFloat := types.NewFieldType(mysql.TypeFloat)
	ftDouble := types.NewFieldType(mysql.TypeDouble)
	ftYear := types.NewFieldType(mysql.TypeYear)
	ftBlob := types.NewFieldType(mysql.TypeBlob)
	ftBlob.SetCharset(charset.CharsetBin)
	ftBlob.SetCollate(charset.CollationBin)

	cols := []rowcodec.ColInfo{
		{ID: 1, Ft: ftPKNoRestore}, // CommonHandle PK (not stored in row value)
		{ID: 2, Ft: ftVarchar},
		{ID: 3, Ft: ftTiny},
		{ID: 4, Ft: ftShort},
		{ID: 5, Ft: ftLong},
		{ID: 6, Ft: ftLongUnsigned},
		{ID: 7, Ft: ftLongLong},
		{ID: 8, Ft: ftLongLongUnsigned},
		{ID: 9, Ft: ftFloat},
		{ID: 10, Ft: ftDouble},
		{ID: 11, Ft: ftYear},
		{ID: 12, Ft: ftBlob},
		{ID: 13, Ft: ftVarchar}, // NULL
	}
	colInfos := make([]*column.Info, len(cols))
	fts := make([]*types.FieldType, len(cols))
	for i, c := range cols {
		fts[i] = c.Ft
		colInfos[i] = &column.Info{
			Type:    c.Ft.GetType(),
			Charset: uint16(mysql.CollationNames[c.Ft.GetCollate()]),
			Flag:    uint16(c.Ft.GetFlag()),
		}
	}

	// Encode common handle for PK col 1 = "user00001234567890"
	pkDatum := types.NewCollationStringDatum("user00001234567890", "utf8mb4_0900_bin")
	encPK, err := codec.EncodeKey(time.UTC, nil, pkDatum)
	require.NoError(t, err)
	handle, err := kv.NewCommonHandle(encPK)
	require.NoError(t, err)

	// Encode row value containing cols 2..13 (col 1 lives in handle, col 13 is NULL).
	var enc rowcodec.Encoder
	rowColIDs := []int64{2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13}
	rowDatums := []types.Datum{
		types.NewStringDatum("hello world"),
		types.NewIntDatum(-5),
		types.NewIntDatum(-1024),
		types.NewIntDatum(-123456),
		types.NewUintDatum(3000000000),
		types.NewIntDatum(-9000000000000),
		types.NewUintDatum(18000000000000000000),
		types.NewFloat32Datum(3.25),
		types.NewFloat64Datum(-12345.6789),
		types.NewIntDatum(2026),
		types.NewBytesDatum([]byte{0x00, 0x01, 0xff, 0xfe}),
		types.NewDatum(nil),
	}
	rowVal, err := enc.Encode(time.UTC, rowColIDs, rowDatums, nil, nil)
	require.NoError(t, err)

	dbMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, cols, []int64{1})
	require.True(t, dbMeta.Eligible)

	// Reference path: ChunkDecoder + column.DumpBinaryRow
	chk := chunk.New(fts, 1, 1)
	cd := rowcodec.NewChunkDecoder(cols, []int64{1}, nil, time.UTC)
	require.NoError(t, cd.DecodeToChunk(rowVal, 0, handle, chk))
	resEnc := textrow.NewResultEncoder(charset.CharsetUTF8MB4)
	require.True(t, resEnc.IsBinaryRowNoop())
	want, err := column.DumpBinaryRow([]byte{1, 2, 3, 4}, colInfos, chk.GetRow(0), resEnc)
	require.NoError(t, err)

	// Direct path
	var scratch []byte
	got, ok, err := rowcodec.EncodeRowToBinaryPacket([]byte{1, 2, 3, 4}, rowVal, handle, dbMeta, &scratch)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, want, got)

	// Reversed column order (exercises binary search path)
	revCols := make([]rowcodec.ColInfo, len(cols))
	revColInfos := make([]*column.Info, len(cols))
	revFTs := make([]*types.FieldType, len(cols))
	for i := range cols {
		j := len(cols) - 1 - i
		revCols[i] = cols[j]
		revColInfos[i] = colInfos[j]
		revFTs[i] = fts[j]
	}
	revDBMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, revCols, []int64{1})
	revChk := chunk.New(revFTs, 1, 1)
	revCD := rowcodec.NewChunkDecoder(revCols, []int64{1}, nil, time.UTC)
	require.NoError(t, revCD.DecodeToChunk(rowVal, 0, handle, revChk))
	wantRev, err := column.DumpBinaryRow([]byte{9, 8, 7, 6}, revColInfos, revChk.GetRow(0), resEnc)
	require.NoError(t, err)
	gotRev, ok, err := rowcodec.EncodeRowToBinaryPacket([]byte{9, 8, 7, 6}, rowVal, handle, revDBMeta, &scratch)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, wantRev, gotRev)

	// Missing column (added column needing default value) must trigger clean fallback
	missingCols := append(append([]rowcodec.ColInfo(nil), cols...), rowcodec.ColInfo{ID: 99, Ft: ftVarchar})
	missingMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, missingCols, []int64{1})
	prefix := []byte{0xaa, 0xbb, 0xcc, 0xdd}
	gotMiss, ok, err := rowcodec.EncodeRowToBinaryPacket(prefix, rowVal, handle, missingMeta, &scratch)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, prefix, gotMiss)

	// IntHandle test
	intCols := []rowcodec.ColInfo{
		{ID: 1, Ft: ftLongLong},
		{ID: 2, Ft: ftVarchar},
	}
	intVal, err := enc.Encode(time.UTC, []int64{2}, []types.Datum{types.NewStringDatum("pk-int-val")}, nil, nil)
	require.NoError(t, err)
	intDBMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, intCols, []int64{1})
	intChk := chunk.New([]*types.FieldType{ftLongLong, ftVarchar}, 1, 1)
	intCD := rowcodec.NewChunkDecoder(intCols, []int64{1}, nil, time.UTC)
	require.NoError(t, intCD.DecodeToChunk(intVal, 0, kv.IntHandle(424242), intChk))
	intColInfos := []*column.Info{
		{Type: mysql.TypeLonglong},
		{Type: mysql.TypeVarchar, Charset: uint16(mysql.CollationNames[charset.CollationASCII])},
	}
	wantInt, err := column.DumpBinaryRow([]byte{0, 0, 0, 0}, intColInfos, intChk.GetRow(0), resEnc)
	require.NoError(t, err)
	gotInt, ok, err := rowcodec.EncodeRowToBinaryPacket([]byte{0, 0, 0, 0}, intVal, kv.IntHandle(424242), intDBMeta, &scratch)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, wantInt, gotInt)
}

func TestEncodeRowToBinaryPacketEdgeTypesAndCharsets(t *testing.T) {
	ftInt24 := types.NewFieldType(mysql.TypeInt24)
	ftChar := types.NewFieldType(mysql.TypeString)
	ftChar.SetCharset(charset.CharsetUTF8MB4)
	ftChar.SetCollate(charset.CollationUTF8MB4)
	ftBinary := types.NewFieldType(mysql.TypeString)
	ftBinary.SetCharset(charset.CharsetBin)
	ftBinary.SetCollate(charset.CollationBin)
	ftTinyBlob := types.NewFieldType(mysql.TypeTinyBlob)
	ftTinyBlob.SetCharset(charset.CharsetBin)
	ftTinyBlob.SetCollate(charset.CollationBin)
	ftMediumBlob := types.NewFieldType(mysql.TypeMediumBlob)
	ftMediumBlob.SetCharset(charset.CharsetBin)
	ftMediumBlob.SetCollate(charset.CollationBin)
	ftLongBlob := types.NewFieldType(mysql.TypeLongBlob)
	ftLongBlob.SetCharset(charset.CharsetBin)
	ftLongBlob.SetCollate(charset.CollationBin)
	ftFloat := types.NewFieldType(mysql.TypeFloat)
	ftDouble := types.NewFieldType(mysql.TypeDouble)
	ftBigInt := types.NewFieldType(mysql.TypeLonglong)

	cols := []rowcodec.ColInfo{
		{ID: 1, Ft: ftBigInt},
		{ID: 2, Ft: ftInt24},
		{ID: 3, Ft: ftChar},
		{ID: 4, Ft: ftBinary},
		{ID: 5, Ft: ftTinyBlob},
		{ID: 6, Ft: ftMediumBlob},
		{ID: 7, Ft: ftLongBlob},
		{ID: 8, Ft: ftFloat},
		{ID: 9, Ft: ftDouble},
	}
	colInfos := make([]*column.Info, len(cols))
	fts := make([]*types.FieldType, len(cols))
	for i, c := range cols {
		fts[i] = c.Ft
		colInfos[i] = &column.Info{
			Type:    c.Ft.GetType(),
			Charset: uint16(mysql.CollationNames[c.Ft.GetCollate()]),
			Flag:    uint16(c.Ft.GetFlag()),
		}
	}

	var enc rowcodec.Encoder
	rowVal, err := enc.Encode(time.UTC, []int64{2, 3, 4, 5, 6, 7, 8, 9}, []types.Datum{
		types.NewIntDatum(-8388608),
		types.NewStringDatum("abc"),
		types.NewBytesDatum([]byte{'x', 0x00, 'y'}),
		types.NewBytesDatum([]byte{0x01, 0x02}),
		types.NewBytesDatum(bytes.Repeat([]byte{'m'}, 300)),
		types.NewBytesDatum(bytes.Repeat([]byte{'l'}, 70000)),
		types.NewFloat32Datum(float32(math.Copysign(0, -1))),
		types.NewFloat64Datum(math.Copysign(0, -1)),
	}, nil, nil)
	require.NoError(t, err)

	dbMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, cols, []int64{1})
	require.True(t, dbMeta.Eligible)

	chk := chunk.New(fts, 1, 1)
	cd := rowcodec.NewChunkDecoder(cols, []int64{1}, nil, time.UTC)
	require.NoError(t, cd.DecodeToChunk(rowVal, 0, kv.IntHandle(7), chk))

	resEnc := textrow.NewResultEncoder(charset.CharsetUTF8MB4)
	require.True(t, resEnc.IsBinaryRowNoop())
	want, err := column.DumpBinaryRow([]byte{1, 2, 3, 4}, colInfos, chk.GetRow(0), resEnc)
	require.NoError(t, err)

	var scratch []byte
	got, ok, err := rowcodec.EncodeRowToBinaryPacket([]byte{1, 2, 3, 4}, rowVal, kv.IntHandle(7), dbMeta, &scratch)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, want, got)

	// Verify non-UTF8 / binary / empty character_set_results do not take the no-op direct path.
	require.True(t, textrow.NewResultEncoder(charset.CharsetUTF8).IsBinaryRowNoop())
	require.False(t, textrow.NewResultEncoder(charset.CharsetGBK).IsBinaryRowNoop())
	require.False(t, textrow.NewResultEncoder(charset.CharsetLatin1).IsBinaryRowNoop())
	require.False(t, textrow.NewResultEncoder(charset.CharsetBin).IsBinaryRowNoop())
	require.False(t, textrow.NewResultEncoder("").IsBinaryRowNoop())

	// Verify narrow projection on a wide row does not eagerly over-allocate cap(dst) to len(rowVal).
	wideCols := []rowcodec.ColInfo{{ID: 1, Ft: ftBigInt}}
	wideMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, wideCols, []int64{1})
	require.True(t, wideMeta.Eligible)
	wideVal, err := enc.Encode(time.UTC, []int64{7}, []types.Datum{
		types.NewBytesDatum(bytes.Repeat([]byte{'z'}, 1<<20)),
	}, nil, nil)
	require.NoError(t, err)
	wideGot, ok, err := rowcodec.EncodeRowToBinaryPacket(make([]byte, 4, 64), wideVal, kv.IntHandle(42), wideMeta, &scratch)
	require.NoError(t, err)
	require.True(t, ok)
	require.Less(t, cap(wideGot), 4096)
	wideChk := chunk.New([]*types.FieldType{ftBigInt}, 1, 1)
	wideCD := rowcodec.NewChunkDecoder(wideCols, []int64{1}, nil, time.UTC)
	require.NoError(t, wideCD.DecodeToChunk(wideVal, 0, kv.IntHandle(42), wideChk))
	wideWant, err := column.DumpBinaryRow([]byte{0, 0, 0, 0}, []*column.Info{{Type: mysql.TypeLonglong}}, wideChk.GetRow(0), resEnc)
	require.NoError(t, err)
	require.Equal(t, wideWant, wideGot)
}

func BenchmarkDirectBinaryWireVsChunkDump(b *testing.B) {
	ftASCII := types.NewFieldType(mysql.TypeVarchar)
	ftASCII.SetCharset(charset.CharsetASCII)
	ftASCII.SetCollate(charset.CollationASCII)

	// 1) YCSB-like 11-column row: VARCHAR(64) CommonHandle PK + 10x VARCHAR(100) fields.
	ycsbCols := make([]rowcodec.ColInfo, 11)
	ycsbColInfos := make([]*column.Info, 11)
	ycsbFTs := make([]*types.FieldType, 11)
	for i := range 11 {
		ycsbCols[i] = rowcodec.ColInfo{ID: int64(i + 1), Ft: ftASCII}
		ycsbFTs[i] = ftASCII
		ycsbColInfos[i] = &column.Info{
			Type:    ftASCII.GetType(),
			Charset: uint16(mysql.CollationNames[ftASCII.GetCollate()]),
		}
	}
	pkDatum := types.NewCollationStringDatum("user482910482910482910", charset.CollationASCII)
	encPK, err := codec.EncodeKey(time.UTC, nil, pkDatum)
	require.NoError(b, err)
	ycsbHandle, err := kv.NewCommonHandle(encPK)
	require.NoError(b, err)

	var enc rowcodec.Encoder
	// ascii_bin has PAD SPACE semantics (NeedRestoredData == true), so TiDB
	// stores YCSB_KEY (col 1) in rowVal alongside FIELD0..FIELD9 (cols 2..11).
	ycsbColIDs := make([]int64, 11)
	ycsbDatums := make([]types.Datum, 11)
	ycsbColIDs[0] = 1
	ycsbDatums[0] = pkDatum
	fieldVal := string(bytes.Repeat([]byte{'a'}, 100))
	for i := range 10 {
		ycsbColIDs[i+1] = int64(i + 2)
		ycsbDatums[i+1] = types.NewStringDatum(fieldVal)
	}
	ycsbRowVal, err := enc.Encode(time.UTC, ycsbColIDs, ycsbDatums, nil, nil)
	require.NoError(b, err)
	ycsbMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, ycsbCols, []int64{1})
	require.True(b, ycsbMeta.Eligible)
	resEnc := textrow.NewResultEncoder(charset.CharsetUTF8MB4)

	b.Run("YCSB11Col/ChunkDecodeAndDump_PerQueryAlloc", func(b *testing.B) {
		dst := make([]byte, 4, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			chk := chunk.New(ycsbFTs, 1, 1)
			cd := rowcodec.NewChunkDecoder(ycsbCols, []int64{1}, nil, time.UTC)
			if err := cd.DecodeToChunk(ycsbRowVal, 0, ycsbHandle, chk); err != nil {
				b.Fatal(err)
			}
			out, err := column.DumpBinaryRow(dst[:4], ycsbColInfos, chk.GetRow(0), resEnc)
			if err != nil {
				b.Fatal(err)
			}
			dst = out
		}
	})

	b.Run("YCSB11Col/ChunkDecodeAndDump_Reused", func(b *testing.B) {
		chk := chunk.New(ycsbFTs, 1, 1)
		cd := rowcodec.NewChunkDecoder(ycsbCols, []int64{1}, nil, time.UTC)
		dst := make([]byte, 4, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			chk.Reset()
			if err := cd.DecodeToChunk(ycsbRowVal, 0, ycsbHandle, chk); err != nil {
				b.Fatal(err)
			}
			out, err := column.DumpBinaryRow(dst[:4], ycsbColInfos, chk.GetRow(0), resEnc)
			if err != nil {
				b.Fatal(err)
			}
			dst = out
		}
	})

	b.Run("YCSB11Col/DirectBinaryWire", func(b *testing.B) {
		dst := make([]byte, 4, 2048)
		var scratch []byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, ok, err := rowcodec.EncodeRowToBinaryPacket(dst[:4], ycsbRowVal, ycsbHandle, ycsbMeta, &scratch)
			if err != nil || !ok {
				b.Fatalf("direct encode failed: ok=%v err=%v", ok, err)
			}
			dst = out
		}
	})

	// 2) Sysbench oltp_point_select: SELECT c FROM sbtest WHERE id = ? (IntHandle, 1x CHAR(120)).
	ftChar := types.NewFieldType(mysql.TypeString)
	ftChar.SetCharset(charset.CharsetUTF8MB4)
	ftChar.SetCollate(charset.CollationUTF8MB4)
	sbCols := []rowcodec.ColInfo{{ID: 3, Ft: ftChar}}
	sbFTs := []*types.FieldType{ftChar}
	sbColInfos := []*column.Info{{
		Type:    ftChar.GetType(),
		Charset: uint16(mysql.CollationNames[ftChar.GetCollate()]),
	}}
	sbRowVal, err := enc.Encode(time.UTC, []int64{2, 3, 4}, []types.Datum{
		types.NewIntDatum(12345),
		types.NewStringDatum(string(bytes.Repeat([]byte{'0'}, 119))),
		types.NewStringDatum(string(bytes.Repeat([]byte{'1'}, 59))),
	}, nil, nil)
	require.NoError(b, err)
	sbMeta := rowcodec.BuildDirectBinaryMeta(nil, nil, sbCols, []int64{1})
	require.True(b, sbMeta.Eligible)
	sbHandle := kv.IntHandle(424242)

	b.Run("SysbenchPointSelect/ChunkDecodeAndDump_PerQueryAlloc", func(b *testing.B) {
		dst := make([]byte, 4, 2048)
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			chk := chunk.New(sbFTs, 1, 1)
			cd := rowcodec.NewChunkDecoder(sbCols, []int64{1}, nil, time.UTC)
			if err := cd.DecodeToChunk(sbRowVal, 0, sbHandle, chk); err != nil {
				b.Fatal(err)
			}
			out, err := column.DumpBinaryRow(dst[:4], sbColInfos, chk.GetRow(0), resEnc)
			if err != nil {
				b.Fatal(err)
			}
			dst = out
		}
	})

	b.Run("SysbenchPointSelect/DirectBinaryWire", func(b *testing.B) {
		dst := make([]byte, 4, 2048)
		var scratch []byte
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			out, ok, err := rowcodec.EncodeRowToBinaryPacket(dst[:4], sbRowVal, sbHandle, sbMeta, &scratch)
			if err != nil || !ok {
				b.Fatalf("direct encode failed: ok=%v err=%v", ok, err)
			}
			dst = out
		}
	})
}
