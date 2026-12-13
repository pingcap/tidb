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

package rowcodec

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/pingcap/tidb/pkg/kv"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

func TestRowPatcherByteExactMatch(t *testing.T) {
	loc := time.UTC
	handle := kv.IntHandle(42)

	decVal := types.NewDecFromStringForTest("12345.67")
	tsVal := types.NewTime(types.FromDate(2026, 12, 8, 1, 2, 3, 0), mysql.TypeTimestamp, 0)
	durVal := types.Duration{Duration: 3*time.Hour + 4*time.Minute, Fsp: 0}

	baseColIDs := []int64{1, 3, 5, 7, 10, 12, 15, 20}
	baseVals := []types.Datum{
		types.NewIntDatum(100),
		types.NewStringDatum("hello world"),
		types.NewDatum(nil),
		types.NewDecimalDatum(decVal),
		types.NewTimeDatum(tsVal),
		types.NewDurationDatum(durVal),
		types.NewFloat64Datum(3.14159),
		types.NewDatum(nil),
	}

	cases := []struct {
		name      string
		colIDs    []int64
		vals      []types.Datum
		newColID  int64
		newVal    types.Datum
		checksum  Checksum
	}{
		{
			name:     "small_append_non_null",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 25,
			newVal:   types.NewStringDatum("casted-value"),
			checksum: NoChecksum{},
		},
		{
			name:     "small_append_null",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 25,
			newVal:   types.NewDatum(nil),
			checksum: NoChecksum{},
		},
		{
			name:     "small_insert_middle_non_null",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 4,
			newVal:   types.NewIntDatum(-987654321),
			checksum: NoChecksum{},
		},
		{
			name:     "small_insert_middle_null",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 8,
			newVal:   types.NewDatum(nil),
			checksum: NoChecksum{},
		},
		{
			name:     "small_insert_first_non_null",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 0,
			newVal:   types.NewUintDatum(999),
			checksum: RawChecksum{Handle: handle},
		},
		{
			name:     "promote_small_to_large_by_col_id",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 300,
			newVal:   types.NewStringDatum("promoted-id"),
			checksum: RawChecksum{Handle: handle},
		},
		{
			name:     "promote_small_to_large_by_col_id_null",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 300,
			newVal:   types.NewDatum(nil),
			checksum: NoChecksum{},
		},
		{
			name:     "promote_small_to_large_by_data_len",
			colIDs:   baseColIDs,
			vals:     baseVals,
			newColID: 25,
			newVal:   types.NewStringDatum(strings.Repeat("x", 70000)),
			checksum: RawChecksum{Handle: handle},
		},
		{
			name:     "already_large_append_non_null",
			colIDs:   []int64{1, 300, 400},
			vals:     []types.Datum{types.NewIntDatum(1), types.NewStringDatum("abc"), types.NewDatum(nil)},
			newColID: 500,
			newVal:   types.NewStringDatum("def"),
			checksum: RawChecksum{Handle: handle},
		},
		{
			name:     "already_large_insert_middle",
			colIDs:   []int64{1, 300, 400},
			vals:     []types.Datum{types.NewIntDatum(1), types.NewStringDatum("abc"), types.NewDatum(nil)},
			newColID: 150,
			newVal:   types.NewStringDatum("mid"),
			checksum: RawChecksum{Handle: handle},
		},
		{
			name:     "all_null_row_insert_non_null",
			colIDs:   []int64{1, 2},
			vals:     []types.Datum{types.NewDatum(nil), types.NewDatum(nil)},
			newColID: 3,
			newVal:   types.NewIntDatum(7),
			checksum: RawChecksum{Handle: handle},
		},
		{
			name:     "empty_row_insert_non_null",
			colIDs:   nil,
			vals:     nil,
			newColID: 1,
			newVal:   types.NewIntDatum(7),
			checksum: NoChecksum{},
		},
	}

	var enc Encoder
	var patcher RowPatcher
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawRow, err := enc.Encode(loc, tc.colIDs, tc.vals, tc.checksum, nil)
			require.NoError(t, err)

			// Expected result from full re-encode.
			fullIDs := append(append([]int64(nil), tc.colIDs...), tc.newColID)
			fullVals := append(append([]types.Datum(nil), tc.vals...), tc.newVal)
			expected, err := enc.Encode(loc, fullIDs, fullVals, tc.checksum, nil)
			require.NoError(t, err)

			// Patcher result.
			require.NoError(t, patcher.Parse(rawRow))
			require.False(t, patcher.HasCol(tc.newColID))
			patched, err := patcher.InsertCol(tc.newColID, &tc.newVal, loc, tc.checksum, nil)
			require.NoError(t, err)
			require.Equal(t, expected, patched)

			// Verify DecodeCol on existing columns.
			if len(tc.colIDs) > 0 && tc.colIDs[0] == 1 && !tc.vals[0].IsNull() {
				ft := types.NewFieldType(mysql.TypeLonglong)
				got, found, err := patcher.DecodeCol(&ColInfo{ID: 1, Ft: ft}, loc)
				require.NoError(t, err)
				require.True(t, found)
				require.Equal(t, tc.vals[0].GetInt64(), got.GetInt64())
			}

			// Verify patched row parses and contains newColID.
			require.NoError(t, patcher.Parse(patched))
			require.True(t, patcher.HasCol(tc.newColID))
		})
	}
}

func TestRowPatcherReplaceByteExactMatch(t *testing.T) {
	loc := time.UTC
	handle := kv.IntHandle(99)

	baseColIDs := []int64{1, 3, 5, 10, 15}
	baseVals := []types.Datum{
		types.NewIntDatum(100),
		types.NewDatum(nil),
		types.NewStringDatum("hello-world-longer"),
		types.NewDatum(nil),
		types.NewFloat64Datum(3.14),
	}

	cases := []struct {
		name      string
		colIDs    []int64
		vals      []types.Datum
		replaceID int64
		newVal    types.Datum
		checksum  Checksum
	}{
		{"non_null_to_longer", baseColIDs, baseVals, 1, types.NewStringDatum("10000000000000"), RawChecksum{Handle: handle}},
		{"non_null_to_shorter", baseColIDs, baseVals, 5, types.NewIntDatum(42), RawChecksum{Handle: handle}},
		{"non_null_to_null", baseColIDs, baseVals, 5, types.NewDatum(nil), RawChecksum{Handle: handle}},
		{"null_to_non_null", baseColIDs, baseVals, 3, types.NewStringDatum("was-null"), RawChecksum{Handle: handle}},
		{"null_to_null", baseColIDs, baseVals, 10, types.NewDatum(nil), RawChecksum{Handle: handle}},
		{"missing_col_insert", baseColIDs, baseVals, 7, types.NewStringDatum("inserted"), NoChecksum{}},
		{"promote_small_to_large", baseColIDs, baseVals, 5, types.NewStringDatum(strings.Repeat("a", 70000)), RawChecksum{Handle: handle}},
		{"large_replace_middle", []int64{1, 300, 400}, []types.Datum{types.NewIntDatum(1), types.NewStringDatum("abc"), types.NewDatum(nil)}, 300, types.NewIntDatum(999999), RawChecksum{Handle: handle}},
	}

	var enc Encoder
	var patcher RowPatcher
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rawRow, err := enc.Encode(loc, tc.colIDs, tc.vals, tc.checksum, nil)
			require.NoError(t, err)

			fullIDs := append([]int64(nil), tc.colIDs...)
			fullVals := append([]types.Datum(nil), tc.vals...)
			found := false
			for i, id := range fullIDs {
				if id == tc.replaceID {
					fullVals[i] = tc.newVal
					found = true
					break
				}
			}
			if !found {
				fullIDs = append(fullIDs, tc.replaceID)
				fullVals = append(fullVals, tc.newVal)
			}
			expected, err := enc.Encode(loc, fullIDs, fullVals, tc.checksum, nil)
			require.NoError(t, err)

			require.NoError(t, patcher.Parse(rawRow))
			patched, err := patcher.ReplaceCol(tc.replaceID, &tc.newVal, loc, tc.checksum, nil)
			require.NoError(t, err)
			require.Equal(t, expected, patched)
		})
	}
}

func BenchmarkRowPatcherVsFullReencode(b *testing.B) {
	loc := time.UTC
	handle := kv.IntHandle(12345)

	for _, numCols := range []int{5, 20, 50} {
		colIDs := make([]int64, numCols)
		vals := make([]types.Datum, numCols)
		colInfos := make([]ColInfo, numCols)
		for i := range numCols {
			colIDs[i] = int64(i + 1)
			if i%2 == 0 {
				vals[i] = types.NewIntDatum(int64(i * 1000))
				colInfos[i] = ColInfo{ID: colIDs[i], Ft: types.NewFieldType(mysql.TypeLonglong)}
			} else {
				vals[i] = types.NewStringDatum(fmt.Sprintf("payload-col-%02d-abcdefghij", i))
				colInfos[i] = ColInfo{ID: colIDs[i], Ft: types.NewFieldType(mysql.TypeVarchar)}
			}
		}

		var enc Encoder
		rawRow, err := enc.Encode(loc, colIDs, vals, NoChecksum{}, nil)
		require.NoError(b, err)

		targetCol := colInfos[0]
		newColID := int64(numCols + 1)
		newVal := types.NewStringDatum("1000")

		b.Run(fmt.Sprintf("FullDecodeEncode/%dcols", numCols), func(b *testing.B) {
			dec := NewDatumMapDecoder(colInfos, loc)
			rowMap := make(map[int64]types.Datum, numCols+1)
			var e Encoder
			var dst []byte
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				for k := range rowMap {
					delete(rowMap, k)
				}
				_, err := dec.DecodeToDatumMap(rawRow, rowMap)
				if err != nil {
					b.Fatal(err)
				}
				rowMap[newColID] = newVal
				ids := make([]int64, 0, len(rowMap))
				ds := make([]types.Datum, 0, len(rowMap))
				for id, v := range rowMap {
					ids = append(ids, id)
					ds = append(ds, v)
				}
				dst, err = e.Encode(loc, ids, ds, RawChecksum{Handle: handle}, dst[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
		})

		b.Run(fmt.Sprintf("RowPatcher/%dcols", numCols), func(b *testing.B) {
			var patcher RowPatcher
			var dst []byte
			b.ResetTimer()
			b.ReportAllocs()
			for range b.N {
				if err := patcher.Parse(rawRow); err != nil {
					b.Fatal(err)
				}
				if patcher.HasCol(newColID) {
					continue
				}
				_, _, err := patcher.DecodeCol(&targetCol, loc)
				if err != nil {
					b.Fatal(err)
				}
				dst, err = patcher.InsertCol(newColID, &newVal, loc, RawChecksum{Handle: handle}, dst[:0])
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
