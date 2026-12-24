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

package geocodec

import (
	"encoding/hex"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPoint(t *testing.T) {
	stored, err := Point(4326, 1, 2)
	require.NoError(t, err)
	// MySQL 9.7.2's HEX(ST_SRID(Point(1, 2), 4326)), after the version byte.
	require.Equal(t, "01E61000000101000000000000000000F03F0000000000000040", hexUpper(stored))
	bare, err := StoredToBare(stored)
	require.NoError(t, err)
	require.NoError(t, CheckBare(bare))
	// PostGIS 3.6.1's ST_AsEWKB(ST_MakePoint(1, 2, 3)) and of (1, 2, 3, 4), with the SRID before
	// the type, as the bare value holds it.
	stored, err = Point(0, 1, 2, 3)
	require.NoError(t, err)
	require.Equal(t, "01000000000101000080000000000000F03F00000000000000400000000000000840", hexUpper(stored))
	stored, err = Point(0, 1, 2, 3, 4)
	require.NoError(t, err)
	require.Equal(t, "010000000001010000C0000000000000F03F000000000000004000000000000008400000000000001040", hexUpper(stored))
	require.NoError(t, CheckBare(stored[1:]))
	_, err = Point(0, 1, 2, 3, 4, 5)
	require.ErrorIs(t, err, ErrInvalid)
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		_, err := Point(0, v, 0)
		require.ErrorIs(t, err, ErrInvalid)
		_, err = Point(0, 0, v)
		require.ErrorIs(t, err, ErrInvalid)
		_, err = Point(0, 0, 0, v)
		require.ErrorIs(t, err, ErrInvalid)
		_, err = Point(0, 0, 0, 0, v)
		require.ErrorIs(t, err, ErrInvalid)
	}
}

func TestPointZM(t *testing.T) {
	for b, want := range map[string][4]any{
		"00000000010100000000000000000000F03F0000000000000040":                               {0.0, false, 0.0, false},
		"000000000101000080000000000000F03F00000000000000400000000000000840":                 {3.0, true, 0.0, false},
		"000000000101000040000000000000F03F00000000000000400000000000001040":                 {0.0, false, 4.0, true},
		"0000000001010000C0000000000000F03F000000000000004000000000000008400000000000001040": {3.0, true, 4.0, true},
	} {
		z, hasZ, err := PointZ(mustHex(t, b))
		require.NoError(t, err)
		m, hasM, err := PointM(mustHex(t, b))
		require.NoError(t, err)
		require.Equal(t, want, [4]any{z, hasZ, m, hasM}, b)
	}
	for _, b := range []string{
		"000000000101000080000000000000F87F000000000000F87F000000000000F87F",                         // POINT Z EMPTY
		"0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F", // LINESTRING(0 0,1 1)
		"000000000101000080000000000000F03F0000000000000040",                                         // cut short
		"0000000001",
	} {
		_, _, err := PointZ(mustHex(t, b))
		require.ErrorIs(t, err, ErrInvalid, b)
		_, _, err = PointM(mustHex(t, b))
		require.ErrorIs(t, err, ErrInvalid, b)
	}
}

func TestPointXY(t *testing.T) {
	x, y, err := PointXY(mustHex(t, "E61000000101000000000000000000F03F0000000000000040"))
	require.NoError(t, err)
	require.Equal(t, [2]float64{1, 2}, [2]float64{x, y})
	// POINT ZM (1 2 3 4) reads as its X and Y.
	x, y, err = PointXY(mustHex(t, "0000000001010000C0000000000000F03F000000000000004000000000000008400000000000001040"))
	require.NoError(t, err)
	require.Equal(t, [2]float64{1, 2}, [2]float64{x, y})
	for _, b := range []string{
		"000000000101000000000000000000F87F000000000000F87F",                                         // POINT EMPTY
		"0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F", // LINESTRING(0 0,1 1)
		"00000000010100000000000000000000F03F",                                                       // cut short
		"000000",
	} {
		_, _, err := PointXY(mustHex(t, b))
		require.ErrorIs(t, err, ErrInvalid, b)
	}
}

func TestSetPointXY(t *testing.T) {
	// POINT ZM (1 2 3 4) at 4326 keeps its SRID, Z and M; the input is not changed.
	bare := mustHex(t, "E610000001010000C0000000000000F03F000000000000004000000000000008400000000000001040")
	got, err := SetPointXY(bare, 9, -0.5)
	require.NoError(t, err)
	require.Equal(t, mustHex(t, "01E610000001010000C00000000000002240000000000000E0BF00000000000008400000000000001040"), got)
	require.Equal(t, mustHex(t, "E610000001010000C0000000000000F03F000000000000004000000000000008400000000000001040"), bare)
	for _, xy := range [][2]float64{{math.NaN(), 1}, {1, math.Inf(-1)}} {
		_, err = SetPointXY(bare, xy[0], xy[1])
		require.ErrorIs(t, err, ErrInvalid)
	}
	for _, b := range []string{
		"0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F", // LINESTRING
		"000000000101000000000000000000F87F000000000000F87F",                                         // POINT EMPTY
		"000000000101000080000000000000F87F000000000000F87F000000000000F87F",                         // POINT Z EMPTY
	} {
		_, err = SetPointXY(mustHex(t, b), 1, 2)
		require.ErrorIs(t, err, ErrInvalid, b)
	}
}

func TestHasZM(t *testing.T) {
	for b, want := range map[string][2]bool{
		"00000000010100000000000000000000F03F0000000000000040":                                 {false, false},
		"000000000101000080000000000000F03F00000000000000400000000000000840":                   {true, false},
		"000000000101000040000000000000F03F00000000000000400000000000000840":                   {false, true},
		"0000000001010000C0000000000000F03F000000000000004000000000000008400000000000001040":   {true, true},
		"000000000107000040010000000101000040000000000000F03F00000000000000400000000000000840": {false, true},
	} {
		z, m, err := HasZM(mustHex(t, b))
		require.NoError(t, err)
		require.Equal(t, want, [2]bool{z, m}, b)
	}
	_, _, err := HasZM(mustHex(t, "0000000001"))
	require.ErrorIs(t, err, ErrInvalid)
}

func TestWithSRID(t *testing.T) {
	bare := mustHex(t, "00000000010100000000000000000000F03F0000000000000040")
	require.Equal(t, "01E6100000010100000000000000000000F03F0000000000000040", hexUpper(WithSRID(bare, 4326)))
	// bare is not changed.
	require.Equal(t, "00000000010100000000000000000000F03F0000000000000040", hexUpper(bare))
}

func TestVisitXY(t *testing.T) {
	var got [][2]float64
	visit := func(x, y float64) error {
		got = append(got, [2]float64{x, y})
		return nil
	}
	// GEOMETRYCOLLECTION(POINT M (1 2 9),POINT EMPTY,LINESTRING M (3 4 9,5 6 9)): positions in
	// order, POINT EMPTY has none, and M is not given.
	b := "00000000 0107000040 03000000" +
		" 0101000040 000000000000F03F 0000000000000040 0000000000002240" +
		" 0101000040 000000000000F87F 000000000000F87F 000000000000F87F" +
		" 0102000040 02000000 0000000000000840 0000000000001040 0000000000002240 0000000000001440 0000000000001840 0000000000002240"
	require.NoError(t, VisitXY(mustHex(t, b), visit))
	require.Equal(t, [][2]float64{{1, 2}, {3, 4}, {5, 6}}, got)

	// The first error stops the visit.
	stop := errors.New("stop")
	got = nil
	require.ErrorIs(t, VisitXY(mustHex(t, b), func(x, y float64) error {
		got = append(got, [2]float64{x, y})
		if x == 3 {
			return stop
		}
		return nil
	}), stop)
	require.Equal(t, [][2]float64{{1, 2}, {3, 4}}, got)

	// A value CheckBare refuses is its error, not visit's.
	require.ErrorIs(t, VisitXY(mustHex(t, b[:len(b)-2]), func(float64, float64) error { return stop }), ErrInvalid)
	require.ErrorIs(t, VisitXY(nil, visit), ErrInvalid)
}

func hexUpper(b []byte) string {
	return strings.ToUpper(hex.EncodeToString(b))
}

func TestVisitParts(t *testing.T) {
	type part struct {
		typ  GeomType
		seqs [][]float64
	}
	var got []part
	visit := func(typ GeomType, seqs [][]float64) error {
		got = append(got, part{typ, seqs})
		return nil
	}
	// GEOMETRYCOLLECTION(POINT M (1 2 9),POINT EMPTY,LINESTRING M (3 4 9,5 6 9),
	// POLYGON M ((0 0 9,1 0 9,0 1 9,0 0 9)),POLYGON M EMPTY,LINESTRING M EMPTY): M is not given.
	b := "00000000 0107000040 06000000" +
		" 0101000040 000000000000F03F 0000000000000040 0000000000002240" +
		" 0101000040 000000000000F87F 000000000000F87F 000000000000F87F" +
		" 0102000040 02000000 0000000000000840 0000000000001040 0000000000002240 0000000000001440 0000000000001840 0000000000002240" +
		" 0103000040 01000000 04000000 0000000000000000 0000000000000000 0000000000002240 000000000000F03F 0000000000000000 0000000000002240" +
		" 0000000000000000 000000000000F03F 0000000000002240 0000000000000000 0000000000000000 0000000000002240" +
		" 0103000040 00000000" +
		" 0102000040 00000000"
	require.NoError(t, VisitParts(mustHex(t, b), visit))
	require.Equal(t, []part{
		{TypePoint, [][]float64{{1, 2}}},
		{TypeLineString, [][]float64{{3, 4, 5, 6}}},
		{TypePolygon, [][]float64{{0, 0, 1, 0, 0, 1, 0, 0}}},
	}, got)

	stop := errors.New("stop")
	require.ErrorIs(t, VisitParts(mustHex(t, b), func(GeomType, [][]float64) error { return stop }), stop)
	require.ErrorIs(t, VisitParts(mustHex(t, b[:len(b)-2]), visit), ErrInvalid)
	require.ErrorIs(t, VisitParts(nil, visit), ErrInvalid)
}
