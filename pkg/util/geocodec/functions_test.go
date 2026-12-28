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
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEWKBPair(t *testing.T) {
	// Canonical EWKB round-trips byte for byte.
	for _, b := range []string{
		"01 01000020 E6100000 0000000000000040 000000000000F03F",
		"01 010000A0 110F0000 000000000000F03F 0000000000000040 0000000000000840",
		"01 01000060 E6100000 000000000000F03F 0000000000000040 0000000000000840",
		"01 010000E0 39300000 000000000000F03F 0000000000000040 0000000000000840 0000000000001040",
		"01 02000020 00000000 00000000",
		"01 03000020 00000000 00000000",
		"01 01000020 E6100000 000000000000F87F 000000000000F87F",
		"01 04000020 00000000 01000000 01 01000000 000000000000F87F 000000000000F87F",
		"01 07000020 00000000 00000000",
		// A ring closes in X and Y; M may differ.
		"01 03000060 00000000 01000000 04000000 0000000000000000 0000000000000000 000000000000F03F 000000000000F03F 0000000000000000 0000000000000040 000000000000F03F 000000000000F03F 0000000000000840 0000000000000000 0000000000000000 0000000000001040",
	} {
		ewkb := mustHex(t, b)
		stored, _, _, err := FromEWKB(ewkb)
		require.NoError(t, err, b)
		bare, err := StoredToBare(stored)
		require.NoError(t, err, b)
		require.Equal(t, ewkb[5:9], bare[:4], b)
		back, err := ToEWKB(bare)
		require.NoError(t, err, b)
		require.Equal(t, ewkb, back, b)
	}
	for in, want := range map[string]string{
		// PostGIS 3.6.1: ST_AsEWKB(ST_SetSRID('POINT(1 2)', 4326), 'XDR').
		"00 20000001 000010E6 3FF0000000000000 4000000000000000": "E6100000 01 01000000 000000000000F03F 0000000000000040",
		// No SRID is SRID 0.
		"01 01000080 000000000000F03F 0000000000000040 0000000000000840": "00000000 01 01000080 000000000000F03F 0000000000000040 0000000000000840",
		// ISO Z and M codes, also mixed with EWKB flags.
		"01 E9030000 000000000000F03F 0000000000000040 0000000000000840":                      "00000000 01 01000080 000000000000F03F 0000000000000040 0000000000000840",
		"01 B90B0000 000000000000F03F 0000000000000040 0000000000000840 0000000000001040":     "00000000 01 010000C0 000000000000F03F 0000000000000040 0000000000000840 0000000000001040",
		"01 EC030000 01000000 00 80000001 3FF0000000000000 4000000000000000 4008000000000000": "00000000 01 04000080 01000000 01 01000080 000000000000F03F 0000000000000040 0000000000000840",
		// POINT EMPTY gets PostGIS's NaN.
		"01 01000020 E6100000 010000000000F87F 000000000000F8FF": "E6100000 01 01000000 000000000000F87F 000000000000F87F",
		"00 00000001 7FF0000000000001 FFF8000000000000":          "00000000 01 01000000 000000000000F87F 000000000000F87F",
	} {
		stored, srid, _, err := FromEWKB(mustHex(t, in))
		require.NoError(t, err, in)
		require.Equal(t, BareToStored(mustHex(t, want)), stored, in)
		require.Equal(t, binary.LittleEndian.Uint32(stored[1:]), srid, in)
	}
	_, _, env, err := FromEWKB(mustHex(t, "01 02000020 E6100000 02000000 0000000000000040 000000000000F03F 00000000000008C0 0000000000001440"))
	require.NoError(t, err)
	require.Equal(t, Envelope{MinX: -3, MinY: 1, MaxX: 2, MaxY: 5, NotEmpty: true}, env)

	// PostGIS's structure rules: a linestring of 2+ points, a ring of 4+ and closed, finite
	// coordinates.
	for _, b := range []string{
		"01 02000020 00000000 01000000 0000000000000000 000000000000F03F",
		"01 03000020 00000000 01000000 03000000 0000000000000000 0000000000000000 000000000000F03F 0000000000000000 0000000000000000 0000000000000000",
		"01 03000020 00000000 01000000 04000000 0000000000000000 0000000000000000 000000000000F03F 0000000000000000 000000000000F03F 000000000000F03F 0000000000000000 0000000000000040",
		"01 01000020 E6100000 000000000000F87F 0000000000000040",
		"01 01000020 E6100000 000000000000F03F",
		"01 04000020 00000000 01000000 01 01000020 E6100000 000000000000F03F 0000000000000040",
		// A member's dimensions must be its parent's.
		"01 04000080 01000000 01 01000000 000000000000F03F 0000000000000040",
		"01 04000000 01000000 01 01000080 000000000000F03F 0000000000000040 0000000000000840",
		"",
	} {
		_, _, _, err := FromEWKB(mustHex(t, b))
		require.ErrorIs(t, err, ErrInvalid, b)
	}
	_, err = ToEWKB(nil)
	require.ErrorIs(t, err, ErrInvalid)
}

func TestWKB(t *testing.T) {
	// ST_AsBinary's WKB is little-endian with OGC type codes, as MySQL 9.7.2 writes it, and
	// Z and M as ISO codes, as PostGIS 3.6.1's ST_AsBinary(g, 'NDR') writes them.
	for wkt, want := range map[string]string{
		"POINT(1 2)":          "0101000000000000000000F03F0000000000000040",
		"LINESTRING(0 0,1 1)": "01020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F",
		"GEOMETRYCOLLECTION(MULTIPOINT((1 2)),GEOMETRYCOLLECTION EMPTY)": "0107000000020000000104000000010000000101000000000000000000F03F0000000000000040010700000000000000",
		"POINT Z(1 2 3)":                       "01E9030000000000000000F03F00000000000000400000000000000840",
		"POINT M(1 2 4)":                       "01D1070000000000000000F03F00000000000000400000000000001040",
		"GEOMETRYCOLLECTION Z EMPTY":           "01EF03000000000000",
		"MULTIPOINT Z((1 2 3))":                "01EC0300000100000001E9030000000000000000F03F00000000000000400000000000000840",
		"LINESTRING ZM(0 0 1 2,1 1 3 4)":       "01BA0B00000200000000000000000000000000000000000000000000000000F03F0000000000000040000000000000F03F000000000000F03F00000000000008400000000000001040",
		"GEOMETRYCOLLECTION M(POINT M(1 2 4))": "01D70700000100000001D1070000000000000000F03F00000000000000400000000000001040",
	} {
		s, err := FromWKB(mustHex(t, want), 4326, false, nil)
		require.NoError(t, err, wkt)
		require.NoError(t, CheckBare(s[1:]), wkt)
		got, err := ToWKB(s[1:], false)
		require.NoError(t, err, wkt)
		require.Equal(t, mustHex(t, want), got, wkt)
	}
	for _, b := range [][]byte{
		emptyPoint(dimsXY),
		emptyPoint(dimsXYZ),
		line(dimsXY),
		collectionOf(TypeMultiPoint, dimsXY, le(TypePoint, dimsXY, coords(1, 2)), emptyPoint(dimsXY)),
		collectionOf(TypeGeometryCollection, dimsXY, le(TypePolygon, dimsXY, count(0))),
	} {
		_, err := ToWKB(bareOf(0, b), false)
		require.ErrorIs(t, err, ErrInvalid, "%X", b)
	}

	for in, want := range map[string][]byte{
		// MySQL 9.7.2 reads big-endian WKB.
		"00 00000001 3FF0000000000000 4000000000000000":                                            le(TypePoint, dimsXY, coords(1, 2)),
		"00 00000002 00000002 3FF0000000000000 4000000000000000 4008000000000000 4010000000000000": line(dimsXY, 1, 2, 3, 4),
		"01 07000000 01000000 00 00000001 3FF0000000000000 4000000000000000":                       collectionOf(TypeGeometryCollection, dimsXY, le(TypePoint, dimsXY, coords(1, 2))),
		// PostGIS 3.6.1: ST_AsBinary('POINT Z(1 2 3)') and ST_AsBinary('POINT M(1 2 4)').
		"01 E9030000 000000000000F03F 0000000000000040 0000000000000840": le(TypePoint, dimsXYZ, coords(1, 2, 3)),
		"01 D1070000 000000000000F03F 0000000000000040 0000000000001040": le(TypePoint, dimsXYM, coords(1, 2, 4)),
		// EWKB's flags, and both forms in one value.
		"01 01000080 000000000000F03F 0000000000000040 0000000000000840":                      le(TypePoint, dimsXYZ, coords(1, 2, 3)),
		"01 EC030000 01000000 00 80000001 3FF0000000000000 4000000000000000 4008000000000000": collectionOf(TypeMultiPoint, dimsXYZ, le(TypePoint, dimsXYZ, coords(1, 2, 3))),
		"00 00000BB9 3FF0000000000000 4000000000000000 4008000000000000 4010000000000000":     le(TypePoint, dimsXYZM, coords(1, 2, 3, 4)),
		"01 EF030000 01000000 01 E9030000 000000000000F03F 0000000000000040 0000000000000840": collectionOf(TypeGeometryCollection, dimsXYZ, le(TypePoint, dimsXYZ, coords(1, 2, 3))),
	} {
		got, err := FromWKB(mustHex(t, in), 4326, false, nil)
		require.NoError(t, err, in)
		require.Equal(t, BareToStored(bareOf(4326, want)), got, in)
	}
	for _, b := range []string{
		"01 01000020 E6100000 000000000000F03F 0000000000000040",
		"01 01000000 000000000000F87F 0000000000000040",
		"01 01000000 000000000000F03F 00000000000000",
		"01 01000000 000000000000F03F 0000000000000040 00",
		"02 01000000 000000000000F03F 0000000000000040",
		"",
	} {
		_, err := FromWKB(mustHex(t, b), 0, false, nil)
		require.ErrorIs(t, err, ErrInvalid, b)
	}
	_, err := FromWKB(nestedCollections(MaxDepth+1), 0, false, nil)
	require.ErrorIs(t, err, ErrTooDeep)
}

// TestWKBStructure checks MySQL's structure rules, which FromWKB adds to the bare value's;
// geometric validity is not checked.
func TestWKBStructure(t *testing.T) {
	pt := func(x, y float64) []byte { return le(TypePoint, dimsXY, coords(x, y)) }
	poly := func(ring ...float64) []byte { return polygon(dimsXY, ring) }
	for _, b := range [][]byte{
		pt(1, 2),
		line(dimsXY, 0, 0, 0, 0),
		poly(0, 0, 2, 2, 2, 0, 0, 2, 0, 0),
		collectionOf(TypeMultiPoint, dimsXY, pt(1, 2)),
		collectionOf(TypeMultiLineString, dimsXY, line(dimsXY, 0, 0, 1, 1)),
		collectionOf(TypeMultiPolygon, dimsXY, poly(0, 0, 1, 0, 1, 1, 0, 0)),
		collectionOf(TypeGeometryCollection, dimsXY),
		collectionOf(TypeGeometryCollection, dimsXY, collectionOf(TypeGeometryCollection, dimsXY), pt(1, 2)),
	} {
		_, err := FromWKB(b, 0, false, nil)
		require.NoError(t, err, "%X", b)
	}
	for _, b := range [][]byte{
		emptyPoint(dimsXY),
		pt(math.Inf(1), 0),
		pt(0, math.NaN()),
		line(dimsXY, 0, 0),
		line(dimsXY),
		poly(0, 0, 1, 0, 0, 0),
		poly(0, 0, 1, 0, 1, 1, 0, 1),
		poly(0, 0, 1, 0, 1, 1, math.Copysign(0, -1), 0),
		le(TypePolygon, dimsXY, count(0)),
		collectionOf(TypeMultiPoint, dimsXY),
		collectionOf(TypeMultiPoint, dimsXY, pt(1, 2), emptyPoint(dimsXY)),
		collectionOf(TypeMultiLineString, dimsXY, line(dimsXY, 0, 0)),
		collectionOf(TypeMultiPolygon, dimsXY),
		collectionOf(TypeGeometryCollection, dimsXY, line(dimsXY, 0, 0)),
	} {
		_, err := FromWKB(b, 0, false, nil)
		require.ErrorIs(t, err, ErrInvalid, "%X", b)
	}
}

// TestWKBPositions checks that FromWKB swaps and checks every position in reading order,
// rings and members included, and stops at the first error, as MySQL reports it.
func TestWKBPositions(t *testing.T) {
	b := collectionOf(TypeGeometryCollection, dimsXYZ,
		le(TypePoint, dimsXYZ, coords(1, 2, 9)),
		polygon(dimsXYZ, []float64{0, 0, 9, 10, 0, 9, 10, 10, 9, 0, 0, 9}, []float64{1, 1, 9, 2, 1, 9, 2, 2, 9, 1, 1, 9}))
	var seen []float64
	s, err := FromWKB(b, 4326, true, func(x, y float64) error {
		seen = append(seen, x, y)
		return nil
	})
	require.NoError(t, err)
	require.Equal(t, []float64{2, 1, 0, 0, 0, 10, 10, 10, 0, 0, 1, 1, 1, 2, 2, 2, 1, 1}, seen)
	got, err := ToWKB(s[1:], true)
	require.NoError(t, err)
	require.Equal(t, mustHex(t, "01EF030000"), got[:5])
	again, err := FromWKB(got, 4326, true, nil)
	require.NoError(t, err)
	require.Equal(t, s, again)

	stop := errors.New("out of range")
	seen = nil
	_, err = FromWKB(b, 4326, false, func(x, y float64) error {
		seen = append(seen, x, y)
		if x == 10 {
			return stop
		}
		return nil
	})
	require.ErrorIs(t, err, stop)
	require.Equal(t, []float64{1, 2, 0, 0, 10, 0}, seen)

	malformed := collectionOf(TypeGeometryCollection, dimsXY, le(TypePoint, dimsXY, coords(1, 2)), line(dimsXY, 0, 0))
	_, err = FromWKB(malformed, 4326, false, func(x, y float64) error { return stop })
	require.ErrorIs(t, err, ErrInvalid)
}

func FuzzWKB(f *testing.F) {
	f.Add(mustHex(f, "00 00000001 3FF0000000000000 4000000000000000"))
	f.Add(mustHex(f, "01 EC030000 01000000 00 80000001 3FF0000000000000 4000000000000000 4008000000000000"))
	f.Add(polygon(dimsXY, []float64{0, 0, 1, 0, 1, 1, 0, 0}))
	f.Add(collectionOf(TypeGeometryCollection, dimsXY, collectionOf(TypeGeometryCollection, dimsXY)))
	f.Fuzz(func(t *testing.T, b []byte) {
		for _, swap := range []bool{false, true} {
			s, err := FromWKB(b, 4326, swap, nil)
			if err != nil {
				continue
			}
			require.NoError(t, CheckBare(s[1:]))
			w, err := ToWKB(s[1:], swap)
			require.NoError(t, err)
			again, err := FromWKB(w, 4326, swap, nil)
			require.NoError(t, err)
			require.Equal(t, s, again)
		}
	})
}
