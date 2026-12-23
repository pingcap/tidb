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
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// The WKT that MySQL 9.7.2's ST_GeomFromText accepts, and what its ST_AsText writes back.
var mysqlWKT = []struct{ in, out string }{
	{"POINT(1 2)", "POINT(1 2)"},
	{"point(1 2)", "POINT(1 2)"},
	{" Point ( 1  2 ) ", "POINT(1 2)"},
	{"POINT\t(1\t2)", "POINT(1 2)"},
	{"POINT\n(1\r\n2)", "POINT(1 2)"},
	{"POINT(1\v2)", "POINT(1 2)"},
	{"POINT(+1 2)", "POINT(1 2)"},
	{"POINT(.5 2)", "POINT(0.5 2)"},
	{"POINT(-.5 +.5)", "POINT(-0.5 0.5)"},
	{"POINT(1. 2)", "POINT(1 2)"},
	{"POINT(1.e5 1E+05)", "POINT(100000 100000)"},
	{"POINT(1e-5 00001)", "POINT(0.00001 1)"},
	{"POINT(-0 2)", "POINT(-0 2)"},
	{"POINT(1-2)", "POINT(1 -2)"},
	{"POINT(1e-400 2)", "POINT(0 2)"},
	{"POINT(2.4703282292062328e-324 2)", "POINT(5e-324 2)"},
	{"POINT(123456789012345678901234567890 1e-31)", "POINT(1.2345678901234568e29 1e-31)"},
	{"LINESTRING(0 0, 1 1, 2 2)", "LINESTRING(0 0,1 1,2 2)"},
	{"LINESTRING(0 0 ,1 1)", "LINESTRING(0 0,1 1)"},
	{"LINESTRING(0 0,0 0)", "LINESTRING(0 0,0 0)"},
	{"POLYGON((0 0,1 0,1 1,0 0))", "POLYGON((0 0,1 0,1 1,0 0))"},
	{"POLYGON((0 0,2 2,2 0,0 2,0 0))", "POLYGON((0 0,2 2,2 0,0 2,0 0))"},
	{"POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))", "POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))"},
	{"MULTIPOINT(1 2,3 4)", "MULTIPOINT((1 2),(3 4))"},
	{"MULTIPOINT( 1 2 , 3 4 )", "MULTIPOINT((1 2),(3 4))"},
	{"MULTIPOINT((1 2),(3 4))", "MULTIPOINT((1 2),(3 4))"},
	{"MULTIPOINT( ( 1 2 ) , ( 3 4 ) )", "MULTIPOINT((1 2),(3 4))"},
	{"MULTIPOINT(1 2)", "MULTIPOINT((1 2))"},
	{"MULTILINESTRING((0 0,1 1),(2 2,3 3))", "MULTILINESTRING((0 0,1 1),(2 2,3 3))"},
	{"MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))", "MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))"},
	{"GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))", "GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 1))"},
	{"GEOMETRYCOLLECTION ( POINT ( 1 2 ) , POINT(3 4) )", "GEOMETRYCOLLECTION(POINT(1 2),POINT(3 4))"},
	{"GEOMETRYCOLLECTION EMPTY", "GEOMETRYCOLLECTION EMPTY"},
	{"geometrycollection empty", "GEOMETRYCOLLECTION EMPTY"},
	{"GeometryCollection Empty ", "GEOMETRYCOLLECTION EMPTY"},
	{"GEOMETRYCOLLECTION()", "GEOMETRYCOLLECTION EMPTY"},
	{"GEOMETRYCOLLECTION( )", "GEOMETRYCOLLECTION EMPTY"},
	{"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY)", "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY)"},
	{"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION())", "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY)"},
	{"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 2)),POINT(3 4))", "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 2)),POINT(3 4))"},
	{"GEOMETRYCOLLECTION(MULTIPOINT(1 2))", "GEOMETRYCOLLECTION(MULTIPOINT((1 2)))"},
}

// Z and M, which MySQL 9.7.2 rejects, as PostGIS 3.6.1's ST_GeomFromText reads them and
// ST_AsText writes them.
var zmWKT = []struct{ in, out string }{
	{"POINT Z (1 2 3)", "POINT Z (1 2 3)"},
	{"POINT Z(1 2 3)", "POINT Z (1 2 3)"},
	{"POINTZ(1 2 3)", "POINT Z (1 2 3)"},
	{"point z (1 2 3)", "POINT Z (1 2 3)"},
	{"POINT(1 2 3)", "POINT Z (1 2 3)"},
	{"POINT M (1 2 4)", "POINT M (1 2 4)"},
	{"POINTM(1 2 3)", "POINT M (1 2 3)"},
	{"POINT ZM (1 2 3 4)", "POINT ZM (1 2 3 4)"},
	{"POINTZM(1 2 3 4)", "POINT ZM (1 2 3 4)"},
	{"POINT(1 2 3 4)", "POINT ZM (1 2 3 4)"},
	{"POINT Z (-1 -2 -3)", "POINT Z (-1 -2 -3)"},
	{"LINESTRINGZ(0 0 1,1 1 2)", "LINESTRING Z (0 0 1,1 1 2)"},
	{"LINESTRING M (1 2 3,4 5 6)", "LINESTRING M (1 2 3,4 5 6)"},
	// A ring closes on X and Y.
	{"POLYGON Z((0 0 1,1 0 2,1 1 3,0 0 9))", "POLYGON Z ((0 0 1,1 0 2,1 1 3,0 0 9))"},
	{"MULTIPOINT Z (1 2 3,4 5 6)", "MULTIPOINT Z ((1 2 3),(4 5 6))"},
	{"MULTIPOINT M ((1 2 3),(4 5 6))", "MULTIPOINT M ((1 2 3),(4 5 6))"},
	{"MULTIPOLYGONM(((0 0 1,1 0 2,1 1 3,0 0 4)))", "MULTIPOLYGON M (((0 0 1,1 0 2,1 1 3,0 0 4)))"},
	{"GEOMETRYCOLLECTION(POINT(1 2 3))", "GEOMETRYCOLLECTION Z (POINT Z (1 2 3))"},
	{"GEOMETRYCOLLECTION Z(POINT(1 2 3))", "GEOMETRYCOLLECTION Z (POINT Z (1 2 3))"},
	{"GEOMETRYCOLLECTION(POINT M(1 2 3))", "GEOMETRYCOLLECTION M (POINT M (1 2 3))"},
	{"GEOMETRYCOLLECTION M(GEOMETRYCOLLECTION(POINT M(1 2 3)))", "GEOMETRYCOLLECTION M (GEOMETRYCOLLECTION M (POINT M (1 2 3)))"},
	{"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(POINT(1 2 3)),POINT Z(4 5 6))", "GEOMETRYCOLLECTION Z (GEOMETRYCOLLECTION Z (POINT Z (1 2 3)),POINT Z (4 5 6))"},
	{"GEOMETRYCOLLECTION ZM(POINT ZM(1 2 3 4))", "GEOMETRYCOLLECTION ZM (POINT ZM (1 2 3 4))"},
	{"GEOMETRYCOLLECTION(POINT(1 2 3 4))", "GEOMETRYCOLLECTION ZM (POINT ZM (1 2 3 4))"},
	{"GEOMETRYCOLLECTION Z EMPTY", "GEOMETRYCOLLECTION Z EMPTY"},
	{"GEOMETRYCOLLECTION Z(GEOMETRYCOLLECTION EMPTY)", "GEOMETRYCOLLECTION Z (GEOMETRYCOLLECTION Z EMPTY)"},
}

// Z and M that PostGIS 3.6.1 rejects too, and their empties, which MySQL's rules reject.
var badZMWKT = []string{
	"POINT Z (1 2)", "POINT M (1 2 3 4)", "POINT ZM (1 2 3)", "POINT Z (1 2 3 4)", "POINT(1 2 3 4 5)",
	"POINT MZ(1 2 3 4)", "POINT Z M(1 2 3 4)", "LINESTRING(1 2 3,4 5)", "GEOMETRYCOLLECTION M(POINT(1 2 3))",
	"GEOMETRYCOLLECTION Z(POINT M(1 2 3))", "GEOMETRYCOLLECTION(POINT(1 2),POINT(1 2 3))",
	"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY,POINT Z(1 2 3))", "GEOMETRYCOLLECTION(POINT(1 2 3),GEOMETRYCOLLECTION EMPTY)",
	"GEOMETRYCOLLECTION(POINT M(1 2 3),POINT(1 2 3))", "MULTILINESTRING((1 2 3,4 5 6),(1 2,3 4))",
	"POLYGON M((0 0 1,1 0 2,1 1 3,0 0 4),(0 0,1 1,1 0,0 0))", "POINT Z EMPTY", "MULTIPOINT M ((1 2 4),EMPTY)",
	"LINESTRING Z (0 0 1)", "POLYGON Z((0 0 1,1 0 2,0 0 3))",
	// MySQL reads glued numbers, "1-2" or "1.5.5", only as X and Y.
	"POINT(1 2-3)", "POINT(1-2-3)", "POINT Z (1 2-3)", "POINT(1.5.5 3)", "POINT(1 2.3.4)",
}

// The WKT that MySQL 9.7.2's ST_GeomFromText rejects.
var mysqlBadWKT = []string{
	"", " ", "EMPTY", "POINT", "(1 2)", "POINT(1 2) x", "POINT(1 2),", "POINT(1,2)", "POINT(1)",
	"POINT EMPTY", "point empty", "POINT()", "POINT(0x10 2)", "POINT(1e400 2)", "POINT(inf 2)",
	"POINT(nan 2)", "POINT(- 1 2)", "POINT(--1 2)", "POINT(1_000 2)", "POINT(1e 2)", "POINT(1.5e 2)",
	"POINT(1..5 2)", "POINT(1e5.5 2)", "POINT(. 2)", "POINT(- 2)", "POINT(1.7976931348623159e308 2)",
	"POINT(1,2 3)", "POINT(1 ,2)", "POINT(１ 2)", "ＰOINT(1 2)", "POINT(1 2)--", "POINT(1 2)/**/",
	"POINT(1 2);", "POINT(1 2))", "POINT((1 2)", "LINESTRING(0 0)", "LINESTRING EMPTY", "LINESTRING()",
	"LINESTRING(0 0,,1 1)", "LINESTRING(0 0 1 1)", "POLYGON((0 0,1 0,1 1,0 1))", "POLYGON((0 0,1 0,0 0))",
	"POLYGON EMPTY", "POLYGON(())", "POLYGON((0 0,1 0,1 1,0 0),EMPTY)", "MULTIPOINT((1 2),3 4)",
	"MULTIPOINT(1 2,(3 4))", "MULTIPOINT EMPTY", "MULTIPOINT((1 2),EMPTY)", "MULTIPOINT()",
	"MULTILINESTRING EMPTY", "MULTILINESTRING((0 0))", "MULTIPOLYGON EMPTY", "GEOMETRYCOLLECTION(POINT EMPTY)",
	"GEOMCOLLECTION(POINT(1 2))", "GEOMCOLLECTION EMPTY", "GEOMETRYCOLLECTION(POINT(1 2),)",
	"GEOMETRYCOLLECTION(,POINT(1 2))", "GEOMETRYCOLLECTIONEMPTY", "GEOMETRYCOLLECTION(EMPTY)",
	"GEOMETRY(POINT(1 2))", "CIRCULARSTRING(0 0,1 1,2 0)", "TRIANGLE((0 0,1 0,0 1,0 0))", "SRID=4326;POINT(1 2)",
	"POINT(1 2,3 4)", "MULTIPOINT((1 2,3 4))", "MULTIPOINT((1 2,3 4),(5 6))", "POINT(1 2)\x00",
	"POINT(1 2)\x00x", "POINT(1 2)\x00POINT(3 4)", "GEOMETRYCOLLECTION EMPTY\x00x", "\x00POINT(1 2)",
}

func mustFromWKT(t testing.TB, wkt string) []byte {
	stored, err := FromWKT(wkt, 0, false, nil)
	require.NoError(t, err, wkt)
	return stored
}

func TestParseWKT(t *testing.T) {
	// Each input reads as its canonical form does.
	for _, c := range append(mysqlWKT, zmWKT...) {
		require.Equal(t, mustFromWKT(t, c.out), mustFromWKT(t, c.in), c.in)
	}
	for wkt, want := range map[string][]byte{
		"POINT(1 2)":                 storedOf(0, le(TypePoint, dimsXY, coords(1, 2))),
		"POINT(1 2 3 4)":             storedOf(0, le(TypePoint, dimsXYZM, coords(1, 2, 3, 4))),
		"LINESTRING M (1 2 3,4 5 6)": storedOf(0, line(dimsXYM, 1, 2, 3, 4, 5, 6)),
		"POLYGON((0 0,1 0,1 1,0 0))": storedOf(0, polygon(dimsXY, []float64{0, 0, 1, 0, 1, 1, 0, 0})),
		"MULTIPOINT Z (1 2 3,4 5 6)": storedOf(0, collectionOf(TypeMultiPoint, dimsXYZ,
			le(TypePoint, dimsXYZ, coords(1, 2, 3)), le(TypePoint, dimsXYZ, coords(4, 5, 6)))),
		"GEOMETRYCOLLECTION(POINT(1 2 3),GEOMETRYCOLLECTION Z EMPTY)": storedOf(0, collectionOf(TypeGeometryCollection, dimsXYZ,
			le(TypePoint, dimsXYZ, coords(1, 2, 3)), collectionOf(TypeGeometryCollection, dimsXYZ))),
	} {
		require.Equal(t, want, mustFromWKT(t, wkt), wkt)
	}
	for _, wkt := range append(mysqlBadWKT, badZMWKT...) {
		_, err := FromWKT(wkt, 0, false, nil)
		require.ErrorIs(t, err, ErrInvalid, "%q", wkt)
	}
	// Z and M stay when X and Y swap.
	got, err := FromWKT("POINT Z (1 2 3)", 4326, true, nil)
	require.NoError(t, err)
	require.Equal(t, storedOf(4326, le(TypePoint, dimsXYZ, coords(2, 1, 3))), got)
}

func TestWKTDepthBound(t *testing.T) {
	// GEOMETRYCOLLECTIONs nested depth deep, the innermost holding inner.
	nested := func(depth int, inner string) string {
		return strings.Repeat("GEOMETRYCOLLECTION(", depth-1) + inner + strings.Repeat(")", depth-1)
	}
	for _, inner := range []string{"POINT(1 2)", "GEOMETRYCOLLECTION EMPTY"} {
		require.NoError(t, CheckBare(mustFromWKT(t, nested(MaxDepth, inner))[1:]))
	}
	// One more level is too deep, also for the members of a MULTI* geometry at MaxDepth.
	for _, inner := range []string{"POINT(1 2)", "GEOMETRYCOLLECTION EMPTY", "GEOMETRYCOLLECTION(POINT(1 2))"} {
		_, err := FromWKT(nested(MaxDepth+1, inner), 0, false, nil)
		require.ErrorIs(t, err, ErrTooDeep, inner)
	}
	_, err := FromWKT(nested(MaxDepth, "MULTIPOINT(1 2)"), 0, false, nil)
	require.ErrorIs(t, err, ErrTooDeep)
	require.NoError(t, CheckBare(mustFromWKT(t, nested(MaxDepth-1, "MULTIPOINT(1 2)"))[1:]))
	// Far deeper input fails without a deep recursion.
	_, err = FromWKT(strings.Repeat("GEOMETRYCOLLECTION(", 1_000_000), 0, false, nil)
	require.ErrorIs(t, err, ErrTooDeep)
	// MySQL's structure rules apply after reading, so a later depth error wins.
	_, err = FromWKT("GEOMETRYCOLLECTION(LINESTRING(0 0),"+nested(MaxDepth, "POINT(1 2)")+")", 0, false, nil)
	require.ErrorIs(t, err, ErrTooDeep)
}

func FuzzParseWKT(f *testing.F) {
	for _, c := range append(mysqlWKT, zmWKT...) {
		f.Add(c.in)
	}
	for _, wkt := range append(mysqlBadWKT, badZMWKT...) {
		f.Add(wkt)
	}
	f.Fuzz(func(t *testing.T, wkt string) {
		stored, err := FromWKT(wkt, 0, false, nil)
		if err != nil {
			return
		}
		// What reads is a valid bare value that WKB carries back unchanged.
		require.NoError(t, CheckBare(stored[1:]), "%q", wkt)
		wkb, err := ToWKB(stored[1:], false)
		require.NoError(t, err, "%q", wkt)
		again, err := FromWKB(wkb, 0, false, nil)
		require.NoError(t, err, "%q", wkt)
		require.Equal(t, stored, again, "%q", wkt)
	})
}

func storedOf(srid uint32, g []byte) []byte { return BareToStored(bareOf(srid, g)) }
