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
	"math"
	"math/rand/v2"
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

func mustToWKT(t testing.TB, stored []byte) string {
	wkt, err := ToWKT(stored[1:], false)
	require.NoError(t, err, "%X", stored)
	return wkt
}

func TestParseWKT(t *testing.T) {
	for _, c := range append(mysqlWKT, zmWKT...) {
		require.Equal(t, c.out, mustToWKT(t, mustFromWKT(t, c.in)), c.in)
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
	out, err := ToWKT(got[1:], true)
	require.NoError(t, err)
	require.Equal(t, "POINT Z (1 2 3)", out)
}

func TestWriteWKT(t *testing.T) {
	// A double is the shortest form that reads back, in exponent notation from 1e15 and
	// below 1e-15 in magnitude or past 25 characters, as MySQL 9.7.2 writes it.
	for _, c := range []struct {
		x, y float64
		want string
	}{
		{0.1, math.Copysign(0, -1), "POINT(0.1 -0)"},
		{1e20, 1e-7, "POINT(1e20 0.0000001)"},
		{123456789012345678, 0.30000000000000004, "POINT(1.2345678901234568e17 0.30000000000000004)"},
		{math.MaxFloat64, 5e-324, "POINT(1.7976931348623157e308 5e-324)"},
		{-122.1, 1e15, "POINT(-122.1 1e15)"},
		{1e14, 123456789012345, "POINT(100000000000000 123456789012345)"},
		{1234567890123456, 12345678901234567, "POINT(1.234567890123456e15 1.2345678901234568e16)"},
		{1e-14, 1e-15, "POINT(0.00000000000001 0.000000000000001)"},
		{1e-16, 1.5e-15, "POINT(1e-16 0.0000000000000015)"},
		{999999999999999.9, 99999999999999.99, "POINT(999999999999999.9 99999999999999.98)"},
		{1.5e300, -2.5e-300, "POINT(1.5e300 -2.5e-300)"},
		{100000, 0.0001, "POINT(100000 0.0001)"},
		{1.234567890123456e-8, -8.61761802021e-11, "POINT(0.00000001234567890123456 -0.0000000000861761802021)"},
		{9.999999999999999e-9, -9.69343247558e-12, "POINT(9.999999999999999e-9 -9.69343247558e-12)"},
		{-3.2831897972425263e-7, 2.018213608446e-12, "POINT(-3.2831897972425263e-7 2.018213608446e-12)"},
	} {
		out, err := ToWKT(bareOf(0, le(TypePoint, dimsXY, coords(c.x, c.y))), false)
		require.NoError(t, err)
		require.Equal(t, c.want, out)
	}
	// Z and M are written as X and Y are.
	out, err := ToWKT(bareOf(0, le(TypePoint, dimsXYZM, coords(0.30000000000000004, 1e20, 1e-7, math.Copysign(0, -1)))), false)
	require.NoError(t, err)
	require.Equal(t, "POINT ZM (0.30000000000000004 1e20 0.0000001 -0)", out)
	for _, g := range [][]byte{
		line(dimsXY, math.NaN(), 1, 2, 3),
		line(dimsXYZ, 0, 1, math.Inf(1), 2, 3, 4),
		polygon(dimsXY, []float64{0, 0, 1, 0, math.Inf(-1), 1, 0, 0}),
	} {
		_, err := ToWKT(bareOf(0, g), false)
		require.ErrorIs(t, err, ErrInvalid, "%X", g)
	}
	// No empty geometry except GEOMETRYCOLLECTION EMPTY: MySQL has no other.
	empty := func(typ GeomType, d dims) []byte { return le(typ, d, count(0)) }
	for name, g := range map[string][]byte{
		"POINT EMPTY":                      emptyPoint(dimsXY),
		"POINT Z EMPTY":                    emptyPoint(dimsXYZ),
		"MULTIPOINT M ((1 2 4),EMPTY)":     collectionOf(TypeMultiPoint, dimsXYM, le(TypePoint, dimsXYM, coords(1, 2, 4)), emptyPoint(dimsXYM)),
		"LINESTRING EMPTY":                 empty(TypeLineString, dimsXY),
		"POLYGON EMPTY":                    empty(TypePolygon, dimsXY),
		"MULTIPOINT EMPTY":                 empty(TypeMultiPoint, dimsXY),
		"MULTILINESTRING((0 0,1 1),EMPTY)": collectionOf(TypeMultiLineString, dimsXY, line(dimsXY, 0, 0, 1, 1), empty(TypeLineString, dimsXY)),
		"MULTIPOLYGON EMPTY":               empty(TypeMultiPolygon, dimsXY),
		"GEOMETRYCOLLECTION(POINT EMPTY)":  collectionOf(TypeGeometryCollection, dimsXY, emptyPoint(dimsXY)),
		"GEOMETRYCOLLECTION(GEOMETRYCOLLECTION(LINESTRING EMPTY))": collectionOf(TypeGeometryCollection, dimsXY,
			collectionOf(TypeGeometryCollection, dimsXY, empty(TypeLineString, dimsXY))),
	} {
		b := bareOf(0, g)
		require.NoError(t, CheckBare(b), name)
		_, err := ToWKT(b, false)
		require.ErrorIs(t, err, ErrInvalid, name)
	}
}

func TestWKTDepthBound(t *testing.T) {
	// GEOMETRYCOLLECTIONs nested depth deep, the innermost holding inner.
	nested := func(depth int, inner string) string {
		return strings.Repeat("GEOMETRYCOLLECTION(", depth-1) + inner + strings.Repeat(")", depth-1)
	}
	// One bound for reading and writing: a geometry at MaxDepth reads and writes back.
	for _, inner := range []string{"POINT(1 2)", "GEOMETRYCOLLECTION EMPTY"} {
		wkt := nested(MaxDepth, inner)
		s := mustFromWKT(t, wkt)
		require.NoError(t, CheckBare(s[1:]))
		require.Equal(t, wkt, mustToWKT(t, s))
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
		s, err := FromWKT(wkt, 0, false, nil)
		if err != nil {
			return
		}
		require.NoError(t, CheckBare(s[1:]), "%q", wkt)
		checkFormatsRoundTrip(t, s)
	})
}

// checkFormatsRoundTrip requires a stored value that passes MySQL's structure rules to come
// back exactly from its WKT and its WKB.
func checkFormatsRoundTrip(t testing.TB, s []byte) {
	wkt, err := ToWKT(s[1:], false)
	require.NoError(t, err, "%X", s)
	fromWKT, err := FromWKT(wkt, 0, false, nil)
	require.NoError(t, err, wkt)
	require.Equal(t, s, fromWKT, wkt)
	wkb, err := ToWKB(s[1:], false)
	require.NoError(t, err, wkt)
	fromWKB, err := FromWKB(wkb, 0, false, nil)
	require.NoError(t, err, wkt)
	require.Equal(t, s, fromWKB, wkt)
}

// TestFormatsRoundTrip runs checkFormatsRoundTrip on generated values of every type and
// dimension that pass MySQL's structure rules: rings close on X and Y with any Z and M.
func TestFormatsRoundTrip(t *testing.T) {
	gen := structureGen{rnd: rand.New(rand.NewPCG(20261127, 3))}
	for _, d := range []dims{dimsXY, dimsXYZ, dimsXYM, dimsXYZM} {
		gen.d = d
		for i := range 400 {
			checkFormatsRoundTrip(t, storedOf(0, gen.geometry(i%7, 1)))
		}
	}
}

// structureGen generates WKB that passes MySQL's structure rules.
type structureGen struct {
	rnd *rand.Rand
	d   dims
}

func (gen structureGen) float() float64 {
	switch gen.rnd.IntN(4) {
	case 0:
		return math.Copysign(0, -1)
	case 1:
		return math.Copysign(math.MaxFloat64, gen.rnd.NormFloat64())
	case 2:
		return math.SmallestNonzeroFloat64 * float64(1+gen.rnd.IntN(1000))
	}
	return gen.rnd.NormFloat64() * 1000
}

func (gen structureGen) position() []float64 {
	fs := make([]float64, gen.d.size()/8)
	for i := range fs {
		fs[i] = gen.float()
	}
	return fs
}

// line is a linestring's or ring's count and positions; a closed one ends on its first X
// and Y.
func (gen structureGen) line(n int, closed bool) []byte {
	fs := make([]float64, 0, n*gen.d.size()/8)
	for i := range n {
		p := gen.position()
		if closed && i == n-1 {
			p[0], p[1] = fs[0], fs[1]
		}
		fs = append(fs, p...)
	}
	return append(count(n), coords(fs...)...)
}

func (gen structureGen) polygon() []byte {
	n := 1 + gen.rnd.IntN(2)
	body := count(n)
	for range n {
		body = append(body, gen.line(4+gen.rnd.IntN(3), true)...)
	}
	return le(TypePolygon, gen.d, body)
}

// geometry generates the kind'th type: point, line, polygon, the three MULTI types and a
// collection, which may be empty.
func (gen structureGen) geometry(kind, depth int) []byte {
	n := 1 + gen.rnd.IntN(3)
	members := make([][]byte, n)
	switch kind {
	case 0:
		return le(TypePoint, gen.d, coords(gen.position()...))
	case 1:
		return le(TypeLineString, gen.d, gen.line(2+gen.rnd.IntN(4), false))
	case 2:
		return gen.polygon()
	case 3:
		for i := range members {
			members[i] = gen.geometry(0, depth+1)
		}
		return collectionOf(TypeMultiPoint, gen.d, members...)
	case 4:
		for i := range members {
			members[i] = gen.geometry(1, depth+1)
		}
		return collectionOf(TypeMultiLineString, gen.d, members...)
	case 5:
		for i := range members {
			members[i] = gen.polygon()
		}
		return collectionOf(TypeMultiPolygon, gen.d, members...)
	}
	members = make([][]byte, gen.rnd.IntN(4))
	for i := range members {
		k := gen.rnd.IntN(7)
		if depth >= 3 {
			k = gen.rnd.IntN(6)
		}
		members[i] = gen.geometry(k, depth+1)
	}
	return collectionOf(TypeGeometryCollection, gen.d, members...)
}

func storedOf(srid uint32, g []byte) []byte { return BareToStored(bareOf(srid, g)) }
