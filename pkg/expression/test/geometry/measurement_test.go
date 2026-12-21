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

package geometry

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// geomOf is a GEOMETRY of wkt at srid, as MySQL reads its own format, x first.
func geomOf(srid uint32, wkt string) string {
	return fmt.Sprintf("ST_SRID(%s, %d)", bareOf(srid, wkt), srid)
}

// bareOf is MySQL's format of a 2D wkt at srid, as a literal.
func bareOf(srid uint32, wkt string) string {
	p := wktReader{s: wkt}
	b := p.geometry(binary.LittleEndian.AppendUint32(nil, srid))
	if strings.TrimSpace(p.s) != "" {
		panic(wkt)
	}
	return "0x" + strings.ToUpper(hex.EncodeToString(b))
}

type wktReader struct{ s string }

var wktTypes = map[string]uint32{
	"POINT": 1, "LINESTRING": 2, "POLYGON": 3, "MULTIPOINT": 4, "MULTILINESTRING": 5, "MULTIPOLYGON": 6, "GEOMETRYCOLLECTION": 7,
}

func (r *wktReader) word() string {
	r.s = strings.TrimLeft(r.s, " ")
	i := strings.IndexAny(r.s, " (),")
	if i < 0 {
		i = len(r.s)
	}
	w := r.s[:i]
	r.s = r.s[i:]
	return w
}

func (r *wktReader) next(c string) bool {
	r.s = strings.TrimLeft(r.s, " ")
	if !strings.HasPrefix(r.s, c) {
		return false
	}
	r.s = r.s[1:]
	return true
}

func (r *wktReader) expect(c string) {
	if !r.next(c) {
		panic("want " + c + " at " + r.s)
	}
}

func header(b []byte, typ uint32) []byte {
	return binary.LittleEndian.AppendUint32(append(b, 1), typ)
}

func (r *wktReader) geometry(b []byte) []byte {
	typ, ok := wktTypes[r.word()]
	if !ok {
		panic(r.s)
	}
	b = header(b, typ)
	if !r.next("(") {
		if r.word() != "EMPTY" {
			panic(r.s)
		}
		if typ == 1 {
			return binary.LittleEndian.AppendUint64(binary.LittleEndian.AppendUint64(b, 0x7ff8000000000000), 0x7ff8000000000000)
		}
		return binary.LittleEndian.AppendUint32(b, 0)
	}
	switch typ {
	case 1:
		b = r.position(b)
		r.expect(")")
	case 2:
		b = r.list(b, r.position)
	case 3:
		b = r.list(b, r.ring)
	case 4:
		b = r.list(b, func(b []byte) []byte {
			paren := r.next("(")
			b = r.position(header(b, 1))
			if paren {
				r.expect(")")
			}
			return b
		})
	case 5:
		b = r.list(b, func(b []byte) []byte { return r.ring(header(b, 2)) })
	case 6:
		b = r.list(b, func(b []byte) []byte {
			r.expect("(")
			return r.list(header(b, 3), r.ring)
		})
	case 7:
		b = r.list(b, r.geometry)
	}
	return b
}

// list appends the count of the items up to ")", then the items.
func (r *wktReader) list(b []byte, item func([]byte) []byte) []byte {
	at := len(b)
	b = append(b, 0, 0, 0, 0)
	n := uint32(0)
	for {
		b = item(b)
		n++
		if !r.next(",") {
			break
		}
	}
	r.expect(")")
	binary.LittleEndian.PutUint32(b[at:], n)
	return b
}

func (r *wktReader) ring(b []byte) []byte {
	r.expect("(")
	return r.list(b, r.position)
}

func (r *wktReader) position(b []byte) []byte {
	for range 2 {
		v, err := strconv.ParseFloat(r.word(), 64)
		if err != nil {
			panic(err)
		}
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(v))
	}
	return b
}

// The values below are MySQL 9.7.2's to the last bit.

// A NULL argument makes the result NULL before anything is checked, as in MySQL.
var measurementNulls = []string{
	"ST_Distance(NULL, Point(0, 0))", "ST_Distance(Point(0, 0), NULL)", "ST_Distance(NULL, 'abc')", "ST_Distance('abc', NULL)",
	"ST_Distance(NULL, NULL)", "ST_Distance_Sphere(NULL, Point(0, 0))", "ST_Distance_Sphere('abc', NULL)",
	"ST_Distance_Sphere(NULL, Point(1, 1), -1)", "ST_Distance_Sphere(Point(0, 0), NULL, -1)", "ST_Distance_Sphere(NULL, NULL, NULL)",
}

func TestGeometryDistance(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// SRID 0 is the plane, and takes any two geometries.
	tk.MustQuery(`SELECT ST_Distance(Point(0, 0), Point(3, 4)),
		ST_Distance(Point(0, 0), ` + geomOf(0, "MULTIPOINT(3 4, 6 8)") + `), ST_Distance(Point(0, 0), ` + geomOf(0, "LINESTRING(1 -1, 1 1)") + `),
		ST_Distance(Point(0, 0), ` + geomOf(0, "POLYGON((-1 -1,1 -1,1 1,-1 1,-1 -1))") + `),
		ST_Distance(` + geomOf(0, "POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,8 2,8 8,2 8,2 2))") + `, Point(5, 5)),
		ST_Distance(` + geomOf(0, "MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((5 5,6 5,6 6,5 5)))") + `, ` + geomOf(0, "LINESTRING(3 0, 3 10)") + `),
		ST_Distance(` + geomOf(0, "GEOMETRYCOLLECTION(POINT(10 10), LINESTRING(0 0, 0 5))") + `, Point(3, 4)),
		ST_Distance(` + geomOf(0, "LINESTRING(0 0, 10 0)") + `, ` + geomOf(0, "LINESTRING(5 -5, 5 5)") + `),
		ST_Distance(Point(0, 0), ` + geomOf(0, "GEOMETRYCOLLECTION(POINT(3 4), GEOMETRYCOLLECTION EMPTY)") + `)`).Check(testkit.Rows(
		"5 5 1 0 3 2 3 0 5"))
	// A line or a ring whose points are all equal is measured as that point.
	tk.MustQuery(`SELECT ST_Distance(Point(0, 0), ` + geomOf(0, "LINESTRING(3 4, 3 4)") + `), ST_Distance(Point(0, 0), ` + geomOf(0, "MULTILINESTRING((3 4, 3 4),(5 5, 6 6))") + `),
		ST_Distance(` + geomOf(0, "LINESTRING(3 4, 3 4, 3 4)") + `, ` + geomOf(0, "POLYGON((0 0, 0 0, 0 0, 0 0))") + `),
		ST_Distance(Point(0, 0), ` + geomOf(0, "GEOMETRYCOLLECTION(LINESTRING(3 4, 3 4), POINT(6 8))") + `),
		ST_Distance(` + geomOf(0, "POLYGON((0 0,10 0,10 10,0 10,0 0),(2 2,2 2,2 2,2 2))") + `, Point(2, 3)), ST_Distance(Point(3, 4), ` + geomOf(0, "LINESTRING(3 4, 3 4)") + `)`).Check(
		testkit.Rows("5 5 5 5 0 0"))
	// Between points, the square root of the sum of the squares, rounded as MySQL rounds
	// them: neither fused into one multiply-add nor computed as a hypotenuse.
	tk.MustQuery(`SELECT ST_Distance(Point(0, 0), ` + bare0 + `), ST_Distance(Point(-50.99729467267238, -4.3516966446847345), Point(-4.594996239082718, -45.531275460541366)),
		ST_Distance(Point(1e150, 0), Point(-1e150, 0)) = 2e150, ST_Distance(Point(1e154, 0), Point(0, 0)) = 1e154, ST_Distance(Point(0, 0), Point(-1e-300, 1e-300)),
		ST_Distance(Point(0, 0), Point(5e-324, 0))`).Check(testkit.Rows("2.23606797749979 62.03975347606779 1 1 0 0"))
	// An empty geometry has no distance, on either SRS.
	tk.MustQuery(`SELECT ST_Distance(Point(0, 0), ` + geomOf(0, "GEOMETRYCOLLECTION EMPTY") + `) IS NULL,
		ST_Distance(` + geomOf(0, "GEOMETRYCOLLECTION EMPTY") + `, ` + geomOf(0, "GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY)") + `) IS NULL,
		ST_Distance(ST_SRID(Point(0, 0), 4326), ` + geomOf(4326, "GEOMETRYCOLLECTION EMPTY") + `) IS NULL,
		ST_Distance(` + geomOf(4326, "GEOMETRYCOLLECTION EMPTY") + `, ` + geomOf(4326, "POLYGON((0 0,0 1,1 1,0 0))") + `) IS NULL`).Check(
		testkit.Rows("1 1 1 1"))
	for _, e := range measurementNulls {
		tk.MustQuery("SELECT " + e + " IS NULL").Check(testkit.Rows("1"))
	}

	// On SRID 4326, the Andoyer distance in metres between point operands, a POINT or a
	// MULTIPOINT, the smallest over their pairs of points.
	tk.MustQuery(`SELECT ST_Distance(ST_SRID(Point(2, 1), 4326), ST_SRID(Point(4, 3), 4326)),
		ST_Distance(ST_SRID(Point(0, 0), 4326), ` + geomOf(4326, "MULTIPOINT(4 3, 8 6)") + `),
		ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(3, 4), 4326)), ST_Distance(ST_SRID(Point(1, 2), 4326), ` + geomOf(4326, "POINT(1 2)") + `),
		ST_Distance(0xE61000000101000000000000000000F03F0000000000805640, ST_SRID(Point(1, 2), 4326))`).Check(testkit.Rows(
		"313701.92927085934 555093.4785976429 554052.094025947 0 9780811.720270108"))
	// Where one place has two spellings, the poles and longitude 180 and -180, the distance
	// is 0, as in MySQL. Antipodes on the equator are half the equator apart, as Andoyer
	// has it, where the shortest path through a pole is the one from pole to pole.
	tk.MustQuery(`SELECT ST_Distance(ST_SRID(Point(0, 90), 4326), ST_SRID(Point(50, 90), 4326)),
		ST_Distance(ST_SRID(Point(30, -90), 4326), ST_SRID(Point(-150, -90), 4326)),
		ST_Distance(ST_SRID(Point(180, 10), 4326), ST_SRID(Point(-180, 10), 4326)),
		ST_Distance(` + geomOf(4326, "MULTIPOINT((0 90),(1 1))") + `, ST_SRID(Point(50, 90), 4326)),
		ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(180, 0), 4326)),
		ST_Distance(ST_SRID(Point(180, -90), 4326), ST_SRID(Point(-180, 90), 4326))`).Check(testkit.Rows(
		"0 0 0 0 20037508.342789244 20003917.35695591"))

	for sql, want := range map[string]sqlError{
		// Each geometry is checked in turn, then their SRIDs.
		"SELECT ST_Distance('abc', 'def')":                                             {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(Point(0, 0), 'def')":                                       {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(1, 2)":                                                     {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(Point(0, 0), 0xE6100000AB)":                                {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(" + bare12345 + ", 'abc')":                                 {code: errno.ErrSRSNotFound, state: "SR001"},
		"SELECT ST_Distance('abc', " + bare12345 + ")":                                 {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(Point(0, 0), " + bare12345 + ")":                           {code: errno.ErrSRSNotFound, state: "SR001"},
		"SELECT ST_Distance(ST_SRID(Point(1, 2), 12345), ST_SRID(Point(1, 2), 12345))": {code: errno.ErrSRSNotFound, state: "SR001"},
		"SELECT ST_Distance(" + bareLon200 + ", Point(0, 0))":                          {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_Distance(Point(0, 0), " + bareLon200 + ")":                          {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_Distance(Point(0, 0), ST_SRID(Point(0, 0), 4326))":                  {code: errno.ErrGISDifferentSRIDs, state: "HY000"},
		"SELECT ST_Distance(ST_SRID(Point(0, 0), 4326), Point(0, 0))":                  {code: errno.ErrGISDifferentSRIDs, state: "HY000"},
		// A distance too large for a double.
		"SELECT ST_Distance(Point(1e155, 0), Point(0, 0))":                                            {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(Point(1e200, 0), Point(-1e200, 0))":                                       {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance(Point(0, 0), " + geomOf(0, "LINESTRING(1e200 -1e200, 1e200 1e200)") + ")": {code: errno.ErrGISInvalidData, state: "22023"},
		// TiDB only, as the basic design says: on SRID 4326 only point operands, where
		// MySQL measures to a line or a polygon over Andoyer edges.
		"SELECT ST_Distance(ST_SRID(Point(0, 0), 4326), " + geomOf(4326, "LINESTRING(-1 1, 1 1)") + ")":                                     {code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"},
		"SELECT ST_Distance(" + geomOf(4326, "MULTIPOINT(1 1, 2 2)") + ", " + geomOf(4326, "GEOMETRYCOLLECTION(POINT(1 1))") + ")":          {code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"},
		"SELECT ST_Distance(" + geomOf(4326, "POLYGON((0 0,0 1,1 1,0 0))") + ", " + geomOf(4326, "MULTIPOLYGON(((0 0,0 1,1 1,0 0)))") + ")": {code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"},
		// TiDB only, as the basic design says: no unit argument, which MySQL takes.
		"SELECT ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(4, 3), 4326), 'metre')": {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
		"SELECT ST_Distance(Point(0, 0))": {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
	} {
		requireSQLError(t, tk, sql, want)
	}
	// The operands are checked row by row: a column that mixes points and lines fails at
	// its first line, and answers once the lines are filtered out.
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY SRID 4326)")
	tk.MustExec("INSERT INTO t VALUES (1, ST_SRID(Point(2, 1), 4326)), (2, " + geomOf(4326, "LINESTRING(0 0, 1 1)") + ")")
	tk.MustQuery("SELECT id, ST_Distance(g, ST_SRID(Point(4, 3), 4326)) FROM t WHERE id = 1").Check(testkit.Rows("1 313701.92927085934"))
	requireSQLError(t, tk, "SELECT id, ST_Distance(g, ST_SRID(Point(4, 3), 4326)) FROM t", sqlError{code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"})
	// TiDB only, as PostGIS 3.6.1: Z and M are left out, here POINT Z (1 2 3), POINT M (1 2 4)
	// and LINESTRING Z (0 0 0,3 4 9).
	tk.MustQuery(`SELECT ST_Distance(ST_GeomFromEWKB(0x0101000080000000000000F03F00000000000000400000000000000840), Point(0, 0)),
		ST_Distance(ST_GeomFromEWKB(0x0101000040000000000000F03F00000000000000400000000000001040), Point(4, 6)),
		ST_Distance(ST_GeomFromEWKB(0x010200008002000000000000000000000000000000000000000000000000000000000000000000084000000000000010400000000000002240), Point(3, 0))`).Check(
		testkit.Rows("2.23606797749979 5 2.4"))
}

func TestGeometryDistanceSphere(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// The default radius is the SRS's: 6,370,986 m on SRID 0, whose coordinates are read
	// as longitude and latitude, and the mean radius of the WGS 84 ellipsoid on 4326. A
	// degree is pi/180 on SRID 0, and on 4326 the size MySQL's definition of the SRS gives
	// it, so the same radius gives different last digits.
	tk.MustQuery(`SELECT ST_Distance_Sphere(Point(0, 0), Point(3, 4)), ST_Distance_Sphere(Point(0, 0), ` + geomOf(0, "MULTIPOINT(3 4, 1 1)") + `),
		ST_Distance_Sphere(Point(0, 0), Point(1, 1), 6370986), ST_Distance_Sphere(ST_SRID(Point(2, 1), 4326), ST_SRID(Point(4, 3), 4326)),
		ST_Distance_Sphere(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(1, 1), 4326), 6371008.771415059),
		ST_Distance_Sphere(` + geomOf(4326, "MULTIPOINT(0 0, 1 1)") + `, ` + geomOf(4326, "MULTIPOINT(2 2, 3 3, 0.5 0.5)") + `)`).Check(testkit.Rows(
		"555810.7203217451 157249.0357231545 157249.0357231545 314403.38388483616 157249.59776850493 78623.3020977958"))
	tk.MustQuery(`SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), 1e308) = 2.4682056391766437e306,
		ST_Distance_Sphere(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(1, 1), 4326), 1e308) = 2.4682056391766412e306,
		ST_Distance_Sphere(Point(0, 0), Point(180, 0), 5.7e307) = 1.7907078125461819e308,
		ST_Distance_Sphere(` + geomOf(0, "MULTIPOINT((0 0),(179 0))") + `, Point(180, 0), 1e308) = 1.7453292519943098e306`).Check(testkit.Rows("1 1 1 1"))
	// The radius is a DOUBLE, however it is given.
	tk.MustQuery(`SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), 2), ST_Distance_Sphere(Point(0, 0), Point(1, 1), '2'),
		ST_Distance_Sphere(Point(0, 0), Point(1, 1), CAST(2 AS UNSIGNED)), ST_Distance_Sphere(Point(0, 0), Point(1, 1), 1.5),
		ST_Distance_Sphere(Point(0, 0), Point(1, 1), TRUE), ST_Distance_Sphere(Point(0, 0), Point(1, 1), x'01'),
		ST_Distance_Sphere(Point(0, 0), Point(1, 1), 18446744073709551615), ST_Distance_Sphere(Point(0, 0), Point(1, 1), 1e-300) = 2.4682056391766437e-302,
		ST_Distance_Sphere(Point(0, 0), Point(1, 1), 1e-320) = 2.47e-322, ST_Distance_Sphere(ST_SRID(Point(2, 1), 4326), ST_SRID(Point(4, 3), 4326), 1)`).Check(testkit.Rows(
		"0.04936411278353287 0.04936411278353287 0.04936411278353287 0.037023084587649656 0.024682056391766436 0.024682056391766436 455303577471782460 1 1 0.049349074089408966"))
	// Antipodes, the poles and longitude 180 and -180. On SRID 0 a longitude of -180 is out
	// of range, below.
	tk.MustQuery(`SELECT ST_Distance_Sphere(Point(0, 0), Point(0, 0)), ST_Distance_Sphere(Point(180, 90), Point(-179.9, -90)),
		ST_Distance_Sphere(Point(0, -90), Point(180, 90)), ST_Distance_Sphere(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(180, 0), 4326)),
		ST_Distance_Sphere(ST_SRID(Point(0, -90), 4326), ST_SRID(Point(0, 90), 4326)),
		ST_Distance_Sphere(ST_SRID(Point(180, 10), 4326), ST_SRID(Point(-180, 10), 4326))`).Check(testkit.Rows(
		"0 20015042.813723423 20015042.813723423 20015114.352233686 20015114.352233686 0.00000004054512077522798"))
	tk.MustQuery("SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), NULL) IS NULL").Check(testkit.Rows("1"))

	for sql, want := range map[string]sqlError{
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), 0)":                               {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), -1)":                              {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), -0.0)":                            {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), 1e-400)":                          {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), Point(1, 1))":                     {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(1, 1), 4326), 0)": {code: errno.ErrNonPositiveRadius, state: "22003"},
		// A distance too large for a double, the smallest over the pairs of points.
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(180, 0), 5.8e307)":                                 {code: errno.ErrStdOverflow, state: "HY000"},
		"SELECT ST_Distance_Sphere(ST_SRID(Point(1, 1), 4326), ST_SRID(Point(-179, -1), 4326), 1.7e308)": {code: errno.ErrStdOverflow, state: "HY000"},
		// Point operands only, a POINT or a MULTIPOINT, as in MySQL.
		"SELECT ST_Distance_Sphere(Point(0, 0), " + geomOf(0, "LINESTRING(3 4, 1 1)") + ")":                                               {code: errno.ErrNotImplementedForCartesianSRS, state: "22S00"},
		"SELECT ST_Distance_Sphere(" + geomOf(0, "GEOMETRYCOLLECTION(POINT(1 1))") + ", " + geomOf(0, "POLYGON((0 0,1 0,1 1,0 0))") + ")": {code: errno.ErrNotImplementedForCartesianSRS, state: "22S00"},
		"SELECT ST_Distance_Sphere(Point(0, 0), " + geomOf(0, "GEOMETRYCOLLECTION EMPTY") + ")":                                           {code: errno.ErrNotImplementedForCartesianSRS, state: "22S00"},
		"SELECT ST_Distance_Sphere(" + geomOf(4326, "POLYGON((0 0,0 1,1 1,0 0))") + ", ST_SRID(Point(1, 1), 4326))":                       {code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"},
		"SELECT ST_Distance_Sphere(ST_SRID(Point(0, 0), 4326), " + geomOf(4326, "GEOMETRYCOLLECTION EMPTY") + ")":                         {code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"},
		// On SRID 0 a longitude within (-180, 180] and a latitude within [-90, 90], the
		// first out of range reported, the longitude of a point before its latitude.
		"SELECT ST_Distance_Sphere(Point(200, 0), Point(1, 1))":                               {code: errno.ErrLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_Distance_Sphere(Point(1, 1), Point(200, 100))":                             {code: errno.ErrLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_Distance_Sphere(Point(0, 100), Point(1, 1))":                               {code: errno.ErrLatitudeOutOfRange, state: "22S03"},
		"SELECT ST_Distance_Sphere(Point(1, 1), " + geomOf(0, "MULTIPOINT(1 1, 0 100)") + ")": {code: errno.ErrLatitudeOutOfRange, state: "22S03"},
		"SELECT ST_Distance_Sphere(Point(-180, -90), Point(180, 90))":                         {code: errno.ErrLongitudeOutOfRange, state: "22S02"},
		// The geometries come first, then their SRIDs, the radius, the geometry types and
		// the range.
		"SELECT ST_Distance_Sphere('abc', Point(1, 1), -1)":                                     {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance_Sphere('abc', Point(1, 1), NULL)":                                   {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Distance_Sphere(" + bare12345 + ", " + bare12345 + ")":                       {code: errno.ErrSRSNotFound, state: "SR001"},
		"SELECT ST_Distance_Sphere(" + bareLon200 + ", ST_SRID(Point(0, 0), 4326))":             {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_Distance_Sphere(Point(0, 0), ST_SRID(Point(1, 1), 4326), -1)":                {code: errno.ErrGISDifferentSRIDs, state: "HY000"},
		"SELECT ST_Distance_Sphere(Point(0, 0), ST_SRID(Point(1, 1), 4326), NULL)":              {code: errno.ErrGISDifferentSRIDs, state: "HY000"},
		"SELECT ST_Distance_Sphere(" + geomOf(0, "LINESTRING(0 0, 1 1)") + ", Point(1, 1), -1)": {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(Point(200, 0), Point(1, 1), -1)":                             {code: errno.ErrNonPositiveRadius, state: "22003"},
		"SELECT ST_Distance_Sphere(Point(200, 0), " + geomOf(0, "LINESTRING(1 1, 2 2)") + ")":   {code: errno.ErrNotImplementedForCartesianSRS, state: "22S00"},
		"SELECT ST_Distance_Sphere(Point(0, 0))":                                                {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
		"SELECT ST_Distance_Sphere(Point(0, 0), Point(0, 0), 1, 2)":                             {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
	} {
		requireSQLError(t, tk, sql, want)
	}
	// A NULL radius makes the result NULL before the geometry types and the range are
	// checked.
	tk.MustQuery(`SELECT ST_Distance_Sphere(` + geomOf(0, "LINESTRING(0 0, 1 1)") + `, Point(1, 1), NULL) IS NULL,
		ST_Distance_Sphere(Point(200, 0), Point(1, 1), NULL) IS NULL`).Check(testkit.Rows("1 1"))
	requireSQLError(t, tk, "SELECT ST_Distance_Sphere(Point(0, 0), Point(1, 1), 'abc')", sqlError{code: errno.ErrNonPositiveRadius, state: "22003"})
	tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows("Warning 1292 Truncated incorrect DOUBLE value: 'abc'"))
	// TiDB only: an empty point, which only EWKB holds, has no distance.
	tk.MustQuery("SELECT ST_Distance_Sphere(ST_GeomFromEWKB(0x0101000000000000000000F87F000000000000F87F), Point(0, 0)) IS NULL").Check(testkit.Rows("1"))
	// TiDB only: a value with M and no Z is measured as its 2D form, here POINT M (1 2 4) at
	// SRID 4326, longitude 1 and latitude 2.
	tk.MustQuery("SELECT ST_Distance_Sphere(ST_GeomFromEWKB(0x0101000060E6100000000000000000F03F00000000000000400000000000001040), ST_SRID(Point(1, 2), 4326))").Check(testkit.Rows("0"))
}

func TestGeometryLength(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustQuery("SELECT ST_Length(NULL)").Check(testkit.Rows("<nil>"))

	// The sum of the segments' lengths, line by line, planar on SRID 0. The sum is exact
	// until it is rounded once, as MySQL's is: added one at a time, 1e16 + 1 + 1 would be
	// 1e16.
	tk.MustQuery(`SELECT ST_Length(` + geomOf(0, "LINESTRING(0 0, 3 4)") + `), ST_Length(` + geomOf(0, "MULTILINESTRING((0 0, 3 4),(0 0, 6 8))") + `),
		ST_Length(` + geomOf(0, "LINESTRING(0 0, 0 0)") + `), ST_Length(` + geomOf(0, "LINESTRING(0 0, 1 0, 1 1e-300)") + `),
		ST_Length(` + geomOf(0, "LINESTRING(1e16 0, 0 0, 1 0, 2 0)") + `), ST_Length(` + geomOf(0, "MULTILINESTRING((0 0, 1 0),(1e16 0, 0 0),(0 0, 1 0))") + `),
		ST_Length(` + geomOf(0, "LINESTRING(0 0, 1e154 0, 0 0, 1e154 0)") + `) = 3e154, ST_Length(` + geomOf(0, "MULTILINESTRING((0 0, 1e154 0),(0 0, 1e154 0))") + `) = 2e154,
		ST_Length(x'000000000102000000020000000000000000000000000000000000000000000000000008400000000000001040')`).Check(testkit.Rows(
		"5 15 0 1 10000000000000002 10000000000000002 1 1 5"))
	// On SRID 4326, Andoyer metres.
	tk.MustQuery(`SELECT ST_Length(` + geomOf(4326, "LINESTRING(0 0, 4 3)") + `), ST_Length(` + geomOf(4326, "LINESTRING(0 0, 0 0)") + `),
		ST_Length(x'E6100000010200000002000000000000000000000000000000000000000000000000000840000000000000F03F'),
		ST_Length(` + geomOf(4326, "LINESTRING(0 90, 50 90)") + `), ST_Length(` + geomOf(4326, "LINESTRING(180 10, -180 10)") + `),
		ST_Length(` + geomOf(4326, "LINESTRING(0 0, 180 0)") + `)`).Check(testkit.Rows(
		"555093.4785976429 0 351771.1300038562 0 0 20037508.342789244"))
	// Any other geometry has no length, a collection of lines too, as in MySQL.
	for _, g := range []string{
		"POINT(0 0)", "MULTIPOINT(0 0, 1 1)", "POLYGON((0 0,1 0,1 1,0 0))", "MULTIPOLYGON(((0 0,1 0,1 1,0 0)))", "GEOMETRYCOLLECTION EMPTY",
		"GEOMETRYCOLLECTION(LINESTRING(0 0, 3 4))", "GEOMETRYCOLLECTION(LINESTRING(0 0, 3 4), POINT(1 1))",
	} {
		tk.MustQuery("SELECT ST_Length(" + geomOf(0, g) + ") IS NULL, ST_Length(" + geomOf(4326, g) + ") IS NULL").Check(testkit.Rows("1 1"))
	}
	// TiDB only: an empty line, which only EWKB holds.
	tk.MustQuery("SELECT ST_Length(ST_GeomFromEWKB(0x010200000000000000)) IS NULL").Check(testkit.Rows("1"))
	// TiDB only, as PostGIS 3.6.1: Z and M are left out, here LINESTRING M (0 0 1,3 4 2) and
	// LINESTRING Z (0 0 0,3 4 5).
	tk.MustQuery(`SELECT ST_Length(ST_GeomFromEWKB(0x01020000400200000000000000000000000000000000000000000000000000F03F000000000000084000000000000010400000000000000040)),
		ST_Length(ST_GeomFromEWKB(0x010200008002000000000000000000000000000000000000000000000000000000000000000000084000000000000010400000000000001440))`).Check(testkit.Rows("5 5"))

	for sql, want := range map[string]sqlError{
		"SELECT ST_Length('abc')": {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Length(1)":     {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_Length(0x39300000010200000002000000000000000000000000000000000000000000000000000000000000000000F03F)": {code: errno.ErrSRSNotFound, state: "SR001"},
		"SELECT ST_Length(0xE61000000102000000020000000000000000006940000000000000F03F00000000000000000000000000000000)": {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		// A length too large for a double.
		"SELECT ST_Length(" + geomOf(0, "LINESTRING(1e200 0, -1e200 0)") + ")": {code: errno.ErrDataOutOfRange, state: "22003"},
		"SELECT ST_Length(" + geomOf(0, "LINESTRING(1e308 0, -1e308 0)") + ")": {code: errno.ErrDataOutOfRange, state: "22003"},
		// Or a total too large for a double, of segments that are not.
		"SELECT ST_Length(" + geomOf(0, "MULTILINESTRING((0 0, 1e308 0),(0 0, 1e308 0))") + ")": {code: errno.ErrDataOutOfRange, state: "22003"},
		// TiDB only, as the basic design says: no unit argument, which MySQL takes.
		"SELECT ST_Length(" + geomOf(4326, "LINESTRING(0 0, 4 3)") + ", 'foot')": {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
	} {
		requireSQLError(t, tk, sql, want)
	}
}

// TestGeometryMeasurementStructure: as in MySQL 9.7.2, a linestring of one point or a ring of
// fewer than four points is 3037, before the range of its coordinates is checked, and an open
// ring is closed by its first point.
func TestGeometryMeasurementStructure(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	const (
		// LINESTRING(200 1) at SRID 4326, longitude 200, and LINESTRING(0.5 1) at SRID 0,
		// in MySQL's binary format.
		onePointLon200 = "0xE61000000102000000010000000000000000006940000000000000F03F"
		onePointLine   = "0x00000000010200000001000000000000000000E03F000000000000F03F"
		// POLYGON((0 0,1 0,0 0)) and the open ring POLYGON((0 0,1 0,1 1,0 1)) at SRID 0.
		threePointRing = "0x000000000103000000010000000300000000000000000000000000000000000000000000000000F03F000000000000000000000000000000000000000000000000"
		openSquare     = "0x000000000103000000010000000400000000000000000000000000000000000000000000000000F03F0000000000000000000000000000F03F000000000000F03F0000000000000000000000000000F03F"
		// GEOMETRYCOLLECTION(POINT(5 5), LINESTRING(0.5 1)) at SRID 4326.
		collectionOfOnePointLine = "0xE6100000010700000002000000010100000000000000000014400000000000001440010200000001000000000000000000E03F000000000000F03F"
	)
	point4326 := "ST_SRID(Point(1, 1), 4326)"
	for _, c := range []struct{ fn, sql string }{
		{"st_length", "ST_Length(" + onePointLon200 + ")"},
		{"st_distance", "ST_Distance(" + onePointLon200 + ", " + point4326 + ")"},
		{"st_distance", "ST_Distance(" + point4326 + ", " + onePointLon200 + ")"},
		{"st_distance_sphere", "ST_Distance_Sphere(" + onePointLon200 + ", " + point4326 + ")"},
		{"st_length", "ST_Length(" + onePointLine + ")"},
		{"st_distance", "ST_Distance(Point(1, 1), " + onePointLine + ")"},
		{"st_distance_sphere", "ST_Distance_Sphere(" + onePointLine + ", Point(1, 1))"},
		{"st_length", "ST_Length(" + threePointRing + ")"},
		{"st_distance", "ST_Distance(" + threePointRing + ", Point(1, 1))"},
		{"st_distance_sphere", "ST_Distance_Sphere(Point(1, 1), " + threePointRing + ")"},
		{"st_length", "ST_Length(" + collectionOfOnePointLine + ")"},
		{"st_distance", "ST_Distance(" + collectionOfOnePointLine + ", " + point4326 + ")"},
	} {
		requireSQLError(t, tk, "SELECT "+c.sql, sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	}
	// The open ring is measured closed: the point is 1 from the edge that closes it.
	tk.MustQuery("SELECT ST_Distance(" + openSquare + ", Point(-1, 0.5)), ST_Distance(Point(-1, 0.5), " + openSquare + "), ST_Length(" + openSquare + ") IS NULL").Check(
		testkit.Rows("1 1 1"))
}

// TestGeometryMeasurementBytes checks the measurement functions on a geometry given as
// bytes. Bytes in the stored format, which a geometry cast to BINARY, a BLOB column it was
// copied into and a parameter bound to a geometry variable hold, are read as the geometry,
// as MySQL 9.7.2 reads its own format there. A root that is not little-endian in MySQL's
// format is ERROR 3055, and a value nested deep around much data is measured as MySQL
// measures it, in either form.
func TestGeometryMeasurementBytes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec(`INSERT INTO t VALUES (1, Point(1, 2)), (2, ` + geomOf(0, "LINESTRING(0 0,3 4)") + `), (3, ` + geomOf(0, "MULTIPOINT((1 1),(5 5))") + `),
		(4, ` + geomOf(4326, "LINESTRING(0 0,4 3)") + `), (5, ST_SRID(Point(2, 1), 4326)), (6, ST_SRID(Point(4, 3), 4326))`)
	tk.MustExec("CREATE TABLE b (id INT PRIMARY KEY, v LONGBLOB)")
	tk.MustExec("INSERT INTO b SELECT id, g FROM t")

	tk.MustQuery(`SELECT ST_Distance(CAST(Point(1, 2) AS BINARY), Point(4, 6)), ST_Distance(Point(4, 6), UNHEX(HEX(Point(1, 2)))),
		ST_Distance(CAST(` + geomOf(0, "LINESTRING(0 0,3 4)") + ` AS BINARY), Point(4, 6)), ST_Distance_Sphere(CAST(Point(1, 2) AS BINARY), Point(3, 4)),
		ST_Distance_Sphere(Point(3, 4), CAST(Point(1, 2) AS BINARY)), ST_Length(CAST(` + geomOf(0, "LINESTRING(0 0,3 4)") + ` AS BINARY)),
		ST_Length(CAST(` + geomOf(4326, "LINESTRING(0 0,4 3)") + ` AS BINARY))`).Check(testkit.Rows(
		"5 5 2.23606797749979 314282.56444967334 314282.56444967334 5 555093.4785976429"))
	tk.MustQuery(`SELECT t.id, ST_Distance(CAST(g AS BINARY), Point(4, 6)), ST_Distance(Point(4, 6), v), ST_Distance_Sphere(CAST(g AS BINARY), Point(3, 4)),
		ST_Distance_Sphere(v, Point(3, 4)) FROM t JOIN b ON t.id = b.id WHERE t.id IN (1, 3) ORDER BY t.id`).Check(testkit.Rows(
		"1 5 5 314282.56444967334 314282.56444967334", "3 1.4142135623730951 1.4142135623730951 248023.25724175517 248023.25724175517"))
	tk.MustQuery(`SELECT ST_Distance(b.v, b2.v), ST_Distance_Sphere(CAST(t.g AS BINARY), b2.v), ST_Length(b4.v) FROM t, b, b b2, b b4
		WHERE t.id = 5 AND b.id = 5 AND b2.id = 6 AND b4.id = 4`).Check(testkit.Rows("313701.92927085934 314403.38388483616 555093.4785976429"))
	tk.MustExec("PREPARE s FROM 'SELECT ST_Distance(?, Point(4, 6)), ST_Distance_Sphere(?, Point(3, 4)), ST_Length(?)'")
	tk.MustExec("SET @g = Point(1, 2), @l = " + geomOf(0, "LINESTRING(0 0,3 4)"))
	for range 2 {
		tk.MustQuery("EXECUTE s USING @g, @g, @l").Check(testkit.Rows("5 314282.56444967334 5"))
	}

	// Bytes that do not begin with the stored format's header are read as MySQL's format,
	// SRID first, as in MySQL.
	for _, fn := range []string{"ST_Distance(%s, Point(0, 0))", "ST_Distance_Sphere(Point(0, 0), %s)", "ST_Length(%s)"} {
		requireSQLError(t, tk, "SELECT "+fmt.Sprintf(fn, "'abcdefghijklmnopqrstuvwxy'"), sqlError{code: errno.ErrSRSNotFound, state: "SR001"})
	}

	// A big-endian root in MySQL's format, POINT(1 2) and LINESTRING(0 0,3 4) at SRID 0, as a
	// literal and in a BLOB column, is ERROR 3055 in every function; MySQL 9.7.2 measures it.
	const (
		bigEndianPoint = "0x0000000000000000013FF00000000000004000000000000000"
		bigEndianLine  = "0x000000000000000002000000020000000000000000000000000000000040080000000000004010000000000000"
	)
	tk.MustExec("INSERT INTO b VALUES (7, " + bigEndianPoint + "), (8, " + bigEndianLine + ")")
	wrongEndianess := sqlError{code: errno.ErrGISDataWrongEndianess, state: "HY000"}
	for _, sql := range []string{
		"SELECT ST_Distance(" + bigEndianPoint + ", Point(0, 0))", "SELECT ST_Distance(Point(0, 0), " + bigEndianLine + ")",
		"SELECT ST_Distance_Sphere(" + bigEndianPoint + ", Point(0, 0))", "SELECT ST_Length(" + bigEndianLine + ")",
		"SELECT ST_Distance(v, Point(0, 0)) FROM b WHERE id = 7", "SELECT ST_Distance_Sphere(Point(0, 0), v) FROM b WHERE id = 7",
		"SELECT ST_Length(v) FROM b WHERE id = 8",
	} {
		requireSQLError(t, tk, sql, wrongEndianess)
	}

	// 100 levels around 10,000 points, read from the column, as bytes or from a BLOB copy,
	// and in MySQL's format; answers measured on MySQL 9.7.2.
	nested := nestedMultiPoint(100, 10000)
	tk.MustExec("INSERT INTO t VALUES (9, ?)", nested)
	tk.MustExec("INSERT INTO b SELECT id, g FROM t WHERE id = 9")
	tk.MustExec("INSERT INTO b VALUES (10, ?)", nested)
	for _, sql := range []string{
		"SELECT ST_Distance(g, Point(0, 0)) FROM t WHERE id = 9",
		"SELECT ST_Distance(Point(0, 0), CAST(g AS BINARY)) FROM t WHERE id = 9",
		"SELECT ST_Distance(v, Point(0, 0)) FROM b WHERE id = 9",
		"SELECT ST_Distance(v, Point(0, 0)) FROM b WHERE id = 10",
	} {
		tk.MustQuery(sql).Check(testkit.Rows("63.63961030678928"))
	}
	tk.MustQuery("SELECT ST_Length(v) FROM b WHERE id = 9").Check(testkit.Rows("<nil>"))
	for _, sql := range []string{
		"SELECT ST_Distance_Sphere(CAST(g AS BINARY), Point(0, 0)) FROM t WHERE id = 9",
		"SELECT ST_Distance_Sphere(Point(0, 0), v) FROM b WHERE id = 9",
		"SELECT ST_Distance_Sphere(v, Point(0, 0)) FROM b WHERE id = 10",
	} {
		requireSQLError(t, tk, sql, sqlError{code: errno.ErrNotImplementedForCartesianSRS, state: "22S00"})
	}
}

// TestGeometryMeasurementTypes checks that each function returns a nullable DOUBLE, as in
// MySQL, which sends it with the length 23 and 31 decimals.
func TestGeometryMeasurementTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (g GEOMETRY)")
	rs, err := tk.Exec("SELECT ST_Distance(g, g), ST_Distance_Sphere(g, g), ST_Distance_Sphere(g, g, 2), ST_Length(g) FROM t")
	require.NoError(t, err)
	for _, f := range rs.Fields() {
		tp := f.Column.FieldType
		require.Equal(t, mysql.TypeDouble, tp.GetType(), f.ColumnAsName.O)
		require.Equal(t, mysql.MaxRealWidth, tp.GetFlen(), f.ColumnAsName.O)
		require.Equal(t, types.UnspecifiedLength, tp.GetDecimal(), f.ColumnAsName.O)
		require.False(t, mysql.HasNotNullFlag(tp.GetFlag()), f.ColumnAsName.O)
	}
	require.NoError(t, rs.Close())
	tk.MustExec("CREATE VIEW v AS SELECT ST_Distance(Point(0, 0), Point(3, 4)) d, ST_Distance_Sphere(Point(0, 0), Point(3, 4)) s, ST_Length(" + geomOf(0, "LINESTRING(0 0, 3 4)") + ") l")
	tk.MustQuery("SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v' ORDER BY ORDINAL_POSITION").Check(
		testkit.Rows("double", "double", "double"))
}

// TestGeometryMeasurementConditioning: cases where the formulas amplify rounding, Andoyer's arc
// cosine near 1 for close points and both formulas near antipodes.
func TestGeometryMeasurementConditioning(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, c := range []struct {
		expr  string
		mysql float64
	}{
		{"ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(179.5, 0), 4326))", 19981848.59739262},
		{"ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(179, 1), 4326))", 19863812.492170215},
		{"ST_Distance(ST_SRID(Point(-82.45594042833245, -63.66770002792028), 4326), ST_SRID(Point(97.54405944558648, 63.667701076008775), 4326))",
			20010526.627718482},
		{"ST_Distance(ST_SRID(Point(-168.58968420244392, 77.80400369074596), 4326), ST_SRID(Point(-168.58968589889426, 77.80400452014287), 4326))",
			0},
		{"ST_Length(" + geomOf(4326, "LINESTRING(0 90, 50 90, 50 89)") + ")", 111692.61028279923},
		{"ST_Length(" + geomOf(4326, "MULTILINESTRING((0 0, 4 3),(0 0, 8 6))") + ")", 1664315.8010008489},
		{"ST_Distance_Sphere(ST_SRID(Point(0, 90), 4326), ST_SRID(Point(50, 90), 4326))", 8.699722565994633e-09},
		{"ST_Distance_Sphere(Point(122.27529901966898, 68.3241923986357), Point(-57.72470084643044, -68.32419167033197))", 20015042.813723423},
	} {
		got, err := strconv.ParseFloat(tk.MustQuery("SELECT " + c.expr).Rows()[0][0].(string), 64)
		require.NoError(t, err, c.expr)
		require.Equal(t, c.mysql, got, c.expr)
	}
}
