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
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/testkit"
)

const (
	// POINT(0 0) at SRID 99999 and 4326 points at latitude 100, and as bytes too short to read.
	bare99999      = "0x9F860100010100000000000000000000000000000000000000"
	bareLat100     = "0xE6100000010100000000000000000000000000000000005940"
	bare99999Short = "0x9F860100FFFF"
	// GEOMETRYCOLLECTION EMPTY at 4326, and GEOMETRYCOLLECTION(GEOMETRYCOLLECTION EMPTY)
	bareEmpty4326  = "0xE6100000010700000000000000"
	bareEmptyInner = "0x00000000010700000001000000010700000000000000"
)

// TestGeometryDistance: ST_Distance between two points, as MySQL 9.7.2, whose results these are
// to the last bit: in SRS units on SRID 0, in metres on 4326 by Andoyer's formula.
func TestGeometryDistance(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	for sql, want := range map[string]string{
		"ST_Distance(Point(0, 0), Point(3, 4))":         "5",
		"ST_Distance(Point(0.1, 0.2), Point(0.3, 0.7))": "0.5385164807134504",
		"ST_Distance(Point(-0.0, 0), Point(0, 0))":      "0",
		"ST_Distance(Point(1, 1), Point(1, 1))":         "0",
		// The square underflows; math.Hypot would give 1e-320.
		"ST_Distance(Point(1e-320, 0), Point(0, 0))":                                          "0",
		"ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(1, 0), 4326))":                 "111319.49079326246",
		"ST_Distance(ST_SRID(Point(18.07, 59.33), 4326), ST_SRID(Point(24.94, 60.17), 4326))": "397207.44150419475",
		"ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(179.5, 0.5), 4326))":           "19942261.84705326",
		// The same and opposite meridians take the meridian arc.
		"ST_Distance(ST_SRID(Point(10, 1), 4326), ST_SRID(Point(10, 50), 4326))":     "5430275.718892393",
		"ST_Distance(ST_SRID(Point(10, -90), 4326), ST_SRID(Point(10, 90), 4326))":   "20003917.356955886",
		"ST_Distance(ST_SRID(Point(10, -30), 4326), ST_SRID(Point(-170, 40), 4326))": "18894493.707311396",
		"ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(180, 0), 4326))":      "20037508.342789244",
		"ST_Distance(ST_SRID(Point(-180, 0), 4326), ST_SRID(Point(180, 0), 4326))":   "0",
		"ST_Distance(ST_SRID(Point(0, 90), 4326), ST_SRID(Point(180, 90), 4326))":    "0",
		// Points 1 ULP apart are equal.
		"ST_Distance(ST_SRID(Point(1, 1), 4326), ST_SRID(Point(1.0000000000000002, 1), 4326))": "0",
		"ST_Distance(" + bare4326 + ", ST_SRID(Point(4, 6), 4326))":                            "553699.9395611268",
	} {
		tk.MustQuery("SELECT " + sql).Check(testkit.Rows(want))
	}
	for _, e := range []string{
		"ST_Distance(NULL, Point(1, 1))", "ST_Distance(Point(1, 1), NULL)", "ST_Distance(NULL, 'abc')", "ST_Distance('abc', NULL)",
		"ST_Distance(Point(0, 0), " + bareEmpty + ")", "ST_Distance(" + bareEmpty4326 + ", ST_SRID(Point(1, 1), 4326))",
		"ST_Distance(" + bareLine + ", " + bareEmpty + ")", "ST_Distance(" + bareEmptyInner + ", Point(1, 1))",
		// TiDB only: POINT EMPTY, which PostGIS 3.6.1 measures as NULL too.
		"ST_Distance(ST_GeomFromEWKB(" + ewkbPointZEmpty + "), Point(1, 1))",
	} {
		tk.MustQuery("SELECT " + e + " IS NULL").Check(testkit.Rows("1"))
	}

	// GEOMETRY columns; TiDB only, as PostGIS 3.6.1: Z and M are left out.
	tk.MustExec("CREATE TABLE t (a GEOMETRY, b GEOMETRY)")
	tk.MustExec("INSERT INTO t VALUES (Point(0, 0), Point(3, 4)), (ST_SRID(Point(0, 0), 4326), ST_SRID(Point(1, 0), 4326)), " +
		"(ST_MakePoint(0, 0, 5), ST_MakePoint(3, 4, 100, 7)), (NULL, Point(1, 1))")
	tk.MustQuery("SELECT ST_Distance(a, b) FROM t").Sort().Check(testkit.Rows("111319.49079326246", "5", "5", "<nil>"))

	invalid := sqlError{code: errno.ErrGISInvalidData, state: "22023"}
	noSRS := sqlError{code: errno.ErrSRSNotFound, state: "SR001"}
	srids := sqlError{code: errno.ErrGISDifferentSRIDs, state: "HY000"}
	longitude := sqlError{code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"}
	latitude := sqlError{code: errno.ErrGeometryParamLatitudeOutOfRange, state: "22S03"}
	cartesian := sqlError{code: errno.ErrNotImplementedForCartesianSRS, state: "22S00"}
	geographic := sqlError{code: errno.ErrNotImplementedForGeographicSRS, state: "22S00"}
	paramCount := sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"}
	for sql, want := range map[string]sqlError{
		"SELECT ST_Distance('abc', Point(1, 1))": invalid,
		"SELECT ST_Distance(Point(1, 1), 'abc')": invalid,
		"SELECT ST_Distance(Point(1, 1), 1)":     invalid,
		// Each argument is checked in turn: its SRID before its bytes, then its range.
		"SELECT ST_Distance('abc', " + bare99999 + ")":                       invalid,
		"SELECT ST_Distance(" + bare99999 + ", 'abc')":                       noSRS,
		"SELECT ST_Distance(" + bare99999Short + ", Point(1, 1))":            noSRS,
		"SELECT ST_Distance(Point(1, 1), " + bare99999Short + ")":            noSRS,
		"SELECT ST_Distance(" + bareLon200 + ", 'abc')":                      longitude,
		"SELECT ST_Distance('abc', " + bareLon200 + ")":                      invalid,
		"SELECT ST_Distance(Point(1, 1), " + bareLon200 + ")":                longitude,
		"SELECT ST_Distance(ST_SRID(Point(1, 1), 4326), " + bareLat100 + ")": latitude,
		"SELECT ST_Distance(" + bareEmpty4326 + ", " + bareLon200 + ")":      longitude,
		// Then the SRIDs, then empty operands.
		"SELECT ST_Distance(Point(0, 0), ST_SRID(Point(1, 0), 4326))": srids,
		"SELECT ST_Distance(" + bareEmpty + ", " + bare4326 + ")":     srids,
		// A distance too large for a double.
		"SELECT ST_Distance(Point(1e154, 0), Point(0, 1e154))": invalid,
		"SELECT ST_Distance(Point(1.7e308, 0), Point(0, 0))":   invalid,
		"SELECT ST_Distance(Point(0, 0))":                      paramCount,
		// TiDB only: MySQL 9.7.2 has 3857, and a third argument, the length unit.
		"SELECT ST_Distance(" + bare3857 + ", " + bare3857 + ")":                              noSRS,
		"SELECT ST_Distance(ST_SRID(Point(0, 0), 4326), ST_SRID(Point(1, 0), 4326), 'metre')": paramCount,
		// TiDB only: MySQL 9.7.2 measures every other type.
		"SELECT ST_Distance(Point(0, 0), " + bareLine + ")":                    cartesian,
		"SELECT ST_Distance(" + bareMultiPoint + ", Point(0, 0))":              cartesian,
		"SELECT ST_Distance(" + bareCollection + ", Point(0, 0))":              cartesian,
		"SELECT ST_Distance(" + bareLine4326 + ", ST_SRID(Point(0, 0), 4326))": geographic,
	} {
		requireSQLError(t, tk, sql, want)
	}
	requireSQLError(t, tk, "SELECT ST_Distance(Point(0, 0), ST_SRID(Point(1, 0), 4326))", sqlError{errno.ErrGISDifferentSRIDs, "HY000",
		"Binary geometry function st_distance given two geometries of different srids: 0 and 4326, which should have been identical."})
	requireSQLError(t, tk, "SELECT ST_Distance(Point(0, 0), "+bareLine+")", sqlError{errno.ErrNotImplementedForCartesianSRS, "22S00",
		"st_distance(POINT, LINESTRING) has not been implemented for Cartesian spatial reference systems."})
	requireSQLError(t, tk, "SELECT ST_Distance("+bareLine4326+", "+bare4326+")", sqlError{errno.ErrNotImplementedForGeographicSRS, "22S00",
		"st_distance(LINESTRING, POINT) has not been implemented for geographic spatial reference systems."})
}
