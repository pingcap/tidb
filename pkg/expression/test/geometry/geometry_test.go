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
	"context"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/stretchr/testify/require"
)

// Unless a comment says otherwise, every expected value and error below is what MySQL
// 9.7.2 returns for the same statement.

// queryErr returns the error of sql, raised when it is built or when its rows are read.
func queryErr(tk *testkit.TestKit, sql string) error {
	rs, err := tk.Exec(sql)
	if err != nil || rs == nil {
		return err
	}
	_, err = session.GetRows4Test(context.Background(), tk.Session(), rs)
	if closeErr := rs.Close(); err == nil {
		err = closeErr
	}
	return err
}

// sqlError is an error as a client receives it.
type sqlError struct {
	code  int
	state string
	// msg is the message, unchecked when empty.
	msg string
}

func requireSQLError(t *testing.T, tk *testkit.TestKit, sql string, want sqlError) {
	err := queryErr(tk, sql)
	require.Errorf(t, err, "sql: %s", sql)
	tErr, ok := errors.Cause(err).(*terror.Error)
	require.Truef(t, ok, "sql: %s: %T %v", sql, err, err)
	got := terror.ToSQLError(tErr)
	require.Equalf(t, want.code, int(got.Code), "sql: %s: %v", sql, err)
	require.Equalf(t, want.state, got.State, "sql: %s", sql)
	if want.msg != "" {
		require.Equalf(t, want.msg, got.Message, "sql: %s", sql)
	}
}

// geometryFunctions calls each geometry function with valid arguments.
var geometryFunctions = map[string]string{
	"st_geomfromtext":     "ST_GeomFromText('POINT(1 2)')",
	"st_geometryfromtext": "ST_GeometryFromText('POINT(1 2)')",
	"st_geomfromwkb":      "ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040)",
	"st_geometryfromwkb":  "ST_GeometryFromWKB(0x0101000000000000000000F03F0000000000000040)",
	"st_geomfromewkb":     "ST_GeomFromEWKB(0x0101000020E6100000000000000000F03F0000000000000040)",
	"st_geomfromewkt":     "ST_GeomFromEWKT('SRID=4326;POINT(1 2)')",
	"st_astext":           "ST_AsText(0x000000000101000000000000000000F03F0000000000000040)",
	"st_aswkt":            "ST_AsWKT(0x000000000101000000000000000000F03F0000000000000040)",
	"st_asbinary":         "ST_AsBinary(0x000000000101000000000000000000F03F0000000000000040)",
	"st_aswkb":            "ST_AsWKB(0x000000000101000000000000000000F03F0000000000000040)",
	"st_asewkb":           "ST_AsEWKB(0x000000000101000000000000000000F03F0000000000000040)",
	"st_asewkt":           "ST_AsEWKT(0x000000000101000000000000000000F03F0000000000000040)",
	"point":               "Point(1, 2)",
	"st_srid":             "ST_SRID(0x000000000101000000000000000000F03F0000000000000040)",
	"st_x":                "ST_X(0x000000000101000000000000000000F03F0000000000000040)",
	"st_y":                "ST_Y(0x000000000101000000000000000000F03F0000000000000040)",
	"st_latitude":         "ST_Latitude(0xE61000000101000000000000000000F03F0000000000000040)",
	"st_longitude":        "ST_Longitude(0xE61000000101000000000000000000F03F0000000000000040)",
	"st_makepoint":        "ST_MakePoint(1, 2, 3)",
	"st_point":            "ST_Point(1, 2, 4326)",
	"st_setsrid":          "ST_SetSRID(0x000000000101000000000000000000F03F0000000000000040, 4326)",
	"st_z":                "ST_Z(0x000000000101000080000000000000F03F00000000000000400000000000000840)",
	"st_m":                "ST_M(0x000000000101000040000000000000F03F00000000000000400000000000001040)",
	"st_hasz":             "ST_HasZ(0x000000000101000000000000000000F03F0000000000000040)",
	"st_hasm":             "ST_HasM(0x000000000101000000000000000000F03F0000000000000040)",
	"st_coorddim":         "ST_CoordDim(0x000000000101000000000000000000F03F0000000000000040)",
	"st_distance":         "ST_Distance(0x000000000101000000000000000000F03F0000000000000040, 0x000000000101000000000000000000F03F0000000000000040)",
	"st_distance_sphere":  "ST_Distance_Sphere(0x000000000101000000000000000000F03F0000000000000040, 0x000000000101000000000000000000F03F0000000000000040)",
	"st_length":           "ST_Length(0x000000000102000000020000000000000000000000000000000000000000000000000008400000000000001040)",
}

// TestGeometryFunctionGate: without types.GeometryEnabled a geometry function is 1305, and
// SHOW BUILTINS leaves it out.
func TestGeometryFunctionGate(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	builtins := func() map[string]bool {
		names := make(map[string]bool)
		for _, row := range tk.MustQuery("SHOW BUILTINS").Rows() {
			names[row[0].(string)] = true
		}
		return names
	}

	require.True(t, types.GeometryEnabled)
	enabled := builtins()
	for name, call := range geometryFunctions {
		require.True(t, enabled[name], name)
		tk.MustQuery("SELECT " + call + " IS NOT NULL").Check(testkit.Rows("1"))
	}

	defer func(enabled bool) { types.GeometryEnabled = enabled }(types.GeometryEnabled)
	types.GeometryEnabled = false
	disabled := builtins()
	for name, call := range geometryFunctions {
		require.False(t, disabled[name], name)
		requireSQLError(t, tk, "SELECT "+call, sqlError{errno.ErrSpDoesNotExist, "42000", "FUNCTION test." + name + " does not exist"})
	}
	require.Equal(t, len(enabled)-len(geometryFunctions), len(disabled))
	tk.MustExec("CREATE TABLE t (b BLOB)")
	requireSQLError(t, tk, "ALTER TABLE t ADD COLUMN s BLOB AS (ST_AsEWKB(b))", sqlError{code: errno.ErrGeneratedColumnFunctionIsNotAllowed, state: "HY000"})

	types.GeometryEnabled = true
	require.Equal(t, enabled, builtins())
}

// TestGeometryGeneratedColumns refuses geometry functions in generated columns and indexes.
func TestGeometryGeneratedColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (b BLOB, g GEOMETRY)")
	for _, call := range geometryFunctions {
		for _, kind := range []string{"VIRTUAL", "STORED"} {
			requireSQLError(t, tk, fmt.Sprintf("ALTER TABLE t ADD COLUMN c BLOB AS (%s) %s", call, kind),
				sqlError{errno.ErrGeneratedColumnFunctionIsNotAllowed, "HY000", "Expression of generated column 'c' contains a disallowed function."})
		}
		requireSQLError(t, tk, fmt.Sprintf("CREATE TABLE t2 (b BLOB, KEY ((%s)))", call),
			sqlError{code: errno.ErrFunctionalIndexFunctionIsNotAllowed, state: "HY000"})
	}
	requireSQLError(t, tk, "CREATE TABLE t2 (w BLOB, g GEOMETRY AS (ST_GeomFromEWKB(w)) STORED)",
		sqlError{errno.ErrGeneratedColumnFunctionIsNotAllowed, "HY000", "Expression of generated column 'g' contains a disallowed function."})
}

func TestGeometryWKT(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// Every type, in MySQL's grammar.
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(1 2)')), ST_AsText(ST_GeomFromText(' point ( 1  2 ) ')),
		ST_AsText(ST_GeomFromText('POINT(+.5 1.)')), ST_AsText(ST_GeomFromText('POINT(1-2)'))`).Check(testkit.Rows(
		"POINT(1 2) POINT(1 2) POINT(0.5 1) POINT(1 -2)"))
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('LINESTRING(0 0, 1 1, 2 2)')),
		ST_AsText(ST_GeomFromText('POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))'))`).Check(testkit.Rows(
		"LINESTRING(0 0,1 1,2 2) POLYGON((0 0,4 0,4 4,0 4,0 0),(1 1,2 1,2 2,1 2,1 1))"))
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('MULTIPOINT(1 2, 3 4)')), ST_AsText(ST_GeomFromText('MULTIPOINT((1 2),(3 4))')),
		ST_AsText(ST_GeomFromText('MULTILINESTRING((0 0,1 1),(2 2,3 3))')),
		ST_AsText(ST_GeomFromText('MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))'))`).Check(testkit.Rows(
		"MULTIPOINT((1 2),(3 4)) MULTIPOINT((1 2),(3 4)) MULTILINESTRING((0 0,1 1),(2 2,3 3)) MULTIPOLYGON(((0 0,1 0,1 1,0 0)),((2 2,3 2,3 3,2 2)))"))
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 2),GEOMETRYCOLLECTION(LINESTRING(0 0,1 1)),GEOMETRYCOLLECTION EMPTY)')),
		ST_AsText(ST_GeomFromText('geometrycollection empty')), ST_AsText(ST_GeomFromText('GEOMETRYCOLLECTION( )'))`).Check(testkit.Rows(
		"GEOMETRYCOLLECTION(POINT(1 2),GEOMETRYCOLLECTION(LINESTRING(0 0,1 1)),GEOMETRYCOLLECTION EMPTY) GEOMETRYCOLLECTION EMPTY GEOMETRYCOLLECTION EMPTY"))
	// A geometrically invalid polygon is accepted; only the structure is checked.
	tk.MustQuery("SELECT ST_AsText(ST_GeomFromText('POLYGON((0 0,2 2,2 0,0 2,0 0))'))").Check(testkit.Rows("POLYGON((0 0,2 2,2 0,0 2,0 0))"))
	// Doubles: the shortest form that reads back, in exponent notation from 1e15 and below 1e-15.
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(0.1 -0)')), ST_AsText(ST_GeomFromText('POINT(1e20 1e-7)')),
		ST_AsText(ST_GeomFromText('POINT(123456789012345678 0.30000000000000004)')),
		ST_AsText(ST_GeomFromText('POINT(1.7976931348623157e308 5e-324)'))`).Check(testkit.Rows(
		"POINT(0.1 -0) POINT(1e20 0.0000001) POINT(1.2345678901234568e17 0.30000000000000004) POINT(1.7976931348623157e308 5e-324)"))
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(1e15 1e-15)')), ST_AsText(ST_GeomFromText('POINT(1e-16 999999999999999.9)')),
		ST_AsText(ST_GeomFromText('POINT(99999999999999.99 -2.5e-300)')), ST_AsText(ST_GeomFromText('POINT(1e-400 0)'))`).Check(testkit.Rows(
		"POINT(1e15 0.000000000000001) POINT(1e-16 999999999999999.9) POINT(99999999999999.98 -2.5e-300) POINT(0 0)"))
	tk.MustQuery("SELECT ST_AsText(ST_GeometryFromText('POINT(1 2)', 4326)), ST_AsWKT(ST_GeomFromText('POINT(1 2)'))").Check(testkit.Rows("POINT(1 2) POINT(1 2)"))
	// TiDB only: Z and M, read and written as PostGIS 3.6.1 does, where MySQL 9.7.2 raises
	// ERROR 3037. An unmarked third number is Z.
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(1 2 3)')), ST_AsText(ST_GeomFromText('pointm(1 2 4)')),
		ST_AsText(ST_GeomFromText('LINESTRING ZM (0 0 1 2,1 1 3 4)')), ST_AsText(ST_GeomFromText('MULTIPOINT Z (1 2 3,4 5 6)')),
		ST_AsText(ST_GeomFromText('GEOMETRYCOLLECTION(POINT M(1 2 3),GEOMETRYCOLLECTION M EMPTY)'))`).Check(testkit.Rows(
		"POINT Z (1 2 3) POINT M (1 2 4) LINESTRING ZM (0 0 1 2,1 1 3 4) MULTIPOINT Z ((1 2 3),(4 5 6)) " +
			"GEOMETRYCOLLECTION M (POINT M (1 2 3),GEOMETRYCOLLECTION M EMPTY)"))
}

func TestGeometryFromWKT(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	for wkt, want := range map[string]string{
		"POINT(1 2)":                     "0101000000000000000000F03F0000000000000040",
		" point ( 1  2 ) ":               "0101000000000000000000F03F0000000000000040",
		"POINT(+.5 1.)":                  "0101000000000000000000E03F000000000000F03F",
		"POINT(1-2)":                     "0101000000000000000000F03F00000000000000C0",
		"POINT(1e20 1e-7)":               "0101000000408CB5781DAF154448AFBC9AF2D77A3E",
		"LINESTRING(0 0, 1 1, 2 2)":      "01020000000300000000000000000000000000000000000000000000000000F03F000000000000F03F00000000000000400000000000000040",
		"MULTIPOINT(1 2, 3 4)":           "0104000000020000000101000000000000000000F03F0000000000000040010100000000000000000008400000000000001040",
		"MULTIPOINT((1 2),(3 4))":        "0104000000020000000101000000000000000000F03F0000000000000040010100000000000000000008400000000000001040",
		"POLYGON((0 0,2 2,2 0,0 2,0 0))": "010300000001000000050000000000000000000000000000000000000000000000000000400000000000000040000000000000004000000000000000000000000000000000000000000000004000000000000000000000000000000000",
		"GEOMETRYCOLLECTION(POINT(1 2),GEOMETRYCOLLECTION EMPTY)": "0107000000020000000101000000000000000000F03F0000000000000040010700000000000000",
		"geometrycollection empty":                                "010700000000000000",
		"GEOMETRYCOLLECTION( )":                                   "010700000000000000",
		// TiDB only: Z and M, where MySQL 9.7.2 raises ERROR 3037. An unmarked third number is Z.
		"POINT(1 2 3)":                    "01E9030000000000000000F03F00000000000000400000000000000840",
		"pointm(1 2 4)":                   "01D1070000000000000000F03F00000000000000400000000000001040",
		"LINESTRING ZM (0 0 1 2,1 1 3 4)": "01BA0B00000200000000000000000000000000000000000000000000000000F03F0000000000000040000000000000F03F000000000000F03F00000000000008400000000000001040",
	} {
		tk.MustQuery("SELECT HEX(ST_AsBinary(ST_GeomFromText('" + wkt + "')))").Check(testkit.Rows(want))
	}
	tk.MustQuery("SELECT HEX(ST_AsBinary(ST_GeometryFromText('POINT(1 2)', 4326), 'axis-order=long-lat'))").Check(
		testkit.Rows("01010000000000000000000040000000000000F03F"))
	tk.MustQuery("SELECT ST_GeomFromText(NULL) IS NULL, ST_GeomFromText('POINT(1 2)', NULL) IS NULL, ST_GeometryFromText(NULL) IS NULL").Check(
		testkit.Rows("1 1 1"))

	for _, wkt := range []string{
		"POINT(1 2) x", "POINT(1 2),", "POINT(1,2)", "POINT(1)", "POINT EMPTY", "POINT Z EMPTY", "POINT Z (1 2)",
		"POINT(1 2-3)", "GEOMETRYCOLLECTION M(POINT(1 2 3))", "POINT()", "POINT(- 1 2)", "POINT(1_000 2)", "POINT(0x10 2)", "POINT(1e400 2)", "POINT(inf 2)",
		"POINT(nan 2)", "LINESTRING(0 0)", "LINESTRING EMPTY", "POLYGON((0 0,1 0,1 1,0 1))", "POLYGON((0 0,1 0,0 0))",
		"POLYGON EMPTY", "MULTIPOINT((1 2),3 4)", "MULTIPOINT EMPTY", "MULTIPOINT()", "MULTILINESTRING((0 0))",
		"GEOMETRYCOLLECTION(POINT EMPTY)", "GEOMETRYCOLLECTION(POINT(1 2),)", "GEOMCOLLECTION(POINT(1 2))",
		"GEOMETRYCOLLECTIONEMPTY", "GEOMETRYCOLLECTION(EMPTY)", "SRID=4326;POINT(1 2)", "", "POINT(1 2))",
	} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT ST_GeomFromText('%s')", wkt),
			sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromtext."})
	}
	requireSQLError(t, tk, "SELECT ST_GeometryFromText('x')",
		sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromtext."})

	lon200 := sqlError{errno.ErrLongitudeOutOfRange, "22S02",
		"Longitude 200.000000 is out of range in function st_geomfromtext. It must be within (-180.000000, 180.000000]."}
	invalid := sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromtext."}
	for wkt, want := range map[string]sqlError{
		// The first position out of range, longitude before latitude.
		"MULTIPOINT((10 200),(10 300))": lon200,
		"POINT(95 200)":                 lon200,
		// Malformed after a position out of range.
		"GEOMETRYCOLLECTION(POINT(10 200),LINESTRING(0 0))": invalid,
		"MULTIPOINT((10 200),(1 x))":                        invalid,
	} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT ST_GeomFromText('%s', 4326)", wkt), want)
	}
}

func TestGeometryWKB(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustQuery(`SELECT HEX(ST_AsBinary(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040))),
		HEX(ST_AsWKB(ST_GeomFromWKB(0x01020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F))),
		HEX(ST_AsBinary(ST_GeomFromWKB(0x0107000000020000000104000000010000000101000000000000000000F03F0000000000000040010700000000000000)))`).Check(testkit.Rows(
		"0101000000000000000000F03F0000000000000040 01020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F " +
			"0107000000020000000104000000010000000101000000000000000000F03F0000000000000040010700000000000000"))
	// Big-endian WKB is read, in each geometry of a collection too, and written back
	// little-endian.
	tk.MustQuery(`SELECT HEX(ST_AsBinary(ST_GeomFromWKB(0x00000000013FF00000000000004000000000000000))),
		HEX(ST_AsBinary(ST_GeomFromWKB(0x0000000002000000023FF0000000000000400000000000000040080000000000004010000000000000))),
		HEX(ST_AsBinary(ST_GeomFromWKB(0x01070000000100000000000000013FF00000000000004000000000000000)))`).Check(testkit.Rows(
		"0101000000000000000000F03F0000000000000040 010200000002000000000000000000F03F000000000000004000000000000008400000000000001040 " +
			"0107000000010000000101000000000000000000F03F0000000000000040"))
	// TiDB also reads a big-endian member of a MULTIPOINT, where MySQL raises ERROR 3037.
	tk.MustQuery("SELECT HEX(ST_AsBinary(ST_GeomFromWKB(0x01040000000100000000000000013FF00000000000004000000000000000)))").Check(
		testkit.Rows("0104000000010000000101000000000000000000F03F0000000000000040"))
	tk.MustQuery("SELECT HEX(ST_AsBinary(ST_GeometryFromWKB(ST_AsBinary(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040)))))").Check(
		testkit.Rows("0101000000000000000000F03F0000000000000040"))
	// TiDB only: Z and M, as ISO type codes (PostGIS 3.6.1's ST_AsBinary of POINT Z(1 2 3))
	// or EWKB flags, big-endian too, where MySQL 9.7.2 raises ERROR 3037. On 4326 X and Y
	// swap and Z stays.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_GeomFromWKB(0x01E9030000000000000000F03F00000000000000400000000000000840))),
		HEX(ST_AsEWKB(ST_GeomFromWKB(0x00400000013FF000000000000040000000000000004010000000000000))),
		HEX(ST_AsEWKB(ST_GeomFromWKB(0x01E9030000000000000000F03F00000000000000400000000000000840, 4326)))`).Check(testkit.Rows(
		"01010000A000000000000000000000F03F00000000000000400000000000000840 " +
			"010100006000000000000000000000F03F00000000000000400000000000001040 " +
			"01010000A0E61000000000000000000040000000000000F03F0000000000000840"))
	// TiDB only: ST_AsBinary writes Z and M as ISO codes; on 4326 X and Y swap and Z stays.
	tk.MustQuery(`SELECT HEX(ST_AsBinary(ST_GeomFromWKB(0x01E9030000000000000000F03F00000000000000400000000000000840))),
		HEX(ST_AsBinary(ST_GeomFromWKB(0x01D1070000000000000000F03F00000000000000400000000000001040, 4326))),
		HEX(ST_AsBinary(ST_GeomFromWKB(0x01D1070000000000000000F03F00000000000000400000000000001040, 4326), 'axis-order=long-lat'))`).Check(testkit.Rows(
		"01E9030000000000000000F03F00000000000000400000000000000840 " +
			"01D1070000000000000000F03F00000000000000400000000000001040 " +
			"01D10700000000000000000040000000000000F03F0000000000001040"))

	for _, wkb := range []string{
		"0x0101000000000000000000F03F00000000000000",           // a byte short
		"0x0101000000000000000000F03F000000000000004000",       // a byte long
		"0x0101000020E6100000000000000000F03F0000000000000040", // an EWKB SRID: ST_GeomFromEWKB takes it
		"0x010200000000000000",                                 // LINESTRING EMPTY
		"0x0102000000010000000000000000000000000000000000F03F",
		"0x0108000000030000000000000000000000000000000000000000000000000000F03F000000000000F03F00000000000000400000000000000000", // CIRCULARSTRING
		"0x0104000080010000000101000000000000000000F03F0000000000000040",                                                         // a 2D member of a Z MULTIPOINT
		"'abc'", "''",
	} {
		requireSQLError(t, tk, "SELECT ST_GeomFromWKB("+wkb+")",
			sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromwkb."})
	}
	// MySQL stores a NaN coordinate from WKB, which TiDB rejects as the basic design says.
	requireSQLError(t, tk, "SELECT ST_GeomFromWKB(0x0101000000000000000000F87F0000000000000040)", sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	// A geometry is not WKB, as in MySQL 8.4 and 9.7.
	requireSQLError(t, tk, "SELECT ST_GeomFromWKB(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040))",
		sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromwkb."})
	requireSQLError(t, tk, "SELECT ST_GeometryFromWKB('x')",
		sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromwkb."})
	requireSQLError(t, tk, "SELECT ST_AsBinary(0x01)", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_aswkb."})
	requireSQLError(t, tk, "SELECT ST_AsWKT(0x01)", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_astext."})
	// Bytes are read as a geometry column takes them: a 1-point linestring and a 3-point ring
	// are refused, which MySQL 9.7.2's ST_AsBinary and ST_AsText return.
	for _, b := range []string{
		"0x000000000102000000010000000000000000000000000000000000F03F",
		"0x000000000103000000010000000300000000000000000000000000000000000000000000000000F03F000000000000F03F00000000000000000000000000000000",
	} {
		for call, fn := range map[string]string{"ST_AsBinary": "st_aswkb", "ST_AsWKB": "st_aswkb", "ST_AsEWKB": "st_asewkb", "ST_AsText": "st_astext", "ST_AsWKT": "st_astext", "ST_AsEWKT": "st_asewkt"} {
			requireSQLError(t, tk, "SELECT "+call+"("+b+")", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function " + fn + "."})
		}
	}

	// 13 bytes or more with a root not little-endian are ERROR 3055, as in MySQL 9.7.2.
	wrongEndianess := sqlError{errno.ErrGISDataWrongEndianess, "HY000", "Geometry byte string must be little endian."}
	for _, b := range []string{
		"0x0000000000000000013FF00000000000004000000000000000", // POINT(1 2), big-endian
		"0xE6100000000000000140000000000000003FF0000000000000", // POINT(1 2) at 4326, big-endian
		"0x00000000000000000700000000",                         // GEOMETRYCOLLECTION EMPTY, big-endian
		"0x00000000000000000200000001" + "3FF00000000000004000000000000000",
		"0x0000000002010000000000000000000000000000000000F03F", // byte order 2
		"'abcdefghijklmnopqrstuvwxy'",
		"0x0000000000200000013FF00000000000004000000000000000",
	} {
		for _, call := range []string{"ST_AsText(%s)", "ST_AsWKT(%s, 'axis-order=long-lat')", "ST_AsBinary(%s)", "ST_AsWKB(%s)", "ST_AsEWKB(%s)", "ST_AsEWKT(%s)"} {
			requireSQLError(t, tk, "SELECT "+fmt.Sprintf(call, b), wrongEndianess)
		}
	}
	// Shorter bytes are ERROR 3037, as in MySQL.
	for _, b := range []string{"0x0000000000", "0x000000000000000001000000"} {
		requireSQLError(t, tk, "SELECT ST_AsBinary("+b+")", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_aswkb."})
	}

	// TiDB only: Z and M from EWKB go into WKB; an empty geometry other than
	// GEOMETRYCOLLECTION EMPTY does not, as MySQL has no other.
	tk.MustQuery("SELECT HEX(ST_AsBinary(ST_GeomFromEWKB(0x01010000A0110F0000000000000000F03F00000000000000400000000000000840), 'axis-order=long-lat'))").Check(
		testkit.Rows("01E9030000000000000000F03F00000000000000400000000000000840"))
	requireSQLError(t, tk, "SELECT ST_AsBinary(ST_GeomFromEWKB(0x01020000200000000000000000))", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_aswkb."})
	tk.MustQuery(`SELECT ST_GeomFromWKB(NULL) IS NULL, ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, NULL) IS NULL,
		ST_GeometryFromWKB(NULL) IS NULL, ST_AsBinary(NULL) IS NULL, ST_AsWKB(NULL, 'x=1') IS NULL`).Check(testkit.Rows("1 1 1 1 1"))
}

// TestGeometryWKBAxisOrderAndSRID: on 4326, WKB is latitude first unless axis-order is
// long-lat; the stored value is longitude first.
func TestGeometryWKBAxisOrderAndSRID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	const p12 = "0x0101000000000000000000F03F0000000000000040"
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_GeomFromWKB(` + p12 + `, 4326))), HEX(ST_AsEWKB(ST_GeomFromWKB(` + p12 + `, 4326, 'axis-order=long-lat'))),
		HEX(ST_AsEWKB(ST_GeomFromWKB(` + p12 + `, 4326, 'axis-order=lat-long'))), HEX(ST_AsEWKB(ST_GeomFromWKB(` + p12 + `, 0, 'axis-order=long-lat')))`).Check(testkit.Rows(
		"0101000020E61000000000000000000040000000000000F03F 0101000020E6100000000000000000F03F0000000000000040 " +
			"0101000020E61000000000000000000040000000000000F03F 010100002000000000000000000000F03F0000000000000040"))
	tk.MustQuery(`SELECT HEX(ST_AsBinary(ST_GeomFromWKB(` + p12 + `, 4326))), HEX(ST_AsBinary(ST_GeomFromWKB(` + p12 + `, 4326), 'axis-order=long-lat')),
		HEX(ST_AsBinary(ST_GeomFromWKB(` + p12 + `, 4326, 'axis-order=long-lat')))`).Check(testkit.Rows(
		"0101000000000000000000F03F0000000000000040 01010000000000000000000040000000000000F03F 01010000000000000000000040000000000000F03F"))

	for sql, want := range map[string]sqlError{
		"SELECT ST_GeomFromWKB(0x0101000000000000000000F03F0000000000A06640, 4326)": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 181.000000 is out of range in function st_geomfromwkb. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromWKB(0x01010000000000000000C056400000000000000000, 4326)": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 91.000000 is out of range in function st_geomfromwkb. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromWKB(0x01010000000000000000A066400000000000C05640, 4326, 'axis-order=long-lat')": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 181.000000 is out of range in function st_geomfromwkb. It must be within (-180.000000, 180.000000]."},
		// Every ring of a polygon is checked, in order, at any depth.
		"SELECT ST_GeomFromWKB(0x01070000000100000001060000000100000001030000000200000005000000000000000000000000000000000000000000000000000000000000000000244000000000000024400000000000002440000000000000244000000000000000000000000000000000000000000000000004000000000000000000F03F000000000000F03F000000000000F03F00000000000000400000000000C057400000000000000040000000000000F03F000000000000F03F, 4326)": {
			errno.ErrLatitudeOutOfRange, "22S03", "Latitude 95.000000 is out of range in function st_geomfromwkb. It must be within [-90.000000, 90.000000]."},
		// The first position out of range, longitude before latitude.
		"SELECT ST_GeomFromWKB(0x010400000002000000010100000000000000000024400000000000006940010100000000000000000024400000000000C07240, 4326)": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 200.000000 is out of range in function st_geomfromwkb. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromWKB(0x01010000000000000000C057400000000000006940, 4326)": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 200.000000 is out of range in function st_geomfromwkb. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromWKB(0x01040000000200000001010000000000000000002440000000000000694001010000000000000000C057400000000000002440, 4326)": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 200.000000 is out of range in function st_geomfromwkb. It must be within (-180.000000, 180.000000]."},
		// Malformed after a position out of range.
		"SELECT ST_GeomFromWKB(0x0107000000020000000101000000000000000000244000000000000069400102000000010000000000000000000000000000000000000000, 4326)": {
			errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromwkb."},
		"SELECT ST_GeomFromWKB(" + p12 + ", -1)":         {errno.ErrDataOutOfRange, "22003", "SRID value is out of range in 'st_geomfromwkb'"},
		"SELECT ST_GeomFromWKB(" + p12 + ", 4294967296)": {errno.ErrDataOutOfRange, "22003", "SRID value is out of range in 'st_geomfromwkb'"},
		// MySQL has 3857 in its catalog, TiDB only 0 and 4326.
		"SELECT ST_GeomFromWKB(" + p12 + ", 3857)": {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 3857."},
		// MySQL checks the SRID before the WKB and the options.
		"SELECT ST_GeomFromWKB(0x01, 12345, 'axis-order=x')": {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		"SELECT ST_GeomFromWKB(" + p12 + ", 12345, 'axis-order=long-lat,foo=bar')": {
			errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		"SELECT ST_GeomFromWKB(" + p12 + ", 12345, 'axis-order=long-lat,axis-order=lat-long')": {
			errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		// TiDB only, as the basic design says: an SRID outside the catalog goes through WKB
		// only under long-lat.
		"SELECT ST_AsBinary(0x39300000010100000000000000000069C0000000000000F03F)": {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
	} {
		requireSQLError(t, tk, sql, want)
	}
	// TiDB only: under long-lat no axis order has to be applied, so an SRID outside the
	// catalog is accepted, in and out, and its coordinates are not range-checked.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000006940, 12345, 'axis-order=long-lat'))),
		HEX(ST_AsBinary(0x39300000010100000000000000000069C0000000000000F03F, 'axis-order=long-lat'))`).Check(testkit.Rows(
		"010100002039300000000000000000F03F0000000000006940 010100000000000000000069C0000000000000F03F"))
}

func TestGeometryAxisOrderAndSRID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// WKT and WKB are latitude first on 4326 unless axis-order says long-lat; it has no
	// effect at SRID 0.
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(1 2)', 4326)), ST_AsText(ST_GeomFromText('POINT(1 2)', 4326), 'axis-order=long-lat'),
		ST_AsText(ST_GeomFromText('POINT(1 2)', 4326), 'axis-order=lat-long'), ST_AsText(ST_GeomFromText('POINT(1 2)', 4326), 'axis-order=srid-defined')`).Check(
		testkit.Rows("POINT(1 2) POINT(2 1) POINT(1 2) POINT(1 2)"))
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(1 2)', 4326, 'axis-order=long-lat')), ST_AsText(ST_GeomFromText('POINT(1 2)', 4326, ' AXIS-ORDER = LAT-LONG ')),
		ST_AsText(ST_GeomFromText('POINT(1 2)', 4326, '')), ST_AsText(ST_GeomFromText('POINT(1 2)', 0, 'axis-order=long-lat')),
		ST_AsText(ST_GeomFromText('POINT(1 2)'), 'axis-order=long-lat')`).Check(testkit.Rows("POINT(2 1) POINT(1 2) POINT(1 2) POINT(1 2) POINT(1 2)"))
	tk.MustQuery(`SELECT HEX(ST_AsBinary(ST_GeomFromText('POINT(1 2)', 4326))), HEX(ST_AsBinary(ST_GeomFromText('POINT(1 2)', 4326), 'axis-order=long-lat')),
		HEX(ST_AsBinary(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326, 'axis-order=long-lat')))`).Check(testkit.Rows(
		"0101000000000000000000F03F0000000000000040 01010000000000000000000040000000000000F03F 01010000000000000000000040000000000000F03F"))
	// The stored value is longitude first, as MySQL's binary format is.
	tk.MustQuery("SELECT HEX(ST_AsEWKB(ST_GeomFromText('POINT(1 2)', 4326)))").Check(testkit.Rows("0101000020E61000000000000000000040000000000000F03F"))
	// The bounds are inclusive, and the SRID argument is an integer however it is given.
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(90 180)', 4326)), ST_AsText(ST_GeomFromText('POINT(-90 -180)', 4326)),
		ST_AsText(ST_GeomFromText('POINT(1 2)', '4326')), ST_AsText(ST_GeomFromText('POINT(1 2)', 4326.4))`).Check(testkit.Rows(
		"POINT(90 180) POINT(-90 -180) POINT(1 2) POINT(1 2)"))

	// Out of range on 4326: the first point out of range, its longitude before its latitude.
	for sql, want := range map[string]sqlError{
		"SELECT ST_GeomFromText('POINT(1 181)', 4326)": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 181.000000 is out of range in function st_geomfromtext. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromText('POINT(91 181)', 4326)": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 181.000000 is out of range in function st_geomfromtext. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromText('POINT(91 2)', 4326)": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 91.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('LINESTRING(0 0, 95 0, 91 0)', 4326)": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 95.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('POINT(181 91)', 4326, 'axis-order=long-lat')": {errno.ErrLongitudeOutOfRange, "22S02",
			"Longitude 181.000000 is out of range in function st_geomfromtext. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('POINT(91 0)')), 4326)": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 91.000000 is out of range in function st_geomfromwkb. It must be within [-90.000000, 90.000000]."},
		// Every ring of a polygon is checked, in order, at any depth.
		"SELECT ST_GeomFromText('POLYGON((0 0,0 10,10 10,10 0,0 0),(1 1,1 2,95 2,1 1))', 4326)": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 95.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('POLYGON((0 0,0 10,10 10,10 0,0 0),(1 1,1 2,2 95,1 1))', 4326, 'axis-order=long-lat')": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 95.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('POLYGON((0 0,0 10,95 10,10 0,0 0),(1 1,1 200,2 2,1 1))', 4326)": {errno.ErrLatitudeOutOfRange, "22S03",
			"Latitude 95.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('MULTIPOLYGON(((0 0,0 10,10 10,10 0,0 0)),((20 20,20 30,30 30,30 20,20 20),(21 21,21 22,-95 22,21 21)))', 4326)": {
			errno.ErrLatitudeOutOfRange, "22S03", "Latitude -95.000000 is out of range in function st_geomfromtext. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('GEOMETRYCOLLECTION(POINT(1 1),GEOMETRYCOLLECTION(POLYGON((0 0,0 10,10 10,10 0,0 0),(1 1,1 200,2 2,1 1))))', 4326)": {
			errno.ErrLongitudeOutOfRange, "22S02", "Longitude 200.000000 is out of range in function st_geomfromtext. It must be within (-180.000000, 180.000000]."},
		"SELECT ST_GeomFromWKB(ST_AsBinary(ST_GeomFromText('GEOMETRYCOLLECTION(MULTIPOLYGON(((0 0,0 10,10 10,10 0,0 0),(1 1,1 2,95 2,1 1))))')), 4326)": {
			errno.ErrLatitudeOutOfRange, "22S03", "Latitude 95.000000 is out of range in function st_geomfromwkb. It must be within [-90.000000, 90.000000]."},
		// TiDB only: EWKB is longitude first.
		"SELECT ST_GeomFromEWKB(0x0103000020E610000002000000040000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000000004000000000000000000F03F000000000000F03F0000000000000040000000000000F03F00000000000000400000000000C05740000000000000F03F000000000000F03F)": {
			errno.ErrLatitudeOutOfRange, "22S03", "Latitude 95.000000 is out of range in function st_geomfromewkb. It must be within [-90.000000, 90.000000]."},
		"SELECT ST_GeomFromText('POINT(1 2)', -1)":                   {errno.ErrDataOutOfRange, "22003", "SRID value is out of range in 'st_geomfromtext'"},
		"SELECT ST_GeomFromText('POINT(1 2)', 4294967296)":           {errno.ErrDataOutOfRange, "22003", "SRID value is out of range in 'st_geomfromtext'"},
		"SELECT ST_GeomFromText('POINT(1 2)', 18446744073709551615)": {errno.ErrDataOutOfRange, "22003", "SRID value is out of range in 'st_geomfromtext'"},
		// MySQL has 3857 in its catalog, TiDB only 0 and 4326.
		"SELECT ST_GeomFromText('POINT(1 2)', 3857)": {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 3857."},
		// MySQL checks the SRID before the WKT and the options.
		"SELECT ST_GeomFromText('bad', 12345, 'axis-order=x')": {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		"SELECT ST_GeomFromWKB(0x01, 12345)":                   {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		"SELECT ST_GeomFromText('POINT(91 0)', 12345)":         {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		// TiDB only, as the basic design says: an SRID outside the catalog goes through WKT
		// and WKB only under long-lat, where MySQL writes it in stored order with a warning.
		"SELECT ST_AsText(0x39300000010100000000000000000069C0000000000000F03F)":   {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
		"SELECT ST_AsBinary(0x39300000010100000000000000000069C0000000000000F03F)": {errno.ErrSRSNotFound, "SR001", "There's no spatial reference system with SRID 12345."},
	} {
		requireSQLError(t, tk, sql, want)
	}
	// TiDB only: under long-lat no axis order has to be applied, so an SRID outside the
	// catalog is accepted, in and out, and its coordinates are not range-checked.
	tk.MustQuery(`SELECT ST_AsText(ST_GeomFromText('POINT(1 200)', 12345, 'axis-order=long-lat'), 'axis-order=long-lat'),
		HEX(ST_AsEWKB(ST_GeomFromText('POINT(1 200)', 12345, 'axis-order=long-lat'))),
		ST_AsText(0x39300000010100000000000000000069C0000000000000F03F, 'axis-order=long-lat')`).Check(testkit.Rows(
		"POINT(1 200) 010100002039300000000000000000F03F0000000000006940 POINT(-200 1)"))
}

func TestGeometryOptions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	pair := func(s string) sqlError {
		return sqlError{errno.ErrInvalidOptionKeyValuePair, "22023", "The string '" + s + "' is not a valid key = value pair in function st_geomfromwkb."}
	}
	for opts, want := range map[string]sqlError{
		"foo=bar":               {errno.ErrInvalidOptionKey, "22023", "Invalid option key 'foo' in function st_geomfromwkb."},
		"FOO=bar":               {errno.ErrInvalidOptionKey, "22023", "Invalid option key 'foo' in function st_geomfromwkb."},
		"axis order=long-lat":   {errno.ErrInvalidOptionKey, "22023", "Invalid option key 'axis order' in function st_geomfromwkb."},
		"axis-order=BAD":        {errno.ErrInvalidOptionValue, "22023", "Invalid value 'bad' for option 'axis-order' in function 'st_geomfromwkb'."},
		"axis-order = long lat": {errno.ErrInvalidOptionValue, "22023", "Invalid value 'long lat' for option 'axis-order' in function 'st_geomfromwkb'."},
		"axis-order":            pair("axis-order"),
		"a=,b":                  pair("a="),
		// MySQL misspells "function" here.
		"axis-order=long-lat,axis-order=lat-long": {errno.ErrDuplicateOptionKey, "22023", "Duplicate option key 'axis-order' in function 'st_geomfromwkb'."},
		// TiDB only: the first fault in reading order, where MySQL checks the keys sorted.
		"zeta=1,alpha=2":                  {errno.ErrInvalidOptionKey, "22023", "Invalid option key 'zeta' in function st_geomfromwkb."},
		"axis-order=bad,aa=1":             {errno.ErrInvalidOptionValue, "22023", "Invalid value 'bad' for option 'axis-order' in function 'st_geomfromwkb'."},
		"foo=1,axis-order=x,axis-order=y": {errno.ErrInvalidOptionKey, "22023", "Invalid option key 'foo' in function st_geomfromwkb."},
		// TiDB only: any other malformed string is 3560, where MySQL raises 3561 to 3563; an
		// empty item is reported as the whole string.
		"axis-order==long-lat": pair("axis-order==long-lat"),
		"a==b,,c":              pair("a==b"),
		",axis-order=long-lat": pair(",axis-order=long-lat"),
		"axis-order=long-lat,": pair("axis-order=long-lat,"),
		" =x":                  pair("=x"),
		"x= ":                  pair("x="),
	} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326, '%s')", opts), want)
	}
	requireSQLError(t, tk, "SELECT ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326, 5)", pair("5"))
	// A user string in the message is cut at 192 characters, as MySQL's %.192s cuts it.
	long, cut := strings.Repeat("a", 300), strings.Repeat("a", 192)
	for opts, want := range map[string]sqlError{
		long + "=1":          {errno.ErrInvalidOptionKey, "22023", "Invalid option key '" + cut + "' in function st_geomfromwkb."},
		"axis-order=" + long: {errno.ErrInvalidOptionValue, "22023", "Invalid value '" + cut + "' for option 'axis-order' in function 'st_geomfromwkb'."},
		long:                 pair(cut),
	} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326, '%s')", opts), want)
	}
	// Both spellings of a function share one name; MySQL names ST_GeometryFromText and
	// ST_GeometryFromWKB themselves.
	for sql, fn := range map[string]string{
		"SELECT ST_GeometryFromText('POINT(1 2)', 4326, 'axis-order=bad')":                                   "st_geomfromtext",
		"SELECT ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326, 'axis-order=bad')":        "st_geomfromwkb",
		"SELECT ST_GeometryFromWKB(0x0101000000000000000000F03F0000000000000040, 4326, 'axis-order=bad')":    "st_geomfromwkb",
		"SELECT ST_AsText(ST_GeomFromText('POINT(1 2)'), 'axis-order=bad')":                                  "st_astext",
		"SELECT ST_AsWKT(ST_GeomFromText('POINT(1 2)'), 'axis-order=bad')":                                   "st_astext",
		"SELECT ST_AsBinary(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040), 'axis-order=bad')": "st_aswkb",
		"SELECT ST_AsWKB(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040), 'axis-order=bad')":    "st_aswkb",
	} {
		requireSQLError(t, tk, sql, sqlError{errno.ErrInvalidOptionValue, "22023", "Invalid value 'bad' for option 'axis-order' in function '" + fn + "'."})
	}
	// ST_AsText and ST_AsBinary read the geometry before their options.
	requireSQLError(t, tk, "SELECT ST_AsText(0x01, 'x=1')", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_astext."})
	requireSQLError(t, tk, "SELECT ST_AsBinary(0x01, 'x=1')", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_aswkb."})
}

func TestGeometryEWKB(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// TiDB-only functions, not in MySQL: canonical EWKB round-trips byte for byte.
	for _, ewkb := range []string{
		"0101000020E61000000000000000000040000000000000F03F",                                 // POINT(1 2) at 4326
		"01010000A0110F0000000000000000F03F00000000000000400000000000000840",                 // POINT Z at 3857
		"0101000060E6100000000000000000F03F00000000000000400000000000000840",                 // POINT M at 4326
		"01010000E0E6100000000000000000F03F000000000000004000000000000008400000000000001040", // POINT ZM at 4326
		"01020000200000000000000000",                                                         // LINESTRING EMPTY
		"0101000020E6100000000000000000F87F000000000000F87F",                                 // POINT EMPTY
	} {
		tk.MustQuery("SELECT HEX(ST_AsEWKB(ST_GeomFromEWKB(0x" + ewkb + ")))").Check(testkit.Rows(ewkb))
	}
	// ST_AsEWKB emits canonical little-endian EWKB even when the input
	// is big-endian or omits the SRID.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_GeomFromEWKB(0x00A000000100000F113FF000000000000040000000000000004008000000000000))),
		HEX(ST_AsEWKB(ST_GeomFromEWKB(0x0101000000000000000000F03F0000000000000040)))`).Check(testkit.Rows(
		"01010000A0110F0000000000000000F03F00000000000000400000000000000840 010100002000000000000000000000F03F0000000000000040"))
	// ST_AsEWKB also takes a bare value.
	tk.MustQuery("SELECT HEX(ST_AsEWKB(0xE610000001010000000000000000000040000000000000F03F))").Check(
		testkit.Rows("0101000020E61000000000000000000040000000000000F03F"))

	// Z and M go into WKT; an empty geometry other than GEOMETRYCOLLECTION EMPTY does not:
	// MySQL has no other.
	tk.MustQuery("SELECT ST_AsText(ST_GeomFromEWKB(0x01010000A0110F0000000000000000F03F00000000000000400000000000000840), 'axis-order=long-lat')").Check(
		testkit.Rows("POINT Z (1 2 3)"))
	requireSQLError(t, tk, "SELECT ST_AsText(ST_GeomFromEWKB(0x01020000200000000000000000))", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_astext."})
	for _, ewkb := range []string{
		"0x01",
		"0x0101000020E6100000000000000000F03F00000000000000",   // a byte short
		"0x0102000000010000000000000000000000000000000000F03F", // a linestring of one point
		// A ring of three points, (0 0), (1 0) and (0 0).
		"0x01030000000100000003000000" + "00000000000000000000000000000000" +
			"000000000000F03F0000000000000000" + "00000000000000000000000000000000",
	} {
		requireSQLError(t, tk, "SELECT ST_GeomFromEWKB("+ewkb+")", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromewkb."})
	}
	// A geometry is not EWKB.
	tk.MustExec("CREATE TABLE g (g GEOMETRY)")
	tk.MustExec("INSERT INTO g VALUES (0x000000000101000000000000000000F03F0000000000000040)")
	requireSQLError(t, tk, "SELECT ST_GeomFromEWKB(g) FROM g", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromewkb."})
	// Rings must close byte for byte: a stored ring closed by -0, or open, is written but not read back.
	ring := "0103000000010000000400000000000000000000000000000000000000000000000000F03F00000000000000000000000000000000000000000000F03F"
	tk.MustExec("CREATE TABLE r (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec("INSERT INTO r VALUES (1, 0x00000000" + ring + "00000000000000800000000000000000), (2, 0x00000000" + ring + "00000000000000000000000000000040)")
	tk.MustQuery("SELECT id, LENGTH(ST_AsEWKB(g)) FROM r ORDER BY id").Check(testkit.Rows("1 81", "2 81"))
	for _, id := range []string{"1", "2"} {
		requireSQLError(t, tk, "SELECT ST_GeomFromEWKB(ST_AsEWKB(g)) FROM r WHERE id = "+id, sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	}
	requireSQLError(t, tk, "SELECT ST_AsEWKB(0x01)", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_asewkb."})
	requireSQLError(t, tk, "SELECT ST_AsEWKB(0x0000000000000000013FF00000000000004000000000000000)",
		sqlError{errno.ErrGISDataWrongEndianess, "HY000", "Geometry byte string must be little endian."})
	tk.MustQuery("SELECT ST_AsEWKB(NULL) IS NULL, ST_GeomFromEWKB(NULL) IS NULL, ST_AsEWKB(g) IS NULL FROM g").Check(testkit.Rows("1 1 0"))
	// Latitude 100 at 4326.
	requireSQLError(t, tk, "SELECT ST_GeomFromEWKB(0x0101000020E610000000000000000000000000000000005940)", sqlError{errno.ErrLatitudeOutOfRange, "22S03",
		"Latitude 100.000000 is out of range in function st_geomfromewkb. It must be within [-90.000000, 90.000000]."})
}

func TestGeometryEWKT(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// TiDB-only functions, not in MySQL: PostGIS's EWKT, longitude first.
	tk.MustQuery("SELECT HEX(ST_GeomFromEWKT('SRID=4326;POINT(1 2)')), ST_AsText(ST_GeomFromEWKT('SRID=4326;POINT(1 2)'))").Check(
		testkit.Rows("E61000000101000000000000000000F03F0000000000000040 POINT(2 1)"))
	for _, c := range []struct{ in, out string }{
		{"SRID=4326;POINT(1 2)", "SRID=4326;POINT(1 2)"},
		{"POINT Z (1 2 3)", "POINT(1 2 3)"},
		{"srid=3857;LINESTRING M (1 2 3,4 5 6)", "SRID=3857;LINESTRINGM(1 2 3,4 5 6)"},
		{"SRID=4326;MULTIPOINT((1 2),EMPTY)", "SRID=4326;MULTIPOINT(1 2,EMPTY)"},
		{"POLYGON EMPTY", "POLYGON EMPTY"},
		{"POINT Z EMPTY", "POINTZ EMPTY"},
		{"GEOMETRYCOLLECTION(POINT(1 2 3 4),LINESTRING ZM EMPTY)", "GEOMETRYCOLLECTIONZM(POINTZM(1 2 3 4),LINESTRINGZM EMPTY)"},
		{"SRID=12345;POINT(500 100)", "SRID=12345;POINT(500 100)"},
	} {
		tk.MustQuery("SELECT ST_AsEWKT(ST_GeomFromEWKT('" + c.in + "'))").Check(testkit.Rows(c.out))
	}
	// The same value as through EWKB.
	for _, ewkb := range []string{
		"0101000020E61000000000000000000040000000000000F03F",
		"01010000A0110F0000000000000000F03F00000000000000400000000000000840",
		"01010000E0E6100000000000000000F03F000000000000004000000000000008400000000000001040",
		"01020000200000000000000000",
		"0101000020E6100000000000000000F87F000000000000F87F",
	} {
		tk.MustQuery("SELECT HEX(ST_GeomFromEWKT(ST_AsEWKT(ST_GeomFromEWKB(0x" + ewkb + ")))) = HEX(ST_GeomFromEWKB(0x" + ewkb + "))").Check(testkit.Rows("1"))
	}
	// ST_AsEWKT also takes a bare value.
	tk.MustQuery("SELECT ST_AsEWKT(0xE610000001010000000000000000000040000000000000F03F)").Check(testkit.Rows("SRID=4326;POINT(2 1)"))

	// Without SRID=n; the SRID is 0, MySQL's Cartesian plane.
	tk.MustExec("CREATE TABLE p (p POINT SRID 4326)")
	tk.MustGetErrCode("INSERT INTO p VALUES (ST_GeomFromEWKT('POINT(1 2)'))", errno.ErrWrongSRIDForColumn)
	tk.MustExec("INSERT INTO p VALUES (ST_GeomFromEWKT('SRID=4326;POINT(1 2)'))")
	tk.MustQuery("SELECT ST_AsEWKT(p), ST_AsText(p) FROM p").Check(testkit.Rows("SRID=4326;POINT(1 2) POINT(2 1)"))

	for _, ewkt := range []string{"", "POINT(1 2", "SRID=-1;POINT(1 2)", "SRID=4326POINT(1 2)", "LINESTRING(0 0)", "CIRCULARSTRING(0 0,1 1,2 0)"} {
		requireSQLError(t, tk, "SELECT ST_GeomFromEWKT('"+ewkt+"')", sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	}
	requireSQLError(t, tk, "SELECT ST_GeomFromEWKT(p) FROM p", sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	requireSQLError(t, tk, "SELECT ST_GeomFromEWKT('SRID=4326;POINT(0 100)')", sqlError{code: errno.ErrLatitudeOutOfRange, state: "22S03"})
	requireSQLError(t, tk, "SELECT ST_AsEWKT(0x01)", sqlError{code: errno.ErrGISInvalidData, state: "22023"})
}

// TestGeometryZMRoundTrip: Z and M come back byte for byte through WKT and WKB, on SRID 0 and
// 4326, with each axis order.
func TestGeometryZMRoundTrip(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE z (id INT PRIMARY KEY, s INT, g GEOMETRY)")
	values := []string{
		"POINT Z (10 20 -3.5)", "POINT M (10 20 1e20)", "POINT ZM (-10 20 0.1 -0)",
		"LINESTRING Z (1 2 3,4 5 6)", "POLYGON M ((0 0 1,0 10 2,10 10 3,0 0 4))",
		"MULTIPOINT ZM ((1 2 3 4),(5 6 7 8))", "MULTILINESTRING M ((1 2 3,4 5 6),(7 8 9,1 1 1))",
		"MULTIPOLYGON Z (((0 0 1,0 1 2,1 1 3,0 0 4)),((5 5 0,5 6 0,6 6 0,5 5 9)))",
		"GEOMETRYCOLLECTION ZM (POINT ZM (1 2 3 4),GEOMETRYCOLLECTION ZM EMPTY)", "GEOMETRYCOLLECTION Z EMPTY",
	}
	id := 0
	for _, wkt := range values {
		for _, srid := range []int{0, 4326} {
			id++
			tk.MustExec(fmt.Sprintf("INSERT INTO z VALUES (%d, %d, ST_GeomFromText('%s', %d, 'axis-order=long-lat'))", id, srid, wkt, srid))
		}
	}
	for _, opt := range []string{"", ", 'axis-order=srid-defined'", ", 'axis-order=lat-long'", ", 'axis-order=long-lat'"} {
		tk.MustQuery(fmt.Sprintf(`SELECT COUNT(*) FROM z WHERE
			HEX(g) = HEX(ST_GeomFromText(ST_AsText(g%[1]s), s%[1]s)) AND
			HEX(g) = HEX(ST_GeomFromWKB(ST_AsBinary(g%[1]s), s%[1]s))`, opt)).Check(testkit.Rows(fmt.Sprint(id)))
	}
	tk.MustQuery("SELECT ST_AsText(g), ST_AsText(g, 'axis-order=long-lat') FROM z WHERE id = 12").Check(
		testkit.Rows("MULTIPOINT ZM ((2 1 3 4),(6 5 7 8)) MULTIPOINT ZM ((1 2 3 4),(5 6 7 8))"))
}

func TestGeometryIONull(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	const wkb = "0x0101000000000000000000F03F0000000000000040"
	const g = "ST_GeomFromText('POINT(1 2)')"
	for _, e := range []string{
		"ST_GeomFromText(NULL)", "ST_GeomFromText('POINT(1 2)', NULL)", "ST_GeomFromText('POINT(1 2)', 0, NULL)",
		"ST_GeomFromText(NULL, -1)", "ST_GeomFromText('bad', NULL)", "ST_GeomFromText('bad', 0, NULL)", "ST_GeomFromText(NULL, 12345)",
		"ST_GeometryFromText(NULL)", "ST_GeomFromWKB(NULL)", "ST_GeomFromWKB(" + wkb + ", NULL)", "ST_GeomFromWKB(" + wkb + ", 0, NULL)",
		"ST_GeometryFromWKB(NULL)", "ST_AsText(NULL)", "ST_AsText(" + g + ", NULL)", "ST_AsText(NULL, 'x=1')", "ST_AsWKT(NULL)",
		"ST_AsBinary(NULL)", "ST_AsBinary(" + g + ", NULL)", "ST_AsWKB(NULL)", "ST_AsEWKB(NULL)", "ST_GeomFromEWKB(NULL)",
		"ST_AsEWKT(NULL)", "ST_GeomFromEWKT(NULL)",
	} {
		tk.MustQuery("SELECT " + e + " IS NULL").Check(testkit.Rows("1"))
	}
	// A geometry column holding NULL, and a prepared-statement parameter.
	tk.MustExec("CREATE TABLE t (g GEOMETRY)")
	tk.MustExec("INSERT INTO t VALUES (NULL)")
	tk.MustQuery("SELECT ST_AsText(g) IS NULL, ST_AsEWKB(g) IS NULL, ST_GeomFromWKB(g) IS NULL, ST_GeomFromEWKB(g) IS NULL, ST_AsEWKT(g) IS NULL FROM t").Check(
		testkit.Rows("1 1 1 1 1"))
	tk.MustExec("PREPARE s FROM 'SELECT ST_AsText(ST_GeomFromText(?, ?)) IS NULL'")
	tk.MustExec("SET @w = 'POINT(1 2)', @srid = NULL")
	tk.MustQuery("EXECUTE s USING @w, @srid").Check(testkit.Rows("1"))
}

// storedHex returns sql's rows in upper-case hex, NULL as <nil>, a geometry column in its
// stored format.
func storedHex(tk *testkit.TestKit, sql string) []string {
	rows := tk.MustQuery(sql).Rows()
	out := make([]string, 0, len(rows))
	for _, row := range rows {
		cells := make([]string, 0, len(row))
		for _, c := range row {
			s := c.(string)
			if s != "<nil>" {
				s = strings.ToUpper(hex.EncodeToString([]byte(s)))
			}
			cells = append(cells, s)
		}
		out = append(out, strings.Join(cells, " "))
	}
	return out
}

// TestGeometryBarePath: a function's geometry is stored as MySQL's bytes for it would be, and a
// bare SELECT returns those bytes.
func TestGeometryBarePath(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE f (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec("CREATE TABLE b LIKE f")
	// Each function call, and MySQL's HEX() of it, which is what a bare SELECT returns.
	cases := []struct{ call, mysql string }{
		{"ST_GeomFromText('POINT(1 2)', 4326)", "E610000001010000000000000000000040000000000000F03F"},
		{"ST_GeomFromText('LINESTRING(0 0,1 1)')", "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"},
		{"ST_GeomFromText('POLYGON((0 0,0 1,1 1,0 0))', 4326)", "E61000000103000000010000000400000000000000000000000000000000000000000000000000F03F0000000000000000000000000000F03F000000000000F03F00000000000000000000000000000000"},
		{"ST_GeomFromText('GEOMETRYCOLLECTION EMPTY')", "00000000010700000000000000"},
		{"ST_GeomFromText('MULTIPOINT((1 2),(3 4))', 4326)", "E610000001040000000200000001010000000000000000000040000000000000F03F010100000000000000000010400000000000000840"},
		{"ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326)", "E610000001010000000000000000000040000000000000F03F"},
	}
	for i, c := range cases {
		tk.MustExec(fmt.Sprintf("INSERT INTO f VALUES (%d, %s)", i, c.call))
		tk.MustExec(fmt.Sprintf("INSERT INTO b VALUES (%d, 0x%s)", i, c.mysql))
	}
	stored := storedHex(tk, "SELECT g FROM f ORDER BY id")
	require.Equal(t, storedHex(tk, "SELECT g FROM b ORDER BY id"), stored)
	for i, c := range cases {
		b, err := hex.DecodeString(stored[i])
		require.NoError(t, err)
		mysqlBytes, err := geocodec.StoredToBare(b)
		require.NoError(t, err)
		require.Equal(t, c.mysql, strings.ToUpper(hex.EncodeToString(mysqlBytes)), c.call)
	}
	tk.MustQuery("SELECT COUNT(*) FROM f JOIN b ON f.id = b.id AND ST_AsText(f.g) = ST_AsText(b.g) AND ST_AsBinary(f.g) = ST_AsBinary(b.g)").Check(testkit.Rows("6"))

	// A function's result is checked against the column like any value typed GEOMETRY.
	tk.MustExec("CREATE TABLE p (p POINT SRID 4326)")
	tk.MustExec("INSERT INTO p VALUES (ST_GeomFromText('POINT(1 2)', 4326)), (ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040, 4326))")
	tk.MustGetErrCode("INSERT INTO p VALUES (ST_GeomFromText('POINT(1 2)'))", errno.ErrWrongSRIDForColumn)
	tk.MustGetErrCode("INSERT INTO p VALUES (ST_GeomFromText('LINESTRING(1 2,3 4)', 4326))", errno.ErrCantCreateGeometryObject)
	tk.MustQuery("SELECT ST_AsText(p) FROM p").Check(testkit.Rows("POINT(1 2)", "POINT(1 2)"))
}

// TestGeometryAsBytes: the I/O functions read a geometry that has become bytes, as MySQL 9.7.2
// does.
func TestGeometryAsBytes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, p POINT, l LINESTRING, g GEOMETRY)")
	tk.MustExec("INSERT INTO t VALUES (1, ST_GeomFromText('POINT(1 2)'), ST_GeomFromText('LINESTRING(0 0,1 1)'), ST_GeomFromText('POINT(30 50)', 4326))")

	tk.MustQuery(`SELECT ST_AsText(UNHEX(HEX(g))), ST_AsText(CAST(g AS BINARY)), HEX(ST_AsBinary(CAST(g AS BINARY))),
		ST_AsText(CONCAT(g)), ST_AsText(SUBSTRING(g, 1)) FROM t`).Check(testkit.Rows(
		"POINT(30 50) POINT(30 50) 01010000000000000000003E400000000000004940 POINT(30 50) POINT(30 50)"))
	tk.MustExec("CREATE TABLE b (id INT PRIMARY KEY, x BLOB)")
	tk.MustExec("INSERT INTO b SELECT id, g FROM t")
	tk.MustQuery("SELECT ST_AsText(x), LENGTH(x), HEX(ST_AsEWKB(x)) FROM b").Check(testkit.Rows("POINT(30 50) 25 0101000020E610000000000000000049400000000000003E40"))
	tk.MustQuery("SELECT ST_AsText(x) FROM (SELECT CAST(p AS BINARY) AS x FROM t) d").Check(testkit.Rows("POINT(1 2)"))
	// Bytes that are no bare value: 3037, or 3055 for 13 bytes or more whose root is not
	// little-endian, such as a stored value.
	requireSQLError(t, tk, "SELECT ST_AsText(0x01010100002000000000)", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_astext."})
	requireSQLError(t, tk, "SELECT ST_AsText(0x01000000000101000000000000000000F03F0000000000000040)",
		sqlError{errno.ErrGISDataWrongEndianess, "HY000", "Geometry byte string must be little endian."})

	// A control function mixing a geometry and a BLOB is typed BLOB and holds the bare value.
	tk.MustExec("CREATE TABLE m (id INT PRIMARY KEY, g GEOMETRY, b BLOB)")
	tk.MustExec("INSERT INTO m VALUES (1, ST_GeomFromText('POINT(1 2)', 4326), NULL), (2, NULL, 0x000000000101000000000000000000F03F0000000000000040), (3, NULL, NULL)")
	tk.MustQuery(`SELECT id, ST_AsText(COALESCE(g, b)), ST_AsText(IFNULL(g, b)), ST_AsText(IF(g IS NULL, b, g)),
		ST_AsText(CASE WHEN g IS NULL THEN b ELSE g END), ST_AsText(COALESCE(b, g)) FROM m ORDER BY id`).Check(testkit.Rows(
		"1 POINT(1 2) POINT(1 2) POINT(1 2) POINT(1 2) POINT(1 2)",
		"2 POINT(1 2) POINT(1 2) POINT(1 2) POINT(1 2) POINT(1 2)",
		"3 <nil> <nil> <nil> <nil> <nil>"))
	tk.MustQuery("SELECT ST_AsText(x) FROM (SELECT id, g AS x FROM m UNION ALL SELECT id + 10, b FROM m) u ORDER BY id").Check(testkit.Rows(
		"POINT(1 2)", "<nil>", "<nil>", "<nil>", "POINT(1 2)", "<nil>"))
	require.Equal(t, []string{"E610000001010000000000000000000040000000000000F03F", "000000000101000000000000000000F03F0000000000000040", "<nil>"},
		storedHex(tk, "SELECT COALESCE(g, b) FROM m ORDER BY id"))
	tk.MustQuery("SELECT ST_AsText(x) FROM (SELECT p AS x FROM t UNION SELECT l FROM t) u ORDER BY 1").Check(testkit.Rows("LINESTRING(0 0,1 1)", "POINT(1 2)"))
	tk.MustQuery("SELECT ST_AsText(x) FROM (SELECT p AS x FROM t UNION ALL SELECT g FROM t) u ORDER BY 1").Check(testkit.Rows("POINT(1 2)", "POINT(30 50)"))

	tk.MustExec("CREATE TABLE t2 (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec("SET @g = (SELECT p FROM t WHERE id = 1)")
	tk.MustExec("INSERT INTO t2 VALUES (1, @g)")
	tk.MustExec("SET @g = ST_GeomFromText('LINESTRING(7 8,9 10)', 4326)")
	tk.MustExec("INSERT INTO t2 VALUES (2, @g)")
	tk.MustQuery("SELECT id, ST_AsText(g), ST_AsText(@g), HEX(ST_AsBinary(@g)), CHARSET(@g) FROM t2 ORDER BY id").Check(testkit.Rows(
		"1 POINT(1 2) LINESTRING(7 8,9 10) 0102000000020000000000000000001C40000000000000204000000000000022400000000000002440 binary",
		"2 LINESTRING(7 8,9 10) LINESTRING(7 8,9 10) 0102000000020000000000000000001C40000000000000204000000000000022400000000000002440 binary"))
	tk.MustQuery("SELECT ST_AsText(@a := g), ST_AsText(@a) FROM t2 WHERE id = 2").Check(testkit.Rows("LINESTRING(7 8,9 10) LINESTRING(7 8,9 10)"))

	// Prepared statements, executed twice so that the second may come from the plan cache.
	tk.MustExec("PREPARE s FROM 'SELECT ST_AsText(ST_GeomFromText(?, ?)), ST_AsText(ST_GeomFromText(?, ?), ?)'")
	tk.MustExec("SET @w = 'POINT(1 2)', @srid = 4326, @o = 'axis-order=long-lat'")
	for range 2 {
		tk.MustQuery("EXECUTE s USING @w, @srid, @w, @srid, @o").Check(testkit.Rows("POINT(1 2) POINT(2 1)"))
	}
}

// TestGeometryParameters: a user variable holding a geometry works as an EXECUTE argument, as
// in MySQL 9.7.2.
func TestGeometryParameters(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec("INSERT INTO t VALUES (1, NULL)")
	tk.MustExec("SET @g = ST_GeomFromText('POINT(1 2)', 4326)")

	// Each runs twice, and the second comes from the plan cache; then without the cache.
	tk.MustExec(`PREPARE s FROM 'SELECT ST_AsText(?), ST_AsText(?, ''axis-order=long-lat''), HEX(ST_AsBinary(?)), HEX(ST_AsEWKB(?)), HEX(?) FROM t WHERE id = 1'`)
	want := testkit.Rows("POINT(1 2) POINT(2 1) 0101000000000000000000F03F0000000000000040 0101000020E61000000000000000000040000000000000F03F " +
		"E610000001010000000000000000000040000000000000F03F")
	for i := range 2 {
		tk.MustQuery("EXECUTE s USING @g, @g, @g, @g, @g").Check(want)
		tk.MustQuery("SELECT @@last_plan_from_cache").Check(testkit.Rows(fmt.Sprint(i)))
	}
	tk.MustExec("SET tidb_enable_prepared_plan_cache = 0")
	tk.MustQuery("EXECUTE s USING @g, @g, @g, @g, @g").Check(want)
	tk.MustExec("SET tidb_enable_prepared_plan_cache = 1")
	// MySQL's bytes in a variable are the same, and a NULL geometry is NULL.
	tk.MustExec("SET @b = 0xE610000001010000000000000000000040000000000000F03F")
	tk.MustQuery("EXECUTE s USING @b, @b, @b, @b, @g").Check(want)
	tk.MustExec("SET @n = ST_GeomFromText(NULL)")
	tk.MustQuery("EXECUTE s USING @n, @n, @n, @n, @n").Check(testkit.Rows("<nil> <nil> <nil> <nil> <nil>"))
	tk.MustQuery("EXECUTE s USING @g, @g, @g, @g, @g").Check(want)

	// The optimizer clones a condition it pushes into each side of a UNION or below an
	// outer join, and the parameter stays a geometry in the clone.
	tk.MustExec("CREATE TABLE c (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec("INSERT INTO c VALUES (1, ST_GeomFromText('POINT(1 2)', 4326)), (2, ST_GeomFromText('POINT(3 4)', 4326))")
	for sql, ids := range map[string][]string{
		"SELECT id FROM (SELECT id, g FROM c UNION ALL SELECT id, g FROM c) u WHERE ST_AsText(?) = ST_AsText(u.g)": {"1", "1"},
		"SELECT c1.id FROM c c1 LEFT JOIN c c2 ON c1.id = c2.id WHERE ST_AsText(?) = ST_AsText(c2.g)":              {"1"},
	} {
		tk.MustExec("PREPARE s FROM '" + sql + "'")
		for range 2 {
			tk.MustQuery("EXECUTE s USING @g").Check(testkit.Rows(ids...))
		}
		tk.MustQuery("SELECT @@last_plan_from_cache").Check(testkit.Rows("1"))
	}

	// The parameter is a VARBINARY holding the bare value, as in MySQL 9.7.2. It is stored as
	// it is, and is not WKB.
	tk.MustExec("PREPARE s FROM 'SELECT ?'")
	rs, err := tk.Exec("EXECUTE s USING @g")
	require.NoError(t, err)
	tp := rs.Fields()[0].Column.FieldType
	require.Equal(t, "var_string binary", types.TypeToStr(tp.GetType(), "")+" "+tp.GetCharset())
	require.NoError(t, rs.Close())
	require.Equal(t, []string{"E610000001010000000000000000000040000000000000F03F"}, storedHex(tk, "EXECUTE s USING @g"))
	tk.MustExec("PREPARE s FROM 'UPDATE t SET g = ? WHERE id = 1'")
	tk.MustExec("EXECUTE s USING @g")
	tk.MustQuery("SELECT ST_AsText(g), HEX(g) FROM t").Check(testkit.Rows("POINT(1 2) E610000001010000000000000000000040000000000000F03F"))
	tk.MustExec("PREPARE s FROM 'SELECT ST_GeomFromWKB(?)'")
	requireSQLError(t, tk, "EXECUTE s USING @g", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_geomfromwkb."})

	// On the binary protocol a parameter is bytes: the bare value works, and the stored
	// format, whose root reads as big-endian, is ERROR 3055, as in MySQL 9.7.2.
	bare, err := hex.DecodeString("E610000001010000000000000000000040000000000000F03F")
	require.NoError(t, err)
	tk.MustQuery("SELECT ST_AsText(?), HEX(ST_AsBinary(?)), HEX(ST_AsEWKB(?)) FROM t", bare, bare, bare).Check(testkit.Rows(
		"POINT(1 2) 0101000000000000000000F03F0000000000000040 0101000020E61000000000000000000040000000000000F03F"))
	tk.MustQuery("SELECT COUNT(*) FROM t WHERE g = ?", bare).Check(testkit.Rows("1"))
	stored := append([]byte{1}, bare...)
	for _, call := range []string{"ST_AsText(?)", "ST_AsBinary(?)", "ST_AsEWKB(?)"} {
		require.ErrorContains(t, tk.QueryToErr("SELECT "+call+" FROM t", stored), "[expression:3055]", call)
	}
}

// TestGeometryOrdering checks that ordering and numeric operations refuse a geometry (1210),
// and the rest use its bare value.
func TestGeometryOrdering(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY, h GEOMETRY, b BLOB)")
	tk.MustExec("INSERT INTO t VALUES (1, 0x000000000101000000000000000000F03F0000000000000040, 0x00000000010100000000000000000008400000000000001040, 0x01), " +
		"(2, 0xE6100000010100000000000000000018400000000000001440, " +
		"0x0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F, 0x02), (3, NULL, NULL, NULL)")
	const point11 = "ST_GeomFromEWKB(0x0101000000000000000000F03F000000000000F03F)"
	refused := func(exprs ...string) {
		for _, e := range exprs {
			requireSQLError(t, tk, "SELECT "+e+" FROM t", sqlError{code: errno.ErrWrongArguments, state: "HY000"})
		}
	}
	// TiDB names an operator by its symbol and a function as called; MySQL, its internal name.
	for sql, name := range map[string]string{"g < h": "<", "CEIL(g)": "ceil", "g BETWEEN h AND h": "BETWEEN"} {
		requireSQLError(t, tk, "SELECT "+sql+" FROM t", sqlError{errno.ErrWrongArguments, "HY000", "Incorrect arguments to " + name})
	}
	refused("g < h", "g < 1", "1 < g", "g < b", "g < (SELECT h FROM t WHERE id = 1)",
		point11+" < ST_GeomFromEWKB(0x0101000000000000000000F03F0000000000000040)")
	refused("g <= h")
	refused("g > h", "1 > g")
	refused("g >= h")
	refused("g BETWEEN h AND h", "g NOT BETWEEN h AND h", "1 BETWEEN g AND h", "b BETWEEN 0x00 AND g", "g BETWEEN 1 AND 2")
	refused("GREATEST(g, h)", "GREATEST(1, g)")
	refused("LEAST(g, h)")
	refused("g LIKE 'a'", "g NOT LIKE 'a'", "'a' LIKE g", "g LIKE 'a' ESCAPE '!'")
	refused("g + 1", "1 + g", point11+" + 1")
	refused("g - 1", "-g")
	refused("g * 1")
	refused("g / 1")
	refused("g DIV 1")
	refused("g % 2", "g MOD 2", "MOD(g, 2)")
	refused("g | 1", "1 | g")
	refused("g & 1", "g & h")
	refused("g ^ 1")
	refused("~g")
	refused("g << 1", "1 << g")
	refused("g >> 1")
	refused("MIN(g)", "MIN(g) OVER ()")
	refused("MAX(g)", "MAX(g) OVER (ORDER BY id)")
	refused("ABS(g)", "ABS(COALESCE(g, h))", "ABS((SELECT g FROM t WHERE id = 1))", "ABS(ST_GeomFromEWKB(NULL))")
	refused("ACOS(g)")
	refused("ASIN(g)")
	refused("ATAN(g)", "ATAN(1, g)", "ATAN2(g, 1)")
	refused("CEIL(g)", "CEILING(g)")
	refused("COS(g)")
	refused("COT(g)")
	refused("DEGREES(g)")
	refused("EXP(g)")
	refused("FLOOR(g)")
	refused("LN(g)")
	refused("LOG(g)", "LOG(2, g)")
	refused("LOG2(g)")
	refused("LOG10(g)")
	refused("POW(g, 2)", "POWER(2, g)")
	refused("RADIANS(g)")
	refused("RAND(g)")
	refused("ROUND(g)", "ROUND(1.5, g)")
	refused("SIGN(g)")
	refused("SIN(g)")
	refused("SQRT(g)")
	refused("TAN(g)")
	refused("TRUNCATE(g, 0)")
	refused("CONV(g, 10, 2)", "CONV('10', g, 2)", "BIN(g)", "OCT(g)")
	refused("FORMAT(g, 2)", "FORMAT(1.5, 2, g)")
	refused("g + INTERVAL 1 DAY", "INTERVAL 1 DAY + g", "'2020-01-01' - INTERVAL g DAY",
		"DATE_ADD(g, INTERVAL 1 DAY)", "ADDDATE('2020-01-01', g)", "SUBDATE('2020-01-01', g)", "TIMESTAMPADD(DAY, 1, g)")
	refused("SUM(g)", "SUM(DISTINCT g)", "SUM(g) OVER ()")
	refused("AVG(g)", "AVG(g) OVER ()")
	refused("STD(g)", "STDDEV(g)", "STDDEV_POP(g)")
	refused("STDDEV_SAMP(g)")
	refused("VARIANCE(g)", "VAR_POP(g) OVER ()")
	refused("VAR_SAMP(g)")
	refused("JSON_ARRAYAGG(g)", "JSON_ARRAYAGG(g) OVER ()")
	refused("JSON_OBJECTAGG(id, g)", "JSON_OBJECTAGG(g, 1)")
	refused("1 < ANY (SELECT g FROM t)", "g < ANY (SELECT h FROM t)", "g < ANY (SELECT b FROM t)")
	refused("g > ALL (SELECT h FROM t)", "b > ANY (SELECT g FROM t)")
	refused("g <= SOME (SELECT h FROM t)")
	refused("g >= ANY (SELECT b FROM t)")
	requireSQLError(t, tk, "SELECT id FROM t WHERE g < ANY (SELECT h FROM t)", sqlError{code: errno.ErrWrongArguments, state: "HY000"})
	// The argument count is checked first.
	requireSQLError(t, tk, "SELECT GREATEST(g) FROM t", sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"})

	// TiDB only: a geometry does not become JSON yet (1235); MySQL gives its GeoJSON.
	for _, e := range []string{
		"CAST(g AS JSON)", "CAST(" + point11 + " AS JSON)", "JSON_ARRAY(g)", "JSON_ARRAY(1, g)", "JSON_OBJECT('a', g)", "JSON_OBJECT('a', 1, 'b', g)",
		"JSON_ARRAY_APPEND('[1]', '$', g)", "JSON_ARRAY_INSERT('[1]', '$[0]', g)", "JSON_INSERT('{}', '$.a', g)",
		`JSON_REPLACE('{"a": 1}', '$.a', g)`, "JSON_SET('{}', '$.a', 1, '$.b', g)",
		"CAST('[1]' AS JSON) = g", "g <=> JSON_ARRAY(1)", "g <> CAST('[1]' AS JSON)", "g IN (JSON_ARRAY(1))",
	} {
		requireSQLError(t, tk, "SELECT "+e+" FROM t", sqlError{code: errno.ErrNotSupportedYet, state: "42000"})
	}
	// As in MySQL, a geometry is no JSON key.
	requireSQLError(t, tk, "SELECT JSON_OBJECT(g, 1) FROM t", sqlError{code: errno.ErrInvalidJSONCharset, state: "22032"})
	tk.MustQuery("SELECT JSON_ARRAY(b), JSON_SET('{}', '$.a', 1), CAST('[1]' AS JSON) = b FROM t WHERE id = 1").Check(testkit.Rows(
		`["base64:type252:AQ=="] {"a": 1} 0`))

	// Everything else uses the bare value.
	tk.MustQuery("SELECT id, g = h, g <> h, g != h, g <=> h, g IN (h, g), g NOT IN (h), STRCMP(g, g), NULLIF(g, h) IS NULL, FIELD(g, h, g), " +
		"INTERVAL(g, 1, 2), g REGEXP 'a', g IS TRUE, NOT g, g AND 1 FROM t ORDER BY id").Check(testkit.Rows(
		"1 0 1 1 0 1 1 0 0 2 0 0 0 1 0",
		"2 0 1 1 0 1 1 0 0 2 0 0 0 1 0",
		"3 <nil> <nil> <nil> 1 <nil> <nil> <nil> 1 0 -1 <nil> 0 <nil> <nil>"))
	tk.MustQuery("SELECT id, g = ANY (SELECT h FROM t), g <> ALL (SELECT h FROM t) FROM t ORDER BY id").Check(testkit.Rows(
		"1 <nil> <nil>", "2 <nil> <nil>", "3 <nil> <nil>"))
	tk.MustQuery("SELECT id FROM t ORDER BY g, id").Check(testkit.Rows("3", "1", "2"))
	tk.MustQuery("SELECT COUNT(*) FROM t GROUP BY g ORDER BY 1").Check(testkit.Rows("1", "1", "1"))
	tk.MustQuery("SELECT COUNT(DISTINCT g), COUNT(*) FROM (SELECT DISTINCT g FROM t) x").Check(testkit.Rows("2 3"))
	tk.MustQuery("SELECT id, ROW_NUMBER() OVER (ORDER BY g, id), RANK() OVER (PARTITION BY g ORDER BY h) FROM t ORDER BY id").Check(testkit.Rows(
		"1 2 1", "2 3 1", "3 1 1"))
	tk.MustQuery("SELECT COUNT(*) FROM (SELECT g FROM t UNION SELECT h FROM t) u").Check(testkit.Rows("5"))
	tk.MustQuery("SELECT t1.id, t2.id FROM t t1 JOIN t t2 ON t1.g = t2.g ORDER BY 1, 2").Check(testkit.Rows("1 1", "2 2"))
	tk.MustQuery("SELECT GROUP_CONCAT(id ORDER BY g, id) FROM t").Check(testkit.Rows("3,1,2"))
	// TiDB only: a function's binary result compares as bytes.
	tk.MustQuery("SELECT ST_AsEWKB(g) < ST_AsEWKB(h) FROM t WHERE id = 1").Check(testkit.Rows("0"))
	tk.MustQuery("SELECT CRC32(g) > 0, BIT_COUNT(g), LEFT('abc', g), FROM_UNIXTIME(g) IS NULL, CAST(g AS DECIMAL), CAST(g AS DOUBLE), COUNT(g) " +
		"FROM t WHERE id = 1").Check(testkit.Rows("1 0  0 0 0 1"))
	// A user variable holds the bare value, a binary string.
	tk.MustExec("SET @g = " + point11)
	tk.MustQuery("SELECT @g < @g, @g + 1, GREATEST(@g, @g) = @g, (@a := g) + 1 FROM t WHERE id = 1").Check(testkit.Rows("0 1 1 1"))
	refused("@g < h", "(@a := g) < h")

	// A row comparison uses the bare value.
	tk.MustQuery("SELECT (g, id) < (h, 3) FROM t WHERE id = 1").Check(testkit.Rows("0"))
	tk.MustQuery("SELECT id, g = ALL (SELECT g FROM t WHERE id = 1), g <> ANY (SELECT g FROM t WHERE id = 1), " +
		"g = ALL (SELECT g FROM t), g <> ANY (SELECT g FROM t) FROM t ORDER BY id").Check(testkit.Rows(
		"1 1 0 0 1", "2 0 1 0 1", "3 <nil> <nil> <nil> <nil>"))
	// TiDB only: refused, as TiDB rewrites BETWEEN; MySQL answers.
	refused("CAST(g AS DOUBLE) BETWEEN 1 AND 2")
	// TiDB only: answered, as the planner builds CAST without the check; MySQL refuses (1210).
	tk.MustQuery("SELECT CAST(g AS SIGNED), CAST(g AS UNSIGNED), CAST(g AS YEAR) FROM t WHERE id = 1").Check(testkit.Rows("0 0 0"))

	// ORDER BY sorts the bare value, SRID first.
	tk.MustExec("CREATE TABLE o (id INT PRIMARY KEY, g GEOMETRY)")
	// POINT(-1 0), (0.5 0), (1 0), (2 0), (3 0) and (256 0).
	tk.MustExec("INSERT INTO o VALUES (1, 0x000000000101000000000000000000F0BF0000000000000000), " +
		"(2, 0x000000000101000000000000000000E03F0000000000000000), (3, 0x000000000101000000000000000000F03F0000000000000000), " +
		"(4, 0x00000000010100000000000000000000400000000000000000), (5, 0x00000000010100000000000000000008400000000000000000), " +
		"(6, 0x00000000010100000000000000000070400000000000000000)")
	tk.MustQuery("SELECT GROUP_CONCAT(id ORDER BY g, id), GROUP_CONCAT(id ORDER BY g DESC, id) FROM o").Check(testkit.Rows("4,5,6,2,3,1 1,3,2,6,5,4"))
	tk.MustExec("CREATE TABLE m (id INT PRIMARY KEY, g GEOMETRY)")
	// POINT(1 2) at 4326 and 0, LINESTRING(0 0,1 1) at 0 and 4326, POLYGON((0 0,0 1,1 1,0 0)) at 0,
	// GEOMETRYCOLLECTION EMPTY at 4326.
	tk.MustExec("INSERT INTO m VALUES (1, 0xE610000001010000000000000000000040000000000000F03F), " +
		"(2, 0x000000000101000000000000000000F03F0000000000000040), " +
		"(3, 0x0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F), " +
		"(4, 0xE610000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F), " +
		"(5, 0x0000000001030000000100000004000000000000000000000000000000000000000000000000000000000000000000F03F000000000000F03F000000000000F03F00000000000000000000000000000000), " +
		"(6, 0xE6100000010700000000000000)")
	tk.MustQuery("SELECT GROUP_CONCAT(id ORDER BY g, id) FROM m").Check(testkit.Rows("2,3,5,1,4,6"))
}

// nestedMultiPoint is a bare value at SRID 0: depth-1 nested GEOMETRYCOLLECTIONs around a
// MULTIPOINT of n points.
func nestedMultiPoint(depth, n int) []byte {
	b := make([]byte, 4, 4+9*depth+21*n)
	for range depth - 1 {
		b = append(b, 1)
		b = binary.LittleEndian.AppendUint32(b, 7)
		b = binary.LittleEndian.AppendUint32(b, 1)
	}
	b = append(b, 1)
	b = binary.LittleEndian.AppendUint32(b, 4)
	b = binary.LittleEndian.AppendUint32(b, uint32(n))
	for i := range n {
		b = append(b, 1)
		b = binary.LittleEndian.AppendUint32(b, 1)
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(float64(i%360-180)))
		b = binary.LittleEndian.AppendUint64(b, math.Float64bits(float64(i%180-90)))
	}
	return b
}

// TestGeometryNestedValues: deep nesting around much data, which MySQL 9.7.2 takes, costs
// time linear in the value's size, not depth times size.
func TestGeometryNestedValues(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE d (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec("CREATE TABLE w (id INT PRIMARY KEY, b LONGBLOB)")
	// 1,023 levels around 100,000 points, 2.1 MB, and 100 levels around 10,000 points, 211 KB.
	for depth, points := range map[int]int{1023: 100000, 100: 10000} {
		value := nestedMultiPoint(depth, points)
		tk.MustExec(fmt.Sprintf("INSERT INTO d VALUES (%d, ?)", depth), value)
		tk.MustExec(fmt.Sprintf("INSERT INTO w VALUES (%d, ?)", depth), value[4:])
		wkbLen := fmt.Sprint(len(value) - 4)
		for _, sql := range []string{
			"SELECT LENGTH(ST_AsBinary(g)) FROM d",
			"SELECT LENGTH(ST_AsWKB(CAST(g AS BINARY))) FROM d",
			"SELECT LENGTH(ST_AsBinary(ST_GeomFromEWKB(ST_AsEWKB(g)))) FROM d",
			"SELECT LENGTH(ST_AsBinary(ST_GeomFromWKB(b))) FROM w",
			"SELECT LENGTH(ST_AsBinary(ST_GeometryFromWKB(b, 4326, 'axis-order=long-lat'))) FROM w",
		} {
			tk.MustQuery(fmt.Sprintf("%s WHERE id = %d", sql, depth)).Check(testkit.Rows(wkbLen))
		}
		prefix := strings.Repeat("GEOMETRYCOLLECTION(", 3)
		tk.MustQuery(fmt.Sprintf("SELECT LEFT(ST_AsText(g), %d), LEFT(ST_AsWKT(g), %d) FROM d WHERE id = %d", len(prefix), len(prefix), depth)).
			Check(testkit.Rows(prefix + " " + prefix))
	}
	// WKT nested as deep is read too.
	points := make([]string, 10000)
	for i := range points {
		points[i] = fmt.Sprintf("(%d %d)", i%360-180, i%180-90)
	}
	nested := func(depth int) string {
		return strings.Repeat("GEOMETRYCOLLECTION(", depth-1) + "MULTIPOINT(" + strings.Join(points, ",") + ")" + strings.Repeat(")", depth-1)
	}
	tk.MustQuery("SELECT LENGTH(ST_AsBinary(ST_GeomFromText('" + nested(100) + "')))").Check(testkit.Rows("210900"))
	tk.MustQuery("SELECT LENGTH(ST_AsBinary(ST_GeometryFromText('" + nested(100) + "', 4326, 'axis-order=long-lat')))").Check(testkit.Rows("210900"))
	tk.MustQuery("SELECT LENGTH(ST_AsBinary(ST_GeomFromText('" + nested(3) + "')))").Check(testkit.Rows("210027"))

	tk.MustQuery("SELECT id, LENGTH(g), LENGTH(HEX(g)), LENGTH(ST_AsEWKB(g)), LENGTH(CAST(g AS BINARY)) FROM d ORDER BY id").Check(testkit.Rows(
		"100 210904 421808 210904 210904", "1023 2109211 4218422 2109211 2109211"))
	stored := tk.MustQuery("SELECT g FROM d WHERE id = 100").Rows()[0][0].(string)
	mysqlBytes, err := geocodec.StoredToBare([]byte(stored))
	require.NoError(t, err)
	require.Equal(t, nestedMultiPoint(100, 10000), mysqlBytes)
}

// TestGeometryResultTypes checks the result types, as MySQL 9.7.2 types them: GEOMETRY
// with no decimals, LONGTEXT for WKT and LONGBLOB for WKB, with TiDB's length.
func TestGeometryResultTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (g GEOMETRY, w TEXT)")
	rs, err := tk.Exec(`SELECT ST_GeomFromText(w), ST_GeomFromWKB(w), ST_GeomFromEWKB(w), ST_GeomFromEWKT(w),
		ST_AsText(g), ST_AsBinary(g), ST_AsEWKB(g), ST_AsEWKT(g) FROM t`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rs.Close()) }()
	got := make([]string, 0, len(rs.Fields()))
	for _, f := range rs.Fields() {
		tp := f.Column.FieldType
		got = append(got, fmt.Sprintf("%s %d %d", types.TypeToStr(tp.GetType(), tp.GetCharset()), tp.GetFlen(), tp.GetDecimal()))
	}
	require.Equal(t, []string{
		"geometry -1 0", "geometry -1 0", "geometry -1 0", "geometry -1 0",
		"longtext 4294967295 -1", "longblob 4294967295 -1", "longblob 4294967295 -1", "longtext 4294967295 -1",
	}, got)
}
