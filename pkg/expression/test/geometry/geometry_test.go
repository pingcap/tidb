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
	"st_asbinary":         "ST_AsBinary(0x000000000101000000000000000000F03F0000000000000040)",
	"st_aswkb":            "ST_AsWKB(0x000000000101000000000000000000F03F0000000000000040)",
	"st_asewkb":           "ST_AsEWKB(0x000000000101000000000000000000F03F0000000000000040)",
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
	// Bytes are read as a geometry column takes them: a 1-point linestring and a 3-point ring
	// are refused, which MySQL 9.7.2's ST_AsBinary returns.
	for _, b := range []string{
		"0x000000000102000000010000000000000000000000000000000000F03F",
		"0x000000000103000000010000000300000000000000000000000000000000000000000000000000F03F000000000000F03F00000000000000000000000000000000",
	} {
		for call, fn := range map[string]string{"ST_AsBinary": "st_aswkb", "ST_AsWKB": "st_aswkb", "ST_AsEWKB": "st_asewkb"} {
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
		for _, call := range []string{"ST_AsBinary(%s)", "ST_AsWKB(%s)", "ST_AsEWKB(%s)"} {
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
		"SELECT ST_AsBinary(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040), 'axis-order=bad')": "st_aswkb",
		"SELECT ST_AsWKB(ST_GeomFromWKB(0x0101000000000000000000F03F0000000000000040), 'axis-order=bad')":    "st_aswkb",
	} {
		requireSQLError(t, tk, sql, sqlError{errno.ErrInvalidOptionValue, "22023", "Invalid value 'bad' for option 'axis-order' in function '" + fn + "'."})
	}
	// ST_AsBinary reads the geometry before its options.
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
