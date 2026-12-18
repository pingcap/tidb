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
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// Bare values, as bytes give a geometry: POINT(1 2) at SRID 0 and 4326 (longitude 1, latitude
// 2), a 4326 point at longitude 200, points at 12345 and 3857, which TiDB does not have, then
// other types at SRID 0 unless named.
const (
	bare0      = "0x000000000101000000000000000000F03F0000000000000040"
	bare4326   = "0xE61000000101000000000000000000F03F0000000000000040"
	bareLon200 = "0xE610000001010000000000000000006940000000000000F03F"
	bare12345  = "0x39300000010100000000000000000069C0000000000000F03F"
	bare3857   = "0x110F00000101000000000000000000F03F0000000000000040"
	// LINESTRING(0 0,1 1)
	bareLine     = "0x0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
	bareLine4326 = "0xE610000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
	// LINESTRING(1 2,3 4)
	bareLine2 = "0x00000000010200000002000000000000000000F03F000000000000004000000000000008400000000000001040"
	// LINESTRING(1 2,300 4,5 100) and LINESTRING(1 2,3 100,300 4)
	bareLineLon300 = "0x00000000010200000003000000000000000000F03F00000000000000400000000000C07240000000000000104000000000000014400000000000005940"
	bareLineLat100 = "0x00000000010200000003000000000000000000F03F0000000000000040000000000000084000000000000059400000000000C072400000000000001040"
	// POLYGON((0 0,10 0,10 10,0 10,0 0))
	barePolygon = "0x00000000010300000001000000050000000000000000000000000000000000000000000000000024400000000000000000000000000000244000000000000024400000000000000000000000000000244000000000000000000000000000000000"
	// MULTIPOINT((1 2)), at 0 and at 4326 (latitude 1, longitude 2)
	bareMultiPoint     = "0x000000000104000000010000000101000000000000000000F03F0000000000000040"
	bareMultiPoint4326 = "0xE610000001040000000100000001010000000000000000000040000000000000F03F"
	// GEOMETRYCOLLECTION(POINT(1 2)) and GEOMETRYCOLLECTION(POINT(1 2),LINESTRING(0 0,1 100))
	bareCollection       = "0x000000000107000000010000000101000000000000000000F03F0000000000000040"
	bareCollectionLat100 = "0x000000000107000000020000000101000000000000000000F03F000000000000004001020000000200000000000000000000000000000000000000000000000000F03F0000000000005940"
	// GEOMETRYCOLLECTION EMPTY
	bareEmpty = "0x00000000010700000000000000"
	// LINESTRING(0 0,1 1) as EWKB
	ewkbLine = "0x01020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"
	// As EWKB: POINT M (1 2 4), POINT Z EMPTY, LINESTRING ZM (1 2 3 4,5 6 7 8) and
	// GEOMETRYCOLLECTION Z EMPTY
	ewkbPointM      = "0x0101000040000000000000F03F00000000000000400000000000001040"
	ewkbPointZEmpty = "0x0101000080000000000000F87F000000000000F87F000000000000F87F"
	ewkbLineZM      = "0x01020000C002000000000000000000F03F000000000000004000000000000008400000000000001040000000000000144000000000000018400000000000001C400000000000002040"
	ewkbCollectionZ = "0x010700008000000000"
	// POINT Z (1 2 3) at 4326, and at longitude 200
	bareZ4326   = "0xE61000000101000080000000000000F03F00000000000000400000000000000840"
	bareZLon200 = "0xE610000001010000800000000000006940000000000000F03F0000000000000840"
)

// pointHex is HEX of a 2D point.
func pointHex(srid uint32, x, y float64) string {
	b := binary.LittleEndian.AppendUint32(nil, srid)
	b = append(b, 1)
	b = binary.LittleEndian.AppendUint32(b, 1)
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(x))
	b = binary.LittleEndian.AppendUint64(b, math.Float64bits(y))
	return strings.ToUpper(hex.EncodeToString(b))
}

func TestGeometryPoint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustQuery(`SELECT HEX(Point(1, 2)), ST_SRID(Point(1, 2)), ST_X(Point(1, 2)), ST_Y(Point(1, 2)), HEX(Point(1.5, -2.25)),
		HEX(Point(1e300, -1e-300))`).Check(testkit.Rows(
		pointHex(0, 1, 2) + " 0 1 2 " + pointHex(0, 1.5, -2.25) + " " + pointHex(0, 1e300, -1e-300)))
	tk.MustQuery(`SELECT ST_X(Point('1', '2')), ST_Y(Point('1', '2')), ST_X(Point(TRUE, 2)), ST_X(Point(DATE'2020-01-02', 2)), ST_X(Point(x'01', 2)),
		ST_X(Point(CAST('1.5' AS JSON), 2)), HEX(Point(18446744073709551615, -9223372036854775808))`).Check(testkit.Rows(
		"1 2 1 20200102 1 1.5 " + pointHex(0, 18446744073709551615, -9223372036854775808)))
	tk.MustQuery("SELECT ST_X(Point('abc', 2))").Check(testkit.Rows("0"))
	tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows("Warning 1292 Truncated incorrect DOUBLE value: 'abc'"))
	tk.MustQuery("SELECT Point(NULL, 1) IS NULL, Point(1, NULL) IS NULL, Point(NULL, NULL) IS NULL, Point(0/0, 1) IS NULL").Check(
		testkit.Rows("1 1 1 1"))
	tk.MustQuery("SELECT ST_X(Point(1.5e-7, 0)), ST_X(Point(123456789.123456789, 0)), ST_Y(Point(0.1 + 0.2, 1)), ST_X(Point(0.1 + 0.2, 1))").Check(
		testkit.Rows("0.00000015 123456789.12345679 1 0.3"))
	for _, sql := range []string{
		"SELECT Point(Point(1, 1), 1)",
		"SELECT Point(1, ST_GeomFromEWKB(0x0101000000000000000000F03F0000000000000040))",
	} {
		requireSQLError(t, tk, sql, sqlError{code: errno.ErrWrongArguments, state: "HY000"})
	}
	// MySQL's grammar has a rule for two arguments only. TiDB's message cannot give the
	// position.
	for _, sql := range []string{"SELECT Point()", "SELECT Point(1)", "SELECT Point(1, 2, 3)",
		"SELECT id FROM (SELECT 1 id) t WHERE ST_X(ST_SRID(Point(1, 2, 3), 4326)) = 1 ORDER BY id"} {
		requireSQLError(t, tk, sql, sqlError{code: errno.ErrParse, state: "42000"})
	}
	tk.MustGetErrCode("PREPARE s FROM 'SELECT Point(?)'", errno.ErrParse)

	tk.MustQuery(`SELECT Point(1, 2) = ` + bare0 + `, ST_SRID(Point(1, 2), 4326) = ` + bare4326 + `, HEX(Point(ST_X(Point(1, 2)), ST_Y(Point(1, 2))))`).Check(
		testkit.Rows("1 1 " + pointHex(0, 1, 2)))
	tk.MustExec("CREATE VIEW v AS SELECT Point(1, 2) p, ST_SRID(Point(1, 2), 4326) s, ST_X(Point(1, 2)) x, ST_SRID(Point(1, 2)) i")
	tk.MustQuery("SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v' ORDER BY ORDINAL_POSITION").Check(
		testkit.Rows("p point", "s geometry", "x double", "i bigint"))
	tk.MustQuery("SELECT HEX(p), HEX(s), x, i FROM v").Check(testkit.Rows(pointHex(0, 1, 2) + " " + pointHex(4326, 1, 2) + " 1 0"))
}

func TestGeometrySRID(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustQuery(`SELECT ST_SRID(ST_SRID(Point(1, 2), 4326)), ST_SRID(` + bareLine + `), ST_SRID(ST_SRID(` + bareEmpty + `, 4326)), ST_SRID(NULL) IS NULL,
		ST_SRID(` + bare0 + `), ST_SRID(` + bare4326 + `), ST_SRID(` + bare12345 + `), ST_SRID(` + bare3857 + `)`).Check(
		testkit.Rows("4326 0 4326 1 0 4326 12345 3857"))
	for _, g := range []string{"'abc'", "1", "0x39300000010200"} {
		requireSQLError(t, tk, "SELECT ST_SRID("+g+")", sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	}
	requireSQLError(t, tk, "SELECT ST_SRID("+bareLon200+")", sqlError{code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"})

	// The setter writes only the SRID: Point(1, 2) at 4326 is longitude 1, latitude 2.
	tk.MustQuery(`SELECT HEX(ST_SRID(Point(1, 2), 4326)), HEX(ST_SRID(Point(30, 50), 4326)), HEX(ST_SRID(` + bare4326 + `, 0)),
		HEX(ST_SRID(` + bareLine2 + `, 4326)), HEX(ST_SRID(` + barePolygon + `, 4326)), HEX(ST_SRID(` + bareEmpty + `, 4326)),
		HEX(ST_SRID(ST_SRID(ST_SRID(Point(1, 2), 4326), 0), 4326))`).Check(testkit.Rows(strings.Join([]string{
		pointHex(4326, 1, 2), pointHex(4326, 30, 50), pointHex(0, 1, 2), "E6100000" + bareLine2[10:], "E6100000" + barePolygon[10:], "E6100000" + bareEmpty[10:],
		pointHex(4326, 1, 2)}, " ")))
	tk.MustQuery("SELECT HEX(ST_AsEWKB(ST_SRID(Point(1, 2), 4326))), HEX(ST_AsEWKB(ST_SRID(" + bare4326 + ", 0)))").Check(testkit.Rows(
		"0101000020E6100000000000000000F03F0000000000000040 010100002000000000000000000000F03F0000000000000040"))
	tk.MustQuery(`SELECT ST_SRID(ST_SRID(Point(1, 2), '4326')), ST_SRID(ST_SRID(Point(1, 2), 4326.4)), ST_SRID(ST_SRID(Point(1, 2), 4325.6)),
		ST_SRID(ST_SRID(Point(1, 2), 4326e0)), ST_SRID(ST_SRID(Point(1, 2), x'10E6')), ST_SRID(ST_SRID(Point(1, 2), CAST(4326 AS UNSIGNED))),
		ST_SRID(ST_SRID(Point(1, 2), 0.4)), ST_SRID(ST_SRID(Point(1, 2), -0.4))`).Check(testkit.Rows("4326 4326 4326 4326 4326 4326 0 0"))
	// Longitude -180 is accepted.
	tk.MustQuery(`SELECT ST_Longitude(ST_SRID(Point(-180, 0), 4326)), ST_Latitude(ST_SRID(Point(180, 90), 4326)), ST_Longitude(ST_SRID(Point(180, 90), 4326)),
		ST_Latitude(ST_SRID(Point(-180, -90), 4326))`).Check(testkit.Rows("-180 90 180 -90"))

	for _, e := range []string{
		"ST_SRID(Point(1, 2), NULL)", "ST_SRID(NULL, 4326)", "ST_SRID(NULL, 99999)", "ST_SRID(NULL, -1)", "ST_SRID('abc', NULL)", "ST_SRID(NULL, NULL)",
	} {
		tk.MustQuery("SELECT " + e + " IS NULL").Check(testkit.Rows("1"))
	}
	longitude := sqlError{code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"}
	latitude := sqlError{code: errno.ErrGeometryParamLatitudeOutOfRange, state: "22S03"}
	srid := sqlError{code: errno.ErrDataOutOfRange, state: "22003"}
	invalid := sqlError{code: errno.ErrGISInvalidData, state: "22023"}
	paramCount := sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"}
	for sql, want := range map[string]sqlError{
		// The first position out of range, its longitude before its latitude.
		"SELECT ST_SRID(Point(200, 1), 4326)":                  longitude,
		"SELECT ST_SRID(Point(200, 100), 4326)":                longitude,
		"SELECT ST_SRID(Point(-180.0000001, 0), 4326)":         longitude,
		"SELECT ST_SRID(Point(1, 100), 4326)":                  latitude,
		"SELECT ST_SRID(Point(1, -90.5), 4326)":                latitude,
		"SELECT ST_SRID(" + bareLineLon300 + ", 4326)":         longitude,
		"SELECT ST_SRID(" + bareLineLat100 + ", 4326)":         latitude,
		"SELECT ST_SRID(" + bareCollectionLat100 + ", 4326)":   latitude,
		"SELECT ST_SRID(" + bare12345 + ", 4326)":              longitude,
		"SELECT ST_SRID(" + bareLon200 + ", 4326)":             longitude,
		"SELECT ST_SRID(ST_SRID(" + bareLon200 + ", 0), 4326)": longitude,
		"SELECT ST_SRID(Point(1, 2), -1)":                      srid,
		"SELECT ST_SRID(Point(1, 2), -0.5)":                    srid,
		"SELECT ST_SRID(Point(1, 2), 4294967296)":              srid,
		"SELECT ST_SRID(Point(1, 2), 18446744073709551615)":    srid,
		"SELECT ST_SRID(Point(1, 2), -9223372036854775808)":    srid,
		"SELECT ST_SRID('abc', -1)":                            srid,
		"SELECT ST_SRID('abc', 4326)":                          invalid,
		"SELECT ST_SRID(1, 4326)":                              invalid,
		"SELECT ST_SRID()":                                     paramCount,
		"SELECT ST_SRID(Point(1, 2), 4326, 1)":                 paramCount,
	} {
		requireSQLError(t, tk, sql, want)
	}
	// The range is checked against the new SRID only.
	tk.MustQuery("SELECT HEX(ST_SRID(" + bareLon200 + ", 0)), HEX(ST_SRID(" + bare12345 + ", 0))").Check(
		testkit.Rows(pointHex(0, 200, 1) + " " + pointHex(0, -200, 1)))

	// TiDB only, as the basic design says: an SRID outside the catalog is accepted, as wherever
	// no SRS axis order applies, and not range-checked. MySQL accepts the SRIDs in its catalog,
	// checking a geographic one such as 4269, and raises 3548 for the others.
	tk.MustQuery(`SELECT ST_SRID(ST_SRID(Point(1, 2), 3857)), HEX(ST_AsEWKB(ST_SRID(Point(1, 200), 4269))), ST_SRID(ST_SRID(Point(1, 2), 4294967295)),
		HEX(ST_SRID(ST_SRID(Point(1, 2), 12345), 4326))`).Check(testkit.Rows(
		"3857 0101000020AD100000000000000000F03F0000000000006940 4294967295 " + pointHex(4326, 1, 2)))
	// TiDB only: the setter keeps Z and M, and the getter reads them.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_SRID(ST_GeomFromEWKB(0x0101000080000000000000F03F00000000000000400000000000000840), 4326))),
		ST_SRID(ST_GeomFromEWKB(0x01010000A0E6100000000000000000F03F00000000000000400000000000000840))`).Check(testkit.Rows(
		"01010000A0E6100000000000000000F03F00000000000000400000000000000840 4326"))
	requireSQLError(t, tk, "SELECT ST_SRID(ST_GeomFromEWKB(0x01010000800000000000006940000000000000F03F0000000000000840), 4326)", longitude)
	// TiDB only: a root that is not little-endian is 3055, where MySQL 9.7.2 reads the point.
	for _, sql := range []string{
		"SELECT ST_SRID(0x0000000000000000013FF00000000000004000000000000000)",
		"SELECT ST_SRID(0x0000000000000000013FF00000000000004000000000000000, 4326)",
	} {
		requireSQLError(t, tk, sql, sqlError{code: errno.ErrGISDataWrongEndianess, state: "HY000"})
	}
}

func TestGeometryPointCoordinates(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// ST_X and ST_Y give 4326 latitude first, as WKT does.
	tk.MustQuery(`SELECT ST_X(Point(1.5, -2.5)), ST_Y(Point(1.5, -2.5)), ST_X(ST_SRID(Point(1, 2), 4326)), ST_Y(ST_SRID(Point(1, 2), 4326)),
		ST_Longitude(ST_SRID(Point(1, 2), 4326)), ST_Latitude(ST_SRID(Point(1, 2), 4326)), ST_X(` + bare0 + `), ST_Y(` + bare0 + `),
		ST_X(` + bare4326 + `), ST_Y(` + bare4326 + `), ST_Latitude(` + bare4326 + `)`).Check(testkit.Rows("1.5 -2.5 2 1 1 2 1 2 2 1 2"))
	tk.MustQuery("SELECT ST_X(NULL) IS NULL, ST_Y(NULL) IS NULL, ST_Latitude(NULL) IS NULL, ST_Longitude(NULL) IS NULL").Check(testkit.Rows("1 1 1 1"))
	// TiDB only: a getter returns a number, so it reads X and Y of a point with Z or M, as
	// PostGIS does.
	tk.MustQuery(`SELECT ST_X(ST_GeomFromEWKB(0x0101000040000000000000F03F00000000000000400000000000001040)),
		ST_Y(ST_GeomFromEWKB(0x0101000040000000000000F03F00000000000000400000000000001040)),
		ST_X(ST_GeomFromEWKB(0x0101000060E6100000000000000000F03F00000000000000400000000000001040)),
		ST_Latitude(ST_GeomFromEWKB(0x0101000060E6100000000000000000F03F00000000000000400000000000001040)),
		ST_Longitude(ST_GeomFromEWKB(0x0101000060E6100000000000000000F03F00000000000000400000000000001040)),
		ST_X(ST_MakePoint(1, 2, 3)), ST_Y(ST_MakePoint(1, 2, 3, 4)), ST_X(` + bareZ4326 + `), ST_Latitude(` + bareZ4326 + `),
		ST_Longitude(ST_SRID(ST_MakePoint(1, 2, 3, 4), 4326))`).Check(testkit.Rows("1 2 2 2 1 1 2 2 2 1"))
	tk.MustQuery(`SELECT ST_X(CAST(Point(1, 2) AS BINARY)), ST_Y(UNHEX(HEX(Point(1, 2)))), ST_SRID(CAST(ST_SRID(Point(1, 2), 4326) AS BINARY)),
		ST_Latitude(CAST(ST_SRID(Point(1, 2), 4326) AS BINARY)), HEX(ST_X(CAST(Point(1, 2) AS BINARY), 5)),
		HEX(ST_Longitude(CAST(ST_SRID(Point(1, 2), 4326) AS BINARY), 9)), HEX(ST_SRID(CAST(Point(1, 2) AS BINARY), 4326))`).Check(
		testkit.Rows("1 2 4326 2 " + pointHex(0, 5, 2) + " " + pointHex(4326, 9, 2) + " " + pointHex(4326, 1, 2)))

	invalid := sqlError{code: errno.ErrGISInvalidData, state: "22023"}
	wrongType := sqlError{code: errno.ErrUnexpectedGeometryType, state: "22S01"}
	notGeographic := sqlError{code: errno.ErrSRSNotGeographic, state: "22S00"}
	longitude := sqlError{code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"}
	noSRS := sqlError{code: errno.ErrSRSNotFound, state: "SR001"}
	wrongEndianess := sqlError{code: errno.ErrGISDataWrongEndianess, state: "HY000"}
	paramCount := sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"}
	for sql, want := range map[string]sqlError{
		"SELECT ST_X('abc')":     invalid,
		"SELECT ST_Y(1)":         invalid,
		"SELECT ST_Latitude('')": invalid,
		// NaN, and a value cut short.
		"SELECT ST_X(0x000000000101000000000000000000F87F0000000000000040)": invalid,
		"SELECT ST_Latitude(0xE6100000010200)":                              invalid,
		"SELECT ST_X(" + bareLine + ")":                                     wrongType,
		"SELECT ST_Y(" + bareMultiPoint + ")":                               wrongType,
		"SELECT ST_X(" + bareCollection + ")":                               wrongType,
		"SELECT ST_Longitude(" + bareMultiPoint4326 + ")":                   wrongType,
		// The type before the SRS.
		"SELECT ST_Latitude(" + bareLine + ")": wrongType,
		"SELECT ST_Latitude(Point(1, 2))":      notGeographic,
		"SELECT ST_Longitude(" + bare0 + ")":   notGeographic,
		// The range before the type.
		"SELECT ST_X(" + bareLon200 + ")": longitude,
		"SELECT ST_Latitude(0xE61000000102000000020000000000000000006940000000000000F03F00000000000000000000000000000000)": longitude,
		// The SRID of bytes before the rest of them.
		"SELECT ST_X(" + bare12345 + ")":                                      noSRS,
		"SELECT ST_X(0x39300000010200)":                                       noSRS,
		"SELECT ST_Latitude(" + bare12345 + ")":                               noSRS,
		"SELECT ST_X('abcdefghijklmnopqrstuvwxy')":                            noSRS,
		"SELECT ST_Y(0x01010101002000000000000000000000F03F0000000000000040)": noSRS,
		"SELECT ST_X()":                         paramCount,
		"SELECT ST_Latitude(Point(1, 2), 1, 2)": paramCount,
		// TiDB only: a root that is not little-endian is 3055, where MySQL 9.7.2 reads a
		// big-endian point in ST_X and ST_Y, and raises 3037 in ST_Latitude.
		"SELECT ST_X(0x0000000000000000013FF00000000000004000000000000000)":                        wrongEndianess,
		"SELECT ST_Y(0x0000000000000000013FF00000000000004000000000000000, 5)":                     wrongEndianess,
		"SELECT ST_Latitude(0xE61000000000000001400000000000000040000000000000003FF0000000000000)": wrongEndianess,
		// TiDB only, as the basic design says: reading a coordinate needs the SRS's axis order,
		// so an SRID outside the catalog is 3548, where MySQL answers for the SRIDs in its
		// catalog: 1 for ST_X on 3857, 3726 for ST_Latitude on 3857, and 2 on 4269.
		"SELECT ST_X(" + bare3857 + ")":                                                      noSRS,
		"SELECT ST_Latitude(ST_SRID(Point(1, 2), 3857))":                                     noSRS,
		"SELECT ST_Latitude(ST_SRID(Point(1, 2), 4269))":                                     noSRS,
		"SELECT ST_X(ST_GeomFromEWKB(0x0101000020110F0000000000000000F03F0000000000000040))": noSRS,
		"SELECT ST_X(CAST(ST_SRID(Point(1, 2), 12345) AS BINARY))":                           noSRS,
		// TiDB only: POINT EMPTY, which PostGIS reads as NULL.
		"SELECT ST_Y(ST_GeomFromEWKB(0x0101000000000000000000F87F000000000000F87F))": invalid,
	} {
		requireSQLError(t, tk, sql, want)
	}
	// Errors name the function.
	for _, fn := range []string{"st_x", "st_y", "st_latitude", "st_longitude", "st_srid"} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT %s('abc')", fn), sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function " + fn + "."})
	}
	requireSQLError(t, tk, "SELECT ST_X(ST_SRID(Point(1, 2), 4326), 100)", sqlError{errno.ErrLatitudeOutOfRange, "22S03",
		"Latitude 100.000000 is out of range in function st_x. It must be within [-90.000000, 90.000000]."})
}

func TestGeometryPointSetters(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// The two-argument forms return the point with the coordinate set, keeping its SRID.
	tk.MustQuery(`SELECT HEX(ST_X(Point(1, 2), 9)), HEX(ST_Y(Point(1, 2), 9)), ST_SRID(ST_X(ST_SRID(Point(1, 2), 4326), 9)),
		HEX(ST_X(ST_SRID(Point(1, 2), 4326), 9)), HEX(ST_Y(ST_SRID(Point(1, 2), 4326), 9)),
		HEX(ST_Latitude(ST_SRID(Point(1, 2), 4326), 9)), HEX(ST_Longitude(ST_SRID(Point(1, 2), 4326), 9)),
		ST_Latitude(ST_X(ST_SRID(Point(1, 2), 4326), 9)), ST_Longitude(ST_Y(ST_SRID(Point(1, 2), 4326), 9))`).Check(testkit.Rows(strings.Join([]string{
		pointHex(0, 9, 2), pointHex(0, 1, 9), "4326", pointHex(4326, 1, 9), pointHex(4326, 9, 2), pointHex(4326, 1, 9), pointHex(4326, 9, 2), "9", "9"}, " ")))
	tk.MustQuery(`SELECT HEX(ST_X(` + bare0 + `, 5)), ST_X(ST_X(ST_X(ST_Y(Point(1, 2), 3), 4), 5)), ST_Y(ST_X(ST_X(ST_Y(Point(1, 2), 3), 4), 5)),
		ST_X(ST_X(Point(1, 2), '7.5')), HEX(ST_Longitude(ST_SRID(Point(1, 2), 4326), -0.0))`).Check(testkit.Rows(
		pointHex(0, 5, 2) + " 5 3 7.5 " + pointHex(4326, 0, 2)))
	tk.MustQuery("SELECT ST_Latitude(ST_Latitude(ST_SRID(Point(1, 2), 4326), 'abc'))").Check(testkit.Rows("0"))
	tk.MustQuery("SHOW WARNINGS").Check(testkit.Rows("Warning 1292 Truncated incorrect DOUBLE value: 'abc'"))
	tk.MustQuery(`SELECT ST_X(ST_X(ST_SRID(Point(1, 2), 4326), 90)), ST_X(ST_X(ST_SRID(Point(1, 2), 4326), -90)),
		ST_Y(ST_Y(ST_SRID(Point(1, 2), 4326), 180)), ST_Y(ST_Y(ST_SRID(Point(1, 2), 4326), -180)),
		ST_Longitude(ST_Longitude(ST_SRID(Point(1, 2), 4326), -180))`).Check(testkit.Rows("90 -90 180 -180 -180"))

	for _, e := range []string{
		"ST_X(Point(1, 2), NULL)", "ST_X(NULL, 1)", "ST_Y(Point(1, 2), NULL)", "ST_Y(NULL, 1)", "ST_X('abc', NULL)",
		"ST_X(" + bareLine + ", NULL)", "ST_X(" + bare12345 + ", NULL)", "ST_Latitude(Point(1, 2), NULL)",
		"ST_Latitude(NULL, 9)", "ST_Latitude('abc', NULL)", "ST_Longitude(" + bare12345 + ", NULL)", "ST_X(Point(1, 2), 0/0)",
	} {
		tk.MustQuery("SELECT " + e + " IS NULL").Check(testkit.Rows("1"))
	}
	latitude := sqlError{code: errno.ErrLatitudeOutOfRange, state: "22S03"}
	longitude := sqlError{code: errno.ErrLongitudeOutOfRange, state: "22S02"}
	invalid := sqlError{code: errno.ErrGISInvalidData, state: "22023"}
	noSRS := sqlError{code: errno.ErrSRSNotFound, state: "SR001"}
	for sql, want := range map[string]sqlError{
		// On 4326, ST_X sets the latitude and ST_Y the longitude.
		"SELECT ST_X(ST_SRID(Point(1, 2), 4326), 100)":         latitude,
		"SELECT ST_X(ST_SRID(Point(1, 2), 4326), -90.5)":       latitude,
		"SELECT ST_Y(ST_SRID(Point(1, 2), 4326), 200)":         longitude,
		"SELECT ST_Y(ST_SRID(Point(1, 2), 4326), -180.5)":      longitude,
		"SELECT ST_Latitude(ST_SRID(Point(1, 2), 4326), 100)":  latitude,
		"SELECT ST_Longitude(ST_SRID(Point(1, 2), 4326), 200)": longitude,
		"SELECT ST_X('abc', 1)":                                invalid,
		"SELECT ST_X(" + bareLine4326 + ", 100)":               {code: errno.ErrUnexpectedGeometryType, state: "22S01"},
		"SELECT ST_Latitude(" + bareLine + ", 100)":            {code: errno.ErrUnexpectedGeometryType, state: "22S01"},
		"SELECT ST_Latitude(Point(1, 2), 100)":                 {code: errno.ErrSRSNotGeographic, state: "22S00"},
		"SELECT ST_Longitude(Point(1, 2), 9)":                  {code: errno.ErrSRSNotGeographic, state: "22S00"},
		"SELECT ST_Y(" + bareLon200 + ", 5)":                   {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_X(" + bare12345 + ", 5)":                    noSRS,
		"SELECT ST_Latitude(" + bare12345 + ", 5)":             noSRS,
		"SELECT ST_X(0xE6100000010200, 100)":                   invalid,
		"SELECT ST_X(Point(1, 2), 3, 4)":                       {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
		// TiDB only, as for the getters: MySQL sets the coordinate on SRID 3857.
		"SELECT ST_X(ST_SRID(Point(1, 2), 3857), 9)":               noSRS,
		"SELECT ST_X(ST_GeomFromEWKB(" + ewkbPointZEmpty + "), 9)": invalid,
		"SELECT ST_X(ST_SRID(ST_MakePoint(1, 2, 3), 4326), 100)":   latitude,
	} {
		requireSQLError(t, tk, sql, want)
	}

	// TiDB only, as SQL/MM: a setter keeps Z and M.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_X(ST_MakePoint(1, 2, 3), 9))), ST_Y(ST_Y(ST_MakePoint(1, 2, 3, 4), 9)), ST_Z(ST_Y(ST_MakePoint(1, 2, 3, 4), 9)),
		ST_M(ST_Y(ST_MakePoint(1, 2, 3, 4), 9)), ST_M(ST_X(ST_GeomFromEWKB(` + ewkbPointM + `), 9)), ST_HasZ(ST_X(ST_GeomFromEWKB(` + ewkbPointM + `), 9)),
		ST_Latitude(ST_Latitude(ST_SRID(ST_MakePoint(1, 2, 3), 4326), 9)), ST_Z(ST_Longitude(ST_SRID(ST_MakePoint(1, 2, 3), 4326), 9)),
		ST_Z(ST_X(` + bareZ4326 + `, 9))`).Check(testkit.Rows("01010000A000000000000000000000224000000000000000400000000000000840 9 3 4 4 0 9 3 3"))
}

func TestGeometryPointColumns(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE p (id INT PRIMARY KEY, p POINT SRID 4326, g GEOMETRY)")
	tk.MustExec("INSERT INTO p VALUES (1, ST_SRID(Point(-122.1, 37.4), 4326), Point(1, 2))")
	tk.MustExec("INSERT INTO p VALUES (3, ST_X(ST_SRID(Point(1, 2), 4326), 5), ST_SRID(Point(3, 4), 4326))")
	tk.MustGetErrCode("INSERT INTO p VALUES (2, Point(1, 2), NULL)", errno.ErrWrongSRIDForColumn)
	// MySQL 9.7.2 returns -122.10000000000001, converting a 4326 coordinate to radians and back.
	tk.MustQuery("SELECT id, ST_Latitude(p), ST_Longitude(p), ST_X(p), ST_Y(p), ST_SRID(p), ST_X(g), ST_Y(g), ST_SRID(g) FROM p ORDER BY id").Check(testkit.Rows(
		"1 37.4 -122.1 37.4 -122.1 4326 1 2 0", "3 5 1 5 1 4326 4 3 4326"))
	tk.MustExec("UPDATE p SET p = ST_Latitude(p, 10), g = ST_X(g, 7) WHERE id = 1")
	tk.MustExec("UPDATE p SET p = ST_Longitude(p, 11) WHERE id = 3")
	tk.MustQuery("SELECT id, ST_Latitude(p), ST_Longitude(p), ST_X(g), ST_Y(g), HEX(ST_SRID(g, 0)) FROM p ORDER BY id").Check(testkit.Rows(
		"1 10 -122.1 7 2 "+pointHex(0, 7, 2), "3 5 11 4 3 "+pointHex(0, 3, 4)))
	tk.MustQuery("SELECT id FROM p WHERE ST_Latitude(p) > 5 AND ST_X(g) = 7").Check(testkit.Rows("1"))
	tk.MustQuery("SELECT id, ST_Latitude(g) FROM p WHERE id = 3").Check(testkit.Rows("3 4"))
	requireSQLError(t, tk, "SELECT id, ST_X(g), ST_Latitude(g) FROM p ORDER BY id", sqlError{code: errno.ErrSRSNotGeographic, state: "22S00"})

	tk.MustExec("CREATE TABLE q (id INT PRIMARY KEY, p POINT, l LINESTRING)")
	tk.MustExec("INSERT INTO q VALUES (1, Point(1, 2), NULL), (2, ST_X(Point(1, 2), 5), NULL), (4, ST_SRID(Point(1, 2), 4326), NULL), (5, NULL, NULL)")
	tk.MustGetErrCode("INSERT INTO q VALUES (3, NULL, Point(1, 2))", errno.ErrCantCreateGeometryObject)
	tk.MustQuery("SELECT id, ST_X(p), ST_Y(p), ST_SRID(p) FROM q ORDER BY id").Check(testkit.Rows(
		"1 1 2 0", "2 5 2 0", "4 2 1 4326", "5 <nil> <nil> <nil>"))
	tk.MustQuery("SELECT ST_X(p), COUNT(*) FROM q GROUP BY ST_X(p) ORDER BY 1").Check(testkit.Rows("<nil> 1", "1 1", "2 1", "5 1"))
	tk.MustQuery("SELECT MAX(ST_X(p)), MIN(ST_Y(p)), SUM(ST_SRID(p)) FROM q").Check(testkit.Rows("5 1 4326"))
	tk.MustQuery("SELECT HEX(g) FROM (SELECT Point(1, 2) g UNION ALL SELECT ST_GeomFromEWKB(" + ewkbLine + ")) t ORDER BY 1").Check(
		testkit.Rows(pointHex(0, 1, 2), bareLine[2:]))
	tk.MustQuery("SELECT ST_X(COALESCE(NULL, Point(1, 2))), ST_SRID(IFNULL(NULL, ST_SRID(Point(1, 2), 4326)))").Check(testkit.Rows("1 4326"))

	// Executed twice, so that the second may come from the plan cache.
	tk.MustExec("PREPARE s FROM 'SELECT HEX(ST_SRID(Point(?, ?), ?)), HEX(ST_Latitude(ST_SRID(Point(?, ?), 4326), ?)), HEX(ST_X(?, ?))'")
	tk.MustExec("SET @x = 1, @y = 2, @s = 4326, @v = 9, @g = " + bare0)
	for range 2 {
		tk.MustQuery("EXECUTE s USING @x, @y, @s, @x, @y, @v, @g, @v").Check(testkit.Rows(
			pointHex(4326, 1, 2) + " " + pointHex(4326, 1, 9) + " " + pointHex(0, 9, 2)))
	}
	tk.MustExec("SET @y = 200")
	requireSQLError(t, tk, "EXECUTE s USING @x, @y, @s, @x, @y, @v, @g, @v", sqlError{code: errno.ErrGeometryParamLatitudeOutOfRange, state: "22S03"})
	// A parameter bound to a geometry variable, and a BLOB column a geometry was copied into,
	// hold the bare value.
	tk.MustExec("PREPARE g FROM 'SELECT ST_X(?), ST_Y(?), ST_SRID(?), HEX(ST_SRID(?, 4326)), HEX(ST_X(?, 5)), ST_Latitude(?)'")
	tk.MustExec("SET @g = Point(1, 2), @h = ST_SRID(Point(1, 2), 4326)")
	for range 2 {
		tk.MustQuery("EXECUTE g USING @g, @g, @g, @g, @g, @h").Check(testkit.Rows(
			"1 2 0 " + pointHex(4326, 1, 2) + " " + pointHex(0, 5, 2) + " 2"))
	}
	tk.MustExec("CREATE TABLE b (id INT PRIMARY KEY, v BLOB)")
	tk.MustExec("INSERT INTO b VALUES (1, Point(1, 2)), (2, ST_SRID(Point(3, 4), 4326))")
	tk.MustQuery("SELECT id, ST_X(v), ST_Y(v), ST_SRID(v) FROM b ORDER BY id").Check(testkit.Rows("1 1 2 0", "2 4 3 4326"))
	tk.MustExec("SET @p = ST_SRID(Point(1, 2), 4326)")
	tk.MustQuery("SELECT HEX(@p), ST_Latitude(@p), HEX(ST_Latitude(@p, 5))").Check(testkit.Rows(
		pointHex(4326, 1, 2) + " 2 " + pointHex(4326, 1, 5)))
}

// TestGeometryPointZM: TiDB only, as PostGIS 3.6.1, ST_Z and ST_M read a point's Z and M, NULL
// for a point without them.
func TestGeometryPointZM(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustQuery(`SELECT ST_Z(ST_MakePoint(1, 2, 3)), ST_M(ST_MakePoint(1, 2, 3)) IS NULL, ST_Z(ST_MakePoint(1, 2, 3, 4)),
		ST_M(ST_MakePoint(1, 2, 3, 4)), ST_Z(Point(1, 2)) IS NULL, ST_M(Point(1, 2)) IS NULL, ST_Z(ST_GeomFromEWKB(` + ewkbPointM + `)) IS NULL,
		ST_M(ST_GeomFromEWKB(` + ewkbPointM + `)), ST_Z(NULL) IS NULL, ST_M(NULL) IS NULL`).Check(testkit.Rows("3 1 3 4 1 1 1 4 1 1"))
	// Z and M stay last on 4326, and no SRS axis order applies, so any SRID is read.
	tk.MustQuery(`SELECT ST_Z(ST_SRID(ST_MakePoint(1, 2, 3), 4326)), ST_M(ST_SetSRID(ST_MakePoint(1, 2, 3, 4), 3857)), ST_Z(` + bareZ4326 + `),
		ST_Z(CAST(ST_MakePoint(1, 2, -0.5) AS BINARY))`).Check(testkit.Rows("3 4 3 -0.5"))

	invalid := sqlError{code: errno.ErrGISInvalidData, state: "22023"}
	wrongType := sqlError{code: errno.ErrUnexpectedGeometryType, state: "22S01"}
	paramCount := sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"}
	for sql, want := range map[string]sqlError{
		"SELECT ST_Z('abc')":                               invalid,
		"SELECT ST_M(1)":                                   invalid,
		"SELECT ST_Z(" + bareLine + ")":                    wrongType,
		"SELECT ST_M(" + bareMultiPoint + ")":              wrongType,
		"SELECT ST_Z(ST_GeomFromEWKB(" + ewkbLineZM + "))": wrongType,
		// Bytes are range-checked on 4326, as in ST_SRID(g).
		"SELECT ST_Z(" + bareZLon200 + ")": {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		// As in ST_X, where PostGIS returns NULL.
		"SELECT ST_Z(ST_GeomFromEWKB(" + ewkbPointZEmpty + "))": invalid,
		"SELECT ST_Z()":               paramCount,
		"SELECT ST_M(Point(1, 2), 1)": paramCount,
	} {
		requireSQLError(t, tk, sql, want)
	}
	for _, fn := range []string{"st_z", "st_m"} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT %s('abc')", fn), sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function " + fn + "."})
	}
}

// TestGeometryMakePoint: TiDB only, as PostGIS 3.6.1, ST_MakePoint(x, y [, z [, m]]) at SRID 0,
// ST_Point(x, y [, srid]) and ST_SetSRID(g, srid), which follow ST_SRID(g, srid).
func TestGeometryMakePoint(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// PostGIS 3.6.1's ST_AsEWKB of the same calls, with the SRID flag even for SRID 0, which
	// TiDB's ST_AsEWKB always writes.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_MakePoint(1, 2))), HEX(ST_AsEWKB(ST_MakePoint(1, 2, 3))), HEX(ST_AsEWKB(ST_MakePoint(1, 2, 3, 4))),
		HEX(ST_AsEWKB(ST_Point(1, 2, 4326))), HEX(ST_AsEWKB(ST_SetSRID(ST_MakePoint(1, 2, 3), 4326)))`).Check(testkit.Rows(strings.Join([]string{
		"010100002000000000000000000000F03F0000000000000040",
		"01010000A000000000000000000000F03F00000000000000400000000000000840",
		"01010000E000000000000000000000F03F000000000000004000000000000008400000000000001040",
		"0101000020E6100000000000000000F03F0000000000000040",
		"01010000A0E6100000000000000000F03F00000000000000400000000000000840"}, " ")))
	tk.MustQuery(`SELECT HEX(ST_MakePoint(1, 2)), HEX(ST_Point(1, 2)), HEX(ST_Point(1, 2, 4326)), HEX(ST_Point('1', 2, '0')), ST_SRID(ST_Point(1, 2, 3857)),
		HEX(ST_SetSRID(Point(1, 2), 4326)), HEX(ST_SetSRID(` + bare4326 + `, 0)), ST_SRID(ST_SetSRID(Point(1, 200), 12345))`).Check(testkit.Rows(strings.Join([]string{
		pointHex(0, 1, 2), pointHex(0, 1, 2), pointHex(4326, 1, 2), pointHex(0, 1, 2), "3857", pointHex(4326, 1, 2), pointHex(0, 1, 2), "12345"}, " ")))
	for _, e := range []string{
		"ST_MakePoint(NULL, 1)", "ST_MakePoint(1, 2, NULL)", "ST_MakePoint(1, 2, 3, NULL)", "ST_Point(1, NULL)", "ST_Point(1, 2, NULL)",
		"ST_Point(NULL, 2, -1)", "ST_SetSRID(NULL, 4326)", "ST_SetSRID(Point(1, 2), NULL)",
	} {
		tk.MustQuery("SELECT " + e + " IS NULL").Check(testkit.Rows("1"))
	}
	tk.MustExec("CREATE VIEW v AS SELECT ST_MakePoint(1, 2, 3) m, ST_Point(1, 2, 4326) p, ST_SetSRID(Point(1, 2), 4326) s")
	tk.MustQuery("SELECT COLUMN_NAME, DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v' ORDER BY ORDINAL_POSITION").Check(
		testkit.Rows("m point", "p point", "s geometry"))

	latitude := sqlError{code: errno.ErrGeometryParamLatitudeOutOfRange, state: "22S03"}
	longitude := sqlError{code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"}
	srid := sqlError{code: errno.ErrDataOutOfRange, state: "22003"}
	wrongArgs := sqlError{code: errno.ErrWrongArguments, state: "HY000"}
	paramCount := sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"}
	for sql, want := range map[string]sqlError{
		// TiDB only: the range is checked on 4326, where PostGIS 3.6.1 accepts POINT(1 100).
		"SELECT ST_Point(1, 100, 4326)":           latitude,
		"SELECT ST_Point(200, 1, 4326)":           longitude,
		"SELECT ST_SetSRID(Point(1, 100), 4326)":  latitude,
		"SELECT ST_Point(1, 2, -1)":               srid,
		"SELECT ST_Point(1, 2, 4294967296)":       srid,
		"SELECT ST_SetSRID(Point(1, 2), -1)":      srid,
		"SELECT ST_SetSRID('abc', 4326)":          {code: errno.ErrGISInvalidData, state: "22023"},
		"SELECT ST_MakePoint(Point(1, 1), 1)":     wrongArgs,
		"SELECT ST_Point(1, ST_MakePoint(1, 2))":  wrongArgs,
		"SELECT ST_MakePoint(1)":                  paramCount,
		"SELECT ST_MakePoint(1, 2, 3, 4, 5)":      paramCount,
		"SELECT ST_Point(1)":                      paramCount,
		"SELECT ST_Point(1, 2, 3, 4)":             paramCount,
		"SELECT ST_SetSRID(Point(1, 2))":          paramCount,
		"SELECT ST_SetSRID(Point(1, 2), 4326, 1)": paramCount,
	} {
		requireSQLError(t, tk, sql, want)
	}
	// ST_SetSRID is ST_SRID's setter, which its errors name.
	requireSQLError(t, tk, "SELECT ST_SetSRID('abc', 4326)", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_srid."})

	// Executed twice, so that the second may come from the plan cache.
	tk.MustExec("PREPARE s FROM 'SELECT HEX(ST_Point(?, ?, ?)), HEX(ST_AsEWKB(ST_MakePoint(?, ?, ?))), HEX(ST_SetSRID(ST_MakePoint(?, ?), ?))'")
	tk.MustExec("SET @x = 1, @y = 2, @z = 3, @s = 4326")
	for range 2 {
		tk.MustQuery("EXECUTE s USING @x, @y, @s, @x, @y, @z, @x, @y, @s").Check(testkit.Rows(
			pointHex(4326, 1, 2) + " 01010000A000000000000000000000F03F00000000000000400000000000000840 " + pointHex(4326, 1, 2)))
	}
}

// TestGeometryDimensions: TiDB only, as PostGIS 3.6.1, ST_HasZ, ST_HasM and ST_CoordDim read the
// root header of any geometry, empty or not.
func TestGeometryDimensions(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	tk.MustQuery(`SELECT ST_HasZ(Point(1, 2)), ST_HasM(Point(1, 2)), ST_CoordDim(Point(1, 2)),
		ST_HasZ(ST_MakePoint(1, 2, 3)), ST_HasM(ST_MakePoint(1, 2, 3)), ST_CoordDim(ST_MakePoint(1, 2, 3)),
		ST_HasZ(ST_GeomFromEWKB(` + ewkbPointM + `)), ST_HasM(ST_GeomFromEWKB(` + ewkbPointM + `)), ST_CoordDim(ST_GeomFromEWKB(` + ewkbPointM + `)),
		ST_CoordDim(ST_MakePoint(1, 2, 3, 4)), ST_CoordDim(ST_GeomFromEWKB(` + ewkbLineZM + `)),
		ST_HasZ(ST_GeomFromEWKB(` + ewkbCollectionZ + `)), ST_HasM(ST_GeomFromEWKB(` + ewkbCollectionZ + `)),
		ST_CoordDim(` + bareLine + `), ST_HasZ(` + bareZ4326 + `), ST_HasZ(NULL) IS NULL, ST_HasM(NULL) IS NULL, ST_CoordDim(NULL) IS NULL`).Check(
		testkit.Rows("0 0 2 1 0 3 0 1 3 4 4 1 0 2 1 1 1 1"))

	invalid := sqlError{code: errno.ErrGISInvalidData, state: "22023"}
	for sql, want := range map[string]sqlError{
		"SELECT ST_HasZ('abc')":              invalid,
		"SELECT ST_CoordDim(1)":              invalid,
		"SELECT ST_HasM(" + bareLon200 + ")": {code: errno.ErrGeometryParamLongitudeOutOfRange, state: "22S02"},
		"SELECT ST_HasZ()":                   {code: errno.ErrWrongParamcountToNativeFct, state: "42000"},
	} {
		requireSQLError(t, tk, sql, want)
	}
	for _, fn := range []string{"st_hasz", "st_hasm", "st_coorddim"} {
		requireSQLError(t, tk, fmt.Sprintf("SELECT %s('abc')", fn), sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function " + fn + "."})
	}
}

// TestGeometryPointResultTypes: MySQL 9.7.2 types ST_SRID(g) as a BIGINT of width 10.
func TestGeometryPointResultTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (g GEOMETRY, x DOUBLE)")
	rs, err := tk.Exec(`SELECT Point(x, x), ST_SRID(g), ST_SRID(g, 4326), ST_X(g), ST_X(g, x), ST_Y(g), ST_Y(g, x),
		ST_Latitude(g), ST_Latitude(g, x), ST_Longitude(g), ST_Longitude(g, x), ST_MakePoint(x, x, x), ST_Point(x, x, 4326),
		ST_SetSRID(g, 4326), ST_Z(g), ST_M(g), ST_HasZ(g), ST_HasM(g), ST_CoordDim(g) FROM t`)
	require.NoError(t, err)
	defer func() { require.NoError(t, rs.Close()) }()
	got := make([]string, 0, len(rs.Fields()))
	for _, f := range rs.Fields() {
		tp := f.Column.FieldType
		got = append(got, fmt.Sprintf("%s %d %d", types.TypeToStr(tp.GetType(), tp.GetCharset()), tp.GetFlen(), tp.GetDecimal()))
	}
	require.Equal(t, []string{
		"geometry -1 0", "bigint 10 0", "geometry -1 0", "double 23 -1", "geometry -1 0", "double 23 -1", "geometry -1 0",
		"double 23 -1", "geometry -1 0", "double 23 -1", "geometry -1 0", "geometry -1 0", "geometry -1 0",
		"geometry -1 0", "double 23 -1", "double 23 -1", "bigint 1 0", "bigint 1 0", "bigint 1 0",
	}, got)
}
