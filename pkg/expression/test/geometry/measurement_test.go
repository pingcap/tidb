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
// fewer than four points is 3037, before the range of its coordinates is checked.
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
	for _, g := range []string{onePointLon200, onePointLine, threePointRing, collectionOfOnePointLine} {
		requireSQLError(t, tk, "SELECT ST_Length("+g+")", sqlError{code: errno.ErrGISInvalidData, state: "22023"})
	}
	// An open ring is read; a polygon has no length.
	tk.MustQuery("SELECT ST_Length(" + openSquare + ") IS NULL").Check(testkit.Rows("1"))
}

// TestGeometryMeasurementBytes checks ST_Length on a geometry given as bytes. Bytes in the
// stored format, which a geometry cast to BINARY, a BLOB column it was copied into and a
// parameter bound to a geometry variable hold, are read as the geometry, as MySQL 9.7.2 reads
// its own format there. A root that is not little-endian in MySQL's format is ERROR 3055.
func TestGeometryMeasurementBytes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY)")
	tk.MustExec(`INSERT INTO t VALUES (2, ` + geomOf(0, "LINESTRING(0 0,3 4)") + `), (4, ` + geomOf(4326, "LINESTRING(0 0,4 3)") + `)`)
	tk.MustExec("CREATE TABLE b (id INT PRIMARY KEY, v LONGBLOB)")
	tk.MustExec("INSERT INTO b SELECT id, g FROM t")

	tk.MustQuery(`SELECT ST_Length(CAST(` + geomOf(0, "LINESTRING(0 0,3 4)") + ` AS BINARY)), ST_Length(CAST(` + geomOf(4326, "LINESTRING(0 0,4 3)") + ` AS BINARY)),
		ST_Length(CAST(g AS BINARY)) FROM t WHERE id = 2`).Check(testkit.Rows("5 555093.4785976429 5"))
	tk.MustQuery("SELECT ST_Length(v) FROM b WHERE id = 4").Check(testkit.Rows("555093.4785976429"))
	tk.MustExec("PREPARE s FROM 'SELECT ST_Length(?)'")
	tk.MustExec("SET @l = " + geomOf(0, "LINESTRING(0 0,3 4)"))
	for range 2 {
		tk.MustQuery("EXECUTE s USING @l").Check(testkit.Rows("5"))
	}

	// Bytes that do not begin with the stored format's header are read as MySQL's format,
	// SRID first, as in MySQL.
	requireSQLError(t, tk, "SELECT ST_Length('abcdefghijklmnopqrstuvwxy')", sqlError{code: errno.ErrSRSNotFound, state: "SR001"})

	// A big-endian root in MySQL's format, LINESTRING(0 0,3 4) at SRID 0, as a literal and in
	// a BLOB column, is ERROR 3055; MySQL 9.7.2 measures it.
	const bigEndianLine = "0x000000000000000002000000020000000000000000000000000000000040080000000000004010000000000000"
	tk.MustExec("INSERT INTO b VALUES (8, " + bigEndianLine + ")")
	for _, sql := range []string{"SELECT ST_Length(" + bigEndianLine + ")", "SELECT ST_Length(v) FROM b WHERE id = 8"} {
		requireSQLError(t, tk, sql, sqlError{code: errno.ErrGISDataWrongEndianess, state: "HY000"})
	}

	// 100 levels around 10,000 points: not a line, so NULL, as on MySQL 9.7.2.
	tk.MustExec("INSERT INTO t VALUES (9, ?)", nestedMultiPoint(100, 10000))
	tk.MustExec("INSERT INTO b SELECT id, g FROM t WHERE id = 9")
	tk.MustQuery("SELECT ST_Length(v) FROM b WHERE id = 9").Check(testkit.Rows("<nil>"))
}

// TestGeometryMeasurementTypes checks that ST_Length returns a nullable DOUBLE, as in MySQL,
// which sends it with the length 23 and 31 decimals.
func TestGeometryMeasurementTypes(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (g GEOMETRY)")
	rs, err := tk.Exec("SELECT ST_Length(g) FROM t")
	require.NoError(t, err)
	for _, f := range rs.Fields() {
		tp := f.Column.FieldType
		require.Equal(t, mysql.TypeDouble, tp.GetType(), f.ColumnAsName.O)
		require.Equal(t, mysql.MaxRealWidth, tp.GetFlen(), f.ColumnAsName.O)
		require.Equal(t, types.UnspecifiedLength, tp.GetDecimal(), f.ColumnAsName.O)
		require.False(t, mysql.HasNotNullFlag(tp.GetFlag()), f.ColumnAsName.O)
	}
	require.NoError(t, rs.Close())
	tk.MustExec("CREATE VIEW v AS SELECT ST_Length(" + geomOf(0, "LINESTRING(0 0, 3 4)") + ") l")
	tk.MustQuery("SELECT DATA_TYPE FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = 'test' AND TABLE_NAME = 'v'").Check(testkit.Rows("double"))
}

// TestGeometryMeasurementConditioning: cases where Andoyer's formula amplifies rounding.
func TestGeometryMeasurementConditioning(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	for _, c := range []struct {
		expr  string
		mysql float64
	}{
		{"ST_Length(" + geomOf(4326, "LINESTRING(0 90, 50 90, 50 89)") + ")", 111692.61028279923},
		{"ST_Length(" + geomOf(4326, "MULTILINESTRING((0 0, 4 3),(0 0, 8 6))") + ")", 1664315.8010008489},
	} {
		got, err := strconv.ParseFloat(tk.MustQuery("SELECT " + c.expr).Rows()[0][0].(string), 64)
		require.NoError(t, err, c.expr)
		require.Equal(t, c.mysql, got, c.expr)
	}
}
