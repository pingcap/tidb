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
	"fmt"
	"testing"

	"github.com/pingcap/errors"
	"github.com/pingcap/tidb/pkg/errno"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/session"
	"github.com/pingcap/tidb/pkg/testkit"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/stretchr/testify/require"
)

// Unless a comment says otherwise, every expected value and error below is what MySQL
// 9.7.2 returns for the same statement.

// queryErr runs sql to completion and returns its error, which may be raised when the
// statement is built or when its rows are read.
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

// geometryFunctions calls each function the I/O functions add, with valid arguments.
var geometryFunctions = map[string]string{
	"st_geomfromewkb": "ST_GeomFromEWKB(0x0101000020E6100000000000000000F03F0000000000000040)",
	"st_asewkb":       "ST_AsEWKB(0x000000000101000000000000000000F03F0000000000000040)",
}

// TestGeometryFunctionGate checks that the geometry functions exist only while
// types.GeometryEnabled is set, as in test builds; otherwise a call is ERROR 1305 and SHOW
// BUILTINS leaves them out, as before they were added.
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

// TestGeometryGeneratedColumns checks that no geometry function is allowed in a generated
// column or an expression index, which the basic design keeps out of v1.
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

func TestGeometryEWKB(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")

	// The EWKB pair is TiDB's, with no MySQL counterpart. ST_AsEWKB returns canonical input
	// byte for byte, Z and M coordinates and any SRID included.
	for _, ewkb := range []string{
		"0101000020E61000000000000000000040000000000000F03F",                 // POINT(1 2) at 4326
		"01010000A0110F0000000000000000F03F00000000000000400000000000000840", // POINT Z at 3857
		"0101000060E6100000000000000000F03F00000000000000400000000000000840", // POINT M at 4326
		"01020000200000000000000000",                                         // LINESTRING EMPTY
		"0101000020E6100000000000000000F87F000000000000F87F",                 // POINT EMPTY
	} {
		tk.MustQuery("SELECT HEX(ST_AsEWKB(ST_GeomFromEWKB(0x" + ewkb + ")))").Check(testkit.Rows(ewkb))
	}
	// Big-endian EWKB, and EWKB without an SRID, are stored as canonical EWKB.
	tk.MustQuery(`SELECT HEX(ST_AsEWKB(ST_GeomFromEWKB(0x00A000000100000F113FF000000000000040000000000000004008000000000000))),
		HEX(ST_AsEWKB(ST_GeomFromEWKB(0x0101000000000000000000F03F0000000000000040)))`).Check(testkit.Rows(
		"01010000A0110F0000000000000000F03F00000000000000400000000000000840 010100002000000000000000000000F03F0000000000000040"))
	// ST_AsEWKB also takes MySQL's binary format, and the coordinates are in stored order.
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
	requireSQLError(t, tk, "SELECT ST_AsEWKB(0x01)", sqlError{errno.ErrGISInvalidData, "22023", "Invalid GIS data provided to function st_asewkb."})
	requireSQLError(t, tk, "SELECT ST_AsEWKB(0x0000000000000000013FF00000000000004000000000000000)",
		sqlError{errno.ErrGISDataWrongEndianess, "HY000", "Geometry byte string must be little endian."})
	tk.MustQuery("SELECT ST_AsEWKB(NULL) IS NULL, ST_GeomFromEWKB(NULL) IS NULL, ST_AsEWKB(g) IS NULL FROM g").Check(testkit.Rows("1 1 0"))
	// Latitude 100 at 4326.
	requireSQLError(t, tk, "SELECT ST_GeomFromEWKB(0x0101000020E610000000000000000000000000000000005940)", sqlError{errno.ErrLatitudeOutOfRange, "22S03",
		"Latitude 100.000000 is out of range in function st_geomfromewkb. It must be within [-90.000000, 90.000000]."})
}

// TestGeometryOrdering checks that an operation that orders its operands or computes on
// them as numbers refuses a geometry with ERROR 1210, as MySQL 9.7.2 does, while every
// other operation uses a geometry as its bare value, as MySQL uses its bytes.
func TestGeometryOrdering(t *testing.T) {
	store := testkit.CreateMockStore(t)
	tk := testkit.NewTestKit(t, store)
	tk.MustExec("use test")
	tk.MustExec("CREATE TABLE t (id INT PRIMARY KEY, g GEOMETRY, h GEOMETRY, b BLOB)")
	tk.MustExec("INSERT INTO t VALUES (1, 0x000000000101000000000000000000F03F0000000000000040, 0x00000000010100000000000000000008400000000000001040, 0x01), " +
		"(2, 0xE6100000010100000000000000000018400000000000001440, " +
		"0x0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F, 0x02), (3, NULL, NULL, NULL)")
	const point11 = "ST_GeomFromEWKB(0x0101000000000000000000F03F000000000000F03F)"
	refused := func(name string, exprs ...string) {
		for _, e := range exprs {
			requireSQLError(t, tk, "SELECT "+e+" FROM t", sqlError{errno.ErrWrongArguments, "HY000", "Incorrect arguments to " + name})
		}
	}
	refused("<", "g < h", "g < 1", "1 < g", "g < b", "g < (SELECT h FROM t WHERE id = 1)",
		point11+" < ST_GeomFromEWKB(0x0101000000000000000000F03F0000000000000040)")
	refused("<=", "g <= h")
	refused(">", "g > h", "1 > g")
	refused(">=", "g >= h")
	refused("between", "g BETWEEN h AND h", "g NOT BETWEEN h AND h", "1 BETWEEN g AND h", "b BETWEEN 0x00 AND g", "g BETWEEN 1 AND 2")
	refused("greatest", "GREATEST(g, h)", "GREATEST(1, g)")
	refused("least", "LEAST(g, h)")
	refused("like", "g LIKE 'a'", "g NOT LIKE 'a'", "'a' LIKE g", "g LIKE 'a' ESCAPE '!'")
	refused("+", "g + 1", "1 + g", point11+" + 1")
	refused("-", "g - 1", "-g")
	refused("*", "g * 1")
	refused("/", "g / 1")
	refused("DIV", "g DIV 1")
	refused("%", "g % 2", "g MOD 2", "MOD(g, 2)")
	refused("|", "g | 1", "1 | g")
	refused("&", "g & 1", "g & h")
	refused("^", "g ^ 1")
	refused("~", "~g")
	refused("<<", "g << 1", "1 << g")
	refused(">>", "g >> 1")
	refused("min", "MIN(g)", "MIN(g) OVER ()")
	refused("max", "MAX(g)", "MAX(g) OVER (ORDER BY id)")
	// The math functions, CONV, FORMAT, interval arithmetic and the numeric aggregates
	// compute on every argument as a number.
	refused("abs", "ABS(g)", "ABS(COALESCE(g, h))", "ABS((SELECT g FROM t WHERE id = 1))", "ABS(ST_GeomFromEWKB(NULL))")
	refused("acos", "ACOS(g)")
	refused("asin", "ASIN(g)")
	refused("atan", "ATAN(g)", "ATAN(1, g)", "ATAN2(g, 1)")
	refused("ceiling", "CEIL(g)", "CEILING(g)")
	refused("cos", "COS(g)")
	refused("cot", "COT(g)")
	refused("degrees", "DEGREES(g)")
	refused("exp", "EXP(g)")
	refused("floor", "FLOOR(g)")
	refused("ln", "LN(g)")
	refused("log", "LOG(g)", "LOG(2, g)")
	refused("log2", "LOG2(g)")
	refused("log10", "LOG10(g)")
	refused("pow", "POW(g, 2)", "POWER(2, g)")
	refused("radians", "RADIANS(g)")
	refused("rand", "RAND(g)")
	refused("round", "ROUND(g)", "ROUND(1.5, g)")
	refused("sign", "SIGN(g)")
	refused("sin", "SIN(g)")
	refused("sqrt", "SQRT(g)")
	refused("tan", "TAN(g)")
	refused("truncate", "TRUNCATE(g, 0)")
	refused("conv", "CONV(g, 10, 2)", "CONV('10', g, 2)", "BIN(g)", "OCT(g)")
	refused("format", "FORMAT(g, 2)", "FORMAT(1.5, 2, g)")
	refused("date_add_interval", "g + INTERVAL 1 DAY", "INTERVAL 1 DAY + g", "'2020-01-01' - INTERVAL g DAY",
		"DATE_ADD(g, INTERVAL 1 DAY)", "ADDDATE('2020-01-01', g)", "SUBDATE('2020-01-01', g)", "TIMESTAMPADD(DAY, 1, g)")
	refused("sum", "SUM(g)", "SUM(DISTINCT g)", "SUM(g) OVER ()")
	refused("avg", "AVG(g)", "AVG(g) OVER ()")
	refused("std", "STD(g)", "STDDEV(g)", "STDDEV_POP(g)")
	refused("stddev_samp", "STDDEV_SAMP(g)")
	refused("variance", "VARIANCE(g)", "VAR_POP(g) OVER ()")
	refused("var_samp", "VAR_SAMP(g)")
	refused("json_arrayagg", "JSON_ARRAYAGG(g)", "JSON_ARRAYAGG(g) OVER ()")
	refused("json_objectagg", "JSON_OBJECTAGG(id, g)", "JSON_OBJECTAGG(g, 1)")
	// A quantified comparison is refused under its operator. MySQL 9.7.2 names the same
	// operator in a select list, but, in a WHERE clause, max or min for ANY and SOME, and
	// for ALL the operator it rewrites the comparison to, such as <= for > ALL.
	refused("<", "1 < ANY (SELECT g FROM t)", "g < ANY (SELECT h FROM t)", "g < ANY (SELECT b FROM t)")
	refused(">", "g > ALL (SELECT h FROM t)", "b > ANY (SELECT g FROM t)")
	refused("<=", "g <= SOME (SELECT h FROM t)")
	refused(">=", "g >= ANY (SELECT b FROM t)")
	requireSQLError(t, tk, "SELECT id FROM t WHERE g < ANY (SELECT h FROM t)", sqlError{errno.ErrWrongArguments, "HY000", "Incorrect arguments to <"})
	// The argument count is checked first.
	requireSQLError(t, tk, "SELECT GREATEST(g) FROM t", sqlError{code: errno.ErrWrongParamcountToNativeFct, state: "42000"})

	// The rest compares the bytes or does not order them, as in MySQL.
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
	// A user variable holds a geometry's bare value, a binary string, as in MySQL 9.7.2.
	tk.MustExec("SET @g = " + point11)
	tk.MustQuery("SELECT @g < @g, @g + 1, GREATEST(@g, @g) = @g, (@a := g) + 1 FROM t WHERE id = 1").Check(testkit.Rows("0 1 1 1"))
	refused("<", "@g < h", "(@a := g) < h")

	// A row holds a geometry as its bare value, so a row comparison answers, as in MySQL 9.7.2.
	tk.MustQuery("SELECT (g, id) < (h, 3) FROM t WHERE id = 1").Check(testkit.Rows("0"))
	// TiDB rewrites these into the operations above, so it refuses them where MySQL 9.7.2
	// answers: <> ANY and = ALL over a geometry, which TiDB builds from MAX, and a CAST of a
	// geometry to a number compared by BETWEEN.
	refused("max", "g <> ANY (SELECT h FROM t)", "g = ALL (SELECT h FROM t)")
	refused("between", "CAST(g AS DOUBLE) BETWEEN 1 AND 2")
	// And the planner builds a CAST in SQL without the check, so a CAST of a geometry to an
	// integer answers, where MySQL 9.7.2 refuses it with cast_as_signed, cast_as_unsigned and
	// cast_as_year.
	tk.MustQuery("SELECT CAST(g AS SIGNED), CAST(g AS UNSIGNED), CAST(g AS YEAR) FROM t WHERE id = 1").Check(testkit.Rows("0 0 0"))

	// ORDER BY sorts the bare value, SRID first, as MySQL 9.7.2 sorts its bytes.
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
