// Copyright 2019 PingCAP, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package types_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/format"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	// import parser_driver
	_ "github.com/pingcap/tidb/pkg/parser/test_driver"
	. "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/stretchr/testify/require"
)

func TestFieldType(t *testing.T) {
	ft := NewFieldType(mysql.TypeDuration)
	require.Equal(t, UnspecifiedLength, ft.GetFlen())
	require.Equal(t, UnspecifiedLength, ft.GetDecimal())
	ft.SetDecimal(5)
	require.Equal(t, "time(5)", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeLong)
	ft.SetFlen(5)
	ft.SetFlag(mysql.UnsignedFlag | mysql.ZerofillFlag)
	require.Equal(t, "int(5) UNSIGNED ZEROFILL", ft.String())
	require.Equal(t, "int(5) unsigned", ft.InfoSchemaStr())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeFloat)
	ft.SetFlen(12)   // Default
	ft.SetDecimal(3) // Not Default
	require.Equal(t, "float(12,3)", ft.String())
	ft = NewFieldType(mysql.TypeFloat)
	ft.SetFlen(12)    // Default
	ft.SetDecimal(-1) // Default
	require.Equal(t, "float", ft.String())
	ft = NewFieldType(mysql.TypeFloat)
	ft.SetFlen(5)     // Not Default
	ft.SetDecimal(-1) // Default
	require.Equal(t, "float", ft.String())
	ft = NewFieldType(mysql.TypeFloat)
	ft.SetFlen(7)    // Not Default
	ft.SetDecimal(3) // Not Default
	require.Equal(t, "float(7,3)", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeDouble)
	ft.SetFlen(22)   // Default
	ft.SetDecimal(3) // Not Default
	require.Equal(t, "double(22,3)", ft.String())
	ft = NewFieldType(mysql.TypeDouble)
	ft.SetFlen(22)    // Default
	ft.SetDecimal(-1) // Default
	require.Equal(t, "double", ft.String())
	ft = NewFieldType(mysql.TypeDouble)
	ft.SetFlen(5)     // Not Default
	ft.SetDecimal(-1) // Default
	require.Equal(t, "double", ft.String())
	ft = NewFieldType(mysql.TypeDouble)
	ft.SetFlen(7)    // Not Default
	ft.SetDecimal(3) // Not Default
	require.Equal(t, "double(7,3)", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeBlob)
	ft.SetFlen(10)
	ft.SetCharset("UTF8")
	ft.SetCollate("UTF8_UNICODE_GI")
	require.Equal(t, "text CHARACTER SET UTF8 COLLATE UTF8_UNICODE_GI", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeVarchar)
	ft.SetFlen(10)
	ft.AddFlag(mysql.BinaryFlag)
	require.Equal(t, "varchar(10) BINARY", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeString)
	ft.SetCharset(charset.CharsetBin)
	ft.AddFlag(mysql.BinaryFlag)
	require.Equal(t, "binary(1)", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeEnum)
	ft.SetElems([]string{"a", "b"})
	require.Equal(t, "enum('a','b')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeEnum)
	ft.SetElems([]string{"'a'", "'b'"})
	require.Equal(t, "enum('''a''','''b''')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeEnum)
	ft.SetElems([]string{"a\nb", "a\tb", "a\rb"})
	require.Equal(t, "enum('a\\nb','a\tb','a\\rb')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeEnum)
	ft.SetElems([]string{"a\nb", "a'\t\r\nb", "a\rb"})
	require.Equal(t, "enum('a\\nb','a''	\\r\\nb','a\\rb')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeEnum)
	ft.SetElems([]string{"a\\b", "\\N", "a\\'b", "a\\", "a\x00b"})
	require.Equal(t, "enum('a\\\\b','\\\\N','a\\\\''b','a\\\\','a\\0b')", ft.CompactStr())
	require.Equal(t, "enum('a\\\\b','\\\\N','a\\\\''b','a\\\\','a\\0b')", ft.InfoSchemaStr())
	require.Equal(t, "enum('a\\\\b','\\\\N','a\\\\''b','a\\\\','a\\0b')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeSet)
	ft.SetElems([]string{"a", "b"})
	require.Equal(t, "set('a','b')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeSet)
	ft.SetElems([]string{"'a'", "'b'"})
	require.Equal(t, "set('''a''','''b''')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeSet)
	ft.SetElems([]string{"a\nb", "a'\t\r\nb", "a\rb"})
	require.Equal(t, "set('a\\nb','a''	\\r\\nb','a\\rb')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeSet)
	ft.SetElems([]string{"a'\nb", "a'b\tc"})
	require.Equal(t, "set('a''\\nb','a''b	c')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeSet)
	ft.SetElems([]string{"a\\b", "\\N", "a\\'b", "a\\", "a\x00b"})
	require.Equal(t, "set('a\\\\b','\\\\N','a\\\\''b','a\\\\','a\\0b')", ft.CompactStr())
	require.Equal(t, "set('a\\\\b','\\\\N','a\\\\''b','a\\\\','a\\0b')", ft.InfoSchemaStr())
	require.Equal(t, "set('a\\\\b','\\\\N','a\\\\''b','a\\\\','a\\0b')", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeTimestamp)
	ft.SetFlen(8)
	ft.SetDecimal(2)
	require.Equal(t, "timestamp(2)", ft.String())
	require.False(t, HasCharset(ft))
	ft = NewFieldType(mysql.TypeTimestamp)
	ft.SetFlen(8)
	ft.SetDecimal(0)
	require.Equal(t, "timestamp", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeDatetime)
	ft.SetFlen(8)
	ft.SetDecimal(2)
	require.Equal(t, "datetime(2)", ft.String())
	require.False(t, HasCharset(ft))
	ft = NewFieldType(mysql.TypeDatetime)
	ft.SetFlen(8)
	ft.SetDecimal(0)
	require.Equal(t, "datetime", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeDate)
	ft.SetFlen(8)
	ft.SetDecimal(2)
	require.Equal(t, "date", ft.String())
	require.False(t, HasCharset(ft))
	ft = NewFieldType(mysql.TypeDate)
	ft.SetFlen(8)
	ft.SetDecimal(0)
	require.Equal(t, "date", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeYear)
	ft.SetFlen(4)
	ft.SetDecimal(0)
	require.Equal(t, "year(4)", ft.String())
	require.False(t, HasCharset(ft))
	ft = NewFieldType(mysql.TypeYear)
	ft.SetFlen(2)
	ft.SetDecimal(2)
	require.Equal(t, "year(2)", ft.String())
	require.False(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeVarchar)
	ft.SetFlen(0)
	ft.SetDecimal(0)
	require.Equal(t, "varchar(0)", ft.String())
	require.True(t, HasCharset(ft))

	ft = NewFieldType(mysql.TypeString)
	ft.SetFlen(0)
	ft.SetDecimal(0)
	require.Equal(t, "char(0)", ft.String())
	require.True(t, HasCharset(ft))
}

func TestUpdateFlenAndDecimalUnderLimit(t *testing.T) {
	tests := []struct {
		flen, decimal, deltaDecimal, deltaFlen int
		wantFlen, wantDecimal                  int
	}{
		{15, 2, 4, 4, 19, 6},
		{40, 26, 4, 4, 44, 30},
		{40, 27, 4, 4, 44, 30},
		{40, 30, 4, 4, 44, 30},
		{40, 30, 30, 30, 65, 30},
		{40, 30, 0, 22, 62, 30},
		{UnspecifiedLength, 30, 4, 4, 65, 30},
		{10, UnspecifiedLength, 4, 4, 44, 30},
		{UnspecifiedLength, UnspecifiedLength, 4, 4, 65, 30},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprintf("%d_%d_%d_%d", tt.flen, tt.decimal, tt.deltaDecimal, tt.deltaFlen), func(t *testing.T) {
			old := NewFieldType(mysql.TypeNewDecimal)
			old.SetFlen(tt.flen)
			old.SetDecimal(tt.decimal)
			ft := NewFieldType(mysql.TypeNewDecimal)
			ft.UpdateFlenAndDecimalUnderLimit(old, tt.deltaDecimal, tt.deltaFlen)
			require.Equal(t, tt.wantFlen, ft.GetFlen())
			require.Equal(t, tt.wantDecimal, ft.GetDecimal())
		})
	}
}

func TestHasCharsetFromStmt(t *testing.T) {
	template := "CREATE TABLE t(a %s)"

	types := []struct {
		strType    string
		hasCharset bool
	}{
		{"int", false},
		{"real", false},
		{"float", false},
		{"bit", false},
		{"bool", false},
		{"char(1)", true},
		{"national char(1)", true},
		{"binary", false},
		{"varchar(1)", true},
		{"national varchar(1)", true},
		{"varbinary(1)", false},
		{"year", false},
		{"date", false},
		{"time", false},
		{"datetime", false},
		{"timestamp", false},
		{"blob", false},
		{"tinyblob", false},
		{"mediumblob", false},
		{"longblob", false},
		{"bit", false},
		{"text", true},
		{"tinytext", true},
		{"mediumtext", true},
		{"longtext", true},
		{"json", false},
		{"geometry", false},
		{"point", false},
		{"enum('1')", true},
		{"set('1')", true},
	}

	p := parser.New()
	for _, typ := range types {
		sql := fmt.Sprintf(template, typ.strType)
		stmt, err := p.ParseOneStmt(sql, "", "")
		require.NoError(t, err)

		col := stmt.(*ast.CreateTableStmt).Cols[0]
		require.Equal(t, typ.hasCharset, HasCharset(col.Tp))
	}
}

func TestEnumSetFlen(t *testing.T) {
	p := parser.New()
	cases := []struct {
		sql string
		ex  int
	}{
		{"enum('a')", 1},
		{"enum('a', 'b')", 1},
		{"enum('a', 'bb')", 2},
		{"enum('a', 'b', 'c')", 1},
		{"enum('a', 'bb', 'c')", 2},
		{"enum('a', 'bb', 'c')", 2},
		{"enum('')", 0},
		{"enum('a', '')", 1},
		{"set('a')", 1},
		{"set('a', 'b')", 3},
		{"set('a', 'bb')", 4},
		{"set('a', 'b', 'c')", 5},
		{"set('a', 'bb', 'c')", 6},
		{"set('')", 0},
		{"set('a', '')", 2},
	}

	for _, ca := range cases {
		stmt, err := p.ParseOneStmt(fmt.Sprintf("create table t (e %v)", ca.sql), "", "")
		require.NoError(t, err)
		col := stmt.(*ast.CreateTableStmt).Cols[0]
		require.Equal(t, ca.ex, col.Tp.GetFlen())
	}
}

func TestFieldTypeEqual(t *testing.T) {
	// tp not equal
	ft1 := NewFieldType(mysql.TypeDouble)
	ft2 := NewFieldType(mysql.TypeFloat)
	require.Equal(t, false, ft1.Equal(ft2))

	// decimal not equal
	ft2 = NewFieldType(mysql.TypeDouble)
	ft2.SetDecimal(5)
	require.Equal(t, false, ft1.Equal(ft2))

	// flen not equal and decimal not -1
	ft1.SetDecimal(5)
	ft1.SetFlen(22)
	require.Equal(t, false, ft1.Equal(ft2))

	// flen equal
	ft2.SetFlen(22)
	require.Equal(t, true, ft1.Equal(ft2))

	// decimal is -1
	ft1.SetDecimal(-1)
	ft2.SetDecimal(-1)
	ft1.SetFlen(23)
	require.Equal(t, true, ft1.Equal(ft2))
}

func TestCompactStr(t *testing.T) {
	cases := []struct {
		t     byte   // Field Type
		flen  int    // Field Length
		flags uint   // Field Flags, e.g. ZEROFILL
		e1    string // Expected string with TiDBStrictIntegerDisplayWidth disabled
		e2    string // Expected string with TiDBStrictIntegerDisplayWidth enabled
	}{
		// TINYINT(1) is considered a bool by connectors, this should always display
		// the display length.
		{mysql.TypeTiny, 1, 0, `tinyint(1)`, `tinyint(1)`},
		{mysql.TypeTiny, 2, 0, `tinyint(2)`, `tinyint`},

		// If the ZEROFILL flag is set the display length should not be hidden.
		{mysql.TypeLong, 10, 0, `int(10)`, `int`},
		{mysql.TypeLong, 10, mysql.ZerofillFlag, `int(10)`, `int(10)`},
	}
	for _, cc := range cases {
		ft := NewFieldType(cc.t)
		ft.SetFlen(cc.flen)
		ft.SetFlag(cc.flags)

		TiDBStrictIntegerDisplayWidth = false
		require.Equal(t, cc.e1, ft.CompactStr())

		TiDBStrictIntegerDisplayWidth = true
		require.Equal(t, cc.e2, ft.CompactStr())
	}
}

func TestGeometryFieldType(t *testing.T) {
	p := parser.New()
	stmt, err := p.ParseOneStmt("create table t (a geometry, b point, c linestring, d polygon, e multipoint, f multilinestring, g multipolygon, h geometrycollection, i geomcollection)", "", "")
	require.NoError(t, err)
	expected := []struct {
		geo  GeometryType
		name string
	}{
		{GeomGeometry, "geometry"},
		{GeomPoint, "point"},
		{GeomLineString, "linestring"},
		{GeomPolygon, "polygon"},
		{GeomMultiPoint, "multipoint"},
		{GeomMultiLineString, "multilinestring"},
		{GeomMultiPolygon, "multipolygon"},
		{GeomGeometryCollection, "geomcollection"},
		{GeomGeometryCollection, "geomcollection"},
	}
	cols := stmt.(*ast.CreateTableStmt).Cols
	require.Len(t, cols, len(expected))
	for i, col := range cols {
		ft := col.Tp
		require.Equal(t, mysql.TypeGeometry, ft.GetType())
		require.Equal(t, expected[i].geo, ft.GetGeometryType())
		require.Equal(t, charset.CharsetBin, ft.GetCharset())
		require.Equal(t, charset.CollationBin, ft.GetCollate())
		require.True(t, mysql.HasBinaryFlag(ft.GetFlag()))
		require.Equal(t, expected[i].name, ft.CompactStr())
		require.Equal(t, expected[i].name, ft.InfoSchemaStr())

		require.True(t, ft.Equal(ft.Clone()))
		require.True(t, ft.Equals(ft.DeepCopy()))

		// The subtype is persisted, omitted for GEOMETRY.
		b, err := json.Marshal(ft)
		require.NoError(t, err)
		var restored FieldType
		require.NoError(t, json.Unmarshal(b, &restored))
		require.True(t, ft.Equal(&restored), string(b))
		var raw map[string]any
		require.NoError(t, json.Unmarshal(b, &raw))
		subtype, ok := raw["Subtype"]
		if ft.GetGeometryType() == GeomGeometry {
			require.False(t, ok, string(b))
		} else {
			require.Equal(t, float64(ft.GetGeometryType()), subtype, string(b))
		}
	}

	geometry, point := cols[0].Tp, cols[1].Tp
	require.False(t, geometry.Equal(point))
	require.False(t, geometry.Equals(point))

	// Changing the type drops the subtype.
	ft := point.Clone()
	ft.SetType(mysql.TypeBlob)
	ft.SetType(mysql.TypeGeometry)
	require.Equal(t, GeomGeometry, ft.GetGeometryType())
}

func TestEnumSetRestore(t *testing.T) {
	elems := []string{"plain", "h\\i", "\\N", "a'b", "a\\'b", "a\\", `a\"b`}
	p := parser.New()

	for _, tc := range []struct {
		tp       byte
		typeName string
	}{
		{mysql.TypeEnum, "ENUM"},
		{mysql.TypeSet, "SET"},
	} {
		ft := NewFieldType(tc.tp)
		ft.SetElems(elems)

		for _, fc := range []struct {
			name     string
			flags    format.RestoreFlags
			expected string
		}{
			{
				name:     "default flags",
				flags:    format.DefaultRestoreFlags,
				expected: tc.typeName + `('plain','h\\i','\\N','a''b','a\\''b','a\\','a\\"b')`,
			},
			{
				name:     "double-quoted string flags",
				flags:    format.RestoreStringDoubleQuotes | format.RestoreKeyWordUppercase | format.RestoreNameBackQuotes,
				expected: tc.typeName + `("plain","h\\i","\\N","a'b","a\\'b","a\\","a\\""b")`,
			},
		} {
			t.Run(tc.typeName+"/"+fc.name, func(t *testing.T) {
				var sb strings.Builder
				require.NoError(t, ft.Restore(format.NewRestoreCtx(fc.flags, &sb)))
				require.Equal(t, fc.expected, sb.String())

				stmt, err := p.ParseOneStmt("CREATE TABLE t (c "+sb.String()+")", "", "")
				require.NoError(t, err)
				createStmt, ok := stmt.(*ast.CreateTableStmt)
				require.True(t, ok)
				reparsed := createStmt.Cols[0].Tp
				require.Equal(t, elems, reparsed.GetElems())
			})
		}
	}
}
