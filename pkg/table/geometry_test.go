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

package table

import (
	"encoding/hex"
	"fmt"
	"testing"

	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	field_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func geometryColumn(subtype field_types.GeometryType, srid *uint32) *model.ColumnInfo {
	col := &model.ColumnInfo{
		Name:      ast.NewCIStr("g"),
		FieldType: *types.NewFieldType(mysql.TypeGeometry),
		State:     model.StatePublic,
	}
	col.FieldType.SetGeometryType(subtype)
	col.SetCharset(charset.CharsetBin)
	col.SetCollate(charset.CollationBin)
	if srid != nil {
		col.HasSRID, col.SRID = true, *srid
	}
	return col
}

func mustUnhex(t *testing.T, s string) []byte {
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	return b
}

func TestCastGeometryValue(t *testing.T) {
	srid0, srid4326 := uint32(0), uint32(4326)
	anyGeometry := geometryColumn(field_types.GeomGeometry, nil)
	geometryType := &anyGeometry.FieldType
	blobType := types.NewFieldType(mysql.TypeBlob)

	// The bare value, MySQL's binary format as MySQL 9.7.2 returns each value for a bare
	// SELECT, and the stored format: the version byte and the bare value.
	const (
		point0       = "000000000101000000000000000000F03F0000000000000040"
		storedPoint0 = "01" + point0
		// POINT(1 2) at 4326, latitude 1 and longitude 2.
		point4326       = "E610000001010000000000000000000040000000000000F03F"
		storedPoint4326 = "01" + point4326
	)
	for _, c := range []struct {
		mysqlHex, storedHex string
		col                 *model.ColumnInfo
	}{
		{point0, storedPoint0, anyGeometry},
		{point0, storedPoint0, geometryColumn(field_types.GeomPoint, &srid0)},
		{point4326, storedPoint4326, anyGeometry},
		{point4326, storedPoint4326, geometryColumn(field_types.GeomPoint, &srid4326)},
	} {
		for _, srcType := range []*types.FieldType{nil, blobType} {
			got, err := CastGeometryValue(types.NewBytesDatum(mustUnhex(t, c.mysqlHex)), srcType, c.col)
			require.NoError(t, err)
			require.Equal(t, mustUnhex(t, c.storedHex), got.GetBytes())
			// A stored value is checked by its header and returned as it is.
			again, err := CastGeometryValue(got, geometryType, c.col)
			require.NoError(t, err)
			require.Equal(t, got.GetBytes(), again.GetBytes())
			// CastValue takes the stored value unchanged.
			casted, err := CastColumnValue(mock.NewContext(), got, c.col, false, false)
			require.NoError(t, err)
			require.Equal(t, got.GetBytes(), casted.GetBytes())
		}
	}

	// A string literal holds the same bytes.
	got, err := CastGeometryValue(types.NewStringDatum(string(mustUnhex(t, point0))), nil, anyGeometry)
	require.NoError(t, err)
	require.Equal(t, mustUnhex(t, storedPoint0), got.GetBytes())

	// NULL and a column of another type are left alone.
	got, err = CastGeometryValue(types.Datum{}, nil, anyGeometry)
	require.NoError(t, err)
	require.True(t, got.IsNull())
	blobCol := &model.ColumnInfo{FieldType: *types.NewFieldType(mysql.TypeBlob)}
	got, err = CastGeometryValue(types.NewBytesDatum([]byte{1, 2}), nil, blobCol)
	require.NoError(t, err)
	require.Equal(t, []byte{1, 2}, got.GetBytes())

	// Each subtype takes only its own type, GEOMETRYCOLLECTION also takes the MULTI*
	// types, and GEOMETRY takes them all, as in MySQL 9.7.2.
	values := []struct {
		typ      field_types.GeometryType
		mysqlHex string
	}{
		{field_types.GeomPoint, point0},
		{field_types.GeomLineString, "0000000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"},
		{field_types.GeomPolygon, "000000000103000000010000000400000000000000000000000000000000000000000000000000F03F0000000000000000000000000000F03F000000000000F03F00000000000000000000000000000000"},
		{field_types.GeomMultiPoint, "000000000104000000010000000101000000000000000000F03F0000000000000040"},
		{field_types.GeomMultiLineString, "0000000001050000000100000001020000000200000000000000000000000000000000000000000000000000F03F000000000000F03F"},
		{field_types.GeomMultiPolygon, "000000000106000000010000000103000000010000000400000000000000000000000000000000000000000000000000F03F0000000000000000000000000000F03F000000000000F03F00000000000000000000000000000000"},
		{field_types.GeomGeometryCollection, "000000000107000000010000000101000000000000000000F03F0000000000000040"},
		{field_types.GeomGeometryCollection, "00000000010700000000000000"},
	}
	for colType := field_types.GeomGeometry; colType <= field_types.GeomGeometryCollection; colType++ {
		col := geometryColumn(colType, nil)
		for _, v := range values {
			fits := colType == field_types.GeomGeometry || colType == v.typ ||
				(colType == field_types.GeomGeometryCollection && v.typ >= field_types.GeomMultiPoint)
			msg := fmt.Sprintf("%s into %s", v.typ, colType)
			b := mustUnhex(t, v.mysqlHex)
			stored := geocodec.BareToStored(b)
			for _, in := range []struct {
				val     []byte
				srcType *types.FieldType
			}{{b, nil}, {stored, geometryType}} {
				got, err := CastGeometryValue(types.NewBytesDatum(in.val), in.srcType, col)
				if fits {
					require.NoError(t, err, msg)
					require.Equal(t, stored, got.GetBytes(), msg)
				} else {
					require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%s: %v", msg, err)
				}
			}
		}
	}

	// A geometry of another SRID than the column's is 3643. The SRID attribute 0 counts,
	// and the SRID is checked before the coordinates are.
	for _, c := range []struct {
		mysqlHex  string
		srid      uint32
		valueSRID uint32
	}{
		{point0, srid4326, 0},
		{point4326, srid0, 4326},
		// Latitude 100 at 4326.
		{"E6100000010100000000000000000000400000000000005940", srid0, 4326},
	} {
		col := geometryColumn(field_types.GeomGeometry, &c.srid)
		_, err := CastGeometryValue(types.NewBytesDatum(mustUnhex(t, c.mysqlHex)), nil, col)
		require.True(t, types.ErrWrongSRIDForColumn.Equal(err), "%v", err)
		require.EqualError(t, err, fmt.Sprintf("[types:3643]The SRID of the geometry does not match the SRID of the column 'g'. "+
			"The SRID of the geometry is %d, but the SRID of the column is %d. "+
			"Consider changing the SRID of the geometry or the SRID property of the column.", c.valueSRID, c.srid))
		stored := geocodec.BareToStored(mustUnhex(t, c.mysqlHex))
		_, err = CastGeometryValue(types.NewBytesDatum(stored), geometryType, col)
		require.True(t, types.ErrWrongSRIDForColumn.Equal(err), "%v", err)
	}

	// On 4326 a latitude is within [-90, 90] and a longitude within [-180, 180]. An SRID
	// outside the catalog is stored as it is, without a range check.
	for _, ok := range []string{
		"E6100000010100000000000000008066C000000000008056C0", // longitude -180, latitude -90
		"E6100000010100000000000000008066400000000000805640", // longitude 180, latitude 90
		"39300000010100000000000000000069C00000000000005940", // SRID 12345, (-200, 100)
	} {
		_, err := CastGeometryValue(types.NewBytesDatum(mustUnhex(t, ok)), nil, anyGeometry)
		require.NoError(t, err, ok)
	}

	// Anything that is not a valid MySQL value is 1416, as MySQL 9.7.2 returns for each of
	// these except NaN, infinite and out-of-range coordinates, which MySQL stores.
	for _, bad := range []string{
		"",
		"00000000",
		point0[:len(point0)-2], // a byte short
		point0 + "00",          // a byte long
		"0000000000000000013FF00000000000004000000000000000", // big-endian WKB
		"000000000101000000000000000000F87F0000000000000040", // NaN
		"000000000101000000000000000000F07F0000000000000040", // infinity
		"E6100000010100000000000000000000400000000000005940", // latitude 100 at 4326
		"E610000001010000000000000000006940000000000000F03F", // longitude 200 at 4326
		// Latitude 100 at 4326 in an interior ring only, which MySQL 9.7.2's functions
		// reject too (ERROR 3617).
		"E61000000103000000020000000400000000000000000000000000000000000000000000000000F03F0000000000000000000000000000F03F000000000000F03F00000000000000000000000000000000040000009A9999999999C93F9A9999999999C93F9A9999999999C93F00000000000059409A9999999999D93F9A9999999999D93F9A9999999999C93F9A9999999999C93F",
		// A linestring of one point and a polygon ring of three, as MySQL 9.7.2 rejects them.
		"0000000001020000000100000000000000000000000000000000000000",
		"00000000010300000001000000030000000000000000000000000000000000000000000000000000F03F00000000000000000000000000000000",
	} {
		_, err := CastGeometryValue(types.NewBytesDatum(mustUnhex(t, bad)), nil, anyGeometry)
		require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%s: %v", bad, err)
	}
	for _, bad := range []types.Datum{types.NewIntDatum(1), types.NewStringDatum("POINT(1 2)")} {
		_, err := CastGeometryValue(bad, nil, anyGeometry)
		require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%v: %v", bad, err)
	}
	// MySQL's format is not a stored value.
	_, err = CastGeometryValue(types.NewBytesDatum(mustUnhex(t, point0)), geometryType, anyGeometry)
	require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%v", err)

	// The bare value also holds what MySQL's format cannot: Z, M and empty geometries.
	for _, bare := range []string{
		"E61000000101000080000000000000F03F00000000000000400000000000000840", // POINT Z(1 2 3) at 4326
		"00000000010200000000000000",                                         // LINESTRING EMPTY
	} {
		got, err := CastGeometryValue(types.NewBytesDatum(mustUnhex(t, bare)), nil, anyGeometry)
		require.NoError(t, err, bare)
		require.Equal(t, geocodec.BareToStored(mustUnhex(t, bare)), got.GetBytes())
	}
	// Bytes in the stored format are not a bare value.
	for _, srcType := range []*types.FieldType{nil, blobType} {
		_, err = CastGeometryValue(types.NewBytesDatum(mustUnhex(t, storedPoint0)), srcType, anyGeometry)
		require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%v", err)
	}

	// A GEOMETRY value written into another column is the bare value.
	got, err = CastGeometryValue(types.NewBytesDatum(mustUnhex(t, storedPoint0)), geometryType, blobCol)
	require.NoError(t, err)
	require.Equal(t, mustUnhex(t, point0), got.GetBytes())

	// For the value of an expression, the expression's type is asked for once, to tell a
	// GEOMETRY value, and never for a prepared-statement parameter, which builds its type
	// on every call.
	expr := &typeCounter{Constant: &expression.Constant{Value: types.NewBytesDatum(mustUnhex(t, point0)), RetType: blobType}}
	evalCtx := mock.NewContext().GetExprCtx().GetEvalCtx()
	got, err = CastGeometryExprValue(evalCtx, expr.Value, expr, blobCol)
	require.NoError(t, err)
	require.Equal(t, mustUnhex(t, point0), got.GetBytes())
	require.Equal(t, 1, expr.calls)
	got, err = CastGeometryExprValue(evalCtx, expr.Value, expr, anyGeometry)
	require.NoError(t, err)
	require.Equal(t, mustUnhex(t, storedPoint0), got.GetBytes())
	require.Equal(t, 2, expr.calls)
	param := &expression.Constant{Value: types.NewBytesDatum(mustUnhex(t, point0)), RetType: blobType, ParamMarker: &expression.ParamMarker{}}
	got, err = CastGeometryExprValue(evalCtx, param.Value, param, blobCol)
	require.NoError(t, err)
	require.Equal(t, mustUnhex(t, point0), got.GetBytes())
}

// typeCounter is an expression that counts the calls of GetType.
type typeCounter struct {
	*expression.Constant
	calls int
}

func (c *typeCounter) GetType(ctx expression.EvalContext) *types.FieldType {
	c.calls++
	return c.Constant.GetType(ctx)
}
