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
	"github.com/pingcap/tidb/pkg/expression"
	"github.com/pingcap/tidb/pkg/meta/model"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	field_types "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
)

// CastGeometryValue prepares val, a value a statement or a file gives for the column col,
// ahead of CastValue. For a geometry column it returns the stored value, after checking
// that val is a geometry of the column's subtype and SRID; for any other column it strips
// the version byte off a GEOMETRY-typed value, so the column gets the bare value.
//
// srcType is the type of the expression val comes from, nil for a field read from a file.
// A GEOMETRY-typed value is already stored; anything else is a bare value from a client,
// checked by geocodec.ParseColumnValue, and on a geographic SRS its coordinates must be
// in range.
//
// A value that is not a valid geometry of the column's subtype is ERROR 1416, and one of
// another SRID than the column's is ERROR 3643, as in MySQL. Neither depends on the SQL
// mode or IGNORE, also as in MySQL, so callers return them as they are; see
// IsGeometryValueError.
func CastGeometryValue(val types.Datum, srcType *types.FieldType, col *model.ColumnInfo) (types.Datum, error) {
	fromGeometry := srcType != nil && srcType.GetType() == mysql.TypeGeometry
	if val.IsNull() || col.GetType() != mysql.TypeGeometry && !fromGeometry {
		return val, nil
	}
	b, err := val.ToBytes()
	if err != nil {
		return val, types.ErrCantCreateGeometryObject.GenWithStackByArgs()
	}
	if col.GetType() != mysql.TypeGeometry {
		bare, err := geocodec.StoredToBare(b)
		if err != nil {
			return val, types.ErrCantCreateGeometryObject.GenWithStackByArgs()
		}
		return types.NewBytesDatum(bare), nil
	}
	var (
		bare []byte
		srid uint32
		typ  geocodec.Type
		sum  geocodec.Summary
	)
	if fromGeometry {
		if bare, err = geocodec.StoredToBare(b); err == nil {
			srid, typ, err = geocodec.Header(bare)
		}
	} else if bare, srid, sum, err = geocodec.ParseColumnValue(b); err == nil {
		typ = sum.Type
	}
	if err != nil || !geometryTypeFits(col.FieldType.GetGeometryType(), typ) {
		return val, types.ErrCantCreateGeometryObject.GenWithStackByArgs()
	}
	if col.HasSRID && srid != col.SRID {
		return val, types.ErrWrongSRIDForColumn.GenWithStackByArgs(col.Name.O, srid, col.SRID)
	}
	if fromGeometry {
		return val, nil
	}
	if env := sum.Envelope; env.NotEmpty &&
		geosrs.CheckEnvelope(srid, env.MinX, env.MinY, env.MaxX, env.MaxY) != nil {
		return val, types.ErrCantCreateGeometryObject.GenWithStackByArgs()
	}
	return types.NewBytesDatum(geocodec.BareToStored(bare)), nil
}

// CastGeometryExprValue is CastGeometryValue for val, the value of expr. It asks expr
// for its type only when the type can matter, since the type of a prepared-statement
// parameter is built anew on every call, which INSERT and UPDATE would otherwise pay for
// every value of every row.
func CastGeometryExprValue(ctx expression.EvalContext, val types.Datum, expr expression.Expression, col *model.ColumnInfo) (types.Datum, error) {
	if col.GetType() != mysql.TypeGeometry && !isGeometryExpr(ctx, expr) {
		return val, nil
	}
	return CastGeometryValue(val, expr.GetType(ctx), col)
}

// isGeometryExpr reports whether expr is typed GEOMETRY. A prepared-statement parameter
// never is.
func isGeometryExpr(ctx expression.EvalContext, expr expression.Expression) bool {
	if c, ok := expr.(*expression.Constant); ok && c.ParamMarker != nil {
		return false
	}
	return expr.GetType(ctx).GetType() == mysql.TypeGeometry
}

// IsGeometryValueError reports whether err is an error CastGeometryValue returns for a
// value that is no geometry of its column, which neither the SQL mode nor IGNORE turns
// into a warning.
func IsGeometryValueError(err error) bool {
	return types.ErrCantCreateGeometryObject.Equal(err) || types.ErrWrongSRIDForColumn.Equal(err)
}

// geometryTypeFits reports whether a geometry of type typ can be stored in a column of
// subtype colType. GEOMETRY takes any type, GEOMETRYCOLLECTION also takes the MULTI*
// types, and every other subtype takes only its own type, as in MySQL.
func geometryTypeFits(colType field_types.GeometryType, typ geocodec.Type) bool {
	switch colType {
	case field_types.GeomGeometry:
		return true
	case field_types.GeomPoint:
		return typ == geocodec.TypePoint
	case field_types.GeomLineString:
		return typ == geocodec.TypeLineString
	case field_types.GeomPolygon:
		return typ == geocodec.TypePolygon
	case field_types.GeomMultiPoint:
		return typ == geocodec.TypeMultiPoint
	case field_types.GeomMultiLineString:
		return typ == geocodec.TypeMultiLineString
	case field_types.GeomMultiPolygon:
		return typ == geocodec.TypeMultiPolygon
	case field_types.GeomGeometryCollection:
		switch typ {
		case geocodec.TypeGeometryCollection, geocodec.TypeMultiPoint, geocodec.TypeMultiLineString, geocodec.TypeMultiPolygon:
			return true
		}
	}
	return false
}
