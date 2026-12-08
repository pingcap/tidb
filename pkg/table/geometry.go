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

// CastValueIfGeometry converts val for col ahead of CastValue: into the stored format for a
// geometry column, checked against its subtype and 4326's range (1416) and SRID (3643);
// into the bare value for another column. srcType is val's type, nil for a field read
// from a file; a value not typed GEOMETRY is a bare value from a client.
func CastValueIfGeometry(val types.Datum, srcType *types.FieldType, col *model.ColumnInfo) (types.Datum, error) {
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
		typ  geocodec.GeomType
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

// CastExprValueIfGeometry is CastValueIfGeometry for the value of expr. It skips expr's type
// where it cannot matter, since a parameter's type is built anew on every call.
func CastExprValueIfGeometry(ctx expression.EvalContext, val types.Datum, expr expression.Expression, col *model.ColumnInfo) (types.Datum, error) {
	if col.GetType() != mysql.TypeGeometry && !isGeometryExpr(ctx, expr) {
		return val, nil
	}
	return CastValueIfGeometry(val, expr.GetType(ctx), col)
}

// isGeometryExpr is false for a parameter, which is never typed GEOMETRY.
func isGeometryExpr(ctx expression.EvalContext, expr expression.Expression) bool {
	if c, ok := expr.(*expression.Constant); ok && c.ParamMarker != nil {
		return false
	}
	return expr.GetType(ctx).GetType() == mysql.TypeGeometry
}

// IsGeometryValueError reports whether err is CastValueIfGeometry's 1416 or 3643, which the
// SQL mode and IGNORE leave errors, as in MySQL.
func IsGeometryValueError(err error) bool {
	return types.ErrCantCreateGeometryObject.Equal(err) || types.ErrWrongSRIDForColumn.Equal(err)
}

// geometryTypeFits follows MySQL: GEOMETRYCOLLECTION also takes the MULTI* types.
func geometryTypeFits(colType field_types.GeometryType, typ geocodec.GeomType) bool {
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
