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

// CastValueIfGeometry must run before CastValue whenever val goes into col:
//   - into a geometry column: a val whose srcType is GEOMETRY is in the stored format and is
//     only checked; any other val, nil srcType included, is bare, and is parsed, checked and
//     given the version byte.
//   - into another column: a GEOMETRY val loses the version byte.
//
// Only the caller knows srcType: a geometry datum is plain bytes, and the bytes cannot tell
// stored from bare (a bare value with SRID 1 or 257 also starts with 0x01). A geometry datum
// kind, as JSON and VECTOR have, would let CastValue decide alone, but every switch over datum
// kinds would need a case, and code that rebuilds a datum from its bytes would silently drop
// the kind. In test builds castColumnValue asserts the stored format for a geometry column, so
// a write path that skips this call fails its first test that writes a geometry.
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

// CastExprValueIfGeometry is CastValueIfGeometry for the value of expr.
func CastExprValueIfGeometry(ctx expression.EvalContext, val types.Datum, expr expression.Expression, col *model.ColumnInfo) (types.Datum, error) {
	if col.GetType() != mysql.TypeGeometry && !isGeometryExpr(ctx, expr) {
		return val, nil
	}
	return CastValueIfGeometry(val, expr.GetType(ctx), col)
}

// A parameter is never GEOMETRY, and its GetType builds a new type on every call.
func isGeometryExpr(ctx expression.EvalContext, expr expression.Expression) bool {
	if c, ok := expr.(*expression.Constant); ok && c.ParamMarker != nil {
		return false
	}
	return expr.GetType(ctx).GetType() == mysql.TypeGeometry
}

// IsGeometryValueError reports whether err is 1416 or 3643; neither is ever a warning.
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
