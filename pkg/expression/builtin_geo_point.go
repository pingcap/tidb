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

package expression

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/pingcap/tidb/pkg/parser"
	"github.com/pingcap/tidb/pkg/parser/ast"
	parsertypes "github.com/pingcap/tidb/pkg/parser/types"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
	"github.com/pingcap/tidb/pkg/util/hack"
)

var (
	_ functionClass = &pointFunctionClass{}
	_ functionClass = &stSRIDFunctionClass{}
	_ functionClass = &stPointCoordinateFunctionClass{}
	_ functionClass = &stPointConstructorFunctionClass{}
	_ functionClass = &stPointOrdinateFunctionClass{}
	_ functionClass = &stDimensionsFunctionClass{}
)

var (
	_ builtinFunc = &builtinPointSig{}
	_ builtinFunc = &builtinStSRIDSig{}
	_ builtinFunc = &builtinStSRIDSetSig{}
	_ builtinFunc = &builtinStXSig{}
	_ builtinFunc = &builtinStXSetSig{}
	_ builtinFunc = &builtinStYSig{}
	_ builtinFunc = &builtinStYSetSig{}
	_ builtinFunc = &builtinStLatitudeSig{}
	_ builtinFunc = &builtinStLatitudeSetSig{}
	_ builtinFunc = &builtinStLongitudeSig{}
	_ builtinFunc = &builtinStLongitudeSetSig{}
	_ builtinFunc = &builtinStMakePointSig{}
	_ builtinFunc = &builtinStPointSig{}
	_ builtinFunc = &builtinStZSig{}
	_ builtinFunc = &builtinStMSig{}
	_ builtinFunc = &builtinStHasZSig{}
	_ builtinFunc = &builtinStHasMSig{}
	_ builtinFunc = &builtinStCoordDimSig{}
)

// sridFlen is MySQL's display width for ST_SRID(g), a 32-bit unsigned integer.
const sridFlen = 10

type pointFunctionClass struct {
	baseFunctionClass
}

// verifyArgsByCount: MySQL's grammar has a rule for two arguments only, so another count is a
// syntax error, ERROR 1064.
func (c *pointFunctionClass) verifyArgsByCount(l int) error {
	if l != 2 {
		return parser.ErrParse.GenWithStackByArgs(util.SyntaxErrorPrefix, fmt.Sprintf("near \"%s\"", c.funcName))
	}
	return nil
}

func (c *pointFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgsByCount(len(args)); err != nil {
		return nil, err
	}
	// MySQL refuses a geometry coordinate when the statement is prepared.
	for _, arg := range args {
		if IsGeometry(ctx.GetEvalCtx(), arg) {
			return nil, errIncorrectArgs.GenWithStackByArgs(c.funcName)
		}
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETReal, types.ETReal)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	bf.tp.SetGeometryType(parsertypes.GeomPoint)
	return &builtinPointSig{bf}, nil
}

type builtinPointSig struct {
	baseBuiltinFunc
}

func (b *builtinPointSig) Clone() builtinFunc {
	newSig := &builtinPointSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinPointSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	stored, isNull, err := buildPoint(ctx, ast.GeomPoint, b.args, row)
	return string(hack.String(stored)), isNull, err
}

// buildPoint writes a point at SRID 0 from X, Y and then Z and M if given; NULL if any is.
func buildPoint(ctx EvalContext, fn string, args []Expression, row chunk.Row) ([]byte, bool, error) {
	var coords [4]float64
	for i, arg := range args {
		v, isNull, err := arg.EvalReal(ctx, row)
		if isNull || err != nil {
			return nil, isNull, err
		}
		coords[i] = v
	}
	stored, err := geocodec.Point(geosrs.SRID0, coords[0], coords[1], coords[2:len(args)]...)
	if err != nil {
		return nil, false, errGeometryData(fn)
	}
	return stored, false, nil
}

type stSRIDFunctionClass struct {
	baseFunctionClass
}

func (c *stSRIDFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	if len(args) == 1 {
		bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString)
		if err != nil {
			return nil, err
		}
		bf.tp.SetFlen(sridFlen)
		return &builtinStSRIDSig{bf}, nil
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString, types.ETInt)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	return &builtinStSRIDSetSig{bf}, nil
}

type builtinStSRIDSig struct {
	baseBuiltinFunc
}

func (b *builtinStSRIDSig) Clone() builtinFunc {
	newSig := &builtinStSRIDSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalInt returns any SRID. A GEOMETRY is read from its header only; bytes, which MySQL's
// format can put out of range on 4326, are range-checked.
func (b *builtinStSRIDSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	const fn = ast.StSRID
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	bare, err := readBare(ctx, fn, b.args[0], val)
	if err != nil {
		return 0, false, err
	}
	srid, _, err := geocodec.Header(bare)
	if err != nil {
		return 0, false, errGeometryData(fn)
	}
	if !IsGeometry(ctx, b.args[0]) {
		if err := checkGeometryRange(fn, srid, bare); err != nil {
			return 0, false, err
		}
	}
	return int64(srid), false, nil
}

type builtinStSRIDSetSig struct {
	baseBuiltinFunc
}

func (b *builtinStSRIDSetSig) Clone() builtinFunc {
	newSig := &builtinStSRIDSetSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString writes only the SRID, keeping Z and M. MySQL checks the SRID before the geometry.
// An SRID outside the catalog is accepted, since no axis order applies, and not range-checked.
// ST_SetSRID shares it, so its errors name st_srid.
func (b *builtinStSRIDSetSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StSRID
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	srid, isNull, err := evalSRID(ctx, fn, b.args[1], row)
	if isNull || err != nil {
		return "", isNull, err
	}
	bare, err := readBare(ctx, fn, b.args[0], val)
	if err != nil {
		return "", false, err
	}
	if err := checkGeometryRange(fn, srid, bare); err != nil {
		return "", false, err
	}
	return string(hack.String(geocodec.WithSRID(bare, srid))), false, nil
}

// readBare reads a GEOMETRY value as stored, and other bytes as a geometry column takes them.
func readBare(ctx EvalContext, fn string, arg Expression, val string) ([]byte, error) {
	b := hack.Slice(val)
	stored := IsGeometry(ctx, arg)
	var bare []byte
	var err error
	if stored {
		bare, err = geocodec.StoredToBare(b)
	} else {
		bare, _, _, err = geocodec.ParseColumnValue(b)
	}
	if err != nil {
		return nil, errGeometryBytes(fn, b, stored)
	}
	return bare, nil
}

// checkGeometryRange: on 4326 the first position out of range, its longitude before its
// latitude, is ERROR 3731 or 3732.
func checkGeometryRange(fn string, srid uint32, bare []byte) error {
	if !geosrs.Geographic(srid) {
		return nil
	}
	err := geocodec.VisitXY(bare, func(x, y float64) error { return geosrs.CheckXY(srid, x, y) })
	var re *geosrs.RangeError
	switch {
	case err == nil:
		return nil
	case !errors.As(err, &re):
		return errGeometryData(fn)
	case re.Latitude:
		return ErrGeometryParamLatitudeOutOfRange.GenWithStackByArgs(fn, re.Value, -90.0, 90.0)
	}
	return ErrGeometryParamLongitudeOutOfRange.GenWithStackByArgs(fn, re.Value, -180.0, 180.0)
}

type pointCoordinate uint8

const (
	// coordX is the latitude on a geographic SRS, which WKT gives first.
	coordX pointCoordinate = iota
	coordY
	coordLatitude
	coordLongitude
)

// storedY: the stored order is X, Y, so longitude, latitude on a geographic SRS.
func (c pointCoordinate) storedY(geographic bool) bool {
	switch c {
	case coordX:
		return geographic
	case coordY:
		return !geographic
	}
	return c == coordLatitude
}

type stPointCoordinateFunctionClass struct {
	baseFunctionClass
}

// getFunction gives each function and form a signature of its own, so that errors name it.
func (c *stPointCoordinateFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	if len(args) == 1 {
		bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, types.ETString)
		if err != nil {
			return nil, err
		}
		switch c.funcName {
		case ast.StX:
			return &builtinStXSig{bf}, nil
		case ast.StY:
			return &builtinStYSig{bf}, nil
		case ast.StLatitude:
			return &builtinStLatitudeSig{bf}, nil
		}
		return &builtinStLongitudeSig{bf}, nil
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString, types.ETReal)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	switch c.funcName {
	case ast.StX:
		return &builtinStXSetSig{bf}, nil
	case ast.StY:
		return &builtinStYSetSig{bf}, nil
	case ast.StLatitude:
		return &builtinStLatitudeSetSig{bf}, nil
	}
	return &builtinStLongitudeSetSig{bf}, nil
}

// geometryTypeNames names a type as MySQL's messages do.
var geometryTypeNames = [...]string{
	geocodec.TypePoint:              "POINT",
	geocodec.TypeLineString:         "LINESTRING",
	geocodec.TypePolygon:            "POLYGON",
	geocodec.TypeMultiPoint:         "MULTIPOINT",
	geocodec.TypeMultiLineString:    "MULTILINESTRING",
	geocodec.TypeMultiPolygon:       "MULTIPOLYGON",
	geocodec.TypeGeometryCollection: "GEOMCOLLECTION",
}

// readPoint keeps MySQL's check order; the SRID of bytes is looked up before they are read.
func readPoint(ctx EvalContext, fn string, coord pointCoordinate, arg Expression, val string) (bare []byte, srid uint32, x, y float64, err error) {
	if b := hack.Slice(val); !IsGeometry(ctx, arg) && len(b) >= 4 {
		if srid := binary.LittleEndian.Uint32(b); !geosrs.Supported(srid) {
			return nil, 0, 0, 0, types.ErrSRSNotFound.GenWithStackByArgs(srid)
		}
	}
	bare, err = readBare(ctx, fn, arg, val)
	if err != nil {
		return nil, 0, 0, 0, err
	}
	srid, typ, err := geocodec.Header(bare)
	if err != nil {
		return nil, 0, 0, 0, errGeometryData(fn)
	}
	if !geosrs.Supported(srid) {
		return nil, 0, 0, 0, types.ErrSRSNotFound.GenWithStackByArgs(srid)
	}
	if err := checkGeometryRange(fn, srid, bare); err != nil {
		return nil, 0, 0, 0, err
	}
	if typ != geocodec.TypePoint {
		return nil, 0, 0, 0, ErrUnexpectedGeometryType.GenWithStackByArgs("POINT", geometryTypeNames[typ], fn)
	}
	if x, y, err = geocodec.PointXY(bare); err != nil {
		return nil, 0, 0, 0, errGeometryData(fn)
	}
	if (coord == coordLatitude || coord == coordLongitude) && !geosrs.Geographic(srid) {
		return nil, 0, 0, 0, ErrSRSNotGeographic.GenWithStackByArgs(fn, srid)
	}
	return bare, srid, x, y, nil
}

func evalPointCoordinate(ctx EvalContext, fn string, coord pointCoordinate, arg Expression, row chunk.Row) (float64, bool, error) {
	val, isNull, err := arg.EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	_, srid, x, y, err := readPoint(ctx, fn, coord, arg, val)
	if err != nil {
		return 0, false, err
	}
	if coord.storedY(geosrs.Geographic(srid)) {
		return y, false, nil
	}
	return x, false, nil
}

// evalSetPointCoordinate: a NULL argument makes the result NULL before anything is checked. On
// 4326 the new coordinate out of range is ERROR 3616 or 3617.
func evalSetPointCoordinate(ctx EvalContext, fn string, coord pointCoordinate, args []Expression, row chunk.Row) (string, bool, error) {
	val, isNull, err := args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	v, isNull, err := args[1].EvalReal(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	bare, srid, x, y, err := readPoint(ctx, fn, coord, args[0], val)
	if err != nil {
		return "", false, err
	}
	// The point written is 2D, so Z and M are refused rather than dropped.
	if z, m, _ := geocodec.HasZM(bare); z || m {
		return "", false, errGeometryData(fn)
	}
	if coord.storedY(geosrs.Geographic(srid)) {
		y = v
	} else {
		x = v
	}
	stored, err := geocodec.Point(srid, x, y)
	if err != nil {
		return "", false, errGeometryData(fn)
	}
	if err := geosrs.CheckXY(srid, x, y); err != nil {
		return "", false, errCoordinateRange(fn, err)
	}
	return string(hack.String(stored)), false, nil
}

type builtinStXSig struct {
	baseBuiltinFunc
}

func (b *builtinStXSig) Clone() builtinFunc {
	newSig := &builtinStXSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStXSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	return evalPointCoordinate(ctx, ast.StX, coordX, b.args[0], row)
}

type builtinStXSetSig struct {
	baseBuiltinFunc
}

func (b *builtinStXSetSig) Clone() builtinFunc {
	newSig := &builtinStXSetSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStXSetSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalSetPointCoordinate(ctx, ast.StX, coordX, b.args, row)
}

type builtinStYSig struct {
	baseBuiltinFunc
}

func (b *builtinStYSig) Clone() builtinFunc {
	newSig := &builtinStYSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStYSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	return evalPointCoordinate(ctx, ast.StY, coordY, b.args[0], row)
}

type builtinStYSetSig struct {
	baseBuiltinFunc
}

func (b *builtinStYSetSig) Clone() builtinFunc {
	newSig := &builtinStYSetSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStYSetSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalSetPointCoordinate(ctx, ast.StY, coordY, b.args, row)
}

type builtinStLatitudeSig struct {
	baseBuiltinFunc
}

func (b *builtinStLatitudeSig) Clone() builtinFunc {
	newSig := &builtinStLatitudeSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStLatitudeSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	return evalPointCoordinate(ctx, ast.StLatitude, coordLatitude, b.args[0], row)
}

type builtinStLatitudeSetSig struct {
	baseBuiltinFunc
}

func (b *builtinStLatitudeSetSig) Clone() builtinFunc {
	newSig := &builtinStLatitudeSetSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStLatitudeSetSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalSetPointCoordinate(ctx, ast.StLatitude, coordLatitude, b.args, row)
}

type builtinStLongitudeSig struct {
	baseBuiltinFunc
}

func (b *builtinStLongitudeSig) Clone() builtinFunc {
	newSig := &builtinStLongitudeSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStLongitudeSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	return evalPointCoordinate(ctx, ast.StLongitude, coordLongitude, b.args[0], row)
}

type builtinStLongitudeSetSig struct {
	baseBuiltinFunc
}

func (b *builtinStLongitudeSetSig) Clone() builtinFunc {
	newSig := &builtinStLongitudeSetSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStLongitudeSetSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalSetPointCoordinate(ctx, ast.StLongitude, coordLongitude, b.args, row)
}

type stPointConstructorFunctionClass struct {
	baseFunctionClass
}

// getFunction: ST_MakePoint's third and fourth arguments are Z and M, ST_Point's third the SRID.
func (c *stPointConstructorFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	if err := refuseGeometry(ctx.GetEvalCtx(), c.funcName, args); err != nil {
		return nil, err
	}
	argTps := make([]types.EvalType, len(args))
	for i := range argTps {
		argTps[i] = types.ETReal
	}
	if c.funcName == ast.StPoint && len(args) == 3 {
		argTps[2] = types.ETInt
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, argTps...)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	bf.tp.SetGeometryType(parsertypes.GeomPoint)
	if c.funcName == ast.StPoint {
		return &builtinStPointSig{bf}, nil
	}
	return &builtinStMakePointSig{bf}, nil
}

type builtinStMakePointSig struct {
	baseBuiltinFunc
}

func (b *builtinStMakePointSig) Clone() builtinFunc {
	newSig := &builtinStMakePointSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStMakePointSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	stored, isNull, err := buildPoint(ctx, ast.StMakePoint, b.args, row)
	return string(hack.String(stored)), isNull, err
}

type builtinStPointSig struct {
	baseBuiltinFunc
}

func (b *builtinStPointSig) Clone() builtinFunc {
	newSig := &builtinStPointSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString: ST_Point(x, y, srid) is ST_SRID(Point(x, y), srid).
func (b *builtinStPointSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StPoint
	stored, isNull, err := buildPoint(ctx, fn, b.args[:2], row)
	if isNull || err != nil || len(b.args) == 2 {
		return string(hack.String(stored)), isNull, err
	}
	srid, isNull, err := evalSRID(ctx, fn, b.args[2], row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if err := checkGeometryRange(fn, srid, stored[1:]); err != nil {
		return "", false, err
	}
	binary.LittleEndian.PutUint32(stored[1:], srid)
	return string(hack.String(stored)), false, nil
}

// readCheckedBare is readBare with bytes range-checked on 4326, as a GEOMETRY already is.
func readCheckedBare(ctx EvalContext, fn string, arg Expression, val string) ([]byte, error) {
	bare, err := readBare(ctx, fn, arg, val)
	if err != nil || IsGeometry(ctx, arg) {
		return bare, err
	}
	srid, _, err := geocodec.Header(bare)
	if err != nil {
		return nil, errGeometryData(fn)
	}
	if err := checkGeometryRange(fn, srid, bare); err != nil {
		return nil, err
	}
	return bare, nil
}

type stPointOrdinateFunctionClass struct {
	baseFunctionClass
}

func (c *stPointOrdinateFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETReal, types.ETString)
	if err != nil {
		return nil, err
	}
	if c.funcName == ast.StZ {
		return &builtinStZSig{bf}, nil
	}
	return &builtinStMSig{bf}, nil
}

// evalPointOrdinate is NULL for a point without the ordinate. An SRID outside the catalog is
// accepted, since no axis order applies.
func evalPointOrdinate(ctx EvalContext, fn string, read func([]byte) (float64, bool, error), arg Expression, row chunk.Row) (float64, bool, error) {
	val, isNull, err := arg.EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	bare, err := readCheckedBare(ctx, fn, arg, val)
	if err != nil {
		return 0, false, err
	}
	_, typ, err := geocodec.Header(bare)
	if err != nil {
		return 0, false, errGeometryData(fn)
	}
	if typ != geocodec.TypePoint {
		return 0, false, ErrUnexpectedGeometryType.GenWithStackByArgs("POINT", geometryTypeNames[typ], fn)
	}
	v, ok, err := read(bare)
	if err != nil {
		return 0, false, errGeometryData(fn)
	}
	return v, !ok, nil
}

type builtinStZSig struct {
	baseBuiltinFunc
}

func (b *builtinStZSig) Clone() builtinFunc {
	newSig := &builtinStZSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStZSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	return evalPointOrdinate(ctx, ast.StZ, geocodec.PointZ, b.args[0], row)
}

type builtinStMSig struct {
	baseBuiltinFunc
}

func (b *builtinStMSig) Clone() builtinFunc {
	newSig := &builtinStMSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStMSig) evalReal(ctx EvalContext, row chunk.Row) (float64, bool, error) {
	return evalPointOrdinate(ctx, ast.StM, geocodec.PointM, b.args[0], row)
}

type stDimensionsFunctionClass struct {
	baseFunctionClass
}

func (c *stDimensionsFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(1)
	switch c.funcName {
	case ast.StHasZ:
		return &builtinStHasZSig{bf}, nil
	case ast.StHasM:
		return &builtinStHasMSig{bf}, nil
	}
	return &builtinStCoordDimSig{bf}, nil
}

// evalHasZM reads the root header of any geometry.
func evalHasZM(ctx EvalContext, fn string, arg Expression, row chunk.Row) (z, m, isNull bool, err error) {
	val, isNull, err := arg.EvalString(ctx, row)
	if isNull || err != nil {
		return false, false, isNull, err
	}
	bare, err := readCheckedBare(ctx, fn, arg, val)
	if err != nil {
		return false, false, false, err
	}
	if z, m, err = geocodec.HasZM(bare); err != nil {
		return false, false, false, errGeometryData(fn)
	}
	return z, m, false, nil
}

type builtinStHasZSig struct {
	baseBuiltinFunc
}

func (b *builtinStHasZSig) Clone() builtinFunc {
	newSig := &builtinStHasZSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStHasZSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	z, _, isNull, err := evalHasZM(ctx, ast.StHasZ, b.args[0], row)
	return boolToInt64(z), isNull, err
}

type builtinStHasMSig struct {
	baseBuiltinFunc
}

func (b *builtinStHasMSig) Clone() builtinFunc {
	newSig := &builtinStHasMSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStHasMSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	_, m, isNull, err := evalHasZM(ctx, ast.StHasM, b.args[0], row)
	return boolToInt64(m), isNull, err
}

type builtinStCoordDimSig struct {
	baseBuiltinFunc
}

func (b *builtinStCoordDimSig) Clone() builtinFunc {
	newSig := &builtinStCoordDimSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStCoordDimSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	z, m, isNull, err := evalHasZM(ctx, ast.StCoordDim, b.args[0], row)
	return 2 + boolToInt64(z) + boolToInt64(m), isNull, err
}
