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
	"strings"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
	"github.com/pingcap/tidb/pkg/util/hack"
)

var (
	_ functionClass = &stGeomFromTextFunctionClass{}
	_ functionClass = &stGeomFromWKBFunctionClass{}
	_ functionClass = &stGeomFromEWKBFunctionClass{}
	_ functionClass = &stAsTextFunctionClass{}
	_ functionClass = &stAsBinaryFunctionClass{}
	_ functionClass = &stAsEWKBFunctionClass{}
	_ functionClass = &stAsEWKTFunctionClass{}
	_ functionClass = &stGeomFromEWKTFunctionClass{}
)

var (
	_ builtinFunc = &builtinStGeomFromTextSig{}
	_ builtinFunc = &builtinStGeomFromWKBSig{}
	_ builtinFunc = &builtinStGeomFromEWKBSig{}
	_ builtinFunc = &builtinStAsTextSig{}
	_ builtinFunc = &builtinStAsBinarySig{}
	_ builtinFunc = &builtinStAsEWKBSig{}
	_ builtinFunc = &builtinStAsEWKTSig{}
	_ builtinFunc = &builtinStGeomFromEWKTSig{}
)

type axisOrder uint8

const (
	axisSRIDDefined axisOrder = iota
	axisLatLong
	axisLongLat
)

// parseAxisOrderOptions parses options such as 'axis-order=long-lat', case-insensitive. A
// malformed string is ERROR 3560.
func parseAxisOrderOptions(fn, opts string) (axisOrder, error) {
	order, seen := axisSRIDDefined, false
	if strings.TrimSpace(opts) == "" {
		return order, nil
	}
	for item := range strings.SplitSeq(opts, ",") {
		key, value, ok := strings.Cut(item, "=")
		key, value = strings.ToLower(strings.TrimSpace(key)), strings.ToLower(strings.TrimSpace(value))
		if !ok || key == "" || value == "" || strings.Contains(value, "=") {
			bad := strings.TrimSpace(item)
			if bad == "" {
				bad = strings.TrimSpace(opts)
			}
			return order, ErrInvalidOptionKeyValuePair.GenWithStackByArgs(bad, "=", fn)
		}
		if key != "axis-order" {
			return order, ErrInvalidOptionKey.GenWithStackByArgs(key, fn)
		}
		if seen {
			return order, ErrDuplicateOptionKey.GenWithStackByArgs(key, fn)
		}
		seen = true
		switch value {
		case "srid-defined":
			order = axisSRIDDefined
		case "lat-long":
			order = axisLatLong
		case "long-lat":
			order = axisLongLat
		default:
			return order, ErrInvalidOptionValue.GenWithStackByArgs(value, key, fn)
		}
	}
	return order, nil
}

// evalAxisOrder: NULL options make the result NULL, as in MySQL.
func evalAxisOrder(ctx EvalContext, fn string, arg Expression, row chunk.Row) (axisOrder, bool, error) {
	s, isNull, err := arg.EvalString(ctx, row)
	if isNull || err != nil {
		return axisSRIDDefined, isNull, err
	}
	order, err := parseAxisOrderOptions(fn, s)
	return order, false, err
}

// swapXY reports whether X and Y swap between WKT or WKB and the bare value, as package
// geocodec's axis order says; a non-geographic SRS never swaps.
func swapXY(srid uint32, order axisOrder) bool {
	return geosrs.Geographic(srid) && order != axisLongLat
}

// checkPresentationSRID: an SRID outside the catalog is ERROR 3548 unless the order is
// long-lat, since its axis order is unknown; it is then not range-checked.
func checkPresentationSRID(srid uint32, order axisOrder) error {
	if !geosrs.Supported(srid) && order != axisLongLat {
		return types.ErrSRSNotFound.GenWithStackByArgs(srid)
	}
	return nil
}

func geomFromArgTps(n int) []types.EvalType {
	return []types.EvalType{types.ETString, types.ETInt, types.ETString}[:n]
}

// evalGeomFromArgs: MySQL checks the SRID before the options, so for an SRID outside the
// catalog an options error is ERROR 3548 too.
func evalGeomFromArgs(ctx EvalContext, fn string, args []Expression, row chunk.Row) (srid uint32, order axisOrder, isNull bool, err error) {
	if len(args) >= 2 {
		if srid, isNull, err = evalSRID(ctx, fn, args[1], row); isNull || err != nil {
			return 0, order, isNull, err
		}
	}
	if len(args) >= 3 {
		if order, isNull, err = evalAxisOrder(ctx, fn, args[2], row); isNull {
			return 0, order, true, nil
		}
		if err != nil {
			if geosrs.Supported(srid) {
				return 0, order, false, err
			}
			return 0, order, false, types.ErrSRSNotFound.GenWithStackByArgs(srid)
		}
	}
	if err := checkPresentationSRID(srid, order); err != nil {
		return 0, order, false, err
	}
	return srid, order, false, nil
}

type stGeomFromWKBFunctionClass struct {
	baseFunctionClass
}

func (c *stGeomFromWKBFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, geomFromArgTps(len(args))...)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	return &builtinStGeomFromWKBSig{bf}, nil
}

type builtinStGeomFromWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromWKBSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString names both spellings st_geomfromwkb in errors. A geometry argument is ERROR 3037
// unless NULL, as in MySQL 8.4 and 9.7. Z and M are taken, unlike in MySQL.
func (b *builtinStGeomFromWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StGeomFromWKB
	wkb, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if IsGeometry(ctx, b.args[0]) {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	srid, order, isNull, err := evalGeomFromArgs(ctx, fn, b.args, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	stored, err := geocodec.FromWKB(hack.Slice(wkb), srid, swapXY(srid, order), rangeCheck(srid))
	return storedResult(fn, stored, err)
}

func rangeCheck(srid uint32) func(x, y float64) error {
	if !geosrs.Geographic(srid) {
		return nil
	}
	return func(x, y float64) error { return geosrs.CheckXY(srid, x, y) }
}

func storedResult(fn string, stored []byte, err error) (string, bool, error) {
	if err != nil {
		var re *geosrs.RangeError
		if errors.As(err, &re) {
			return "", false, errCoordinateRange(fn, err)
		}
		return "", false, errGeometryData(fn)
	}
	return string(hack.String(stored)), false, nil
}

type stGeomFromTextFunctionClass struct {
	baseFunctionClass
}

func (c *stGeomFromTextFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, geomFromArgTps(len(args))...)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	return &builtinStGeomFromTextSig{bf}, nil
}

type builtinStGeomFromTextSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromTextSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromTextSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString names both spellings st_geomfromtext in errors. It checks only the structure, as
// MySQL does: a self-intersecting polygon is accepted.
func (b *builtinStGeomFromTextSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StGeomFromText
	wkt, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	srid, order, isNull, err := evalGeomFromArgs(ctx, fn, b.args, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	stored, err := geocodec.FromWKT(wkt, srid, swapXY(srid, order), rangeCheck(srid))
	return storedResult(fn, stored, err)
}

func evalAsArgs(ctx EvalContext, fn string, args []Expression, row chunk.Row) (bare []byte, swap, isNull bool, err error) {
	bare, isNull, err = evalBare(ctx, fn, args[0], row)
	if isNull || err != nil {
		return nil, false, isNull, err
	}
	order := axisSRIDDefined
	if len(args) >= 2 {
		if order, isNull, err = evalAxisOrder(ctx, fn, args[1], row); isNull || err != nil {
			return nil, false, isNull, err
		}
	}
	srid := binary.LittleEndian.Uint32(bare)
	if err := checkPresentationSRID(srid, order); err != nil {
		return nil, false, false, err
	}
	return bare, swapXY(srid, order), false, nil
}

type stAsTextFunctionClass struct {
	baseFunctionClass
}

func (c *stAsTextFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	argTps := []types.EvalType{types.ETString, types.ETString}[:len(args)]
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, argTps...)
	if err != nil {
		return nil, err
	}
	setLongStringResultType(bf, false)
	return &builtinStAsTextSig{bf}, nil
}

type builtinStAsTextSig struct {
	baseBuiltinFunc
}

func (b *builtinStAsTextSig) Clone() builtinFunc {
	newSig := &builtinStAsTextSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString names both spellings st_astext in errors, as MySQL does. An empty geometry other
// than GEOMETRYCOLLECTION EMPTY is ERROR 3037: MySQL has no other.
func (b *builtinStAsTextSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StAsText
	bare, swap, isNull, err := evalAsArgs(ctx, fn, b.args, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	wkt, err := geocodec.ToWKT(bare, swap)
	if err != nil {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	return wkt, false, nil
}

type stAsBinaryFunctionClass struct {
	baseFunctionClass
}

func (c *stAsBinaryFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	argTps := []types.EvalType{types.ETString, types.ETString}[:len(args)]
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, argTps...)
	if err != nil {
		return nil, err
	}
	setLongStringResultType(bf, true)
	return &builtinStAsBinarySig{bf}, nil
}

type builtinStAsBinarySig struct {
	baseBuiltinFunc
}

func (b *builtinStAsBinarySig) Clone() builtinFunc {
	newSig := &builtinStAsBinarySig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString names both spellings st_aswkb in errors, as MySQL does. An empty geometry other
// than GEOMETRYCOLLECTION EMPTY is ERROR 3037: MySQL has no other.
func (b *builtinStAsBinarySig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StAsWKB
	bare, swap, isNull, err := evalAsArgs(ctx, fn, b.args, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	wkb, err := geocodec.ToWKB(bare, swap)
	if err != nil {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	return string(hack.String(wkb)), false, nil
}

type stAsEWKBFunctionClass struct {
	baseFunctionClass
}

func (c *stAsEWKBFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	setLongStringResultType(bf, true)
	return &builtinStAsEWKBSig{bf}, nil
}

type builtinStAsEWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStAsEWKBSig) Clone() builtinFunc {
	newSig := &builtinStAsEWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString writes little-endian EWKB.
func (b *builtinStAsEWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StAsEWKB
	bare, isNull, err := evalBare(ctx, fn, b.args[0], row)
	if isNull || err != nil {
		return "", isNull, err
	}
	ewkb, err := geocodec.ToEWKB(bare)
	if err != nil {
		return "", false, errGeometryData(fn)
	}
	return string(ewkb), false, nil
}

type stGeomFromEWKBFunctionClass struct {
	baseFunctionClass
}

func (c *stGeomFromEWKBFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	return &builtinStGeomFromEWKBSig{bf}, nil
}

type builtinStGeomFromEWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromEWKBSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromEWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

// evalString refuses a GEOMETRY argument with 3037, as ST_GeomFromWKB does.
func (b *builtinStGeomFromEWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StGeomFromEWKB
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if IsGeometry(ctx, b.args[0]) {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	stored, srid, env, err := geocodec.FromEWKB(hack.Slice(val))
	return extendedResult(fn, stored, srid, env, err)
}

// extendedResult range-checks EWKB's and EWKT's input at the SRID it carries.
func extendedResult(fn string, stored []byte, srid uint32, env geocodec.Envelope, err error) (string, bool, error) {
	if err != nil {
		return "", false, errGeometryData(fn)
	}
	if env.NotEmpty {
		if err := geosrs.CheckEnvelope(srid, env.MinX, env.MinY, env.MaxX, env.MaxY); err != nil {
			return "", false, errCoordinateRange(fn, err)
		}
	}
	return string(hack.String(stored)), false, nil
}

type stAsEWKTFunctionClass struct {
	baseFunctionClass
}

func (c *stAsEWKTFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	setLongStringResultType(bf, false)
	return &builtinStAsEWKTSig{bf}, nil
}

type builtinStAsEWKTSig struct {
	baseBuiltinFunc
}

func (b *builtinStAsEWKTSig) Clone() builtinFunc {
	newSig := &builtinStAsEWKTSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStAsEWKTSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StAsEWKT
	bare, isNull, err := evalBare(ctx, fn, b.args[0], row)
	if isNull || err != nil {
		return "", isNull, err
	}
	ewkt, err := geocodec.ToEWKT(bare)
	if err != nil {
		return "", false, errGeometryData(fn)
	}
	return ewkt, false, nil
}

type stGeomFromEWKTFunctionClass struct {
	baseFunctionClass
}

func (c *stGeomFromEWKTFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	setGeometryResultType(bf)
	return &builtinStGeomFromEWKTSig{bf}, nil
}

type builtinStGeomFromEWKTSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromEWKTSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromEWKTSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStGeomFromEWKTSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StGeomFromEWKT
	ewkt, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	stored, srid, env, err := geocodec.FromEWKT(ewkt)
	return extendedResult(fn, stored, srid, env, err)
}
