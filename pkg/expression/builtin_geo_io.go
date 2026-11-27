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
	"maps"
	"slices"
	"strings"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
	"github.com/pingcap/tidb/pkg/util/hack"
)

// WKT and WKB present a geographic SRS latitude first and the stored value is longitude
// first, so they swap X and Y unless axis-order says otherwise. EWKB is longitude first.

var (
	_ functionClass = &stGeomFromTextFunctionClass{}
	_ functionClass = &stGeomFromWKBFunctionClass{}
	_ functionClass = &stGeomFromEWKBFunctionClass{}
	_ functionClass = &stAsTextFunctionClass{}
	_ functionClass = &stAsBinaryFunctionClass{}
	_ functionClass = &stAsEWKBFunctionClass{}
)

var (
	_ builtinFunc = &builtinStGeomFromTextSig{}
	_ builtinFunc = &builtinStGeometryFromTextSig{}
	_ builtinFunc = &builtinStGeomFromWKBSig{}
	_ builtinFunc = &builtinStGeometryFromWKBSig{}
	_ builtinFunc = &builtinStGeomFromEWKBSig{}
	_ builtinFunc = &builtinStAsTextSig{}
	_ builtinFunc = &builtinStAsBinarySig{}
	_ builtinFunc = &builtinStAsEWKBSig{}
)

type axisOrder uint8

const (
	axisSRIDDefined axisOrder = iota
	axisLatLong
	axisLongLat
)

// parseAxisOrderOptions parses options such as 'axis-order=long-lat' with MySQL's errors,
// in MySQL's order. Keys and values are case-insensitive.
func parseAxisOrderOptions(fn, opts string) (axisOrder, error) {
	s := strings.TrimSpace(opts)
	if s == "" {
		return axisSRIDDefined, nil
	}
	if c := s[:1]; c == "," || c == "=" {
		return axisSRIDDefined, ErrInvalidOptionStartCharacter.GenWithStackByArgs(fn, c)
	}
	if c := s[len(s)-1:]; c == "," || c == "=" {
		return axisSRIDDefined, ErrInvalidOptionEndCharacter.GenWithStackByArgs(fn, c)
	}
	// A separator twice in a row, with only white space between, is an error, ",," first.
	compact := strings.Join(strings.Fields(s), "")
	for _, seq := range []string{",,", "=="} {
		if strings.Contains(compact, seq) {
			return axisSRIDDefined, ErrInvalidOptionCharacters.GenWithStackByArgs(fn, seq)
		}
	}
	values := make(map[string]string, 1)
	for item := range strings.SplitSeq(s, ",") {
		item = strings.TrimSpace(item)
		key, value, ok := strings.Cut(item, "=")
		if !ok {
			return axisSRIDDefined, ErrInvalidOptionKeyValuePair.GenWithStackByArgs(item, "=", fn)
		}
		key, value = strings.TrimSpace(key), strings.TrimSpace(value)
		if key == "" {
			return axisSRIDDefined, ErrInvalidOptionStartCharacter.GenWithStackByArgs(fn, "=")
		}
		if value == "" || strings.Contains(value, "=") {
			return axisSRIDDefined, ErrInvalidOptionKeyValuePair.GenWithStackByArgs(key+"="+value, "=", fn)
		}
		key = strings.ToLower(key)
		if _, ok := values[key]; ok {
			return axisSRIDDefined, ErrDuplicateOptionKey.GenWithStackByArgs(key, fn)
		}
		values[key] = strings.ToLower(value)
	}
	// MySQL checks the options in the order of their keys.
	order := axisSRIDDefined
	for _, key := range slices.Sorted(maps.Keys(values)) {
		if key != "axis-order" {
			return axisSRIDDefined, ErrInvalidOptionKey.GenWithStackByArgs(key, fn)
		}
		switch value := values[key]; value {
		case "srid-defined":
			order = axisSRIDDefined
		case "lat-long":
			order = axisLatLong
		case "long-lat":
			order = axisLongLat
		default:
			return axisSRIDDefined, ErrInvalidOptionValue.GenWithStackByArgs(value, key, fn)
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

// swapXY: WKT and WKB present a geographic SRS latitude first unless axis-order is long-lat.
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
		if err != nil && geosrs.Supported(srid) {
			return 0, order, false, err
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
	// MySQL names each spelling in its errors, so each has a signature of its own.
	if c.funcName == ast.StGeometryFromWKB {
		return &builtinStGeometryFromWKBSig{bf}, nil
	}
	return &builtinStGeomFromWKBSig{bf}, nil
}

// evalGeomFromWKB: a geometry argument is ERROR 3037 unless NULL, as in MySQL 8.4 and 9.7.
// Z and M are taken, unlike in MySQL.
func evalGeomFromWKB(ctx EvalContext, fn string, args []Expression, row chunk.Row) (string, bool, error) {
	wkb, isNull, err := args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if isGeometry(ctx, args[0]) {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	srid, order, isNull, err := evalGeomFromArgs(ctx, fn, args, row)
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
	if c.funcName == ast.StGeometryFromText {
		return &builtinStGeometryFromTextSig{bf}, nil
	}
	return &builtinStGeomFromTextSig{bf}, nil
}

// evalGeomFromText checks only the structure, as MySQL: a self-intersecting polygon is
// accepted.
func evalGeomFromText(ctx EvalContext, fn string, args []Expression, row chunk.Row) (string, bool, error) {
	wkt, isNull, err := args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	srid, order, isNull, err := evalGeomFromArgs(ctx, fn, args, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	stored, err := geocodec.FromWKT(wkt, srid, swapXY(srid, order), rangeCheck(srid))
	return storedResult(fn, stored, err)
}

type builtinStGeomFromTextSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromTextSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromTextSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStGeomFromTextSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalGeomFromText(ctx, ast.StGeomFromText, b.args, row)
}

type builtinStGeometryFromTextSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeometryFromTextSig) Clone() builtinFunc {
	newSig := &builtinStGeometryFromTextSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStGeometryFromTextSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalGeomFromText(ctx, ast.StGeometryFromText, b.args, row)
}

type builtinStGeomFromWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeomFromWKBSig) Clone() builtinFunc {
	newSig := &builtinStGeomFromWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStGeomFromWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalGeomFromWKB(ctx, ast.StGeomFromWKB, b.args, row)
}

type builtinStGeometryFromWKBSig struct {
	baseBuiltinFunc
}

func (b *builtinStGeometryFromWKBSig) Clone() builtinFunc {
	newSig := &builtinStGeometryFromWKBSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinStGeometryFromWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	return evalGeomFromWKB(ctx, ast.StGeometryFromWKB, b.args, row)
}

// evalAsArgs returns the bare value and whether ST_AsText and ST_AsBinary present it with X
// and Y swapped.
func evalAsArgs(ctx EvalContext, fn string, args []Expression, row chunk.Row) ([]byte, bool, bool, error) {
	bare, isNull, err := evalBare(ctx, fn, args[0], row)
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

// evalString implements ST_AsText and ST_AsWKT, named st_astext in errors. An empty
// geometry other than a GEOMETRYCOLLECTION is ERROR 3037.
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

// evalString implements ST_AsBinary and ST_AsWKB, named st_aswkb in errors. An empty
// geometry other than a GEOMETRYCOLLECTION is ERROR 3037.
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

// evalString implements ST_AsEWKB(g), TiDB's: little-endian EWKB with the SRID, longitude
// first, Z and M included. Bytes that are not typed GEOMETRY are checked as a bare value.
func (b *builtinStAsEWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StAsEWKB
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	in := hack.Slice(val)
	var bare []byte
	if isGeometry(ctx, b.args[0]) {
		bare, err = geocodec.StoredToBare(in)
	} else {
		bare, _, _, err = geocodec.ParseColumnValue(in)
	}
	if err != nil {
		return "", false, errGeometryBytes(fn, in, isGeometry(ctx, b.args[0]))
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

// evalString implements ST_GeomFromEWKB(ewkb), TiDB's: EWKB in either byte order, Z, M and
// any SRID included, longitude first; on 4326 in range. A geometry argument is ERROR 3037
// unless NULL, as for ST_GeomFromWKB.
func (b *builtinStGeomFromEWKBSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	const fn = ast.StGeomFromEWKB
	val, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if isGeometry(ctx, b.args[0]) {
		return "", false, ErrGISInvalidData.GenWithStackByArgs(fn)
	}
	stored, srid, env, err := geocodec.FromEWKB(hack.Slice(val))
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
