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
	"errors"
	"math"
	"slices"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
	"github.com/pingcap/tidb/pkg/util/hack"
	"github.com/pingcap/tidb/pkg/util/set"
)

// geometryOrderingOperators and geometryOrderingFuncs refuse a geometry (1210): they order
// their operands or compute on them as numbers. An operator is named by its symbol.
var geometryOrderingOperators = map[string]string{
	ast.LT: "<", ast.LE: "<=", ast.GT: ">", ast.GE: ">=",
	ast.Plus: "+", ast.Minus: "-", ast.UnaryMinus: "-", ast.Mul: "*", ast.Div: "/", ast.IntDiv: "DIV",
	ast.Or: "|", ast.And: "&", ast.Xor: "^", ast.BitNeg: "~", ast.LeftShift: "<<", ast.RightShift: ">>",
}

var geometryOrderingFuncs = set.NewStringSet(
	ast.Greatest, ast.Least, ast.Like, ast.Mod,
	ast.Abs, ast.Acos, ast.Asin, ast.Atan, ast.Atan2, ast.Ceil, ast.Ceiling, ast.Cos, ast.Cot, ast.Degrees,
	ast.Exp, ast.Floor, ast.Ln, ast.Log, ast.Log2, ast.Log10, ast.Pow, ast.Power, ast.Radians, ast.Rand,
	ast.Round, ast.Sign, ast.Sin, ast.Sqrt, ast.Tan, ast.Truncate, ast.Conv, ast.Bin, ast.Oct, ast.Format,
	ast.DateAdd, ast.DateSub, ast.AddDate, ast.SubDate, ast.TimestampAdd,
	ast.AggFuncMin, ast.AggFuncMax, ast.AggFuncSum, ast.AggFuncAvg, ast.AggFuncStddevPop, ast.AggFuncStddevSamp,
	ast.AggFuncVarPop, ast.AggFuncVarSamp, ast.AggFuncJsonArrayagg, ast.AggFuncJsonObjectAgg,
)

// A geometry as a JSON value, or compared with JSON, raises 1235 until GeoJSON is written.
// geometryJSONValues gives each function's first value argument and the step to the next.
var geometryJSONValues = map[string]struct{ first, step int }{
	ast.JSONArray: {0, 1}, ast.JSONObject: {1, 2}, ast.JSONArrayAppend: {2, 2}, ast.JSONArrayInsert: {2, 2},
	ast.JSONInsert: {2, 2}, ast.JSONReplace: {2, 2}, ast.JSONSet: {2, 2},
}

var geometryJSONComparisons = set.NewStringSet(ast.EQ, ast.NE, ast.NullEQ, ast.In)

func errGeometryAsJSON(what string) error {
	return ErrNotSupportedYet.GenWithStackByArgs(what)
}

func checkGeometryAsJSON(ctx EvalContext, fn string, args []Expression) error {
	if v, ok := geometryJSONValues[fn]; ok {
		for i := v.first; i < len(args); i += v.step {
			if IsGeometry(ctx, args[i]) {
				return errGeometryAsJSON("a geometry as a JSON value")
			}
		}
		return nil
	}
	if !geometryJSONComparisons.Exist(fn) || !slices.ContainsFunc(args, func(e Expression) bool { return IsGeometry(ctx, e) }) {
		return nil
	}
	if slices.ContainsFunc(args, func(e Expression) bool { return e.GetType(ctx).EvalType() == types.ETJson }) {
		return errGeometryAsJSON("comparing a geometry with JSON")
	}
	return nil
}

func geometryOrderingName(fn string) (string, bool) {
	if symbol, ok := geometryOrderingOperators[fn]; ok {
		return symbol, true
	}
	return fn, geometryOrderingFuncs.Exist(fn)
}

// checkGeometryOrderingBeforeRewrite checks BETWEEN and quantified comparisons, named in SQL,
// before the planner rewrites them. Under BETWEEN it looks through a CAST and geometry_to_bare.
func checkGeometryOrderingBeforeRewrite(ctx EvalContext, funcName string, args []Expression) error {
	switch funcName {
	case "<", "<=", ">", ">=":
	case "BETWEEN":
		args = slices.Clone(args)
		for i, arg := range args {
			if f, ok := arg.(*ScalarFunction); ok && f.FuncName.L == ast.Cast && f.GetType(ctx).EvalType() != types.ETString {
				arg = f.GetArgs()[0]
			}
			if f, ok := arg.(*ScalarFunction); ok && f.FuncName.L == InternalFuncGeometryToBare {
				arg = f.GetArgs()[0]
			}
			args[i] = arg
		}
	default:
		return nil
	}
	return refuseGeometry(ctx, funcName, args)
}

// CheckGeometryOrdering returns ERROR 1210 if fn refuses a geometry and an argument is one.
func CheckGeometryOrdering(ctx EvalContext, fn string, args []Expression) error {
	name, ok := geometryOrderingName(fn)
	if !ok {
		return nil
	}
	return refuseGeometry(ctx, name, args)
}

func refuseGeometry(ctx EvalContext, name string, args []Expression) error {
	for _, arg := range args {
		if IsGeometry(ctx, arg) {
			return errIncorrectArgs.GenWithStackByArgs(name)
		}
	}
	return nil
}

// checkGeometryOrderingCall reports a wrong argument count before 1210 or 1235.
func checkGeometryOrderingCall(ctx EvalContext, fc functionClass, fn string, args []Expression) error {
	_, ordering := geometryOrderingName(fn)
	_, jsonValues := geometryJSONValues[fn]
	if !ordering && !jsonValues && !geometryJSONComparisons.Exist(fn) {
		return nil
	}
	if err := fc.verifyArgsByCount(len(args)); err != nil {
		return err
	}
	if err := CheckGeometryOrdering(ctx, fn, args); err != nil {
		return err
	}
	return checkGeometryAsJSON(ctx, fn, args)
}

func setGeometryResultType(bf baseBuiltinFunc) {
	types.SetBinChsClnFlag(bf.tp)
	bf.tp.SetType(mysql.TypeGeometry)
	bf.tp.SetFlen(types.UnspecifiedLength)
	bf.tp.SetDecimal(0)
}

// setLongStringResultType types a WKT (LONGTEXT) or WKB (LONGBLOB) result, as MySQL does.
func setLongStringResultType(bf baseBuiltinFunc, binary bool) {
	bf.tp.SetType(mysql.TypeLongBlob)
	bf.tp.SetFlen(mysql.MaxLongBlobWidth)
	if binary {
		types.SetBinChsClnFlag(bf.tp)
	}
}

// evalBare reads a GEOMETRY value as stored, and other bytes as a geometry column takes them.
func evalBare(ctx EvalContext, fn string, arg Expression, row chunk.Row) ([]byte, bool, error) {
	val, isNull, err := arg.EvalString(ctx, row)
	if isNull || err != nil {
		return nil, isNull, err
	}
	bare, err := readBare(ctx, fn, arg, val)
	return bare, false, err
}

// readBare is evalBare for a value already evaluated.
func readBare(ctx EvalContext, fn string, arg Expression, val string) ([]byte, error) {
	b := hack.Slice(val)
	stored := IsGeometry(ctx, arg)
	var bare []byte
	var err error
	if stored {
		// Callers read the root header.
		if bare, err = geocodec.StoredToBare(b); err == nil {
			_, _, err = geocodec.Header(bare)
		}
	} else {
		bare, _, _, err = geocodec.ParseColumnValue(b)
	}
	if err != nil {
		return nil, errGeometryBytes(fn, b, stored)
	}
	return bare, nil
}

// errGeometryBytes is 1416 for a stored value, 3055 for a bare value of 13+ bytes with a root
// not little-endian, else 3037.
func errGeometryBytes(fn string, b []byte, stored bool) error {
	if stored {
		return types.ErrCantCreateGeometryObject.GenWithStackByArgs()
	}
	if len(b) >= 13 && b[4] != 1 {
		return ErrGISDataWrongEndianess.GenWithStackByArgs()
	}
	return errGeometryData(fn)
}

func errGeometryData(fn string) error {
	return ErrGISInvalidData.GenWithStackByArgs(fn)
}

// evalSRID: an SRID must fit in 32 bits unsigned, else ERROR 1690.
func evalSRID(ctx EvalContext, fn string, arg Expression, row chunk.Row) (uint32, bool, error) {
	v, isNull, err := arg.EvalInt(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	unsigned := mysql.HasUnsignedFlag(arg.GetType(ctx).GetFlag())
	if (!unsigned && v < 0) || uint64(v) > math.MaxUint32 {
		return 0, false, types.ErrOverflow.GenWithStackByArgs("SRID", fn)
	}
	return uint32(v), false, nil
}

// errCoordinateRange turns a *geosrs.RangeError into 3616 or 3617; other errors pass through.
func errCoordinateRange(fn string, err error) error {
	var re *geosrs.RangeError
	if !errors.As(err, &re) {
		return err
	}
	if re.Latitude {
		return ErrLatitudeOutOfRange.GenWithStackByArgs(re.Value, fn, -90.0, 90.0)
	}
	return ErrLongitudeOutOfRange.GenWithStackByArgs(re.Value, fn, -180.0, 180.0)
}
