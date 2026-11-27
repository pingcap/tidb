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
)

func isGeometry(ctx EvalContext, e Expression) bool {
	return e.GetType(ctx).GetType() == mysql.TypeGeometry
}

// geometryOrderingNames maps each operation MySQL 9.7.2 refuses a geometry in, with ERROR
// 1210, to the name its message gives: those that order their operands or compute on them
// as numbers. The keys are TiDB's function names and the SQL spellings of
// checkGeometryOrderingSpelling.
var geometryOrderingNames = map[string]string{
	ast.LT: "<", ast.LE: "<=", ast.GT: ">", ast.GE: ">=",
	ast.Greatest: "greatest", ast.Least: "least", ast.Like: "like",
	ast.Plus: "+", ast.Minus: "-", ast.UnaryMinus: "-", ast.Mul: "*", ast.Div: "/", ast.IntDiv: "DIV", ast.Mod: "%",
	ast.Or: "|", ast.And: "&", ast.Xor: "^", ast.BitNeg: "~", ast.LeftShift: "<<", ast.RightShift: ">>",
	ast.Abs: "abs", ast.Acos: "acos", ast.Asin: "asin", ast.Atan: "atan", ast.Atan2: "atan",
	ast.Ceil: "ceiling", ast.Ceiling: "ceiling", ast.Cos: "cos", ast.Cot: "cot", ast.Degrees: "degrees",
	ast.Exp: "exp", ast.Floor: "floor", ast.Ln: "ln", ast.Log: "log", ast.Log2: "log2", ast.Log10: "log10",
	ast.Pow: "pow", ast.Power: "pow", ast.Radians: "radians", ast.Rand: "rand", ast.Round: "round",
	ast.Sign: "sign", ast.Sin: "sin", ast.Sqrt: "sqrt", ast.Tan: "tan", ast.Truncate: "truncate",
	ast.Conv: "conv", ast.Bin: "conv", ast.Oct: "conv", ast.Format: "format",
	ast.DateAdd: "date_add_interval", ast.DateSub: "date_add_interval", ast.AddDate: "date_add_interval",
	ast.SubDate: "date_add_interval", ast.TimestampAdd: "date_add_interval",
	ast.AggFuncMin: "min", ast.AggFuncMax: "max", ast.AggFuncSum: "sum", ast.AggFuncAvg: "avg",
	ast.AggFuncStddevPop: "std", ast.AggFuncStddevSamp: "stddev_samp", ast.AggFuncVarPop: "variance", ast.AggFuncVarSamp: "var_samp",
	ast.AggFuncJsonArrayagg: "json_arrayagg", ast.AggFuncJsonObjectAgg: "json_objectagg",
	"<": "<", "<=": "<=", ">": ">", ">=": ">=", "BETWEEN": "between",
}

// checkGeometryOrderingSpelling checks BETWEEN and quantified comparisons, which the
// planner rewrites without reporting errors. BETWEEN's operands may already be cast to the
// type they compare as, so such a cast, and the geometry_to_bare under it, count as their
// argument.
func checkGeometryOrderingSpelling(ctx EvalContext, funcName string, args []Expression) error {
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
	return CheckGeometryOrdering(ctx, funcName, args)
}

// CheckGeometryOrdering returns ERROR 1210 if fn is in geometryOrderingNames and an
// argument is a geometry.
func CheckGeometryOrdering(ctx EvalContext, fn string, args []Expression) error {
	name, ok := geometryOrderingNames[fn]
	if !ok {
		return nil
	}
	for _, arg := range args {
		if isGeometry(ctx, arg) {
			return errIncorrectArgs.GenWithStackByArgs(name)
		}
	}
	return nil
}

// checkGeometryOrderingCall reports a wrong argument count first, as MySQL does.
func checkGeometryOrderingCall(ctx EvalContext, fc functionClass, fn string, args []Expression) error {
	if _, ok := geometryOrderingNames[fn]; !ok {
		return nil
	}
	if err := fc.verifyArgsByCount(len(args)); err != nil {
		return err
	}
	return CheckGeometryOrdering(ctx, fn, args)
}

func setGeometryResultType(bf baseBuiltinFunc) {
	types.SetBinChsClnFlag(bf.tp)
	bf.tp.SetType(mysql.TypeGeometry)
	bf.tp.SetFlen(types.UnspecifiedLength)
	bf.tp.SetDecimal(0)
}

// setLongStringResultType types the result LONGTEXT, or LONGBLOB if binary, as MySQL types
// a geometry's WKT and WKB.
func setLongStringResultType(bf baseBuiltinFunc, binary bool) {
	bf.tp.SetType(mysql.TypeLongBlob)
	bf.tp.SetFlen(mysql.MaxLongBlobWidth)
	if binary {
		types.SetBinChsClnFlag(bf.tp)
	}
}

// evalBare evaluates a geometry argument of fn into a bare value that CheckBare accepted: a
// GEOMETRY value is stored, any other bytes are a bare value.
func evalBare(ctx EvalContext, fn string, arg Expression, row chunk.Row) ([]byte, bool, error) {
	val, isNull, err := arg.EvalString(ctx, row)
	if isNull || err != nil {
		return nil, isNull, err
	}
	b := hack.Slice(val)
	stored := isGeometry(ctx, arg)
	bare := b
	if stored {
		bare, err = geocodec.StoredToBare(b)
	}
	if err == nil {
		err = geocodec.CheckBare(bare)
	}
	if err != nil {
		return nil, false, errGeometryBytes(fn, b, stored)
	}
	return bare, false, nil
}

// errGeometryBytes is MySQL's error for bytes given as a geometry: 3055 for a bare value of
// 13 bytes or more whose root is not little-endian, else 3037.
func errGeometryBytes(fn string, b []byte, stored bool) error {
	if !stored && len(b) >= 13 && b[4] != 1 {
		return ErrGISDataWrongEndianess.GenWithStackByArgs()
	}
	return errGeometryData(fn)
}

func errGeometryData(fn string) error {
	return ErrGISInvalidData.GenWithStackByArgs(fn)
}

// evalSRID evaluates an SRID argument, which must fit in 32 bits unsigned (ERROR 1690).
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

// errCoordinateRange converts a *geosrs.RangeError into ERROR 3616 or 3617, which print a
// geographic SRS's range as (-180, 180] and [-90, 90] on every path.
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
