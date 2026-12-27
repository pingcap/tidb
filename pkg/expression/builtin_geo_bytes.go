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
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/hack"
)

// InternalFuncGeometryToBare turns a stored geometry value into its bare value.
const InternalFuncGeometryToBare = "geometry_to_bare"

// IsGeometry reports whether e is typed GEOMETRY. A parameter never is, and its GetType
// builds a new type on every call.
func IsGeometry(ctx EvalContext, e Expression) bool {
	if c, ok := e.(*Constant); ok && c.ParamMarker != nil {
		return false
	}
	tp := e.GetType(ctx)
	return tp != nil && tp.GetType() == mysql.TypeGeometry
}

// geometryPassThroughFuncs are the functions that can return a GEOMETRY argument.
var geometryPassThroughFuncs = map[string]struct{}{
	ast.If: {}, ast.Ifnull: {}, ast.Case: {}, ast.Coalesce: {}, ast.AnyValue: {}, ast.NameConst: {},
}

// WrapGeometryArgs wraps the GEOMETRY arguments in geometry_to_bare and reports whether any were.
func WrapGeometryArgs(ctx BuildContext, funcName string, args []Expression) (bool, error) {
	if _, ok := geometryFuncs[funcName]; ok {
		return false, nil
	}
	// IS NULL reads no byte.
	if funcName == ast.IsNull {
		return false, nil
	}
	wrapped := false
	for i, a := range args {
		if IsGeometry(ctx.GetEvalCtx(), a) {
			bare, err := BuildGeometryToBareFunction(ctx, a)
			if err != nil {
				return false, err
			}
			args[i] = bare
			wrapped = true
		}
	}
	return wrapped, nil
}

// ToBareIfGeometry wraps expr in geometry_to_bare if it is typed GEOMETRY.
func ToBareIfGeometry(ctx BuildContext, expr Expression) (Expression, error) {
	if IsGeometry(ctx.GetEvalCtx(), expr) {
		return BuildGeometryToBareFunction(ctx, expr)
	}
	return expr, nil
}

// BuildGeometryToBareFunction builds geometry_to_bare(expr).
func BuildGeometryToBareFunction(ctx BuildContext, expr Expression) (Expression, error) {
	fc := &geometryToBareFunctionClass{baseFunctionClass{InternalFuncGeometryToBare, 1, 1}}
	f, err := fc.getFunction(ctx, []Expression{expr})
	if err != nil {
		return nil, err
	}
	return FoldConstant(ctx, &ScalarFunction{
		FuncName: ast.NewCIStr(InternalFuncGeometryToBare),
		RetType:  f.getRetTp(),
		Function: f,
	}), nil
}

type geometryToBareFunctionClass struct {
	baseFunctionClass
}

func (c *geometryToBareFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETString, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp = types.NewFieldType(mysql.TypeLongBlob)
	bf.tp.SetFlen(mysql.MaxLongBlobWidth)
	bf.tp.SetCharset(charset.CharsetBin)
	bf.tp.SetCollate(charset.CollationBin)
	bf.tp.AddFlag(mysql.BinaryFlag)
	bf.SetCharsetAndCollation(charset.CharsetBin, charset.CollationBin)
	bf.SetCoercibility(args[0].Coercibility())
	return &builtinGeometryToBareSig{bf}, nil
}

type builtinGeometryToBareSig struct {
	baseBuiltinFunc

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinGeometryToBareSig) Clone() builtinFunc {
	newSig := &builtinGeometryToBareSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinGeometryToBareSig) evalString(ctx EvalContext, row chunk.Row) (string, bool, error) {
	s, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return "", isNull, err
	}
	if _, err := geocodec.StoredToBare(hack.Slice(s)); err != nil {
		return "", false, types.ErrCantCreateGeometryObject.GenWithStackByArgs()
	}
	return s[1:], false, nil
}

func (b *builtinGeometryToBareSig) vectorized() bool {
	return true
}

func (b *builtinGeometryToBareSig) vecEvalString(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()
	buf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(buf)
	if err := b.args[0].VecEvalString(ctx, input, buf); err != nil {
		return err
	}
	result.ReserveString(n)
	for i := range n {
		if buf.IsNull(i) {
			result.AppendNull()
			continue
		}
		bare, err := geocodec.StoredToBare(buf.GetBytes(i))
		if err != nil {
			return types.ErrCantCreateGeometryObject.GenWithStackByArgs()
		}
		result.AppendBytes(bare)
	}
	return nil
}
