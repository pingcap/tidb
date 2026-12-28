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
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/mock"
	"github.com/stretchr/testify/require"
)

func TestGeometryToBareCorruptValue(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeGeometry)
	tp.SetCharset(charset.CharsetBin)
	tp.SetCollate(charset.CollationBin)
	f, err := BuildGeometryToBareFunction(ctx, &Column{RetType: tp, Index: 0})
	require.NoError(t, err)
	require.True(t, f.Vectorized())
	// No version byte, and an unknown one.
	for _, stored := range [][]byte{{}, {0x02, 0, 0, 0, 0}} {
		input := chunk.NewChunkWithCapacity([]*types.FieldType{tp}, 1)
		input.AppendBytes(0, stored)
		_, _, err := f.EvalString(ctx, input.GetRow(0))
		require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%v", err)
		err = f.VecEvalString(ctx, input, chunk.NewColumn(tp, 1))
		require.True(t, types.ErrCantCreateGeometryObject.Equal(err), "%v", err)
	}
}

func TestGeometryControlFuncType(t *testing.T) {
	ctx := mock.NewContext()
	tp := types.NewFieldType(mysql.TypeGeometry)
	tp.SetCharset(charset.CharsetBin)
	tp.SetCollate(charset.CollationBin)
	g := &Column{RetType: tp, Index: 0}
	cond := &Column{RetType: types.NewFieldType(mysql.TypeLonglong), Index: 1}
	// A geometry result is a binary string, as MySQL 9.7.2 types each of them.
	for name, args := range map[string][]Expression{
		ast.If:       {cond, g, g},
		ast.Ifnull:   {g, g},
		ast.Case:     {cond, g},
		ast.Coalesce: {g, g},
	} {
		f, err := NewFunction(ctx, name, types.NewFieldType(mysql.TypeUnspecified), args...)
		require.NoError(t, err, name)
		ret := f.GetType(ctx.GetEvalCtx())
		require.Equal(t, mysql.TypeGeometry, ret.GetType(), name)
		require.Equal(t, []string{charset.CharsetBin, charset.CollationBin}, []string{ret.GetCharset(), ret.GetCollate()}, name)
		require.True(t, mysql.HasBinaryFlag(ret.GetFlag()), name)
	}
}

// A function missing from geometryPassThroughFuncs would get a bare value where it returns a
// stored one.
func TestGeometryPassThroughFuncs(t *testing.T) {
	ctx := mock.NewContext()
	got := make(map[string]struct{})
	for name, fc := range funcs {
		for n := 1; n <= 4; n++ {
			// CASE has a WHEN and a THEN at least.
			if name == ast.Case && n == 1 {
				continue
			}
			args := make([]Expression, n)
			for i := range args {
				args[i] = &Constant{Value: types.NewBytesDatum(nil), RetType: types.NewFieldType(mysql.TypeGeometry)}
			}
			if f, err := fc.getFunction(ctx, args); err == nil && f.getRetTp().GetType() == mysql.TypeGeometry {
				got[name] = struct{}{}
			}
		}
	}
	// The MASK functions keep their argument's type but change its bytes, so they mask the bare value.
	for _, name := range []string{ast.MaskFull, ast.MaskNull, ast.MaskPartial} {
		delete(got, name)
	}
	require.Equal(t, geometryPassThroughFuncs, got)
}
