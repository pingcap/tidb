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
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

// roaringBitmapGener generates valid portable-format bitmaps, with ~20% NULLs.
// Members fall in [0, 2048), so ids from the same range hit and miss.
type roaringBitmapGener struct {
	is64    bool
	randGen *defaultRandGen
}

func (g *roaringBitmapGener) gen() any {
	if g.randGen.Float64() < 0.2 {
		return nil
	}
	n := g.randGen.Intn(64)
	if g.is64 {
		vals := make([]uint64, 0, n)
		for range n {
			vals = append(vals, uint64(g.randGen.Intn(2048)))
		}
		return string(buildBitmap64(vals...))
	}
	vals := make([]uint32, 0, n)
	for range n {
		vals = append(vals, uint32(g.randGen.Intn(2048)))
	}
	return string(buildBitmap32(vals...))
}

func bytesConst(b []byte) *Constant {
	return &Constant{Value: types.NewBytesDatum(b), RetType: types.NewFieldType(mysql.TypeBlob)}
}

var vecBuiltinBitmapCases = map[string][]vecExprBenchCase{
	ast.Roaring64Contains: {
		// Bitmap varies per row.
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString, types.ETInt},
			geners: []dataGenerator{&roaringBitmapGener{is64: true, randGen: newDefaultRandGen()}, newRangeInt64Gener(-10, 2100)}},
		// Constant bitmap: decoded once per batch.
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString, types.ETInt},
			geners:    []dataGenerator{nil, newRangeInt64Gener(-10, 2100)},
			constants: []*Constant{bytesConst(buildBitmap64(1, 5, 100, 1<<40)), nil}},
	},
	ast.Roaring64Cardinality: {
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString},
			geners: []dataGenerator{&roaringBitmapGener{is64: true, randGen: newDefaultRandGen()}}},
	},
	ast.RoaringContains: {
		// Ids include negatives and values above uint32 max.
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString, types.ETInt},
			geners: []dataGenerator{&roaringBitmapGener{randGen: newDefaultRandGen()}, newRangeInt64Gener(-10, 2100)}},
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString, types.ETInt},
			geners: []dataGenerator{&roaringBitmapGener{randGen: newDefaultRandGen()}, newRangeInt64Gener(1<<32-5, 1<<32+5)}},
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString, types.ETInt},
			geners:    []dataGenerator{nil, newRangeInt64Gener(-10, 2100)},
			constants: []*Constant{bytesConst(buildBitmap32(1, 5, 100, 2047)), nil}},
	},
	ast.RoaringCardinality: {
		{retEvalType: types.ETInt, childrenTypes: []types.EvalType{types.ETString},
			geners: []dataGenerator{&roaringBitmapGener{randGen: newDefaultRandGen()}}},
	},
}

// TestVectorizedBuiltinBitmapFunc checks that vecEvalInt matches evalInt row by row.
func TestVectorizedBuiltinBitmapFunc(t *testing.T) {
	testVectorizedBuiltinFunc(t, vecBuiltinBitmapCases)
}

// TestVecRoaringErrors covers the vectorized error paths: corrupt bitmaps fail
// with ER_WRONG_VALUE_FOR_TYPE and a reason, a corrupt constant bitmap is not
// decoded when every row is NULL, and out-of-range ids never decode a 32-bit bitmap.
func TestVecRoaringErrors(t *testing.T) {
	ctx := createContext(t)
	// Valid bitmaps followed by trailing junk.
	corrupt32 := append(buildBitmap32(1, 2, 3), 0xAB)
	corrupt64 := append(buildBitmap64(1, 2, 3), 0xAB)
	corruptFor := map[string][]byte{
		ast.RoaringContains:      corrupt32,
		ast.RoaringCardinality:   corrupt32,
		ast.Roaring64Contains:    corrupt64,
		ast.Roaring64Cardinality: corrupt64,
	}

	newFunc := func(name string, args ...Expression) builtinFunc {
		f, err := funcs[name].getFunction(ctx, args)
		require.NoError(t, err)
		// Initializes the column buffer pool, as the vectorized evaluation path does.
		require.True(t, f.isChildrenVectorized())
		return f
	}
	idCol := &Column{Index: 0, RetType: types.NewFieldType(mysql.TypeLonglong)}
	bitmapCol := &Column{Index: 1, RetType: types.NewFieldType(mysql.TypeBlob)}
	newInput := func(ids []any, bitmap []byte) *chunk.Chunk {
		chk := chunk.NewChunkWithCapacity([]*types.FieldType{idCol.RetType, bitmapCol.RetType}, len(ids))
		for _, id := range ids {
			if id == nil {
				chk.AppendNull(0)
			} else {
				chk.AppendInt64(0, id.(int64))
			}
			chk.AppendBytes(1, bitmap)
		}
		return chk
	}
	checkErr := func(err error, funcName string) {
		require.Error(t, err)
		require.True(t, terror.ErrorEqual(err, errWrongValueForType), "%v", err)
		require.ErrorContains(t, err, "trailing bytes")
		require.ErrorContains(t, err, funcName)
	}

	for _, name := range []string{ast.RoaringContains, ast.Roaring64Contains} {
		corrupt := corruptFor[name]
		// Constant corrupt bitmap with a non-NULL id: error.
		input := newInput([]any{int64(1)}, nil)
		result := chunk.NewColumn(types.NewFieldType(mysql.TypeLonglong), 1)
		checkErr(newFunc(name, bytesConst(corrupt), idCol).vecEvalInt(ctx, input, result), name)

		// Constant corrupt bitmap, all ids NULL: no decode, all results NULL.
		input = newInput([]any{nil, nil}, nil)
		result = chunk.NewColumn(types.NewFieldType(mysql.TypeLonglong), 2)
		require.NoError(t, newFunc(name, bytesConst(corrupt), idCol).vecEvalInt(ctx, input, result))
		require.True(t, result.IsNull(0))
		require.True(t, result.IsNull(1))

		// Per-row corrupt bitmap: error.
		input = newInput([]any{int64(1)}, corrupt)
		result = chunk.NewColumn(types.NewFieldType(mysql.TypeLonglong), 1)
		checkErr(newFunc(name, bitmapCol, idCol).vecEvalInt(ctx, input, result), name)
	}

	// 32-bit: ids outside [0, 2^32) return 0 without decoding the bitmap.
	for _, bitmapArg := range []Expression{bytesConst(corrupt32), bitmapCol} {
		input := newInput([]any{int64(-1), int64(1) << 32}, corrupt32)
		result := chunk.NewColumn(types.NewFieldType(mysql.TypeLonglong), 2)
		require.NoError(t, newFunc(ast.RoaringContains, bitmapArg, idCol).vecEvalInt(ctx, input, result))
		require.Equal(t, []int64{0, 0}, result.Int64s())
	}

	for _, name := range []string{ast.RoaringCardinality, ast.Roaring64Cardinality} {
		input := newInput([]any{int64(0)}, corruptFor[name])
		result := chunk.NewColumn(types.NewFieldType(mysql.TypeLonglong), 1)
		checkErr(newFunc(name, bitmapCol).vecEvalInt(ctx, input, result), name)
	}
}
