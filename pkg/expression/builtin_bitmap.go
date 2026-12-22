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
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/roaringbytes"
	"github.com/pingcap/tipb/go-tipb"
)

var (
	_ functionClass = &roaring64ContainsFunctionClass{}
	_ functionClass = &roaring64CardinalityFunctionClass{}
	_ functionClass = &roaringContainsFunctionClass{}
	_ functionClass = &roaringCardinalityFunctionClass{}
)

var (
	_ builtinFunc = &builtinRoaring64ContainsSig{}
	_ builtinFunc = &builtinRoaring64CardinalitySig{}
	_ builtinFunc = &builtinRoaringContainsSig{}
	_ builtinFunc = &builtinRoaringCardinalitySig{}
)

// errInvalidRoaringBitmap reports a bitmap argument that cannot be decoded as
// ER_WRONG_VALUE_FOR_TYPE (1411). The value slot carries the decode reason from
// roaringbytes, which never includes the input bytes.
func errInvalidRoaringBitmap(err error, funcName string) error {
	return errWrongValueForType.GenWithStackByArgs("bytes", err.Error(), funcName)
}

// roaring64_contains(bitmap, id) → 1 if id is in the 64-bit Roaring bitmap, else 0.

type roaring64ContainsFunctionClass struct {
	baseFunctionClass
}

func (c *roaring64ContainsFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString, types.ETInt)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(1)
	sig := &builtinRoaring64ContainsSig{bf}
	sig.setPbCode(tipb.ScalarFuncSig_Unspecified)
	return sig, nil
}

type builtinRoaring64ContainsSig struct {
	baseBuiltinFunc

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinRoaring64ContainsSig) Clone() builtinFunc {
	newSig := &builtinRoaring64ContainsSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinRoaring64ContainsSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	bitmapBytes, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	id, isNull, err := b.args[1].EvalInt(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	ok, err := roaringbytes.Contains64([]byte(bitmapBytes), uint64(id))
	if err != nil {
		return 0, false, errInvalidRoaringBitmap(err, ast.Roaring64Contains)
	}
	if ok {
		return 1, false, nil
	}
	return 0, false, nil
}

// roaring64_cardinality(bitmap) → number of distinct integers in a 64-bit Roaring bitmap.

type roaring64CardinalityFunctionClass struct {
	baseFunctionClass
}

func (c *roaring64CardinalityFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(20)
	sig := &builtinRoaring64CardinalitySig{bf}
	sig.setPbCode(tipb.ScalarFuncSig_Unspecified)
	return sig, nil
}

type builtinRoaring64CardinalitySig struct {
	baseBuiltinFunc

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinRoaring64CardinalitySig) Clone() builtinFunc {
	newSig := &builtinRoaring64CardinalitySig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinRoaring64CardinalitySig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	bitmapBytes, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	card, err := roaringbytes.Cardinality64([]byte(bitmapBytes))
	if err != nil {
		return 0, false, errInvalidRoaringBitmap(err, ast.Roaring64Cardinality)
	}
	return int64(card), false, nil
}

// roaring_contains(bitmap, id) → 1 if id is in the 32-bit Roaring bitmap, else 0.
// IDs outside the uint32 range silently return 0.

type roaringContainsFunctionClass struct {
	baseFunctionClass
}

func (c *roaringContainsFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString, types.ETInt)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(1)
	sig := &builtinRoaringContainsSig{bf}
	sig.setPbCode(tipb.ScalarFuncSig_Unspecified)
	return sig, nil
}

type builtinRoaringContainsSig struct {
	baseBuiltinFunc

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinRoaringContainsSig) Clone() builtinFunc {
	newSig := &builtinRoaringContainsSig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinRoaringContainsSig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	bitmapBytes, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	id, isNull, err := b.args[1].EvalInt(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	// IDs outside uint32 range are never in a 32-bit bitmap.
	if id < 0 || id > 0xFFFFFFFF {
		return 0, false, nil
	}
	ok, err := roaringbytes.Contains32([]byte(bitmapBytes), uint32(id))
	if err != nil {
		return 0, false, errInvalidRoaringBitmap(err, ast.RoaringContains)
	}
	if ok {
		return 1, false, nil
	}
	return 0, false, nil
}

// roaring_cardinality(bitmap) → number of distinct integers in a 32-bit Roaring bitmap.

type roaringCardinalityFunctionClass struct {
	baseFunctionClass
}

func (c *roaringCardinalityFunctionClass) getFunction(ctx BuildContext, args []Expression) (builtinFunc, error) {
	if err := c.verifyArgs(args); err != nil {
		return nil, err
	}
	bf, err := newBaseBuiltinFuncWithTp(ctx, c.funcName, args, types.ETInt, types.ETString)
	if err != nil {
		return nil, err
	}
	bf.tp.SetFlen(10)
	sig := &builtinRoaringCardinalitySig{bf}
	sig.setPbCode(tipb.ScalarFuncSig_Unspecified)
	return sig, nil
}

type builtinRoaringCardinalitySig struct {
	baseBuiltinFunc

	// NOTE: Any new fields added here must be thread-safe or immutable during execution,
	// as this expression may be shared across sessions.
	// If a field does not meet these requirements, set SafeToShareAcrossSession to false.
}

func (b *builtinRoaringCardinalitySig) Clone() builtinFunc {
	newSig := &builtinRoaringCardinalitySig{}
	newSig.cloneFrom(&b.baseBuiltinFunc)
	return newSig
}

func (b *builtinRoaringCardinalitySig) evalInt(ctx EvalContext, row chunk.Row) (int64, bool, error) {
	bitmapBytes, isNull, err := b.args[0].EvalString(ctx, row)
	if isNull || err != nil {
		return 0, isNull, err
	}
	card, err := roaringbytes.Cardinality32([]byte(bitmapBytes))
	if err != nil {
		return 0, false, errInvalidRoaringBitmap(err, ast.RoaringCardinality)
	}
	return int64(card), false, nil
}
