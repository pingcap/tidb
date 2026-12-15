// Copyright 2024 PingCAP, Inc.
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
	"github.com/RoaringBitmap/roaring"
	"github.com/RoaringBitmap/roaring/roaring64"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/roaringbytes"
)

// roaring64_contains vectorized eval.
// When arg[0] (the bitmap blob) is a constant within the query, it is deserialized
// once per batch rather than once per row — avoids copying a ~2 MB bitmap 1024 times.

func (b *builtinRoaring64ContainsSig) vectorized() bool { return true }

func (b *builtinRoaring64ContainsSig) vecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()

	bitmapBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(bitmapBuf)
	if err := b.args[0].VecEvalString(ctx, input, bitmapBuf); err != nil {
		return err
	}

	idBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(idBuf)
	if err := b.args[1].VecEvalInt(ctx, input, idBuf); err != nil {
		return err
	}

	result.ResizeInt64(n, false)
	result.MergeNulls(bitmapBuf, idBuf)
	i64s := result.Int64s()

	// Constant-bitmap fast path: decode once per batch.
	isConstBitmap := b.args[0].ConstLevel() >= ConstOnlyInContext
	var constBm *roaring64.Bitmap
	if isConstBitmap && n > 0 && !bitmapBuf.IsNull(0) {
		constBm, err = roaringbytes.ReadPortable64(bitmapBuf.GetBytes(0))
		if err != nil {
			return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.Roaring64Contains)
		}
	}

	for i := range n {
		if result.IsNull(i) {
			continue
		}
		var bm *roaring64.Bitmap
		if isConstBitmap {
			if constBm == nil {
				result.SetNull(i, true)
				continue
			}
			bm = constBm
		} else {
			bm, err = roaringbytes.ReadPortable64(bitmapBuf.GetBytes(i))
			if err != nil {
				return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.Roaring64Contains)
			}
		}
		if bm.Contains(uint64(idBuf.GetInt64(i))) {
			i64s[i] = 1
		} else {
			i64s[i] = 0
		}
	}
	return nil
}

// roaring64_cardinality vectorized eval.

func (b *builtinRoaring64CardinalitySig) vectorized() bool { return true }

func (b *builtinRoaring64CardinalitySig) vecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()

	buf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(buf)
	if err := b.args[0].VecEvalString(ctx, input, buf); err != nil {
		return err
	}

	result.ResizeInt64(n, false)
	result.MergeNulls(buf)
	i64s := result.Int64s()

	for i := range n {
		if result.IsNull(i) {
			continue
		}
		card, err := roaringbytes.Cardinality64(buf.GetBytes(i))
		if err != nil {
			return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.Roaring64Cardinality)
		}
		i64s[i] = int64(card)
	}
	return nil
}

// roaring_contains vectorized eval.
// Same constant-bitmap optimization as roaring64_contains.

func (b *builtinRoaringContainsSig) vectorized() bool { return true }

func (b *builtinRoaringContainsSig) vecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()

	bitmapBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(bitmapBuf)
	if err := b.args[0].VecEvalString(ctx, input, bitmapBuf); err != nil {
		return err
	}

	idBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(idBuf)
	if err := b.args[1].VecEvalInt(ctx, input, idBuf); err != nil {
		return err
	}

	result.ResizeInt64(n, false)
	result.MergeNulls(bitmapBuf, idBuf)
	i64s := result.Int64s()

	isConstBitmap := b.args[0].ConstLevel() >= ConstOnlyInContext
	var constBm *roaring.Bitmap
	if isConstBitmap && n > 0 && !bitmapBuf.IsNull(0) {
		constBm, err = roaringbytes.ReadPortable32(bitmapBuf.GetBytes(0))
		if err != nil {
			return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.RoaringContains)
		}
	}

	for i := range n {
		if result.IsNull(i) {
			continue
		}
		id := idBuf.GetInt64(i)
		// IDs outside uint32 range are never in a 32-bit bitmap.
		if id < 0 || id > 0xFFFFFFFF {
			i64s[i] = 0
			continue
		}
		var bm *roaring.Bitmap
		if isConstBitmap {
			if constBm == nil {
				result.SetNull(i, true)
				continue
			}
			bm = constBm
		} else {
			bm, err = roaringbytes.ReadPortable32(bitmapBuf.GetBytes(i))
			if err != nil {
				return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.RoaringContains)
			}
		}
		if bm.Contains(uint32(id)) {
			i64s[i] = 1
		} else {
			i64s[i] = 0
		}
	}
	return nil
}

// roaring_cardinality vectorized eval.

func (b *builtinRoaringCardinalitySig) vectorized() bool { return true }

func (b *builtinRoaringCardinalitySig) vecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()

	buf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(buf)
	if err := b.args[0].VecEvalString(ctx, input, buf); err != nil {
		return err
	}

	result.ResizeInt64(n, false)
	result.MergeNulls(buf)
	i64s := result.Int64s()

	for i := range n {
		if result.IsNull(i) {
			continue
		}
		card, err := roaringbytes.Cardinality32(buf.GetBytes(i))
		if err != nil {
			return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.RoaringCardinality)
		}
		i64s[i] = int64(card)
	}
	return nil
}
