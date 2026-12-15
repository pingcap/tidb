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

func (b *builtinRoaring64ContainsSig) vectorized() bool { return true }

// vecEvalInt evaluates roaring64_contains over a batch of rows.
//
// When the bitmap argument is constant within the query (ConstLevel >= ConstOnlyInContext,
// which is the common case — scalar subquery results are folded to constants), the blob
// is evaluated once via EvalString and decoded at most once per batch, skipping VecEvalString
// entirely. VecEvalString on a Constant copies the full blob once per row (N × blob_size
// allocated before the first decode); for a ~2 MiB bitmap and a 1024-row batch that is
// ~2 GiB of unnecessary copies.
//
// The decode is deferred until the first non-null row so that corrupt bytes in a fully-NULL
// batch return NULL rather than an error.
func (b *builtinRoaring64ContainsSig) vecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()

	result.ResizeInt64(n, false)
	i64s := result.Int64s()

	idBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(idBuf)
	if err := b.args[1].VecEvalInt(ctx, input, idBuf); err != nil {
		return err
	}

	if b.args[0].ConstLevel() >= ConstOnlyInContext {
		bitmapStr, isNull, err := b.args[0].EvalString(ctx, chunk.Row{})
		if err != nil {
			return err
		}
		if isNull {
			result.ResizeInt64(n, true)
			return nil
		}
		result.MergeNulls(idBuf)
		bitmapBytes := []byte(bitmapStr)
		var constBm *roaring64.Bitmap
		for i := range n {
			if result.IsNull(i) {
				continue
			}
			if constBm == nil {
				constBm, err = roaringbytes.ReadPortable64(bitmapBytes)
				if err != nil {
					return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.Roaring64Contains)
				}
			}
			if constBm.Contains(uint64(idBuf.GetInt64(i))) {
				i64s[i] = 1
			} else {
				i64s[i] = 0
			}
		}
		return nil
	}

	bitmapBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(bitmapBuf)
	if err := b.args[0].VecEvalString(ctx, input, bitmapBuf); err != nil {
		return err
	}
	result.MergeNulls(bitmapBuf, idBuf)
	for i := range n {
		if result.IsNull(i) {
			continue
		}
		bm, err := roaringbytes.ReadPortable64(bitmapBuf.GetBytes(i))
		if err != nil {
			return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.Roaring64Contains)
		}
		if bm.Contains(uint64(idBuf.GetInt64(i))) {
			i64s[i] = 1
		} else {
			i64s[i] = 0
		}
	}
	return nil
}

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

func (b *builtinRoaringContainsSig) vectorized() bool { return true }

// vecEvalInt evaluates roaring_contains over a batch of rows.
// Same constant-bitmap optimization as builtinRoaring64ContainsSig.vecEvalInt.
// The bitmap decode is additionally deferred until after the out-of-range check
// so that IDs outside [0, 2^32) never trigger a decode.
func (b *builtinRoaringContainsSig) vecEvalInt(ctx EvalContext, input *chunk.Chunk, result *chunk.Column) error {
	n := input.NumRows()

	result.ResizeInt64(n, false)
	i64s := result.Int64s()

	idBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(idBuf)
	if err := b.args[1].VecEvalInt(ctx, input, idBuf); err != nil {
		return err
	}

	if b.args[0].ConstLevel() >= ConstOnlyInContext {
		bitmapStr, isNull, err := b.args[0].EvalString(ctx, chunk.Row{})
		if err != nil {
			return err
		}
		if isNull {
			result.ResizeInt64(n, true)
			return nil
		}
		result.MergeNulls(idBuf)
		bitmapBytes := []byte(bitmapStr)
		var constBm *roaring.Bitmap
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
			if constBm == nil {
				constBm, err = roaringbytes.ReadPortable32(bitmapBytes)
				if err != nil {
					return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.RoaringContains)
				}
			}
			if constBm.Contains(uint32(id)) {
				i64s[i] = 1
			} else {
				i64s[i] = 0
			}
		}
		return nil
	}

	bitmapBuf, err := b.bufAllocator.get()
	if err != nil {
		return err
	}
	defer b.bufAllocator.put(bitmapBuf)
	if err := b.args[0].VecEvalString(ctx, input, bitmapBuf); err != nil {
		return err
	}
	result.MergeNulls(bitmapBuf, idBuf)
	for i := range n {
		if result.IsNull(i) {
			continue
		}
		id := idBuf.GetInt64(i)
		if id < 0 || id > 0xFFFFFFFF {
			i64s[i] = 0
			continue
		}
		bm, err := roaringbytes.ReadPortable32(bitmapBuf.GetBytes(i))
		if err != nil {
			return errWrongValueForType.GenWithStackByArgs("bytes", "(bitmap)", ast.RoaringContains)
		}
		if bm.Contains(uint32(id)) {
			i64s[i] = 1
		} else {
			i64s[i] = 0
		}
	}
	return nil
}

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
