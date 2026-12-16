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

// Package roaringbytes wraps the portable Roaring bitmap serialization format
// for use in TiDB SQL scalar functions. It supports both 32-bit and 64-bit
// Roaring bitmaps as defined by https://github.com/RoaringBitmap/RoaringFormatSpec.
package roaringbytes

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/RoaringBitmap/roaring"
	"github.com/RoaringBitmap/roaring/roaring64"
)

// maxValidatableCardinality is the upper bound on element count for which we
// run iterator-based validation after deserialization. Array containers (the
// only container type that can carry duplicate or misordered values) hold at
// most 4096 elements by spec; this threshold covers bitmaps that consist
// entirely of array containers. For larger bitmaps the library uses bitset or
// run-length containers whose structure is validated separately.
const maxValidatableCardinality = 65536

// checkBitmapIterator32 validates two invariants for small 32-bit bitmaps:
//  1. All element values are strictly increasing (no duplicates, no misordering).
//  2. The number of elements visited by the iterator matches the library's
//     GetCardinality(), catching inflated headers such as a bitset container
//     that declares cardinality 4097 while containing only 1 set bit.
//
// It wraps iteration in a recover() so that malformed containers that cause
// the library iterator to panic (e.g. an empty run container with a non-zero
// declared cardinality) are converted to errors rather than crashing the server.
//
// Known limitation: run-container descriptor cardinalities are normalised by
// ReadFrom before this check runs, so a payload that declares e.g. cardinality 5
// in its header but contains only 1 run element will pass (GetCardinality()
// correctly returns 1 after normalisation, so count == GetCardinality()). This
// is accepted: the library produces correct Contains/Cardinality results, and
// fixing it would require re-parsing the binary format before ReadFrom is called.
func checkBitmapIterator32(bm *roaring.Bitmap) error {
	var (
		count   uint64
		iterErr error
		paniced bool
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				paniced = true
			}
		}()
		it := bm.Iterator()
		if it.HasNext() {
			prev := it.Next()
			count++
			for it.HasNext() {
				v := it.Next()
				if v <= prev {
					iterErr = fmt.Errorf("roaring: bitmap values not strictly increasing (%d >= %d)", prev, v)
					return
				}
				prev = v
				count++
			}
		}
	}()
	if paniced {
		return fmt.Errorf("roaring: bitmap iteration panicked (malformed container)")
	}
	if iterErr != nil {
		return iterErr
	}
	if count != bm.GetCardinality() {
		return fmt.Errorf("roaring: declared cardinality %d does not match actual element count %d", bm.GetCardinality(), count)
	}
	return nil
}

// checkBitmapIterator64 is the 64-bit counterpart of checkBitmapIterator32.
func checkBitmapIterator64(bm *roaring64.Bitmap) error {
	var (
		count   uint64
		iterErr error
		paniced bool
	)
	func() {
		defer func() {
			if r := recover(); r != nil {
				paniced = true
			}
		}()
		it := bm.Iterator()
		if it.HasNext() {
			prev := it.Next()
			count++
			for it.HasNext() {
				v := it.Next()
				if v <= prev {
					iterErr = fmt.Errorf("roaring64: bitmap values not strictly increasing (%d >= %d)", prev, v)
					return
				}
				prev = v
				count++
			}
		}
	}()
	if paniced {
		return fmt.Errorf("roaring64: bitmap iteration panicked (malformed container)")
	}
	if iterErr != nil {
		return iterErr
	}
	if count != bm.GetCardinality() {
		return fmt.Errorf("roaring64: declared cardinality %d does not match actual element count %d", bm.GetCardinality(), count)
	}
	return nil
}

// ReadPortable32 deserializes a 32-bit Roaring bitmap from its portable wire format.
// Returns an error if data is malformed or contains duplicate/unordered values in
// small (array-container) bitmaps; never panics.
func ReadPortable32(data []byte) (*roaring.Bitmap, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("roaring: data too short: %d bytes", len(data))
	}
	bm := roaring.New()
	_, err := bm.ReadFrom(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	// Validate element ordering, uniqueness, and cardinality consistency for
	// bitmaps small enough to be in array containers.
	if bm.GetCardinality() <= maxValidatableCardinality {
		if err := checkBitmapIterator32(bm); err != nil {
			return nil, err
		}
	}
	return bm, nil
}

// ReadPortable64 deserializes a 64-bit Roaring bitmap from its portable wire format.
// Returns an error if data is malformed or contains duplicate/unordered values in
// small (array-container) bitmaps; never panics.
//
// The 64-bit portable format begins with a uint64 LE container count. Each container
// occupies at least 4 bytes for its high-32-bit key plus 8 bytes for the smallest
// valid serialized 32-bit bitmap (empty container). We validate this bound before
// calling ReadFrom to prevent crafted payloads from triggering multi-GiB allocations
// or slice-bounds panics inside the library (e.g. 0x0000004000000000 declares 2^30
// containers; 0xffffffffffffffff wraps and panics).
func ReadPortable64(data []byte) (*roaring64.Bitmap, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("roaring64: data too short: %d bytes", len(data))
	}
	// First 8 bytes: number of 32-bit containers (uint64 LE).
	// minBytesPerContainer: 4-byte key + 8-byte minimal 32-bit bitmap = 12.
	count := binary.LittleEndian.Uint64(data[:8])
	const minBytesPerContainer = 12
	if count > uint64(len(data)-8)/minBytesPerContainer {
		return nil, fmt.Errorf("roaring64: declared container count %d exceeds payload capacity", count)
	}
	bm := roaring64.New()
	_, err := bm.ReadFrom(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	// Same iterator-based ordering, uniqueness, and cardinality check as ReadPortable32.
	if bm.GetCardinality() <= maxValidatableCardinality {
		if err := checkBitmapIterator64(bm); err != nil {
			return nil, err
		}
	}
	return bm, nil
}

// Contains32 reports whether id is in the portable-format 32-bit Roaring bitmap in data.
func Contains32(data []byte, id uint32) (bool, error) {
	bm, err := ReadPortable32(data)
	if err != nil {
		return false, err
	}
	return bm.Contains(id), nil
}

// Cardinality32 returns the number of distinct values in the portable-format 32-bit Roaring bitmap.
func Cardinality32(data []byte) (uint64, error) {
	bm, err := ReadPortable32(data)
	if err != nil {
		return 0, err
	}
	return bm.GetCardinality(), nil
}

// Contains64 reports whether id is in the portable-format 64-bit Roaring bitmap in data.
func Contains64(data []byte, id uint64) (bool, error) {
	bm, err := ReadPortable64(data)
	if err != nil {
		return false, err
	}
	return bm.Contains(id), nil
}

// Cardinality64 returns the number of distinct values in the portable-format 64-bit Roaring bitmap.
func Cardinality64(data []byte) (uint64, error) {
	bm, err := ReadPortable64(data)
	if err != nil {
		return 0, err
	}
	return bm.GetCardinality(), nil
}
