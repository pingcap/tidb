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

	"github.com/RoaringBitmap/roaring"
	"github.com/RoaringBitmap/roaring/roaring64"
)

// ReadPortable32 deserializes a 32-bit Roaring bitmap from its portable wire format.
// Returns an error if data is malformed; never panics.
func ReadPortable32(data []byte) (*roaring.Bitmap, error) {
	bm := roaring.New()
	_, err := bm.ReadFrom(bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	return bm, nil
}

// ReadPortable64 deserializes a 64-bit Roaring bitmap from its portable wire format.
// Returns an error if data is malformed; never panics.
func ReadPortable64(data []byte) (*roaring64.Bitmap, error) {
	bm := roaring64.New()
	_, err := bm.ReadFrom(bytes.NewReader(data))
	if err != nil {
		return nil, err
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
