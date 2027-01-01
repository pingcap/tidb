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

// Package roaringbytes wraps the portable Roaring bitmap serialization format
// for use in TiDB SQL scalar functions. It supports both 32-bit and 64-bit
// Roaring bitmaps as defined by https://github.com/RoaringBitmap/RoaringFormatSpec.
//
// Input bytes are untrusted user data. Every decoded bitmap is checked with the
// library's Validate (key order, container ordering/cardinality consistency),
// and the whole input must be consumed. Error messages describe what is wrong
// but never include the input bytes themselves.
package roaringbytes

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
)

// decode runs read on a reader over data, then checks that all bytes were
// consumed and that the bitmap passes validate. A panic inside the library on
// malformed input is turned into an error so it cannot crash the server.
func decode(prefix string, data []byte, read func(r *bytes.Reader) error, validate func() error) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("%s: malformed bitmap", prefix)
		}
	}()
	r := bytes.NewReader(data)
	if err := read(r); err != nil {
		return fmt.Errorf("%s: malformed bitmap: %w", prefix, err)
	}
	if r.Len() != 0 {
		return fmt.Errorf("%s: %d trailing bytes after bitmap", prefix, r.Len())
	}
	if err := validate(); err != nil {
		return fmt.Errorf("%s: invalid bitmap: %w", prefix, err)
	}
	return nil
}

// ReadPortable32 deserializes and validates a 32-bit Roaring bitmap from its
// portable wire format. It never panics.
func ReadPortable32(data []byte) (*roaring.Bitmap, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("roaring: data too short: %d bytes", len(data))
	}
	bm := roaring.New()
	err := decode("roaring", data,
		func(r *bytes.Reader) error { _, err := bm.ReadFrom(r); return err },
		bm.Validate)
	if err != nil {
		return nil, err
	}
	return bm, nil
}

// ReadPortable64 deserializes and validates a 64-bit Roaring bitmap from its
// portable wire format. It never panics.
//
// The 64-bit portable format begins with a uint64 LE container count. Each container
// occupies at least 4 bytes for its high-32-bit key plus 8 bytes for the smallest
// serialized 32-bit bitmap. We check this bound before calling ReadFrom, because the
// library reserves memory for the declared count up front: a crafted count such as
// 0x0000004000000000 would otherwise trigger a multi-GiB allocation.
func ReadPortable64(data []byte) (*roaring64.Bitmap, error) {
	if len(data) < 8 {
		return nil, fmt.Errorf("roaring64: data too short: %d bytes", len(data))
	}
	count := binary.LittleEndian.Uint64(data[:8])
	const minBytesPerContainer = 12
	if count > uint64(len(data)-8)/minBytesPerContainer {
		return nil, fmt.Errorf("roaring64: declared container count %d exceeds payload capacity", count)
	}
	bm := roaring64.New()
	err := decode("roaring64", data,
		func(r *bytes.Reader) error { _, err := bm.ReadFrom(r); return err },
		bm.Validate)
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
