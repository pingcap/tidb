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

package roaringbytes_test

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/pingcap/tidb/pkg/util/roaringbytes"
	"github.com/stretchr/testify/require"
)

func buildPortable32(vals ...uint32) []byte {
	bm := roaring.New()
	bm.AddMany(vals)
	buf := &bytes.Buffer{}
	_, err := bm.WriteTo(buf)
	if err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func buildPortable64(vals ...uint64) []byte {
	bm := roaring64.New()
	bm.AddMany(vals)
	buf := &bytes.Buffer{}
	_, err := bm.WriteTo(buf)
	if err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func TestContains32(t *testing.T) {
	data := buildPortable32(1, 100, 1<<20, 1<<24-1)

	ok, err := roaringbytes.Contains32(data, 1)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = roaringbytes.Contains32(data, 100)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = roaringbytes.Contains32(data, 1<<20)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = roaringbytes.Contains32(data, 2)
	require.NoError(t, err)
	require.False(t, ok)
}

func TestCardinality32(t *testing.T) {
	data := buildPortable32(10, 20, 30)
	card, err := roaringbytes.Cardinality32(data)
	require.NoError(t, err)
	require.Equal(t, uint64(3), card)

	empty := buildPortable32()
	card, err = roaringbytes.Cardinality32(empty)
	require.NoError(t, err)
	require.Equal(t, uint64(0), card)
}

func TestContains64(t *testing.T) {
	// IDs above uint32 max
	large := uint64(1) << 40
	data := buildPortable64(1, large, large+5)

	ok, err := roaringbytes.Contains64(data, large)
	require.NoError(t, err)
	require.True(t, ok)

	ok, err = roaringbytes.Contains64(data, large+1)
	require.NoError(t, err)
	require.False(t, ok)

	ok, err = roaringbytes.Contains64(data, 1)
	require.NoError(t, err)
	require.True(t, ok)
}

func TestCardinality64(t *testing.T) {
	large := uint64(1) << 40
	data := buildPortable64(1, large, large+1, large+2)
	card, err := roaringbytes.Cardinality64(data)
	require.NoError(t, err)
	require.Equal(t, uint64(4), card)
}

func TestCorruptBytes(t *testing.T) {
	_, err := roaringbytes.Contains32([]byte("garbage"), 1)
	require.Error(t, err)

	_, err = roaringbytes.Cardinality32([]byte{0x00})
	require.Error(t, err)

	_, err = roaringbytes.Contains64([]byte("bad"), 1)
	require.Error(t, err)

	_, err = roaringbytes.Cardinality64([]byte{0xFF, 0xFF})
	require.Error(t, err)
}

// TestOOMProtection verifies that crafted payloads with absurdly large declared container
// counts are rejected before ReadFrom is called, preventing multi-GiB allocations or panics.
func TestOOMProtection(t *testing.T) {
	// 2^30 containers declared, only 8 bytes of payload: would allocate ~13 GiB without guard.
	// count=0x40000000 in LE = bytes [0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00, 0x00]
	crafted := []byte{0x00, 0x00, 0x00, 0x40, 0x00, 0x00, 0x00, 0x00}
	_, err := roaringbytes.ReadPortable64(crafted)
	require.Error(t, err)
	require.Contains(t, err.Error(), "exceeds payload capacity")

	// All-ones container count would overflow and panic without the guard.
	_, err = roaringbytes.ReadPortable64([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF})
	require.Error(t, err)

	// Valid empty 64-bit bitmap: 8 bytes declaring 0 containers — must succeed.
	bm, err := roaringbytes.ReadPortable64([]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00})
	require.NoError(t, err)
	require.Equal(t, uint64(0), bm.GetCardinality())
}

// TestStructuralValidation verifies that array containers with duplicate values are rejected,
// empty run containers that would panic the iterator are caught, and inflated cardinality
// headers are detected.
func TestStructuralValidation(t *testing.T) {
	// Valid [1,2,3] must be accepted.
	data := buildPortable32(1, 2, 3)
	bm, err := roaringbytes.ReadPortable32(data)
	require.NoError(t, err)
	require.Equal(t, uint64(3), bm.GetCardinality())

	// Manually crafted 32-bit bitmap with duplicate array values [1, 1, 3].
	// Format: cookie(4) | D(4) | (key,card-1)(4×D) | offset(4×D) | values...
	// cookie=12346 (SERIAL_COOKIE_NO_RUNCONTAINER), D=1, key=0, card-1=2, offset=16
	crafted32 := []byte{
		0x3A, 0x30, 0x00, 0x00, // cookie = 12346
		0x01, 0x00, 0x00, 0x00, // D = 1 container
		0x00, 0x00, // key[0] = 0
		0x02, 0x00, // cardinality[0]-1 = 2 (3 values)
		0x10, 0x00, 0x00, 0x00, // offset[0] = 16 (data starts at byte 16)
		0x01, 0x00, // value 1
		0x01, 0x00, // value 1 (duplicate → not strictly increasing)
		0x03, 0x00, // value 3
	}
	_, err = roaringbytes.ReadPortable32(crafted32)
	require.Error(t, err)
	require.Contains(t, err.Error(), "invalid bitmap")

	// Empty run container with declared cardinality 1.
	// cookie=12347 (SERIAL_COOKIE), upper 16 bits = D-1 = 0 → D=1.
	// Bitset byte 0x01 = container 0 is a run container.
	// Descriptor: key=0, card-1=0 → 1 declared element.
	// Run container data: uint16 = 0 runs → empty, but library iterator may panic on Next().
	emptyRun := []byte{
		0x3B, 0x30, // cookie lower = 12347
		0x00, 0x00, // D-1 = 0 → D = 1
		0x01,       // bitset: container 0 is run-length
		0x00, 0x00, // key[0] = 0
		0x00, 0x00, // cardinality[0]-1 = 0 → declared cardinality = 1
		0x00, 0x00, // 0 runs in the run container
	}
	_, err = roaringbytes.ReadPortable32(emptyRun)
	require.Error(t, err)
}

// largeBitsetPortable32 returns a valid 32-bit bitmap with three bitset
// containers (keys 0, 1, 2), 98304 members in total. It is written without a
// run-container section, so the layout is: cookie(4) | D(4) | D×(key,card-1)
// | D×offset | container data (8192 bytes per bitset container).
func largeBitsetPortable32(t *testing.T) []byte {
	bm := roaring.New()
	for v := uint32(0); v < 3<<16; v += 2 {
		bm.Add(v)
	}
	require.Greater(t, bm.GetCardinality(), uint64(65536))
	return buildPortableFrom32(t, bm)
}

func buildPortableFrom32(t *testing.T, bm *roaring.Bitmap) []byte {
	buf := &bytes.Buffer{}
	_, err := bm.WriteTo(buf)
	require.NoError(t, err)
	data := buf.Bytes()
	require.Equal(t, uint32(12346), binary.LittleEndian.Uint32(data[:4]))
	return data
}

// TestLargeCorruptBitmaps covers corruptions in bitmaps above 65536 members,
// which earlier versions did not validate and answered incorrectly.
func TestLargeCorruptBitmaps(t *testing.T) {
	valid := largeBitsetPortable32(t)
	bm, err := roaringbytes.ReadPortable32(valid)
	require.NoError(t, err)
	require.Equal(t, uint64(98304), bm.GetCardinality())

	const headerLen = 8 + 3*4 + 3*4

	// Bitset contents zeroed while headers still declare 32768 members each.
	zeroed := bytes.Clone(valid)
	clear(zeroed[headerLen:])
	_, err = roaringbytes.Cardinality32(zeroed)
	require.Error(t, err)

	// Container keys 0 and 1 swapped: keys are no longer sorted.
	swapped := bytes.Clone(valid)
	swapped[8], swapped[12] = swapped[12], swapped[8]
	_, err = roaringbytes.Contains32(swapped, 2)
	require.Error(t, err)

	// Trailing junk after a valid bitmap.
	_, err = roaringbytes.Cardinality32(append(bytes.Clone(valid), 0xAB, 0xCD))
	require.ErrorContains(t, err, "trailing bytes")
	_, err = roaringbytes.Cardinality32(append(buildPortable32(1, 2, 3), 0x00))
	require.ErrorContains(t, err, "trailing bytes")

	// 64-bit: one 32-bit bucket holding the zeroed payload.
	wrap64 := func(key uint32, payload []byte) []byte {
		out := binary.LittleEndian.AppendUint64(nil, 1)
		out = binary.LittleEndian.AppendUint32(out, key)
		return append(out, payload...)
	}
	_, err = roaringbytes.Cardinality64(wrap64(0, valid))
	require.NoError(t, err)
	_, err = roaringbytes.Cardinality64(wrap64(0, zeroed))
	require.Error(t, err)
	_, err = roaringbytes.Cardinality64(wrap64(0, swapped))
	require.Error(t, err)
	_, err = roaringbytes.Cardinality64(append(wrap64(0, valid), 0x01))
	require.ErrorContains(t, err, "trailing bytes")

	// 64-bit: two buckets with out-of-order high keys.
	small := buildPortable32(1, 2, 3)
	twoBuckets := binary.LittleEndian.AppendUint64(nil, 2)
	twoBuckets = binary.LittleEndian.AppendUint32(twoBuckets, 5)
	twoBuckets = append(twoBuckets, small...)
	twoBuckets = binary.LittleEndian.AppendUint32(twoBuckets, 3)
	twoBuckets = append(twoBuckets, small...)
	_, err = roaringbytes.Contains64(twoBuckets, 3<<32|1)
	require.Error(t, err)
}

func TestReadPortable32(t *testing.T) {
	data := buildPortable32(5, 10, 15)
	bm, err := roaringbytes.ReadPortable32(data)
	require.NoError(t, err)
	require.True(t, bm.Contains(5))
	require.False(t, bm.Contains(6))
	require.Equal(t, uint64(3), bm.GetCardinality())
}

func TestReadPortable64(t *testing.T) {
	large := uint64(1) << 35
	data := buildPortable64(large, large+1)
	bm, err := roaringbytes.ReadPortable64(data)
	require.NoError(t, err)
	require.True(t, bm.Contains(large))
	require.False(t, bm.Contains(large+2))
	require.Equal(t, uint64(2), bm.GetCardinality())
}

func BenchmarkContains64Constant(b *testing.B) {
	// Simulate a 2 MB bitmap with 16M members
	bm := roaring64.New()
	base := uint64(256) << 24
	for i := uint64(0); i < 1<<14; i++ {
		bm.Add(base + i*1024)
	}
	buf := &bytes.Buffer{}
	_, _ = bm.WriteTo(buf)
	data := buf.Bytes()

	bm2, _ := roaringbytes.ReadPortable64(data)
	b.ResetTimer()
	for i := range b.N {
		_ = bm2.Contains(base + uint64(i%1024)*1024)
	}
}
