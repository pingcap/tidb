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

package roaringbytes_test

import (
	"bytes"
	"testing"

	"github.com/RoaringBitmap/roaring"
	"github.com/RoaringBitmap/roaring/roaring64"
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
