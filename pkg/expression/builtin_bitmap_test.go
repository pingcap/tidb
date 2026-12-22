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
	"bytes"
	"testing"

	"github.com/RoaringBitmap/roaring/v2"
	"github.com/RoaringBitmap/roaring/v2/roaring64"
	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/terror"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/stretchr/testify/require"
)

func buildBitmap32(vals ...uint32) []byte {
	bm := roaring.New()
	bm.AddMany(vals)
	buf := &bytes.Buffer{}
	_, err := bm.WriteTo(buf)
	if err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func buildBitmap64(vals ...uint64) []byte {
	bm := roaring64.New()
	bm.AddMany(vals)
	buf := &bytes.Buffer{}
	_, err := bm.WriteTo(buf)
	if err != nil {
		panic(err)
	}
	return buf.Bytes()
}

func TestRoaring64Contains(t *testing.T) {
	ctx := createContext(t)
	large := int64(1) << 40

	tbl := []struct {
		bitmap []byte
		id     int64
		want   int64
		null   bool
	}{
		{buildBitmap64(1, 100, uint64(large)), 1, 1, false},
		{buildBitmap64(1, 100, uint64(large)), 100, 1, false},
		{buildBitmap64(1, 100, uint64(large)), large, 1, false},
		{buildBitmap64(1, 100, uint64(large)), 2, 0, false},
		{buildBitmap64(), 1, 0, false}, // empty bitmap
	}
	for _, tt := range tbl {
		fc := funcs[ast.Roaring64Contains]
		args := datumsToConstants([]types.Datum{
			types.NewBytesDatum(tt.bitmap),
			types.NewIntDatum(tt.id),
		})
		f, err := fc.getFunction(ctx, args)
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		if tt.null {
			require.True(t, d.IsNull())
		} else {
			require.Equal(t, tt.want, d.GetInt64())
		}
	}
}

func TestRoaring64ContainsNull(t *testing.T) {
	ctx := createContext(t)
	fc := funcs[ast.Roaring64Contains]

	// NULL bitmap arg
	var nullDatum types.Datum
	args := datumsToConstants([]types.Datum{nullDatum, types.NewIntDatum(1)})
	f, err := fc.getFunction(ctx, args)
	require.NoError(t, err)
	d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, d.IsNull())

	// NULL id arg
	args = datumsToConstants([]types.Datum{types.NewBytesDatum(buildBitmap64(1, 2)), nullDatum})
	f, err = fc.getFunction(ctx, args)
	require.NoError(t, err)
	d, err = evalBuiltinFunc(f, ctx, chunk.Row{})
	require.NoError(t, err)
	require.True(t, d.IsNull())
}

func TestRoaring64Cardinality(t *testing.T) {
	ctx := createContext(t)

	tbl := []struct {
		bitmap []byte
		want   int64
	}{
		{buildBitmap64(1, 2, 3), 3},
		{buildBitmap64(), 0},
		{buildBitmap64(1<<32, 1<<32+1, 1<<32+2, 1<<32+3), 4},
	}
	for _, tt := range tbl {
		fc := funcs[ast.Roaring64Cardinality]
		args := datumsToConstants([]types.Datum{types.NewBytesDatum(tt.bitmap)})
		f, err := fc.getFunction(ctx, args)
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		require.Equal(t, tt.want, d.GetInt64())
	}
}

func TestRoaringContains(t *testing.T) {
	ctx := createContext(t)

	tbl := []struct {
		bitmap []byte
		id     int64
		want   int64
	}{
		{buildBitmap32(1, 100, 1<<20), 1, 1},
		{buildBitmap32(1, 100, 1<<20), 100, 1},
		{buildBitmap32(1, 100, 1<<20), 2, 0},
		{buildBitmap32(1, 100), int64(1) << 33, 0}, // above uint32 max → always 0
		{buildBitmap32(1, 100), -1, 0},             // negative → always 0
		{buildBitmap32(), 1, 0},                    // empty bitmap
	}
	for _, tt := range tbl {
		fc := funcs[ast.RoaringContains]
		args := datumsToConstants([]types.Datum{
			types.NewBytesDatum(tt.bitmap),
			types.NewIntDatum(tt.id),
		})
		f, err := fc.getFunction(ctx, args)
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		require.Equal(t, tt.want, d.GetInt64())
	}
}

func TestRoaringCardinality(t *testing.T) {
	ctx := createContext(t)

	tbl := []struct {
		bitmap []byte
		want   int64
	}{
		{buildBitmap32(10, 20, 30), 3},
		{buildBitmap32(), 0},
	}
	for _, tt := range tbl {
		fc := funcs[ast.RoaringCardinality]
		args := datumsToConstants([]types.Datum{types.NewBytesDatum(tt.bitmap)})
		f, err := fc.getFunction(ctx, args)
		require.NoError(t, err)
		d, err := evalBuiltinFunc(f, ctx, chunk.Row{})
		require.NoError(t, err)
		require.Equal(t, tt.want, d.GetInt64())
	}
}

func TestRoaringCorruptBytes(t *testing.T) {
	ctx := createContext(t)

	for _, fname := range []string{ast.Roaring64Contains, ast.RoaringContains} {
		fc := funcs[fname]
		args := datumsToConstants([]types.Datum{
			types.NewBytesDatum([]byte("garbage")),
			types.NewIntDatum(1),
		})
		f, err := fc.getFunction(ctx, args)
		require.NoError(t, err)
		_, err = evalBuiltinFunc(f, ctx, chunk.Row{})
		require.Error(t, err, "expected error for corrupt bitmap in %s", fname)
	}

	for _, fname := range []string{ast.Roaring64Cardinality, ast.RoaringCardinality} {
		fc := funcs[fname]
		args := datumsToConstants([]types.Datum{
			types.NewBytesDatum([]byte{0xFF}),
		})
		f, err := fc.getFunction(ctx, args)
		require.NoError(t, err)
		_, err = evalBuiltinFunc(f, ctx, chunk.Row{})
		require.Error(t, err, "expected error for corrupt bitmap in %s", fname)
	}
}

// TestRoaringErrorMessage checks that a decode failure keeps error code 1411,
// carries the reason, and does not echo the input bytes.
func TestRoaringErrorMessage(t *testing.T) {
	ctx := createContext(t)
	f, err := funcs[ast.RoaringContains].getFunction(ctx, datumsToConstants([]types.Datum{
		types.NewBytesDatum([]byte("SECRETBLOB")),
		types.NewIntDatum(1),
	}))
	require.NoError(t, err)
	_, err = evalBuiltinFunc(f, ctx, chunk.Row{})
	require.True(t, terror.ErrorEqual(err, errWrongValueForType), "%v", err)
	require.ErrorContains(t, err, "roaring: malformed bitmap")
	require.ErrorContains(t, err, ast.RoaringContains)
	require.NotContains(t, err.Error(), "SECRETBLOB")
	require.NotContains(t, err.Error(), "(bitmap)")
}

func BenchmarkRoaring64ContainsConstBitmap(b *testing.B) {
	// Simulate a 2 MB 64-bit bitmap with ~16M members for one chunk.
	bm := roaring64.New()
	base := uint64(256) << 24
	for i := uint64(0); i < 1<<14; i++ {
		bm.Add(base + i)
	}
	buf := &bytes.Buffer{}
	_, _ = bm.WriteTo(buf)
	bitmapData := buf.Bytes()

	ctx := createContext(b)
	fc := funcs[ast.Roaring64Contains]

	bitmapConst := datumsToConstants([]types.Datum{types.NewBytesDatum(bitmapData)})[0]
	idConst := datumsToConstants([]types.Datum{types.NewIntDatum(int64(base + 100))})[0]

	f, err := fc.getFunction(ctx, []Expression{bitmapConst, idConst})
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for range b.N {
		_, _ = evalBuiltinFunc(f, ctx, chunk.Row{})
	}
}
