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
	"encoding/binary"
	"math"
	"testing"

	"github.com/pingcap/tidb/pkg/parser/ast"
	"github.com/pingcap/tidb/pkg/parser/charset"
	"github.com/pingcap/tidb/pkg/parser/mysql"
	"github.com/pingcap/tidb/pkg/types"
	"github.com/pingcap/tidb/pkg/util/chunk"
	"github.com/pingcap/tidb/pkg/util/geocodec"
	"github.com/pingcap/tidb/pkg/util/geosrs"
	"github.com/stretchr/testify/require"
)

// TestPointCoordinatesFinite: SQL cannot give NaN or Inf, which are NULL or an error first.
func TestPointCoordinatesFinite(t *testing.T) {
	ctx := createContext(t)
	// POINT(1 2) at SRID 4326, a bare value.
	point := types.NewBytesDatum([]byte("\xe6\x10\x00\x00\x01\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\xf0\x3f\x00\x00\x00\x00\x00\x00\x00\x40"))
	eval := func(name string, args ...types.Datum) error {
		fc, ok := geometryFuncs[name]
		require.True(t, ok, name)
		f, err := fc.getFunction(ctx, datumsToConstants(args))
		require.NoError(t, err)
		_, err = evalBuiltinFunc(f, ctx, chunk.Row{})
		return err
	}
	for _, v := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		require.NoError(t, eval(ast.GeomPoint, types.NewFloat64Datum(1), types.NewFloat64Datum(2)))
		require.True(t, ErrGISInvalidData.Equal(eval(ast.GeomPoint, types.NewFloat64Datum(v), types.NewFloat64Datum(2))), "%v", v)
		require.True(t, ErrGISInvalidData.Equal(eval(ast.GeomPoint, types.NewFloat64Datum(1), types.NewFloat64Datum(v))), "%v", v)
		for _, name := range []string{ast.StX, ast.StY, ast.StLatitude, ast.StLongitude} {
			require.NoError(t, eval(name, point, types.NewFloat64Datum(3)))
			require.True(t, ErrGISInvalidData.Equal(eval(name, point, types.NewFloat64Datum(v))), "%s %v", name, v)
		}
	}
}

// TestSTSRIDReadsHeader: ST_SRID of a GEOMETRY reads only its header, without allocating.
func TestSTSRIDReadsHeader(t *testing.T) {
	ctx := createContext(t)
	stored := []byte{geocodec.Version1}
	stored = binary.LittleEndian.AppendUint32(stored, geosrs.SRID4326)
	stored = append(stored, 1)
	stored = binary.LittleEndian.AppendUint32(stored, uint32(geocodec.TypeLineString))
	stored = binary.LittleEndian.AppendUint32(stored, 1000)
	for i := range 1000 {
		stored = binary.LittleEndian.AppendUint64(stored, math.Float64bits(float64(i%180)))
		stored = binary.LittleEndian.AppendUint64(stored, math.Float64bits(float64(i%90)))
	}
	tp := types.NewFieldType(mysql.TypeGeometry)
	tp.SetCharset(charset.CharsetBin)
	tp.SetCollate(charset.CollationBin)
	chk := chunk.NewChunkWithCapacity([]*types.FieldType{tp}, 1)
	chk.AppendBytes(0, stored)
	row := chk.GetRow(0)
	f, err := geometryFuncs[ast.StSRID].getFunction(ctx, []Expression{&Column{RetType: tp, Index: 0}})
	require.NoError(t, err)
	srid, isNull, err := f.evalInt(ctx, row)
	require.NoError(t, err)
	require.False(t, isNull)
	require.Equal(t, int64(geosrs.SRID4326), srid)
	require.Zero(t, testing.AllocsPerRun(10, func() {
		_, _, _ = f.evalInt(ctx, row)
	}))
}
